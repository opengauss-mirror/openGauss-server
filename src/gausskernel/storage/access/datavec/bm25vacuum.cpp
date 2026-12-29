/*
 * Copyright (c) 2026 Huawei Technologies Co., Ltd.
 * openGauss-server is licensed under Mulan PSL v2.
 * You can use this software according to the terms and conditions of the Mulan PSL v2.
 * You may obtain a copy of Mulan PSL v2 at:
 *          http://license.coscl.org.cn/MulanPSL2
 * THIS SOFTWARE IS PROVIDED ON AN "AS IS" BASIS, WITHOUT WARRANTIES OF ANY KIND,
 * EITHER EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO NON-INFRINGEMENT,
 * MERCHANTABILITY OR FIT FOR A PARTICULAR PURPOSE.
 * See the Mulan PSL v2 for more details.
 *
 * -------------------------------------------------------------------------
 *
 * bm25vacuum.cpp
 *
 * IDENTIFICATION
 *        src/gausskernel/storage/access/datavec/bm25vacuum.cpp
 *
 * -------------------------------------------------------------------------
 */

#include <unordered_map>
#include "postgres.h"
#include "access/generic_xlog.h"
#include "commands/vacuum.h"
#include "db4ai/bayesnet.h"
#include "access/datavec/bm25.h"
#include "access/datavec/varblock.h"
#include "storage/buf/bufmgr.h"
#include "storage/buf/bufpage.h"
#include "storage/indexfsm.h"

/* VACUUM is serialized by the heap relation lock. This metapage hint is
 * logged with the first retiring slot and cleared only after the last one. */
static const uint16 BM25_RETIRE_PENDING = 0x0001;

static bool HasRetiringDocuments(Relation index)
{
    Buffer buf = ReadBuffer(index, BM25_METAPAGE_BLKNO);
    LockBuffer(buf, BUFFER_LOCK_SHARE);
    Page page = BufferGetPage(buf);
    bool pending = BM25PageGetMeta(page)->version >= BM25_VERSION_VARBLOCK_POSTING &&
        (BM25PageGetOpaque(page)->unused & BM25_RETIRE_PENDING) != 0;
    UnlockReleaseBuffer(buf);
    return pending;
}

static void ClearRetiringDocuments(Relation index)
{
    Buffer buf = ReadBuffer(index, BM25_METAPAGE_BLKNO);
    LockBuffer(buf, BUFFER_LOCK_EXCLUSIVE);
    GenericXLogState *state = GenericXLogStart(index);
    Page page = GenericXLogRegisterBuffer(state, buf, 0);
    BM25PageGetOpaque(page)->unused &= ~BM25_RETIRE_PENDING;
    GenericXLogFinish(state);
    UnlockReleaseBuffer(buf);
}

struct DeleteToken {
    uint32 tokenHash;
    Vector<BM25DeleteTarget> docIds;
};

static void MarkDeleteDocuments(Relation index, IndexBulkDeleteCallback callback, void *callbackState,
    Vector<BM25DocumentItem> &deleteDocs, BM25EntryPages &entryPages, BufferAccessStrategy &bas, uint32 indexVersion)
{
    Page page;
    Buffer buf;
    Buffer cbuf;
    Page cpage;
    BM25DocumentMetaPageData docMetaData;
    GenericXLogState *state = nullptr;
    const Size docAreaOff = BM25PageDocumentAreaOffset(indexVersion);

    buf = ReadBuffer(index, entryPages.documentMetaPage);
    LockBuffer(buf, BUFFER_LOCK_SHARE);
    page = BufferGetPage(buf);
    docMetaData = *BM25PageGetDocMeta(page);
    if (docMetaData.docCapacity == 0) {
        UnlockReleaseBuffer(buf);
        return;
    }
    UnlockReleaseBuffer(buf);

    const bool varBlock = indexVersion >= BM25_VERSION_VARBLOCK_POSTING;
    bool hintSet = false;
    BlockNumber curBlkno = docMetaData.startDocPage;
    uint64 firstDocId = 0;
    while (BlockNumberIsValid(curBlkno) && firstDocId < docMetaData.docCapacity) {
        vacuum_delay_point();
        cbuf = ReadBufferExtended(index, MAIN_FORKNUM, curBlkno, RBM_NORMAL, bas);
        LockBufferForCleanup(cbuf);
        cpage = BufferGetPage(cbuf);
        const bool hasReservations = varBlock && BM25ArrayHasWalLayout(cpage);
        state = NULL;
        for (uint32 i = 0; i < BM25_DOCUMENT_MAX_COUNT_IN_PAGE; i++) {
            BM25DocumentItem *docItem =
                (BM25DocumentItem*)((char *)cpage + docAreaOff + i * BM25_DOCUMENT_ITEM_SIZE);
            const bool pending = hasReservations && BM25DocPending(docItem);
            if (varBlock && (docItem->isActived || pending) && docItem->docId != firstDocId + i) {
                elog(ERROR, "invalid BM25 document slot for docId %u", docItem->docId);
            }
            if (pending && BM25DocRetiring(docItem)) {
                deleteDocs.push_back(*docItem);
                continue;
            }
            if (callback == NULL || !(docItem->isActived || pending) ||
                !callback(&docItem->ctid.t_tid, callbackState, InvalidOid, InvalidBktId)) {
                continue;
            }
            /* Keep the original state in memory: only incomplete/retried deletes
             * can legitimately lack an entry from their forward manifest. */
            deleteDocs.push_back(*docItem);
            if (state == NULL) {
                state = GenericXLogStart(index);
                cpage = varBlock ? BM25RegisterArray(state, cbuf, true) :
                    GenericXLogRegisterBuffer(state, cbuf, GENERIC_XLOG_FULL_IMAGE);
                docItem = (BM25DocumentItem *)((char *)cpage + docAreaOff + i * BM25_DOCUMENT_ITEM_SIZE);
            }
            docItem->isActived = false;
            if (varBlock) {
                docItem->ctid.t_info |= INDEX_AM_RESERVED_BIT;
                ItemPointerSetInvalid(&docItem->ctid.t_tid);
            }
        }
        curBlkno = BM25PageGetOpaque(cpage)->nextblkno;
        firstDocId += BM25_DOCUMENT_MAX_COUNT_IN_PAGE;
        if (state != NULL) {
            if (varBlock && !hintSet) {
                Buffer metaBuf = ReadBuffer(index, BM25_METAPAGE_BLKNO);
                LockBuffer(metaBuf, BUFFER_LOCK_EXCLUSIVE);
                Page meta = GenericXLogRegisterBuffer(state, metaBuf, 0);
                BM25PageGetOpaque(meta)->unused |= BM25_RETIRE_PENDING;
                GenericXLogFinish(state);
                UnlockReleaseBuffer(metaBuf);
                hintSet = true;
            } else {
                GenericXLogFinish(state);
            }
        }
        UnlockReleaseBuffer(cbuf);
    }
    if (varBlock && firstDocId < docMetaData.docCapacity) {
        elog(ERROR, "truncated BM25 document page chain; reindex required");
    }
}

struct BM25ForwardPage {
    Buffer buf = InvalidBuffer;
    Page page = NULL;
    GenericXLogState *state = nullptr;
};

static void ReleaseForwardPage(BM25ForwardPage &current)
{
    if (current.state != nullptr) {
        GenericXLogFinish(current.state);
        current.state = nullptr;
    }
    UnlockReleaseBuffer(current.buf);
    current.buf = InvalidBuffer;
    current.page = NULL;
}

static void SwitchForwardPage(Relation index, BufferAccessStrategy bas, BM25ForwardPage &current,
    BlockNumber firstBlock, uint32 docId, bool varBlock)
{
    BlockNumber block = firstBlock;
    if (BufferIsValid(current.buf)) {
        block = BM25PageGetOpaque(current.page)->nextblkno;
        ReleaseForwardPage(current);
    }
    if (!BlockNumberIsValid(block)) {
        elog(ERROR, "truncated BM25 forward range for docId %u", docId);
    }
    current.buf = ReadBufferExtended(index, MAIN_FORKNUM, block, RBM_NORMAL, bas);
    if (varBlock) {
        /* The V2 manifest is the retry record; only its next owner may overwrite it. */
        LockBuffer(current.buf, BUFFER_LOCK_SHARE);
        current.page = BufferGetPage(current.buf);
    } else {
        LockBufferForCleanup(current.buf);
        current.state = GenericXLogStart(index);
        current.page = GenericXLogRegisterBuffer(current.state, current.buf, GENERIC_XLOG_FULL_IMAGE);
    }
}

static bool CollectDeleteToken(BM25DocForwardItem *item, const BM25DocumentItem &doc, uint64 tokenIdx,
    bool varBlock, unordered_map<uint32, DeleteToken> &deleteTokens)
{
    if (item->docId == BM25_INVALID_DOC_ID) {
        if (varBlock && tokenIdx == doc.tokenStartIdx) {
            elog(ERROR, "empty BM25 forward manifest for docId %u", doc.docId);
        }
        return false;
    }
    if (varBlock && item->docId != doc.docId) {
        elog(ERROR, "BM25 forward owner mismatch for docId %u", doc.docId);
    }
    DeleteToken &token = deleteTokens[item->tokenId];
    if (varBlock && token.docIds.size() != 0 && token.tokenHash != item->tokenHash) {
        elog(ERROR, "ambiguous BM25 tokenId %u; reindex required", item->tokenId);
    }
    token.tokenHash = item->tokenHash;
    token.docIds.push_back({item->docId, !doc.isActived});
    if (!varBlock) {
        item->docId = BM25_INVALID_DOC_ID;
    }
    return true;
}

static void FindDocumentTokens(Relation index, Vector<BM25DocumentItem> &deleteDocs,
    unordered_map<uint32, DeleteToken> &deleteTokens, BM25EntryPages &entryPages, BufferAccessStrategy &bas,
    uint32 indexVersion)
{
    Buffer buf = ReadBuffer(index, entryPages.docForwardPage);
    LockBuffer(buf, BUFFER_LOCK_SHARE);
    BM25DocForwardMetaPageData forwardData = *BM25PageGetDocForwardMeta(BufferGetPage(buf));
    UnlockReleaseBuffer(buf);

    const Size docAreaOff = BM25PageDocumentAreaOffset(indexVersion);
    const bool varBlock = indexVersion >= BM25_VERSION_VARBLOCK_POSTING;
    for (uint32 i = 0; i < deleteDocs.size(); ++i) {
        const BM25DocumentItem &doc = deleteDocs[i];
        if (varBlock && doc.docLength == 0) {
            continue;
        }
        if (varBlock && (doc.tokenEndIdx < doc.tokenStartIdx || doc.tokenEndIdx >= forwardData.size)) {
            elog(ERROR, "invalid BM25 forward range for docId %u", doc.docId);
        }
        BlockNumber firstBlock = SeekBlocknoForForwardToken(index, doc.tokenStartIdx, forwardData.docForwardBlknoTable);
        BM25ForwardPage current;
        for (uint64 idx = doc.tokenStartIdx; idx <= doc.tokenEndIdx; ++idx) {
            uint16 offset = idx % BM25_DOC_FORWARD_MAX_COUNT_IN_PAGE;
            if (idx == doc.tokenStartIdx || offset == 0) {
                SwitchForwardPage(index, bas, current, firstBlock, doc.docId, varBlock);
            }
            BM25DocForwardItem *item = (BM25DocForwardItem *)((char *)current.page + docAreaOff +
                offset * BM25_DOCUMENT_FORWARD_ITEM_SIZE);
            if (!CollectDeleteToken(item, doc, idx, varBlock, deleteTokens)) {
                break;
            }
        }
        ReleaseForwardPage(current);
    }
}

static bool FindDocId(DeleteToken &deleteToken, uint32 docId)
{
    for (size_t idx = 0; idx < deleteToken.docIds.size(); ++idx) {
        if (deleteToken.docIds[idx].docId == docId) {
            return true;
        }
    }
    return false;
}

static void BM25UpdateTokenMeta(Relation index, uint32 deletedDocCount, BlockNumber tokenMetaBlkno,
    OffsetNumber tokenMetaOffno, BlockNumber insertPage)
{
    Buffer buf;
    Page page;
    GenericXLogState *state = nullptr;

    buf = ReadBuffer(index, tokenMetaBlkno);
    LockBuffer(buf, BUFFER_LOCK_EXCLUSIVE);
    state = GenericXLogStart(index);
    page = GenericXLogRegisterBuffer(state, buf, GENERIC_XLOG_FULL_IMAGE);
    BM25TokenMetaPage tokenMeta = (BM25TokenMetaPage)PageGetItem(page, PageGetItemId(page, tokenMetaOffno));
    if (BlockNumberIsValid(insertPage) && insertPage < tokenMeta->lastInsertBlkno) {
        tokenMeta->lastInsertBlkno =  insertPage;
    }
    tokenMeta->docCount -= deletedDocCount;
    GenericXLogFinish(state);
    UnlockReleaseBuffer(buf);
    return;
}

static void VacuumInvertedList(Relation index, uint32 tokenId, DeleteToken &deleteToken)
{
    BM25MetaPageData meta;
    BM25GetMetaPageInfo(index, &meta);
    BlockNumber hashBucketsBlkno = meta.entryPageList.hashBucketsPage;
    uint32 maxHashBucketCount = meta.entryPageList.maxHashBucketCount;

    /* bucket location */
    uint32 bucketIdx = deleteToken.tokenHash % (maxHashBucketCount * BM25_BUCKET_PAGE_ITEM_SIZE);
    Buffer cHashBucketsbuf = ReadBuffer(index, hashBucketsBlkno);
    LockBuffer(cHashBucketsbuf, BUFFER_LOCK_SHARE);
    Page cHashBucketspage = BufferGetPage(cHashBucketsbuf);
    BM25HashBucketPage bucketInfo = (BM25HashBucketPage)PageGetItem(cHashBucketspage,
        PageGetItemId(cHashBucketspage, (bucketIdx / BM25_BUCKET_PAGE_ITEM_SIZE) + 1));
    BlockNumber tokenMetasBlkno = bucketInfo->bucketBlkno[bucketIdx % BM25_BUCKET_PAGE_ITEM_SIZE];
    UnlockReleaseBuffer(cHashBucketsbuf);

    /* find tokenMeta */
    if (!BlockNumberIsValid(tokenMetasBlkno)) {
        if (meta.version >= BM25_VERSION_VARBLOCK_POSTING) {
            elog(ERROR, "missing BM25 bucket for token %u; reindex required", tokenId);
        }
        return;
    }
    BlockNumber postingBlkno = InvalidBlockNumber;
    ItemPointerData varBlockChainHead;
    ItemPointerSetInvalid(&varBlockChainHead);
    BlockNumber tokenMetaBlkno = InvalidBlockNumber;
    OffsetNumber tokenMetaOffno = InvalidOffsetNumber;
    Buffer cTokenMetasbuf;
    Page cTokenMetaspage;
    BlockNumber nextTokenMetasBlkno = tokenMetasBlkno;
    while (BlockNumberIsValid(nextTokenMetasBlkno) && !BlockNumberIsValid(tokenMetaBlkno)) {
        cTokenMetasbuf = ReadBuffer(index, nextTokenMetasBlkno);
        LockBuffer(cTokenMetasbuf, BUFFER_LOCK_SHARE);
        cTokenMetaspage = BufferGetPage(cTokenMetasbuf);
        OffsetNumber maxoffno = PageGetMaxOffsetNumber(cTokenMetaspage);
        for (OffsetNumber offnoTokenMeta = FirstOffsetNumber; offnoTokenMeta <= maxoffno; offnoTokenMeta++) {
            BM25TokenMetaPage tokenMeta =
                (BM25TokenMetaPage)PageGetItem(cTokenMetaspage, PageGetItemId(cTokenMetaspage, offnoTokenMeta));
            if (tokenMeta->hashValue != deleteToken.tokenHash || tokenMeta->tokenId != tokenId) {
                continue;
            }
            if (meta.version >= BM25_VERSION_VARBLOCK_POSTING) {
                varBlockChainHead = tokenMeta->postingChainHead;
            } else {
                postingBlkno = tokenMeta->postingBlkno;
            }
            tokenMetaBlkno = nextTokenMetasBlkno;
            tokenMetaOffno = offnoTokenMeta;
            break;
        }
        nextTokenMetasBlkno = BM25PageGetOpaque(cTokenMetaspage)->nextblkno;
        UnlockReleaseBuffer(cTokenMetasbuf);
    }

    if (meta.version >= BM25_VERSION_VARBLOCK_POSTING) {
        if (!BlockNumberIsValid(tokenMetaBlkno)) {
            elog(ERROR, "missing BM25 metadata for token %u; reindex required", tokenId);
        }
        /* MarkDeleteDocuments produces ascending IDs. A reserved term can
         * have a durable token ID but no posting chain yet. */
        BM25PageLocationInfo location = {tokenMetaBlkno, tokenMetaOffno};
        BM25DeletePostings(index, location, varBlockChainHead, deleteToken.docIds.begin(), deleteToken.docIds.size());
        return;
    }

    /* process posting list (page format), delete items in docId list */
    if (!BlockNumberIsValid(postingBlkno)) {
        return;
    }

    BufferAccessStrategy bas = GetAccessStrategy(BAS_BULKREAD);
    BlockNumber nextPostingBlkno = postingBlkno;
    BlockNumber insertPage = InvalidBlockNumber;
    uint32 deletedDocCount = 0;
    while (BlockNumberIsValid(nextPostingBlkno)) {
        Buffer postingListbuf;
        Page postingListpage;
        GenericXLogState *postingState = nullptr;
        OffsetNumber deletable[MaxOffsetNumber];
        int ndeletable;

        vacuum_delay_point();

        postingListbuf = ReadBufferExtended(index, MAIN_FORKNUM, nextPostingBlkno, RBM_NORMAL, bas);
        LockBufferForCleanup(postingListbuf);
        BM25GetPage(index, &postingListpage, postingListbuf, &postingState, false);
        OffsetNumber maxoffno = PageGetMaxOffsetNumber(postingListpage);
        ndeletable = 0;
        for (OffsetNumber offnoPosting = FirstOffsetNumber; offnoPosting <= maxoffno; offnoPosting++) {
            BM25TokenPostingPage postingItem =
                (BM25TokenPostingPage)PageGetItem(postingListpage, PageGetItemId(postingListpage, offnoPosting));
            if (FindDocId(deleteToken, postingItem->docId)) {
                deletable[ndeletable++] = offnoPosting;
                deletedDocCount++;
                break;
            }
        }
        if (!BlockNumberIsValid(insertPage) && ndeletable > 0) {
            insertPage = nextPostingBlkno;
        }
        nextPostingBlkno = BM25PageGetOpaque(postingListpage)->nextblkno;
        if (ndeletable > 0) {
            /* Delete item */
            PageIndexMultiDelete(postingListpage, deletable, ndeletable);
            GenericXLogFinish(postingState);
        } else {
            GenericXLogAbort(postingState);
        }
        UnlockReleaseBuffer(postingListbuf);
    }
    if (BlockNumberIsValid(insertPage)) {
        BM25UpdateTokenMeta(index, deletedDocCount, tokenMetaBlkno, tokenMetaOffno, insertPage);
    }
    FreeAccessStrategy(bas);
    return;
}


static void DeleteTokensFromPostinglist(Relation index, unordered_map<uint32, DeleteToken> &deleteTokens)
{
    for (auto iter = deleteTokens.begin(); iter != deleteTokens.end(); iter++) {
        VacuumInvertedList(index, iter->first, iter->second);
    }
}

static void UpdateBM25Statistics(Relation index, Vector<BM25DocumentItem> &deleteDocs, BM25EntryPages &entryPages)
{
    Buffer buf;
    Page page;
    BM25MetaPage metapBuf;
    GenericXLogState *state = nullptr;
    uint32 deleteDocCount = deleteDocs.size();
    uint32 deleteDocLen = 0;
    uint32 docIdx = 0;
    while (docIdx < deleteDocCount) {
        deleteDocLen += deleteDocs[docIdx].docLength;
        ++docIdx;
    }

    buf = ReadBuffer(index, BM25_METAPAGE_BLKNO);
    LockBuffer(buf, BUFFER_LOCK_EXCLUSIVE);
    BM25GetPage(index, &page, buf, &state, false);
    metapBuf = BM25PageGetMeta(page);
    if (unlikely(metapBuf->magicNumber != BM25_MAGIC_NUMBER))
        elog(ERROR, "bm25 index is not valid");
    metapBuf->documentCount -= deleteDocCount;
    metapBuf->tokenCount -= deleteDocLen;
    BM25CommitBuf(buf, &state, false);
}

static void AddDocIdsIntoFreeList(Relation index, Vector<BM25DocumentItem> &deleteDocs, BM25EntryPages &entryPages)
{
    Buffer buf;
    Page page;
    GenericXLogState *state = nullptr;
    BlockNumber curFreePage = entryPages.docmentFreePage;
    uint32 docIdx = 0;
    uint32 itemSize = MAXALIGN(sizeof(BM25FreeDocumentItem));

    buf = ReadBuffer(index, curFreePage);
    LockBuffer(buf, BUFFER_LOCK_EXCLUSIVE);
    BM25GetPage(index, &page, buf, &state, false);
    while (docIdx < deleteDocs.size()) {
        if (PageGetFreeSpace(page) < itemSize) {
            curFreePage = BM25PageGetOpaque(page)->nextblkno;
            if (!BlockNumberIsValid(curFreePage)) {
                BM25AppendPage(index, &buf, &page, MAIN_FORKNUM, &state, false);
            } else {
                BM25CommitBuf(buf, &state, false);
                buf = ReadBuffer(index, curFreePage);
                LockBuffer(buf, BUFFER_LOCK_EXCLUSIVE);
                BM25GetPage(index, &page, buf, &state, false);
            }
        }
        BM25FreeDocumentItem freeItem;
        freeItem.docId = deleteDocs[docIdx].docId;
        freeItem.tokenCapacity = deleteDocs[docIdx].tokenEndIdx - deleteDocs[docIdx].tokenStartIdx + 1;
        OffsetNumber offno = PageAddItem(page, (Item)(&freeItem), MAXALIGN(sizeof(BM25FreeDocumentItem)),
            InvalidOffsetNumber, false, false);
        if (offno == InvalidOffsetNumber) {
            GenericXLogAbort(state);
            UnlockReleaseBuffer(buf);
            elog(ERROR, "failed to add free doc item [BM25FreeDocumentItem] to \"%s\"", RelationGetRelationName(index));
        }
        docIdx++;
    }
    BM25CommitBuf(buf, &state, false);
}

static void BulkDeleteDocuments(Relation index, IndexBulkDeleteCallback callback, void *callbackState)
{
    BM25MetaPageData meta;
    BM25GetMetaPageInfo(index, &meta);
    BM25EntryPages entryPages = meta.entryPageList;
    Vector<BM25DocumentItem> deleteDocs;
    unordered_map<uint32, DeleteToken> deleteTokens;
    BufferAccessStrategy bas = GetAccessStrategy(BAS_BULKREAD);

    MarkDeleteDocuments(index, callback, callbackState, deleteDocs, entryPages, bas, meta.version);

    if (deleteDocs.size() != 0) {
        FindDocumentTokens(index, deleteDocs, deleteTokens, entryPages, bas, meta.version);
        DeleteTokensFromPostinglist(index, deleteTokens);
        if (meta.version >= BM25_VERSION_VARBLOCK_POSTING) {
            BM25RetireDocuments(index, entryPages, deleteDocs.begin(), deleteDocs.size());
        } else {
            UpdateBM25Statistics(index, deleteDocs, entryPages);
            AddDocIdsIntoFreeList(index, deleteDocs, entryPages);
        }
    }
    if (meta.version >= BM25_VERSION_VARBLOCK_POSTING && (deleteDocs.size() != 0 || callback == NULL)) {
        ClearRetiringDocuments(index);
    }
    FreeAccessStrategy(bas);
}

/*
 * Bulk delete tuples from the index
 */
IndexBulkDeleteResult *bm25bulkdelete_internal(IndexVacuumInfo *info, IndexBulkDeleteResult *stats,
    IndexBulkDeleteCallback callback, void *callbackState)
{
    Relation rel = info->index;

    if (stats == NULL) {
        stats = (IndexBulkDeleteResult *)palloc0(sizeof(IndexBulkDeleteResult));
    }

    BulkDeleteDocuments(rel, callback, callbackState);
    return stats;
}

/*
 * Clean up after a VACUUM operation
 */
IndexBulkDeleteResult *bm25vacuumcleanup_internal(IndexVacuumInfo *info, IndexBulkDeleteResult *stats)
{
    Relation rel = info->index;

    if (info->analyze_only)
        return stats;

    /* Even a bypassed VACUUM may finish a previously approved batch. A NULL
     * callback cannot approve new TIDs or reclaim a concurrent reservation. */
    if (HasRetiringDocuments(rel)) {
        BulkDeleteDocuments(rel, NULL, NULL);
    }

    /*
     * Clean up trailing placeholder chunks left by VarBlockFreeChain.
     * This must run before IndexFreeSpaceMapVacuum so that reclaimed
     * space is visible to the FSM compaction.
     */
    VarBlockVacuumCleanup(rel);

    /*
     * Like btree/gist/gin: repair the MAIN fork FSM tree (including after VarBlock
     * RecordPageWithFreeSpace when upper layers can lag behind leaf slot usage).
     */
    IndexFreeSpaceMapVacuum(rel);

    /* stats is NULL if ambulkdelete not called */
    /* OK to return NULL if index not changed */
    if (stats == NULL) {
        return NULL;
    }

    stats->num_pages = RelationGetNumberOfBlocks(rel);

    return stats;
}
