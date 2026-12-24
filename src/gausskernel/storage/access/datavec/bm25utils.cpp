/*
 * Copyright (c) 2025 Huawei Technologies Co.,Ltd.
 *
 * openGauss is licensed under Mulan PSL v2.
 * You can use this software according to the terms and conditions of the Mulan PSL v2.
 * You may obtain a copy of Mulan PSL v2 at:
 *
 *          http://license.coscl.org.cn/MulanPSL2
 *
 * THIS SOFTWARE IS PROVIDED ON AN "AS IS" BASIS, WITHOUT WARRANTIES OF ANY KIND,
 * EITHER EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO NON-INFRINGEMENT,
 * MERCHANTABILITY OR FIT FOR A PARTICULAR PURPOSE.
 * See the Mulan PSL v2 for more details.
 * -------------------------------------------------------------------------
 *
 * bm25utils.cpp
 *
 * IDENTIFICATION
 *        src/gausskernel/storage/access/datavec/bm25utils.cpp
 *
 * -------------------------------------------------------------------------
 */
#include "postgres.h"

#include "access/generic_xlog.h"
#include "access/datavec/bitvec.h"
#include "access/heapam.h"
#include "catalog/pg_type.h"
#include "catalog/pg_partition_fn.h"
#include "fmgr.h"
#include "access/datavec/halfutils.h"
#include "access/datavec/halfvec.h"
#include "access/datavec/bm25.h"
#include "access/datavec/utils.h"
#include "miscadmin.h"
#include "storage/buf/bufmgr.h"
#include "tokenizer.h"
#include "utils/lsyscache.h"
#include "utils/partcache.h"
#include "utils/syscache.h"

BM25TokenizedDocData BM25DocumentTokenize(const char* doc, const char* dictPath, bool cutForSearch)
{
    uint32 docLength = 0;
    EmbeddingMap embeddingMap{0};
    if (!ConvertString2Embedding(doc, &embeddingMap, true, cutForSearch, dictPath)) {
        ereport(ERROR, (errcode(ERRCODE_INTERNAL_ERROR),
            errmsg("BM25 tokenization failed: Jieba dictionary not available or tokenizer error")));
    }
    BM25TokenizedDocData tokenizedData = {};
    BM25TokenData* tokenDatas = (BM25TokenData*)palloc0(sizeof(BM25TokenData) * embeddingMap.size);
    for (size_t idx = 0; idx < embeddingMap.size; idx++) {
        tokenDatas[idx].hashValue = embeddingMap.tokens[idx].key;
        tokenDatas[idx].tokenFreq = embeddingMap.tokens[idx].value;
        errno_t rc = strncpy_s(tokenDatas[idx].tokenValue, BM25_MAX_TOKEN_LEN, embeddingMap.tokens[idx].token,
            BM25_MAX_TOKEN_LEN - 1);
        if (rc != EOK) {
            pfree(tokenDatas);
            if (embeddingMap.tokens != nullptr) {
                free(embeddingMap.tokens);
                embeddingMap.tokens = nullptr;
            }
            tokenDatas = nullptr;
            docLength = 0;
            embeddingMap.size = 0;
            break;
        }
        tokenDatas[idx].tokenId = 0;
        docLength += embeddingMap.tokens[idx].value;
    }
    tokenizedData.tokenDatas = tokenDatas;
    tokenizedData.tokenCount = embeddingMap.size;
    tokenizedData.docLength = docLength;
    if (embeddingMap.tokens != nullptr) {
        free(embeddingMap.tokens);
        embeddingMap.tokens = nullptr;
    }
    return tokenizedData;
}

/*
 * New buffer
 */
Buffer BM25NewBuffer(Relation index, ForkNumber forkNum)
{
    Buffer lockBuf = ReadBuffer(index, BM25_LOCK_BLKNO);
    LockBuffer(lockBuf, BUFFER_LOCK_EXCLUSIVE);

    Buffer buf = ReadBufferExtended(index, forkNum, P_NEW, RBM_NORMAL, NULL);
    LockBuffer(buf, BUFFER_LOCK_EXCLUSIVE);

    UnlockReleaseBuffer(lockBuf);
    return buf;
}

/*
 * Init page
 */
void BM25InitPage(Buffer buf, Page page)
{
    PageInit(page, BufferGetPageSize(buf), sizeof(BM25PageOpaqueData));
    BM25PageGetOpaque(page)->nextblkno = InvalidBlockNumber;
    BM25PageGetOpaque(page)->page_id = BM25_PAGE_ID;
}

/*
 * Init and register page
 */
void BM25InitRegisterPage(Relation index, Buffer *buf, Page *page, GenericXLogState **state)
{
    *state = GenericXLogStart(index);
    *page = GenericXLogRegisterBuffer(*state, *buf, GENERIC_XLOG_FULL_IMAGE);
    BM25InitPage(*buf, *page);
}

void BM25GetPage(Relation index, Page *page, Buffer buf, GenericXLogState **state, bool building)
{
    if (building) {
        *state = nullptr;
        *page = BufferGetPage(buf);
    } else {
        *state = GenericXLogStart(index);
        *page = GenericXLogRegisterBuffer(*state, buf, GENERIC_XLOG_FULL_IMAGE);
    }
    return;
}

void BM25CommitBuf(Buffer buf, GenericXLogState **state, bool building, bool releaseBuf)
{
    if (building) {
        MarkBufferDirty(buf);
    } else {
        GenericXLogFinish(*state);
    }
    if (releaseBuf) {
        UnlockReleaseBuffer(buf);
    }
    return;
}

/*
 * Add a new page
 *
 * The order is very important!!
 */
void BM25AppendPage(Relation index, Buffer *buf, Page *page, ForkNumber forkNum, GenericXLogState **state,
    bool building)
{
    /* Get new buffer */
    Buffer newbuf = BM25NewBuffer(index, forkNum);
    Page newpage;

    /* Update the previous buffer */
    BM25PageGetOpaque(*page)->nextblkno = BufferGetBlockNumber(newbuf);
    BM25CommitBuf(*buf, state, building);

    /* Init new page */
    BM25GetPage(index, &newpage, newbuf, state, building);
    BM25InitPage(newbuf, newpage);
    BM25CommitBuf(newbuf, state, building, false);

    BM25GetPage(index, page, newbuf, state, building);
    *buf = newbuf;
    return;
}

static void BM25CheckTokenPage(Relation index, Buffer buffer, Page page, uint16 pageId)
{
    const auto header = reinterpret_cast<PageHeader>(page);
    if (PageIsNew(page) || PageGetPageSize(page) != BufferGetPageSize(buffer) ||
        PageGetSpecialSize(page) != MAXALIGN(sizeof(BM25PageOpaqueData)) ||
        header->pd_lower < SizeOfPageHeaderData || header->pd_lower > header->pd_upper ||
        header->pd_upper > header->pd_special || BM25PageGetOpaque(page)->page_id != pageId) {
        ereport(ERROR, (errcode(ERRCODE_INDEX_CORRUPTED),
            errmsg("invalid BM25 token page %u in index \"%s\"", BufferGetBlockNumber(buffer),
                RelationGetRelationName(index))));
    }
}

Buffer BM25FindTokenPage(Relation index, ForkNumber forkNum, BlockNumber head, int lockMode,
    BM25TokenPageVisitor visit, void *arg, bool *found, uint64 *pageVisits, uint16 pageId)
{
    *found = false;
    const bool recycledPages = pageId == BM25_POSITION_TOKEN_PAGE_ID;
    const BlockNumber blockCount = recycledPages ? RelationGetNumberOfBlocksInFork(index, forkNum) : 0;
    uint64 visited = 0;
    for (BlockNumber block = head; BlockNumberIsValid(block);) {
        CHECK_FOR_INTERRUPTS();
        // Positional token chains can append a reclaimed lower-numbered page.
        // Their bucket lock stabilizes the chain; a bounded walk still rejects
        // cycles and out-of-range references without a per-lookup set.
        if (recycledPages && (block >= blockCount || ++visited > blockCount)) {
            ereport(ERROR, (errcode(ERRCODE_INDEX_CORRUPTED),
                errmsg("invalid or cyclic positional BM25 token chain in index \"%s\"",
                    RelationGetRelationName(index))));
        }
        Buffer buffer = ReadBufferExtended(index, forkNum, block, RBM_NORMAL, nullptr);
        LockBuffer(buffer, lockMode);
        if (pageVisits != nullptr) {
            ++*pageVisits;
        }
        Page page = BufferGetPage(buffer);
        BM25CheckTokenPage(index, buffer, page, pageId);
        if (visit != nullptr && visit(buffer, page, arg)) {
            *found = true;
            return buffer;
        }
        const BlockNumber next = BM25PageGetOpaque(page)->nextblkno;
        if (!BlockNumberIsValid(next)) {
            return buffer;
        }
        if ((recycledPages && (next == block || next >= blockCount)) || (!recycledPages && next <= block)) {
            ereport(ERROR, (errcode(ERRCODE_INDEX_CORRUPTED),
                errmsg("invalid BM25 token page link %u to %u in index \"%s\"", block, next,
                    RelationGetRelationName(index))));
        }
        UnlockReleaseBuffer(buffer);
        block = next;
    }
    return InvalidBuffer;
}

ItemPointerData BM25AppendTokenItem(Relation index, ForkNumber forkNum, Buffer tail, Item data, Size size,
    bool building, BM25TokenPageAlloc allocate, uint16 pageId)
{
    const bool hasTail = BufferIsValid(tail);
    const Size alignedSize = MAXALIGN(size);
    if (size == 0 || alignedSize > BLCKSZ - SizeOfPageHeaderData - sizeof(ItemIdData) -
        MAXALIGN(sizeof(BM25PageOpaqueData))) {
        ereport(ERROR, (errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED), errmsg("BM25 token entry does not fit on one page")));
    }
    if (hasTail) {
        Page page = BufferGetPage(tail);
        BM25CheckTokenPage(index, tail, page, pageId);
        if (BlockNumberIsValid(BM25PageGetOpaque(page)->nextblkno)) {
            elog(ERROR, "BM25 token append requires a locked tail page");
        }
    }
    const bool newPage = !hasTail || PageGetFreeSpace(BufferGetPage(tail)) < alignedSize;
    Buffer target = newPage ? allocate(index, forkNum) : tail;
    const BlockNumber block = BufferGetBlockNumber(target);
    if (newPage && hasTail &&
        (pageId == BM25_POSITION_TOKEN_PAGE_ID ? block == BufferGetBlockNumber(tail) :
            block <= BufferGetBlockNumber(tail))) {
        ereport(ERROR, (errcode(ERRCODE_INDEX_CORRUPTED), errmsg("invalid BM25 token append allocation")));
    }
    GenericXLogState *state = building ? nullptr : GenericXLogStart(index);
    Page page = building ? BufferGetPage(target) :
        GenericXLogRegisterBuffer(state, target, newPage ? GENERIC_XLOG_FULL_IMAGE : 0);
    if (newPage) {
        BM25InitPage(target, page);
        BM25PageGetOpaque(page)->page_id = pageId;
    }
    const OffsetNumber offset = PageAddItem(page, data, size, InvalidOffsetNumber, false, false);
    if (offset == InvalidOffsetNumber) {
        if (!building) {
            GenericXLogAbort(state);
        }
        elog(ERROR, "failed to add item to BM25 token page");
    }
    if (newPage && hasTail) {
        // Record the initialized page and its incoming link together.
        Page prev = building ? BufferGetPage(tail) : GenericXLogRegisterBuffer(state, tail, 0);
        BM25PageGetOpaque(prev)->nextblkno = block;
        if (building) {
            MarkBufferDirty(tail);
        }
    }
    BM25CommitBuf(target, &state, building);
    if (newPage && hasTail) {
        UnlockReleaseBuffer(tail);
    }
    ItemPointerData item;
    ItemPointerSet(&item, block, offset);
    return item;
}

/*
 * Get the metapage info
 */
static bool BM25MetaPageSupported(BM25MetaPage meta)
{
    return meta->magicNumber == BM25_MAGIC_NUMBER &&
        (meta->version == BM25_VERSION || meta->version == BM25_VERSION_VARBLOCK_POSTING);
}

static void BM25CheckMetaPage(BM25MetaPage meta)
{
    if (unlikely(!BM25MetaPageSupported(meta))) {
        ereport(ERROR, (errcode(ERRCODE_INDEX_CORRUPTED),
            errmsg("unsupported or corrupt BM25 index format (magic %u, version %u)",
                meta->magicNumber, meta->version),
            errhint("Rebuild the index from the heap using a version that supports its index definition.")));
    }
}

void BM25GetMetaPageInfo(Relation index, BM25MetaPage metap)
{
    Buffer buf;
    Page page;
    BM25MetaPage metapBuf;

    buf = ReadBuffer(index, BM25_METAPAGE_BLKNO);
    LockBuffer(buf, BUFFER_LOCK_SHARE);
    page = BufferGetPage(buf);
    metapBuf = BM25PageGetMeta(page);
    BM25CheckMetaPage(metapBuf);
    errno_t rc = memcpy_s(metap, sizeof(BM25MetaPageData), metapBuf, sizeof(BM25MetaPageData));
    securec_check(rc, "\0", "\0");
    UnlockReleaseBuffer(buf);
}

uint32 BM25AllocateNewDocId(Relation index, bool building)
{
    Buffer buf;
    Page page;
    GenericXLogState *state = nullptr;
    BM25MetaPage metapBuf;
    uint32 docId;

    buf = ReadBuffer(index, BM25_METAPAGE_BLKNO);
    LockBuffer(buf, BUFFER_LOCK_EXCLUSIVE);
    BM25GetPage(index, &page, buf, &state, building);
    metapBuf = BM25PageGetMeta(page);
    BM25CheckMetaPage(metapBuf);
    docId = metapBuf->nextDocId;
    if (unlikely(docId == BM25_INVALID_DOC_ID)) {
        elog(ERROR, "bm25 doc id exhausted, please rebuild index.");
    }

    metapBuf->nextDocId++;
    BM25CommitBuf(buf, &state, building);
    return docId;
}

uint32 TryAllocateDocIdFromFreePage(Relation index, uint32 docTokenCount)
{
    Buffer buf;
    Page page;
    GenericXLogState *state = nullptr;
    BM25MetaPageData meta;
    BM25GetMetaPageInfo(index, &meta);
    BM25EntryPages entryPages = meta.entryPageList;
    uint32 docId = BM25_INVALID_DOC_ID;
    bool allocated = false;

    BlockNumber curFreePage = entryPages.docmentFreePage;
    while (BlockNumberIsValid(curFreePage)) {
        buf = ReadBuffer(index, curFreePage);
        LockBuffer(buf, BUFFER_LOCK_EXCLUSIVE);
        BM25GetPage(index, &page, buf, &state, false);
        OffsetNumber maxoffno = PageGetMaxOffsetNumber(page);
        for (OffsetNumber offno = FirstOffsetNumber; offno <= maxoffno; offno = OffsetNumberNext(offno)) {
            BM25FreeDocumentItem* freeItem = (BM25FreeDocumentItem*)PageGetItem(page, PageGetItemId(page, offno));
            if (freeItem->tokenCapacity >= docTokenCount) {
                docId = freeItem->docId;
                freeItem->docId = BM25_INVALID_DOC_ID;
                freeItem->tokenCapacity = 0;
                allocated = true;
                PageIndexTupleDelete(page, offno);
                break;
            }
        }
        if (allocated) {
            BM25CommitBuf(buf, &state, false);
            break;
        }
        curFreePage = BM25PageGetOpaque(page)->nextblkno;
        BM25CommitBuf(buf, &state, false);
    }
    return docId;
}

uint32 BM25AllocateDocId(Relation index, bool building, uint32 docTokenCount, bool *docIdIsMonotonicNew)
{
    uint32 docId = BM25_INVALID_DOC_ID;
    if (docIdIsMonotonicNew != NULL) {
        *docIdIsMonotonicNew = true;
    }
    if (building) {
        return BM25AllocateNewDocId(index, building);
    }
    docId = TryAllocateDocIdFromFreePage(index, docTokenCount);
    if (docId == BM25_INVALID_DOC_ID) {
        return BM25AllocateNewDocId(index, building);
    }
    if (docIdIsMonotonicNew != NULL) {
        *docIdIsMonotonicNew = false;
    }
    return docId;
}

uint32 BM25AllocateTokenId(Relation index, bool building)
{
    Buffer buf = ReadBuffer(index, BM25_METAPAGE_BLKNO);
    LockBuffer(buf, BUFFER_LOCK_EXCLUSIVE);
    GenericXLogState *state = building ? nullptr : GenericXLogStart(index);
    Page page = building ? BufferGetPage(buf) : GenericXLogRegisterBuffer(state, buf, 0);
    BM25MetaPage metapBuf = BM25PageGetMeta(page);
    BM25CheckMetaPage(metapBuf);
    if (metapBuf->nextTokenId == PG_UINT32_MAX) {
        elog(ERROR, "invalid or exhausted BM25 token ID space; reindex required");
    }
    uint32 tokenId = metapBuf->nextTokenId++;
    BM25CommitBuf(buf, &state, building);
    return tokenId;
}

void BM25IncreaseDocAndTokenCount(Relation index, uint32 tokenCount, float &avgdl, bool building)
{
    Buffer buf;
    Page page;
    GenericXLogState *state = nullptr;
    BM25MetaPage metapBuf;

    buf = ReadBuffer(index, BM25_METAPAGE_BLKNO);
    LockBuffer(buf, BUFFER_LOCK_EXCLUSIVE);
    BM25GetPage(index, &page, buf, &state, building);
    metapBuf = BM25PageGetMeta(page);
    BM25CheckMetaPage(metapBuf);
    metapBuf->documentCount++;
    metapBuf->tokenCount += tokenCount;
    avgdl = (metapBuf->tokenCount * 1.0) / metapBuf->documentCount;
    BM25CommitBuf(buf, &state, building);
}

void RecordDocBlkno2DocBlknoTable(Relation index, BM25DocMetaPage docMetaPage,
    BlockNumber newDocBlkno, bool building, ForkNumber forkNum)
{
    Buffer buf;
    Page page;
    BlockNumber curTableBlkno = docMetaPage->docBlknoInsertPage;
    OffsetNumber offno;
    GenericXLogState *state = nullptr;
    /* Store exactly BlockNumber bytes; don't over-copy stack padding */
    uint32 itemSize = sizeof(BlockNumber);

    /* first page */
    if (!BlockNumberIsValid(curTableBlkno)) {
        buf = BM25NewBuffer(index, forkNum);
        BM25GetPage(index, &page, buf, &state, building);
        BM25InitPage(buf, page);
        curTableBlkno = BufferGetBlockNumber(buf);
        docMetaPage->docBlknoTable = curTableBlkno;
        docMetaPage->docBlknoInsertPage = curTableBlkno;
    } else {
        buf = ReadBuffer(index, curTableBlkno);
        LockBuffer(buf, BUFFER_LOCK_EXCLUSIVE);
        BM25GetPage(index, &page, buf, &state, building);
        if (PageGetFreeSpace(page) < itemSize) {
            BM25AppendPage(index, &buf, &page, forkNum, &state, building);
            curTableBlkno = BufferGetBlockNumber(buf);
            docMetaPage->docBlknoInsertPage = curTableBlkno;
        }
    }
    offno = PageAddItem(page, (Item)(&newDocBlkno), itemSize, InvalidOffsetNumber, false, false);
    if (offno == InvalidOffsetNumber) {
        if (!building)
            GenericXLogAbort(state);
        UnlockReleaseBuffer(buf);
        elog(ERROR, "failed to add doc blkno item [DocBlknoTable] to \"%s\"", RelationGetRelationName(index));
    }
    BM25CommitBuf(buf, &state, building);
}

BlockNumber SeekBlocknoForDoc(Relation index, uint32 docId, BlockNumber docBlknoTable)
{
    Buffer buf;
    Page page;
    BlockNumber curTableBlkno = docBlknoTable;
    BlockNumber docBlkno = InvalidBlockNumber;
    uint32 scanedDocBlknoNum = 0;
    uint32 docBlknoIndex = docId / BM25_DOCUMENT_MAX_COUNT_IN_PAGE;

    /* insert or search */
    /* get doc block number in docBlknoTable */
    while (BlockNumberIsValid(curTableBlkno)) {
        OffsetNumber maxoffno;
        buf = ReadBuffer(index, curTableBlkno);
        LockBuffer(buf, BUFFER_LOCK_SHARE);
        page = BufferGetPage(buf);
        maxoffno = PageGetMaxOffsetNumber(page);
        if (scanedDocBlknoNum + maxoffno >= docBlknoIndex + 1) {
            uint16 offset = docBlknoIndex + 1 - scanedDocBlknoNum;
            docBlkno = *((BlockNumber*)PageGetItem(page, PageGetItemId(page, offset)));
            UnlockReleaseBuffer(buf);
            break;
        }
        scanedDocBlknoNum += maxoffno;
        curTableBlkno = BM25PageGetOpaque(page)->nextblkno;
        UnlockReleaseBuffer(buf);
    }

    if (unlikely(!BlockNumberIsValid(docBlkno))) {
        elog(ERROR, "Failed to search doc blkno for \"%s\"", RelationGetRelationName(index));
    }

    return docBlkno;
}

bool FindTokenMeta(BM25TokenData &tokenData, BM25PageLocationInfo &tokenMetaLocation, Buffer buf, Page page)
{
    OffsetNumber maxoffno = PageGetMaxOffsetNumber(page);
    for (OffsetNumber offno = FirstOffsetNumber; offno <= maxoffno; offno = OffsetNumberNext(offno)) {
        BM25TokenMetaPage tokenMeta = (BM25TokenMetaPage)PageGetItem(page, PageGetItemId(page, offno));
        if ((tokenMeta->hashValue == tokenData.hashValue) &&
            (strncmp(tokenMeta->token, tokenData.tokenValue, BM25_MAX_TOKEN_LEN - 1) == 0)) {
            tokenMetaLocation.blkno = BufferGetBlockNumber(buf);
            tokenMetaLocation.offno = offno;
            tokenData.tokenId = tokenMeta->tokenId;
            return true;
        }
    }
    return false;
}

void RecordDocForwardBlkno2DocForwardBlknoTable(Relation index, BM25DocForwardMetaPage metaForwardPage,
    BlockNumber newDocForwardBlkno, bool building, ForkNumber forkNum)
{
    Buffer buf;
    Page page;
    BlockNumber curTableBlkno = metaForwardPage->docForwardBlknoInsertPage;
    OffsetNumber offno;
    GenericXLogState *state = nullptr;
    /* Store exactly BlockNumber bytes; don't over-copy stack padding */
    uint32 itemSize = sizeof(BlockNumber);

    /* first page */
    if (!BlockNumberIsValid(curTableBlkno)) {
        buf = BM25NewBuffer(index, forkNum);
        BM25GetPage(index, &page, buf, &state, building);
        BM25InitPage(buf, page);
        curTableBlkno = BufferGetBlockNumber(buf);
        metaForwardPage->docForwardBlknoTable = curTableBlkno;
        metaForwardPage->docForwardBlknoInsertPage = curTableBlkno;
    } else {
        buf = ReadBuffer(index, curTableBlkno);
        LockBuffer(buf, BUFFER_LOCK_EXCLUSIVE);
        BM25GetPage(index, &page, buf, &state, building);
        if (PageGetFreeSpace(page) < itemSize) {
            BM25AppendPage(index, &buf, &page, forkNum, &state, building);
            curTableBlkno = BufferGetBlockNumber(buf);
            metaForwardPage->docForwardBlknoInsertPage = curTableBlkno;
        }
    }
    offno = PageAddItem(page, (Item)(&newDocForwardBlkno), itemSize, InvalidOffsetNumber, false, false);
    if (offno == InvalidOffsetNumber) {
        if (!building)
            GenericXLogAbort(state);
        UnlockReleaseBuffer(buf);
        elog(ERROR, "failed to add doc forward blkno item [DocForwardBlknoTable] to \"%s\"",
            RelationGetRelationName(index));
    }
    BM25CommitBuf(buf, &state, building);
}

BlockNumber SeekBlocknoForForwardToken(Relation index, uint64 forwardIdx, BlockNumber docForwardBlknoTable)
{
    Buffer buf;
    Page page;
    BlockNumber curTableBlkno = docForwardBlknoTable;
    BlockNumber docForwardBlkno = InvalidBlockNumber;
    uint64 scanedForwardBlknoNum = 0;
    const uint64 slotsPerForwardPage = (uint64)BM25_DOC_FORWARD_MAX_COUNT_IN_PAGE;
    uint64 docForwardBlknoIndex = forwardIdx / slotsPerForwardPage + (uint64)1;

    while (BlockNumberIsValid(curTableBlkno)) {
        OffsetNumber maxoffno;
        buf = ReadBuffer(index, curTableBlkno);
        LockBuffer(buf, BUFFER_LOCK_SHARE);
        page = BufferGetPage(buf);
        maxoffno = PageGetMaxOffsetNumber(page);
        if (scanedForwardBlknoNum + (uint64)maxoffno >= docForwardBlknoIndex) {
            uint64 offset64 = docForwardBlknoIndex - scanedForwardBlknoNum;
            Assert(offset64 <= (uint64)MaxOffsetNumber);
            OffsetNumber itemno = (OffsetNumber)offset64;
            docForwardBlkno = *((BlockNumber*)PageGetItem(page, PageGetItemId(page, itemno)));
            UnlockReleaseBuffer(buf);
            break;
        }
        scanedForwardBlknoNum += (uint64)maxoffno;
        curTableBlkno = BM25PageGetOpaque(page)->nextblkno;
        UnlockReleaseBuffer(buf);
    }

    if (unlikely(!BlockNumberIsValid(docForwardBlkno))) {
        elog(ERROR, "Failed to search doc forward blkno for \"%s\"", RelationGetRelationName(index));
    }

    return docForwardBlkno;
}

void BM25BatchInsertRecord(Relation index)
{
    MemoryContext oldCtx = NULL;
    Oid indexOid = RelationGetRelid(index);
    knl_u_bm25_context* bm25_ctx = &u_sess->bm25_ctx;

    /* means insert the second tuple */
    if (unlikely(indexOid == bm25_ctx->indexOidForCount && bm25_ctx->insertTupleNum == 1)) {
        bm25_ctx->isFirstTuple = false;
    }

    /* record first index oid and count tuple num */
    if (unlikely(!OidIsValid(bm25_ctx->indexOidForCount))) {
        bm25_ctx->insertXid = GetCurrentTransactionIdIfAny();
        bm25_ctx->indexOidForCount = indexOid;
        bm25_ctx->insertTupleNum += 1;
        oldCtx = MemoryContextSwitchTo(u_sess->top_transaction_mem_cxt);
        bm25_ctx->indexOids = lappend_oid(bm25_ctx->indexOids, indexOid);
        (void)MemoryContextSwitchTo(oldCtx);
        return;
    }

    if (likely(bm25_ctx->indexOidForCount == indexOid)) {
        bm25_ctx->insertTupleNum += 1;
    } else if ((RelationIsPartition(index) || bm25_ctx->isFirstTuple) &&
        !list_member_oid(bm25_ctx->indexOids, indexOid)) {
        /* Later tuples can visit new physical partitions; mark each on abort. */
        oldCtx = MemoryContextSwitchTo(u_sess->top_transaction_mem_cxt);
        bm25_ctx->indexOids = lappend_oid(bm25_ctx->indexOids, indexOid);
        (void)MemoryContextSwitchTo(oldCtx);
    }
}

void BM25BatchInsertResetRecord()
{
    list_free_ext(u_sess->bm25_ctx.indexOids);
    u_sess->bm25_ctx.indexOidForCount = InvalidOid;
    u_sess->bm25_ctx.insertTupleNum = 0;
    u_sess->bm25_ctx.insertXid = InvalidTransactionId;
    u_sess->bm25_ctx.isFirstTuple = true;
}

typedef struct BM25PartitionRelationHandle {
    Relation parent;
    Partition partition;
    Relation relation;
} BM25PartitionRelationHandle;

/* Open a physical index partition from its pg_partition OID. */
static Relation BM25OpenIndexByOid(Oid indexOid, Relation *rootIndex, List **handles)
{
    Oid parentOid = partid_get_parentid(indexOid);
    if (!OidIsValid(parentOid)) {
        *rootIndex = index_open(indexOid, NoLock);
        return *rootIndex;
    }

    Relation parent = BM25OpenIndexByOid(parentOid, rootIndex, handles);
    Partition partition = partitionOpen(parent, indexOid, NoLock);
    if (partition == NULL) {
        ereport(ERROR,
            (errcode(ERRCODE_CACHE_LOOKUP_FAILED), errmsg("cache lookup failed for index partition %u", indexOid)));
    }
    Relation relation = partitionGetRelation(parent, partition);

    BM25PartitionRelationHandle *handle =
        (BM25PartitionRelationHandle *)palloc(sizeof(BM25PartitionRelationHandle));
    handle->parent = parent;
    handle->partition = partition;
    handle->relation = relation;
    *handles = lcons(handle, *handles);
    return relation;
}

static void BM25CloseIndexByOid(Relation rootIndex, List *handles)
{
    ListCell *cell = NULL;
    foreach (cell, handles) {
        BM25PartitionRelationHandle *handle = (BM25PartitionRelationHandle *)lfirst(cell);
        releaseDummyRelation(&handle->relation);
        partitionClose(handle->parent, handle->partition, NoLock);
        pfree(handle);
    }
    list_free(handles);
    index_close(rootIndex, NoLock);
}

void BM25BatchInsertAbort()
{
    Buffer buf;
    Page page;
    GenericXLogState *state = nullptr;
    BM25MetaPage metapBuf;
    ListCell *lc = NULL;

    if (u_sess->bm25_ctx.indexOids == NIL) {
        return;
    }

    /* Detach before doing I/O: an error during abort cleanup must not retry
     * the same broken index recursively on the next AbortTransaction call.
     */
    List* indexOids = u_sess->bm25_ctx.indexOids;
    u_sess->bm25_ctx.indexOids = NIL;
    BM25BatchInsertResetRecord();
    foreach (lc, indexOids) {
        Oid indexOid = (Oid)lfirst_oid(lc);
        /* Indexes created by the aborted transaction no longer exist. */
        if (!SearchSysCacheExists1(PARTRELID, ObjectIdGetDatum(indexOid)) &&
            !SearchSysCacheExists1(RELOID, ObjectIdGetDatum(indexOid))) {
            continue;
        }
        Relation rootIndex = NULL;
        List *handles = NIL;
        Relation index = BM25OpenIndexByOid(indexOid, &rootIndex, &handles);
        buf = ReadBuffer(index, BM25_METAPAGE_BLKNO);
        LockBuffer(buf, BUFFER_LOCK_EXCLUSIVE);
        BM25GetPage(index, &page, buf, &state, false);
        metapBuf = BM25PageGetMeta(page);
        if (unlikely(!BM25MetaPageSupported(metapBuf))) {
            GenericXLogAbort(state);
            UnlockReleaseBuffer(buf);
            BM25CloseIndexByOid(rootIndex, handles);
            elog(ERROR, "unsupported or corrupt BM25 index format during abort cleanup");
        }
        metapBuf->lastBacthInsertFailed = true;
        BM25CommitBuf(buf, &state, false);
        BM25CloseIndexByOid(rootIndex, handles);
    }
    list_free(indexOids);
}
