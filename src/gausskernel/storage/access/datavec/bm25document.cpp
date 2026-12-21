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
 * bm25document.cpp
 *
 * IDENTIFICATION
 *        src/gausskernel/storage/access/datavec/bm25document.cpp
 *
 * -------------------------------------------------------------------------
 */

#include "postgres.h"

#include "access/datavec/bm25.h"
#include "miscadmin.h"
#include "storage/buf/bufmgr.h"

/*
 * Online V2 document ownership. Directory growth allocates capacity, never
 * ownership. Allocation and retirement publish the slot and its allocator in
 * the same record. Lock order: free list -> document -> forward meta -> meta.
 * Never hold a posting lock while acquiring any of these locks.
 */

static Buffer LockDocumentBuffer(Relation index, BlockNumber block)
{
    Buffer buf = ReadBuffer(index, block);
    LockBuffer(buf, BUFFER_LOCK_EXCLUSIVE);
    return buf;
}

/* Generic WAL ignores the hole between pd_lower and pd_upper. Array pages
 * have no line pointers; reserve the payload from the upper end. The first
 * modification of a pre-existing page must include all the old slots. */
Page BM25RegisterArray(GenericXLogState *state, Buffer buf, bool documentPage)
{
    const bool converting = !BM25ArrayHasWalLayout(BufferGetPage(buf));
    Page page = GenericXLogRegisterBuffer(state, buf, converting ? GENERIC_XLOG_FULL_IMAGE : 0);
    if (converting && documentPage) {
        /* Before reservations, VACUUM left the active CRC bit on free slots.
         * Normalize them once, in the same full image as the first reservation. */
        for (uint32 i = 0; i < BM25_DOCUMENT_MAX_COUNT_IN_PAGE; ++i) {
            BM25DocumentItem *doc = BM25DocSlot(page, i);
            if (!doc->isActived) {
                doc->ctid.t_info &= ~BM25_DOC_HASH_VALID;
            }
        }
    }
    ((PageHeader)page)->pd_upper = (uint16)BM25PageDocumentAreaOffset(BM25_VERSION_VARBLOCK_POSTING);
    return page;
}

static Buffer NewDocumentPage(Relation index, GenericXLogState *state)
{
    Buffer buf = BM25NewBuffer(index, MAIN_FORKNUM);
    Page page = GenericXLogRegisterBuffer(state, buf, GENERIC_XLOG_FULL_IMAGE);
    BM25InitPage(buf, page);
    return buf;
}

/* A full directory needs its own publication: linking both new pages at
 * once would require five buffers. A reachable empty directory is valid. */
static void AppendDirectory(Relation index, Buffer desc, Buffer prev, bool forward)
{
    GenericXLogState *state = GenericXLogStart(index);
    Page page = GenericXLogRegisterBuffer(state, desc, 0);
    Page old = GenericXLogRegisterBuffer(state, prev, 0);
    Buffer fresh = NewDocumentPage(index, state);
    BlockNumber next = BufferGetBlockNumber(fresh);
    if (forward) {
        BM25PageGetDocForwardMeta(page)->docForwardBlknoInsertPage = next;
    } else {
        BM25PageGetDocMeta(page)->docBlknoInsertPage = next;
    }
    BM25PageGetOpaque(old)->nextblkno = next;
    GenericXLogFinish(state);
    UnlockReleaseBuffer(fresh);
}

static void UpdateArrayDescriptor(Page page, bool forward, BlockNumber last, BlockNumber block, BlockNumber directory)
{
    if (forward) {
        BM25DocForwardMetaPage tokens = BM25PageGetDocForwardMeta(page);
        if (!BlockNumberIsValid(last)) {
            tokens->startPage = block;
            tokens->docForwardBlknoTable = directory;
            tokens->docForwardBlknoInsertPage = directory;
        }
        tokens->lastPage = block;
        tokens->capacity += BM25_DOC_FORWARD_MAX_COUNT_IN_PAGE;
    } else {
        BM25DocMetaPage docs = BM25PageGetDocMeta(page);
        if (!BlockNumberIsValid(last)) {
            docs->startDocPage = block;
            docs->docBlknoTable = directory;
            docs->docBlknoInsertPage = directory;
        }
        docs->lastDocPage = block;
        docs->docCapacity += Min(PG_UINT32_MAX - docs->docCapacity, BM25_DOCUMENT_MAX_COUNT_IN_PAGE);
    }
}

/* The caller holds the descriptor exclusively across capacity changes. */
static void GrowDocumentArray(Relation index, Buffer desc, bool forward)
{
    Page descriptor = BufferGetPage(desc);
    BM25DocMetaPage docs = BM25PageGetDocMeta(descriptor);
    BM25DocForwardMetaPage tokens = BM25PageGetDocForwardMeta(descriptor);
    BlockNumber last = forward ? tokens->lastPage : docs->lastDocPage;
    BlockNumber table = forward ? tokens->docForwardBlknoInsertPage : docs->docBlknoInsertPage;
    if (BlockNumberIsValid(table)) {
        Buffer dir = LockDocumentBuffer(index, table);
        if (PageGetFreeSpace(BufferGetPage(dir)) < MAXALIGN(sizeof(BlockNumber))) {
            AppendDirectory(index, desc, dir, forward);
            table = forward ? tokens->docForwardBlknoInsertPage : docs->docBlknoInsertPage;
        }
        UnlockReleaseBuffer(dir);
    }
    GenericXLogState *state = GenericXLogStart(index);
    Page page = GenericXLogRegisterBuffer(state, desc, 0);
    Buffer prev = InvalidBuffer;
    if (BlockNumberIsValid(last)) {
        prev = LockDocumentBuffer(index, last);
    }
    Buffer dir = BlockNumberIsValid(table) ? LockDocumentBuffer(index, table) : NewDocumentPage(index, state);
    Page directory = GenericXLogRegisterBuffer(state, dir, 0);
    Buffer fresh = NewDocumentPage(index, state);
    BlockNumber block = BufferGetBlockNumber(fresh);
    BM25RegisterArray(state, fresh);
    if (BufferIsValid(prev)) {
        Page previous = BM25RegisterArray(state, prev, !forward);
        BM25PageGetOpaque(previous)->nextblkno = block;
    }
    if (PageAddItem(directory, (Item)&block, sizeof(block), InvalidOffsetNumber, false, false) == InvalidOffsetNumber) {
        elog(ERROR, "cannot append BM25 document block number");
    }
    UpdateArrayDescriptor(page, forward, last, block, BufferGetBlockNumber(dir));
    GenericXLogFinish(state);
    UnlockReleaseBuffer(fresh);
    UnlockReleaseBuffer(dir);
    if (BufferIsValid(prev)) {
        UnlockReleaseBuffer(prev);
    }
}

static BM25DocumentMetaPageData DocumentDirectory(Relation index, const BM25EntryPages &pages)
{
    Buffer buf = ReadBuffer(index, pages.documentMetaPage);
    LockBuffer(buf, BUFFER_LOCK_SHARE);
    BM25DocumentMetaPageData result = *BM25PageGetDocMeta(BufferGetPage(buf));
    UnlockReleaseBuffer(buf);
    return result;
}

static void ClaimSlot(BM25DocumentItem *doc, const BM25DocumentReservation &slot, ItemPointer ctid)
{
    if (doc->isActived || BM25DocPending(doc)) {
        elog(ERROR, "BM25 document slot %u is already owned", slot.docId);
    }
    doc->ctid.t_tid = *ctid;
    doc->ctid.t_info = BM25_DOCUMENT_ITEM_SIZE | INDEX_AM_RESERVED_BIT;
    doc->docId = slot.docId;
    doc->docHash = 0;
    doc->docLength = 0;
    doc->tokenStartIdx = slot.start;
    doc->tokenEndIdx = slot.end;
}

static bool ReuseDocument(Relation index, BlockNumber freeBlock, BlockNumber directory, ItemPointer ctid,
    uint32 tokenCount, BM25DocumentReservation &slot)
{
    while (BlockNumberIsValid(freeBlock) && BlockNumberIsValid(directory)) {
        CHECK_FOR_INTERRUPTS();
        Buffer freeBuf = LockDocumentBuffer(index, freeBlock);
        Page page = BufferGetPage(freeBuf);
        OffsetNumber last = PageGetMaxOffsetNumber(page);
        for (OffsetNumber off = FirstOffsetNumber; off <= last; ++off) {
            BM25FreeDocumentItem *entry = (BM25FreeDocumentItem *)PageGetItem(page, PageGetItemId(page, off));
            if (entry->tokenCapacity < tokenCount) {
                continue;
            }
            slot.docId = entry->docId;
            slot.reused = true;
            slot.block = SeekBlocknoForDoc(index, slot.docId, directory);
            Buffer buf = LockDocumentBuffer(index, slot.block);
            GenericXLogState *state = GenericXLogStart(index);
            Page list = GenericXLogRegisterBuffer(state, freeBuf, 0);
            BM25DocumentItem *doc = BM25DocSlot(BM25RegisterArray(state, buf, true), slot.docId);
            slot.start = doc->tokenStartIdx;
            slot.end = doc->tokenEndIdx;
            if (doc->docId != slot.docId || slot.end < slot.start ||
                slot.end - slot.start + 1 != entry->tokenCapacity) {
                elog(ERROR, "invalid BM25 free-list entry for docId %u", slot.docId);
            }
            ClaimSlot(doc, slot, ctid);
            PageIndexTupleDelete(list, off);
            GenericXLogFinish(state);
            UnlockReleaseBuffer(buf);
            UnlockReleaseBuffer(freeBuf);
            return true;
        }
        freeBlock = BM25PageGetOpaque(page)->nextblkno;
        UnlockReleaseBuffer(freeBuf);
    }
    return false;
}

BM25DocumentReservation BM25ReserveDocument(Relation index, const BM25EntryPages &pages, ItemPointer ctid,
    uint32 tokenCount)
{
    BM25DocumentReservation slot = {};
    BM25DocumentMetaPageData layout = DocumentDirectory(index, pages);
    if (ReuseDocument(index, pages.docmentFreePage, layout.docBlknoTable, ctid, tokenCount, slot)) {
        return slot;
    }
    for (;;) {
        CHECK_FOR_INTERRUPTS();
        BM25MetaPageData snapshot;
        BM25GetMetaPageInfo(index, &snapshot);
        uint32 id = snapshot.nextDocId;
        if (id == BM25_INVALID_DOC_ID) {
            elog(ERROR, "BM25 doc ID exhausted; reindex required");
        }
        if (id >= layout.docCapacity) {
            Buffer desc = LockDocumentBuffer(index, pages.documentMetaPage);
            while (id >= BM25PageGetDocMeta(BufferGetPage(desc))->docCapacity) {
                GrowDocumentArray(index, desc, false);
            }
            layout = *BM25PageGetDocMeta(BufferGetPage(desc));
            UnlockReleaseBuffer(desc);
        }
        slot.block = SeekBlocknoForDoc(index, id, layout.docBlknoTable);
        Buffer buf = LockDocumentBuffer(index, slot.block);
        Buffer fwd = LockDocumentBuffer(index, pages.docForwardPage);
        BM25DocForwardMetaPage tokens = BM25PageGetDocForwardMeta(BufferGetPage(fwd));
        if (tokens->size > PG_UINT64_MAX - tokenCount - BM25_DOC_FORWARD_MAX_COUNT_IN_PAGE) {
            elog(ERROR, "BM25 forward index exhausted; reindex required");
        }
        if (tokens->size + tokenCount > tokens->capacity) {
            UnlockReleaseBuffer(buf);
            while (tokens->size + tokenCount > tokens->capacity) {
                GrowDocumentArray(index, fwd, true);
            }
            UnlockReleaseBuffer(fwd);
            continue;
        }
        Buffer root = LockDocumentBuffer(index, BM25_METAPAGE_BLKNO);
        uint32 actual = BM25PageGetMeta(BufferGetPage(root))->nextDocId;
        /* Concurrent allocators can advance the high water mark. Never wait
         * for a document page while holding the metapage to chase it. */
        if (actual == BM25_INVALID_DOC_ID || actual / BM25_DOCUMENT_MAX_COUNT_IN_PAGE !=
            id / BM25_DOCUMENT_MAX_COUNT_IN_PAGE) {
            UnlockReleaseBuffer(root);
            UnlockReleaseBuffer(fwd);
            UnlockReleaseBuffer(buf);
            continue;
        }
        GenericXLogState *state = GenericXLogStart(index);
        Page docPage = BM25RegisterArray(state, buf, true);
        tokens = BM25PageGetDocForwardMeta(GenericXLogRegisterBuffer(state, fwd, 0));
        BM25MetaPage meta = BM25PageGetMeta(GenericXLogRegisterBuffer(state, root, 0));
        slot.docId = meta->nextDocId++;
        slot.start = tokens->size;
        tokens->size += tokenCount;
        slot.end = tokens->size - 1;
        ClaimSlot(BM25DocSlot(docPage, slot.docId), slot, ctid);
        GenericXLogFinish(state);
        UnlockReleaseBuffer(root);
        UnlockReleaseBuffer(fwd);
        UnlockReleaseBuffer(buf);
        return slot;
    }
}

static BM25DocumentItem *InsertingDocument(Page page, const BM25DocumentReservation &slot)
{
    BM25DocumentItem *doc = BM25DocSlot(page, slot.docId);
    if (!BM25DocPending(doc) || BM25DocRetiring(doc) || doc->docId != slot.docId ||
        doc->tokenStartIdx != slot.start || doc->tokenEndIdx != slot.end) {
        elog(ERROR, "BM25 document reservation lost for docId %u", slot.docId);
    }
    return doc;
}

float BM25BeginPostings(Relation index, const BM25DocumentReservation &slot, uint32 length)
{
    Buffer buf = LockDocumentBuffer(index, slot.block);
    Buffer root = LockDocumentBuffer(index, BM25_METAPAGE_BLKNO);
    GenericXLogState *state = GenericXLogStart(index);
    BM25DocumentItem *doc = InsertingDocument(BM25RegisterArray(state, buf, true), slot);
    BM25MetaPage meta = BM25PageGetMeta(GenericXLogRegisterBuffer(state, root, 0));
    if (doc->docLength != 0 || length == 0 || meta->documentCount == PG_UINT32_MAX ||
        meta->tokenCount > PG_UINT64_MAX - length) {
        elog(ERROR, "invalid BM25 document accounting for docId %u", slot.docId);
    }
    doc->docLength = length;
    ++meta->documentCount;
    meta->tokenCount += length;
    float avgdl = (double)meta->tokenCount / meta->documentCount;
    GenericXLogFinish(state);
    UnlockReleaseBuffer(root);
    UnlockReleaseBuffer(buf);
    return avgdl;
}

void BM25ActivateDocument(Relation index, const BM25DocumentReservation &slot, uint32 docHash)
{
    Buffer buf = LockDocumentBuffer(index, slot.block);
    GenericXLogState *state = GenericXLogStart(index);
    BM25DocumentItem *doc = InsertingDocument(BM25RegisterArray(state, buf, true), slot);
    if (doc->docLength == 0) {
        elog(ERROR, "BM25 document %u has no forward manifest", slot.docId);
    }
    /* Publish the fingerprint and the active state in the same WAL record. */
    doc->docHash = docHash;
    doc->ctid.t_info = BM25_DOCUMENT_ITEM_SIZE | BM25_DOC_HASH_VALID;
    doc->isActived = true;
    GenericXLogFinish(state);
    UnlockReleaseBuffer(buf);
}

static Buffer FreeListWithSpace(Relation index, BlockNumber &block)
{
    for (;;) {
        Buffer buf = LockDocumentBuffer(index, block);
        Page page = BufferGetPage(buf);
        if (PageGetFreeSpace(page) >= MAXALIGN(sizeof(BM25FreeDocumentItem))) {
            return buf;
        }
        BlockNumber next = BM25PageGetOpaque(page)->nextblkno;
        if (!BlockNumberIsValid(next)) {
            GenericXLogState *state = GenericXLogStart(index);
            Page old = GenericXLogRegisterBuffer(state, buf, 0);
            Buffer fresh = NewDocumentPage(index, state);
            next = BufferGetBlockNumber(fresh);
            BM25PageGetOpaque(old)->nextblkno = next;
            GenericXLogFinish(state);
            UnlockReleaseBuffer(fresh);
        }
        UnlockReleaseBuffer(buf);
        block = next;
        CHECK_FOR_INTERRUPTS();
    }
}

static BM25DocumentItem *RetiringDocument(Page page, const BM25DocumentItem &target)
{
    BM25DocumentItem *doc = BM25DocSlot(page, target.docId);
    if (!BM25DocRetiring(doc) || doc->docId != target.docId || doc->docLength != target.docLength ||
        doc->tokenStartIdx != target.tokenStartIdx || doc->tokenEndIdx != target.tokenEndIdx ||
        doc->tokenEndIdx < doc->tokenStartIdx || doc->tokenEndIdx - doc->tokenStartIdx >= PG_UINT32_MAX) {
        elog(ERROR, "invalid BM25 retirement for docId %u", target.docId);
    }
    return doc;
}

void BM25RetireDocuments(Relation index, const BM25EntryPages &pages, const BM25DocumentItem *docs, size_t count)
{
    BlockNumber directory = DocumentDirectory(index, pages).docBlknoTable;
    BlockNumber freeBlock = pages.docmentFreePage;
    size_t done = 0;
    while (done < count) {
        CHECK_FOR_INTERRUPTS();
        uint32 pageNo = docs[done].docId / BM25_DOCUMENT_MAX_COUNT_IN_PAGE;
        BlockNumber block = SeekBlocknoForDoc(index, docs[done].docId, directory);
        Buffer freeBuf = FreeListWithSpace(index, freeBlock);
        Buffer buf = LockDocumentBuffer(index, block);
        GenericXLogState *state = GenericXLogStart(index);
        Page list = GenericXLogRegisterBuffer(state, freeBuf, 0);
        Page docPage = BM25RegisterArray(state, buf, true);
        uint32 removed = 0;
        uint64 length = 0;
        while (done < count && docs[done].docId / BM25_DOCUMENT_MAX_COUNT_IN_PAGE == pageNo &&
            PageGetFreeSpace(list) >= MAXALIGN(sizeof(BM25FreeDocumentItem))) {
            BM25DocumentItem *doc = RetiringDocument(docPage, docs[done]);
            BM25FreeDocumentItem entry = {doc->docId, (uint32)(doc->tokenEndIdx - doc->tokenStartIdx + 1)};
            if (PageAddItem(list, (Item)&entry, sizeof(entry), InvalidOffsetNumber, false, false) ==
                InvalidOffsetNumber) {
                elog(ERROR, "failed to return BM25 docId %u", entry.docId);
            }
            if (doc->docLength != 0) {
                ++removed;
                length += doc->docLength;
            }
            doc->ctid.t_info = BM25_DOCUMENT_ITEM_SIZE;
            doc->docHash = 0;
            doc->docLength = 0;
            ++done;
        }
        Buffer root = InvalidBuffer;
        if (removed != 0) {
            root = LockDocumentBuffer(index, BM25_METAPAGE_BLKNO);
            BM25MetaPage meta = BM25PageGetMeta(GenericXLogRegisterBuffer(state, root, 0));
            if (removed > meta->documentCount || length > meta->tokenCount) {
                elog(ERROR, "BM25 document statistics underflow; reindex required");
            }
            meta->documentCount -= removed;
            meta->tokenCount -= length;
        }
        GenericXLogFinish(state);
        if (BufferIsValid(root)) {
            UnlockReleaseBuffer(root);
        }
        UnlockReleaseBuffer(buf);
        UnlockReleaseBuffer(freeBuf);
    }
}
