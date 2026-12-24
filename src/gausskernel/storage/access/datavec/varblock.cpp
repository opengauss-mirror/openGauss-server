/*
 * Copyright (c) 2026 Huawei Technologies Co., Ltd.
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
 * varblock.cpp
 *
 * IDENTIFICATION
 *        src/gausskernel/storage/access/datavec/varblock.cpp
 *
 * -------------------------------------------------------------------------
 */

#include "postgres.h"

#include "access/generic_xlog.h"
#include "miscadmin.h"
#include "storage/buf/bufmgr.h"
#include "storage/buf/bufpage.h"
#include "storage/freespace.h"
#include "storage/lmgr.h"
#include "utils/rel.h"
#include "access/datavec/bm25.h"
#include "access/datavec/varblock.h"

/*
 * Variable-length chunk allocator:
 *
 * - Each chunk is one variable-length item: item = VarBlockChunkHeader + payload reserve.
 * - MAIN fork: reuse a compatible page from the FSM, or extend it with a new page.
 * - Other forks: allocate a new page without touching the FSM.
 * - VarBlockFreeChain: replace freed chunks with placeholders (PageIndexTupleDelete + PageAddItem)
 *   to preserve offset numbers of other items on the same page; update FSM on MAIN fork.
 */

/* Bound chain walks to avoid infinite loops on corruption; normal posting chains are far shorter */
#define VARBLOCK_MAX_CHAIN_LENGTH 10000000

constexpr uint32 VARBLOCK_BLOB_MAGIC = 0x56424231; /* VBB1 */
constexpr uint8 VARBLOCK_COMPACT_BLOB_LEVEL = 0xFE;

struct VarBlockBlobChunk {
    const char *payload;
    Size len;
    ItemPointerData next;
    const VarBlockBlobAllocator *allocator = nullptr;
};

/*
 * Ordinary posting chains use the BM25 lock page; the packed blob kind can
 * share a relation with whole-page extents serialized by the extension lock.
 */

static inline Size VarBlockTargetSize(int level)
{
    if (level < 0) {
        level = 0;
    } else if (level >= VAR_BLOCK_LEVELS) {
        level = VAR_BLOCK_LEVELS - 1;
    }
    return VarBlockSize((uint8)level);
}

static inline Size VarBlockItemSize(int level, const VarBlockBlobChunk *blob)
{
    if (level == VARBLOCK_COMPACT_BLOB_LEVEL) {
        Assert(blob != nullptr);
        return MAXALIGN(sizeof(VarBlockChunkHeader) + blob->len);
    }
    return VarBlockTargetSize(level);
}

static void VarBlockFsmUpdateIfMain(Relation rel, ForkNumber forkNum, Buffer buf, bool building)
{
    if (forkNum != MAIN_FORKNUM) {
        return;
    }
    if (building) {
        /*
         * Builds and fresh blob pages need FSM updates to be immediately
         * visible to subsequent GetPageWithFreeSpace calls.
         *
         * Record this block's leaf category, then propagate the actual maximum
         * of each FSM subtree. UpdateFreeSpaceMap would copy this one page's
         * category to every ancestor, hiding other reusable pages whenever
         * this page has less space than its siblings. The range is half-open
         * and visits only this block's FSM path, not the relation's data pages.
         */
        BlockNumber blkno = BufferGetBlockNumber(buf);
        Size freespace = PageGetFreeSpace(BufferGetPage(buf));
        RecordPageWithFreeSpace(rel, blkno, freespace);
        FreeSpaceMapVacuumRange(rel, blkno, blkno + 1);
    } else {
        RecordPageWithFreeSpace(rel, BufferGetBlockNumber(buf), PageGetFreeSpace(BufferGetPage(buf)));
    }
}

static inline VarBlockChunkHeader* VarBlockGetChunk(Page page, OffsetNumber offnum)
{
    ItemId id = PageGetItemId(page, offnum);
    return (VarBlockChunkHeader *)PageGetItem(page, id);
}

static bool VarBlockTryGetChunk(Page page, OffsetNumber offnum, VarBlockChunkHeader **hdr)
{
    OffsetNumber maxoff = PageGetMaxOffsetNumber(page);
    if (offnum < FirstOffsetNumber || offnum > maxoff) {
        return false;
    }

    ItemId id = PageGetItemId(page, offnum);
    if (!ItemIdIsUsed(id) || !ItemIdIsNormal(id)) {
        return false;
    }

    uint16 itemLen = ItemIdGetLength(id);
    if (itemLen < sizeof(VarBlockChunkHeader)) {
        return false;
    }

    *hdr = (VarBlockChunkHeader *)PageGetItem(page, id);

    /* Reject placeholder chunks (left behind by VarBlockFreeChain). */
    if (VarBlockIsPlaceholder(*hdr)) {
        return false;
    }

    return true;
}

static inline void VarBlockInitHeader(VarBlockChunkHeader *hdr, int level)
{
    ItemPointerSetInvalid(&hdr->next_ctid);
    hdr->payload_len = 0;
    hdr->level = (uint8)level;
}

static inline void VarBlockMakePlaceholder(VarBlockChunkHeader *hdr)
{
    ItemPointerSetInvalid(&hdr->next_ctid);
    hdr->payload_len = 0;
    hdr->level = VAR_BLOCK_LEVEL_PLACEHOLDER;
}

/*
 * Only reuse pages that already look like VarBlock pages.
 * This prevents FSM from returning BM25 metadata/data pages
 * (e.g. docForwardBlknoTable pages) that happen to have free space.
 *
 * Empty pages (no line pointers) must not be treated as compatible: IndexFreeSpaceMapVacuum
 * can register empty free-list / misc BM25 pages on the FSM; VarBlock items must not share
 * those pages with BM25FreeDocumentItem layout. Reject empty pages here so allocation falls
 * back to BM25NewBuffer rather than mixing layouts on a page that only "looks" free.
 */
static bool VarBlockPageCompatible(Page page)
{
    if (PageIsNew(page) || PageGetSpecialSize(page) != 0) {
        return false;
    }
    OffsetNumber maxoff = PageGetMaxOffsetNumber(page);
    if (maxoff == InvalidOffsetNumber) {
        return false;
    }
    for (OffsetNumber off = FirstOffsetNumber; off <= maxoff; off = OffsetNumberNext(off)) {
        ItemId iid = PageGetItemId(page, off);
        if (!ItemIdIsUsed(iid) || !ItemIdIsNormal(iid)) {
            return false;
        }
        uint16 len = ItemIdGetLength(iid);
        if (len != VAR_BLOCK_PLACEHOLDER_SIZE &&
            len != VAR_BLOCK_LEVEL0_SIZE && len != VAR_BLOCK_LEVEL1_SIZE &&
            len != VAR_BLOCK_LEVEL2_SIZE && len != VAR_BLOCK_LEVEL3_SIZE &&
            len != VAR_BLOCK_LEVEL4_SIZE) {
            return false;
        }
    }
    return true;
}

/*
 * Allocate one chunk of the given level on this page.
 *
 * Caller must hold BUFFER_LOCK_EXCLUSIVE and register the page in state/page.
 */
static OffsetNumber VarBlockAllocOnPage(Buffer buf, Page page, int level, GenericXLogState *state,
    const VarBlockBlobChunk *blob = nullptr)
{
    Size targetSize = VarBlockItemSize(level, blob);
    if (PageGetFreeSpace(page) < targetSize) {
        return InvalidOffsetNumber;
    }
    /*
     * PageAddItem copies the item data into the page.
     * We only need a placeholder and header init, so a zero-filled buffer suffices.
     */
    Item zeroItem = (Item)palloc0(targetSize);
    OffsetNumber reusable = InvalidOffsetNumber;
    if (blob != nullptr) {
        // Reuse a retired line pointer as well as its payload capacity. Never
        // renumber a live slot merely to compact holes on a shared blob page.
        const OffsetNumber maxOffset = PageGetMaxOffsetNumber(page);
        for (OffsetNumber off = FirstOffsetNumber; off <= maxOffset; off = OffsetNumberNext(off)) {
            const ItemId id = PageGetItemId(page, off);
            if (ItemIdIsNormal(id) && ItemIdGetLength(id) == VAR_BLOCK_PLACEHOLDER_SIZE &&
                VarBlockIsPlaceholder(reinterpret_cast<VarBlockChunkHeader *>(PageGetItem(page, id)))) {
                reusable = off;
                PageIndexTupleDelete(page, off);
                break;
            }
        }
    }
    OffsetNumber offnum = PageAddItem(page, zeroItem, targetSize, reusable, false, false);
    if (offnum == InvalidOffsetNumber) {
        pfree(zeroItem);
        if (state != NULL) {
            GenericXLogAbort(state);
        }
        UnlockReleaseBuffer(buf);
        elog(ERROR, "failed to add varblock item");
    }
    pfree(zeroItem);

    VarBlockChunkHeader *hdr = VarBlockGetChunk(page, offnum);
    VarBlockInitHeader(hdr, level);
    if (blob != nullptr) {
        const Size payloadCapacity = targetSize - sizeof(VarBlockChunkHeader);
        errno_t rc = memcpy_s((char *)hdr + sizeof(VarBlockChunkHeader), payloadCapacity, blob->payload, blob->len);
        securec_check(rc, "", "");
        hdr->next_ctid = blob->next;
        hdr->payload_len = (uint16)blob->len;
    }
    return offnum;
}

static bool VarBlockIsBlobPage(Page page)
{
    const PageHeader header = (PageHeader)page;
    return !PageIsNew(page) && PageGetPageSize(page) == BLCKSZ &&
        PageGetSpecialSize(page) == MAXALIGN(sizeof(uint32)) &&
        header->pd_lower >= SizeOfPageHeaderData && header->pd_lower <= header->pd_upper &&
        header->pd_upper <= header->pd_special && *(const uint32 *)PageGetSpecialPointer(page) == VARBLOCK_BLOB_MAGIC;
}

Size VarBlockImmutableFreeSpace(Page page)
{
    return VarBlockIsBlobPage(page) ? PageGetFreeSpace(page) : 0;
}

/* First pass: walk chain and count links (same stop conditions as fill pass). */
static int VarBlockCountChainLinks(Relation rel, ForkNumber forkNum, const ItemPointerData *head_ctid)
{
    int n = 0;
    ItemPointerData cur = *head_ctid;

    while (ItemPointerIsValid(&cur)) {
        if (++n > VARBLOCK_MAX_CHAIN_LENGTH) {
            ereport(ERROR, (errmsg("VarBlock chain exceeds maximum length (possible cycle or corruption)")));
        }
        BlockNumber blkno = ItemPointerGetBlockNumber(&cur);
        OffsetNumber offno = ItemPointerGetOffsetNumber(&cur);
        Buffer buf = ReadBufferExtended(rel, forkNum, blkno, RBM_NORMAL, NULL);
        LockBuffer(buf, BUFFER_LOCK_SHARE);
        Page page = BufferGetPage(buf);
        VarBlockChunkHeader *hdr = NULL;
        if (!VarBlockTryGetChunk(page, offno, &hdr)) {
            UnlockReleaseBuffer(buf);
            ereport(WARNING, (errmsg("VarBlock chain corrupted at (%u,%u), stop collect", blkno, offno)));
            break;
        }
        cur = hdr->next_ctid;
        UnlockReleaseBuffer(buf);
    }
    return n;
}

/*
 * Second pass: copy up to n ctids into arr; returns number of entries written (may be < n if corrupt).
 */
static int VarBlockFillChainCtids(Relation rel, ForkNumber forkNum, const ItemPointerData *head_ctid,
    ItemPointerData *arr, int n)
{
    ItemPointerData cur = *head_ctid;
    int filled = 0;

    while (filled < n && ItemPointerIsValid(&cur)) {
        arr[filled++] = cur;
        BlockNumber blkno = ItemPointerGetBlockNumber(&cur);
        OffsetNumber offno = ItemPointerGetOffsetNumber(&cur);
        Buffer buf = ReadBufferExtended(rel, forkNum, blkno, RBM_NORMAL, NULL);
        LockBuffer(buf, BUFFER_LOCK_SHARE);
        Page page = BufferGetPage(buf);
        VarBlockChunkHeader *hdr = NULL;
        if (!VarBlockTryGetChunk(page, offno, &hdr)) {
            UnlockReleaseBuffer(buf);
            ereport(WARNING, (errmsg("VarBlock chain corrupted at (%u,%u), stop collect", blkno, offno)));
            break;
        }
        cur = hdr->next_ctid;
        UnlockReleaseBuffer(buf);
    }
    return filled;
}

/*
 * Walk the CTID chain and write each chunk ctid into *out_arr (caller pfree's).
 * Returns chunk count; returns 0 with *out_arr NULL if the chain is empty or invalid.
 */
static int VarBlockCollectChainCtids(Relation rel, ForkNumber forkNum, const ItemPointerData *head_ctid,
    ItemPointerData **out_arr)
{
    *out_arr = NULL;
    if (head_ctid == NULL || !ItemPointerIsValid(head_ctid)) {
        return 0;
    }

    int n = VarBlockCountChainLinks(rel, forkNum, head_ctid);
    if (n == 0) {
        return 0;
    }

    ItemPointerData *arr = (ItemPointerData *)palloc(sizeof(ItemPointerData) * n);
    int filled = VarBlockFillChainCtids(rel, forkNum, head_ctid, arr, n);
    if (filled != n) {
        /* Corrupted chain: keep valid prefix so callers can rebuild metadata. */
        n = filled;
    }
    if (n <= 0) {
        pfree(arr);
        *out_arr = NULL;
        return 0;
    }

    *out_arr = arr;
    return n;
}

/* Locked FSM hit page + allocation params (bundled for G.FUD.05) */
typedef struct VarBlockFsmHitCtx {
    Relation rel;
    ForkNumber forkNum;
    Buffer buf;
    Page page;
    int level;
    bool building;
    const VarBlockBlobChunk *blob;
} VarBlockFsmHitCtx;

/*
 * FSM candidate fits: allocate chunk on the already-EXCLUSIVE-locked page, update FSM,
 * set ctid, release buffer. Caller returns immediately after this.
 */
static void VarBlockAllocAndFinishFsmHit(VarBlockFsmHitCtx *ctx, ItemPointerData *ctid)
{
    OffsetNumber offnum;
    if (ctx->building) {
        offnum = VarBlockAllocOnPage(ctx->buf, ctx->page, ctx->level, NULL, ctx->blob);
        MarkBufferDirty(ctx->buf);
    } else {
        GenericXLogState *state = GenericXLogStart(ctx->rel);
        ctx->page = GenericXLogRegisterBuffer(state, ctx->buf,
            ctx->blob == nullptr ? GENERIC_XLOG_FULL_IMAGE : 0);
        offnum = VarBlockAllocOnPage(ctx->buf, ctx->page, ctx->level, state, ctx->blob);
        GenericXLogFinish(state);
    }
    // A blob slot hit only reduces free space. Propagating that page's value
    // could hide other usable pages in the same FSM subtree.
    VarBlockFsmUpdateIfMain(ctx->rel, ctx->forkNum, ctx->buf, ctx->building && ctx->blob == nullptr);
    ItemPointerSet(ctid, BufferGetBlockNumber(ctx->buf), offnum);
    UnlockReleaseBuffer(ctx->buf);
}

/*
 * Extend when the FSM did not find a compatible page.
 */
static void VarBlockAllocNewChunkOnFreshPage(Relation rel, ForkNumber forkNum, int level, ItemPointerData *ctid,
    bool building, const VarBlockBlobChunk *blob)
{
    Buffer buf;
    if (blob != nullptr && blob->allocator != nullptr) {
        buf = blob->allocator->allocate(rel, forkNum);
    } else if (blob == nullptr) {
        buf = BM25NewBuffer(rel, forkNum);
    } else {
        LockRelationForExtension(rel, ExclusiveLock);
        buf = ReadBufferExtended(rel, forkNum, P_NEW, RBM_NORMAL, NULL);
        LockBuffer(buf, BUFFER_LOCK_EXCLUSIVE);
        UnlockRelationForExtension(rel, ExclusiveLock);
    }
    GenericXLogState *state = NULL;
    OffsetNumber offnum;
    Page page;

    if (building) {
        page = BufferGetPage(buf);
        PageInit(page, BufferGetPageSize(buf), blob == nullptr ? 0 : sizeof(uint32));
        if (blob != nullptr) {
            *(uint32 *)PageGetSpecialPointer(page) = VARBLOCK_BLOB_MAGIC;
        }
        offnum = VarBlockAllocOnPage(buf, page, level, NULL, blob);
        MarkBufferDirty(buf);
    } else {
        state = GenericXLogStart(rel);
        page = GenericXLogRegisterBuffer(state, buf, GENERIC_XLOG_FULL_IMAGE);
        PageInit(page, BufferGetPageSize(buf), blob == nullptr ? 0 : sizeof(uint32));
        if (blob != nullptr) {
            *(uint32 *)PageGetSpecialPointer(page) = VARBLOCK_BLOB_MAGIC;
        }
        offnum = VarBlockAllocOnPage(buf, page, level, state, blob);
        GenericXLogFinish(state);
    }
    /* Advertise a new blob page to the whole FSM immediately. */
    VarBlockFsmUpdateIfMain(rel, forkNum, buf, building || blob != nullptr);
    ItemPointerSet(ctid, BufferGetBlockNumber(buf), offnum);
    UnlockReleaseBuffer(buf);
}

/*
 * Pick a page for a new chunk:
 *  - MAIN fork: recheck the FSM candidate under lock, and retry the FSM or extend.
 *  - Other forks: extend.
 */
static void VarBlockAllocNewChunk(Relation rel, ForkNumber forkNum, int level, ItemPointerData *ctid, bool building,
    const VarBlockBlobChunk *blob = nullptr)
{
    Buffer buf = InvalidBuffer;
    Page page = NULL;
    Size need = VarBlockItemSize(level, blob);
    /*
     * freespace.c: fsm_space_needed_to_cat ERRORs when needed > MaxFSMRequestSize.
     * Skip the FSM for oversized requests and extend directly.
     */
    if (forkNum == MAIN_FORKNUM && need <= MaxFSMRequestSize) {
        BlockNumber fsmBlk = GetPageWithFreeSpace(rel, need);
        while (BlockNumberIsValid(fsmBlk)) {
            buf = ReadBufferExtended(rel, forkNum, fsmBlk, RBM_NORMAL, NULL);
            LockBuffer(buf, BUFFER_LOCK_EXCLUSIVE);
            page = BufferGetPage(buf);
            Size avail = PageGetFreeSpace(page);
            const bool initialize = blob != nullptr && blob->allocator != nullptr &&
                blob->allocator->isReusable(page);
            if (initialize) {
                // Re-enter through the shared allocation lock. Holding this
                // page latch while waiting for extension would invert the
                // whole-extent allocator's extension -> buffer lock order.
                UnlockReleaseBuffer(buf);
                VarBlockAllocNewChunkOnFreshPage(rel, forkNum, level, ctid, building, blob);
                return;
            }
            bool compatible = blob == nullptr ? VarBlockPageCompatible(page) : VarBlockIsBlobPage(page);
            if (compatible && avail >= need) {
                VarBlockFsmHitCtx hit = { rel, forkNum, buf, page, level, building, blob };
                VarBlockAllocAndFinishFsmHit(&hit, ctid);
                return;
            }
            if (!compatible) {
                avail = 0;
            }
            fsmBlk = RecordAndGetPageWithFreeSpace(rel, fsmBlk, avail, need);
            UnlockReleaseBuffer(buf);
            buf = InvalidBuffer;
        }
    }
    /* Upper layers may hold an exclusive lock on the previous tail page. */
    VarBlockAllocNewChunkOnFreshPage(rel, forkNum, level, ctid, building, blob);
}

/*
 * Reserve a posting chunk while the caller's GenericXLog record is open.
 *
 * The posting split path already holds the source chunk's buffer lock.  It is
 * therefore safe to reuse that page, but looking up and locking a second FSM
 * candidate in the same path can invert the lock order with another splitter.
 * When a source page is supplied, use it if it fits and otherwise extend the
 * relation.  A first chunk (no source page) may use a compatible FSM page.
 * The returned buffer remains pinned and exclusively locked until
 * VarBlockFinishReservation is called after the WAL record is finished.
 */
Buffer VarBlockReserveChunk(Relation rel, GenericXLogState *state, Buffer left, int level, ItemPointerData *ctid)
{
    Size need = VarBlockTargetSize(level);
    Buffer buf = InvalidBuffer;

    if (BufferIsValid(left)) {
        if (PageGetFreeSpace(BufferGetPage(left)) >= need) {
            buf = left;
        }
    } else if (need <= MaxFSMRequestSize) {
        BlockNumber blkno = GetPageWithFreeSpace(rel, need);
        while (BlockNumberIsValid(blkno)) {
            Buffer candidate = ReadBufferExtended(rel, MAIN_FORKNUM, blkno, RBM_NORMAL, NULL);
            LockBuffer(candidate, BUFFER_LOCK_EXCLUSIVE);
            Page page = BufferGetPage(candidate);
            Size avail = VarBlockPageCompatible(page) ? PageGetFreeSpace(page) : 0;
            if (avail >= need) {
                buf = candidate;
                break;
            }
            blkno = RecordAndGetPageWithFreeSpace(rel, blkno, avail, need);
            UnlockReleaseBuffer(candidate);
        }
    }

    Page page;
    if (BufferIsValid(buf)) {
        page = GenericXLogRegisterBuffer(state, buf, 0);
    } else {
        buf = BM25NewBuffer(rel, MAIN_FORKNUM);
        page = GenericXLogRegisterBuffer(state, buf, GENERIC_XLOG_FULL_IMAGE);
        PageInit(page, BufferGetPageSize(buf), 0);
    }

    OffsetNumber off = VarBlockAllocOnPage(buf, page, level, state, nullptr);
    if (!OffsetNumberIsValid(off)) {
        elog(ERROR, "BM25 posting chunk of size %zu does not fit on page", need);
    }
    ItemPointerSet(ctid, BufferGetBlockNumber(buf), off);
    return buf;
}

void VarBlockFinishReservation(Relation rel, Buffer buf)
{
    if (!BufferIsValid(buf)) {
        return;
    }
    VarBlockFsmUpdateIfMain(rel, MAIN_FORKNUM, buf, false);
    UnlockReleaseBuffer(buf);
}

static int VarBlockBlobLevel(Size capacity)
{
    int level = 0;
    while (level < VAR_BLOCK_LEVEL_IDX_4 && capacity > VarBlockTargetSize(level) - sizeof(VarBlockChunkHeader)) {
        ++level;
    }
    return level;
}

ItemPointerData VarBlockWriteImmutable(Relation rel, ForkNumber forkNum, const void *data, Size size, Size minCapacity,
    bool building)
{
    return VarBlockWriteImmutableWithAllocator(rel, forkNum, data, size, minCapacity, building, nullptr);
}

ItemPointerData VarBlockWriteImmutableWithAllocator(Relation rel, ForkNumber forkNum, const void *data, Size size,
    Size minCapacity, bool building, const VarBlockBlobAllocator *allocator)
{
    constexpr Size maxChunkCapacity = VAR_BLOCK_LEVEL4_SIZE - sizeof(VarBlockChunkHeader);
    if (data == nullptr || size == 0 || minCapacity > maxChunkCapacity ||
        (minCapacity != 0 && size > maxChunkCapacity)) {
        ereport(ERROR, (errmsg("invalid VarBlock blob size")));
    }
    ItemPointerData head;
    ItemPointerSetInvalid(&head);
    const char *bytes = (const char *)data;

    /* Construct backward so the durable head can only name fully written chunks. */
    Size remaining = size;
    while (remaining != 0) {
        CHECK_FOR_INTERRUPTS();
        const Size tail = remaining % maxChunkCapacity;
        const Size len = tail == 0 ? maxChunkCapacity : tail;
        remaining -= len;
        const VarBlockBlobChunk blob = {bytes + remaining, len, head, allocator};
        VarBlockAllocNewChunk(rel, forkNum, VarBlockBlobLevel(Max(len, minCapacity)), &head, building, &blob);
    }
    return head;
}

ItemPointerData VarBlockWriteCompact(Relation rel, ForkNumber forkNum, const void *data, Size size, bool building)
{
    return VarBlockWriteCompactWithAllocator(rel, forkNum, data, size, building, nullptr);
}

ItemPointerData VarBlockWriteCompactWithAllocator(Relation rel, ForkNumber forkNum, const void *data, Size size,
    bool building, const VarBlockBlobAllocator *allocator)
{
    if (data == nullptr || size == 0 || size > VAR_BLOCK_LEVEL4_SIZE - sizeof(VarBlockChunkHeader)) {
        ereport(ERROR, (errmsg("invalid compact VarBlock blob size")));
    }
    ItemPointerData head;
    VarBlockBlobChunk blob = {static_cast<const char *>(data), size, {}, allocator};
    ItemPointerSetInvalid(&blob.next);
    VarBlockAllocNewChunk(rel, forkNum, VARBLOCK_COMPACT_BLOB_LEVEL, &head, building, &blob);
    return head;
}

static bool VarBlockTryGetBlob(Page page, OffsetNumber offset, VarBlockChunkHeader **hdr)
{
    if (!VarBlockIsBlobPage(page) || offset < FirstOffsetNumber || offset > PageGetMaxOffsetNumber(page)) {
        return false;
    }
    const ItemId id = PageGetItemId(page, offset);
    const Size len = ItemIdGetLength(id);
    const Size start = ItemIdGetOffset(id);
    const PageHeader header = (PageHeader)page;
    if (!ItemIdIsNormal(id) || len < sizeof(VarBlockChunkHeader) || start < header->pd_upper ||
        start > header->pd_special || len > header->pd_special - start) {
        return false;
    }
    *hdr = (VarBlockChunkHeader *)PageGetItem(page, id);
    if ((*hdr)->payload_len == 0 || (*hdr)->payload_len > len - sizeof(VarBlockChunkHeader)) {
        return false;
    }
    if ((*hdr)->level == VARBLOCK_COMPACT_BLOB_LEVEL) {
        return len <= VAR_BLOCK_LEVEL4_SIZE && len == MAXALIGN(sizeof(VarBlockChunkHeader) + (*hdr)->payload_len) &&
            !ItemPointerIsValid(&(*hdr)->next_ctid);
    }
    return (*hdr)->level < VAR_BLOCK_LEVELS && len == VarBlockSize((*hdr)->level);
}

bool VarBlockReadImmutable(Relation rel, ForkNumber forkNum, const ItemPointerData *head, Size offset, Size size,
    void *out, uint64 *pageVisits)
{
    if (!ItemPointerIsValid(head) || (size != 0 && out == nullptr)) {
        return false;
    }
    ItemPointerData cur = *head;
    char *dest = (char *)out;
    int visited = 0;
    while (size != 0) {
        CHECK_FOR_INTERRUPTS();
        if (!ItemPointerIsValid(&cur) || ++visited > VARBLOCK_MAX_CHAIN_LENGTH) {
            return false;
        }
        const BlockNumber block = ItemPointerGetBlockNumber(&cur);
        if (block == InvalidBlockNumber) {
            return false;
        }
        Buffer buf = ReadBufferExtended(rel, forkNum, block, RBM_NORMAL, nullptr);
        LockBuffer(buf, BUFFER_LOCK_SHARE);
        if (pageVisits != nullptr) {
            ++*pageVisits;
        }
        VarBlockChunkHeader *hdr = nullptr;
        if (!VarBlockTryGetBlob(BufferGetPage(buf), ItemPointerGetOffsetNumber(&cur), &hdr)) {
            UnlockReleaseBuffer(buf);
            return false;
        }
        const Size len = hdr->payload_len;
        if (offset < len) {
            const Size copy = Min(size, len - offset);
            errno_t rc = memcpy_s(dest, size, (const char *)hdr + sizeof(VarBlockChunkHeader) + offset, copy);
            securec_check(rc, "", "");
            size -= copy;
            dest += copy;
            offset = 0;
        } else {
            offset -= len;
        }
        cur = hdr->next_ctid;
        UnlockReleaseBuffer(buf);
    }
    return true;
}

bool VarBlockVisitImmutable(Relation rel, ForkNumber forkNum, const ItemPointerData *head, Size byteSize,
    VarBlockBlobVisitor visit, void *arg)
{
    constexpr Size maxChunkCapacity = VAR_BLOCK_LEVEL4_SIZE - sizeof(VarBlockChunkHeader);
    if (head == nullptr || !ItemPointerIsValid(head) || byteSize == 0 || visit == nullptr) {
        return false;
    }
    const BlockNumber blockCount = RelationGetNumberOfBlocksInFork(rel, forkNum);
    ItemPointerData cur = *head;
    Size remaining = byteSize;
    while (remaining != 0) {
        CHECK_FOR_INTERRUPTS();
        if (!ItemPointerIsValid(&cur) || ItemPointerGetBlockNumber(&cur) >= blockCount) {
            return false;
        }
        Buffer buffer = ReadBufferExtended(rel, forkNum, ItemPointerGetBlockNumber(&cur), RBM_NORMAL, nullptr);
        LockBuffer(buffer, BUFFER_LOCK_SHARE);
        VarBlockChunkHeader *hdr = nullptr;
        const Size expected = Min(remaining, maxChunkCapacity);
        if (!VarBlockTryGetBlob(BufferGetPage(buffer), ItemPointerGetOffsetNumber(&cur), &hdr) ||
            hdr->payload_len != expected ||
            (ItemPointerIsValid(&hdr->next_ctid) != (remaining > expected))) {
            UnlockReleaseBuffer(buffer);
            return false;
        }
        const ItemPointerData next = hdr->next_ctid;
        try {
            visit(&cur, arg);
        } catch (...) {
            UnlockReleaseBuffer(buffer);
            throw;
        }
        UnlockReleaseBuffer(buffer);
        cur = next;
        remaining -= expected;
    }
    return true;
}

bool VarBlockSweepImmutablePage(Relation rel, ForkNumber forkNum, BlockNumber block,
    const OffsetNumber *live, size_t liveCount)
{
    if (live == nullptr || liveCount == 0 || !CheckLockRelationOid(RelationGetRelid(rel), AccessExclusiveLock)) {
        return false;
    }
    Buffer buffer = ReadBufferExtended(rel, forkNum, block, RBM_NORMAL, nullptr);
    LockBuffer(buffer, BUFFER_LOCK_EXCLUSIVE);
    Page page = BufferGetPage(buffer);
    if (!VarBlockIsBlobPage(page)) {
        UnlockReleaseBuffer(buffer);
        return false;
    }
    for (size_t i = 0; i < liveCount; ++i) {
        VarBlockChunkHeader *hdr = nullptr;
        if (!VarBlockTryGetBlob(page, live[i], &hdr)) {
            UnlockReleaseBuffer(buffer);
            return false;
        }
    }
    OffsetNumber dead[BLCKSZ / sizeof(ItemIdData)];
    size_t deadCount = 0;
    const OffsetNumber maxOffset = PageGetMaxOffsetNumber(page);
    for (OffsetNumber off = FirstOffsetNumber; off <= maxOffset; off = OffsetNumberNext(off)) {
        bool keep = false;
        for (size_t i = 0; i < liveCount; ++i) {
            keep |= live[i] == off;
        }
        if (keep) {
            continue;
        }
        const ItemId id = PageGetItemId(page, off);
        const PageHeader header = reinterpret_cast<PageHeader>(page);
        if (!ItemIdIsNormal(id) || ItemIdGetOffset(id) < header->pd_upper ||
            ItemIdGetOffset(id) > header->pd_special ||
            ItemIdGetLength(id) > header->pd_special - ItemIdGetOffset(id) ||
            ItemIdGetLength(id) < sizeof(VarBlockChunkHeader)) {
            UnlockReleaseBuffer(buffer);
            return false;
        }
        auto *hdr = reinterpret_cast<VarBlockChunkHeader *>(PageGetItem(page, id));
        if (VarBlockIsPlaceholder(hdr)) {
            if (ItemIdGetLength(id) != VAR_BLOCK_PLACEHOLDER_SIZE || hdr->payload_len != 0 ||
                ItemPointerIsValid(&hdr->next_ctid)) {
                UnlockReleaseBuffer(buffer);
                return false;
            }
            continue;
        }
        if (!VarBlockTryGetBlob(page, off, &hdr)) {
            UnlockReleaseBuffer(buffer);
            return false;
        }
        dead[deadCount++] = off;
    }
    // Full-page validation above precedes any physical change. Item insertion
    // at the deleted offset preserves every other object's stable address.
    if (deadCount != 0) {
        alignas(VarBlockChunkHeader) char placeholder[VAR_BLOCK_PLACEHOLDER_SIZE] = {};
        VarBlockMakePlaceholder(reinterpret_cast<VarBlockChunkHeader *>(placeholder));
        GenericXLogState *state = GenericXLogStart(rel);
        page = GenericXLogRegisterBuffer(state, buffer, GENERIC_XLOG_FULL_IMAGE);
        for (size_t i = 0; i < deadCount; ++i) {
            PageIndexTupleDelete(page, dead[i]);
            if (PageAddItem(page, placeholder, sizeof(placeholder), dead[i], false, false) != dead[i]) {
                GenericXLogAbort(state);
                UnlockReleaseBuffer(buffer);
                return false;
            }
        }
        GenericXLogFinish(state);
    }
    VarBlockFsmUpdateIfMain(rel, forkNum, buffer, false);
    UnlockReleaseBuffer(buffer);
    if (forkNum == MAIN_FORKNUM) {
        FreeSpaceMapVacuumRange(rel, block, block + 1);
    }
    return true;
}

bool VarBlockFreeImmutable(Relation rel, ForkNumber forkNum, const ItemPointerData *head, Size byteSize)
{
    constexpr Size maxChunkCapacity = VAR_BLOCK_LEVEL4_SIZE - sizeof(VarBlockChunkHeader);
    if (head == nullptr || !ItemPointerIsValid(head) || byteSize == 0 ||
        byteSize > maxChunkCapacity * MAX_GENERIC_XLOG_PAGES) {
        return false;
    }

    const uint32 chunkCount = 1 + (byteSize - 1) / maxChunkCapacity;
    uint32 pinLimit = Min(chunkCount, static_cast<uint32>(MAX_GENERIC_XLOG_PAGES));
    if (pinLimit < chunkCount) {
        return false;
    }

    struct Chunk {
        Buffer buffer;
        OffsetNumber offset;
    } chunks[MAX_GENERIC_XLOG_PAGES];
    Buffer buffers[MAX_GENERIC_XLOG_PAGES];
    BlockNumber blocks[MAX_GENERIC_XLOG_PAGES];
    uint32 lockedCount = 0;
    auto unlock = [&]() {
        for (uint32 i = 0; i < lockedCount; ++i) {
            UnlockReleaseBuffer(buffers[i]);
        }
    };
    const BlockNumber blockCount = RelationGetNumberOfBlocksInFork(rel, forkNum);
    ItemPointerData cur = *head;
    Size remaining = byteSize;
    for (uint32 i = 0; i < chunkCount; ++i) {
        const BlockNumber block = ItemPointerGetBlockNumber(&cur);
        if (block >= blockCount) {
            unlock();
            return false;
        }
        uint32 pageIndex = 0;
        while (pageIndex < lockedCount && blocks[pageIndex] != block) {
            ++pageIndex;
        }
        if (pageIndex == lockedCount) {
            Buffer buffer = ReadBufferExtended(rel, forkNum, block, RBM_NORMAL, nullptr);
            if (!ConditionalLockBuffer(buffer)) {
                ReleaseBuffer(buffer);
                unlock();
                return false;
            }
            buffers[lockedCount] = buffer;
            blocks[lockedCount++] = block;
        }
        const Buffer buffer = buffers[pageIndex];
        const OffsetNumber offset = ItemPointerGetOffsetNumber(&cur);
        VarBlockChunkHeader *hdr = nullptr;
        const Size expected = Min(remaining, maxChunkCapacity);
        if (!VarBlockTryGetBlob(BufferGetPage(buffer), offset, &hdr) || hdr->payload_len != expected ||
            (ItemPointerIsValid(&hdr->next_ctid) != (i + 1 < chunkCount))) {
            unlock();
            return false;
        }
        chunks[i] = {buffer, offset};
        cur = hdr->next_ctid;
        remaining -= expected;
    }

    // Validate the entire chain before replacing any slots.
    alignas(VarBlockChunkHeader) char placeholder[VAR_BLOCK_PLACEHOLDER_SIZE] = {};
    VarBlockMakePlaceholder(reinterpret_cast<VarBlockChunkHeader *>(placeholder));
    GenericXLogState *state = GenericXLogStart(rel);
    for (uint32 i = 0; i < chunkCount; ++i) {
        const Chunk &chunk = chunks[i];
        Page page = GenericXLogRegisterBuffer(state, chunk.buffer, GENERIC_XLOG_FULL_IMAGE);
        PageIndexTupleDelete(page, chunk.offset);
        if (PageAddItem(page, placeholder, sizeof(placeholder), chunk.offset, false, false) != chunk.offset) {
            GenericXLogAbort(state);
            unlock();
            return false;
        }
    }
    GenericXLogFinish(state);

    for (uint32 i = 0; i < lockedCount; ++i) {
        VarBlockFsmUpdateIfMain(rel, forkNum, buffers[i], false);
    }
    unlock();
    if (forkNum == MAIN_FORKNUM) {
        // Recompute subtree maxima; one page's free space is not the subtree maximum.
        for (uint32 i = 0; i < lockedCount; ++i) {
            FreeSpaceMapVacuumRange(rel, blocks[i], blocks[i] + 1);
        }
    }
    return true;
}

static bool VarBlockReplaceBlobInternal(Relation rel, ForkNumber forkNum, const ItemPointerData *head,
    const void *expected, const void *data, Size oldSize, Size size)
{
    if (!ItemPointerIsValid(head) || data == nullptr || size == 0) {
        return false;
    }
    const BlockNumber block = ItemPointerGetBlockNumber(head);
    if (block == InvalidBlockNumber) {
        return false;
    }
    const OffsetNumber offset = ItemPointerGetOffsetNumber(head);
    Buffer buf = ReadBufferExtended(rel, forkNum, block, RBM_NORMAL, nullptr);
    LockBuffer(buf, BUFFER_LOCK_EXCLUSIVE);
    VarBlockChunkHeader *hdr = nullptr;
    if (!VarBlockTryGetBlob(BufferGetPage(buf), offset, &hdr) || hdr->level == VARBLOCK_COMPACT_BLOB_LEVEL ||
        ItemPointerIsValid(&hdr->next_ctid) || oldSize != hdr->payload_len ||
        size > VarBlockSize(hdr->level) - sizeof(VarBlockChunkHeader)) {
        UnlockReleaseBuffer(buf);
        return false;
    }
    if (expected != nullptr && memcmp((char *)hdr + sizeof(VarBlockChunkHeader), expected, oldSize) != 0) {
        UnlockReleaseBuffer(buf);
        return false;
    }
    GenericXLogState *state = GenericXLogStart(rel);
    Page page = GenericXLogRegisterBuffer(state, buf, 0);
    hdr = VarBlockGetChunk(page, offset);
    const Size capacity = VarBlockSize(hdr->level) - sizeof(VarBlockChunkHeader);
    errno_t rc = memcpy_s((char *)hdr + sizeof(VarBlockChunkHeader), capacity, data, size);
    securec_check(rc, "", "");
    hdr->payload_len = (uint16)size;
    GenericXLogFinish(state);
    UnlockReleaseBuffer(buf);
    return true;
}

bool VarBlockReplaceBlob(Relation rel, ForkNumber forkNum, const ItemPointerData *head, const void *data, Size oldSize,
    Size size)
{
    return VarBlockReplaceBlobInternal(rel, forkNum, head, nullptr, data, oldSize, size);
}

bool VarBlockCompareReplaceBlob(Relation rel, ForkNumber forkNum, const ItemPointerData *head,
    const void *expected, const void *replacement, Size size)
{
    return expected != nullptr &&
        VarBlockReplaceBlobInternal(rel, forkNum, head, expected, replacement, size, size);
}

ItemPointerData VarBlockAllocFirstChunk(Relation rel, ForkNumber forkNum, int level_hint, bool building)
{
    ItemPointerData ctid;
    ItemPointerSetInvalid(&ctid);

    int level = level_hint;
    if (level < 0) {
        level = 0;
    } else if (level >= VAR_BLOCK_LEVELS) {
        level = 0;
    }

    VarBlockAllocNewChunk(rel, forkNum, level, &ctid, building);
    return ctid;
}

ItemPointerData VarBlockExtendChain(Relation rel, ForkNumber forkNum, const ItemPointerData *tail_ctid, bool building)
{
    ItemPointerData new_ctid;
    ItemPointerSetInvalid(&new_ctid);

    if (!ItemPointerIsValid(tail_ctid)) {
        return new_ctid;
    }

    /*
     * To avoid list corruption from next_ctid write timing combined with
     * "new page / reuse last page" paths, use two steps:
     * 1) Read tail level, call VarBlockAllocNewChunk for the new chunk;
     * 2) In a separate WAL transaction, update the tail's next_ctid.
     */
    BlockNumber tailBlk = ItemPointerGetBlockNumber(tail_ctid);
    OffsetNumber tailOff = ItemPointerGetOffsetNumber(tail_ctid);

    Buffer tailBuf = ReadBufferExtended(rel, forkNum, tailBlk, RBM_NORMAL, NULL);
    LockBuffer(tailBuf, BUFFER_LOCK_EXCLUSIVE);

    Page tailPage = BufferGetPage(tailBuf);
    VarBlockChunkHeader *tailHdr = VarBlockGetChunk(tailPage, tailOff);
    int curLevel = tailHdr->level;
    int nextLevel = curLevel + 1;
    if (nextLevel >= VAR_BLOCK_LEVELS) {
        nextLevel = VAR_BLOCK_LEVELS - 1;
    }
    UnlockReleaseBuffer(tailBuf);

    /* Allocate new chunk first; get new tail ctid */
    VarBlockAllocNewChunk(rel, forkNum, nextLevel, &new_ctid, building);

    /*
     * Then set tail next_ctid to the new chunk.
     * Re-lock here so we do not hold tailBuf across VarBlockAllocNewChunk (double-lock /
     * deadlock risk) and so page layout cannot change under us during allocation.
     */
    tailBuf = ReadBufferExtended(rel, forkNum, tailBlk, RBM_NORMAL, NULL);
    LockBuffer(tailBuf, BUFFER_LOCK_EXCLUSIVE);
    if (building) {
        Page tailPage = BufferGetPage(tailBuf);
        VarBlockChunkHeader *walTailHdr = VarBlockGetChunk(tailPage, tailOff);
        walTailHdr->next_ctid = new_ctid;
        MarkBufferDirty(tailBuf);
    } else {
        GenericXLogState *state = GenericXLogStart(rel);
        Page walTailPage = GenericXLogRegisterBuffer(state, tailBuf, GENERIC_XLOG_FULL_IMAGE);
        VarBlockChunkHeader *walTailHdr = VarBlockGetChunk(walTailPage, tailOff);
        walTailHdr->next_ctid = new_ctid;
        GenericXLogFinish(state);
    }
    VarBlockFsmUpdateIfMain(rel, forkNum, tailBuf, building);
    UnlockReleaseBuffer(tailBuf);

    return new_ctid;
}

ItemPointerData VarBlockFindTailCtid(Relation rel, ForkNumber forkNum, const ItemPointerData *start_ctid)
{
    ItemPointerData invalid;
    ItemPointerSetInvalid(&invalid);

    if (start_ctid == NULL || !ItemPointerIsValid(start_ctid)) {
        return invalid;
    }

    ItemPointerData cur = *start_ctid;
    int nvisited = 0;

    while (ItemPointerIsValid(&cur)) {
        if (++nvisited > VARBLOCK_MAX_CHAIN_LENGTH) {
            ereport(ERROR,
                (errmsg("VarBlock chain exceeds maximum length while resolving tail (possible cycle or corruption)")));
        }

        BlockNumber blkno = ItemPointerGetBlockNumber(&cur);
        OffsetNumber offno = ItemPointerGetOffsetNumber(&cur);

        Buffer buf = ReadBufferExtended(rel, forkNum, blkno, RBM_NORMAL, NULL);
        LockBuffer(buf, BUFFER_LOCK_SHARE);
        Page page = BufferGetPage(buf);
        VarBlockChunkHeader *hdr = NULL;
        if (!VarBlockTryGetChunk(page, offno, &hdr)) {
            UnlockReleaseBuffer(buf);
            ereport(WARNING,
                (errmsg("VarBlock chain corrupted at (%u,%u) while resolving tail", blkno, offno)));
            return invalid;
        }
        ItemPointerData next = hdr->next_ctid;
        UnlockReleaseBuffer(buf);

        if (!ItemPointerIsValid(&next)) {
            return cur;
        }
        cur = next;
    }

    return invalid;
}

void VarBlockReadChain(Relation rel, ForkNumber forkNum, const ItemPointerData *head_ctid,
                  VarBlockReadCallback cb, VarBlockReadContext *cbArg)
{
    if (cb == NULL || head_ctid == NULL || !ItemPointerIsValid(head_ctid)) {
        return;
    }

    ItemPointerData cur = *head_ctid;
    int nvisited = 0;
    while (ItemPointerIsValid(&cur)) {
        if (++nvisited > VARBLOCK_MAX_CHAIN_LENGTH) {
            ereport(ERROR, (errmsg("VarBlock chain exceeds maximum length (possible cycle or corruption)")));
        }

        BlockNumber blkno = ItemPointerGetBlockNumber(&cur);
        OffsetNumber offno = ItemPointerGetOffsetNumber(&cur);

        Buffer buf = ReadBufferExtended(rel, forkNum, blkno, RBM_NORMAL, NULL);
        LockBuffer(buf, BUFFER_LOCK_SHARE);
        Page page = BufferGetPage(buf);
        VarBlockChunkHeader *hdr = NULL;
        if (!VarBlockTryGetChunk(page, offno, &hdr)) {
            UnlockReleaseBuffer(buf);
            ereport(WARNING, (errmsg("VarBlock chain corrupted at (%u,%u), stop read", blkno, offno)));
            break;
        }
        char *payload = ((char *)hdr) + sizeof(VarBlockChunkHeader);

        cb(hdr, payload, cbArg);

        ItemPointerData next = hdr->next_ctid;
        UnlockReleaseBuffer(buf);

        if (!ItemPointerIsValid(&next)) {
            break;
        }
        cur = next;
    }
}

void VarBlockFreeChain(Relation rel, ForkNumber forkNum, const ItemPointerData *head_ctid, bool building)
{
    ItemPointerData *ctids = NULL;
    int n;

    if (head_ctid == NULL || !ItemPointerIsValid(head_ctid)) {
        return;
    }

    n = VarBlockCollectChainCtids(rel, forkNum, head_ctid, &ctids);
    if (n <= 0 || ctids == NULL) {
        if (ctids != NULL) {
            pfree(ctids);
        }
        return;
    }

    /*
     * Build the placeholder chunk once.  We replace each freed chunk with
     * this minimal-size placeholder to preserve offset numbers for other
     * token chains on the same page.
     */
    VarBlockChunkHeader placeholder;
    VarBlockMakePlaceholder(&placeholder);

    for (int i = 0; i < n; i++) {
        if (i > 0 && ItemPointerEquals(&ctids[i], &ctids[i - 1])) {
            continue;
        }
        BlockNumber blkno = ItemPointerGetBlockNumber(&ctids[i]);
        OffsetNumber offno = ItemPointerGetOffsetNumber(&ctids[i]);

        Buffer buf = ReadBufferExtended(rel, forkNum, blkno, RBM_NORMAL, NULL);
        LockBuffer(buf, BUFFER_LOCK_EXCLUSIVE);
        Page page = BufferGetPage(buf);
        OffsetNumber maxoff = PageGetMaxOffsetNumber(page);
        if (offno < FirstOffsetNumber || offno > maxoff) {
            UnlockReleaseBuffer(buf);
            ereport(WARNING, (errmsg("skip invalid VarBlock offnum (%u,%u) during free", blkno, offno)));
            continue;
        }
        ItemId iid = PageGetItemId(page, offno);
        if (!ItemIdIsUsed(iid) || !ItemIdIsNormal(iid)) {
            UnlockReleaseBuffer(buf);
            ereport(WARNING, (errmsg("skip non-normal VarBlock item (%u,%u) during free", blkno, offno)));
            continue;
        }

        /*
         * Replace the chunk with a placeholder to preserve offset numbers.
         *
         * PageIndexTupleDelete physically removes the item and compacts line
         * pointers, changing offset numbers of subsequent items.  PageAddItem
         * then inserts the placeholder at the same offset, restoring the
         * original offset numbers for other items on the page.
         *
         * Net effect: other token chains' ctids remain valid, and the freed
         * data space is reclaimed (large chunk -> small placeholder).
         */
        if (building) {
            PageIndexTupleDelete(page, offno);
            OffsetNumber newOff = PageAddItem(page, (Item)&placeholder,
                VAR_BLOCK_PLACEHOLDER_SIZE, offno, false, false);
            if (newOff != offno) {
                ereport(ERROR, (errmsg("VarBlockFreeChain: PageAddItem returned %u, expected %u", newOff, offno)));
            }
            MarkBufferDirty(buf);
        } else {
            GenericXLogState *state = GenericXLogStart(rel);
            Page walPage = GenericXLogRegisterBuffer(state, buf, GENERIC_XLOG_FULL_IMAGE);
            PageIndexTupleDelete(walPage, offno);
            OffsetNumber newOff = PageAddItem(walPage, (Item)&placeholder,
                VAR_BLOCK_PLACEHOLDER_SIZE, offno, false, false);
            if (newOff != offno) {
                GenericXLogAbort(state);
                ereport(ERROR, (errmsg("VarBlockFreeChain: PageAddItem returned %u, expected %u", newOff, offno)));
            }
            GenericXLogFinish(state);
        }
        VarBlockFsmUpdateIfMain(rel, forkNum, buf, building);

        UnlockReleaseBuffer(buf);
    }

    pfree(ctids);
}

/*
 * Vacuum cleanup: physically remove trailing placeholder chunks from VarBlock pages.
 *
 * Placeholder chunks are left behind by VarBlockFreeChain to preserve offset
 * numbers of other items on the same page.  Over time, placeholders accumulate
 * and waste line-pointer slots.  This function safely removes only those
 * placeholders at the end of a page, because deleting trailing items does not
 * change the offset numbers of preceding items.
 *
 * Reference: SP-GiST vacuumRedirectAndPlaceholder (spgvacuum.cpp).
 */
void VarBlockVacuumCleanup(Relation rel)
{
    BlockNumber numBlks = RelationGetNumberOfBlocks(rel);

    for (BlockNumber blkno = 0; blkno < numBlks; blkno++) {
        Buffer buf = ReadBufferExtended(rel, MAIN_FORKNUM, blkno, RBM_NORMAL, NULL);
        LockBuffer(buf, BUFFER_LOCK_EXCLUSIVE);
        Page page = BufferGetPage(buf);
        OffsetNumber maxoff = PageGetMaxOffsetNumber(page);

        /*
         * Scan backwards to find trailing placeholder chunks.
         * Only placeholders at the very end of the page can be safely removed,
         * because PageIndexMultiDelete compacts line pointers and would change
         * offset numbers of non-placeholder items that follow the deleted ones.
         */
        OffsetNumber firstTrailingPlaceholder = InvalidOffsetNumber;

        for (OffsetNumber off = maxoff; off >= FirstOffsetNumber; off = OffsetNumberPrev(off)) {
            ItemId iid = PageGetItemId(page, off);
            if (!ItemIdIsUsed(iid) || !ItemIdIsNormal(iid)) {
                break;
            }
            uint16 len = ItemIdGetLength(iid);
            if (len != VAR_BLOCK_PLACEHOLDER_SIZE) {
                break;
            }
            VarBlockChunkHeader *hdr = (VarBlockChunkHeader *)PageGetItem(page, iid);
            if (!VarBlockIsPlaceholder(hdr)) {
                break;
            }
            firstTrailingPlaceholder = off;
        }

        if (firstTrailingPlaceholder == InvalidOffsetNumber) {
            UnlockReleaseBuffer(buf);
            continue;
        }

        /* Collect trailing placeholder offset numbers. */
        int nDead = maxoff - firstTrailingPlaceholder + 1;
        OffsetNumber *itemnos = (OffsetNumber *)palloc(sizeof(OffsetNumber) * nDead);
        for (int i = 0; i < nDead; i++) {
            itemnos[i] = firstTrailingPlaceholder + i;
        }

        /* Physically delete trailing placeholders (safe: no non-placeholder follows). */
        GenericXLogState *state = GenericXLogStart(rel);
        Page walPage = GenericXLogRegisterBuffer(state, buf, GENERIC_XLOG_FULL_IMAGE);
        PageIndexMultiDelete(walPage, itemnos, nDead);
        GenericXLogFinish(state);

        pfree(itemnos);

        /* Update FSM so the reclaimed space is visible for future allocations. */
        VarBlockFsmUpdateIfMain(rel, MAIN_FORKNUM, buf, false);

        UnlockReleaseBuffer(buf);
    }
}
