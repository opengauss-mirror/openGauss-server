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
 * bm25posting.cpp
 *
 * IDENTIFICATION
 *        src/gausskernel/storage/access/datavec/bm25posting.cpp
 *
 * -------------------------------------------------------------------------
 */

#include "postgres.h"

#include "access/datavec/bm25.h"
#include "access/datavec/varblock.h"
#include "access/xact.h"
#include "commands/vacuum.h"
#include "miscadmin.h"
#include "storage/buf/bufmgr.h"
#include "storage/lmgr.h"
#include "utils/rel.h"
#include "utils/rel_gs.h"

/*
 * Online BM25 VarBlock maintenance. A published CTID stays reachable. A split
 * moves only a suffix into a new right sibling; a scan that already passed the
 * source has consumed the suffix under its share lock and saved the old link.
 */

static const Size POSTING_SIZE = BM25_POSTING_ITEM_ALIGNED_SIZE;

static VarBlockChunkHeader *PostingChunk(Page page, ItemPointerData pos)
{
    OffsetNumber off = ItemPointerGetOffsetNumber(&pos);
    if (off < FirstOffsetNumber || off > PageGetMaxOffsetNumber(page)) {
        elog(ERROR, "invalid BM25 posting offset %u", off);
    }
    ItemId id = PageGetItemId(page, off);
    if (!ItemIdIsNormal(id) || ItemIdGetLength(id) < sizeof(VarBlockChunkHeader)) {
        elog(ERROR, "invalid BM25 posting item at (%u,%u)", ItemPointerGetBlockNumber(&pos), off);
    }
    VarBlockChunkHeader *hdr = (VarBlockChunkHeader *)PageGetItem(page, id);
    if (hdr->level >= VAR_BLOCK_LEVELS || VarBlockSize(hdr->level) != ItemIdGetLength(id) ||
        hdr->payload_len % POSTING_SIZE != 0 || hdr->payload_len > ItemIdGetLength(id) - sizeof(*hdr)) {
        elog(ERROR, "invalid BM25 posting chunk at (%u,%u)", ItemPointerGetBlockNumber(&pos), off);
    }
    return hdr;
}

static inline char *PostingData(VarBlockChunkHeader *hdr)
{
    return (char *)hdr + sizeof(*hdr);
}

static inline uint32 PostingId(VarBlockChunkHeader *hdr, Size slot)
{
    /* The v2 header does not guarantee uint32 alignment for the payload. */
    uint32 id;
    errno_t rc = memcpy_s(&id, sizeof(id), PostingData(hdr) + slot * POSTING_SIZE, sizeof(id));
    securec_check(rc, "\0", "\0");
    return id;
}

static inline BM25TokenMetaPage PostingMeta(Page page, const BM25PageLocationInfo &location)
{
    return (BM25TokenMetaPage)PageGetItem(page, PageGetItemId(page, location.offno));
}

/* The logical lock is on the stable TokenMeta slot, not on its whole buffer.
 * Never acquire it while holding a buffer lock. Release it after one insertion
 * or one VACUUM chunk; resource-owner cleanup handles ERROR. */
static ItemPointerData LockPosting(Relation index, const BM25PageLocationInfo &location)
{
    ItemPointerData key;
    ItemPointerSet(&key, location.blkno, location.offno);
    LockTuple(index, &key, ExclusiveLock);
    return key;
}

static void CheckChainLength(int visited)
{
    if (visited > VARBLOCK_MAX_CHAIN_LENGTH) {
        elog(ERROR, "BM25 posting chain exceeds maximum length, possible cycle");
    }
    CHECK_FOR_INTERRUPTS();
}

/* Recycled slots normally arrive in increasing batches. A hint is only a
 * starting point: a concurrent split can move the target to its right, and a
 * deletion can invalidate the lower fence. Never cache a pointer into a page. */
struct PostingHint {
    ItemPointerData key;
    ItemPointerData head;
    ItemPointerData pos;
};

struct PostingHints {
    TransactionId xid;
    CommandId cid;
    RelFileNode node;
    PostingHint slots[64];
};

static PostingHint *GetPostingHint(Relation index, ItemPointerData key, ItemPointerData head)
{
    if (RelationIsPartition(index) || index->rd_aminfo == NULL) {
        return NULL;
    }
    FmgrInfo *fn = &index->rd_aminfo->aminsert;
    TransactionId xid = GetCurrentTransactionIdIfAny();
    if (!TransactionIdIsValid(xid) || fn->fn_mcxt == NULL) {
        return NULL;
    }
    if (fn->fn_extra == NULL) {
        fn->fn_extra = MemoryContextAllocZero(fn->fn_mcxt, sizeof(PostingHints));
    }
    PostingHints *hints = (PostingHints *)fn->fn_extra;
    CommandId cid = GetCurrentCommandId(false);
    if (hints->xid != xid || hints->cid != cid || !RelFileNodeEquals(hints->node, index->rd_node)) {
        errno_t rc = memset_s(hints, sizeof(*hints), 0, sizeof(*hints));
        securec_check(rc, "\0", "\0");
        hints->xid = xid;
        hints->cid = cid;
        hints->node = index->rd_node;
    }
    uint32 slot = ItemPointerGetBlockNumber(&key) * 31 + ItemPointerGetOffsetNumber(&key);
    PostingHint *hint = &hints->slots[slot % lengthof(hints->slots)];
    if (!ItemPointerIsValid(&hint->key) || !ItemPointerEquals(&hint->key, &key) ||
        !ItemPointerEquals(&hint->head, &head)) {
        hint->key = key;
        hint->head = head;
        hint->pos = head;
    }
    return hint;
}

/* Only live neighbours bound a gap. Within it, prefer the empty chunk whose
 * previous lower bound is closest to docId from below. Always filling the
 * first chunk repeatedly splits it on descending refills; filling the last
 * one instead does the same on ascending refills. */
static ItemPointerData FindPostingChunk(Relation index, ItemPointerData key, ItemPointerData head, uint32 docId)
{
    PostingHint *hint = GetPostingHint(index, key, head);
    ItemPointerData cur = hint == NULL ? head : hint->pos;
    ItemPointerData gap;
    uint32 bestDistance = BM25_INVALID_DOC_ID;
    Size gapRoom = 0;
    bool emptyGap = false;
    ItemPointerSetInvalid(&gap);
    for (int visited = 1;; visited++) {
        CheckChainLength(visited);
        Buffer buf = ReadBuffer(index, ItemPointerGetBlockNumber(&cur));
        LockBuffer(buf, BUFFER_LOCK_SHARE);
        VarBlockChunkHeader *hdr = PostingChunk(BufferGetPage(buf), cur);
        Size n = hdr->payload_len / POSTING_SIZE;
        ItemPointerData next = hdr->next_ctid;
        bool before = n > 0 && docId < PostingId(hdr, 0);
        /* Compaction leaves the former first ID in a vacated chunk. This
         * hint may be stale; it never permits skipping a live posting. */
        uint32 boundary = PostingId(hdr, n == 0 ? 0 : n - 1);
        bool reached = n > 0 && docId <= boundary;
        Size room = (VarBlockSize(hdr->level) - sizeof(*hdr) - hdr->payload_len) / POSTING_SIZE;
        UnlockReleaseBuffer(buf);
        if (visited == 1 && !ItemPointerEquals(&cur, &head) && (n == 0 || before)) {
            cur = head;
            continue;
        }
        if (reached) {
            /* In a gap either side is ordered. Avoid repeatedly filling the
             * small left chunk when its right sibling has more space. */
            if (before && ItemPointerIsValid(&gap) && (emptyGap || gapRoom >= room)) {
                cur = gap;
            }
            break;
        }
        if (n > 0) {
            ItemPointerSetInvalid(&gap);
            bestDistance = BM25_INVALID_DOC_ID;
        }
        uint32 distance = boundary <= docId ? docId - boundary : BM25_INVALID_DOC_ID;
        if (room > 0 && (!ItemPointerIsValid(&gap) || distance < bestDistance)) {
            gap = cur;
            gapRoom = room;
            emptyGap = n == 0;
            bestDistance = distance;
        }
        if (!ItemPointerIsValid(&next)) {
            cur = ItemPointerIsValid(&gap) ? gap : cur;
            break;
        }
        cur = next;
    }
    if (hint != NULL) {
        hint->pos = cur;
    }
    return cur;
}

static void InsertInChunk(VarBlockChunkHeader *hdr, const BM25TokenPostingItem &item)
{
    Size capacity = VarBlockSize(hdr->level) - sizeof(*hdr);
    Size lo = 0;
    Size hi = hdr->payload_len / POSTING_SIZE;
    if (hi != 0 && PostingId(hdr, hi - 1) < item.docId) {
        lo = hi;
    }
    while (lo < hi) {
        Size mid = lo + (hi - lo) / 2;
        if (PostingId(hdr, mid) < item.docId) {
            lo = mid + 1;
        } else {
            hi = mid;
        }
    }
    Size offset = lo * POSTING_SIZE;
    char *dest = PostingData(hdr) + offset;
    if (offset < hdr->payload_len) {
        if (PostingId(hdr, lo) == item.docId) {
            elog(ERROR, "duplicate BM25 posting for docId %u; reindex required", item.docId);
        }
        errno_t rc = memmove_s(dest + POSTING_SIZE, capacity - offset - POSTING_SIZE, dest, hdr->payload_len - offset);
        securec_check(rc, "\0", "\0");
    }
    errno_t rc = memcpy_s(dest, capacity - offset, &item, sizeof(item));
    securec_check(rc, "\0", "\0");
    hdr->payload_len += POSTING_SIZE;
}

static Buffer SplitPostingChunk(Relation index, GenericXLogState *state, BM25TokenMetaPage meta, Buffer buf,
    VarBlockChunkHeader *left, const BM25TokenPostingItem &item)
{
    Size n = left->payload_len / POSTING_SIZE;
    bool isTail = !ItemPointerIsValid(&left->next_ctid);
    bool append = isTail && PostingId(left, n - 1) < item.docId;
    /* Recycled IDs can keep splitting a hot interior range. Give its new
     * sibling the same growth opportunity as a tail append. */
    int level = Min(left->level + 1, VAR_BLOCK_LEVELS - 1);
    ItemPointerData pos;
    Buffer rightBuf = VarBlockReserveChunk(index, state, buf, level, &pos);
    VarBlockChunkHeader *right = PostingChunk(GenericXLogRegisterBuffer(state, rightBuf, 0), pos);
    right->next_ctid = left->next_ctid;
    left->next_ctid = pos;
    if (isTail) {
        meta->postingChainTail = pos;
    }
    if (!append) {
        Size cut = (n / 2) * POSTING_SIZE;
        right->payload_len = left->payload_len - cut;
        errno_t rc = memcpy_s(PostingData(right), VarBlockSize(level) - sizeof(*right),
            PostingData(left) + cut, right->payload_len);
        securec_check(rc, "\0", "\0");
        left->payload_len = cut;
    }
    InsertInChunk(append || item.docId >= PostingId(right, 0) ? right : left, item);
    return rightBuf;
}

static Buffer LockPostingBuffer(Relation index, BlockNumber block)
{
    Buffer buf = ReadBuffer(index, block);
    LockBuffer(buf, BUFFER_LOCK_EXCLUSIVE);
    return buf;
}

static ItemPointerData RefreshPostingTail(Relation index, ItemPointerData tail)
{
    tail = VarBlockFindTailCtid(index, MAIN_FORKNUM, &tail);
    if (!ItemPointerIsValid(&tail)) {
        elog(ERROR, "invalid BM25 posting tail; reindex required");
    }
    return tail;
}

void BM25InsertPosting(Relation index, const BM25PageLocationInfo &location, const BM25TokenPostingItem &item,
    float score)
{
    ItemPointerData key = LockPosting(index, location);
    Buffer metaBuf = LockPostingBuffer(index, location.blkno);
    BM25TokenMetaPage current = PostingMeta(BufferGetPage(metaBuf), location);
    ItemPointerData head = current->postingChainHead;
    ItemPointerData tail = ItemPointerIsValid(&current->postingChainTail) ? current->postingChainTail : head;
    ItemPointerData pos = tail;
    Buffer buf = InvalidBuffer;
    if (ItemPointerIsValid(&head)) {
        buf = LockPostingBuffer(index, ItemPointerGetBlockNumber(&pos));
        VarBlockChunkHeader *last = PostingChunk(BufferGetPage(buf), pos);
        bool stale = ItemPointerIsValid(&last->next_ctid);
        if (stale || (!ItemPointerEquals(&head, &tail) &&
            (last->payload_len == 0 || item.docId < PostingId(last, 0)))) {
            UnlockReleaseBuffer(buf);
            LockBuffer(metaBuf, BUFFER_LOCK_UNLOCK);
            if (stale) {
                tail = RefreshPostingTail(index, tail);
            }
            pos = FindPostingChunk(index, key, head, item.docId);
            LockBuffer(metaBuf, BUFFER_LOCK_EXCLUSIVE);
            buf = LockPostingBuffer(index, ItemPointerGetBlockNumber(&pos));
        }
    }

    GenericXLogState *state = GenericXLogStart(index);
    BM25TokenMetaPage meta = PostingMeta(GenericXLogRegisterBuffer(state, metaBuf, 0), location);
    Buffer reserved = InvalidBuffer;
    if (!ItemPointerIsValid(&head)) {
        reserved = VarBlockReserveChunk(index, state, InvalidBuffer, 0, &pos);
        buf = reserved;
        meta->postingChainHead = pos;
        tail = pos;
    }
    meta->postingChainTail = tail;
    VarBlockChunkHeader *hdr = PostingChunk(GenericXLogRegisterBuffer(state, buf, 0), pos);
    if (hdr->payload_len + POSTING_SIZE <= VarBlockSize(hdr->level) - sizeof(*hdr)) {
        InsertInChunk(hdr, item);
    } else {
        reserved = SplitPostingChunk(index, state, meta, buf, hdr, item);
    }
    meta->docCount++;
    meta->maxScore = Max(meta->maxScore, score);
    GenericXLogFinish(state);
    if (buf != reserved) {
        UnlockReleaseBuffer(buf);
    }
    UnlockReleaseBuffer(metaBuf);
    if (BufferIsValid(reserved)) {
        VarBlockFinishReservation(index, reserved);
    }
    UnlockTuple(index, &key, ExclusiveLock);
}

/* A pending insertion may not have reached this term, or a previous VACUUM
 * may already have logged the removal. Consumed targets are not a df delta. */
static void SkipAbsentTargets(const BM25DeleteTarget *ids, size_t count, size_t &done, uint32 until)
{
    while (done < count && ids[done].docId < until) {
        if (!ids[done].allowMissing) {
            elog(ERROR, "missing BM25 posting for docId %u; reindex required", ids[done].docId);
        }
        ++done;
    }
}

static size_t CompactPostingChunk(VarBlockChunkHeader *hdr, const BM25DeleteTarget *ids, size_t count, size_t &done)
{
    size_t removed = 0;
    Size n = hdr->payload_len / POSTING_SIZE;
    char *data = PostingData(hdr);
    for (Size i = 0; i < n; i++) {
        uint32 id = PostingId(hdr, i);
        SkipAbsentTargets(ids, count, done, id);
        if (done < count && id == ids[done].docId) {
            ++done;
            ++removed;
        } else if (removed != 0) {
            errno_t rc = memcpy_s(data + (i - removed) * POSTING_SIZE, POSTING_SIZE, data + i * POSTING_SIZE,
                POSTING_SIZE);
            securec_check(rc, "\0", "\0");
        }
    }
    hdr->payload_len -= removed * POSTING_SIZE;
    return removed;
}

void BM25DeletePostings(Relation index, const BM25PageLocationInfo &location, ItemPointerData cur,
    const BM25DeleteTarget *docIds, size_t count)
{
    size_t done = 0;
    int visited = 0;
    while (done < count && ItemPointerIsValid(&cur)) {
        CheckChainLength(++visited);
        vacuum_delay_point();
        Buffer buf = ReadBuffer(index, ItemPointerGetBlockNumber(&cur));
        LockBuffer(buf, BUFFER_LOCK_SHARE);
        VarBlockChunkHeader *readHdr = PostingChunk(BufferGetPage(buf), cur);
        Size n = readHdr->payload_len / POSTING_SIZE;
        if (n == 0 || PostingId(readHdr, n - 1) < docIds[done].docId) {
            cur = readHdr->next_ctid;
            UnlockReleaseBuffer(buf);
            continue;
        }
        UnlockReleaseBuffer(buf);

        /* A split may have intervened. Re-read both the contents and the link
         * under the writer locks, never publish a pre-lock copy of the chain. */
        ItemPointerData key = LockPosting(index, location);
        Buffer metaBuf = ReadBuffer(index, location.blkno);
        LockBuffer(metaBuf, BUFFER_LOCK_EXCLUSIVE);
        buf = ReadBuffer(index, ItemPointerGetBlockNumber(&cur));
        LockBuffer(buf, BUFFER_LOCK_EXCLUSIVE);
        GenericXLogState *state = GenericXLogStart(index);
        BM25TokenMetaPage meta = PostingMeta(GenericXLogRegisterBuffer(state, metaBuf, 0), location);
        VarBlockChunkHeader *hdr = PostingChunk(GenericXLogRegisterBuffer(state, buf, 0), cur);
        size_t removed = CompactPostingChunk(hdr, docIds, count, done);
        cur = hdr->next_ctid;
        if (removed > meta->docCount) {
            elog(ERROR, "BM25 posting count underflow; reindex required");
        }
        if (removed != 0) {
            meta->docCount -= removed;
            GenericXLogFinish(state);
        } else {
            GenericXLogAbort(state);
        }
        UnlockReleaseBuffer(buf);
        UnlockReleaseBuffer(metaBuf);
        UnlockTuple(index, &key, ExclusiveLock);
    }
    SkipAbsentTargets(docIds, count, done, BM25_INVALID_DOC_ID);
}
