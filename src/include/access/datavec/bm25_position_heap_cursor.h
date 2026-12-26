/*
 * openGauss is licensed under Mulan PSL v2.
 * See http://license.coscl.org.cn/MulanPSL2.
 */
#ifndef BM25_POSITION_HEAP_CURSOR_H
#define BM25_POSITION_HEAP_CURSOR_H

#include <array>

#include "postgres.h"
#include "access/datavec/bm25_position_scan.h"
#include "access/htup.h"
#include "miscadmin.h"
#include "storage/buf/bufmgr.h"

namespace bm25_position {

// Enumerate possible visible heap rows without requiring any query term.
// Index postings identify HOT roots, not the t_self of the visible HOT member.
// Cache root offset values, not tuple addresses. The page is unpinned before
// returning a key; admission must check it against the same statement MVCC
// snapshot with Bm25FetchPositionHeapTuple before evaluating the SQL qualifier.
class HeapRootKeyCursor final : public KeyCursor {
public:
    HeapRootKeyCursor(Relation relation, ScanCounters&, std::uint64_t& rootPageVisits)
        : relation_(relation), rootPageVisits_(rootPageVisits), blockCount_(RelationGetNumberOfBlocks(relation))
    {}

    ~HeapRootKeyCursor() override = default;

    HeapRootKeyCursor(const HeapRootKeyCursor&) = delete;
    HeapRootKeyCursor& operator=(const HeapRootKeyCursor&) = delete;

    // No buffer pin or content lock survives LoadPage or requires C++ cleanup.
    void Close()
    {
        cached_ = false;
        count_ = next_ = 0;
        exhausted_ = true;
    }

    BlockNumber BlockCount() const
    {
        return blockCount_;
    }

    ScanStep Seek(RowKey target, RowKey& found) override
    {
        CHECK_FOR_INTERRUPTS();
        if (failed_ || (hasTarget_ && target < lastTarget_)) {
            failed_ = true;
            return ScanStep::Error;
        }
        hasTarget_ = true;
        lastTarget_ = target;
        if (exhausted_) {
            return ScanStep::End;
        }

        // A seek can point at the boundary before offset 1, or past the heap.
        // Normalize that boundary rather than treating it as a stored root key.
        const std::uint64_t requestedBlock = target >> 16;
        if (requestedBlock >= blockCount_) {
            Close();
            return ScanStep::End;
        }
        BlockNumber block = static_cast<BlockNumber>(requestedBlock);
        OffsetNumber offset = static_cast<OffsetNumber>(target & 0xffff);
        if (offset == InvalidOffsetNumber) {
            offset = FirstOffsetNumber;
        }
        // An earlier seek may have crossed empty pages and returned a later
        // root. Repeated or intermediate targets must retain that cached root.
        if (cached_ && block < block_) {
            block = block_;
            offset = FirstOffsetNumber;
        }

        for (;;) {
            CHECK_FOR_INTERRUPTS();
            if (block >= blockCount_) {
                Close();
                return ScanStep::End;
            }
            if ((!cached_ || block != block_) && !LoadPage(block)) {
                failed_ = true;
                return ScanStep::Error;
            }
            while (next_ < count_ && roots_[next_] < offset) {
                ++next_;
            }
            if (next_ < count_) {
                std::uint32_t checkedBlock = 0;
                std::uint16_t checkedOffset = 0;
                if (!EncodeHeapRootKey(block_, roots_[next_], &found) || found < target ||
                    !DecodeHeapRootKey(found, &checkedBlock, &checkedOffset) ||
                    checkedBlock != block_ || checkedOffset != roots_[next_]) {
                    failed_ = true;
                    return ScanStep::Error;
                }
                return ScanStep::Found;
            }
            ++block;
            offset = FirstOffsetNumber;
        }
    }

private:
    static constexpr std::size_t ROOT_CAPACITY = BLCKSZ / sizeof(ItemIdData);
    static_assert(ROOT_CAPACITY <= UINT16_MAX, "heap root offsets must fit the index row key");

    bool LoadPage(BlockNumber block)
    {
        cached_ = false;
        count_ = next_ = 0;
        const Buffer buffer = ReadBuffer(relation_, block);
        if (!BufferIsValid(buffer)) {
            return false;
        }
        block_ = block;
        ++rootPageVisits_;
        LockBuffer(buffer, BUFFER_LOCK_SHARE);
        Page page = BufferGetPage(buffer);
        const OffsetNumber maxOffset = PageGetMaxOffsetNumber(page);
        const bool valid = static_cast<std::size_t>(maxOffset) <= ROOT_CAPACITY;
        if (valid) {
            // No allocations, interrupts, expression evaluation or tuple
            // visibility checks run while holding the page content lock.
            for (OffsetNumber offset = FirstOffsetNumber; offset <= maxOffset; ++offset) {
                ItemId item = PageGetItemId(page, offset);
                if (ItemIdIsRedirected(item) || (ItemIdIsNormal(item) &&
                    !HeapTupleHeaderIsHeapOnly(reinterpret_cast<HeapTupleHeader>(PageGetItem(page, item))))) {
                    roots_[count_++] = offset;
                }
            }
        }
        LockBuffer(buffer, BUFFER_LOCK_UNLOCK);
        ReleaseBuffer(buffer);
        cached_ = valid;
        return valid;
    }

    Relation relation_;
    std::uint64_t& rootPageVisits_;
    const BlockNumber blockCount_;
    BlockNumber block_ = InvalidBlockNumber;
    std::array<OffsetNumber, ROOT_CAPACITY> roots_{};
    std::size_t count_ = 0;
    std::size_t next_ = 0;
    RowKey lastTarget_ = 0;
    bool hasTarget_ = false;
    bool exhausted_ = false;
    bool failed_ = false;
    bool cached_ = false;
};

} // namespace bm25_position

#endif
