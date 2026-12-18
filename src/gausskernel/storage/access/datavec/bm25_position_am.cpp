/*
 * Copyright (c) 2026 Huawei Technologies Co., Ltd.
 * openGauss is licensed under Mulan PSL v2.
 * http://license.coscl.org.cn/MulanPSL2
 */

#include "postgres.h"

#include <cstring>
#include <memory>
#include <new>
#include <limits>
#include <unordered_set>

#include "access/datavec/bm25.h"
#include "access/datavec/bm25_aux_index.h"
#include "access/datavec/bm25_aux_position.h"
#include "access/datavec/bm25_position_am.h"
#include "access/datavec/bm25_position_catalog.h"
#include "access/datavec/bm25_position_copy_stats.h"
#include "access/datavec/bm25_position_document.h"
#include "access/datavec/bm25_position_tile.h"
#include "access/datavec/bm25_posting_tree.h"
#include "access/datavec/varblock.h"
#include "access/heapam.h"
#include "access/nbtree.h"
#include "access/tableam.h"
#include "access/xlog.h"
#include "catalog/index.h"
#include "catalog/pg_collation.h"
#include "catalog/pg_operator.h"
#include "catalog/pg_type.h"
#include "ddes/dms/ss_common_attr.h"
#include "executor/tuptable.h"
#include "knl/knl_instance.h"
#include "mb/pg_wchar.h"
#include "miscadmin.h"
#include "pgxc/pgxc.h"
#include "postmaster/bgworker.h"
#include "storage/buf/bufmgr.h"
#include "storage/lmgr.h"
#include "storage/sharedfileset.h"
#include "utils/builtins.h"
#include "utils/memutils.h"
#include "utils/snapmgr.h"
#include "utils/tuplesort.h"

namespace bm25_position {

struct CopyWriteStats {
    uint64 tileUpdates;
    uint64 tileAllocations;
    uint64 fullSpills;
    uint64 rangeSpills;
    uint64 oversizedSeals;
    uint64 sealedBlocks;
    uint64 appendAttempts;
    uint64 appendSuccesses;
    uint64 sealedAppends;
    uint64 newSegments;
    uint64 directoryMerges;
    uint64 postingMerges;
    uint64 rewritePostings;
    uint64 rewritePostingBytes;
    uint64 rewriteDirectoryBytes;
    uint64 reclaimedSlots;
    uint64 reclaimedBytes;
    PostingTreeWriteStats tree;
};

static THR_LOCAL CopyWriteStats* copyWriteStats = nullptr;

CopyWriteStats* BeginCopyWriteStats()
{
    if (!u_sess->attr.attr_common.log_statement_stats || copyWriteStats != nullptr) {
        return nullptr;
    }
    copyWriteStats = static_cast<CopyWriteStats*>(palloc0(sizeof(CopyWriteStats)));
    return copyWriteStats;
}

void EndCopyWriteStats(CopyWriteStats* stats, bool report)
{
    if (stats == nullptr) {
        return;
    }
    Assert(copyWriteStats == stats);
    const CopyWriteStats totals = *stats;
    copyWriteStats = nullptr;
    pfree(stats);
    if (!report || (totals.tileUpdates + totals.tileAllocations + totals.sealedBlocks + totals.appendSuccesses +
        totals.newSegments + totals.tree.deltaAppends + totals.tree.nodesCreated == 0)) {
        return;
    }
    elog(INFO, "BM25 position writes: tile_updates=" UINT64_FORMAT " tile_allocations=" UINT64_FORMAT
        " full_spills=" UINT64_FORMAT " range_spills=" UINT64_FORMAT " oversized_seals=" UINT64_FORMAT
        " sealed_blocks=" UINT64_FORMAT " append_attempts=" UINT64_FORMAT " append_successes=" UINT64_FORMAT
        " sealed_appends=" UINT64_FORMAT " new_segments=" UINT64_FORMAT " directory_merges=" UINT64_FORMAT
        " posting_merges=" UINT64_FORMAT " rewrite_postings=" UINT64_FORMAT " rewrite_posting_bytes=" UINT64_FORMAT
        " rewrite_directory_bytes=" UINT64_FORMAT " reclaimed_slots=" UINT64_FORMAT " reclaimed_bytes=" UINT64_FORMAT,
        totals.tileUpdates, totals.tileAllocations, totals.fullSpills, totals.rangeSpills, totals.oversizedSeals,
        totals.sealedBlocks, totals.appendAttempts, totals.appendSuccesses, totals.sealedAppends, totals.newSegments,
        totals.directoryMerges, totals.postingMerges, totals.rewritePostings, totals.rewritePostingBytes,
        totals.rewriteDirectoryBytes, totals.reclaimedSlots, totals.reclaimedBytes);
    elog(INFO, "BM25 posting tree: node_reads=" UINT64_FORMAT " node_writes=" UINT64_FORMAT
        " nodes_created=" UINT64_FORMAT " delta_appends=" UINT64_FORMAT " delta_conflicts=" UINT64_FORMAT
        " leaf_repacks=" UINT64_FORMAT " leaf_splits=" UINT64_FORMAT " internal_splits=" UINT64_FORMAT
        " root_promotions=" UINT64_FORMAT " posting_blocks_written=" UINT64_FORMAT
        " postings_rewritten=" UINT64_FORMAT " posting_bytes_rewritten=" UINT64_FORMAT,
        totals.tree.nodeReads, totals.tree.nodeWrites, totals.tree.nodesCreated, totals.tree.deltaAppends,
        totals.tree.deltaConflicts, totals.tree.leafRepacks, totals.tree.leafSplits, totals.tree.internalSplits,
        totals.tree.rootPromotions, totals.tree.postingBlocksWritten, totals.tree.postingsRewritten,
        totals.tree.postingBytesRewritten);
}

namespace {

constexpr size_t BUILD_BATCH_BYTES = 16 * 1024 * 1024;
constexpr size_t POSTING_TARGET_BYTES = 64 * 1024;
constexpr size_t POSTINGS_PER_BLOCK = 128;
constexpr uint64_t MAX_COMPACTION_PAGE_VISITS = 128 * 1024;
// Requires recovery, replay and promotion tests with reuse enabled.
constexpr bool ENABLE_POSITION_PAGE_REUSE = false;
constexpr size_t POSITION_RETIRE_BATCH = 512;
constexpr size_t POSITION_RECLAIM_BATCH = 64;
using TermPostings = std::map<std::string, std::vector<BlockPosting>>;

using TermSegments = std::vector<std::vector<BlockDirectoryEntry>>;

struct BuildState {
    Relation heap = nullptr;
    Relation auxiliary = nullptr;
    LoadedAnalyzer analyzer;
    MemoryContext tupleContext;
    TermPostings batch;
    AnalyzedText document;
    size_t batchBytes = 0;
    double indexed = 0;
    uint64_t documents = 0;
    uint64_t totalTerms = 0;
};

struct RemovedCorpusCounts {
    uint64_t documents = 0;
    uint64_t totalTerms = 0;
    std::unordered_set<RowKey> keys;
};

template <typename T>
struct ContextObject {
    MemoryContextCallback callback;
    T value;
};

template <typename T>
void DestroyContextObject(std::shared_ptr<void> handle)
{
    auto* storage = static_cast<ContextObject<T>*>(handle.get());
    storage->~ContextObject<T>();
}

template <typename T>
T& NewContextObject(MemoryContext context)
{
    void* storage = MemoryContextAlloc(context, sizeof(ContextObject<T>));
    auto* object = new (storage) ContextObject<T>{};
    object->callback.func = DestroyContextObject<T>;
    object->callback.arg = std::shared_ptr<void>(std::shared_ptr<void>(), object);
    MemoryContextRegisterResetCallback(context, &object->callback);
    return object->value;
}

static void RaiseCorruption(Relation index)
{
    ereport(ERROR, (errcode(ERRCODE_INDEX_CORRUPTED),
        errmsg("invalid positional BM25 directory in index \"%s\"", RelationGetRelationName(index))));
}

static void RaiseLimit()
{
    ereport(ERROR, (errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
        errmsg("positional BM25 index data exceeds a storage limit")));
}

static bool AddCorpusCounts(uint64_t& documents, uint64_t& totalTerms, uint64_t addedDocuments,
    uint64_t addedTerms)
{
    if (documents > UINT64_MAX - addedDocuments || totalTerms > UINT64_MAX - addedTerms) {
        return false;
    }
    documents += addedDocuments;
    totalTerms += addedTerms;
    return true;
}

static DirectoryRef ToDirectoryRef(const StorageExtent& extent)
{
    DirectoryRef ref;
    ref.firstBlock = extent.firstBlock;
    ref.bytes = extent.byteSize;
    ref.slot = extent.firstSlot;
    return ref;
}

static StorageExtent AsExtent(const DirectoryRef& ref)
{
    return StorageExtent(ref.firstBlock, ref.bytes, ref.slot);
}

static void RetirePacked(std::vector<StorageExtent>* retired, const StorageExtent& extent)
{
    if (retired != nullptr && extent.firstSlot != 0 && retired->size() < POSITION_RETIRE_BATCH) {
        retired->push_back(extent);
    }
}

static void ReadDirectoryRef(Relation index, const StorageRoot& root, const DirectoryRef& ref,
    std::vector<uint8_t>& data, ScanCounters* counters = nullptr, PositionIOBudget* budget = nullptr)
{
    StorageRoot record = root;
    record.directory = AsExtent(ref);
    ReadPositionDirectory(index, record, data, counters, budget);
}

static bool ReadTermSlot(Relation index, const StorageRoot& root, const DirectoryRef& slot,
    std::vector<DirectoryRef>& refs, ScanCounters* counters = nullptr)
{
    std::vector<uint8_t> bytes;
    ReadDirectoryRef(index, root, slot, bytes, counters);
    if (!DecodeTermSlot(PostingBlockBytes(bytes), refs)) {
        return false;
    }
    refs.erase(std::remove_if(refs.begin(), refs.end(), [](const DirectoryRef& ref) { return ref.Empty(); }),
        refs.end());
    return !refs.empty();
}

struct BucketDirectory {
    TermSlotBucket slots;
    TermBucket legacy;
};

static bool ReadBucket(Relation index, const StorageRoot& root, const TermDirectory& directory, size_t number,
    BucketDirectory& bucket, ScanCounters* counters = nullptr)
{
    if (directory.HasDiskHashBuckets()) {
        ReadPositionDiskHashBucket(index, root, directory, number, bucket.slots, counters);
        return true;
    }
    const DirectoryRef ref = directory.HasStableBucketHeads() ?
        ReadPositionBucketHead(index, directory, number, counters) : directory.buckets[number];
    if (ref.Empty()) {
        return true;
    }
    std::vector<uint8_t> bytes;
    ReadDirectoryRef(index, root, ref, bytes, counters);
    const PostingBlockBytes source(bytes);
    return IsTermSlotBucket(source) ? DecodeTermSlotBucket(number, source, bucket.slots) :
        DecodeTermBucket(number, source, bucket.legacy);
}

static bool ReadAppendSegment(Relation index, const StorageRoot& root, const AppendDirectory& anchor,
    std::vector<BlockDirectoryEntry>& blocks, ScanCounters* counters, PositionIOBudget* budget,
    std::vector<StorageExtent>* retired = nullptr)
{
    std::vector<uint8_t> bytes;
    if (!anchor.base.Empty()) {
        ReadDirectoryRef(index, root, anchor.base, bytes, counters, budget);
        if (!DecodeTermSegment(PostingBlockBytes(bytes), blocks)) {
            return false;
        }
        RetirePacked(retired, AsExtent(anchor.base));
    }
    const size_t baseSize = blocks.size();
    blocks.resize(baseSize + anchor.totalEntries);
    size_t left = anchor.totalEntries;
    size_t take = anchor.tailEntries;
    RowKey last = anchor.lastKey;
    RowKey nextFirst = 0;
    DirectoryRef ref = anchor.tail;
    // The anchor captures the published tail prefix. A later writer can only
    // extend that prefix, and predecessor chunks were full when linked.
    while (left != 0) {
        CHECK_FOR_INTERRUPTS();
        if (ref.Empty() || take > left) {
            return false;
        }
        AppendDirectoryChunk chunk;
        ReadDirectoryRef(index, root, ref, bytes, counters, budget);
        if (!DecodeAppendDirectoryChunk(PostingBlockBytes(bytes), chunk) || chunk.entries.size() < take ||
            (last != 0 && chunk.entries[take - 1].header.lastKey != last) ||
            (nextFirst != 0 && chunk.entries[take - 1].header.lastKey >= nextFirst)) {
            return false;
        }
        RetirePacked(retired, AsExtent(ref));
        left -= take;
        std::copy_n(chunk.entries.begin(), take, blocks.begin() + baseSize + left);
        nextFirst = chunk.entries.front().header.firstKey;
        last = 0;
        take = POSITION_APPEND_CHUNK_ENTRIES;
        ref = chunk.previous;
    }
    return ref.Empty() && (baseSize == 0 || blocks[baseSize - 1].header.lastKey < nextFirst);
}

static bool ReadSegmentRefs(Relation index, const StorageRoot& root, const std::vector<DirectoryRef>& refs,
    TermSegments& segments, ScanCounters* counters = nullptr, PositionIOBudget* budget = nullptr,
    std::vector<StorageExtent>* retired = nullptr, std::vector<uint8_t> bytes = {})
{
    TermSegments decoded(refs.size());
    for (size_t i = 0; i < refs.size(); ++i) {
        if (i != 0 || bytes.empty()) {
            ReadDirectoryRef(index, root, refs[i], bytes, counters, budget);
        }
        const PostingBlockBytes source(bytes);
        AppendDirectory anchor;
        const bool valid = IsAppendDirectory(source) ?
            DecodeAppendDirectory(source, anchor) &&
                ReadAppendSegment(index, root, anchor, decoded[i], counters, budget, retired) :
            DecodeTermSegment(source, decoded[i]);
        if (!valid) {
            return false;
        }
        RetirePacked(retired, AsExtent(refs[i]));
    }
    segments.swap(decoded);
    return true;
}

static bool ReadPossibleTileDirectory(Relation index, const StorageRoot& root, const DirectoryRef& ref,
    std::vector<uint8_t>& bytes, ScanCounters* counters = nullptr, PositionIOBudget* budget = nullptr)
{
    if (ref.slot == 0 || ref.bytes != POSITION_TILE_DIRECTORY_BYTES) {
        return false;
    }
    // P5S3 is variable length, so a sealed segment can have this same wire size.
    ReadDirectoryRef(index, root, ref, bytes, counters, budget);
    return IsTileRangeDirectory(PostingBlockBytes(bytes));
}

static bool CaptureTiles(Relation index, const StorageRoot& root, PostingBlockBytes directory,
    PositionTileSnapshots& snapshots, std::vector<BlockDirectoryEntry>& entries, ScanCounters* counters = nullptr,
    PositionIOBudget* budget = nullptr)
{
    TileRanges ranges;
    if (!DecodeTileRanges(directory, ranges)) {
        return false;
    }
    std::vector<uint8_t> bytes;
    for (const TileRange& range : ranges) {
        ReadDirectoryRef(index, root, range.tile, bytes, counters, budget);
        BlockDirectoryEntry entry;
        entry.block = PositionAddress(range.tile.firstBlock, range.tile.slot);
        PostingBlockData data;
        if (!TilePostingData(PostingBlockBytes(bytes), data, entry.header) ||
            TileRangeForKey(entry.header.firstKey) != range.range ||
            !snapshots.emplace(entry.block, std::move(data)).second) {
            return false;
        }
        entries.push_back(std::move(entry));
    }
    std::sort(entries.begin(), entries.end(), [](const BlockDirectoryEntry& l, const BlockDirectoryEntry& r) {
        return l.header.firstKey < r.header.firstKey;
    });
    return true;
}

static bool PopulateBlockImpacts(const PostingBlockData& data, BlockDirectoryEntry& entry)
{
    if (entry.header.postingCount <= 1) {
        return true;
    }
    std::vector<PostingBlockRowStats> stats;
    if (!DecodePostingBlockStats(entry.header, PostingBlockBytes(data.stats), &stats)) {
        return false;
    }
    entry.impacts = BuildBlockImpacts(stats);
    return true;
}

static StorageExtent WriteRootDirectory(Relation index, const TermDirectory& directory)
{
    std::vector<uint8_t> bytes;
    if (!EncodeTermDirectory(directory, bytes)) {
        RaiseLimit();
    }
    // Metapage anchors keep the existing extent format.
    return WritePositionDirectory(index, bytes, nullptr, false);
}

static DirectoryRef WriteBucket(Relation index, size_t number, const TermSlotBucket& bucket)
{
    if (bucket.empty()) {
        return DirectoryRef();
    }
    std::vector<uint8_t> bytes;
    if (!EncodeTermSlotBucket(number, bucket, bytes)) {
        RaiseLimit();
    }
    return ToDirectoryRef(WritePositionDirectory(index, bytes));
}

static std::vector<uint8_t> TermSlotBytes(const std::vector<DirectoryRef>& refs)
{
    std::vector<uint8_t> bytes;
    if (!EncodeTermSlot(refs, bytes)) {
        RaiseLimit();
    }
    return bytes;
}

static DirectoryRef WriteTermSlot(Relation index, const std::vector<DirectoryRef>& refs, bool building = false)
{
    const DirectoryRef slot = ToDirectoryRef(WritePositionDirectory(index, TermSlotBytes(refs), nullptr, true, building));
    if (slot.slot == 0) {
        RaiseLimit();
    }
    return slot;
}

static DirectoryRef WriteSegmentDirectory(Relation index, const std::vector<BlockDirectoryEntry>& blocks,
    PositionIOBudget* budget, bool building = false)
{
    if (blocks.empty()) {
        return DirectoryRef();
    }
    std::vector<uint8_t> directory;
    if (!EncodeTermSegment(blocks, directory)) {
        RaiseLimit();
    }
    return ToDirectoryRef(WritePositionDirectory(index, directory, budget, true, building));
}

class PostingWriter {
public:
    explicit PostingWriter(Relation index, PositionIOBudget* budget = nullptr, bool building = false,
        CopyWriteStats* rewriteStats = nullptr)
        : index_(index), budget_(budget), building_(building), rewriteStats_(rewriteStats) {}

    void Add(const BlockPosting& posting)
    {
        // Count worst-case wire bytes to keep a batch bounded without clipping a posting.
        const size_t estimate = 40 + posting.positions.size() * 10;
        if (!pending_.empty() && (pending_.size() == POSTINGS_PER_BLOCK ||
            pendingBytes_ + estimate > POSTING_TARGET_BYTES)) {
            Flush();
        }
        pending_.push_back(posting);
        pendingBytes_ += estimate;
    }

    DirectoryRef Finish()
    {
        Flush();
        const auto ref = WriteSegmentDirectory(index_, blocks_, budget_, building_);
        blocks_.clear();
        return ref;
    }

    bool SegmentFull() const
    {
        constexpr size_t maxBlocks =
            (POSITION_DIRECTORY_MAX_BYTES - 8) / directory_detail::SLOTTED_BLOCK_ENTRY_BYTES;
        return blocks_.size() + !pending_.empty() >= maxBlocks;
    }

    std::vector<BlockDirectoryEntry> FinishBlocks()
    {
        Flush();
        return std::move(blocks_);
    }

private:
    void Flush()
    {
        if (pending_.empty()) {
            return;
        }
        PostingBlockData data;
        if (!EncodePostingBlock(pending_, &data)) {
            RaiseLimit();
        }
        BlockDirectoryEntry entry;
        WritePositionPostingBlock(index_, data, entry, budget_, building_);
        entry.impacts = BuildBlockImpacts(pending_);
        if (rewriteStats_ != nullptr) {
            rewriteStats_->rewritePostings += pending_.size();
            rewriteStats_->rewritePostingBytes += data.header.size() + data.keys.size() + data.stats.size() +
                data.positions.size();
        }
        blocks_.push_back(std::move(entry));
        pending_.clear();
        pendingBytes_ = 0;
    }

    Relation index_;
    PositionIOBudget* budget_;
    bool building_;
    CopyWriteStats* rewriteStats_;
    std::vector<BlockPosting> pending_;
    std::vector<BlockDirectoryEntry> blocks_;
    size_t pendingBytes_ = 0;
};

static std::vector<BlockDirectoryEntry> WriteSortedBlocks(Relation index, std::vector<BlockPosting>& postings)
{
    std::sort(postings.begin(), postings.end(), [](const BlockPosting& left, const BlockPosting& right) {
        return left.key < right.key;
    });
    PostingWriter writer(index);
    uint64_t previous = 0;
    const BlockPosting* prior = nullptr;
    for (const auto& posting : postings) {
        if (posting.key == previous) {
            if (prior == nullptr || posting.documentLength != prior->documentLength ||
                PostingFrequency(posting) != PostingFrequency(*prior) || posting.positions != prior->positions) {
                RaiseCorruption(index);
            }
            continue;
        }
        writer.Add(posting);
        previous = posting.key;
        prior = &posting;
    }
    return writer.FinishBlocks();
}

static bool CanRemove(RowKey key, IndexBulkDeleteCallback callback, void* state)
{
    if (callback == nullptr) {
        return false;
    }
    uint32_t block = 0;
    uint16_t offset = 0;
    if (!DecodeHeapRootKey(key, &block, &offset)) {
        ereport(ERROR, (errcode(ERRCODE_INDEX_CORRUPTED), errmsg("invalid positional BM25 heap key")));
    }
    ItemPointerData tid;
    ItemPointerSet(&tid, block, offset);
    return callback(&tid, state, InvalidOid, InvalidBktId);
}

static DirectoryRef RewriteTerm(Relation index, const StorageRoot& root, const std::vector<DirectoryRef>& refs,
    IndexBulkDeleteCallback callback, void* state, bool* changed, PositionIOBudget* budget = nullptr,
    std::vector<StorageExtent>* retired = nullptr, CopyWriteStats* stats = nullptr,
    RemovedCorpusCounts* removed = nullptr)
{
    TermSegments directories;
    PositionTileSnapshots snapshots;
    std::vector<uint8_t> firstBytes;
    const bool hasTree = refs.size() == 1 && IsPostingTreeRef(index, root, refs.front());
    const bool hasTiles = !refs.empty() &&
        ReadPossibleTileDirectory(index, root, refs.front(), firstBytes, nullptr, budget);
    const std::vector<DirectoryRef> sealed = hasTiles ? std::vector<DirectoryRef>(refs.begin() + 1, refs.end()) : refs;
    if (hasTree) {
        if (!CapturePostingTree(index, root, refs.front(), directories, snapshots, nullptr, budget)) {
            RaiseCorruption(index);
        }
    } else if (hasTiles) {
        std::vector<BlockDirectoryEntry> entries;
        if (!CaptureTiles(index, root, PostingBlockBytes(firstBytes), snapshots, entries, nullptr, budget) ||
            !ReadSegmentRefs(index, root, sealed, directories, nullptr, budget, retired)) {
            RaiseCorruption(index);
        }
        if (!entries.empty()) {
            directories.insert(directories.begin(), std::move(entries));
        }
    } else if (!ReadSegmentRefs(index, root, sealed, directories, nullptr, budget, retired, std::move(firstBytes))) {
        RaiseCorruption(index);
    }
    if (!hasTree && !hasTiles && callback == nullptr && directories.size() == 2) {
        std::vector<BlockDirectoryEntry> disjoint;
        if (MergeDisjointTermDirectories(directories[0], directories[1], disjoint)) {
            *changed = true;
            if (stats != nullptr) {
                ++stats->directoryMerges;
            }
            return WriteSegmentDirectory(index, disjoint, budget);
        }
    }
    RelationPostingSource source(index, nullptr, budget, false, &snapshots);
    std::vector<std::unique_ptr<BlockCursor>> owned;
    std::vector<BlockCursor*> children;
    auto reset = [&]() {
        children.clear();
        owned.clear();
        for (const auto& directory : directories) {
            owned.emplace_back(new BlockCursor(source, directory));
            children.push_back(owned.back().get());
        }
    };
    RowKey firstDeleted = 0;
    reset();
    if (callback != nullptr) {
        // Detect change with keys alone, so a no-op VACUUM doesn't read position
        // payloads or allocate replacement pages.
        MergedPostingCursor probe(children);
        for (RowKey target = 0, key = 0;; target = key + 1) {
            CHECK_FOR_INTERRUPTS();
            const ScanStep step = probe.Seek(target, key);
            if (step == ScanStep::End) {
                *changed = false;
                return DirectoryRef();
            }
            if (step != ScanStep::Found || key < target || key == UINT64_MAX) {
                RaiseCorruption(index);
            }
            if (CanRemove(key, callback, state)) {
                firstDeleted = key;
                break;
            }
        }
        reset();
    }
    MergedPostingCursor cursor(children);
    RowKey key = 0;
    RowKey target = 0;
    PostingWriter writer(index, budget, false, stats);
    BlockPosting posting;
    *changed = true;
    for (;;) {
        CHECK_FOR_INTERRUPTS();
        const ScanStep step = cursor.Seek(target, key);
        if (step == ScanStep::End) {
            break;
        }
        if (step != ScanStep::Found || key < target || key == UINT64_MAX) {
            RaiseCorruption(index);
        }
        target = key + 1;
        if (firstDeleted != 0 && (key == firstDeleted || (key > firstDeleted && CanRemove(key, callback, state)))) {
            if (removed != nullptr && removed->keys.insert(key).second) {
                TermFrequency frequency;
                if (cursor.Read(key, frequency) != ScanStep::Found ||
                    !AddCorpusCounts(removed->documents, removed->totalTerms, 1, frequency.documentLength)) {
                    RaiseCorruption(index);
                }
            }
            continue;
        }
        TermFrequency frequency;
        if (cursor.Read(key, frequency) != ScanStep::Found ||
            cursor.ReadStoredPosting(key, posting) != ScanStep::Found ||
            PostingFrequency(posting) != frequency.tf) {
            RaiseCorruption(index);
        }
        posting.key = key;
        posting.documentLength = frequency.documentLength;
        writer.Add(posting);
    }
    const DirectoryRef result = hasTree ? BuildPostingTree(index, writer.FinishBlocks(), false, budget) :
        writer.Finish();
    if (stats != nullptr) {
        ++stats->postingMerges;
    }
    // The fast path above transfers the original postings to the new directory.
    // Only a full rewrite replaces the postings owned by these two segments.
    if (retired != nullptr) {
        for (const auto& directory : directories) {
            for (const auto& block : directory) {
                const auto& header = block.header;
                const size_t bytes = BM25_POSITION_BLOCK_HEADER_SIZE + static_cast<size_t>(header.keyBytes) +
                    header.statsBytes + header.positionBytes;
                RetirePacked(retired, StorageExtent(PositionAddressBlock(block.block), bytes,
                    PositionAddressSlot(block.block)));
                if (retired->size() == POSITION_RETIRE_BATCH) {
                    return result;
                }
            }
        }
    }
    return result;
}

using SlotUpdates = std::vector<std::pair<DirectoryRef, std::vector<uint8_t>>>;

static bool AppendBlockDirectory(Relation index, const StorageRoot& root, const BlockDirectoryEntry& entry,
    DirectoryRef& newest, SlotUpdates& updates, bool& replaceRef)
{
    std::vector<uint8_t> bytes;
    ReadDirectoryRef(index, root, newest, bytes);
    const PostingBlockBytes source(bytes);
    AppendDirectory anchor;
    const bool existing = IsAppendDirectory(source);
    if (existing) {
        if (!DecodeAppendDirectory(source, anchor)) {
            RaiseCorruption(index);
        }
    } else {
        std::vector<BlockDirectoryEntry> base;
        if (!DecodeTermSegment(source, base) || base.empty()) {
            RaiseCorruption(index);
        }
        anchor.base = newest;
        anchor.lastKey = base.back().header.lastKey;
    }
    if (entry.header.firstKey <= anchor.lastKey ||
        anchor.totalEntries >= (POSITION_DIRECTORY_MAX_BYTES - 8) / directory_detail::SLOTTED_BLOCK_ENTRY_BYTES) {
        return false;
    }

    AppendDirectoryChunk chunk;
    const bool extend = anchor.tailEntries == 0 || anchor.tailEntries == POSITION_APPEND_CHUNK_ENTRIES;
    if (extend) {
        chunk.previous = anchor.tail;
    } else {
        ReadDirectoryRef(index, root, anchor.tail, bytes);
        if (!DecodeAppendDirectoryChunk(PostingBlockBytes(bytes), chunk) || chunk.entries.size() < anchor.tailEntries ||
            chunk.entries[anchor.tailEntries - 1].header.lastKey != anchor.lastKey) {
            RaiseCorruption(index);
        }
        // A failed publisher may have written a suffix but never exposed it.
        chunk.entries.resize(anchor.tailEntries);
    }
    // Keep the published P5L1 chunk size fixed. Appended blocks use the
    // conservative TF/length extrema until a full posting rewrite.
    chunk.entries.push_back({entry.block, entry.header});
    if (!EncodeAppendDirectoryChunk(chunk, bytes)) {
        RaiseLimit();
    }
    if (extend) {
        anchor.tail = ToDirectoryRef(WritePositionDirectory(index, bytes));
    } else if (!ReplacePositionDirectorySlot(index, AsExtent(anchor.tail), bytes)) {
        RaiseCorruption(index);
    }
    anchor.tailEntries = chunk.entries.size();
    ++anchor.totalEntries;
    anchor.lastKey = entry.header.lastKey;
    if (!EncodeAppendDirectory(anchor, bytes)) {
        RaiseLimit();
    }
    if (existing) {
        updates.emplace_back(newest, std::move(bytes));
    } else {
        newest = ToDirectoryRef(WritePositionDirectory(index, bytes));
        replaceRef = true;
    }
    return true;
}

static size_t PickCompactionPair(Relation index, const StorageRoot& root, const std::vector<DirectoryRef>& refs,
    PositionIOBudget& budget)
{
    auto costs = refs;
    std::vector<uint8_t> bytes;
    for (auto& ref : costs) {
        // Normal segment blobs cannot have the fixed anchor wire size.
        if (ref.slot != 0 && ref.bytes == POSITION_APPEND_DIRECTORY_BYTES) {
            AppendDirectory anchor;
            ReadDirectoryRef(index, root, ref, bytes, nullptr, &budget);
            if (!DecodeAppendDirectory(PostingBlockBytes(bytes), anchor)) {
                RaiseCorruption(index);
            }
            ref.bytes = anchor.base.bytes + anchor.totalEntries * directory_detail::SLOTTED_BLOCK_ENTRY_BYTES;
        }
    }
    return PickPositionCompactionPair(costs);
}

static bool PublishTermBlocks(Relation index, const StorageRoot& root, const std::vector<BlockDirectoryEntry>& blocks,
    std::vector<DirectoryRef>& refs, SlotUpdates& updates, PositionIOBudget& budget, bool appendDirectory,
    std::vector<StorageExtent>* retired = nullptr, size_t maxSegments = POSITION_DIRECTORY_MAX_SEGMENTS,
    const PostingBlockData* tileSeal = nullptr)
{
    auto* stats = copyWriteStats;
    bool refsChanged = false;
    if (appendDirectory && !refs.empty() && blocks.size() == 1) {
        if (stats != nullptr) {
            ++stats->appendAttempts;
        }
        if (AppendBlockDirectory(index, root, blocks.front(), refs.front(), updates, refsChanged)) {
            if (stats != nullptr) {
                ++stats->appendSuccesses;
                stats->sealedAppends += (tileSeal != nullptr);
            }
            return refsChanged;
        }
    }
    if (tileSeal != nullptr) {
        // Only compute impacts for a new standalone directory; P5L1 cannot carry them.
        auto sealed = blocks;
        if (!PopulateBlockImpacts(*tileSeal, sealed.front())) {
            RaiseCorruption(index);
        }
        refs.insert(refs.begin(), WriteSegmentDirectory(index, sealed, nullptr));
    } else {
        refs.insert(refs.begin(), WriteSegmentDirectory(index, blocks, nullptr));
    }
    if (stats != nullptr) {
        ++stats->newSegments;
    }
    if (refs.size() > maxSegments) {
        const size_t merge = PickCompactionPair(index, root, refs, budget);
        bool changed = false;
        const std::vector<DirectoryRef> pair = {refs[merge], refs[merge + 1]};
        refs[merge] = RewriteTerm(index, root, pair, nullptr, nullptr, &changed, &budget, retired, stats);
        if (stats != nullptr) {
            stats->rewriteDirectoryBytes += refs[merge].bytes;
        }
        refs.erase(refs.begin() + merge + 1);
    }
    return true;
}

static void ApplySlotUpdates(Relation index, SlotUpdates& updates)
{
    // Posting blocks and directory entries are logged before publishing the
    // anchor or term slot that makes them reachable.
    for (const auto& update : updates) {
        if (!ReplacePositionDirectorySlot(index, AsExtent(update.first), update.second)) {
            RaiseCorruption(index);
        }
    }
    updates.clear();
}

static void PublishSegments(Relation index, uint64_t analyzerVersion, TermPostings& changes)
{
    if (changes.empty()) {
        return;
    }
    std::array<std::vector<TermPostings::iterator>, POSITION_DIRECTORY_BUCKETS> added;
    for (auto term = changes.begin(); term != changes.end(); ++term) {
        added[TermBucketNumber(term->first)].push_back(term);
    }
    const StorageRoot root = ReadPositionRoot(index);
    TermDirectory dir;
    if (!ReadPositionTermDirectory(index, root, dir) || dir.analyzerVersion != analyzerVersion) {
        RaiseCorruption(index);
    }
    PositionIOBudget compactionBudget(MAX_COMPACTION_PAGE_VISITS);
    SlotUpdates updates;
    std::vector<const std::string*> terms;
    std::vector<DirectoryRef> diskSlots;
    const bool diskHash = dir.HasDiskHashBuckets();
    bool rootChanged = false;
    for (size_t n = 0; n < added.size(); ++n) {
        if (added[n].empty()) {
            continue;
        }
        CHECK_FOR_INTERRUPTS();
        BucketDirectory bucket;
        if (diskHash) {
            terms.clear();
            for (auto term : added[n]) {
                terms.push_back(&term->first);
            }
            LookupPositionBucketTerms(index, root, dir, n, terms, diskSlots);
        } else if (!ReadBucket(index, root, dir, n, bucket)) {
            RaiseCorruption(index);
        }
        bool bucketChanged = !bucket.legacy.empty();
        for (size_t i = 0; i < added[n].size(); ++i) {
            auto& term = *added[n][i];
            const auto existing = bucket.slots.find(term.first);
            const DirectoryRef slot = diskHash ? diskSlots[i] :
                (existing == bucket.slots.end() ? DirectoryRef() : existing->second);
            std::vector<DirectoryRef> refs;
            if (!slot.Empty()) {
                if (!ReadTermSlot(index, root, slot, refs)) {
                    RaiseCorruption(index);
                }
            } else {
                auto old = bucket.legacy.find(term.first);
                if (old != bucket.legacy.end()) {
                    refs = std::move(old->second);
                    bucket.legacy.erase(old);
                }
            }
            const auto blocks = WriteSortedBlocks(index, term.second);
            const bool refsChanged = PublishTermBlocks(index, root, blocks, refs, updates, compactionBudget, false);
            if (slot.Empty()) {
                bucket.slots.emplace(term.first, WriteTermSlot(index, refs));
                bucketChanged = true;
            } else if (refsChanged) {
                updates.emplace_back(slot, TermSlotBytes(refs));
            }
        }
        for (const auto& term : bucket.legacy) {
            bucket.slots.emplace(term.first, WriteTermSlot(index, term.second));
        }
        if (bucketChanged) {
            if (diskHash) {
                ApplySlotUpdates(index, updates);
                AppendPositionBucketTerms(index, root, dir, n, bucket.slots);
            } else if (dir.HasStableBucketHeads()) {
                const DirectoryRef replacement = WriteBucket(index, n, bucket.slots);
                ApplySlotUpdates(index, updates);
                WritePositionBucketHead(index, dir, n, replacement);
            } else {
                dir.buckets[n] = WriteBucket(index, n, bucket.slots);
                rootChanged = true;
            }
        }
    }
    const StorageExtent replacement = rootChanged ? WriteRootDirectory(index, dir) : StorageExtent();
    ApplySlotUpdates(index, updates);
    if (rootChanged && !TryPublishPositionRoot(index, root, replacement)) {
        RaiseCorruption(index);
    }
    changes.clear();
}

static void RaiseCompactionLimit()
{
    ereport(ERROR, (errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
        errmsg("positional BM25 synchronous compaction exceeds its page I/O budget"),
        errhint("Rebuild the positional BM25 index to consolidate posting segments.")));
}

static void PublishBatch(Relation index, uint64_t analyzerVersion, TermPostings& changes)
{
    if (changes.empty()) {
        return;
    }
    // Serialize changes to term slots and root topology with VACUUM; readers
    // use buffer locks only. Backend error cleanup releases the non-session lock.
    LockPage(index, POSITION_STORAGE_META_BLOCK, ExclusiveLock);
    try {
        PublishSegments(index, analyzerVersion, changes);
    } catch (const PositionIOBudgetExceeded&) {
        RaiseCompactionLimit();
    } catch (const std::bad_alloc&) {
        ereport(ERROR, (errcode(ERRCODE_OUT_OF_MEMORY), errmsg("out of memory publishing positional BM25 changes")));
    }
    UnlockPage(index, POSITION_STORAGE_META_BLOCK, ExclusiveLock);
}

struct PreparedPosting {
    std::string term;
    BlockPosting row;
    PostingBlockData data;
    bool published = false;
};

struct PreparedDocument {
    std::array<std::vector<PreparedPosting>, POSITION_DIRECTORY_BUCKETS> postings;
    std::vector<BlockPosting> single;
    BucketDirectory bucket;
    std::vector<const std::string*> terms;
    std::vector<DirectoryRef> diskSlots;
    std::vector<DirectoryRef> refs;
    std::vector<BlockDirectoryEntry> blocks;
    SlotUpdates updates;
    std::vector<StorageExtent> retired;
    std::vector<StorageExtent> reclaim;
};

static void ReclaimPreparedSlots(Relation index, std::vector<StorageExtent>& reclaim)
{
    if (!TryLockPositionRecycle(index)) {
        elog(DEBUG1, "BM25 slot reclaim skipped: positional reader or reclaimer present");
        return;
    }
    // Unqueue before freeing. A crash in between leaves an unreachable slot,
    // never a stale queue entry that can free a newly allocated object.
    PopPositionRetired(index, POSITION_RECLAIM_BATCH, reclaim);
    unsigned int reclaimed = 0;
    auto* stats = copyWriteStats;
    for (const auto& extent : reclaim) {
        ItemPointerData item;
        ItemPointerSet(&item, extent.firstBlock, extent.firstSlot);
        if (VarBlockFreeImmutable(index, MAIN_FORKNUM, &item, extent.byteSize)) {
            ++reclaimed;
            if (stats != nullptr) {
                stats->reclaimedBytes += extent.byteSize;
            }
        }
    }
    reclaim.clear();
    UnlockPositionRecycle(index);
    if (stats != nullptr) {
        stats->reclaimedSlots += reclaimed;
    }
    if (reclaimed != 0) {
        elog(DEBUG1, "BM25 reclaimed %u retired positional slots", reclaimed);
    }
}

static void PrepareDocument(uint64_t key, AnalyzedText& document, PreparedDocument& prepared)
{
    for (auto& term : document.terms) {
        auto& postings = prepared.postings[TermBucketNumber(term.text)];
        postings.emplace_back();
        PreparedPosting& posting = postings.back();
        posting.term = std::move(term.text);
        prepared.single.push_back(BlockPosting{key, document.length, {}, term.positions.size()});
        if (!EncodePostingBlock(prepared.single, &posting.data)) {
            RaiseLimit();
        }
        posting.row = std::move(prepared.single.front());
        prepared.single.clear();
    }
}

static bool PublishRangePosting(Relation index, const StorageRoot& root, const DirectoryRef& termSlot,
    const PreparedPosting& posting, std::vector<DirectoryRef>& refs, SlotUpdates& updates,
    PositionIOBudget& budget, std::vector<StorageExtent>* retired, bool createTiles)
{
    auto* stats = copyWriteStats;
    std::vector<uint8_t> bytes;
    const bool existing = !refs.empty() && ReadPossibleTileDirectory(index, root, refs.front(), bytes, nullptr, &budget);
    const auto& single = posting.data;
    const bool fitsSingle = single.header.size() + single.keys.size() + single.stats.size() +
        single.positions.size() <= POSITION_TILE_BYTES;
    if (!existing && (!createTiles || !fitsSingle || refs.size() >= POSITION_DIRECTORY_MAX_SEGMENTS)) {
        return false;
    }

    const uint32_t range = TileRangeForKey(posting.row.key);
    DirectoryRef directory;
    TileRanges ranges;
    if (existing) {
        directory = refs.front();
        if (!DecodeTileRanges(PostingBlockBytes(bytes), ranges)) {
            RaiseCorruption(index);
        }
    }
    auto found = std::find_if(ranges.begin(), ranges.end(), [range](const TileRange& entry) {
        return entry.range == range;
    });
    auto spill = ranges.end();
    std::vector<uint8_t> previous;
    if (found != ranges.end()) {
        ReadDirectoryRef(index, root, found->tile, previous, nullptr, &budget);
        std::vector<BlockPosting> rows;
        if (!DecodePositionTile(PostingBlockBytes(previous), rows) || TileRangeForKey(rows.front().key) != range) {
            RaiseCorruption(index);
        }
        if (fitsSingle) {
            auto at = std::lower_bound(rows.begin(), rows.end(), posting.row.key,
                [](const BlockPosting& item, RowKey key) { return item.key < key; });
            if (at != rows.end() && at->key == posting.row.key) {
                *at = posting.row;
            } else {
                rows.insert(at, posting.row);
            }
            if (EncodePositionTile(rows, bytes)) {
                if (!ReplacePositionDirectorySlot(index, AsExtent(found->tile), bytes)) {
                    RaiseCorruption(index);
                }
                if (stats != nullptr) {
                    ++stats->tileUpdates;
                }
                return true;
            }
        }
        spill = found;
    } else if (fitsSingle && ranges.size() == POSITION_TILE_COUNT) {
        spill = ranges.end() - 1;
        ReadDirectoryRef(index, root, spill->tile, previous, nullptr, &budget);
    }

    const bool hadSpill = spill != ranges.end();
    const bool sealedChanged = hadSpill || !fitsSingle;
    if (sealedChanged) {
        refs.erase(refs.begin());
        // Two seals can share an anchor whose replacement has not been published yet.
        const bool appendSealed = !(hadSpill && !fitsSingle);
        if (stats != nullptr) {
            stats->fullSpills += hadSpill && found != ranges.end() && fitsSingle;
            stats->rangeSpills += hadSpill && found == ranges.end();
            stats->oversizedSeals += !fitsSingle;
        }
        auto seal = [&](const PostingBlockData& data) {
            std::vector<BlockDirectoryEntry> blocks(1);
            WritePositionPostingBlock(index, data, blocks.front());
            PublishTermBlocks(index, root, blocks, refs, updates, budget, appendSealed, retired,
                POSITION_DIRECTORY_MAX_SEGMENTS - 1, &data);
            if (stats != nullptr) {
                ++stats->sealedBlocks;
            }
        };
        if (hadSpill) {
            PostingBlockData data;
            PostingBlockHeader header;
            if (!TilePostingData(PostingBlockBytes(previous), data, header) ||
                TileRangeForKey(header.firstKey) != spill->range) {
                RaiseCorruption(index);
            }
            seal(data);
            RetirePacked(retired, AsExtent(spill->tile));
            ranges.erase(spill);
        }
        if (!fitsSingle) {
            seal(single);
        }
        refs.insert(refs.begin(), directory);
        updates.emplace_back(termSlot, TermSlotBytes(refs));
    }

    const bool directoryChanged = fitsSingle || hadSpill;
    if (fitsSingle) {
        if (!EncodePositionTile(std::vector<BlockPosting>{posting.row}, bytes)) {
            RaiseCorruption(index);
        }
        const DirectoryRef tile = ToDirectoryRef(WritePositionDirectory(index, bytes));
        if (stats != nullptr) {
            ++stats->tileAllocations;
        }
        ranges.insert(ranges.begin(), TileRange{range, tile});
    }
    if (directoryChanged) {
        if (!EncodeTileRanges(ranges, bytes)) {
            RaiseCorruption(index);
        }
        if (existing) {
            // Publish the sealed copy before removing its writable predecessor.
            updates.emplace_back(directory, std::move(bytes));
        } else {
            refs.insert(refs.begin(), ToDirectoryRef(WritePositionDirectory(index, bytes)));
            if (!termSlot.Empty()) {
                updates.emplace_back(termSlot, TermSlotBytes(refs));
            }
        }
    }
    return true;
}

static bool PublishPreparedBuckets(Relation index, uint64_t analyzerVersion, PreparedDocument& prepared,
    PositionIOBudget& budget, bool sharedTopology)
{
    const StorageRoot root = ReadPositionRoot(index);
    TermDirectory directory;
    if (!ReadPositionTermDirectory(index, root, directory) || directory.analyzerVersion != analyzerVersion) {
        RaiseCorruption(index);
    }
    const bool stableHeads = directory.HasStableBucketHeads();
    const bool diskHash = directory.HasDiskHashBuckets();
    const bool onlineReclaim = diskHash && PositionOnlineReclaimEnabled(index);
    if (onlineReclaim && root.retiredCount != 0) {
        ReclaimPreparedSlots(index, prepared.reclaim);
    }
    const bool existingOnly = sharedTopology && !stableHeads;
    bool pending = false;
    bool rootChanged = false;
    for (size_t n = 0; n < prepared.postings.size(); ++n) {
        auto& postings = prepared.postings[n];
        if (std::none_of(postings.begin(), postings.end(), [](const PreparedPosting& posting) {
            return !posting.published;
        })) {
            continue;
        }
        CHECK_FOR_INTERRUPTS();
        auto& bucket = prepared.bucket;
        bucket.slots.clear();
        bucket.legacy.clear();
        // Stable roots use a logical bucket key, independent of its current
        // directory extent. Read the head only after taking that bucket lock.
        const BlockNumber bucketBlock = stableHeads ? static_cast<BlockNumber>(n + 1) :
            directory.buckets[n].firstBlock;
        bool bucketLocked = sharedTopology && stableHeads;
        if (bucketLocked) {
            LockPage(index, bucketBlock, ExclusiveLock);
        }
        if (diskHash) {
            prepared.terms.clear();
            for (const auto& posting : postings) {
                prepared.terms.push_back(&posting.term);
            }
            LookupPositionBucketTerms(index, root, directory, n, prepared.terms, prepared.diskSlots);
        } else if (!ReadBucket(index, root, directory, n, bucket)) {
            RaiseCorruption(index);
        }
        bool bucketChanged = !existingOnly && !bucket.legacy.empty();
        for (size_t i = 0; i < postings.size(); ++i) {
            auto& posting = postings[i];
            if (posting.published) {
                continue;
            }
            const auto existing = bucket.slots.find(posting.term);
            const DirectoryRef slot = diskHash ? prepared.diskSlots[i] :
                (existing == bucket.slots.end() ? DirectoryRef() : existing->second);
            if (existingOnly && slot.Empty()) {
                pending = true;
                continue;
            }
            if (existingOnly && !bucketLocked) {
                // The directory cannot replace this bucket until we release the
                // shared topology guard. One bucket lock at a time avoids cycles.
                LockPage(index, bucketBlock, ExclusiveLock);
                bucketLocked = true;
            }
            auto& refs = prepared.refs;
            refs.clear();
            if (!slot.Empty()) {
                if (!ReadTermSlot(index, root, slot, refs)) {
                    RaiseCorruption(index);
                }
            } else {
                auto legacy = bucket.legacy.find(posting.term);
                if (legacy != bucket.legacy.end()) {
                    refs = std::move(legacy->second);
                    bucket.legacy.erase(legacy);
                }
            }
            auto* retired = onlineReclaim ? &prepared.retired : nullptr;
            bool refsChanged = false;
            const bool tree = diskHash && (refs.empty() ||
                (refs.size() == 1 && IsPostingTreeRef(index, root, refs.front())));
            if (tree) {
                const DirectoryRef previous = refs.empty() ? DirectoryRef() : refs.front();
                // A large root never moves during DML. Its own shared structural
                // lock and leaf CAS protect updates, independently of this bucket.
                // Do not expose new, not-yet-published bucket entries on this path.
                const bool releaseBucket = bucketLocked && !bucketChanged && bucket.slots.empty() &&
                    !previous.Empty() && previous.bytes == POSTING_TREE_LARGE_BYTES;
                if (releaseBucket) {
                    ApplySlotUpdates(index, prepared.updates);
                    UnlockPage(index, bucketBlock, ExclusiveLock);
                    bucketLocked = false;
                }
                DirectoryRef replacement = InsertPostingTree(index, root, previous, posting.row, retired, &budget,
                    false, copyWriteStats == nullptr ? nullptr : &copyWriteStats->tree);
                if (releaseBucket) {
                    LockPage(index, bucketBlock, ExclusiveLock);
                    bucketLocked = true;
                    // Another writer may have created a later term while this
                    // bucket was unlocked. Never publish a second anchor from
                    // the stale batch lookup captured before releasing it.
                    LookupPositionBucketTerms(index, root, directory, n, prepared.terms, prepared.diskSlots);
                }
                refsChanged = previous.Empty() || previous.firstBlock != replacement.firstBlock ||
                    previous.slot != replacement.slot || previous.bytes != replacement.bytes;
                refs.assign(1, replacement);
            } else if (!(diskHash && PublishRangePosting(index, root, slot, posting, refs, prepared.updates,
                budget, retired, onlineReclaim))) {
                prepared.blocks.resize(1);
                WritePositionPostingBlock(index, posting.data, prepared.blocks.front());
                refsChanged = PublishTermBlocks(index, root, prepared.blocks, refs, prepared.updates,
                    budget, true, retired);
            }
            if (slot.Empty()) {
                bucket.slots.emplace(posting.term, WriteTermSlot(index, refs));
                bucketChanged = true;
            } else if (refsChanged) {
                prepared.updates.emplace_back(slot, TermSlotBytes(refs));
            }
            posting.published = true;
        }
        if (bucketChanged) {
            for (const auto& term : bucket.legacy) {
                bucket.slots.emplace(term.first, WriteTermSlot(index, term.second));
            }
            if (diskHash) {
                ApplySlotUpdates(index, prepared.updates);
                AppendPositionBucketTerms(index, root, directory, n, bucket.slots);
            } else if (stableHeads) {
                const DirectoryRef replacement = WriteBucket(index, n, bucket.slots);
                ApplySlotUpdates(index, prepared.updates);
                WritePositionBucketHead(index, directory, n, replacement);
            } else {
                directory.buckets[n] = WriteBucket(index, n, bucket.slots);
                rootChanged = true;
            }
        }
        if (bucketLocked) {
            ApplySlotUpdates(index, prepared.updates);
            UnlockPage(index, bucketBlock, ExclusiveLock);
        }
    }
    Assert(!sharedTopology || !rootChanged);
    const StorageExtent replacement = rootChanged ? WriteRootDirectory(index, directory) : StorageExtent();
    ApplySlotUpdates(index, prepared.updates);
    if (rootChanged && !TryPublishPositionRoot(index, root, replacement)) {
        RaiseCorruption(index);
    }
    if (!prepared.retired.empty()) {
        EnqueuePositionRetired(index, prepared.retired);
        prepared.retired.clear();
    }
    return pending;
}

static void PublishPreparedDocument(Relation index, uint64_t analyzerVersion, uint64_t key,
    AnalyzedText& document, MemoryContext work)
{
    try {
        auto& prepared = NewContextObject<PreparedDocument>(work);
        PrepareDocument(key, document, prepared);
        PositionIOBudget budget(MAX_COMPACTION_PAGE_VISITS);
        LockPage(index, POSITION_STORAGE_META_BLOCK, ShareLock);
        const bool pending = PublishPreparedBuckets(index, analyzerVersion, prepared, budget, true);
        UnlockPage(index, POSITION_STORAGE_META_BLOCK, ShareLock);
        if (pending) {
            // Do not upgrade a held shared lock. Re-read the topology under the
            // exclusive lock: another writer may already have inserted the terms.
            LockPage(index, POSITION_STORAGE_META_BLOCK, ExclusiveLock);
            PublishPreparedBuckets(index, analyzerVersion, prepared, budget, false);
            UnlockPage(index, POSITION_STORAGE_META_BLOCK, ExclusiveLock);
        }
    } catch (const PositionIOBudgetExceeded&) {
        RaiseCompactionLimit();
    } catch (const std::bad_alloc&) {
        ereport(ERROR, (errcode(ERRCODE_OUT_OF_MEMORY), errmsg("out of memory publishing positional BM25 changes")));
    }
}

static bool ReadDocument(Datum value, const LoadedAnalyzer& analyzer, AnalyzedText& document)
{
    struct varlena* arg = PG_DETOAST_DATUM_PACKED(value);
    const auto status = AnalyzeText(analyzer.tokenizer, VARDATA_ANY(arg), VARSIZE_ANY_EXHDR(arg), false, document);
    if (reinterpret_cast<Pointer>(arg) != DatumGetPointer(value)) {
        pfree(arg);
    }
    if (status != JIEBA_POSITION_OK) {
        ereport(ERROR, (errcode(status == JIEBA_POSITION_LIMIT_EXCEEDED
                       ? ERRCODE_PROGRAM_LIMIT_EXCEEDED
                       : status == JIEBA_POSITION_OUT_OF_MEMORY ? ERRCODE_OUT_OF_MEMORY
                                                                       : ERRCODE_INVALID_TEXT_REPRESENTATION),
            errmsg("cannot analyze document for positional BM25 index")));
    }
    return !document.terms.empty();
}

static uint64_t MakeKey(ItemPointer tid)
{
    uint64_t key = 0;
    if (!EncodeHeapRootKey(ItemPointerGetBlockNumber(tid), ItemPointerGetOffsetNumber(tid), &key)) {
        ereport(ERROR, (errcode(ERRCODE_INDEX_CORRUPTED), errmsg("invalid heap TID for positional BM25 index")));
    }
    return key;
}

static size_t DocumentBytes(const AnalyzedText& document)
{
    size_t estimate = 0;
    for (const auto& term : document.terms) {
        estimate += term.text.size() + term.positions.size() * sizeof(uint64_t) + 128;
    }
    return estimate;
}

static void AppendDocument(TermPostings& batch, uint64_t key, AnalyzedText& document)
{
    for (auto& term : document.terms) {
        batch[term.text].push_back(BlockPosting{key, document.length, {}, term.positions.size()});
    }
    document.terms.clear();
}

static void BuildCallback(Relation index, HeapTuple heapTuple, Datum* values, const bool* isnull,
    bool tupleIsAlive, void* opaque)
{
    // The heap callback already applies HOT build rules and supplies the root TID.
    // Recently dead, non-HOT versions can still be visible to an older snapshot.
    (void)tupleIsAlive;
    if (isnull[0]) {
        return;
    }
    auto& state = *static_cast<BuildState*>(opaque);
    MemoryContext original = MemoryContextSwitchTo(state.tupleContext);
    const bool nonempty = ReadDocument(values[0], state.analyzer, state.document);
    MemoryContextSwitchTo(original);
    MemoryContextReset(state.tupleContext);
    if (!nonempty) {
        return;
    }
    const size_t bytes = DocumentBytes(state.document);
    if (!AddCorpusCounts(state.documents, state.totalTerms, 1, state.document.length)) {
        RaiseLimit();
    }
    if (!state.batch.empty() && state.batchBytes + bytes > BUILD_BATCH_BYTES) {
        PublishBatch(index, static_cast<uint64_t>(state.analyzer.version), state.batch);
        state.batchBytes = 0;
    }
    WriteAuxPositionDocument(state.heap, state.auxiliary, &heapTuple->t_self, state.document);
    AppendDocument(state.batch, MakeKey(&heapTuple->t_self), state.document);
    state.batchBytes += bytes;
    ++state.indexed;
}

struct ParallelBuildShared {
    Oid heapId;
    Oid indexId;
    LoadedAnalyzer analyzer;
    ParallelHeapScanDescData scan;
    Sharedsort* sort;
    int workerMem;
    slock_t mutex;
    double heapTuples;
    double indexTuples;
    uint64_t documents;
    uint64_t totalTerms;
    bool brokenHotChain;
};

enum PostingSortColumn : AttrNumber {
    SORT_BUCKET = 1,
    SORT_TERM,
    SORT_KEY,
    SORT_PAYLOAD
};

static TupleTableSlot* MakePostingSortSlot()
{
    TupleDesc desc = CreateTemplateTupleDesc(SORT_PAYLOAD, false);
    TupleDescInitEntry(desc, SORT_BUCKET, "bucket", INT4OID, -1, 0);
    TupleDescInitEntry(desc, SORT_TERM, "term", TEXTOID, -1, 0);
    TupleDescInitEntry(desc, SORT_KEY, "heap_key", INT8OID, -1, 0);
    TupleDescInitEntry(desc, SORT_PAYLOAD, "payload", BYTEAOID, -1, 0);
    return MakeSingleTupleTableSlot(desc);
}

static Tuplesortstate* BeginPostingSort(TupleTableSlot* slot, int memory, SortCoordinate coordinate)
{
    AttrNumber keys[] = {SORT_BUCKET, SORT_TERM, SORT_KEY};
    Oid operators[] = {INT4LTOID, TEXTLTOID, INT8LTOID};
    Oid collations[] = {InvalidOid, C_COLLATION_OID, InvalidOid};
    const bool nullsFirst[] = {false, false, false};
    return tuplesort_begin_heap(slot->tts_tupleDescriptor, lengthof(keys), keys, operators, collations, nullsFirst,
        memory, false, 0, 0, 1, coordinate);
}

struct WorkerBuildState {
    const ParallelBuildShared* shared;
    TupleTableSlot* slot;
    Tuplesortstate* sort;
    MemoryContext tupleContext;
    AnalyzedText document;
    std::vector<uint8_t> encodedDocument;
    double indexed = 0;
    uint64_t documents = 0;
    uint64_t totalTerms = 0;
};

static void SortPostingCallback(Relation, HeapTuple heapTuple, Datum* values, const bool* isnull, bool, void* opaque)
{
    if (isnull[0]) {
        return;
    }
    auto& state = *static_cast<WorkerBuildState*>(opaque);
    const MemoryContext previous = MemoryContextSwitchTo(state.tupleContext);
    if (ReadDocument(values[0], state.shared->analyzer, state.document)) {
        const Datum key = Int64GetDatum(static_cast<int64>(MakeKey(&heapTuple->t_self)));
        if (!AddCorpusCounts(state.documents, state.totalTerms, 1, state.document.length)) {
            RaiseLimit();
        }
        // Workers only write their temporary sort runs. The leader builds the
        // auxiliary relation with the native bulk loader after they finish.
        EncodeAuxPositionDocument(state.document, state.encodedDocument);
        bytea* document = static_cast<bytea*>(palloc(VARHDRSZ + state.encodedDocument.size()));
        SET_VARSIZE(document, VARHDRSZ + state.encodedDocument.size());
        errno_t rc = memcpy_s(VARDATA(document), state.encodedDocument.size(), state.encodedDocument.data(),
            state.encodedDocument.size());
        securec_check(rc, "", "");
        text* emptyTerm = cstring_to_text("");
        auto* slot = state.slot;
        slot->tts_values[SORT_BUCKET - 1] = Int32GetDatum(-1);
        slot->tts_values[SORT_TERM - 1] = PointerGetDatum(emptyTerm);
        slot->tts_values[SORT_KEY - 1] = key;
        slot->tts_values[SORT_PAYLOAD - 1] = PointerGetDatum(document);
        for (int i = 0; i < SORT_PAYLOAD; ++i) {
            slot->tts_isnull[i] = false;
        }
        ExecStoreVirtualTuple(slot);
        tuplesort_puttupleslot(state.sort, slot);
        ExecClearTuple(slot);
        pfree(emptyTerm);
        pfree(document);
        for (const auto& term : state.document.terms) {
            // This payload only travels between tuplesort participants on this server.
            const uint64_t statistics[2] = {state.document.length, term.positions.size()};
            bytea* payload = static_cast<bytea*>(palloc(VARHDRSZ + sizeof(statistics)));
            SET_VARSIZE(payload, VARHDRSZ + sizeof(statistics));
            const errno_t rc = memcpy_s(VARDATA(payload), sizeof(statistics), statistics, sizeof(statistics));
            securec_check(rc, "\0", "\0");
            text* termText = cstring_to_text_with_len(term.text.data(), term.text.size());
            auto* slot = state.slot;
            slot->tts_values[SORT_BUCKET - 1] = Int32GetDatum(TermBucketNumber(term.text));
            slot->tts_values[SORT_TERM - 1] = PointerGetDatum(termText);
            slot->tts_values[SORT_KEY - 1] = key;
            slot->tts_values[SORT_PAYLOAD - 1] = PointerGetDatum(payload);
            for (int i = 0; i < SORT_PAYLOAD; ++i) {
                slot->tts_isnull[i] = false;
            }
            ExecStoreVirtualTuple(slot);
            tuplesort_puttupleslot(state.sort, slot);
            ExecClearTuple(slot);
            pfree(payload);
            pfree(termText);
        }
        ++state.indexed;
    }
    MemoryContextSwitchTo(previous);
    MemoryContextReset(state.tupleContext);
}

static void PositionParallelBuildWorker(const BgWorkerContext* context)
{
    auto* shared = static_cast<ParallelBuildShared*>(context->bgshared);
    Relation heap = heap_open(shared->heapId, NoLock);
    Relation index = index_open(shared->indexId, NoLock);
    IndexInfo* info = BuildIndexInfo(index);
    info->ii_Concurrent = false;
    MemoryContext work = AllocSetContextCreate(CurrentMemoryContext, "BM25 position worker", ALLOCSET_DEFAULT_SIZES);
    auto& state = NewContextObject<WorkerBuildState>(work);
    state.shared = shared;
    state.tupleContext = AllocSetContextCreate(work, "BM25 position worker tuple", ALLOCSET_SMALL_SIZES);
    state.slot = MakePostingSortSlot();
    SortCoordinateData coordinate = {true, -1, shared->sort};
    state.sort = BeginPostingSort(state.slot, shared->workerMem, &coordinate);
    TableScanDesc scan = tableam_scan_begin_parallel(heap, &shared->scan);
    const double tuples = tableam_index_build_scan(heap, index, info, true, SortPostingCallback, &state, scan);
    tuplesort_performsort(state.sort);
    tuplesort_end(state.sort);
    ExecDropSingleTupleTableSlot(state.slot);
    SpinLockAcquire(&shared->mutex);
    shared->heapTuples += tuples;
    shared->indexTuples += state.indexed;
    const bool countsFit = AddCorpusCounts(shared->documents, shared->totalTerms,
        state.documents, state.totalTerms);
    shared->brokenHotChain |= info->ii_BrokenHotChain;
    SpinLockRelease(&shared->mutex);
    if (!countsFit) {
        RaiseLimit();
    }
    MemoryContextDelete(work);
    index_close(index, NoLock);
    heap_close(heap, NoLock);
}

struct PostingMergeState {
    TermSlotBucket slots;
    std::string term;
    std::vector<DirectoryRef> segments;
    BlockPosting last{};
    BlockPosting next{};
    int bucket = -1;
    BTSpool* auxiliarySpool = nullptr;
    uint64_t auxiliaryChunks = 0;
    RowKey lastAuxiliaryKey = 0;
    std::vector<uint8_t> lastAuxiliaryDocument;
};

static void SpoolSortedAuxiliaryDocument(Relation index, TupleTableSlot* slot, PostingMergeState& state)
{
    auto* term = DatumGetTextPP(slot->tts_values[SORT_TERM - 1]);
    if (VARSIZE_ANY_EXHDR(term) != 0) {
        RaiseCorruption(index);
    }
    if (PointerGetDatum(term) != slot->tts_values[SORT_TERM - 1]) {
        pfree(term);
    }
    const RowKey key = DatumGetInt64(slot->tts_values[SORT_KEY - 1]);
    auto* payload = DatumGetByteaPP(slot->tts_values[SORT_PAYLOAD - 1]);
    const auto* bytes = reinterpret_cast<const uint8_t*>(VARDATA_ANY(payload));
    const Size length = VARSIZE_ANY_EXHDR(payload);
    uint32_t block;
    uint16_t offset;
    if (state.auxiliarySpool == nullptr || key < state.lastAuxiliaryKey ||
        !DecodeHeapRootKey(key, &block, &offset)) {
        RaiseCorruption(index);
    }
    if (key == state.lastAuxiliaryKey) {
        // A repeated HOT root must describe the same document; never emit a
        // duplicate native chunk sequence for it.
        if (state.lastAuxiliaryDocument.size() != length ||
            std::memcmp(state.lastAuxiliaryDocument.data(), bytes, length) != 0) {
            RaiseCorruption(index);
        }
    } else {
        ItemPointerData tid;
        ItemPointerSet(&tid, block, offset);
        state.auxiliaryChunks += SpoolAuxPositionDocument(state.auxiliarySpool, &tid,
            PostingBlockBytes(bytes, length));
        state.lastAuxiliaryDocument.assign(bytes, bytes + length);
        state.lastAuxiliaryKey = key;
    }
    if (PointerGetDatum(payload) != slot->tts_values[SORT_PAYLOAD - 1]) {
        pfree(payload);
    }
}

static void ReadSortedPosting(Relation index, TupleTableSlot* slot, BlockPosting& posting)
{
    posting.key = DatumGetInt64(slot->tts_values[SORT_KEY - 1]);
    auto* payload = DatumGetByteaPP(slot->tts_values[SORT_PAYLOAD - 1]);
    const Size len = VARSIZE_ANY_EXHDR(payload);
    if (len != 2 * sizeof(uint64_t)) {
        RaiseCorruption(index);
    }
    const char* data = VARDATA_ANY(payload);
    errno_t rc = memcpy_s(&posting.documentLength, sizeof(uint64_t), data, sizeof(uint64_t));
    securec_check(rc, "\0", "\0");
    posting.positions.clear();
    rc = memcpy_s(&posting.frequency, sizeof(uint64_t), data + sizeof(uint64_t), sizeof(uint64_t));
    securec_check(rc, "\0", "\0");
    if (PointerGetDatum(payload) != slot->tts_values[SORT_PAYLOAD - 1]) {
        pfree(payload);
    }
}

static void MergeSortedPostings(Relation heap, Relation index, Relation auxiliary, MemoryContext work,
    TupleTableSlot* slot, Tuplesortstate* sort, const StorageRoot& root, const TermDirectory& directory)
{
    auto& state = NewContextObject<PostingMergeState>(work);
    if (RelationGetNumberOfBlocks(auxiliary) != 0) {
        RaiseCorruption(auxiliary);
    }
    UtilityDesc memory;
    errno_t rc = memset_s(&memory, sizeof(memory), 0, sizeof(memory));
    securec_check(rc, "", "");
    // The shared posting merge remains alive while this native sort is filled.
    memory.query_mem[0] = Max(1, u_sess->attr.attr_memory.maintenance_work_mem / 2);
    state.auxiliarySpool = _bt_spoolinit(heap, auxiliary, false, false, &memory);
    // Keep C++ allocations in a context callback so an ereport cannot leak them.
    struct WriterState {
        std::unique_ptr<PostingWriter> writer;
    };
    auto& writer = NewContextObject<WriterState>(work).writer;
    writer.reset(new PostingWriter(index, nullptr, true));
    auto finishAuxiliary = [&]() {
        if (state.auxiliarySpool != nullptr) {
            _bt_leafbuild(state.auxiliarySpool, nullptr);
            _bt_spooldestroy(state.auxiliarySpool);
            state.auxiliarySpool = nullptr;
            std::vector<uint8_t>().swap(state.lastAuxiliaryDocument);
            index_update_stats(auxiliary, false, false, InvalidOid, InvalidOid,
                static_cast<double>(state.auxiliaryChunks));
        }
    };
    auto finishBucket = [&]() {
        if (state.bucket >= 0) {
            AppendPositionBucketTerms(index, root, directory, state.bucket, state.slots, true);
            state.slots.clear();
        }
    };
    auto finishTerm = [&]() {
        if (!state.term.empty()) {
            const auto blocks = writer->FinishBlocks();
            const DirectoryRef tree = BuildPostingTree(index, blocks, true);
            if (tree.Empty()) {
                RaiseCorruption(index);
            }
            state.slots.emplace(std::move(state.term), WriteTermSlot(index, {tree}, true));
        }
    };
    PG_TRY();
    {
        try {
            while (tuplesort_gettupleslot(sort, true, slot, nullptr)) {
                CHECK_FOR_INTERRUPTS();
                heap_slot_getallattrs(slot);
                for (int attribute = 0; attribute < SORT_PAYLOAD; ++attribute) {
                    if (slot->tts_isnull[attribute]) {
                        RaiseCorruption(index);
                    }
                }
                const int bucket = DatumGetInt32(slot->tts_values[SORT_BUCKET - 1]);
                if (bucket == -1) {
                    SpoolSortedAuxiliaryDocument(index, slot, state);
                    continue;
                }
                if (bucket < 0 || static_cast<size_t>(bucket) >= POSITION_DIRECTORY_BUCKETS) {
                    RaiseCorruption(index);
                }
                finishAuxiliary();
                auto* term = DatumGetTextPP(slot->tts_values[SORT_TERM - 1]);
                const char* bytes = VARDATA_ANY(term);
                const Size len = VARSIZE_ANY_EXHDR(term);
                if (bucket != state.bucket || state.term.size() != len ||
                    state.term.compare(0, len, bytes, len) != 0) {
                    finishTerm();
                    if (bucket != state.bucket) {
                        finishBucket();
                        state.bucket = bucket;
                    }
                    state.term.assign(bytes, len);
                    state.last.key = 0;
                }
                if (PointerGetDatum(term) != slot->tts_values[SORT_TERM - 1]) {
                    pfree(term);
                }
                ReadSortedPosting(index, slot, state.next);
                if (state.next.key == state.last.key) {
                    if (state.next.documentLength != state.last.documentLength ||
                        PostingFrequency(state.next) != PostingFrequency(state.last)) {
                        RaiseCorruption(index);
                    }
                } else {
                    writer->Add(state.next);
                    std::swap(state.next, state.last);
                }
            }
            // Empty tables still need the native Btree metapage.
            finishAuxiliary();
            finishTerm();
            finishBucket();
        } catch (const std::bad_alloc&) {
            ereport(ERROR, (errcode(ERRCODE_OUT_OF_MEMORY),
                errmsg("out of memory bulk building positional BM25 indexes")));
        }
    }
    PG_CATCH();
    {
        if (state.auxiliarySpool != nullptr) {
            _bt_spooldestroy(state.auxiliarySpool);
            state.auxiliarySpool = nullptr;
        }
        PG_RE_THROW();
    }
    PG_END_TRY();
}

static void FreePositionParallelSort(ParallelBuildShared* shared)
{
    SharedFileSetDeleteAll(&shared->sort->fileset);
    pfree(shared->sort);
}

static void PositionParallelBuildCleanup(const BgWorkerContext* context)
{
    FreePositionParallelSort(static_cast<ParallelBuildShared*>(context->bgshared));
}

static void EndPositionParallelBuild(ParallelBuildShared* shared)
{
    if (slist_is_empty(&t_thrd.bgworker_cxt.bgwlist)) {
        // No workers registered, or all of them timed out during startup.
        BgworkerListRecycleFinished();
        FreePositionParallelSort(shared);
        pfree(shared);
    } else {
        BgworkerListSyncQuit();
    }
}

static bool BuildPositionParallel(Relation heap, Relation index, Relation auxiliary, IndexInfo* info,
    const LoadedAnalyzer& analyzer,
    int requested, MemoryContext work, const StorageRoot& root, const TermDirectory& directory,
    double& tuples, double& indexed, uint64_t& documents, uint64_t& totalTerms)
{
    const int workMem = u_sess->attr.attr_memory.maintenance_work_mem;
    const MemoryContext sharedContext = INSTANCE_GET_MEM_CXT_GROUP(MEMORY_CONTEXT_STORAGE);
    auto* shared = static_cast<ParallelBuildShared*>(MemoryContextAllocZero(sharedContext, sizeof(ParallelBuildShared)));
    shared->heapId = RelationGetRelid(heap);
    shared->indexId = RelationGetRelid(index);
    shared->analyzer = analyzer;
    shared->workerMem = workMem / requested;
    SpinLockInit(&shared->mutex);
    HeapParallelscanInitialize(&shared->scan, heap);
    shared->sort = static_cast<Sharedsort*>(MemoryContextAllocZero(sharedContext, tuplesort_estimate_shared(requested)));
    tuplesort_initialize_shared(shared->sort, requested);

    bool built = false;
    PG_TRY();
    {
        int participants = LaunchBackgroundWorkers(requested, shared, PositionParallelBuildWorker,
            PositionParallelBuildCleanup);
        if (participants > 0) {
            BgworkerListWaitFinish(&participants);
        }
        if (participants > 0) {
            pg_memory_barrier();
            shared->sort->actualParticipants = participants;
            ereport(DEBUG1, (errmsg("positional BM25 build launched %d parallel workers", participants)));
            TupleTableSlot* slot = MakePostingSortSlot();
            SortCoordinateData coordinate = {false, participants, shared->sort};
            Tuplesortstate* sort = BeginPostingSort(slot, Max(1, workMem / 2), &coordinate);
            tuplesort_performsort(sort);
            try {
                MergeSortedPostings(heap, index, auxiliary, work, slot, sort, root, directory);
            } catch (const std::bad_alloc&) {
                ereport(ERROR, (errcode(ERRCODE_OUT_OF_MEMORY),
                    errmsg("out of memory merging positional BM25 postings")));
            }
            tuplesort_end(sort);
            ExecDropSingleTupleTableSlot(slot);
            tuples = shared->heapTuples;
            indexed = shared->indexTuples;
            documents = shared->documents;
            totalTerms = shared->totalTerms;
            info->ii_BrokenHotChain |= shared->brokenHotChain;
            built = true;
        }
    }
    PG_CATCH();
    {
        EndPositionParallelBuild(shared);
        PG_RE_THROW();
    }
    PG_END_TRY();
    EndPositionParallelBuild(shared);
    return built;
}

static void BuildPositionSortedSerial(Relation heap, Relation index, Relation auxiliary, IndexInfo* info,
    const LoadedAnalyzer& analyzer,
    MemoryContext work, const StorageRoot& root, const TermDirectory& directory, double& tuples, double& indexed,
    uint64_t& documents, uint64_t& totalTerms)
{
    ParallelBuildShared shared{};
    shared.analyzer = analyzer;
    auto& state = NewContextObject<WorkerBuildState>(work);
    state.shared = &shared;
    state.tupleContext = AllocSetContextCreate(work, "BM25 position serial tuple", ALLOCSET_SMALL_SIZES);
    state.slot = MakePostingSortSlot();
    state.sort = BeginPostingSort(state.slot, Max(1, u_sess->attr.attr_memory.maintenance_work_mem / 2), nullptr);
    // The same final format is produced with zero workers and with parallel build.
    tuples = tableam_index_build_scan(heap, index, info, true, SortPostingCallback, &state, nullptr);
    tuplesort_performsort(state.sort);
    MergeSortedPostings(heap, index, auxiliary, work, state.slot, state.sort, root, directory);
    tuplesort_end(state.sort);
    ExecDropSingleTupleTableSlot(state.slot);
    indexed = state.indexed;
    documents = state.documents;
    totalTerms = state.totalTerms;
}

static void CheckHeap(Relation heap, Relation index, const IndexInfo* info)
{
    if (!IS_SINGLE_NODE || GetDatabaseEncoding() != PG_UTF8 ||
        !RelationIsPermanent(heap) || !RelationIsPermanent(index) ||
        !RelationIsRelation(heap) || !RelationIsRowFormat(heap) || !RelationIsAstoreFormat(heap) ||
        RelationIsPartitioned(heap) || RelationIsPartition(heap) || RelationIsBucket(heap) ||
        RELATION_HAS_BUCKET(heap) || RelationIsSegmentTable(heap) ||
        RelationIsPartitioned(index) || RelationIsPartition(index) || RelationIsBucket(index) ||
        RELATION_HAS_BUCKET(index) || RelationIsSegmentTable(index) ||
        info->ii_Concurrent || info->ii_NumIndexAttrs != 1 || info->ii_NumIndexKeyAttrs != 1 ||
        info->ii_KeyAttrNumbers[0] <= 0 || info->ii_Expressions != NIL || info->ii_Predicate != NIL ||
        RelationGetDescr(index)->attrs[0].atttypid != TEXTOID) {
        ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
            errmsg("positional BM25 requires a complete index on one text column of a single-node permanent UTF-8 "
                   "Astore heap without partitioning, bucketing or segment storage")));
    }
}

struct ReclaimState {
    PositionPageMap pages{};
    TermDirectory directory;
    std::vector<uint8_t> bytes;
    TermBucket bucket;
    std::vector<BlockDirectoryEntry> entries;
};

static bool MarkLivePositionGraph(Relation index, const StorageRoot& root, ReclaimState& state)
{
    MarkPositionDirectoryExtent(index, state.pages, root.directory);
    ReadPositionDirectory(index, root, state.bytes);
    int64_t analyzerVersion = 0;
    if (!DecodeTermDirectory(PostingBlockBytes(state.bytes), state.directory) ||
        !ResolveIndexAnalyzer(index, SnapshotSelf, &analyzerVersion) ||
        state.directory.analyzerVersion != static_cast<uint64_t>(analyzerVersion)) {
        RaiseCorruption(index);
    }
    // Mutable bucket heads can change without advancing the root generation.
    if (state.directory.HasStableBucketHeads()) {
        return false;
    }
    for (size_t bucket = 0; bucket < POSITION_DIRECTORY_BUCKETS; ++bucket) {
        const DirectoryRef& bucketRef = state.directory.buckets[bucket];
        if (bucketRef.Empty()) {
            continue;
        }
        ReadDirectoryRef(index, root, bucketRef, state.bytes);
        // Root generation alone does not detect mutations of term slots.
        // The existing sweep protocol is only valid for the legacy graph.
        if (bucketRef.slot != 0 || IsTermSlotBucket(PostingBlockBytes(state.bytes))) {
            return false;
        }
        MarkPositionDirectoryExtent(index, state.pages, AsExtent(bucketRef));
        if (!DecodeTermBucket(bucket, PostingBlockBytes(state.bytes), state.bucket)) {
            RaiseCorruption(index);
        }
        for (const auto& term : state.bucket) {
            for (const auto& segment : term.second) {
                MarkPositionDirectoryExtent(index, state.pages, AsExtent(segment));
                ReadDirectoryRef(index, root, segment, state.bytes);
                if (!DecodeTermSegment(PostingBlockBytes(state.bytes), state.entries)) {
                    RaiseCorruption(index);
                }
                for (const auto& posting : state.entries) {
                    MarkPositionPostingExtent(index, state.pages, posting);
                }
            }
        }
    }
    return true;
}

static BlockNumber ReclaimPositionIndex(Relation index)
{
    // The caller's existing relation lock rules out any concurrent sweep.
    // Read immutable extents under that lock, before excluding other readers.
    if (!PositionPageReuseEnabled(index) || index->rd_refcnt != 1) {
        return 0;
    }
    MemoryContext work = AllocSetContextCreate(CurrentMemoryContext, "BM25 position reclaim", ALLOCSET_DEFAULT_SIZES);
    MemoryContext previous = MemoryContextSwitchTo(work);
    auto& state = NewContextObject<ReclaimState>(work);
    const StorageRoot root = ReadPositionRoot(index);
    if (!InitPositionPageMap(index, state.pages)) {
        MemoryContextSwitchTo(previous);
        MemoryContextDelete(work);
        return 0;
    }
    BlockNumber freePages = 0;
    try {
        // DML may have published or allocated unpublished pages during the
        // mark. Only sweep if the root and extent count still match under the
        // lock that excludes readers and writers; abandon this pass otherwise.
        if (MarkLivePositionGraph(index, root, state) && ConditionalLockRelation(index, AccessExclusiveLock)) {
            const StorageRoot current = ReadPositionRoot(index);
            if (PositionPageReuseEnabled(index) && index->rd_refcnt == 1 &&
                RelFileNodeEquals(current.relFileNode, root.relFileNode) && current.generation == root.generation &&
                current.directory.firstBlock == root.directory.firstBlock &&
                current.directory.byteSize == root.directory.byteSize &&
                state.pages.blockCount == RelationGetNumberOfBlocks(index)) {
                freePages = SweepPositionPages(index, state.pages);
            }
            if (freePages == 0) {
                UnlockRelation(index, AccessExclusiveLock);
            }
        }
    } catch (const std::bad_alloc&) {
        ereport(ERROR, (errcode(ERRCODE_OUT_OF_MEMORY), errmsg("out of memory reclaiming positional BM25 pages")));
    }
    MemoryContextSwitchTo(previous);
    MemoryContextDelete(work);
    // After a sweep, retain the relation lock to transaction end for standby lock replay.
    return freePages;
}

static IndexBulkDeleteResult* PositionVacuumStats(IndexVacuumInfo* info, IndexBulkDeleteResult* stats)
{
    if (stats == nullptr) {
        stats = static_cast<IndexBulkDeleteResult*>(palloc0(sizeof(IndexBulkDeleteResult)));
    }
    stats->num_pages = RelationGetNumberOfBlocks(info->index);
    stats->num_index_tuples = info->num_heap_tuples;
    stats->estimated_count = true;
    return stats;
}

} // namespace

bool PositionPageReuseEnabled(Relation index)
{
#ifdef ENABLE_MULTIPLE_NODES
    (void)index;
    return false;
#else
    return ENABLE_POSITION_PAGE_REUSE && IS_SINGLE_NODE && !ENABLE_DMS && !g_instance.smb_cxt.use_smb &&
        !RecoveryInProgress() && RelationIsPermanent(index) && !RelationUsesLocalBuffers(index) &&
        !RelationIsPartitioned(index) && !RelationIsPartition(index) &&
        !RELATION_HAS_BUCKET(index) && !RelationIsBucket(index) && !RelationIsSegmentTable(index);
#endif
}

bool PositionOnlineReclaimEnabled(Relation index)
{
#ifdef ENABLE_MULTIPLE_NODES
    (void)index;
    return false;
#else
    // Generic WAL does not conflict with standby readers holding an old slot.
    return IS_SINGLE_NODE && !ENABLE_DMS && !g_instance.smb_cxt.use_smb &&
        !RecoveryInProgress() && !XLogStandbyInfoActive() && RelationIsPermanent(index) &&
        !RelationUsesLocalBuffers(index) && !RelationIsPartitioned(index) && !RelationIsPartition(index) &&
        !RELATION_HAS_BUCKET(index) && !RelationIsBucket(index) && !RelationIsSegmentTable(index);
#endif
}

bool ReadPositionTermDirectory(Relation index, const StorageRoot& root, TermDirectory& directory,
    ScanCounters* counters)
{
    std::vector<uint8_t> bytes;
    ReadPositionDirectory(index, root, bytes, counters);
    return DecodeTermDirectory(PostingBlockBytes(bytes), directory);
}

bool LoadPositionTermSegments(Relation index, const StorageRoot& root, const TermDirectory& directory,
    const std::string& term, std::vector<std::vector<BlockDirectoryEntry>>& segments, ScanCounters* counters,
    PositionTileSnapshots* tiles, bool* disjointTree)
{
    if (disjointTree != nullptr) {
        *disjointTree = false;
    }
    const size_t number = TermBucketNumber(term);
    if (directory.HasDiskHashBuckets()) {
        const DirectoryRef slot = LookupPositionBucketTerm(index, root, directory, number, term, counters);
        if (slot.Empty()) {
            segments.clear();
            if (disjointTree != nullptr) {
                *disjointTree = true;
            }
            return true;
        }
        std::vector<DirectoryRef> refs;
        if (!ReadTermSlot(index, root, slot, refs, counters)) {
            return false;
        }
        if (refs.size() == 1 && IsPostingTreeRef(index, root, refs.front(), counters)) {
            if (disjointTree != nullptr) {
                *disjointTree = true;
            }
            if (tiles == nullptr) {
                return false;
            }
            if (refs.front().bytes != POSTING_TREE_SMALL_BYTES) {
                return CapturePostingTree(index, root, refs.front(), segments, *tiles, counters);
            }
            // SMALL append and promotion use the same bucket interlock. Re-read
            // its anchor after acquiring it; a cached small root may have moved.
            LockPage(index, POSITION_STORAGE_META_BLOCK, ShareLock);
            const BlockNumber bucket = static_cast<BlockNumber>(number + 1);
            LockPage(index, bucket, ShareLock);
            const DirectoryRef current = LookupPositionBucketTerm(index, root, directory, number, term, counters);
            bool valid = current.Empty() || ReadTermSlot(index, root, current, refs, counters);
            if (current.Empty()) {
                segments.clear();
            } else if (valid) {
                valid = refs.size() == 1 && CapturePostingTree(index, root, refs.front(), segments, *tiles, counters);
            }
            UnlockPage(index, bucket, ShareLock);
            UnlockPage(index, POSITION_STORAGE_META_BLOCK, ShareLock);
            return valid;
        }
        std::vector<uint8_t> firstBytes;
        if (!ReadPossibleTileDirectory(index, root, refs.front(), firstBytes, counters)) {
            const bool loaded = ReadSegmentRefs(index, root, refs, segments, counters, nullptr, nullptr,
                std::move(firstBytes));
            if (loaded && disjointTree != nullptr) {
                *disjointTree = true;
            }
            return loaded;
        }
        if (tiles == nullptr) {
            return false;
        }
        // Freeze only the mutable part. Sealed references remain valid after
        // releasing these locks because the scan already holds the recycle guard.
        LockPage(index, POSITION_STORAGE_META_BLOCK, ShareLock);
        const BlockNumber bucket = static_cast<BlockNumber>(number + 1);
        LockPage(index, bucket, ShareLock);
        const auto current = LookupPositionBucketTerm(index, root, directory, number, term, counters);
        bool valid = current.Empty() || ReadTermSlot(index, root, current, refs, counters);
        if (current.Empty()) {
            refs.clear();
        }
        firstBytes.clear();
        std::vector<BlockDirectoryEntry> entries;
        if (valid && !refs.empty() && ReadPossibleTileDirectory(index, root, refs.front(), firstBytes, counters)) {
            valid = CaptureTiles(index, root, PostingBlockBytes(firstBytes), *tiles, entries, counters);
            refs.erase(refs.begin());
            firstBytes.clear();
        }
        UnlockPage(index, bucket, ShareLock);
        UnlockPage(index, POSITION_STORAGE_META_BLOCK, ShareLock);
        if (!valid || !ReadSegmentRefs(index, root, refs, segments, counters, nullptr, nullptr, std::move(firstBytes))) {
            return false;
        }
        // Derive bounds from the same saved bytes used for exact reads, after
        // dropping the bucket lock; a writer may already have changed the live tile.
        for (auto& entry : entries) {
            auto found = tiles->find(entry.block);
            if (found == tiles->end() || !PopulateBlockImpacts(found->second, entry)) {
                return false;
            }
        }
        if (!entries.empty()) {
            segments.insert(segments.begin(), std::move(entries));
        }
        if (disjointTree != nullptr) {
            *disjointTree = true;
        }
        return true;
    }
    BucketDirectory bucket;
    if (!ReadBucket(index, root, directory, number, bucket, counters)) {
        return false;
    }
    const auto slot = bucket.slots.find(term);
    if (slot != bucket.slots.end()) {
        std::vector<DirectoryRef> refs;
        const bool loaded = ReadTermSlot(index, root, slot->second, refs, counters) &&
            ReadSegmentRefs(index, root, refs, segments, counters);
        if (loaded && disjointTree != nullptr) {
            *disjointTree = true;
        }
        return loaded;
    }
    const auto old = bucket.legacy.find(term);
    if (old != bucket.legacy.end()) {
        const bool loaded = ReadSegmentRefs(index, root, old->second, segments, counters);
        if (loaded && disjointTree != nullptr) {
            *disjointTree = true;
        }
        return loaded;
    }
    segments.clear();
    if (disjointTree != nullptr) {
        *disjointTree = true;
    }
    return true;
}

bool ReadPositionIndexCorpus(Relation index, Snapshot snapshot, const AnalyzedText& query, CorpusStats* output)
{
    if (output == nullptr) {
        return false;
    }
    if (snapshot == nullptr || !IsMVCCSnapshot(snapshot)) {
        ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
            errmsg("positional BM25 index statistics require an MVCC snapshot")));
    }
    struct Scratch {
        TermDirectory directory;
        TermSegments segments;
        PositionTileSnapshots snapshots;
        CorpusStats corpus{};
    };
    BackendScopedOwner<Scratch> owner;
    auto& scratch = owner.Get();
    ScanMemoryBudget memory(ScanMemoryProduct(static_cast<uint64_t>(
        u_sess->attr.attr_memory.work_mem), 1024));
    ScanCounters counters{};
    counters.memoryBudget = &memory;
    // Protect every captured immutable extent until its DF has been copied.
    // This is deliberately physical index statistics, independent of snapshot
    // visibility; callers still test each result row using that snapshot.
    PositionPageLock recycle(index, POSITION_RECYCLE_GUARD_BLOCK);
    recycle.Acquire(ShareLock);
    PositionCorpusStats totals{};
    if (!ReadPositionCorpusStats(index, &totals) || !totals.available) {
        return false;
    }
    try {
        const StorageRoot root = ReadPositionRoot(index, &counters);
        int64_t analyzerVersion = 0;
        if (!ReadPositionTermDirectory(index, root, scratch.directory, &counters) ||
            !scratch.directory.HasDiskHashBuckets() ||
            !ResolveIndexAnalyzer(index, snapshot, &analyzerVersion) ||
            scratch.directory.analyzerVersion != static_cast<uint64_t>(analyzerVersion)) {
            RaiseCorruption(index);
        }
        ChargeScanMemory(&counters, ScanMemoryProduct(query.terms.size(), sizeof(uint64_t)));
        scratch.corpus.documentFrequencies.reserve(query.terms.size());
        for (const auto& term : query.terms) {
            CHECK_FOR_INTERRUPTS();
            scratch.segments.clear();
            scratch.snapshots.clear();
            bool disjointTree = false;
            if (!LoadPositionTermSegments(index, root, scratch.directory, term.text,
                scratch.segments, &counters, &scratch.snapshots, &disjointTree) || !disjointTree) {
                RaiseCorruption(index);
            }
            uint64_t frequency = 0;
            for (const auto& segment : scratch.segments) {
                for (const auto& block : segment) {
                    if (frequency > UINT64_MAX - block.header.postingCount) {
                        RaiseCorruption(index);
                    }
                    frequency += block.header.postingCount;
                }
            }
            scratch.corpus.documentFrequencies.push_back(frequency);
        }
        // Fix all scoring parameters together after the captures. A concurrent
        // insert/vacuum can make the physical counts differ briefly; clamp DF
        // to N so that BM25 IDF remains well-defined in that interval.
        if (!ReadPositionCorpusStats(index, &totals) || !totals.available) {
            RaiseCorruption(index);
        }
        scratch.corpus.version = static_cast<int64_t>(totals.generation);
        scratch.corpus.documents = totals.documents;
        scratch.corpus.totalTerms = totals.totalTerms;
        for (auto& frequency : scratch.corpus.documentFrequencies) {
            frequency = std::min(frequency, totals.documents);
        }
        *output = std::move(scratch.corpus);
    } catch (const ScanMemoryBudgetExceeded&) {
        ereport(ERROR, (errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
            errmsg("positional BM25 index statistics exceed work_mem")));
    } catch (const std::bad_alloc&) {
        ereport(ERROR, (errcode(ERRCODE_OUT_OF_MEMORY),
            errmsg("out of memory reading positional BM25 index statistics")));
    }
    return true;
}

IndexBuildResult* BuildPositionIndex(Relation heap, Relation index, IndexInfo* info)
{
    CheckHeap(heap, index, info);
    Relation auxiliary = Bm25OpenAuxIndex(heap, index, BM25_AUX_POSITION_V2, AccessExclusiveLock, true);
    if (auxiliary == nullptr) {
        const Oid auxiliaryId = Bm25CreateAuxIndex(heap, index, BM25_AUX_POSITION_V2, false);
        auxiliary = index_open(auxiliaryId, AccessExclusiveLock);
    } else {
        Bm25ResetAuxIndex(auxiliary, false);
    }
    const AttrNumber attribute = index->rd_index->indkey.values[0];
    int64_t analyzerVersion = 0;
    const bool recorded = ResolveIndexAnalyzer(index, SnapshotSelf, &analyzerVersion);
    if (!recorded) {
        if (index->rd_createSubid == InvalidSubTransactionId) {
            ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED),
                errmsg("positional BM25 index is missing its durable analyzer binding")));
        }
        analyzerVersion = ResolveOrRegisterBuildAnalyzer(heap, index, attribute);
    }
    MemoryContext work = AllocSetContextCreate(CurrentMemoryContext, "BM25 position build", ALLOCSET_DEFAULT_SIZES);
    BuildState& state = NewContextObject<BuildState>(work);
    state.tupleContext = AllocSetContextCreate(work, "BM25 position build tuple", ALLOCSET_SMALL_SIZES);
    state.analyzer = LoadAnalyzer(analyzerVersion, SnapshotSelf, work);
    if (!recorded) {
        RecordIndexAnalyzer(heap, index, attribute, analyzerVersion);
    }
    InitPositionStorage(index);
    TermDirectory directory;
    directory.analyzerVersion = static_cast<uint64_t>(analyzerVersion);
    const StorageRoot empty = ReadPositionRoot(index);
    InitPositionDiskHashBucketHeads(index, directory);
    StorageRoot root{};
    if (!TryPublishPositionRoot(index, empty, WriteRootDirectory(index, directory), &root)) {
        RaiseCorruption(index);
    }
    double tuples = 0;
    double indexed = 0;
    uint64_t documents = 0;
    uint64_t totalTerms = 0;
    const int workers = PlanCreateIndexWorkers(heap, info);
    const bool built = workers > 0 &&
        BuildPositionParallel(heap, index, auxiliary, info, state.analyzer, workers, work, root, directory, tuples, indexed,
            documents, totalTerms);
    if (!built) {
        BuildPositionSortedSerial(heap, index, auxiliary, info, state.analyzer, work, root, directory, tuples, indexed,
            documents, totalTerms);
    }
    if (!SetPositionCorpusStats(index, documents, totalTerms, true)) {
        RaiseCorruption(index);
    }
    if (RelationNeedsWAL(index)) {
        // The new relfilenode is still private; publish only the final page images.
        LogNewpageRange(index, MAIN_FORKNUM, 0, RelationGetNumberOfBlocksInFork(index, MAIN_FORKNUM), false);
    }
    MemoryContextDelete(work);
    index_close(auxiliary, NoLock);
    IndexBuildResult* result = static_cast<IndexBuildResult*>(palloc(sizeof(IndexBuildResult)));
    result->heap_tuples = tuples;
    result->index_tuples = indexed;
    return result;
}

bool InsertPositionIndex(Relation index, Relation heap, Datum value, ItemPointer tid)
{
    int64_t analyzerVersion = 0;
    if (!ResolveIndexAnalyzer(index, SnapshotSelf, &analyzerVersion)) {
        RaiseCorruption(index);
    }
    MemoryContext work = AllocSetContextCreate(CurrentMemoryContext, "BM25 position insert", ALLOCSET_DEFAULT_SIZES);
    BuildState& state = NewContextObject<BuildState>(work);
    state.analyzer = LoadAnalyzer(analyzerVersion, SnapshotSelf, work);
    MemoryContext old = MemoryContextSwitchTo(work);
    const bool nonempty = ReadDocument(value, state.analyzer, state.document);
    MemoryContextSwitchTo(old);
    if (nonempty) {
        Relation auxiliary = Bm25OpenAuxIndex(heap, index, BM25_AUX_POSITION_V2, RowExclusiveLock);
        WriteAuxPositionDocument(heap, auxiliary, tid, state.document);
        index_close(auxiliary, NoLock);
        PublishPreparedDocument(index, static_cast<uint64_t>(analyzerVersion), MakeKey(tid), state.document, work);
        if (state.document.length > static_cast<uint64_t>(INT64_MAX) ||
            !AdjustPositionCorpusStats(index, 1, static_cast<int64_t>(state.document.length))) {
            // Legacy positional indexes predate the metapage counters. They
            // continue using their catalog statistics until rebuilt.
            if (state.document.length > static_cast<uint64_t>(INT64_MAX)) {
                RaiseLimit();
            }
        }
    }
    MemoryContextDelete(work);
    return false; // No uniqueness constraint.
}

IndexBulkDeleteResult* BulkDeletePositionIndex(IndexVacuumInfo* info, IndexBulkDeleteResult* stats,
    IndexBulkDeleteCallback callback, void* callbackState)
{
    Relation index = info->index;
    if (callback == nullptr) {
        elog(ERROR, "positional BM25 bulk deletion requires a heap callback");
    }
    LockPage(index, POSITION_STORAGE_META_BLOCK, ExclusiveLock);
    try {
        const StorageRoot root = ReadPositionRoot(index);
        TermDirectory directory;
        if (!ReadPositionTermDirectory(index, root, directory)) {
            RaiseCorruption(index);
        }
        bool modified = false;
        const bool stableHeads = directory.HasStableBucketHeads();
        const bool diskHash = directory.HasDiskHashBuckets();
        RemovedCorpusCounts removed;
        PositionCorpusStats corpus{};
        const bool maintainCorpus = ReadPositionCorpusStats(index, &corpus) && corpus.available;
        for (size_t n = 0; n < POSITION_DIRECTORY_BUCKETS; ++n) {
            if (!stableHeads && directory.buckets[n].Empty()) {
                continue;
            }
            BucketDirectory bucket;
            if (!ReadBucket(index, root, directory, n, bucket)) {
                RaiseCorruption(index);
            }
            bool bucketChanged = false;
            for (auto term = bucket.slots.begin(); term != bucket.slots.end();) {
                std::vector<DirectoryRef> refs;
                if (!ReadTermSlot(index, root, term->second, refs)) {
                    RaiseCorruption(index);
                }
                bool changed = false;
                const DirectoryRef replacement = RewriteTerm(index, root, refs, callback, callbackState, &changed,
                    nullptr, nullptr, maintainCorpus ? &removed : nullptr);
                if (changed) {
                    bucketChanged = true;
                    if (replacement.Empty()) {
                        term = bucket.slots.erase(term);
                        continue;
                    }
                    term->second = WriteTermSlot(index, {replacement});
                }
                ++term;
            }
            for (auto term = bucket.legacy.begin(); term != bucket.legacy.end();) {
                bool changed = false;
                const DirectoryRef replacement = RewriteTerm(index, root, term->second, callback,
                    callbackState, &changed, nullptr, nullptr, maintainCorpus ? &removed : nullptr);
                if (!changed) {
                    ++term;
                } else if (replacement.Empty()) {
                    bucketChanged = true;
                    term = bucket.legacy.erase(term);
                } else {
                    bucketChanged = true;
                    term->second = {replacement};
                    ++term;
                }
            }
            if (bucketChanged) {
                for (const auto& term : bucket.legacy) {
                    bucket.slots.emplace(term.first, WriteTermSlot(index, term.second));
                }
                if (diskHash) {
                    RewritePositionDiskHashBucket(index, root, directory, n, bucket.slots);
                } else if (stableHeads) {
                    WritePositionBucketHead(index, directory, n, WriteBucket(index, n, bucket.slots));
                } else {
                    directory.buckets[n] = WriteBucket(index, n, bucket.slots);
                    modified = true;
                }
            }
        }
        // Legacy roots publish all replacements through one root switch.
        if (modified && !TryPublishPositionRoot(index, root, WriteRootDirectory(index, directory))) {
            RaiseCorruption(index);
        }
        if (maintainCorpus && (removed.documents != 0 || removed.totalTerms != 0)) {
            if (removed.documents > static_cast<uint64_t>(INT64_MAX) ||
                removed.totalTerms > static_cast<uint64_t>(INT64_MAX) ||
                !AdjustPositionCorpusStats(index, -static_cast<int64_t>(removed.documents),
                    -static_cast<int64_t>(removed.totalTerms))) {
                RaiseCorruption(index);
            }
        }
    } catch (const std::bad_alloc&) {
        ereport(ERROR, (errcode(ERRCODE_OUT_OF_MEMORY), errmsg("out of memory cleaning up positional BM25")));
    }
    UnlockPage(index, POSITION_STORAGE_META_BLOCK, ExclusiveLock);
    const Oid auxiliaryId = Bm25FindAuxIndex(index, BM25_AUX_POSITION_V2, true);
    Relation auxiliary = OidIsValid(auxiliaryId) ? index_open(auxiliaryId, RowExclusiveLock) : nullptr;
    if (auxiliary != nullptr) {
        IndexVacuumInfo auxiliaryInfo = *info;
        auxiliaryInfo.index = auxiliary;
        IndexBulkDeleteResult* auxiliaryStats = btbulkdelete_internal(&auxiliaryInfo, nullptr, callback, callbackState);
        if (auxiliaryStats != nullptr) {
            pfree(auxiliaryStats);
        }
        index_close(auxiliary, NoLock);
    }
    return PositionVacuumStats(info, stats);
}

IndexBulkDeleteResult* VacuumPositionIndex(IndexVacuumInfo* info, IndexBulkDeleteResult* stats)
{
    if (info->analyze_only) {
        return stats;
    }
    stats = PositionVacuumStats(info, stats);
    stats->pages_free = ReclaimPositionIndex(info->index);
    stats->pages_deleted = stats->pages_free;
    const Oid auxiliaryId = Bm25FindAuxIndex(info->index, BM25_AUX_POSITION_V2, true);
    Relation auxiliary = OidIsValid(auxiliaryId) ? index_open(auxiliaryId, RowExclusiveLock) : nullptr;
    if (auxiliary != nullptr) {
        IndexVacuumInfo auxiliaryInfo = *info;
        auxiliaryInfo.index = auxiliary;
        IndexBulkDeleteResult* auxiliaryStats = btvacuumcleanup_internal(&auxiliaryInfo, nullptr);
        if (auxiliaryStats != nullptr) {
            pfree(auxiliaryStats);
        }
        index_close(auxiliary, NoLock);
    }
    return stats;
}

} // namespace bm25_position
