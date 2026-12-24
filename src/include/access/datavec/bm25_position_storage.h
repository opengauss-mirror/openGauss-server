/*
 * Copyright (c) 2026 Huawei Technologies Co., Ltd.
 * openGauss is licensed under Mulan PSL v2.
 * http://license.coscl.org.cn/MulanPSL2
 */

#ifndef BM25_POSITION_STORAGE_H
#define BM25_POSITION_STORAGE_H

#include "postgres.h"

#include <map>
#include <memory>

#include "access/datavec/bm25_position_directory.h"
#include "access/datavec/bm25_position_scan.h"
#include "utils/rel.h"

namespace bm25_position {

constexpr BlockNumber POSITION_STORAGE_META_BLOCK = 0;
constexpr Size POSITION_STORAGE_MAX_DIRECTORY_BYTES = 64 * 1024 * 1024;

struct StorageExtent {
    BlockNumber firstBlock = InvalidBlockNumber;
    uint32_t byteSize = 0;
    uint16_t firstSlot = 0;
    StorageExtent() = default;
    StorageExtent(BlockNumber first, uint32_t bytes, uint16_t slot = 0)
        : firstBlock(first), byteSize(bytes), firstSlot(slot) {}
};

struct StorageRoot {
    uint64_t generation;
    StorageExtent directory;
    RelFileNode relFileNode;
    uint32_t retiredCount = 0;
};

// The root stores the address of one page containing independently published
// bucket references. The writer must hold the logical bucket or topology lock.
void InitPositionBucketHeads(Relation index, TermDirectory& directory);
DirectoryRef ReadPositionBucketHead(Relation index, const TermDirectory& directory, size_t number,
    ScanCounters* counters = nullptr);
void WritePositionBucketHead(Relation index, const TermDirectory& directory, size_t number, const DirectoryRef& ref);

void InitPositionDiskHashBucketHeads(Relation index, TermDirectory& directory);
DirectoryRef LookupPositionBucketTerm(Relation index, const StorageRoot& root, const TermDirectory& directory,
    size_t bucket, const std::string& term, ScanCounters* counters = nullptr);
void LookupPositionBucketTerms(Relation index, const StorageRoot& root, const TermDirectory& directory,
    size_t bucket, const std::vector<const std::string*>& terms, std::vector<DirectoryRef>& refs,
    ScanCounters* counters = nullptr);
void ReadPositionDiskHashBucket(Relation index, const StorageRoot& root, const TermDirectory& directory,
    size_t bucket, TermSlotBucket& terms, ScanCounters* counters = nullptr);
// The bucket (or the entire topology) must be locked against concurrent writers.
void AppendPositionBucketTerms(Relation index, const StorageRoot& root, const TermDirectory& directory,
    size_t bucket, const TermSlotBucket& terms, bool building = false);
void RewritePositionDiskHashBucket(Relation index, const StorageRoot& root, const TermDirectory& directory,
    size_t bucket, const TermSlotBucket& terms);

// Counts buffer page visits, including cache hits, across the compactions
// within one publication.
struct PositionIOBudgetExceeded {};

class PositionIOBudget {
public:
    explicit PositionIOBudget(uint64_t pages) : remaining_(pages) {}
    void Charge(uint64_t pages);

private:
    uint64_t remaining_;
};

// Readers register their heap snapshot before taking the root, and keep the
// index relation lock until all use of the root and its extents has ended.
void InitPositionStorage(Relation index);
bool IsPositionStorage(Relation index);
StorageRoot ReadPositionRoot(Relation index, ScanCounters* counters = nullptr);
// Only enqueue packed extents after unlinking their last published reference.
void EnqueuePositionRetired(Relation index, const std::vector<StorageExtent>& candidates);
// The caller must exclude readers before freeing the popped extents.
// Removing the entries is WAL-logged before returning them for reuse.
void PopPositionRetired(Relation index, size_t limit, std::vector<StorageExtent>& out);

StorageExtent WritePositionDirectory(Relation index, const std::vector<uint8_t>& bytes,
    PositionIOBudget* budget = nullptr, bool pack = true, bool building = false);
bool ReplacePositionDirectorySlot(Relation index, const StorageExtent& extent, const std::vector<uint8_t>& bytes);
bool CompareReplacePositionDirectorySlot(Relation index, const StorageExtent& extent,
    const std::vector<uint8_t>& expected, const std::vector<uint8_t>& replacement);
void ReadPositionDirectory(Relation index, const StorageRoot& root, std::vector<uint8_t>& bytes,
    ScanCounters* counters = nullptr, PositionIOBudget* budget = nullptr);

// A false result means that the root changed. Retrying requires reading the
// new root and rebuilding the directory from it; it cannot overwrite new DML.
// A fully written but unpublished extent remains unreachable.
bool TryPublishPositionRoot(Relation index, const StorageRoot& expected, const StorageExtent& replacement,
    StorageRoot* published = nullptr);

void WritePositionPostingBlock(Relation index, const PostingBlockData& data, BlockDirectoryEntry& entry,
    PositionIOBudget* budget = nullptr, bool building = false);
void ReadPositionPostingHeader(Relation index, uint64_t block, PostingBlockHeader& header);

struct PositionPageMap {
    BlockNumber blockCount;
    uint8_t* live;
};

bool PositionPageReuseEnabled(Relation index);
// Allocate in the caller's memory context. Mark under an ordinary relation
// lock, which protects immutable extents from other sweeps. To sweep, acquire
// AccessExclusiveLock and recheck the marked root and relation size. Keep the
// exclusive lock through transaction end if any pages were freed.
bool InitPositionPageMap(Relation index, PositionPageMap& pages);
void MarkPositionDirectoryExtent(Relation index, PositionPageMap& pages, const StorageExtent& extent);
void MarkPositionPostingExtent(Relation index, PositionPageMap& pages, const BlockDirectoryEntry& entry);
BlockNumber SweepPositionPages(Relation index, const PositionPageMap& pages);

using PositionTileSnapshots = std::map<uint64_t, PostingBlockData>;

class RelationPostingSource final : public PostingSource {
public:
    explicit RelationPostingSource(Relation index, ScanCounters* counters = nullptr, PositionIOBudget* budget = nullptr,
        bool cachePositions = false, const PositionTileSnapshots* tiles = nullptr);
    bool ReadBytes(uint64_t block, PostingStream stream, size_t offset, size_t size,
        std::vector<uint8_t>& bytes) override;

private:
    void ReadCachedPositions(Size offset, Size size, std::vector<uint8_t>& bytes, uint64_t* accesses);

    Relation index_;
    RelFileNode relFileNode_;
    ScanCounters* counters_;
    PositionIOBudget* budget_;
    const PositionTileSnapshots* tiles_;
    uint64_t headerBlock_ = InvalidBlockNumber;
    PostingBlockHeader header_ = {};
    StorageExtent extent_;
    std::vector<uint8_t> packedPosting_;
    // No buffer pin survives a read.
    bool cachePositions_;
    std::unique_ptr<uint8_t[]> positionPage_;
    BlockNumber cachedPositionPage_ = InvalidBlockNumber;
};

}  // namespace bm25_position

#endif  // BM25_POSITION_STORAGE_H
