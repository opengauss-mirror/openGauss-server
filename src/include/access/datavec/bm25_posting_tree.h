/*
 * Copyright (c) 2026 Huawei Technologies Co., Ltd.
 * openGauss is licensed under Mulan PSL v2.
 * http://license.coscl.org.cn/MulanPSL2
 */
#ifndef BM25_POSTING_TREE_H
#define BM25_POSTING_TREE_H

#include "access/datavec/bm25_position_storage.h"
#include "access/datavec/bm25_posting_tree_codec.h"

namespace bm25_position {

struct PostingTreeWriteStats {
    uint64_t nodeReads = 0;
    uint64_t nodeWrites = 0;
    uint64_t nodesCreated = 0;
    uint64_t deltaAppends = 0;
    uint64_t deltaConflicts = 0;
    uint64_t leafRepacks = 0;
    uint64_t leafSplits = 0;
    uint64_t internalSplits = 0;
    uint64_t rootPromotions = 0;
    uint64_t postingBlocksWritten = 0;
    uint64_t postingsRewritten = 0;
    uint64_t postingBytesRewritten = 0;
};

bool IsPostingTreeRef(Relation index, const StorageRoot& storage, const DirectoryRef& ref,
    ScanCounters* counters = nullptr);

// The caller protects the term anchor with its bucket lock while the root is
// empty or SMALL. A LARGE root never changes address. Its tuple lock protects
// structural changes; ordinary delta appends use a shared tuple lock and CAS.
// Retired objects are only candidates: enqueue them after publishing any new
// term-anchor reference, while retaining the existing reader/recycle protocol.
// When supplied, inserted reports whether this call added a distinct row key.
DirectoryRef InsertPostingTree(Relation index, const StorageRoot& storage, const DirectoryRef& root,
    const BlockPosting& posting, std::vector<StorageExtent>* retired = nullptr,
    PositionIOBudget* budget = nullptr, bool building = false, PostingTreeWriteStats* stats = nullptr,
    bool* inserted = nullptr);

// Input block descriptors must be sorted, disjoint, complete, and immutable.
// All leaves/internal nodes are written once, bottom-up, with empty deltas.
DirectoryRef BuildPostingTree(Relation index, const std::vector<BlockDirectoryEntry>& blocks,
    bool building = true, PositionIOBudget* budget = nullptr, PostingTreeWriteStats* stats = nullptr);

// The caller holds its normal scan/recycle guard for immutable base blocks.
// For SMALL it additionally holds the bucket shared lock while capturing.
// Only bounded mutable deltas are copied, never the immutable base payloads.
// Base and delta are separate segments because their key ranges can overlap.
bool CapturePostingTree(Relation index, const StorageRoot& storage, const DirectoryRef& root,
    std::vector<std::vector<BlockDirectoryEntry>>& segments, PositionTileSnapshots& snapshots,
    ScanCounters* counters = nullptr, PositionIOBudget* budget = nullptr);

// Used under the existing reachability-sweep exclusion contract. Marks nodes,
// their right siblings (including an interrupted split), and base objects.
void MarkPostingTree(Relation index, const StorageRoot& storage, const DirectoryRef& root,
    PositionPageMap& pages);

} // namespace bm25_position
#endif // BM25_POSTING_TREE_H
