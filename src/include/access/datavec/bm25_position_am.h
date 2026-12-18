/*
 * Copyright (c) 2026 Huawei Technologies Co., Ltd.
 * openGauss is licensed under Mulan PSL v2.
 * http://license.coscl.org.cn/MulanPSL2
 */

#ifndef BM25_POSITION_AM_H
#define BM25_POSITION_AM_H

#include "postgres.h"
#include "access/genam.h"
#include "access/datavec/bm25_position_directory.h"
#include "access/datavec/bm25_position_storage.h"
#include "nodes/execnodes.h"
#include "utils/snapshot.h"

namespace bm25_position {

struct AnalyzedText;
struct CorpusStats;

// The guard is an index-wide lock tag, never a physical buffer address.
constexpr BlockNumber POSITION_RECYCLE_GUARD_BLOCK = InvalidBlockNumber;
bool PositionOnlineReclaimEnabled(Relation index);
bool TryLockPositionRecycle(Relation index);
void UnlockPositionRecycle(Relation index);

bool ReadPositionTermDirectory(Relation index, const StorageRoot& root, TermDirectory& directory,
    ScanCounters* counters = nullptr);
bool LoadPositionTermSegments(Relation index, const StorageRoot& root, const TermDirectory& directory,
    const std::string& term, std::vector<std::vector<BlockDirectoryEntry>>& segments, ScanCounters* counters = nullptr,
    PositionTileSnapshots* tiles = nullptr, bool* disjointTree = nullptr);

// Returns false for an old index without maintained physical corpus counters.
// Capture memory is bounded by work_mem; exhaustion raises an ERROR, not a
// silent switch to a different scoring source within the statement.
bool ReadPositionIndexCorpus(Relation index, Snapshot snapshot, const AnalyzedText& query, CorpusStats* output);

// A new logical index pins the column binding, and REINDEX reuses that pin.
IndexBuildResult* BuildPositionIndex(Relation heap, Relation index, IndexInfo* info);
bool InsertPositionIndex(Relation index, Relation heap, Datum value, ItemPointer tid);
IndexBulkDeleteResult* BulkDeletePositionIndex(IndexVacuumInfo* info, IndexBulkDeleteResult* stats,
    IndexBulkDeleteCallback callback, void* callbackState);
IndexBulkDeleteResult* VacuumPositionIndex(IndexVacuumInfo* info, IndexBulkDeleteResult* stats);

} // namespace bm25_position

#endif
