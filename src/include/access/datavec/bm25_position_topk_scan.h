/*
 * Copyright (c) 2026 Huawei Technologies Co., Ltd.
 * openGauss is licensed under Mulan PSL v2.
 * http://license.coscl.org.cn/MulanPSL2
 */
#ifndef BM25_POSITION_TOPK_SCAN_H
#define BM25_POSITION_TOPK_SCAN_H

#include "nodes/execnodes.h"
#include "access/datavec/bm25_position_scan.h"

struct Bm25PositionSourceDiagnostic {
    AttrNumber attribute;
    std::int64_t analyzer;
    std::int64_t stats;
    Oid statsIndex;
};

struct Bm25PositionScanDiagnostic {
    static constexpr int MAX_SOURCES = 64;
    Bm25PositionSourceDiagnostic sources[MAX_SOURCES];
    int sourceCount;
    bool heapCandidates;
    std::uint64_t heapRootPages;
    std::uint64_t qualChecks;
    std::uint64_t qualRejected;
    Oid plainIndexOid;
    std::uint64_t plainPostingCount;
    double plainInitMilliseconds;
    bool plainZeroFill;
};

// Returns false before publishing any result if the ordinary path is required.
extern bool Bm25ReadPositionTopK(ExtensiblePlanState* state, MemoryContext attemptContext,
    const bm25_position::TopKOptions& options, std::vector<bm25_position::RankedRow>& rows,
    bm25_position::ScanCounters& counters, Bm25PositionScanDiagnostic& diagnostic,
    const char** fallbackReason);

#endif
