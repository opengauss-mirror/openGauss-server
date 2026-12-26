/*
 * openGauss is licensed under Mulan PSL v2.
 * See http://license.coscl.org.cn/MulanPSL2.
 */
#ifndef BM25_PLAIN_TOPK_H
#define BM25_PLAIN_TOPK_H

#include "access/datavec/bm25_position_topk_scan.h"

// Experimental strict SQL LIKE admission over an ordinary, non-position BM25
// index. Scores retain the native float <&> arithmetic; no position index or
// position corpus is consulted.
extern bool Bm25ReadPlainLikeTopK(ExtensiblePlanState* state, MemoryContext attemptContext,
    const bm25_position::TopKOptions& options, std::vector<bm25_position::RankedRow>& rows,
    bm25_position::ScanCounters& counters, Bm25PositionScanDiagnostic& diagnostic,
    const char** fallbackReason);

#endif
