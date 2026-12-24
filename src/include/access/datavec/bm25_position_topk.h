/*
 * Copyright (c) Huawei Technologies Co., Ltd.
 * openGauss is licensed under Mulan PSL v2.
 * http://license.coscl.org.cn/MulanPSL2
 */
#ifndef BM25_POSITION_TOPK_H
#define BM25_POSITION_TOPK_H

#include <cstdint>
#include "access/relscan.h"
#include "nodes/execnodes.h"
#include "nodes/relation.h"

constexpr Oid BM25_POSITION_FLOAT8_ADD_OP = 591;

enum Bm25PositionPlanField {
    BM25_PLAN_INDEXES, BM25_PLAN_SECONDARY_ATTNO, BM25_PLAN_SCORE_NULLS_FIRST,
    BM25_PLAN_SECONDARY_NULLS_FIRST, BM25_PLAN_SCORE_RESNO, BM25_PLAN_RECHECK,
    BM25_PLAN_SECONDARY_TYPE, BM25_PLAN_HEAP_CANDIDATES, BM25_PLAN_PLAIN_INDEX
};

extern ExtensiblePlanMethods Bm25PositionTopKPlanMethods;
extern Plan* Bm25PositionTopKPlan(PlannerInfo* root, Plan* fallback, double estimatedBound);
extern bool Bm25PositionTopKSetBound(PlanState* state, int64 bound);
extern IndexScanDesc Bm25PositionCreateFetch(MemoryContext context);
// The scan owns this pin independently of any tuple stored in the slot.
extern void Bm25PositionReleaseFetchBuffer(IndexScanDesc fetch);
extern bool Bm25FetchPositionHeapTuple(Relation heap, Snapshot snapshot, std::uint64_t key, TupleTableSlot* slot,
    IndexScanDesc fetch, bool keepPagePinned = false);

#endif
