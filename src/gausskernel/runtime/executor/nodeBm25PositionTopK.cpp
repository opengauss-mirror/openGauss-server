/*
 * Copyright (c) Huawei Technologies Co., Ltd.
 * openGauss is licensed under Mulan PSL v2.
 * http://license.coscl.org.cn/MulanPSL2
 */
#include "postgres.h"

#include <new>

#include "access/datavec/bm25_position_topk.h"
#include "access/datavec/bm25_position_topk_scan.h"
#include "access/heapam.h"
#include "access/tableam.h"
#include "access/xact.h"
#include "access/xlog.h"
#include "commands/explain.h"
#include "executor/executor.h"
#include "executor/instrument.h"
#include "knl/knl_session.h"
#include "miscadmin.h"
#include "nodes/makefuncs.h"
#include "parser/parsetree.h"
#include "storage/buf/bufmgr.h"
#include "utils/memutils.h"
#include "utils/rel.h"
#include "utils/snapmgr.h"

namespace {
using namespace bm25_position;
enum class Branch { Initial, Ordinary, Indexed, Empty };

struct Ranking {
    MemoryContextCallback callback;
    std::vector<RankedRow> rows;
};

struct TopKState {
    ExtensiblePlanState extension;
    MemoryContext attempt;
    PlanState* fallback;
    Ranking* result;
    IndexScanDesc fetch;
    std::size_t next;
    ScanCounters counters;
    Bm25PositionScanDiagnostic diagnostic;
    int flags;
    int64 bound;
    Branch branch;
    const char* reason;
};

void ReleaseRanking(std::shared_ptr<void> handle)
{
    static_cast<Ranking*>(handle.get())->~Ranking();
}

Ranking* AllocateRanking(MemoryContext context)
{
    auto* ranking = new (MemoryContextAlloc(context, sizeof(Ranking))) Ranking{};
    ranking->callback.func = ReleaseRanking;
    ranking->callback.arg = std::shared_ptr<void>(std::shared_ptr<void>(), ranking);
    MemoryContextRegisterResetCallback(context, &ranking->callback);
    return ranking;
}

void InitFallback(TopKState* state)
{
    if (state->fallback != NULL) {
        return;
    }
    PlanState* ps = &state->extension.ss.ps;
    auto* plan = (ExtensiblePlan*)ps->plan;
    auto previous = MemoryContextSwitchTo(ps->state->es_query_cxt);
    state->fallback = ExecInitNode((Plan*)linitial(plan->extensible_plans), ps->state, state->flags);
    state->extension.extensible_ps = list_make1(state->fallback);
    MemoryContextSwitchTo(previous);
}

void Begin(ExtensiblePlanState* extension, EState*, int flags)
{
    auto* state = reinterpret_cast<TopKState*>(extension);
    state->flags = flags;
    state->bound = -1;
    if ((flags & EXEC_FLAG_EXPLAIN_ONLY) != 0) {
        InitFallback(state);
    }
}

void SetSortBound(TopKState* state)
{
    auto* sort = (SortState*)state->fallback;
    sort->bounded = state->bound >= 0;
    sort->bound = state->bound;
}

void UseOrdinary(TopKState* state, const char* reason)
{
    state->branch = Branch::Ordinary;
    state->reason = reason;
    InitFallback(state);
    SetSortBound(state);
}

void SelectBranch(TopKState* state)
{
    if (state->bound == 0) {
        state->branch = Branch::Empty;
        return;
    }
    auto* estate = state->extension.ss.ps.state;
    const int64 budget = static_cast<int64>(u_sess->attr.attr_memory.work_mem) * 1024;
    const auto rowBudget = static_cast<int64>(sizeof(RankedRow) * 4);
    if (state->bound < 0 || state->bound > budget / rowBudget) {
        UseOrdinary(state, "missing or over-budget tuple bound");
        return;
    }
    if ((state->flags & (EXEC_FLAG_BACKWARD | EXEC_FLAG_MARK)) != 0 ||
        estate->es_epqTupleSlot != NULL || estate->es_snapshot == NULL || !IsMVCCSnapshot(estate->es_snapshot) ||
        IsolationIsSerializable() || RecoveryInProgress()) {
        UseOrdinary(state, "executor snapshot or scan mode requires the ordinary path");
        return;
    }
    if (state->attempt == NULL) {
        state->attempt = AllocSetContextCreate(estate->es_query_cxt, "BM25 TopK Scan", ALLOCSET_DEFAULT_SIZES);
    }
    auto* plan = (ExtensiblePlan*)state->extension.ss.ps.plan;
    const TopKOptions options{static_cast<std::size_t>(state->bound),
        intVal(list_nth(plan->extensible_private, BM25_PLAN_SCORE_NULLS_FIRST)) != 0,
        intVal(list_nth(plan->extensible_private, BM25_PLAN_SECONDARY_NULLS_FIRST)) != 0};
    state->result = AllocateRanking(state->attempt);
    const char* fallback = NULL;
    if (!Bm25ReadPositionTopK(&state->extension, state->attempt, options, state->result->rows,
        state->counters, state->diagnostic, &fallback)) {
        ExecClearTuple(state->extension.ss.ss_ScanTupleSlot);
        MemoryContextReset(state->attempt);
        state->result = NULL;
        UseOrdinary(state, fallback != NULL ? fallback : "position sources unavailable");
        return;
    }
    state->fetch = Bm25PositionCreateFetch(state->attempt);
    state->branch = Branch::Indexed;
}

TupleTableSlot* OutputRanked(TopKState* state)
{
    auto& extension = state->extension;
    auto* ps = &extension.ss.ps;
    auto* output = ps->ps_ResultTupleSlot;
    auto* doc = extension.ss.ss_ScanTupleSlot;
    ExecClearTuple(output);
    ExecClearTuple(doc);
    ResetExprContext(ps->ps_ExprContext);
    if (state->next >= state->result->rows.size()) {
        return output;
    }
    const auto& ranked = state->result->rows[state->next++];
    const auto* usage = u_sess->instr_cxt.pg_buffer_usage;
    const auto reads = usage == nullptr ? 0 : usage->shared_blks_read;
    const bool found = Bm25FetchPositionHeapTuple(extension.ss.ss_currentRelation, ps->state->es_snapshot,
        ranked.row, doc, state->fetch);
    state->counters.heapPageReads += usage == nullptr ? 0 : usage->shared_blks_read - reads;
    if (!found) {
        ereport(ERROR, (errcode(ERRCODE_INDEX_CORRUPTED),
            errmsg("positional BM25 could not refetch a ranked heap row under the statement snapshot")));
    }
    auto* plan = (ExtensiblePlan*)ps->plan;
    auto* score = get_tle_by_resno(ps->plan->targetlist,
        intVal(list_nth(plan->extensible_private, BM25_PLAN_SCORE_RESNO)));
    auto previous = MemoryContextSwitchTo(ps->ps_ExprContext->ecxt_per_tuple_memory);
    ListCell* lc = NULL;
    foreach (lc, ps->plan->targetlist) {
        auto* target = (TargetEntry*)lfirst(lc);
        const int outputAttr = target->resno - 1;
        if (equal(target->expr, score->expr)) {
            output->tts_isnull[outputAttr] = ranked.scoreIsNull;
            output->tts_values[outputAttr] = ranked.scoreIsNull ? 0 : Float8GetDatum(ranked.score);
        } else {
            output->tts_values[outputAttr] = tableam_tslot_getattr(doc, ((Var*)target->expr)->varattno,
                &output->tts_isnull[outputAttr]);
        }
    }
    MemoryContextSwitchTo(previous);
    return ExecStoreVirtualTuple(output);
}

TupleTableSlot* ReadNext(ExtensiblePlanState* extension)
{
    auto* state = reinterpret_cast<TopKState*>(extension);
    if (state->branch == Branch::Initial) {
        SelectBranch(state);
    }
    switch (state->branch) {
        case Branch::Ordinary: return ExecProcNode(state->fallback);
        case Branch::Indexed: return OutputRanked(state);
        default: return NULL;
    }
}

void ResetAttempt(TopKState* state)
{
    ExecClearTuple(state->extension.ss.ps.ps_ResultTupleSlot);
    ExecClearTuple(state->extension.ss.ss_ScanTupleSlot);
    if (state->attempt != NULL) {
        MemoryContextReset(state->attempt);
    }
    state->result = NULL;
    state->fetch = NULL;
    state->next = 0;
    state->reason = NULL;
    state->counters = {};
    state->diagnostic = {};
    state->branch = Branch::Initial;
}

void End(ExtensiblePlanState* extension)
{
    auto* state = reinterpret_cast<TopKState*>(extension);
    if (state->fallback != NULL) {
        ExecEndNode(state->fallback);
    }
    ResetAttempt(state);
    if (state->attempt != NULL) {
        MemoryContextDelete(state->attempt);
    }
}

void Rescan(ExtensiblePlanState* extension)
{
    auto* state = reinterpret_cast<TopKState*>(extension);
    ResetAttempt(state);
    if (state->fallback != NULL) {
        if (extension->ss.ps.chgParam != NULL) {
            UpdateChangedParamSet(state->fallback, extension->ss.ps.chgParam);
        }
        SetSortBound(state);
        ExecReScan(state->fallback);
    }
}

void Explain(ExtensiblePlanState* extension, List*, ExplainState* es)
{
    auto* state = reinterpret_cast<TopKState*>(extension);
    const char* branch = "Not executed";
    switch (state->branch) {
        case Branch::Ordinary: branch = "Ordinary"; break;
        case Branch::Indexed: branch = "Score-First"; break;
        case Branch::Empty: branch = "Empty"; break;
        default: break;
    }
    ExplainPropertyText("BM25 Execution Mode", branch, es);
    if (state->reason != NULL) {
        ExplainPropertyText("BM25 Fallback Reason", state->reason, es);
    }
    if (state->bound >= 0) {
        ExplainPropertyLong("BM25 Top K", state->bound, es);
    }
    if (state->diagnostic.sourceCount > 0) {
        List* versions = NIL;
        for (int i = 0; i < state->diagnostic.sourceCount; ++i) {
            const auto& source = state->diagnostic.sources[i];
            if (OidIsValid(source.statsIndex)) {
                versions = lappend(versions, psprintf("attnum %d: analyzer " INT64_FORMAT
                    ", index %u, generation " INT64_FORMAT, source.attribute,
                    static_cast<int64>(source.analyzer), source.statsIndex, static_cast<int64>(source.stats)));
            } else {
                versions = lappend(versions, psprintf("attnum %d: analyzer " INT64_FORMAT ", stats " INT64_FORMAT,
                    source.attribute, static_cast<int64>(source.analyzer), static_cast<int64>(source.stats)));
            }
        }
        ExplainPropertyList("BM25 Source Versions", versions, es);
        list_free_deep(versions);
    }
    if (state->diagnostic.sourceCount > 0 || state->branch == Branch::Indexed) {
        ExplainPropertyLong("BM25 Directory Page Accesses", state->counters.directoryPageAccesses, es);
        ExplainPropertyLong("BM25 Posting Page Accesses", state->counters.postingPageAccesses, es);
        ExplainPropertyLong("BM25 Directory Page Reads", state->counters.directoryPageReads, es);
        ExplainPropertyLong("BM25 Posting Page Reads", state->counters.postingPageReads, es);
        ExplainPropertyLong("BM25 Heap Page Reads", state->counters.heapPageReads, es);
    }
    if (state->branch == Branch::Indexed) {
        ExplainPropertyText("BM25 Candidate Source", OidIsValid(state->diagnostic.plainIndexOid) ?
            "Plain BM25 postings with heap zero-score completion" :
            state->diagnostic.heapCandidates ? "Heap roots (strict SQL predicate)" : "Phrase term postings", es);
        if (OidIsValid(state->diagnostic.plainIndexOid)) {
            ExplainPropertyLong("BM25 Plain Index OID", state->diagnostic.plainIndexOid, es);
            ExplainPropertyLong("BM25 Plain Loaded Postings", state->diagnostic.plainPostingCount, es);
            ExplainPropertyFloat("BM25 Plain Initialization Time", state->diagnostic.plainInitMilliseconds, 3, es);
            ExplainPropertyText("BM25 Plain Zero Score Completion", state->diagnostic.plainZeroFill ? "yes" : "no", es);
        }
        ExplainPropertyLong("BM25 Heap Root Pages", state->diagnostic.heapRootPages, es);
        ExplainPropertyLong("BM25 SQL Qual Checks", state->diagnostic.qualChecks, es);
        ExplainPropertyLong("BM25 SQL Qual Rejected", state->diagnostic.qualRejected, es);
        ExplainPropertyLong("BM25 Candidates", state->counters.candidates, es);
        ExplainPropertyLong("BM25 Rejected", state->counters.filtered, es);
        ExplainPropertyLong("BM25 Scored", state->counters.scored, es);
        ExplainPropertyLong("BM25 Score Prechecks", state->counters.scorePrechecks, es);
        ExplainPropertyLong("BM25 Score Pruned Candidates", state->counters.scorePruned, es);
        ExplainPropertyLong("BM25 Bound Ranges", state->counters.boundRanges, es);
        ExplainPropertyLong("BM25 Skipped Ranges", state->counters.skippedRanges, es);
        ExplainPropertyLong("BM25 Term Bound Computations", state->counters.termBoundComputations, es);
        ExplainPropertyLong("BM25 Paired Term Bounds", state->counters.pairedTermBounds, es);
        ExplainPropertyLong("BM25 Fallback Term Bounds", state->counters.fallbackTermBounds, es);
        ExplainPropertyLong("BM25 Pruning Pauses", state->counters.pruningPauses, es);
        ExplainPropertyLong("BM25 Pruning Paused Candidates", state->counters.pruningPausedCandidates, es);
        ExplainPropertyLong("BM25 Candidate Heap Fetches", state->counters.heapFetches, es);
        ExplainPropertyLong("BM25 Ranked Heap Fetches", state->next, es);
        ExplainPropertyLong("BM25 Decoded Row Keys", state->counters.keyDecodes, es);
        ExplainPropertyLong("BM25 Decoded Term Frequencies", state->counters.tfDecodes, es);
        ExplainPropertyLong("BM25 Decoded Positions", state->counters.positionDecodes, es);
        if (state->counters.hasThreshold) {
            ExplainPropertyLong("BM25 First Threshold Row Key", state->counters.firstThresholdRow, es);
            ExplainPropertyFloat("BM25 First Threshold Score", state->counters.firstThresholdScore, 15, es);
        }
        if (state->counters.skippedRanges != 0) {
            ExplainPropertyLong("BM25 First Skipped Range Start", state->counters.firstSkippedRow, es);
            ExplainPropertyLong("BM25 First Skipped Range End", state->counters.firstSkippedEnd, es);
        }
    }
}

char methodName[] = "BM25 TopK Scan";
const ExtensibleExecMethods execMethods{methodName, Begin, ReadNext, End, Rescan, Explain};

Node* Create(ExtensiblePlan*)
{
    auto* state = (TopKState*)palloc0(sizeof(TopKState));
    NodeSetTag(&state->extension, T_ExtensiblePlanState);
    state->extension.methods = &execMethods;
    return (Node*)&state->extension;
}
} // namespace

ExtensiblePlanMethods Bm25PositionTopKPlanMethods{methodName, Create};

bool Bm25PositionTopKSetBound(PlanState* ps, int64 bound)
{
    if (ps == NULL || !IsA(ps, ExtensiblePlanState) || ((ExtensiblePlanState*)ps)->methods != &execMethods) {
        return false;
    }
    reinterpret_cast<TopKState*>(ps)->bound = bound;
    return true;
}

IndexScanDesc Bm25PositionCreateFetch(MemoryContext context)
{
    auto fetch = (IndexScanDesc)MemoryContextAllocZero(context, SizeofIndexScanDescData + MaxHeapTupleSize);
    // heap_hot_search_buffer expects the tuple kind to be initialized by the scan.
    fetch->xs_ctup.tupTableType = HEAP_TUPLE;
    ItemPointerSetInvalid(&fetch->xs_ctup.t_self);
    fetch->xs_cbuf = InvalidBuffer;
    return fetch;
}

void Bm25PositionReleaseFetchBuffer(IndexScanDesc fetch)
{
    Buffer buffer = fetch->xs_cbuf;
    fetch->xs_cbuf = InvalidBuffer;
    if (BufferIsValid(buffer)) {
        ReleaseBuffer(buffer);
    }
}

bool Bm25FetchPositionHeapTuple(Relation heap, Snapshot snapshot, std::uint64_t key, TupleTableSlot* slot,
    IndexScanDesc fetch, bool keepPagePinned)
{
    ExecClearTuple(slot);
    std::uint32_t block = 0;
    std::uint16_t offset = 0;
    if (!bm25_position::DecodeHeapRootKey(key, &block, &offset)) {
        ereport(ERROR, (errcode(ERRCODE_INDEX_CORRUPTED), errmsg("invalid heap key in positional BM25 index")));
    }
    ItemPointerData tid;
    ItemPointerSet(&tid, block, offset);
    Buffer buffer;
    if (keepPagePinned) {
        // A read error may follow release of the previous page.
        Buffer previous = fetch->xs_cbuf;
        fetch->xs_cbuf = InvalidBuffer;
        buffer = ReleaseAndReadBuffer(previous, heap, block);
        fetch->xs_cbuf = buffer;
    } else {
        buffer = ReadBuffer(heap, block);
    }
    if (!BufferIsValid(buffer)) {
        return false;
    }
    LockBuffer(buffer, BUFFER_LOCK_SHARE);
    bool found = heap_hot_search_buffer(&tid, heap, buffer, snapshot, &fetch->xs_ctup, &fetch->xs_ctbuf_hdr,
        NULL, true, NULL);
    LockBuffer(buffer, BUFFER_LOCK_UNLOCK);
    if (found) {
        ExecStoreTuple(&fetch->xs_ctup, slot, buffer, false);
    }
    if (!keepPagePinned) {
        ReleaseBuffer(buffer);
    }
    return found;
}
