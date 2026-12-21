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
#include "tcop/pquery.h"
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
    List* partitions;
    Relation outputPartition;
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
    const auto configured = u_sess->attr.attr_memory.work_mem;
    const auto budget = configured > 0 ? ScanMemoryProduct(static_cast<std::uint64_t>(configured), 1024) : 0;
    const auto rowBudget = static_cast<std::uint64_t>(sizeof(RankedRow) * 4);
    state->counters.memoryLimitBytes = budget;
    if (state->bound < 0 || static_cast<std::uint64_t>(state->bound) > budget / rowBudget) {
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
    // TIMING OFF and ordinary queries must not pay for phase clock reads.
    const auto* instrument = state->extension.ss.ps.instrument;
    const bool explicitExplain = ActivePortal != NULL && ActivePortal->commandTag != NULL &&
        strcmp(ActivePortal->commandTag, "EXPLAIN") == 0;
    const bool explainRequestedTimer = estate->es_plannedstmt != NULL &&
        (estate->es_plannedstmt->instrument_option & INSTRUMENT_TIMER) != 0;
    state->counters.timingEnabled = explicitExplain && explainRequestedTimer &&
        instrument != NULL && instrument->need_timer;
    const char* fallback = NULL;
    if (RelationIsPartitioned(state->extension.ss.ss_currentRelation)) {
        InitFallback(state);
        PlanState* source = outerPlanState(state->fallback);
        if (IsA(source, PartIteratorState)) {
            source = outerPlanState(source);
        }
        if (!IsA(source, SeqScanState)) {
            UseOrdinary(state, "unsupported partition scan");
            return;
        }
        state->partitions = ((SeqScanState*)source)->partitions;
    }
    if (!Bm25ReadPositionTopK(&state->extension, state->attempt, options, state->result->rows,
        state->counters, state->diagnostic, &fallback, state->partitions)) {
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
    ScopedScanTimer timer(&state->counters, ScanTiming::Output);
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
    Relation heap = extension.ss.ss_currentRelation;
    if (OidIsValid(ranked.partition)) {
        if (state->outputPartition == NULL || RelationGetRelid(state->outputPartition) != ranked.partition) {
            if (state->outputPartition != NULL) {
                releaseDummyRelation(&state->outputPartition);
            }
            ListCell* cell = NULL;
            foreach (cell, state->partitions) {
                Partition part = (Partition)lfirst(cell);
                if (PartitionGetPartid(part) == ranked.partition) {
                    state->outputPartition = partitionGetRelation(heap, part);
                    break;
                }
            }
            if (state->outputPartition == NULL) {
                ereport(ERROR, (errcode(ERRCODE_INDEX_CORRUPTED), errmsg("BM25 ranked partition is unavailable")));
            }
        }
        heap = state->outputPartition;
    }
    const bool found = Bm25FetchPositionHeapTuple(heap, ps->state->es_snapshot,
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
    if (state->outputPartition != NULL) {
        releaseDummyRelation(&state->outputPartition);
    }
    state->partitions = NIL;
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
    ResetAttempt(state);
    if (state->fallback != NULL) {
        ExecEndNode(state->fallback);
    }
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

void ExplainPhaseTimings(const ScanCounters& counters, ExplainState* es)
{
    if (!es->analyze || !es->timing || !counters.timingEnabled) {
        return;
    }
    const auto ns = [&counters](ScanTiming phase) {
        return counters.timingNanos[static_cast<std::size_t>(phase)];
    };
    const auto emit = [es](const char* label, std::uint64_t nanos) {
        ExplainPropertyFloat(label, static_cast<double>(nanos) / 1000000.0, 6, es);
    };
    const auto remaining = [](std::uint64_t whole, std::uint64_t children) {
        return whole > children ? whole - children : std::uint64_t{0};
    };
    const auto run = ns(ScanTiming::Execution);
    const auto output = ns(ScanTiming::Output);
    const auto prepare = ns(ScanTiming::Prepare);
    const auto lookup = ns(ScanTiming::LookupCapture);
    const auto decode = ns(ScanTiming::NodeDecode);
    const auto encode = ns(ScanTiming::DeltaEncode);
    const auto candidate = ns(ScanTiming::CandidateSeek);
    const auto bound = ns(ScanTiming::Bound);
    const auto score = ns(ScanTiming::Score);
    const auto admission = ns(ScanTiming::Admission);
    const auto heapQual = ns(ScanTiming::HeapQual);
    const auto positionRead = ns(ScanTiming::PositionRead);
    const auto positionMatch = ns(ScanTiming::PositionMatch);
    const auto topk = ns(ScanTiming::TopK);
    ExplainPropertyText("BM25 Phase Timing Semantics",
        "wall time; Prepare includes Lookup Capture; Lookup Capture includes Node Decode and Delta Prepare; "
        "Admission includes Heap Qual, Position Read and Position Match; child times must not be added twice", es);
    emit("BM25 Phase Total ms", run + output);
    emit("BM25 Phase Execution ms", run);
    emit("BM25 Phase Prepare ms", prepare);
    emit("BM25 Phase Lookup Capture ms", lookup);
    emit("BM25 Phase Node Decode ms", decode);
    emit("BM25 Phase Delta Prepare ms", encode);
    emit("BM25 Phase Prepare Other ms", remaining(prepare, lookup));
    emit("BM25 Phase Lookup Other ms", remaining(lookup, decode + encode));
    emit("BM25 Phase Candidate Seek ms", candidate);
    emit("BM25 Phase Bound ms", bound);
    emit("BM25 Phase Score ms", score);
    emit("BM25 Phase Admission ms", admission);
    emit("BM25 Phase Heap Qual ms", heapQual);
    emit("BM25 Phase Position Read ms", positionRead);
    emit("BM25 Phase Position Match ms", positionMatch);
    emit("BM25 Phase Admission Other ms", remaining(admission, heapQual + positionRead + positionMatch));
    emit("BM25 Phase TopK ms", topk);
    emit("BM25 Phase Execution Other ms", remaining(run, prepare + candidate + bound + score + admission + topk));
    emit("BM25 Phase Output ms", output);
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
    if (state->counters.memoryLimitBytes != 0) {
        ExplainPropertyLong("BM25 Reserved Memory Bytes", state->counters.reservedMemoryBytes, es);
        ExplainPropertyLong("BM25 Memory Limit Bytes", state->counters.memoryLimitBytes, es);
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
        ExplainPhaseTimings(state->counters, es);
        ExplainPropertyLong("BM25 Candidates", state->counters.candidates, es);
        ExplainPropertyLong("BM25 Candidate Seek Calls", state->counters.candidateSeekCalls, es);
        ExplainPropertyLong("BM25 Preseek Bound Checks", state->counters.preseekBoundChecks, es);
        ExplainPropertyLong("BM25 Preseek Computed Ranges", state->counters.preseekComputedRanges, es);
        ExplainPropertyLong("BM25 Preseek Skipped Ranges", state->counters.preseekSkippedRanges, es);
        ExplainPropertyLong("BM25 Preseek Forced Seeks", state->counters.preseekForcedSeeks, es);
        ExplainPropertyLong("BM25 Rejected", state->counters.filtered, es);
        ExplainPropertyLong("BM25 Scored", state->counters.scored, es);
        ExplainPropertyLong("BM25 Score Prechecks", state->counters.scorePrechecks, es);
        ExplainPropertyLong("BM25 Score Pruned Candidates", state->counters.scorePruned, es);
        ExplainPropertyLong("BM25 Bound Ranges", state->counters.boundRanges, es);
        ExplainPropertyLong("BM25 Skipped Ranges", state->counters.skippedRanges, es);
        ExplainPropertyLong("BM25 Term Bound Computations", state->counters.termBoundComputations, es);
        ExplainPropertyLong("BM25 Paired Term Bounds", state->counters.pairedTermBounds, es);
        ExplainPropertyLong("BM25 Fallback Term Bounds", state->counters.fallbackTermBounds, es);
        ExplainPropertyLong("BM25 Paired Impact Formula Evaluations", state->counters.pairedImpactFormulaEvaluations, es);
        ExplainPropertyLong("BM25 Paired Impact Memo Hits", state->counters.pairedImpactMemoHits, es);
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
