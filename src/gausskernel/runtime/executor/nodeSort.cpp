/*
 * Copyright (c) 2026 Huawei Technologies Co., Ltd.
 * openGauss-server is licensed under Mulan PSL v2.
 * You can use this software according to the terms and conditions of the Mulan PSL v2.
 * You may obtain a copy of Mulan PSL v2 at:
 *          http://license.coscl.org.cn/MulanPSL2
 * THIS SOFTWARE IS PROVIDED ON AN "AS IS" BASIS, WITHOUT WARRANTIES OF ANY KIND,
 * EITHER EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO NON-INFRINGEMENT,
 * MERCHANTABILITY OR FIT FOR A PARTICULAR PURPOSE.
 * See the Mulan PSL v2 for more details.
 */
/* -------------------------------------------------------------------------
 *
 * nodeSort.cpp
 *	  Routines to handle sorting of relations.
 *
 * Portions Copyright (c) 1996-2012, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 *
 *
 * IDENTIFICATION
 *	  src/gausskernel/runtime/executor/nodeSort.cpp
 *
 * -------------------------------------------------------------------------
 */
#include "postgres.h"
#include "knl/knl_variable.h"

#include "access/tableam.h"
#include "executor/exec/execdebug.h"
#include "executor/node/nodePartIterator.h"
#include "executor/node/nodeSort.h"
#include "miscadmin.h"
#include "optimizer/streamplan.h"
#include "pgstat.h"
#include "instruments/instr_unique_sql.h"
#include "utils/tuplesort.h"
#include "utils/sortsupport.h"
#include "workload/workload.h"

#include "optimizer/var.h"
#include "optimizer/tlist.h"

#ifdef PGXC
#include "pgxc/pgxc.h"
#endif

static TupleTableSlot* ExecSort(PlanState* state);

static bool same_sort_prefix(SortState* node, TupleTableSlot* slot)
{
    Sort* plan = (Sort*)node->ss.ps.plan;
    TupleTableSlot* pivot = node->ss.ss_ScanTupleSlot;

    for (int i = 0; i < plan->nPresortedCols; i++) {
        SortSupport key = &node->presortedKeys[i];
        bool slotIsNull = false;
        bool pivotIsNull = false;
        Datum slotValue = tableam_tslot_getattr(slot, key->ssup_attno, &slotIsNull);
        Datum pivotValue = tableam_tslot_getattr(pivot, key->ssup_attno, &pivotIsNull);
        if (ApplySortComparator(slotValue, slotIsNull, pivotValue, pivotIsNull, key) != 0) {
            return false;
        }
    }
    return true;
}

/* Read through the entire prefix group containing the runtime LIMIT + OFFSET. */
static void load_prefix_sort_tuples(SortState* node, Tuplesortstate* sortstate)
{
    int64 inputTuples = 0;
    TupleTableSlot* pivot = node->ss.ss_ScanTupleSlot;
    TupleTableSlot* slot = ExecProcNode(outerPlanState(node));
    while (!TupIsNull(slot)) {
        if (inputTuples == node->bound) {
            if (!same_sort_prefix(node, slot)) {
                break;
            }
        } else if (++inputTuples == node->bound) {
            ExecCopySlot(pivot, slot);
        }
        tuplesort_puttupleslot(sortstate, slot);
        slot = ExecProcNode(outerPlanState(node));
    }
    (void)ExecClearTuple(pivot);
}

/* ----------------------------------------------------------------
 *		ExecSort
 *
 *		Sorts tuples from the outer subtree of the node using tuplesort,
 *		which saves the results in a temporary file or memory. After the
 *		initial call, returns a tuple from the file with each call.
 *
 *      There are two distinct ways that this sort can be performed:
 *
 *      1) When the result is a single column we perform a Datum sort.
 *
 *      2) When the result contains multiple columns we perform a tuple sort.
 *
 *      We could do this by always performing a tuple sort, however sorting
 *      Datums only can be significantly faster than sorting tuples,
 *      especially when the Datums are of a pass-by-value type.
 *
 *		Conditions:
 *		  -- none.
 *
 *		Initial States:
 *		  -- the outer child is prepared to return the first tuple.
 * ----------------------------------------------------------------
 */
static TupleTableSlot* ExecSort(PlanState* state)
{
    SortState* node = castNode(SortState, state);
    TupleTableSlot* slot = NULL;

    CHECK_FOR_INTERRUPTS();

    /*
     * get state info from node
     */
    SO1_printf("ExecSort: %s\n", "entering routine");

    EState* estate = node->ss.ps.state;
    ScanDirection dir = estate->es_direction;
    Tuplesortstate* tuple_sortstate = (Tuplesortstate*)node->tuplesortstate;
    TimestampTz start_time = 0;

    /*
     * If first time through, read all tuples from outer plan and pass them to
     * tuplesort.c. Subsequent calls just fetch tuples from tuplesort.
     */
    if (!node->sort_Done) {
        Sort* plan_node = (Sort*)node->ss.ps.plan;
        PlanState* outer_node = NULL;
        PlanState* plan_state = NULL;
        TupleDesc tup_desc = NULL;
        int64 sort_mem = SET_NODEMEM(plan_node->plan.operatorMemKB[0], plan_node->plan.dop);
        sort_mem += GetAvailRackMemory(plan_node->plan.dop);
        int64 max_mem =
            (plan_node->plan.operatorMaxMem > 0) ? SET_NODEMEM(plan_node->plan.operatorMaxMem, plan_node->plan.dop) : 0;
        /* init unique sort state at the first time */
        UpdateUniqueSQLSortStats(NULL, &start_time);


        SO1_printf("ExecSort: %s\n", "sorting subplan");

        /*
         * Want to scan subplan in the forward direction while creating the
         * sorted data.
         */
        estate->es_direction = ForwardScanDirection;

        /*
         * Initialize tuplesort module.
         */
        SO1_printf("ExecSort: %s\n", "calling tuplesort_begin");

        outer_node = outerPlanState(node);
        tup_desc = ExecGetResultType(outer_node);

        if (IsA(outer_node, PartIteratorState)) {
            ExecSetPartIteratorScanLimit((PartIteratorState*)outer_node, plan_node,
                node->bounded ? node->bound : 0);
        }

        if (node->datumSort) {
            tuple_sortstate = tuplesort_begin_datum(TupleDescAttr(tup_desc, 0)->atttypid,
                                                    plan_node->sortOperators[0],
                                                    plan_node->collations[0],
                                                    plan_node->nullsFirst[0],
                                                    sort_mem,
                                                    node->randomAccess);
        } else {
            tuple_sortstate = tuplesort_begin_heap(tup_desc,
                                                   plan_node->numCols,
                                                   plan_node->sortColIdx,
                                                   plan_node->sortOperators,
                                                   plan_node->collations,
                                                   plan_node->nullsFirst,
                                                   sort_mem,
                                                   node->randomAccess,
                                                   max_mem,
                                                   plan_node->plan.plan_node_id,
                                                   SET_DOP(plan_node->plan.dop));
        }

        /*
         * Here used for start with order siblings by
         * We need to set our customized sort function for siblings key
         */
        if (IsA(outer_node->plan, RecursiveUnion)) {
            RecursiveUnion *ru = (RecursiveUnion *)outer_node->plan;

            tuplesort_set_siblings(tuple_sortstate, plan_node->numCols, ru->internalEntryList);
        }

        if (node->bounded) {
            tuplesort_set_bound(tuple_sortstate, node->bound);
        }

        node->tuplesortstate = (void*)tuple_sortstate;
        WaitState old_status = pgstat_report_waitstatus(STATE_EXEC_SORT_FETCH_TUPLE);

        /*
         * Scan the subplan and feed all the tuples to tuplesort using the
		 * appropriate method based on the type of sort we're doing.
         */
        if (node->datumSort) {
            for (;;) {
                slot = ExecProcNode(outer_node);
                if (TupIsNull(slot)) {
                    break;
                }
                tableam_tslot_getsomeattrs(slot, 1);
                tuplesort_putdatum(tuple_sortstate, slot->tts_values[0], slot->tts_isnull[0]);
            }
        } else if (node->bounded && node->bound > 0 && plan_node->nPresortedCols > 0) {
            load_prefix_sort_tuples(node, tuple_sortstate);
        } else {
            for (;;) {
                slot = ExecProcNode(outer_node);
                if (TupIsNull(slot)) {
                    break;
                }
                tuplesort_puttupleslot(tuple_sortstate, slot);
            }
        }

        pgstat_report_waitstatus(STATE_EXEC_SORT);

        sort_count(tuple_sortstate);

        /*
         * Cache peak memory info into SortState for display of explain analyze here
         * to ensure correct peak memory log for external sort cases.
         */
        if (node->ss.ps.instrument != NULL) {
            int64 peakMemorySize = (int64)tuplesort_get_peak_memory(tuple_sortstate);
            if (node->ss.ps.instrument->memoryinfo.peakOpMemory < peakMemorySize)
                node->ss.ps.instrument->memoryinfo.peakOpMemory = peakMemorySize;
        }

        /* Finish scanning the subplan, it's safe to early free the memory of lefttree */
        ExecEarlyFree(outerPlanState(node));

        EARLY_FREE_LOG(elog(LOG,
            "Early Free: Before completing the sort "
            "at node %d, memory used %d MB.",
            plan_node->plan.plan_node_id,
            getSessionMemoryUsageMB()));

        /*
         * Complete the sort.
         */
        tuplesort_performsort(tuple_sortstate);
        (void)pgstat_report_waitstatus(old_status);

        /*
         * restore to user specified direction
         */
        estate->es_direction = dir;

        /*
         * finally set the sorted flag to true
         */
        node->sort_Done = true;
        node->bounded_Done = node->bounded;
        node->bound_Done = node->bound;
        plan_state = &node->ss.ps;

        /* analyze the tuple_sortstate information for update unique sql sort info */
        UpdateUniqueSQLSortStats(tuple_sortstate, &start_time);

        /* Cache sort info into SortState for display of explain analyze */
        if (node->ss.ps.instrument != NULL) {
            node->usedMultikeyGroupSort =
                TuplesortGetStats(tuple_sortstate, &node->sortMethodId, &node->spaceTypeId, &node->spaceUsed);
        }

        if (HAS_INSTR(&node->ss, true)) {
            plan_state->instrument->width = (int)tuplesort_get_avgwidth(tuple_sortstate);
            plan_state->instrument->sysBusy = tuplesort_get_busy_status(tuple_sortstate);
            plan_state->instrument->spreadNum = tuplesort_get_spread_num(tuple_sortstate);
            plan_state->instrument->sorthashinfo.sortMethodId = node->sortMethodId;
            plan_state->instrument->sorthashinfo.spaceTypeId = node->spaceTypeId;
            plan_state->instrument->sorthashinfo.spaceUsed = node->spaceUsed;
        }
        SO1_printf("ExecSort: %s\n", "sorting done");
    }

    SO1_printf("ExecSort: %s\n", "retrieving tuple from tuplesort");

    /*
     * Get the first or next tuple from tuplesort. Returns NULL if no more
     * tuples.
     */
    slot = node->ss.ps.ps_ResultTupleSlot;

    if (node->datumSort) {
        ExecClearTuple(slot);
        if (tuplesort_getdatum(tuple_sortstate, ScanDirectionIsForward(dir), &(slot->tts_values[0]),
                               &(slot->tts_isnull[0])))
            ExecStoreVirtualTuple(slot);
    } else {
        (void)tuplesort_gettupleslot(tuple_sortstate, ScanDirectionIsForward(dir), slot, NULL);
    }

    return slot;
}

/* ----------------------------------------------------------------
 *		ExecInitSort
 *
 *		Creates the run-time state information for the sort node
 *		produced by the planner and initializes its outer subtree.
 * ----------------------------------------------------------------
 */
SortState* ExecInitSort(Sort* node, EState* estate, int eflags)
{
    SO1_printf("ExecInitSort: %s\n", "initializing sort node");

    TupleDesc outerDesc;
    /*
     * create state structure
    */
    SortState* sortstate = makeNode(SortState);
    sortstate->ss.ps.plan = (Plan*)node;
    sortstate->ss.ps.state = estate;
    sortstate->ss.ps.ExecProcNode = ExecSort;

    /*
     * We must have random access to the sort output to do backward scan or
     * mark/restore.  We also prefer to materialize the sort output if we
     * might be called on to rewind and replay it many times.
     */
    sortstate->randomAccess = (eflags & (EXEC_FLAG_REWIND | EXEC_FLAG_BACKWARD | EXEC_FLAG_MARK)) != 0;

    sortstate->bounded = false;
    sortstate->sort_Done = false;
    sortstate->tuplesortstate = NULL;

    /*
     * Miscellaneous initialization
     *
     * Sort nodes don't initialize their ExprContexts because they never call
     * ExecQual or ExecProject.
     */
    /*
     * tuple table initialization
     *
     * sort nodes only return scan tuples from their sorted relation.
     */
    ExecInitResultTupleSlot(estate, &sortstate->ss.ps);
    ExecInitScanTupleSlot(estate, &sortstate->ss);

    /*
     * initialize child nodes
     *
     * We shield the child node from the need to support REWIND, BACKWARD, or
     * MARK/RESTORE.
     */
    eflags &= ~(EXEC_FLAG_REWIND | EXEC_FLAG_BACKWARD | EXEC_FLAG_MARK);
    outerPlanState(sortstate) = ExecInitNode(outerPlan(node), estate, eflags);

    /*
     * initialize tuple type.  no need to initialize projection info because
     * this node doesn't do projections.
     */
    ExecAssignScanTypeFromOuterPlan(&sortstate->ss);

    ExecAssignResultTypeFromTL(
            &sortstate->ss.ps,
            sortstate->ss.ss_ScanTupleSlot->tts_tupleDescriptor->td_tam_ops);

    sortstate->ss.ps.ps_ProjInfo = NULL;

    if (node->nPresortedCols > 0) {
        sortstate->presortedKeys = (SortSupport)palloc0(node->nPresortedCols * sizeof(SortSupportData));
        for (int i = 0; i < node->nPresortedCols; i++) {
            SortSupport key = &sortstate->presortedKeys[i];
            key->ssup_cxt = CurrentMemoryContext;
            key->ssup_collation = node->collations[i];
            key->ssup_nulls_first = node->nullsFirst[i];
            key->ssup_attno = node->sortColIdx[i];
            key->abbreviate = false;
            PrepareSortSupportFromOrderingOp(node->sortOperators[i], key);
        }
    }

    Assert(sortstate->ss.ps.ps_ResultTupleSlot->tts_tupleDescriptor->td_tam_ops);

    outerDesc = ExecGetResultType(outerPlanState(sortstate));
    /*
     * We perform a Datum sort when we're sorting just a single column,
     * otherwise we perform a tuple sort.
     */
    if (node->nPresortedCols == 0 && outerDesc->natts == 1 && TupleDescAttr(outerDesc, 0)->attbyval)
        sortstate->datumSort = true;
    else
        sortstate->datumSort = false;

    SO1_printf("ExecInitSort: %s\n", "sort node initialized");

    return sortstate;
}

/* ----------------------------------------------------------------
 *		ExecEndSort(node)
 * ----------------------------------------------------------------
 */
void ExecEndSort(SortState* node)
{
    SO1_printf("ExecEndSort: %s\n", "shutting down sort node");

    /*
     * clean out the tuple table
     */
    (void)ExecClearTuple(node->ss.ss_ScanTupleSlot);

    /*
     * must drop pointer to sort result tuple
     */
    (void)ExecClearTuple(node->ss.ps.ps_ResultTupleSlot);

    /*
     * Release tuplesort resources
     */
    if (node->tuplesortstate != NULL)
        tuplesort_end((Tuplesortstate*)node->tuplesortstate);
    node->tuplesortstate = NULL;

    /*
     * shut down the subplan
     */
    ExecEndNode(outerPlanState(node));
    pfree_ext(node->presortedKeys);

    SO1_printf("ExecEndSort: %s\n", "sort node shutdown");
}

/* ----------------------------------------------------------------
 *		ExecSortMarkPos
 *
 *		Calls tuplesort to save the current position in the sorted file.
 * ----------------------------------------------------------------
 */
void ExecSortMarkPos(SortState* node)
{
    /*
     * if we haven't sorted yet, just return
     */
    if (!node->sort_Done)
        return;

    tuplesort_markpos((Tuplesortstate*)node->tuplesortstate);
}

/* ----------------------------------------------------------------
 *		ExecSortRestrPos
 *
 *		Calls tuplesort to restore the last saved sort file position.
 * ----------------------------------------------------------------
 */
void ExecSortRestrPos(SortState* node)
{
    /*
     * if we haven't sorted yet, just return.
     */
    if (!node->sort_Done)
        return;

    /*
     * restore the scan to the previously marked position
     */
    tuplesort_restorepos((Tuplesortstate*)node->tuplesortstate);
}

void ExecReScanSort(SortState* node)
{
    int param_no = 0;
    int part_itr = 0;
    ParamExecData* param = NULL;
    bool need_switch_partition = false;

    /* Already reset, just rescan lefttree */
    if (node->ss.ps.recursive_reset && node->ss.ps.state->es_recursive_next_iteration) {
        if (node->ss.ps.lefttree->chgParam == NULL)
            ExecReScan(node->ss.ps.lefttree);

        node->ss.ps.recursive_reset = false;
        return;
    }

    if (node->ss.ps.plan->ispwj) {
        param_no = node->ss.ps.plan->paramno;
        param = &(node->ss.ps.state->es_param_exec_vals[param_no]);
        part_itr = (int)param->value;

        if (part_itr != node->ss.currentSlot) {
            need_switch_partition = true;
        }

        node->ss.currentSlot = part_itr;
    }

    /*
     * If we haven't sorted yet, just return. If outerplan's chgParam is not
     * NULL then it will be re-scanned by ExecProcNode, else no reason to
     * re-scan it at all.
     */
    if (!node->sort_Done) {
        if (node->ss.ps.plan->ispwj) {
            ExecReScan(node->ss.ps.lefttree);
        }

        return;
    }

    /* must drop pointer to sort result tuple */
    (void)ExecClearTuple(node->ss.ps.ps_ResultTupleSlot);

    /*
     * If subnode is to be rescanned then we forget previous sort results; we
     * have to re-read the subplan and re-sort.  Also must re-sort if the
     * bounded-sort parameters changed or we didn't select randomAccess.
     *
     * Otherwise we can just rewind and rescan the sorted output.
     */
    if (node->ss.ps.lefttree->chgParam != NULL || node->bounded != node->bounded_Done ||
        node->bound != node->bound_Done || !node->randomAccess) {
        node->sort_Done = false;
        if (node->tuplesortstate != NULL) {
            tuplesort_end((Tuplesortstate*)node->tuplesortstate);
            node->tuplesortstate = NULL;
        }

        /*
         * if chgParam of subnode is not null then plan will be re-scanned by
         * first ExecProcNode.
         */
        if (node->ss.ps.lefttree->chgParam == NULL)
            ExecReScan(node->ss.ps.lefttree);
    } else {
        if (node->ss.ps.plan->ispwj && need_switch_partition) {
            node->sort_Done = false;
            if (node->tuplesortstate != NULL) {
                tuplesort_end((Tuplesortstate*)node->tuplesortstate);
                node->tuplesortstate = NULL;
            }

            /*
             * if chgParam of subnode is not null then plan will be re-scanned by
             * first ExecProcNode.
             */
            ExecReScan(node->ss.ps.lefttree);
        } else {
            tuplesort_rescan((Tuplesortstate*)node->tuplesortstate);
        }
    }
}

/*
 * @Description: Early free the memory for Sort.
 *
 * @param[IN] node:  executor state for Sort
 * @return: void
 */
void ExecEarlyFreeSort(SortState* node)
{
    PlanState* plan_state = &node->ss.ps;

    if (plan_state->earlyFreed)
        return;

    SO_printf("ExecEarlyFreeSort start\n");

    /*
     * clean out the tuple table
     */
    (void)ExecClearTuple(node->ss.ss_ScanTupleSlot);

    /*
     * must drop pointer to sort result tuple
     */
    (void)ExecClearTuple(node->ss.ps.ps_ResultTupleSlot);

    /*
     * Release tuplesort resources
     */
    if (node->tuplesortstate != NULL)
        tuplesort_end((Tuplesortstate*)node->tuplesortstate);
    node->tuplesortstate = NULL;

    EARLY_FREE_LOG(elog(LOG,
        "Early Free: After early freeing Sort "
        "at node %d, memory used %d MB.",
        plan_state->plan->plan_node_id,
        getSessionMemoryUsageMB()));

    plan_state->earlyFreed = true;
    ExecEarlyFree(outerPlanState(node));

    SO_printf("ExecEarlyFreeSort end\n");
}

/*
 * @Function: ExecReSetSort()
 *
 * @Brief: Reset the sort state structure in rescan case
 * 	under recursive-stream new iteration condition.
 *
 * @Input node: node sort planstate
 *
 * @Return: no return value
 */
void ExecReSetSort(SortState* node)
{
    Assert(IS_PGXC_DATANODE && node != NULL && (IsA(node, SortState)));

    /* Mark sort is not done */
    node->sort_Done = false;

    if (node->tuplesortstate != NULL) {
        (void)ExecClearTuple(node->ss.ps.ps_ResultTupleSlot);
        tuplesort_end((Tuplesortstate*)node->tuplesortstate);
        node->tuplesortstate = NULL;
    }

    node->ss.ps.recursive_reset = true;
    ExecReSetRecursivePlanTree(outerPlanState(node));

    return;
}
