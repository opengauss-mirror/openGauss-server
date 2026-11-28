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
 * Portions Copyright (c) 2021, openGauss Contributors
 *
 * ---------------------------------------------------------------------------------------
 *
 *  nodePartIterator.cpp
 *        data partition: routines to support Partition Wise Join
 *
 * IDENTIFICATION
 *        src/gausskernel/runtime/executor/nodePartIterator.cpp
 *
 * ---------------------------------------------------------------------------------------
 */
#include "postgres.h"
#include "knl/knl_variable.h"

#include "access/nbtree.h"
#include "catalog/pg_am.h"
#include "executor/exec/execdebug.h"
#include "executor/node/nodePartIterator.h"
#include "executor/tuptable.h"
#include "utils/memutils.h"
#include "nodes/execnodes.h"
#include "nodes/plannodes.h"
#include "optimizer/clauses.h"
#include "parser/parsetree.h"
#include "utils/lsyscache.h"
#include "utils/rel.h"
#include "utils/partcache.h"
#include "vecexecutor/vecnodes.h"

static TupleTableSlot* ExecPartIterator(PlanState* state);
static PlanState* GetPartIteratorScanState(PlanState* node);

/* Without an iterator there is no first rescan to switch from the parent to its leaf. */
Relation ExecGetInitialPartitionRelation(ScanState* scan, Relation relation)
{
    Partition subpartition = NULL;
    if (((Scan*)scan->ps.plan)->partition_iterator_elimination && RelationIsSubPartitioned(relation)) {
        List* children = scan->subpartitions == NIL ? NIL : (List*)linitial(scan->subpartitions);
        if (list_length(scan->partitions) != 1 || list_length(scan->subpartitions) != 1 ||
            list_length(children) != 1) {
            ereport(ERROR,
                (errmodule(MOD_EXECUTOR), errcode(ERRCODE_INTERNAL_ERROR),
                    errmsg("expected a single subpartition for relation \"%s\" after partition iterator elimination",
                        RelationGetRelationName(relation))));
        }
        subpartition = (Partition)linitial(children);
    }

    Partition first = (Partition)linitial(scan->partitions);
    Relation partRel = partitionGetRelation(relation, first);
    if (subpartition != NULL) {
        Relation leaf = partitionGetRelation(partRel, subpartition);
        releaseDummyRelation(&partRel);
        return leaf;
    }
    return partRel;
}

/*
 * A global top N is contained in the union of each partition's top N. Only
 * apply this to the exact BM25 ordering supplied by the direct child scan.
 * Count rows after the scan's visibility checks, quals and projection, so
 * rejected index candidates do not consume the limit.
 */
void ExecSetPartIteratorScanLimit(PartIteratorState* node, Sort* sort, int64 limit)
{
    node->partitionScanLimit = 0;
    node->partitionTupleCount = 0;
    PlanState* child = outerPlanState(node);
    /* Global avgdl rescoring can reorder candidates across expansion batches. */
    if (limit <= 0 || sort->numCols != 1 || child == NULL || !IsA(child, IndexScanState) ||
        u_sess->attr.attr_sql.enable_bm25_global_idf) {
        return;
    }

    IndexScanState* scan = (IndexScanState*)child;
    IndexScan* plan = (IndexScan*)child->plan;
    if (!scan->ss.isPartTbl || !RelationIsValid(scan->iss_RelationDesc) ||
        scan->iss_RelationDesc->rd_rel->relam != BM25_AM_OID ||
        list_length(plan->indexorderbyorig) != 1 || plan->indexorderbyops == NULL ||
        sort->sortOperators[0] != plan->indexorderbyops[0]) {
        return;
    }

    TargetEntry* key = get_tle_by_resno(plan->scan.plan.targetlist, sort->sortColIdx[0]);
    Oid opfamily;
    Oid opcintype;
    int16 strategy;
    if (key == NULL || !equal(key->expr, linitial(plan->indexorderbyorig)) ||
        !get_ordering_op_properties(sort->sortOperators[0], &opfamily, &opcintype, &strategy) ||
        strategy != BTGreaterStrategyNumber) {
        return;
    }

    /* Skipping rows must not change later partitions' rownum or side effects. */
    Node* targetlist = (Node*)plan->scan.plan.targetlist;
    Node* qual = (Node*)plan->scan.plan.qual;
    Node* indexqual = (Node*)plan->indexqualorig;
    if (expression_returns_set(targetlist) || expression_contains_rownum(targetlist) ||
        expression_contains_rownum(qual) || expression_contains_rownum(indexqual) ||
        contain_volatile_functions(targetlist) || contain_volatile_functions(qual) ||
        contain_subplans(targetlist) || contain_subplans(qual)) {
        return;
    }

    node->partitionScanLimit = limit;
}

/*
 * @@GaussDB@@
 * Target		: data partition
 * Brief		: initialize PartIterator for partition iteration
 * Description	:
 * Notes		: it is used for partitioned-table only
 */
PartIteratorState* ExecInitPartIterator(PartIterator* node, EState* estate, int eflags)
{
    PartIteratorState* state = NULL;

    state = makeNode(PartIteratorState);
    state->ps.plan = (Plan*)node;
    state->ps.state = estate;
    state->ps.ExecProcNode = ExecPartIterator;

    /* initiate sub node */
    state->ps.lefttree = ExecInitNode(node->plan.lefttree, estate, eflags);
    state->ps.qual = NULL;
    state->ps.righttree = NULL;
    state->ps.subPlan = NULL;
    state->ps.ps_vec_TupFromTlist = false;
    state->ps.ps_ProjInfo = NULL;
    state->currentItr = -1;
    state->subPartCurrentItr = -1;

    return state;
}

static PlanState* GetPartIteratorScanState(PlanState* node)
{
    while (node != NULL && IsA(node, LimitState)) {
        node = ((LimitState*)node)->ps.lefttree;
    }

    return node;
}

static int GetScanPartitionNum(PartIteratorState* node, PlanState* noden)
{
    PartIterator* pi_node = (PartIterator*)node->ps.plan;
    int partitionScan;
    switch (nodeTag(noden)) {
        case T_SeqScanState:
        case T_IndexScanState:
        case T_IndexOnlyScanState:
        case T_AnnIndexScanState:
        case T_BitmapHeapScanState:
        case T_TidScanState:
            partitionScan =  ((ScanState*)noden)->part_id;
            break;
        case T_VecToRowState:
            partitionScan = ((VecToRowState*)noden)->part_id;
            break;
        default:
            partitionScan = pi_node->itrs;
            break;
    }
    return partitionScan;
}

void SetPartitionIteratorParamter(PartIteratorState* node, List* subPartLengthList)
{
    if (subPartLengthList != NIL) {
        if (node->currentItr == -1) {
            node->currentItr++;
        }

        int subPartLength = (int)list_nth_int(subPartLengthList, node->currentItr);
        if (node->subPartCurrentItr + 1 >= subPartLength) {
            node->currentItr++;
            node->subPartCurrentItr = -1;
        }
        node->subPartCurrentItr++;
        unsigned int subitr_idx = node->subPartCurrentItr;
        PartIterator* pi_node = (PartIterator*)node->ps.plan;
        int subPartParamno = pi_node->param->subPartParamno;
        ParamExecData* subPartParam = &(node->ps.state->es_param_exec_vals[subPartParamno]);
        subPartParam->isnull = false;
        subPartParam->value = (Datum)subitr_idx;
        node->ps.lefttree->chgParam = bms_add_member(node->ps.lefttree->chgParam, subPartParamno);
    } else {
        node->currentItr++;
    }
}

static void InitScanPartition(PartIteratorState* node, int partitionScan, PlanState* noden)
{
    int paramno = 0;
    unsigned int itr_idx = 0;
    PartIterator* pi_node = (PartIterator*)node->ps.plan;
    ParamExecData* param = NULL;
    List *subPartLengthList = NIL;
    node->partitionTupleCount = 0;
    noden = GetPartIteratorScanState(noden);
    if (IsA(noden, VecToRowState)) {
        subPartLengthList = ((VecToRowState *)noden)->subPartLengthList;
    } else if (IsA(noden, ScanState) || IsA(noden, SeqScanState) || IsA(noden, IndexOnlyScanState) ||
               IsA(noden, IndexScanState) || IsA(noden, BitmapHeapScanState) || IsA(noden, TidScanState) ||
               IsA(noden, AnnIndexScanState)) {
        subPartLengthList = ((ScanState *)noden)->subPartLengthList;
    }

    Assert(ForwardScanDirection == pi_node->direction || BackwardScanDirection == pi_node->direction);

    /* set iterator parameter */
    SetPartitionIteratorParamter(node, subPartLengthList);

    itr_idx = node->currentItr;
    if (BackwardScanDirection == pi_node->direction)
        itr_idx = partitionScan - itr_idx - 1;

    paramno = pi_node->param->paramno;
    param = &(node->ps.state->es_param_exec_vals[paramno]);
    param->isnull = false;
    param->value = (Datum)itr_idx;
    node->ps.lefttree->chgParam = bms_add_member(node->ps.lefttree->chgParam, paramno);

    /* reset the plan node so that next partition can be scanned */
    ExecReScan(node->ps.lefttree);
}

static bool IsLastScanPartition(PartIteratorState* node, int partitionScan, PlanState* noden)
{
    if (node->currentItr + 1 < partitionScan) {
        return false;
    }

    List *subPartLengthList = NIL;
    if (IsA(noden, VecToRowState)) {
        subPartLengthList = ((VecToRowState *)noden)->subPartLengthList;
    } else if (IsA(noden, ScanState) || IsA(noden, SeqScanState) || IsA(noden, IndexOnlyScanState) ||
               IsA(noden, IndexScanState) || IsA(noden, BitmapHeapScanState) || IsA(noden, TidScanState) ||
               IsA(noden, AnnIndexScanState)) {
        subPartLengthList = ((ScanState *)noden)->subPartLengthList;
    }

    if (subPartLengthList == NIL) {
        return true;
    }
    int subPartLength = (int)list_nth_int(subPartLengthList, node->currentItr);
    return node->subPartCurrentItr + 1 >= subPartLength;
}

/*
 * @@GaussDB@@
 * Target		: data partition
 * Brief		: Scans the partitioned table with partition iteration and returns
 *			: the next qualifying tuple in the direction specified
 * Description	: partition iteration is a frame of the Planstate for scan a partitioned
 *			: table. it is like a monitor. The real job is done by SeqScan .e.g
 * Notes		:
 */
static TupleTableSlot* ExecPartIterator(PlanState* planState)
{
    PartIteratorState* node = castNode(PartIteratorState, planState);
    TupleTableSlot* slot = NULL;
    EState* state = node->ps.lefttree->state;
    node->ps.lefttree->do_not_reset_rownum = true;
    bool orig_early_free = state->es_skip_early_free;

    PlanState* noden = GetPartIteratorScanState((PlanState*)node->ps.lefttree);
    int partitionScan = GetScanPartitionNum(node, noden);
    if (partitionScan == 0) {
        /* return NULL if no partition is selected */
        return NULL;
    }

    CHECK_FOR_INTERRUPTS();

    /* init first scanned partition */
    if (node->currentItr == -1)
        InitScanPartition(node, partitionScan, noden);

    if (node->partitionScanLimit <= 0 || node->partitionTupleCount < node->partitionScanLimit) {
        /* For partition wise join, can not early free left tree's caching memory */
        state->es_skip_early_free = true;
        slot = ExecProcNode(node->ps.lefttree);
        state->es_skip_early_free = orig_early_free;

        if (!TupIsNull(slot)) {
            if (node->partitionScanLimit > 0) {
                node->partitionTupleCount++;
            }
            return slot;
        }
    }

    /* switch to next partition until we get a unempty tuple */
    for (;;) {
        /* An exhausted scan increments rownum once without returning a row. */
        if (node->partitionScanLimit <= 0 || node->partitionTupleCount < node->partitionScanLimit) {
            node->ps.lefttree->ps_rownum--;
        }

        if (IsLastScanPartition(node, partitionScan, noden)) {
            return NULL;
        }

        /* switch to next partiiton */
        InitScanPartition(node, partitionScan, noden);

        CHECK_FOR_INTERRUPTS();

        /* For partition wise join, can not early free left tree's caching memory */
        orig_early_free = state->es_skip_early_free;
        state->es_skip_early_free = true;
        slot = ExecProcNode(node->ps.lefttree);
        state->es_skip_early_free = orig_early_free;

        if (!TupIsNull(slot)) {
            if (node->partitionScanLimit > 0) {
                node->partitionTupleCount++;
            }
            return slot;
        }
    }
}

/*
 * @@GaussDB@@
 * Target		: data partition
 * Brief		: clear out the partition iterator
 * Description	:
 * Notes		:
 */
void ExecEndPartIterator(PartIteratorState* node)
{
    /* close down subplans */
    ExecEndNode(node->ps.lefttree);
}

/*
 * @@GaussDB@@
 * Target		: data partition
 * Brief		: Reset the partition iterator node so that its output
 *			: can be re-scanned.
 * Description	:
 * Notes		:
 */
void ExecReScanPartIterator(PartIteratorState* node)
{
    PartIterator* pi_node = NULL;
    int paramno = -1;
    ParamExecData* param = NULL;
    int subPartParamno = -1;
    ParamExecData* subPartParam = NULL;
    node->partitionTupleCount = 0;

    /* do nothing if there is no partition to scan */
    PlanState* noden = GetPartIteratorScanState((PlanState*)node->ps.lefttree);
    int partitionScan = GetScanPartitionNum(node, noden);
    if (partitionScan == 0) {
        /* return NULL if no partition is selected */
        return;
    }

    node->currentItr = -1;

    pi_node = (PartIterator*)node->ps.plan;
    paramno = pi_node->param->paramno;
    param = &(node->ps.state->es_param_exec_vals[paramno]);
    param->isnull = false;
    param->value = (Datum)0;
    node->ps.lefttree->chgParam = bms_add_member(node->ps.lefttree->chgParam, paramno);

    node->subPartCurrentItr = -1;

    subPartParamno = pi_node->param->subPartParamno;
    subPartParam = &(node->ps.state->es_param_exec_vals[subPartParamno]);
    subPartParam->isnull = false;
    subPartParam->value = (Datum)0;
    node->ps.lefttree->chgParam = bms_add_member(node->ps.lefttree->chgParam, subPartParamno);

    /*
     * if the pruning result isnot null, Reset the subplan node so
     * that its output can be re-scanned.
     */
    ExecReScan(node->ps.lefttree);
}
