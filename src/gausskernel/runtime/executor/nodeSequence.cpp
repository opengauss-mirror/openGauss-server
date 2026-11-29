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
/*
 * nodeSequence.cpp
 *   Routines to handle Sequence node.
 *
 * Portions Copyright (c) 1996-2018, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 *
 * IDENTIFICATION
 *	    src/gausskernel/runtime/executor/nodeSequence.cpp
 *
 * Sequence node contains a list of subplans, which will be processed in the
 * order of left-to-right. Result tuples from the last subplan will be outputted
 * as the results of the Sequence node.
 *
 * Sequence does not make use of its left and right subtrees, and instead it
 * maintains a list of subplans explicitly.
 */
#ifdef USE_SPQ
#include "postgres.h"
 
#include "executor/node/nodeSequence.h"
#include "executor/executor.h"
#include "miscadmin.h"
 
SequenceState *ExecInitSequence(Sequence *node, EState *estate, int eflags)
{
    SequenceState *sequenceState;
    ListCell *lc;
    int no = 0;
    int numSubplans;

    /* Check for unsupported flags */
    Assert(!(eflags & EXEC_FLAG_MARK));

    /* Sequence should not contain 'qual'. */
    Assert(node->plan.qual == NIL);

    sequenceState = makeNode(SequenceState);
    sequenceState->ps.plan = (Plan *)node;
    sequenceState->ps.state = estate;
    sequenceState->ps.ExecProcNode = ExecSequence;

    numSubplans = list_length(node->subplans);
    Assert(numSubplans >= 1);
    sequenceState->subplans = (PlanState **)palloc0(numSubplans * sizeof(PlanState *));
    sequenceState->numSubplans = numSubplans;

    /* Initialize subplans */
    foreach (lc, node->subplans) {
        Plan *subplan = (Plan *)lfirst(lc);
        Assert(subplan != NULL);
        Assert(no < numSubplans);

        sequenceState->subplans[no] = ExecInitNode(subplan, estate, eflags);
        no++;
    }

    sequenceState->initState = true;

    /* Sequence does not need projection. */
    sequenceState->ps.ps_ProjInfo = NULL;

    /*
     * Initialize result type. We will pass through the last child slot.
     */
    ExecInitResultTupleSlot(estate, &sequenceState->ps);
    ExecAssignResultTypeFromTL(&sequenceState->ps);

    return sequenceState;
}
 
/*
 * completeSubplan
 *   Execute a given subplan to completion.
 *
 * The outputs from the given subplan will be discarded.
 */
static void completeSubplan(PlanState *subplan)
{
    while (ExecProcNode(subplan) != NULL) {
    }
}
 
TupleTableSlot *ExecSequence(PlanState *state)
{
    SequenceState *node = castNode(SequenceState, state);
    PlanState *lastPlan = NULL;
    TupleTableSlot *result = NULL;
    int no = 0;

    /*
     * If no subplan has been executed yet, execute them here, except for
     * the last subplan.
     */
    if (node->initState) {
        for(no = 0; no < node->numSubplans - 1; no++) {
            completeSubplan(node->subplans[no]);

            CHECK_FOR_INTERRUPTS();
        }

        node->initState = false;
    }

    Assert(!node->initState);

    lastPlan = node->subplans[node->numSubplans - 1];
    result = ExecProcNode(lastPlan);

    /*
     * Return the tuple as returned by the subplan as-is. We do
     * NOT make use of the result slot that was set up in
     * ExecInitSequence, because there's no reason to.
     */
    return result;
}
 
void ExecEndSequence(SequenceState *node)
{
    int no = 0;

    /* shutdown subplans */
    for (no = 0; no < node->numSubplans; no++) {
        Assert(node->subplans[no] != NULL);
        ExecEndNode(node->subplans[no]);
    }
}
 
void ExecReScanSequence(SequenceState *node)
{
    int i = 0;

    for (i = 0; i < node->numSubplans; i++) {
        PlanState  *subnode = node->subplans[i];

        /*
         * ExecReScan doesn't know about my subplans, so I have to do
         * changed-parameter signaling myself.
         */
        if (node->ps.chgParam != NULL) {
            UpdateChangedParamSet(subnode, node->ps.chgParam);
        }

        /*
         * Always rescan the inputs immediately, to ensure we can pass down
         * any outer tuple that might be used in index quals.
         */
        ExecReScan(subnode);
    }

    node->initState = true;
}

#endif /* USE_SPQ */
