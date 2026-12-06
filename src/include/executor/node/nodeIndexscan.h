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
 * nodeIndexscan.h
 *
 *
 *
 * Portions Copyright (c) 1996-2012, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 *
 * src/include/executor/nodeIndexscan.h
 *
 * -------------------------------------------------------------------------
 */
#ifndef NODEINDEXSCAN_H
#define NODEINDEXSCAN_H

#include "executor/exec/execStream.h"
#include "nodes/execnodes.h"

extern IndexScanState* ExecInitIndexScan(IndexScan* node, EState* estate, int eflags);
extern void ExecEndIndexScan(IndexScanState* node);
extern void ExecIndexMarkPos(IndexScanState* node);
extern void ExecIndexRestrPos(IndexScanState* node);
extern void ExecReScanIndexScan(IndexScanState* node);

/*
 * These routines are exported to share code with nodeIndexonlyscan.c and
 * nodeBitmapIndexscan.c
 */
extern void ExecIndexBuildScanKeys(PlanState* planstate, Relation index, List* quals, bool isorderby, ScanKey* scanKeys,
    int* numScanKeys, IndexRuntimeKeyInfo** runtimeKeys, int* numRuntimeKeys, IndexArrayKeyInfo** arrayKeys,
    int* numArrayKeys);
extern void ExecIndexEvalRuntimeKeys(ExprContext* econtext, IndexRuntimeKeyInfo* runtimeKeys, int numRuntimeKeys);
extern bool ExecIndexEvalArrayKeys(ExprContext* econtext, IndexArrayKeyInfo* arrayKeys, int numArrayKeys);
extern bool ExecIndexAdvanceArrayKeys(IndexArrayKeyInfo* arrayKeys, int numArrayKeys);
extern void ExecInitPartitionForIndexScan(IndexScanState* indexstate, EState* estate);
extern void ExecInitPartitionForIndexOnlyScan(IndexOnlyScanState* indexstate, EState* estate);

#endif /* NODEINDEXSCAN_H */
