/* -------------------------------------------------------------------------
 *
 * nodeSpqIndexscan.h
 *
 * Copyright (c) 2026 Huawei Technologies Co., Ltd.
 * openGauss-server is licensed under Mulan PSL v2.
 * You can use this software according to the terms and conditions of the Mulan PSL v2.
 * You may obtain a copy of Mulan PSL v2 at:
 *          http://license.coscl.org.cn/MulanPSL2
 * THIS SOFTWARE IS PROVIDED ON AN "AS IS" BASIS, WITHOUT WARRANTIES OF ANY KIND,
 * EITHER EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO NON-INFRINGEMENT,
 * MERCHANTABILITY OR FIT FOR A PARTICULAR PURPOSE.
 * See the Mulan PSL v2 for more details.
 *
 * src/include/executor/node/nodeSpqIndexscan.h
 *
 * -------------------------------------------------------------------------
 */
#ifdef USE_SPQ
#ifndef NODESPQINDEXSCAN_H
#define NODESPQINDEXSCAN_H

#include "nodes/execnodes.h"

typedef IndexScanState* (*init_spqindexscan_hook_type)(SpqIndexScan* node, EState* estate, int eflags);
typedef TupleTableSlot* (*exec_spqindexscan_hook_type)(PlanState* node);

extern THR_LOCAL init_spqindexscan_hook_type init_indexscan_hook;
extern THR_LOCAL exec_spqindexscan_hook_type exec_indexscan_hook;

#endif  // NODESPQINDEXSCAN_H
#endif
