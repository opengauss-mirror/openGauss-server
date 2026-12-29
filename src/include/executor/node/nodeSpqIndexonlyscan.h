/* -------------------------------------------------------------------------
*
* nodeSpqIndexonlyscan.h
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
* src/include/executor/node/nodeSpqIndexonlyscan.h
*
* -------------------------------------------------------------------------
 */
#ifdef USE_SPQ
#ifndef NODESPQINDEXONLYSCAN_H
#define NODESPQINDEXONLYSCAN_H

#include "nodes/execnodes.h"

typedef IndexOnlyScanState* (*init_spqindexonlyscan_hook_type)(SpqIndexOnlyScan* node, EState* estate, int eflags);
typedef TupleTableSlot* (*exec_spqindexonlyscan_hook_type)(PlanState* node);

extern THR_LOCAL init_spqindexonlyscan_hook_type init_indexonlyscan_hook;
extern THR_LOCAL exec_spqindexonlyscan_hook_type exec_indexonlyscan_hook;

#endif  // NODESPQINDEXONLYSCAN_H
#endif