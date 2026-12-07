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
 
#ifndef VECSPQCSTORESCAN_H
#define VECSPQCSTORESCAN_H

#ifdef USE_SPQ

#include "postgres.h"
#include "vecexecutor/vecnodes.h"
#include "vecexecutor/vecnodeimcstorescan.h"

#ifdef ENABLE_HTAP
typedef IMCStoreScanState *(*init_spqcstorescan_hook_type)(SpqCStoreScan *node, Relation parentHeapRel, EState *estate,
                                                        int eflags, bool codegenInUplevel);

typedef VectorBatch *(*exec_spqcstorescan_hook_type)(PlanState *node);

extern THR_LOCAL init_spqcstorescan_hook_type init_cstorescan_hook;
extern THR_LOCAL exec_spqcstorescan_hook_type exec_cstorescan_hook;

#endif
#endif
#endif  // VECSPQCSTORESCAN_H