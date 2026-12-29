/*-------------------------------------------------------------------------
 *
 * nodeSplitUpdate.h
 *        Prototypes for nodeSplitUpdate.
 *
 * Portions Copyright (c) 2012, EMC Corp.
 * Portions Copyright (c) 2012-2022 VMware, Inc. or its affiliates.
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
 * IDENTIFICATION
 *     src/include/executor/node/nodeSplitUpdate.h
 *
 *-------------------------------------------------------------------------
 */

#ifndef OPENGAUSS_SERVER_NODESPLITUPDATE_H
#define OPENGAUSS_SERVER_NODESPLITUPDATE_H

#ifdef USE_SPQ
#include "nodes/execnodes.h"

extern SplitUpdateState* ExecInitSplitUpdate(SplitUpdate *node, EState *estate, int eflags);
extern void ExecEndSplitUpdate(SplitUpdateState *node);
#endif /* USE_SPQ */

#endif //OPENGAUSS_SERVER_NODESPLITUPDATE_H
