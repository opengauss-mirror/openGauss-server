/* -------------------------------------------------------------------------
 * ndpnodes.h
 *	  prototypes for functions in contrib/ndpplugin/ndpoutfuncs.cpp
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
 * IDENTIFICATION
 *	  contrib/ndpplugin/ndpnodes.h
 *
 * -------------------------------------------------------------------------
 */

#ifndef NDPNODES_H
#define NDPNODES_H

#include "postgres.h"
#include "commands/extension.h"
#include "ndp/ndp_nodes.h"

void stateToString(NdpPlanState* node, StringInfo str);
void queryToString(NdpQuery* node, StringInfo str);

#endif // NDPNODES_H
