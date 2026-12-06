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
 * nodeSortGroup.h
 *	  support for the openGauss executor module
 *
 *
 * Portions Copyright (c) 1996-2012, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 * Portions Copyright (c) 2022, openGauss Contributors
 *
 * src/include/executor/nodeSortGroup.h
 *
 * -------------------------------------------------------------------------
 */

#ifndef NODESORTGROUP_H
#define NODESORTGROUP_H


#include "nodes/execnodes.h"

extern SortGroupState *ExecInitSortGroup(SortGroup *node, EState *estate, int eflags);
extern void ExecEndSortGroup(SortGroupState *node);
extern void ExecReScanSortGroup(SortGroupState *node);

#endif /*NODESORTGROUP_H*/