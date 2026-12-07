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
 * pquery.h
 *	  prototypes for pquery.c.
 *
 *
 * Portions Copyright (c) 1996-2012, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 *
 * src/include/tcop/pquery.h
 *
 * -------------------------------------------------------------------------
 */
#ifndef PQUERY_H
#define PQUERY_H

#include "nodes/parsenodes.h"
#include "utils/portal.h"

extern THR_LOCAL PGDLLIMPORT Portal ActivePortal;

extern PortalStrategy ChoosePortalStrategy(List* stmts);

extern List* FetchPortalTargetList(Portal portal);

extern List* FetchStatementTargetList(Node* stmt);

extern void PortalStart(Portal portal, ParamListInfo params, int eflags, Snapshot snapshot);

extern void PortalSetResultFormat(Portal portal, int nFormats, int16* formats);

extern bool PortalRun(
    Portal portal, long count, bool isTopLevel, DestReceiver* dest, DestReceiver* altdest, char* completionTag);

extern long PortalRunFetch(Portal portal, FetchDirection fdirection, long count, DestReceiver* dest);

#endif /* PQUERY_H */
