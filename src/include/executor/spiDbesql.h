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
 * spiDbesql.h
 *				Server Programming Interface public declarations
 *
 * Portions Copyright (c) 1996-2012, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 *
 * src/include/executor/spiDbesql.h
 *
 * -------------------------------------------------------------------------
 */
#ifndef SPIDBESQL_H
#define SPIDBESQL_H

#include "nodes/parsenodes.h"
#include "tcop/dest.h"
#include "utils/resowner.h"
#include "utils/portal.h"

typedef struct SPIDescColumns {
    AttrNumber resno;      /* attribute number */
    char* resname;         /* name of the column */
    Oid resorigtbl;        /* OID of column's source table */
} SPIDescColumns;

extern void SpiDescribeColumnsCallback(CommandDest dest, const char *src, ArrayType** resDescribe,
    MemoryContext memctx, ParserSetupHook parserSetup = NULL, void *parserSetupArg = NULL);
extern void spi_exec_bind_with_callback(CommandDest dest, const char *src, bool read_only, long tcount,
    bool direct_call, void (*callbackFn)(void *), void *clientData, int nargs, Oid *argtypes, Datum *Values,
    ParserSetupHook parserSetup, void *parserSetupArg, const char *nulls = NULL);
#endif
