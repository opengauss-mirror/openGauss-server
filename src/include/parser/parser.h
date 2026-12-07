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
 * parser.h
 *		Definitions for the "raw" parser (flex and bison phases only)
 *
 * This is the external API for the raw lexing/parsing functions.
 *
 * Portions Copyright (c) 1996-2012, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 *
 * src/include/parser/parser.h
 *
 * -------------------------------------------------------------------------
 */
#ifndef PARSER_H
#define PARSER_H

#ifndef FRONTEND_PARSER
#include "nodes/parsenodes.h"
#else
#include "nodes/parsenodes_common.h"
#endif /* FRONTEND_PARSER */

#include "parser/backslash_quotes.h"

#define UPSERT_TO_MERGE_VERSION_NUM 92022

/* Primary entry point for the raw parsing functions */
extern List* raw_parser(const char* str, List** query_string_locationlist = NULL);

#ifdef FRONTEND_PARSER

class PGClientLogic;

extern List *fe_raw_parser(PGClientLogic*, const char *str, List **query_string_locationlist = NULL);
#endif /* FRONTEND_PARSER */

/* Utility functions exported by gram.y (perhaps these should be elsewhere) */
extern List* SystemFuncName(char* name);
extern TypeName* SystemTypeName(char* name);
extern Node* makeBoolAConst(bool state, int location);
extern char** get_next_snippet(
    char** query_string_single, const char* query_string, List* query_string_locationlist, int* stmt_num);

extern void fixResTargetNameWithAlias(List* clause_list, const char* aliasname);
extern char* EscapeQuotes(const char* src);
extern Oid get_func_oid(const char* funcname, Oid funcnamespace, Expr* expr, bool noPkg);

/* Hooks for sharks */
typedef List* (*RewriteTypmodExprHookType) (List *exprList);
typedef bool (*CheckIsMssqlHexHookType) (char *str);
typedef Oid (*GetVarbinaryOidHookType) ();
typedef bool (*preTransformTargetHookType) (ResTarget *res, ParseState* pstate, int exprKind);


/* define for varbinary */
#define TSQL_MAX_TYPMOD (-8000)
#define TSQL_MAX_NUM_PRECISION 38
#define TSQL_HEX_CONST_TYPMOD (-16)
#define TSQL_HAS_VARBINARY \
    u_sess->attr.attr_sql.shark && u_sess->hook_cxt.getVarbinaryOidHook != NULL && \
    ((GetVarbinaryOidHookType)(u_sess->hook_cxt.getVarbinaryOidHook))() != InvalidOid
#define TSQL_VARBINARY_OID (((GetVarbinaryOidHookType)(u_sess->hook_cxt.getVarbinaryOidHook))())

#endif /* PARSER_H */
