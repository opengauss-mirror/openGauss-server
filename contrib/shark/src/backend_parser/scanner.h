/*-------------------------------------------------------------------------
 *
 * scanner.h
 *    API for the core scanner (flex machine)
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
 * Portions Copyright (c) 2020, Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
 * Portions Copyright (c) 2015-2017, Ivan Kochurkin (kvanttt@gmail.com), Positive Technologies.
 * Portions Copyright (c) 1996-2018, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 *
 * IDENTIFICATION
 *    contrib/shark/src/backend_parser/scanner.h
 *
 *-------------------------------------------------------------------------
 */
#ifndef PGTSQL_SCANNER_H
#define PGTSQL_SCANNER_H

#include "parser/scanner.h"

extern const uint16 pgtsql_ScanKeywordTokens[];

extern int	pgtsql_core_yylex(core_YYSTYPE *lvalp, YYLTYPE * llocp, core_yyscan_t yyscanner);

core_yyscan_t
			pgtsql_scanner_init(const char *str,
								core_yy_extra_type *yyext,
								const ScanKeywordList *keywordlist,
								const uint16 *keyword_tokens);

void
			pgtsql_scanner_finish(core_yyscan_t yyscanner);

#endif							/* PGTSQL_SCANNER_H */
