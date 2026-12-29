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

/* ---------------------------------------------------------------------------------------
 * 
 * metainformation.h
 *        support interface for pushdown metainformation.
 *
 * Portions Copyright (c) 1996-2012, PostgreSQL Global Development Group
 * 
 * 
 * IDENTIFICATION
 *        src/include/foreign/metainformation.h
 *
 * ---------------------------------------------------------------------------------------
 */
#ifndef GAUSSDB_FOREIGN_METAINFORMATION
#define GAUSSDB_FOREIGN_METAINFORMATION

#include "commands/defrem.h"
#include "nodes/parsenodes.h"
#include "foreign/foreign.h"
#include "utils/hsearch.h"

ForeignOptions* setForeignOptions(Oid relid);
#endif