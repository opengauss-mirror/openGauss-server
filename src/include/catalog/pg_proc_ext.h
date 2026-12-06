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

/*-------------------------------------------------------------------------
 *
 * pg_proc_ext.h
 *   extension of pg_proc
 *
 * Portions Copyright (c) 2021, openGauss Contributors
 *
 * openGauss is licensed under Mulan PSL v2.
 * You can use this software according to the terms and conditions of the Mulan PSL v2.
 * You may obtain a copy of Mulan PSL v2 at:
 *
 *          http://license.coscl.org.cn/MulanPSL2
 *
 * THIS SOFTWARE IS PROVIDED ON AN "AS IS" BASIS, WITHOUT WARRANTIES OF ANY KIND,
 * EITHER EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO NON-INFRINGEMENT,
 * MERCHANTABILITY OR FIT FOR A PARTICULAR PURPOSE.
 * See the Mulan PSL v2 for more details.
 * -------------------------------------------------------------------------
 *
 * src/include/catalog/pg_proc_ext.h
 *
 * NOTES
 *   the genbki.pl script reads this file and generates .bki
 *   information from the DATA() statements.
 *
 *-------------------------------------------------------------------------
 */
#ifndef PG_PROC_EXT_H
#define PG_PROC_EXT_H

#include "access/htup.h"
#include "catalog/genbki.h"
#include "catalog/pg_proc.h"
#include "nodes/parsenodes_common.h"

/* ----------------
 *     pg_proc_ext definition.    cpp turns this into
 *     typedef struct FormData_pg_proc_ext
 * ----------------
 */
#define ProcedureExtensionRelationId 3483
#define ProcedureExtensionRelationId_Rowtype_Id 3484

CATALOG(pg_proc_ext,3483) BKI_WITHOUT_OIDS BKI_ROWTYPE_OID(3484) BKI_SCHEMA_MACRO
{
    Oid   proc_oid;                    /* procedure oid */
    int2  parallel_cursor_seq;         /* specify which cursor arg to be parallel for function */
    int2  parallel_cursor_strategy;    /* specify what strategy to partition for parallel cursor */
#ifdef CATALOG_VARLEN
    text  parallel_cursor_partkey[1];  /* specify what keys to partition for parallel cursor */
#endif
    Oid   pro_proc_oid;
    bool  result_cache;  /* if function can cache result  */
} FormData_pg_proc_ext;

/* ----------------
 *     Form_pg_proc_ext corresponds to a pointer to a tuple with
 *     the format of pg_proc_ext relation.
 * ----------------
 */
typedef FormData_pg_proc_ext *Form_pg_proc_ext;

/* ----------------
 *     compiler constants for pg_proc_ext
 * ----------------
 */
#define Natts_pg_proc_ext                          6
#define Anum_pg_proc_ext_proc_oid                  1
#define Anum_pg_proc_ext_parallel_cursor_seq       2
#define Anum_pg_proc_ext_parallel_cursor_strategy  3
#define Anum_pg_proc_ext_parallel_cursor_partkey   4
#define Anum_pg_proc_ext_procoid                   5
#define Anum_pg_proc_ext_result_cache              6

#if FUNC_MAX_ARGS > 16
#define FCR_MAX_ARGS (16)
#else
#define FCR_MAX_ARGS (FUNC_MAX_ARGS)
#endif

extern void InsertPgProcExt(
    Oid oid, FunctionPartitionInfo* partInfo, Oid proprocoid = InvalidOid, bool resultCache = false);
extern int2 GetParallelCursorSeq(Oid oid);
extern FunctionPartitionStrategy GetParallelStrategyAndKey(Oid oid, List** partkey);
extern void DeletePgProcExt(Oid oid);
extern Oid GetProprocoidByOid(Oid oid);
extern bool GetResultCacheByOid(Oid oid);
extern void UpdatePgProcExt(Oid funcOid, DefElem* result_cache_item, Form_pg_proc procForm, bool onlyHasInParam);
extern void check_func_can_cache_result(CreateFunctionStmt* n, bool notsupport);
extern bool func_cache_support_type(Oid typ);

#endif   /* PG_PROC_EXT_H */

