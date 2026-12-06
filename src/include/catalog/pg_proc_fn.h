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
 * pg_proc_fn.h
 *     prototypes for functions in catalog/pg_proc.c
 *
 *
 * Portions Copyright (c) 1996-2012, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 *
 * src/include/catalog/pg_proc_fn.h
 *
 * -------------------------------------------------------------------------
 */
#ifndef PG_PROC_FN_H
#define PG_PROC_FN_H

#include "catalog/objectaddress.h"
#include "catalog/pg_object.h"
#include "nodes/pg_list.h"

extern ObjectAddress ProcedureCreate(const char *procedureName,
    Oid procNamespace,
    Oid propackageid,
    bool isOraStyle,
    bool replace,
    bool returnsSet,
    Oid returnType,
    Oid proowner,
    Oid languageObjectId,
    Oid languageValidator,
    const char *prosrc,
    const char *probin,
    bool isAgg,
    bool isWindowFunc,
    bool security_definer,
    bool isLeakProof,
    bool isStrict,
    char volatility,
    oidvector *parameterTypes,
    Datum allParameterTypes,
    Datum parameterModes,
    Datum parameterNames,
    List *parameterDefaults,
    Datum proconfig,
    float4 procost,
    float4 prorows,
    int2vector *prodefaultargpos,
    bool  fenced,
    bool  shippable,
    bool  package,
    bool  proIsProcedure,
    const char *proargsrc,
    bool  isPrivate = false,
    TypeDependExtend* paramTypDependExt = NULL,
    TypeDependExtend* retTypDependExt = NULL,
    CreateFunctionStmt* stmt = NULL,
    bool isPipelined = false,
    FunctionPartitionInfo* partInfo = NULL,
    Oid protypeid = InvalidOid,
    char typefunckind = OBJECTTYPE_NULL_PROC,
    bool isfinal = false,
    Oid profuncoid = InvalidOid,
    bool resultCache = false
);

extern bool function_parse_error_transpose(const char *prosrc);

extern bool isSameParameterList(List* parameterList1, List* parameterList2);
extern char* getFuncName(List* funcNameList);

#ifndef ENABLE_MULTIPLE_NODES
extern char* ConvertArgModesToString(Datum proArgModes);
extern bool IsProArgModesEqual(Datum argModes1, Datum argModes2);
extern bool IsProArgModesEqualByTuple(HeapTuple tup, TupleDesc desc, oidvector* argModes);
extern oidvector* ConvertArgModesToMd5Vector(Datum proArgModes);
extern oidvector* MergeOidVector(oidvector* allArgTypes, oidvector* argModes);
#endif

extern oidvector* MakeMd5HashOids(oidvector* paramterTypes);

extern oidvector* ProcedureGetArgTypes(HeapTuple tuple);

extern Datum ProcedureGetAllArgTypes(HeapTuple tuple, bool* isNull);
#endif   /* PG_PROC_FN_H */

