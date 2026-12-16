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

/*
 * contrib/btree_gist/btree_float8.c
 */
#include "postgres.h"
#include "utils/builtins.h"
#include "knl/knl_variable.h"
#include "btree_gist.h"

#include "btree_gist.h"
#include "btree_utils_num.h"
#include "utils/float.h"

typedef struct float8key {
    float8 lower;
    float8 upper;
} float8KEY;

/*
 ** float8 ops
 */
extern "C" Datum gbt_float8_compress(PG_FUNCTION_ARGS);
extern "C" Datum gbt_float8_fetch(PG_FUNCTION_ARGS);
extern "C" Datum gbt_float8_union(PG_FUNCTION_ARGS);
extern "C" Datum gbt_float8_picksplit(PG_FUNCTION_ARGS);
extern "C" Datum gbt_float8_consistent(PG_FUNCTION_ARGS);
extern "C" Datum gbt_float8_distance(PG_FUNCTION_ARGS);
extern "C" Datum gbt_float8_penalty(PG_FUNCTION_ARGS);
extern "C" Datum gbt_float8_same(PG_FUNCTION_ARGS);
extern "C" Datum float8_dist(PG_FUNCTION_ARGS);

PG_FUNCTION_INFO_V1(gbt_float8_compress);
PG_FUNCTION_INFO_V1(gbt_float8_fetch);
PG_FUNCTION_INFO_V1(gbt_float8_union);
PG_FUNCTION_INFO_V1(gbt_float8_picksplit);
PG_FUNCTION_INFO_V1(gbt_float8_consistent);
PG_FUNCTION_INFO_V1(gbt_float8_distance);
PG_FUNCTION_INFO_V1(gbt_float8_penalty);
PG_FUNCTION_INFO_V1(gbt_float8_same);

static bool gbt_float8gt(const GBT_NUMKEY* a, const GBT_NUMKEY* b, FmgrInfo* flinfo)
{
    return float8_cmp_internal(*((const float8*)a), *((const float8*)b)) > 0;
}
static bool gbt_float8ge(const GBT_NUMKEY* a, const GBT_NUMKEY* b, FmgrInfo* flinfo)
{
    return float8_cmp_internal(*((const float8*)a), *((const float8*)b)) >= 0;
}
static bool gbt_float8eq(const GBT_NUMKEY* a, const GBT_NUMKEY* b, FmgrInfo* flinfo)
{
    return float8_cmp_internal(*((const float8*)a), *((const float8*)b)) == 0;
}
static bool gbt_float8le(const GBT_NUMKEY* a, const GBT_NUMKEY* b, FmgrInfo* flinfo)
{
    return float8_cmp_internal(*((const float8*)a), *((const float8*)b)) <= 0;
}
static bool gbt_float8lt(const GBT_NUMKEY* a, const GBT_NUMKEY* b, FmgrInfo* flinfo)
{
    return float8_cmp_internal(*((const float8*)a), *((const float8*)b)) < 0;
}

static int gbt_float8key_cmp(const Nsrt* a, const Nsrt* b, FmgrInfo* flinfo)
{
    float8KEY* ia = (float8KEY*)(((const Nsrt*)a)->t);
    float8KEY* ib = (float8KEY*)(((const Nsrt*)b)->t);

    int lower = float8_cmp_internal(ia->lower, ib->lower);
    return lower != 0 ? lower : float8_cmp_internal(ia->upper, ib->upper);
}

static float8 gbt_float8_dist(const GBT_NUMKEY* a, const GBT_NUMKEY* b, FmgrInfo* flinfo)
{
    float8 arg1 = *(const float8*)a;
    float8 arg2 = *(const float8*)b;
    float8 r;

    r = arg1 - arg2;
    if (unlikely(isinf(r)) && !isinf(arg1) && !isinf(arg2)) {
        ereport(ERROR, (errcode(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE), errmsg("value out of range: overflow")));
    }
    return fabs(r);
}

static const gbtree_ninfo TINFO = {gbt_t_float8,      sizeof(float8), 16, /* sizeof(gbtreekey16) */
                                   gbt_float8gt,      gbt_float8ge,   gbt_float8eq, gbt_float8le, gbt_float8lt,
                                   gbt_float8key_cmp, gbt_float8_dist};

PG_FUNCTION_INFO_V1(float8_dist);
Datum float8_dist(PG_FUNCTION_ARGS)
{
    float8 a = PG_GETARG_FLOAT8(0);
    float8 b = PG_GETARG_FLOAT8(1);
    float8 r;

    r = a - b;
    if (unlikely(isinf(r)) && !isinf(a) && !isinf(b)) {
        ereport(ERROR, (errcode(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE), errmsg("value out of range: overflow")));
    }

    PG_RETURN_FLOAT8(fabs(r));
}

/**************************************************
 * float8 ops
 **************************************************/

Datum gbt_float8_compress(PG_FUNCTION_ARGS)
{
    GISTENTRY* entry = (GISTENTRY*)PG_GETARG_POINTER(0);

    PG_RETURN_POINTER(gbt_num_compress(entry, &TINFO));
}

Datum gbt_float8_fetch(PG_FUNCTION_ARGS)
{
    GISTENTRY* entry = (GISTENTRY*)PG_GETARG_POINTER(0);

    PG_RETURN_POINTER(gbt_num_fetch(entry, &TINFO));
}

Datum gbt_float8_consistent(PG_FUNCTION_ARGS)
{
    GISTENTRY* entry = (GISTENTRY*)PG_GETARG_POINTER(0);
    float8 query = PG_GETARG_FLOAT8(1);
    StrategyNumber strategy = (StrategyNumber)PG_GETARG_UINT16(2);

    bool* recheck = (bool*)PG_GETARG_POINTER(GIST_RECHECK_ARGUMENT);
    float8KEY* kkk = (float8KEY*)DatumGetPointer(entry->key);
    GBT_NUMKEY_R key;

    /* All cases served by this function are exact */
    *recheck = false;

    key.lower = (GBT_NUMKEY*)&kkk->lower;
    key.upper = (GBT_NUMKEY*)&kkk->upper;

    PG_RETURN_BOOL(
        gbt_num_consistent(&key, (const GBT_NUMKEY*)&query, &strategy, GIST_LEAF(entry), &TINFO, fcinfo->flinfo));
}

Datum gbt_float8_distance(PG_FUNCTION_ARGS)
{
    GISTENTRY* entry = (GISTENTRY*)PG_GETARG_POINTER(0);
    float8 query = PG_GETARG_FLOAT8(1);

    float8KEY* kkk = (float8KEY*)DatumGetPointer(entry->key);
    GBT_NUMKEY_R key;

    key.lower = (GBT_NUMKEY*)&kkk->lower;
    key.upper = (GBT_NUMKEY*)&kkk->upper;

    float8 distance = gbt_num_distance(&key, (const GBT_NUMKEY*)&query, GIST_LEAF(entry), &TINFO, fcinfo->flinfo);
    if (isnan(distance)) {
        /* SQL orders NaN after infinity; let the executor recheck that value. */
        *((bool*)PG_GETARG_POINTER(GIST_RECHECK_ARGUMENT)) = true;
        distance = 0;
    }
    PG_RETURN_FLOAT8(distance);
}

Datum gbt_float8_union(PG_FUNCTION_ARGS)
{
    GistEntryVector* entryvec = (GistEntryVector*)PG_GETARG_POINTER(0);
    void* out = palloc(sizeof(float8KEY));

    *(int*)PG_GETARG_POINTER(1) = sizeof(float8KEY);
    PG_RETURN_POINTER(gbt_num_union((GBT_NUMKEY*)out, entryvec, &TINFO, fcinfo->flinfo));
}

Datum gbt_float8_penalty(PG_FUNCTION_ARGS)
{
    float8KEY* origentry = (float8KEY*)DatumGetPointer(((GISTENTRY*)PG_GETARG_POINTER(0))->key);
    float8KEY* newentry = (float8KEY*)DatumGetPointer(((GISTENTRY*)PG_GETARG_POINTER(1))->key);
    float* result = (float*)PG_GETARG_POINTER(2);

    penalty_num(result, origentry->lower, origentry->upper, newentry->lower, newentry->upper);

    PG_RETURN_POINTER(result);
}

Datum gbt_float8_picksplit(PG_FUNCTION_ARGS)
{
    PG_RETURN_POINTER(gbt_num_picksplit((GistEntryVector*)PG_GETARG_POINTER(0), (GIST_SPLITVEC*)PG_GETARG_POINTER(1),
                                        &TINFO, fcinfo->flinfo));
}

Datum gbt_float8_same(PG_FUNCTION_ARGS)
{
    float8KEY* b1 = (float8KEY*)PG_GETARG_POINTER(0);
    float8KEY* b2 = (float8KEY*)PG_GETARG_POINTER(1);
    bool* result = (bool*)PG_GETARG_POINTER(2);

    *result = gbt_num_same((const GBT_NUMKEY*)b1, (const GBT_NUMKEY*)b2, &TINFO, fcinfo->flinfo);
    PG_RETURN_POINTER(result);
}
