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
 * contrib/btree_gist/btree_cash.c
 */
#include "postgres.h"
#include "knl/knl_variable.h"
#include "btree_gist.h"

#include "btree_gist.h"
#include "btree_utils_num.h"
#include "common/int.h"
#include "utils/cash.h"

typedef struct {
    Cash lower;
    Cash upper;
} cashKEY;

/*
 ** Cash ops
 */
extern "C" Datum gbt_cash_compress(PG_FUNCTION_ARGS);
extern "C" Datum gbt_cash_fetch(PG_FUNCTION_ARGS);
extern "C" Datum gbt_cash_union(PG_FUNCTION_ARGS);
extern "C" Datum gbt_cash_picksplit(PG_FUNCTION_ARGS);
extern "C" Datum gbt_cash_consistent(PG_FUNCTION_ARGS);
extern "C" Datum gbt_cash_distance(PG_FUNCTION_ARGS);
extern "C" Datum gbt_cash_penalty(PG_FUNCTION_ARGS);
extern "C" Datum gbt_cash_same(PG_FUNCTION_ARGS);
extern "C" Datum cash_dist(PG_FUNCTION_ARGS);

PG_FUNCTION_INFO_V1(gbt_cash_compress);
PG_FUNCTION_INFO_V1(gbt_cash_fetch);
PG_FUNCTION_INFO_V1(gbt_cash_union);
PG_FUNCTION_INFO_V1(gbt_cash_picksplit);
PG_FUNCTION_INFO_V1(gbt_cash_consistent);
PG_FUNCTION_INFO_V1(gbt_cash_distance);
PG_FUNCTION_INFO_V1(gbt_cash_penalty);
PG_FUNCTION_INFO_V1(gbt_cash_same);

static bool gbt_cashgt(const GBT_NUMKEY* a, const GBT_NUMKEY* b, FmgrInfo* flinfo)
{
    return (*((const Cash*)a) > *((const Cash*)b));
}
static bool gbt_cashge(const GBT_NUMKEY* a, const GBT_NUMKEY* b, FmgrInfo* flinfo)
{
    return (*((const Cash*)a) >= *((const Cash*)b));
}
static bool gbt_casheq(const GBT_NUMKEY* a, const GBT_NUMKEY* b, FmgrInfo* flinfo)
{
    return (*((const Cash*)a) == *((const Cash*)b));
}
static bool gbt_cashle(const GBT_NUMKEY* a, const GBT_NUMKEY* b, FmgrInfo* flinfo)
{
    return (*((const Cash*)a) <= *((const Cash*)b));
}
static bool gbt_cashlt(const GBT_NUMKEY* a, const GBT_NUMKEY* b, FmgrInfo* flinfo)
{
    return (*((const Cash*)a) < *((const Cash*)b));
}

static int gbt_cashkey_cmp(const Nsrt* a, const Nsrt* b, FmgrInfo* flinfo)
{
    cashKEY* ia = (cashKEY*)(((const Nsrt*)a)->t);
    cashKEY* ib = (cashKEY*)(((const Nsrt*)b)->t);
    if (ia->lower == ib->lower) {
        if (ia->upper == ib->upper)
            return 0;

        return (ia->upper > ib->upper) ? 1 : -1;
    }

    return (ia->lower > ib->lower) ? 1 : -1;
}

static float8 gbt_cash_dist(const GBT_NUMKEY* a, const GBT_NUMKEY* b, FmgrInfo* flinfo)
{
    return FloatDistance<Cash>(a, b);
}

static const gbtree_ninfo TINFO = {gbt_t_cash, sizeof(Cash),    16, /* sizeof(gbtreekey16) */
                                   gbt_cashgt, gbt_cashge,      gbt_casheq,   gbt_cashle,
                                   gbt_cashlt, gbt_cashkey_cmp, gbt_cash_dist};

PG_FUNCTION_INFO_V1(cash_dist);
Datum cash_dist(PG_FUNCTION_ARGS)
{
    Cash a = PG_GETARG_CASH(0);
    Cash b = PG_GETARG_CASH(1);
    Cash r;
    Cash ra;

    if (pg_sub_s64_overflow(a, b, &r) || r == PG_INT64_MIN) {
        ereport(ERROR, (errcode(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE), errmsg("money out of range")));
    }

    ra = Abs(r);

    PG_RETURN_CASH(ra);
}

/**************************************************
 * Cash ops
 **************************************************/

Datum gbt_cash_compress(PG_FUNCTION_ARGS)
{
    GISTENTRY* entry = (GISTENTRY*)PG_GETARG_POINTER(0);

    PG_RETURN_POINTER(gbt_num_compress(entry, &TINFO));
}

Datum gbt_cash_fetch(PG_FUNCTION_ARGS)
{
    GISTENTRY* entry = (GISTENTRY*)PG_GETARG_POINTER(0);

    PG_RETURN_POINTER(gbt_num_fetch(entry, &TINFO));
}

Datum gbt_cash_consistent(PG_FUNCTION_ARGS)
{
    GISTENTRY* entry = (GISTENTRY*)PG_GETARG_POINTER(0);
    Cash query = PG_GETARG_CASH(1);
    StrategyNumber strategy = (StrategyNumber)PG_GETARG_UINT16(2);

    bool* recheck = (bool*)PG_GETARG_POINTER(4);
    cashKEY* kkk = (cashKEY*)DatumGetPointer(entry->key);
    GBT_NUMKEY_R key;

    /* All cases served by this function are exact */
    *recheck = false;

    key.lower = (GBT_NUMKEY*)&kkk->lower;
    key.upper = (GBT_NUMKEY*)&kkk->upper;

    PG_RETURN_BOOL(
        gbt_num_consistent(&key, (const GBT_NUMKEY*)&query, &strategy, GIST_LEAF(entry), &TINFO, fcinfo->flinfo));
}

Datum gbt_cash_distance(PG_FUNCTION_ARGS)
{
    GISTENTRY* entry = (GISTENTRY*)PG_GETARG_POINTER(0);
    Cash query = PG_GETARG_CASH(1);

    cashKEY* kkk = (cashKEY*)DatumGetPointer(entry->key);
    GBT_NUMKEY_R key;

    key.lower = (GBT_NUMKEY*)&kkk->lower;
    key.upper = (GBT_NUMKEY*)&kkk->upper;

    PG_RETURN_FLOAT8(gbt_num_distance(&key, (const GBT_NUMKEY*)&query, GIST_LEAF(entry), &TINFO, fcinfo->flinfo));
}

Datum gbt_cash_union(PG_FUNCTION_ARGS)
{
    GistEntryVector* entryvec = (GistEntryVector*)PG_GETARG_POINTER(0);
    void* out = palloc(sizeof(cashKEY));

    *(int*)PG_GETARG_POINTER(1) = sizeof(cashKEY);
    PG_RETURN_POINTER(gbt_num_union((GBT_NUMKEY*)out, entryvec, &TINFO, fcinfo->flinfo));
}

Datum gbt_cash_penalty(PG_FUNCTION_ARGS)
{
    cashKEY* origentry = (cashKEY*)DatumGetPointer(((GISTENTRY*)PG_GETARG_POINTER(0))->key);
    cashKEY* newentry = (cashKEY*)DatumGetPointer(((GISTENTRY*)PG_GETARG_POINTER(1))->key);
    float* result = (float*)PG_GETARG_POINTER(2);

    penalty_num(result, origentry->lower, origentry->upper, newentry->lower, newentry->upper);

    PG_RETURN_POINTER(result);
}

Datum gbt_cash_picksplit(PG_FUNCTION_ARGS)
{
    PG_RETURN_POINTER(gbt_num_picksplit((GistEntryVector*)PG_GETARG_POINTER(0), (GIST_SPLITVEC*)PG_GETARG_POINTER(1),
                                        &TINFO, fcinfo->flinfo));
}

Datum gbt_cash_same(PG_FUNCTION_ARGS)
{
    cashKEY* b1 = (cashKEY*)PG_GETARG_POINTER(0);
    cashKEY* b2 = (cashKEY*)PG_GETARG_POINTER(1);
    bool* result = (bool*)PG_GETARG_POINTER(2);

    *result = gbt_num_same((const GBT_NUMKEY*)b1, (const GBT_NUMKEY*)b2, &TINFO, fcinfo->flinfo);
    PG_RETURN_POINTER(result);
}
