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
 * contrib/btree_gist/btree_bool.c
 */
#include "postgres.h"
#include "knl/knl_variable.h"
#include "btree_gist.h"

#include "btree_gist.h"
#include "btree_utils_num.h"
#include "common/int.h"

typedef struct Boolkey {
    bool lower;
    bool upper;
} BoolKey;

/*
 ** bool ops
 */
extern "C" Datum gbt_bool_compress(PG_FUNCTION_ARGS);
extern "C" Datum gbt_bool_fetch(PG_FUNCTION_ARGS);
extern "C" Datum gbt_bool_union(PG_FUNCTION_ARGS);
extern "C" Datum gbt_bool_picksplit(PG_FUNCTION_ARGS);
extern "C" Datum gbt_bool_consistent(PG_FUNCTION_ARGS);
extern "C" Datum gbt_bool_penalty(PG_FUNCTION_ARGS);
extern "C" Datum gbt_bool_same(PG_FUNCTION_ARGS);

PG_FUNCTION_INFO_V1(gbt_bool_compress);
PG_FUNCTION_INFO_V1(gbt_bool_fetch);
PG_FUNCTION_INFO_V1(gbt_bool_union);
PG_FUNCTION_INFO_V1(gbt_bool_picksplit);
PG_FUNCTION_INFO_V1(gbt_bool_consistent);
PG_FUNCTION_INFO_V1(gbt_bool_penalty);
PG_FUNCTION_INFO_V1(gbt_bool_same);

static bool gbt_boolgt(const GBT_NUMKEY* a, const GBT_NUMKEY* b, FmgrInfo* flinfo)
{
    return (*((const bool*)a) > *((const bool*)b));
}
static bool gbt_boolge(const GBT_NUMKEY* a, const GBT_NUMKEY* b, FmgrInfo* flinfo)
{
    return (*((const bool*)a) >= *((const bool*)b));
}
static bool gbt_booleq(const GBT_NUMKEY* a, const GBT_NUMKEY* b, FmgrInfo* flinfo)
{
    return (*((const bool*)a) == *((const bool*)b));
}
static bool gbt_boolle(const GBT_NUMKEY* a, const GBT_NUMKEY* b, FmgrInfo* flinfo)
{
    return (*((const bool*)a) <= *((const bool*)b));
}
static bool gbt_boollt(const GBT_NUMKEY* a, const GBT_NUMKEY* b, FmgrInfo* flinfo)
{
    return (*((const bool*)a) < *((const bool*)b));
}

static int gbt_boolkey_cmp(const Nsrt* a, const Nsrt* b, FmgrInfo* flinfo)
{
    BoolKey* ia = (BoolKey*)(((const Nsrt*)a)->t);
    BoolKey* ib = (BoolKey*)(((const Nsrt*)b)->t);
    if (ia->lower == ib->lower) {
        if (ia->upper == ib->upper) {
            return 0;
        }

        return (ia->upper > ib->upper) ? 1 : -1;
    }

    return (ia->lower > ib->lower) ? 1 : -1;
}

static const gbtree_ninfo TINFO = {
    GBT_T_BOOL, sizeof(bool), 2, /* sizeof(gbtreekey2) */
    gbt_boolgt, gbt_boolge,   gbt_booleq, gbt_boolle, gbt_boollt, gbt_boolkey_cmp,
};

/**************************************************
 * bool ops
 **************************************************/

Datum gbt_bool_compress(PG_FUNCTION_ARGS)
{
    GISTENTRY* entry = (GISTENTRY*)PG_GETARG_POINTER(0);

    PG_RETURN_POINTER(gbt_num_compress(entry, &TINFO));
}

Datum gbt_bool_fetch(PG_FUNCTION_ARGS)
{
    GISTENTRY* entry = (GISTENTRY*)PG_GETARG_POINTER(0);

    PG_RETURN_POINTER(gbt_num_fetch(entry, &TINFO));
}

Datum gbt_bool_consistent(PG_FUNCTION_ARGS)
{
    GISTENTRY* entry = (GISTENTRY*)PG_GETARG_POINTER(0);
    bool query = PG_GETARG_INT16(1);
    StrategyNumber strategy = (StrategyNumber)PG_GETARG_UINT16(2);

    bool* recheck = (bool*)PG_GETARG_POINTER(4);
    BoolKey* kkk = (BoolKey*)DatumGetPointer(entry->key);
    GBT_NUMKEY_R key;

    /* All cases served by this function are exact */
    *recheck = false;

    key.lower = (GBT_NUMKEY*)&kkk->lower;
    key.upper = (GBT_NUMKEY*)&kkk->upper;

    PG_RETURN_BOOL(
        gbt_num_consistent(&key, (const GBT_NUMKEY*)&query, &strategy, GIST_LEAF(entry), &TINFO, fcinfo->flinfo));
}

Datum gbt_bool_union(PG_FUNCTION_ARGS)
{
    GistEntryVector* entryvec = (GistEntryVector*)PG_GETARG_POINTER(0);
    void* out = palloc(sizeof(BoolKey));

    *(int*)PG_GETARG_POINTER(1) = sizeof(BoolKey);
    PG_RETURN_POINTER(gbt_num_union((GBT_NUMKEY*)out, entryvec, &TINFO, fcinfo->flinfo));
}

Datum gbt_bool_penalty(PG_FUNCTION_ARGS)
{
    BoolKey* origentry = (BoolKey*)DatumGetPointer(((GISTENTRY*)PG_GETARG_POINTER(0))->key);
    BoolKey* newentry = (BoolKey*)DatumGetPointer(((GISTENTRY*)PG_GETARG_POINTER(1))->key);
    float* result = (float*)PG_GETARG_POINTER(2);

    penalty_num(result, origentry->lower, origentry->upper, newentry->lower, newentry->upper);

    PG_RETURN_POINTER(result);
}

Datum gbt_bool_picksplit(PG_FUNCTION_ARGS)
{
    PG_RETURN_POINTER(gbt_num_picksplit((GistEntryVector*)PG_GETARG_POINTER(0), (GIST_SPLITVEC*)PG_GETARG_POINTER(1),
                                        &TINFO, fcinfo->flinfo));
}

Datum gbt_bool_same(PG_FUNCTION_ARGS)
{
    BoolKey* b1 = (BoolKey*)PG_GETARG_POINTER(0);
    BoolKey* b2 = (BoolKey*)PG_GETARG_POINTER(1);
    bool* result = (bool*)PG_GETARG_POINTER(2);

    *result = gbt_num_same((const GBT_NUMKEY*)b1, (const GBT_NUMKEY*)b2, &TINFO, fcinfo->flinfo);
    PG_RETURN_POINTER(result);
}
