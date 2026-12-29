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
 * contrib/btree_gist/btree_oid.c
 */
#include "postgres.h"
#include "knl/knl_variable.h"
#include "btree_gist.h"

#include "btree_gist.h"
#include "btree_utils_num.h"

typedef struct {
    Oid lower;
    Oid upper;
} OidKey;

/*
 ** OID ops
 */
extern "C" Datum gbt_oid_compress(PG_FUNCTION_ARGS);
extern "C" Datum gbt_oid_fetch(PG_FUNCTION_ARGS);
extern "C" Datum gbt_oid_union(PG_FUNCTION_ARGS);
extern "C" Datum gbt_oid_picksplit(PG_FUNCTION_ARGS);
extern "C" Datum gbt_oid_consistent(PG_FUNCTION_ARGS);
extern "C" Datum gbt_oid_distance(PG_FUNCTION_ARGS);
extern "C" Datum gbt_oid_penalty(PG_FUNCTION_ARGS);
extern "C" Datum gbt_oid_same(PG_FUNCTION_ARGS);
extern "C" Datum oid_dist(PG_FUNCTION_ARGS);

PG_FUNCTION_INFO_V1(gbt_oid_compress);
PG_FUNCTION_INFO_V1(gbt_oid_fetch);
PG_FUNCTION_INFO_V1(gbt_oid_union);
PG_FUNCTION_INFO_V1(gbt_oid_picksplit);
PG_FUNCTION_INFO_V1(gbt_oid_consistent);
PG_FUNCTION_INFO_V1(gbt_oid_distance);
PG_FUNCTION_INFO_V1(gbt_oid_penalty);
PG_FUNCTION_INFO_V1(gbt_oid_same);

static bool gbt_oidgt(const GBT_NUMKEY* a, const GBT_NUMKEY* b, FmgrInfo* flinfo)
{
    return (*((const Oid*)a) > *((const Oid*)b));
}
static bool gbt_oidge(const GBT_NUMKEY* a, const GBT_NUMKEY* b, FmgrInfo* flinfo)
{
    return (*((const Oid*)a) >= *((const Oid*)b));
}
static bool gbt_oideq(const GBT_NUMKEY* a, const GBT_NUMKEY* b, FmgrInfo* flinfo)
{
    return (*((const Oid*)a) == *((const Oid*)b));
}
static bool gbt_oidle(const GBT_NUMKEY* a, const GBT_NUMKEY* b, FmgrInfo* flinfo)
{
    return (*((const Oid*)a) <= *((const Oid*)b));
}
static bool gbt_oidlt(const GBT_NUMKEY* a, const GBT_NUMKEY* b, FmgrInfo* flinfo)
{
    return (*((const Oid*)a) < *((const Oid*)b));
}

static int gbt_oidkey_cmp(const Nsrt* a, const Nsrt* b, FmgrInfo* flinfo)
{
    OidKey* ia = (OidKey*)(((const Nsrt*)a)->t);
    OidKey* ib = (OidKey*)(((const Nsrt*)b)->t);
    if (ia->lower == ib->lower) {
        if (ia->upper == ib->upper)
            return 0;

        return (ia->upper > ib->upper) ? 1 : -1;
    }

    return (ia->lower > ib->lower) ? 1 : -1;
}

static float8 gbt_oid_dist(const GBT_NUMKEY* a, const GBT_NUMKEY* b, FmgrInfo* flinfo)
{
    Oid aa = *(const Oid*)a;
    Oid bb = *(const Oid*)b;
    if (aa < bb)
        return (float8)(bb - aa);
    else
        return (float8)(aa - bb);
}

static const gbtree_ninfo TINFO = {gbt_t_oid, sizeof(Oid),    8, /* sizeof(gbtreekey8) */
                                   gbt_oidgt, gbt_oidge,      gbt_oideq,   gbt_oidle,
                                   gbt_oidlt, gbt_oidkey_cmp, gbt_oid_dist};

PG_FUNCTION_INFO_V1(oid_dist);
Datum oid_dist(PG_FUNCTION_ARGS)
{
    Oid a = PG_GETARG_OID(0);
    Oid b = PG_GETARG_OID(1);
    Oid res;

    if (a < b)
        res = b - a;
    else
        res = a - b;
    PG_RETURN_OID(res);
}

/**************************************************
 * Oid ops
 **************************************************/

Datum gbt_oid_compress(PG_FUNCTION_ARGS)
{
    GISTENTRY* entry = (GISTENTRY*)PG_GETARG_POINTER(0);

    PG_RETURN_POINTER(gbt_num_compress(entry, &TINFO));
}

Datum gbt_oid_fetch(PG_FUNCTION_ARGS)
{
    GISTENTRY* entry = (GISTENTRY*)PG_GETARG_POINTER(0);

    PG_RETURN_POINTER(gbt_num_fetch(entry, &TINFO));
}

Datum gbt_oid_consistent(PG_FUNCTION_ARGS)
{
    GISTENTRY* entry = (GISTENTRY*)PG_GETARG_POINTER(0);
    Oid query = PG_GETARG_OID(1);
    StrategyNumber strategy = (StrategyNumber)PG_GETARG_UINT16(2);

    bool* recheck = (bool*)PG_GETARG_POINTER(4);
    OidKey* kkk = (OidKey*)DatumGetPointer(entry->key);
    GBT_NUMKEY_R key;

    /* All cases served by this function are exact */
    *recheck = false;

    key.lower = (GBT_NUMKEY*)&kkk->lower;
    key.upper = (GBT_NUMKEY*)&kkk->upper;

    PG_RETURN_BOOL(
        gbt_num_consistent(&key, (const GBT_NUMKEY*)&query, &strategy, GIST_LEAF(entry), &TINFO, fcinfo->flinfo));
}

Datum gbt_oid_distance(PG_FUNCTION_ARGS)
{
    GISTENTRY* entry = (GISTENTRY*)PG_GETARG_POINTER(0);
    Oid query = PG_GETARG_OID(1);

    OidKey* kkk = (OidKey*)DatumGetPointer(entry->key);
    GBT_NUMKEY_R key;

    key.lower = (GBT_NUMKEY*)&kkk->lower;
    key.upper = (GBT_NUMKEY*)&kkk->upper;

    PG_RETURN_FLOAT8(gbt_num_distance(&key, (const GBT_NUMKEY*)&query, GIST_LEAF(entry), &TINFO, fcinfo->flinfo));
}

Datum gbt_oid_union(PG_FUNCTION_ARGS)
{
    GistEntryVector* entryvec = (GistEntryVector*)PG_GETARG_POINTER(0);
    void* out = palloc(sizeof(OidKey));

    *(int*)PG_GETARG_POINTER(1) = sizeof(OidKey);
    PG_RETURN_POINTER(gbt_num_union((GBT_NUMKEY*)out, entryvec, &TINFO, fcinfo->flinfo));
}

Datum gbt_oid_penalty(PG_FUNCTION_ARGS)
{
    OidKey* origentry = (OidKey*)DatumGetPointer(((GISTENTRY*)PG_GETARG_POINTER(0))->key);
    OidKey* newentry = (OidKey*)DatumGetPointer(((GISTENTRY*)PG_GETARG_POINTER(1))->key);
    float* result = (float*)PG_GETARG_POINTER(2);

    penalty_num(result, origentry->lower, origentry->upper, newentry->lower, newentry->upper);

    PG_RETURN_POINTER(result);
}

Datum gbt_oid_picksplit(PG_FUNCTION_ARGS)
{
    PG_RETURN_POINTER(gbt_num_picksplit((GistEntryVector*)PG_GETARG_POINTER(0), (GIST_SPLITVEC*)PG_GETARG_POINTER(1),
                                        &TINFO, fcinfo->flinfo));
}

Datum gbt_oid_same(PG_FUNCTION_ARGS)
{
    OidKey* b1 = (OidKey*)PG_GETARG_POINTER(0);
    OidKey* b2 = (OidKey*)PG_GETARG_POINTER(1);
    bool* result = (bool*)PG_GETARG_POINTER(2);

    *result = gbt_num_same((const GBT_NUMKEY*)b1, (const GBT_NUMKEY*)b2, &TINFO, fcinfo->flinfo);
    PG_RETURN_POINTER(result);
}
