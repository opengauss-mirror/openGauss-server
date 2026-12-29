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
 * contrib/btree_gist/btree_text.c
 */
#include "postgres.h"
#include "knl/knl_variable.h"
#include "btree_gist.h"

#include "btree_gist.h"
#include "btree_utils_var.h"
#include "utils/builtins.h"

/*
 ** Text ops
 */
extern "C" Datum gbt_text_compress(PG_FUNCTION_ARGS);
extern "C" Datum gbt_bpchar_compress(PG_FUNCTION_ARGS);
extern "C" Datum gbt_text_union(PG_FUNCTION_ARGS);
extern "C" Datum gbt_text_picksplit(PG_FUNCTION_ARGS);
extern "C" Datum gbt_text_consistent(PG_FUNCTION_ARGS);
extern "C" Datum gbt_bpchar_consistent(PG_FUNCTION_ARGS);
extern "C" Datum gbt_text_penalty(PG_FUNCTION_ARGS);
extern "C" Datum gbt_text_same(PG_FUNCTION_ARGS);

PG_FUNCTION_INFO_V1(gbt_text_compress);
PG_FUNCTION_INFO_V1(gbt_bpchar_compress);
PG_FUNCTION_INFO_V1(gbt_text_union);
PG_FUNCTION_INFO_V1(gbt_text_picksplit);
PG_FUNCTION_INFO_V1(gbt_text_consistent);
PG_FUNCTION_INFO_V1(gbt_bpchar_consistent);
PG_FUNCTION_INFO_V1(gbt_text_penalty);
PG_FUNCTION_INFO_V1(gbt_text_same);


/* define for comparison */

static bool gbt_textgt(const GBT_VARKEY* a, const GBT_VARKEY* b, Oid collation, FmgrInfo* flinfo)
{
    return DatumGetBool(DirectFunctionCall2Coll(text_gt, collation, PointerGetDatum(a), PointerGetDatum(b)));
}

static bool gbt_textge(const GBT_VARKEY* a, const GBT_VARKEY* b, Oid collation, FmgrInfo* flinfo)
{
    return DatumGetBool(DirectFunctionCall2Coll(text_ge, collation, PointerGetDatum(a), PointerGetDatum(b)));
}

static bool gbt_texteq(const GBT_VARKEY* a, const GBT_VARKEY* b, Oid collation, FmgrInfo* flinfo)
{
    return DatumGetBool(DirectFunctionCall2Coll(texteq, collation, PointerGetDatum(a), PointerGetDatum(b)));
}

static bool gbt_textle(const GBT_VARKEY* a, const GBT_VARKEY* b, Oid collation, FmgrInfo* flinfo)
{
    return DatumGetBool(DirectFunctionCall2Coll(text_le, collation, PointerGetDatum(a), PointerGetDatum(b)));
}

static bool gbt_textlt(const GBT_VARKEY* a, const GBT_VARKEY* b, Oid collation, FmgrInfo* flinfo)
{
    return DatumGetBool(DirectFunctionCall2Coll(text_lt, collation, PointerGetDatum(a), PointerGetDatum(b)));
}

static int32 gbt_textcmp(const GBT_VARKEY* a, const GBT_VARKEY* b, Oid collation, FmgrInfo* flinfo)
{
    return DatumGetInt32(DirectFunctionCall2Coll(bttextcmp, collation, PointerGetDatum(a), PointerGetDatum(b)));
}

static gbtree_vinfo g_tinfo = {gbt_t_text, 0,          false,      gbt_textgt,  gbt_textge,
                               gbt_texteq, gbt_textle, gbt_textlt, gbt_textcmp, NULL};

/* bpchar needs its own comparison rules */

static bool gbt_bpchargt(const GBT_VARKEY* a, const GBT_VARKEY* b, Oid collation, FmgrInfo* flinfo)
{
    return DatumGetBool(DirectFunctionCall2Coll(bpchargt, collation, PointerGetDatum(a), PointerGetDatum(b)));
}

static bool gbt_bpcharge(const GBT_VARKEY* a, const GBT_VARKEY* b, Oid collation, FmgrInfo* flinfo)
{
    return DatumGetBool(DirectFunctionCall2Coll(bpcharge, collation, PointerGetDatum(a), PointerGetDatum(b)));
}

static bool gbt_bpchareq(const GBT_VARKEY* a, const GBT_VARKEY* b, Oid collation, FmgrInfo* flinfo)
{
    return DatumGetBool(DirectFunctionCall2Coll(bpchareq, collation, PointerGetDatum(a), PointerGetDatum(b)));
}

static bool gbt_bpcharle(const GBT_VARKEY* a, const GBT_VARKEY* b, Oid collation, FmgrInfo* flinfo)
{
    return DatumGetBool(DirectFunctionCall2Coll(bpcharle, collation, PointerGetDatum(a), PointerGetDatum(b)));
}

static bool gbt_bpcharlt(const GBT_VARKEY* a, const GBT_VARKEY* b, Oid collation, FmgrInfo* flinfo)
{
    return DatumGetBool(DirectFunctionCall2Coll(bpcharlt, collation, PointerGetDatum(a), PointerGetDatum(b)));
}

static int32 gbt_bpcharcmp(const GBT_VARKEY* a, const GBT_VARKEY* b, Oid collation, FmgrInfo* flinfo)
{
    return DatumGetInt32(DirectFunctionCall2Coll(bpcharcmp, collation, PointerGetDatum(a), PointerGetDatum(b)));
}

static gbtree_vinfo g_bptinfo = {
    gbt_t_bpchar, 0, false, gbt_bpchargt, gbt_bpcharge, gbt_bpchareq, gbt_bpcharle, gbt_bpcharlt, gbt_bpcharcmp, NULL};

/**************************************************
 * Text ops
 **************************************************/

Datum gbt_text_compress(PG_FUNCTION_ARGS)
{
    GISTENTRY* entry = (GISTENTRY*)PG_GETARG_POINTER(0);
    if (g_tinfo.eml == 0) {
        g_tinfo.eml = pg_database_encoding_max_length();
    }

    PG_RETURN_POINTER(gbt_var_compress(entry, &g_tinfo));
}

Datum gbt_bpchar_compress(PG_FUNCTION_ARGS)
{
    /* This should never have been distinct from gbt_text_compress */
    return gbt_text_compress(fcinfo);
}

Datum gbt_text_consistent(PG_FUNCTION_ARGS)
{
    GISTENTRY* entry = (GISTENTRY*)PG_GETARG_POINTER(0);
    GBT_VARKEY* query = (GBT_VARKEY*)DatumGetTextP(PG_GETARG_DATUM(1));
    StrategyNumber strategy = (StrategyNumber)PG_GETARG_UINT16(2);

    bool* recheck = (bool*)PG_GETARG_POINTER(4);
    bool retval;
    GBT_VARKEY* key = (GBT_VARKEY*)DatumGetPointer(entry->key);
    GBT_VARKEY_R r = GbtVarKeyReadable(key);

    /* All cases served by this function are exact */
    *recheck = false;

    if (g_tinfo.eml == 0) {
        g_tinfo.eml = pg_database_encoding_max_length();
    }

    retval = gbt_var_consistent(&r, query, strategy, PG_GET_COLLATION(), GIST_LEAF(entry), &g_tinfo, fcinfo->flinfo);

    PG_RETURN_BOOL(retval);
}

Datum gbt_bpchar_consistent(PG_FUNCTION_ARGS)
{
    GISTENTRY* entry = (GISTENTRY*)PG_GETARG_POINTER(0);
    GBT_VARKEY* query = (GBT_VARKEY*)DatumGetTextP(PG_GETARG_DATUM(1));
    StrategyNumber strategy = (StrategyNumber)PG_GETARG_UINT16(2);

    bool* recheck = (bool*)PG_GETARG_POINTER(4);
    bool retval;
    GBT_VARKEY* key = (GBT_VARKEY*)DatumGetPointer(entry->key);
    GBT_VARKEY_R r = GbtVarKeyReadable(key);

    /* All cases served by this function are exact */
    *recheck = false;

    if (g_bptinfo.eml == 0) {
        g_bptinfo.eml = pg_database_encoding_max_length();
    }

    retval = gbt_var_consistent(&r, query, strategy, PG_GET_COLLATION(), GIST_LEAF(entry), &g_bptinfo, fcinfo->flinfo);
    PG_RETURN_BOOL(retval);
}

Datum gbt_text_union(PG_FUNCTION_ARGS)
{
    GistEntryVector* entryvec = (GistEntryVector*)PG_GETARG_POINTER(0);
    int32* size = (int*)PG_GETARG_POINTER(1);

    PG_RETURN_POINTER(gbt_var_union(entryvec, size, PG_GET_COLLATION(), &g_tinfo, fcinfo->flinfo));
}

Datum gbt_text_picksplit(PG_FUNCTION_ARGS)
{
    GistEntryVector* entryvec = (GistEntryVector*)PG_GETARG_POINTER(0);
    GIST_SPLITVEC* v = (GIST_SPLITVEC*)PG_GETARG_POINTER(1);

    gbt_var_picksplit(entryvec, v, PG_GET_COLLATION(), &g_tinfo, fcinfo->flinfo);
    PG_RETURN_POINTER(v);
}

Datum gbt_text_same(PG_FUNCTION_ARGS)
{
    Datum d1 = PG_GETARG_DATUM(0);
    Datum d2 = PG_GETARG_DATUM(1);
    bool* result = (bool*)PG_GETARG_POINTER(2);

    *result = gbt_var_same(d1, d2, PG_GET_COLLATION(), &g_tinfo, fcinfo->flinfo);
    PG_RETURN_POINTER(result);
}

Datum gbt_text_penalty(PG_FUNCTION_ARGS)
{
    GISTENTRY* o = (GISTENTRY*)PG_GETARG_POINTER(0);
    GISTENTRY* n = (GISTENTRY*)PG_GETARG_POINTER(1);
    float* result = (float*)PG_GETARG_POINTER(2);

    PG_RETURN_POINTER(gbt_var_penalty(result, o, n, PG_GET_COLLATION(), &g_tinfo, fcinfo->flinfo));
}
