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
 * contrib/pg_trgm/trgm_gin.c
 */
#include "postgres.h"
#include "knl/knl_variable.h"
#if defined(PG_TRGM_STAGED_UPGRADE)
#include "trgm_opengauss.h"
#else

#include "trgm.h"
#endif /* PG_TRGM_STAGED_UPGRADE */

#include "access/gin.h"
#include "access/skey.h"
#if defined(PG_TRGM_STAGED_UPGRADE)
#include "fmgr.h"
#include "trgm.h"

extern "C" Datum gin_extract_trgm(PG_FUNCTION_ARGS);
PG_FUNCTION_INFO_V1(gin_extract_trgm);
extern "C" Datum gin_extract_value_trgm(PG_FUNCTION_ARGS);
PG_FUNCTION_INFO_V1(gin_extract_value_trgm);
extern "C" Datum gin_extract_query_trgm(PG_FUNCTION_ARGS);
PG_FUNCTION_INFO_V1(gin_extract_query_trgm);
extern "C" Datum gin_trgm_consistent(PG_FUNCTION_ARGS);
PG_FUNCTION_INFO_V1(gin_trgm_consistent);
extern "C" Datum gin_trgm_triconsistent(PG_FUNCTION_ARGS);
PG_FUNCTION_INFO_V1(gin_trgm_triconsistent);
#else

PG_FUNCTION_INFO_V1(gin_extract_trgm);
extern "C" Datum gin_extract_trgm(PG_FUNCTION_ARGS);

PG_FUNCTION_INFO_V1(gin_extract_value_trgm);
extern "C" Datum gin_extract_value_trgm(PG_FUNCTION_ARGS);

PG_FUNCTION_INFO_V1(gin_extract_query_trgm);
extern "C" Datum gin_extract_query_trgm(PG_FUNCTION_ARGS);

PG_FUNCTION_INFO_V1(gin_trgm_consistent);
extern "C" Datum gin_trgm_consistent(PG_FUNCTION_ARGS);
#endif /* PG_TRGM_STAGED_UPGRADE */

/*
 * This function can only be called if a pre-9.1 version of the GIN operator
 * class definition is present in the catalogs (probably as a consequence
 * of upgrade-in-place).  Cope.
 */
Datum gin_extract_trgm(PG_FUNCTION_ARGS)
{
    if (PG_NARGS() == 3)
        return gin_extract_value_trgm(fcinfo);
    if (PG_NARGS() == 7)
        return gin_extract_query_trgm(fcinfo);
    elog(ERROR, "unexpected number of arguments to gin_extract_trgm");
    PG_RETURN_NULL();
}

Datum gin_extract_value_trgm(PG_FUNCTION_ARGS)
{
#if defined(PG_TRGM_STAGED_UPGRADE)
    text* val = (text*)PG_GETARG_TEXT_PP(0);
    int32* nentries = (int32*)PG_GETARG_POINTER(1);
    Datum* entries = NULL;
    TRGM* trg;
#else
    text* val = (text*)PG_GETARG_TEXT_P(0);
    int32* nentries = (int32*)PG_GETARG_POINTER(1);
    Datum* entries = NULL;
    TRGM* trg = NULL;
#endif /* PG_TRGM_STAGED_UPGRADE */
    int32 trglen;

    *nentries = 0;

#if defined(PG_TRGM_STAGED_UPGRADE)
    trg = GenerateTrgm(VARDATA_ANY(val), VARSIZE_ANY_EXHDR(val));
    trglen = ARRNELEM(trg);
    if (trglen > 0) {
        trgm* ptr;
#else
    trg = generate_trgm(VARDATA(val), VARSIZE(val) - VARHDRSZ);
    trglen = ARRNELEM(trg);

    if (trglen > 0) {
        trgm* ptr = NULL;
#endif /* PG_TRGM_STAGED_UPGRADE */
        int32 i;

        *nentries = trglen;
        entries = (Datum*)palloc(sizeof(Datum) * trglen);

        ptr = GETARR(trg);
        for (i = 0; i < trglen; i++) {
            int32 item = trgm2int(ptr);

            entries[i] = Int32GetDatum(item);
            ptr++;
        }
    }

    PG_RETURN_POINTER(entries);
}

#if defined(PG_TRGM_STAGED_UPGRADE)
static TRGM* GinExtractRegex(text* val, Oid collation, Pointer** extra_data)
{
    TRGM* trg;
    TrgmPackedGraph* graph;
    int32 trglen;
    int32 i;
    trg = createTrgmNFA(val, collation, &graph, CurrentMemoryContext);
    if (trg && ARRNELEM(trg) > 0) {
        /*
         * Successful regex processing: store NFA-like graph as
         * extra_data.  GIN API requires an array of nentries
         * Pointers, but we just put the same value in each element.
         */
        trglen = ARRNELEM(trg);
        *extra_data = (Pointer*)palloc(sizeof(Pointer) * trglen);
        for (i = 0; i < trglen; i++) {
            (*extra_data)[i] = (Pointer)graph;
        }
    } else {
        /* No result: have to do full index scan. */
        return NULL;
    }
    return trg;
}

Datum gin_extract_query_trgm(PG_FUNCTION_ARGS)
{
    text* val = (text*)PG_GETARG_TEXT_PP(0);
#else
Datum gin_extract_query_trgm(PG_FUNCTION_ARGS)
{
    text* val = (text*)PG_GETARG_TEXT_P(0);
#endif /* PG_TRGM_STAGED_UPGRADE */
    int32* nentries = (int32*)PG_GETARG_POINTER(1);
    StrategyNumber strategy = PG_GETARG_UINT16(2);

#if defined(PG_TRGM_STAGED_UPGRADE)
    Pointer** extra_data = (Pointer**)PG_GETARG_POINTER(4);

    int32* searchMode = (int32*)PG_GETARG_POINTER(6);
    Datum* entries = NULL;
    TRGM* trg;
    int32 trglen;
    trgm* ptr;
#else
    int32* searchMode = (int32*)PG_GETARG_POINTER(6);
    Datum* entries = NULL;
    TRGM* trg = NULL;
    int32 trglen;
    trgm* ptr = NULL;
#endif /* PG_TRGM_STAGED_UPGRADE */
    int32 i;

    switch (strategy) {
        case SimilarityStrategyNumber:
#if defined(PG_TRGM_STAGED_UPGRADE)
        case WORD_SIMILARITY_STRATEGY_NUMBER:
        case STRICT_WORD_SIMILARITY_STRATEGY_NUMBER:
        case EQUAL_STRATEGY_NUMBER:
            trg = GenerateTrgm(VARDATA_ANY(val), VARSIZE_ANY_EXHDR(val));
#else
            trg = generate_trgm(VARDATA(val), VARSIZE(val) - VARHDRSZ);
#endif /* PG_TRGM_STAGED_UPGRADE */
            break;
        case ILikeStrategyNumber:
#ifndef IGNORECASE
            elog(ERROR, "cannot handle ~~* with case-sensitive trigrams");
#endif
            /* FALL THRU */
        case LikeStrategyNumber:

            /*
             * For wildcard search we extract all the trigrams that every
             * potentially-matching string must include.
             */
#if defined(PG_TRGM_STAGED_UPGRADE)
            trg = GenerateWildcardTrgm(VARDATA_ANY(val), VARSIZE_ANY_EXHDR(val));
            break;
        case REG_EXP_I_CASE_STRATEGY_NUMBER:
#ifndef IGNORECASE
            elog(ERROR, "cannot handle ~* with case-sensitive trigrams");
#endif
            /* FALL THRU */
        case REG_EXP_STRATEGY_NUMBER:
            trg = GinExtractRegex(val, PG_GET_COLLATION(), extra_data);
            if (trg == NULL) {
                *nentries = 0;
                *searchMode = GIN_SEARCH_MODE_ALL;
                PG_RETURN_POINTER(entries);
            }
#else
            trg = generate_wildcard_trgm(VARDATA(val), VARSIZE(val) - VARHDRSZ);
#endif /* PG_TRGM_STAGED_UPGRADE */
            break;
        default:
            elog(ERROR, "unrecognized strategy number: %d", strategy);
            trg = NULL; /* keep compiler quiet */
            break;
    }

    trglen = ARRNELEM(trg);
    *nentries = trglen;

    if (trglen > 0) {
        entries = (Datum*)palloc(sizeof(Datum) * trglen);
        ptr = GETARR(trg);
        for (i = 0; i < trglen; i++) {
            int32 item = trgm2int(ptr);

            entries[i] = Int32GetDatum(item);
            ptr++;
        }
    }

    /*
     * If no trigram was extracted then we have to scan all the index.
     */
    if (trglen == 0)
        *searchMode = GIN_SEARCH_MODE_ALL;

    PG_RETURN_POINTER(entries);
}

#if defined(PG_TRGM_STAGED_UPGRADE)
template <typename Value>
static int32 CountTrigramMatches(const Value* check, int32 nkeys)
{
    int32 matches = 0;
    for (int32 i = 0; i < nkeys; i++) {
        if (check[i] != GIN_FALSE) {
            matches++;
        }
    }
    return matches;
}

template <typename Value>
static bool AllTrigramsPresent(const Value* check, int32 nkeys)
{
    for (int32 i = 0; i < nkeys; i++) {
        if (check[i] == GIN_FALSE) {
            return false;
        }
    }
    return true;
}

static bool GinTernaryGraphMatches(const GinTernaryValue* check, int32 nkeys, TrgmPackedGraph* graph)
{
    bool* boolcheck = (bool*)palloc(sizeof(bool) * nkeys);
    for (int32 i = 0; i < nkeys; i++) {
        boolcheck[i] = (check[i] != GIN_FALSE);
    }
    bool result = TrigramsMatchGraph(graph, boolcheck);
    pfree(boolcheck);
    return result;
}

#endif /* PG_TRGM_STAGED_UPGRADE */
Datum gin_trgm_consistent(PG_FUNCTION_ARGS)
{
    bool* check = (bool*)PG_GETARG_POINTER(0);
    StrategyNumber strategy = PG_GETARG_UINT16(1);

    int32 nkeys = PG_GETARG_INT32(3);
#if defined(PG_TRGM_STAGED_UPGRADE)
    Pointer* extra_data = (Pointer*)PG_GETARG_POINTER(4);
    bool* recheck = (bool*)PG_GETARG_POINTER(5);
    bool res;
    int32 ntrue;
    double nlimit;
#else

    bool* recheck = (bool*)PG_GETARG_POINTER(5);
    bool res = false;
    int32 i, ntrue;
#endif /* PG_TRGM_STAGED_UPGRADE */

    /* All cases served by this function are inexact */
    *recheck = true;

    switch (strategy) {
        case SimilarityStrategyNumber:
#if defined(PG_TRGM_STAGED_UPGRADE)
        case WORD_SIMILARITY_STRATEGY_NUMBER:
        case STRICT_WORD_SIMILARITY_STRATEGY_NUMBER:
            nlimit = index_strategy_get_limit(strategy);

            /* Count the matches */
            ntrue = CountTrigramMatches(check, nkeys);

            /*--------------------
             * If DIVUNION is defined then similarity formula is:
             * c / (len1 + len2 - c)
             * where c is number of common trigrams and it stands as ntrue in
             * this code.  Here we don't know value of len2 but we can assume
             * that c (ntrue) is a lower bound of len2, so upper bound of
             * similarity is:
             * c / (len1 + c - c)  => c / len1
             * If DIVUNION is not defined then similarity formula is:
             * c / max(len1, len2)
             * And again, c (ntrue) is a lower bound of len2, but c <= len1
             * just by definition and, consequently, upper bound of
             * similarity is just c / len1.
             * So, independently on DIVUNION the upper bound formula is the same.
             */
            res = (nkeys == 0) ? false : (((((float4)ntrue) / ((float4)nkeys))) >= nlimit);
#else
            /* Count the matches */
            ntrue = 0;
            for (i = 0; i < nkeys; i++) {
                if (check[i])
                    ntrue++;
            }
#ifdef DIVUNION
            res = (nkeys == ntrue) ? true
                                   : ((((((float4)ntrue) / ((float4)(nkeys - ntrue)))) >= trgm_limit) ? true : false);
#else
            res = (nkeys == 0) ? false : ((((((float4)ntrue) / ((float4)nkeys))) >= trgm_limit) ? true : false);
#endif
#endif /* PG_TRGM_STAGED_UPGRADE */
            break;
        case ILikeStrategyNumber:
#ifndef IGNORECASE
            elog(ERROR, "cannot handle ~~* with case-sensitive trigrams");
#endif
            /* FALL THRU */
        case LikeStrategyNumber:
#if defined(PG_TRGM_STAGED_UPGRADE)
        case EQUAL_STRATEGY_NUMBER:
            /* Check if all extracted trigrams are presented. */
            res = AllTrigramsPresent(check, nkeys);
            break;
        case REG_EXP_I_CASE_STRATEGY_NUMBER:
#ifndef IGNORECASE
            elog(ERROR, "cannot handle ~* with case-sensitive trigrams");
#endif
            /* FALL THRU */
        case REG_EXP_STRATEGY_NUMBER:
            if (nkeys < 1) {
                /* Regex processing gave no result: do full index scan */
                res = true;
            } else {
                res = TrigramsMatchGraph((TrgmPackedGraph*)extra_data[0], check);
#else
            /* Check if all extracted trigrams are presented. */
            res = true;
            for (i = 0; i < nkeys; i++) {
                if (!check[i]) {
                    res = false;
                    break;
                }
#endif /* PG_TRGM_STAGED_UPGRADE */
            }
            break;
        default:
            elog(ERROR, "unrecognized strategy number: %d", strategy);
            res = false; /* keep compiler quiet */
            break;
    }

    PG_RETURN_BOOL(res);
}
#if defined(PG_TRGM_STAGED_UPGRADE)

/*
 * In all cases, GIN_TRUE is at least as favorable to inclusion as
 * GIN_MAYBE. If no better option is available, simply treat
 * GIN_MAYBE as if it were GIN_TRUE and apply the same test as the binary
 * consistent function.
 */
Datum gin_trgm_triconsistent(PG_FUNCTION_ARGS)
{
    GinTernaryValue* check = (GinTernaryValue*)PG_GETARG_POINTER(0);
    StrategyNumber strategy = PG_GETARG_UINT16(1);

    int32 nkeys = PG_GETARG_INT32(3);
    Pointer* extra_data = (Pointer*)PG_GETARG_POINTER(4);
    GinTernaryValue res = GIN_MAYBE;
    int32 ntrue;
    double nlimit;

    switch (strategy) {
        case SimilarityStrategyNumber:
        case WORD_SIMILARITY_STRATEGY_NUMBER:
        case STRICT_WORD_SIMILARITY_STRATEGY_NUMBER:
            nlimit = index_strategy_get_limit(strategy);

            /* Count the matches */
            ntrue = CountTrigramMatches(check, nkeys);

            /*
             * See comment in gin_trgm_consistent() about * upper bound
             * formula
             */
            res = (nkeys == 0) ? GIN_FALSE : (((((float4)ntrue) / ((float4)nkeys)) >= nlimit) ? GIN_MAYBE : GIN_FALSE);
            break;
        case ILikeStrategyNumber:
#ifndef IGNORECASE
            elog(ERROR, "cannot handle ~~* with case-sensitive trigrams");
#endif
            /* FALL THRU */
        case LikeStrategyNumber:
        case EQUAL_STRATEGY_NUMBER:
            /* Check if all extracted trigrams are presented. */
            res = AllTrigramsPresent(check, nkeys) ? GIN_MAYBE : GIN_FALSE;
            break;
        case REG_EXP_I_CASE_STRATEGY_NUMBER:
#ifndef IGNORECASE
            elog(ERROR, "cannot handle ~* with case-sensitive trigrams");
#endif
            /* FALL THRU */
        case REG_EXP_STRATEGY_NUMBER:
            if (nkeys < 1) {
                /* Regex processing gave no result: do full index scan */
                res = GIN_MAYBE;
            } else {
                /*
                 * As trigramsMatchGraph implements a monotonic boolean
                 * function, promoting all GIN_MAYBE keys to GIN_TRUE will
                 * give a conservative result.
                 */
                if (!GinTernaryGraphMatches(check, nkeys, (TrgmPackedGraph*)extra_data[0])) {
                    res = GIN_FALSE;
                }
            }
            break;
        default:
            elog(ERROR, "unrecognized strategy number: %d", strategy);
            res = GIN_FALSE; /* keep compiler quiet */
            break;
    }

    /* All cases served by this function are inexact */
    Assert(res != GIN_TRUE);
    PG_RETURN_GIN_TERNARY_VALUE(res);
}
#endif /* PG_TRGM_STAGED_UPGRADE */
