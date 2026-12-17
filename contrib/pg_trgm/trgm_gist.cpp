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
 * contrib/pg_trgm/trgm_gist.c
 */
#include "postgres.h"
#include "knl/knl_variable.h"
#if defined(PG_TRGM_STAGED_UPGRADE)
#include "trgm_opengauss.h"

#include "access/reloptions.h"
#include "access/skey.h"
#include "fmgr.h"
#include "port/pg_bitutils.h"
#include "trgm.h"

/* openGauss has no per-column opclass options: preserve the 1.0 on-disk
 * signature length. All existing and new indexes use 12-byte signatures. */
static inline int TrigramSignatureLength(void)
{
    return SIGLEN_DEFAULT;
}

typedef struct {
    /* most recent inputs to gtrgm_consistent */
    StrategyNumber strategy;
    text* query;
    /* extracted trigrams for query */
    TRGM* trigrams;
    /* if a regex operator, the extracted graph */
    TrgmPackedGraph* graph;

    /*
     * The "query" and "trigrams" are stored in the same palloc block as this
     * cache struct, at MAXALIGN'ed offsets.  The graph however isn't.
     */
} GtrgmConsistentCache;
#else
#include "port/pg_bitutils.h"

#include "trgm.h"

#include "access/skey.h"

PG_FUNCTION_INFO_V1(gtrgm_in);
extern "C" Datum gtrgm_in(PG_FUNCTION_ARGS);

PG_FUNCTION_INFO_V1(gtrgm_out);
extern "C" Datum gtrgm_out(PG_FUNCTION_ARGS);

PG_FUNCTION_INFO_V1(gtrgm_compress);
extern "C" Datum gtrgm_compress(PG_FUNCTION_ARGS);

PG_FUNCTION_INFO_V1(gtrgm_decompress);
extern "C" Datum gtrgm_decompress(PG_FUNCTION_ARGS);

PG_FUNCTION_INFO_V1(gtrgm_consistent);
extern "C" Datum gtrgm_consistent(PG_FUNCTION_ARGS);

PG_FUNCTION_INFO_V1(gtrgm_distance);
extern "C" Datum gtrgm_distance(PG_FUNCTION_ARGS);

PG_FUNCTION_INFO_V1(gtrgm_union);
extern "C" Datum gtrgm_union(PG_FUNCTION_ARGS);

PG_FUNCTION_INFO_V1(gtrgm_same);
extern "C" Datum gtrgm_same(PG_FUNCTION_ARGS);

PG_FUNCTION_INFO_V1(gtrgm_penalty);
extern "C" Datum gtrgm_penalty(PG_FUNCTION_ARGS);

PG_FUNCTION_INFO_V1(gtrgm_picksplit);
extern "C" Datum gtrgm_picksplit(PG_FUNCTION_ARGS);
#endif /* PG_TRGM_STAGED_UPGRADE */

#define GETENTRY(vec, pos) ((TRGM*)DatumGetPointer((vec)->vector[(pos)].key))

#if defined(PG_TRGM_STAGED_UPGRADE)
extern "C" Datum gtrgm_in(PG_FUNCTION_ARGS);
PG_FUNCTION_INFO_V1(gtrgm_in);
extern "C" Datum gtrgm_out(PG_FUNCTION_ARGS);
PG_FUNCTION_INFO_V1(gtrgm_out);
extern "C" Datum gtrgm_compress(PG_FUNCTION_ARGS);
PG_FUNCTION_INFO_V1(gtrgm_compress);
extern "C" Datum gtrgm_decompress(PG_FUNCTION_ARGS);
PG_FUNCTION_INFO_V1(gtrgm_decompress);
extern "C" Datum gtrgm_consistent(PG_FUNCTION_ARGS);
PG_FUNCTION_INFO_V1(gtrgm_consistent);
extern "C" Datum gtrgm_distance(PG_FUNCTION_ARGS);
PG_FUNCTION_INFO_V1(gtrgm_distance);
extern "C" Datum gtrgm_union(PG_FUNCTION_ARGS);
PG_FUNCTION_INFO_V1(gtrgm_union);
extern "C" Datum gtrgm_same(PG_FUNCTION_ARGS);
PG_FUNCTION_INFO_V1(gtrgm_same);
extern "C" Datum gtrgm_penalty(PG_FUNCTION_ARGS);
PG_FUNCTION_INFO_V1(gtrgm_penalty);
extern "C" Datum gtrgm_picksplit(PG_FUNCTION_ARGS);
PG_FUNCTION_INFO_V1(gtrgm_picksplit);

Datum gtrgm_in(PG_FUNCTION_ARGS)
{
    ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED), errmsg("cannot accept a value of type %s", "gtrgm")));

    PG_RETURN_VOID(); /* keep compiler quiet */
#else
Datum gtrgm_in(PG_FUNCTION_ARGS)
{
    elog(ERROR, "not implemented");
    PG_RETURN_DATUM(0);
#endif /* PG_TRGM_STAGED_UPGRADE */
}

Datum gtrgm_out(PG_FUNCTION_ARGS)
{
#if defined(PG_TRGM_STAGED_UPGRADE)
    ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED), errmsg("cannot display a value of type %s", "gtrgm")));

    PG_RETURN_VOID(); /* keep compiler quiet */
}

static TRGM* GtrgmAlloc(bool isalltrue, int siglen, BITVECP sign)
{
    int flag = SIGNKEY | (isalltrue ? ALLISTRUE : 0);
    int size = CALCGTSIZE(flag, siglen);
    TRGM* res = (TRGM*)palloc(size);

    SET_VARSIZE(res, size);
    res->flag = flag;

    if (!isalltrue) {
        if (sign) {
            TrgmCopyMemory(GETSIGN(res), sign, siglen);
        } else {
            TrgmSetMemory(GETSIGN(res), 0, siglen);
        }
    }

    return res;
}

static void Makesign(BITVECP sign, TRGM* a, int siglen)
{
    int32 k;
    int32 len = ARRNELEM(a);
    trgm* ptr = GETARR(a);
    int32 tmp = 0;

    MemSet(sign, 0, siglen);
    SETBIT(sign, SignatureBitCount(siglen)); /* set last unused bit */
    for (k = 0; k < len; k++) {
        CPTRGM(((char*)&tmp), ptr + k);
        HashSignature(sign, tmp, siglen);
#else
    elog(ERROR, "not implemented");
    PG_RETURN_DATUM(0);
}

static void makesign(BITVECP sign, TRGM* a)
{
    int4 k, len = ARRNELEM(a);
    trgm* ptr = GETARR(a);
    int4 tmp = 0;
    errno_t rc;

    rc = memset_s((void*)sign, sizeof(BITVEC), 0, sizeof(BITVEC));
    securec_check_ss_c(rc, "\0", "\0");
    SETBIT(sign, SIGLENBIT); /* set last unused bit */
    for (k = 0; k < len; k++) {
        CPTRGM(((char*)&tmp), ptr + k);
        HASH(sign, tmp);
#endif /* PG_TRGM_STAGED_UPGRADE */
    }
}

Datum gtrgm_compress(PG_FUNCTION_ARGS)
{
    GISTENTRY* entry = (GISTENTRY*)PG_GETARG_POINTER(0);
#if defined(PG_TRGM_STAGED_UPGRADE)
    int siglen = TrigramSignatureLength();
#endif /* PG_TRGM_STAGED_UPGRADE */
    GISTENTRY* retval = entry;

    if (entry->leafkey) { /* trgm */
#if defined(PG_TRGM_STAGED_UPGRADE)
        TRGM* res;
        text* val = DatumGetTextPP(entry->key);

        res = GenerateTrgm(VARDATA_ANY(val), VARSIZE_ANY_EXHDR(val));
        retval = (GISTENTRY*)palloc(sizeof(GISTENTRY));
        gistentryinit(*retval, PointerGetDatum(res), entry->rel, entry->page, entry->offset, false);
    } else if (ISSIGNKEY(DatumGetPointer(entry->key)) && !ISALLTRUE(DatumGetPointer(entry->key))) {
        int32 i;
        TRGM* res;
        BITVECP sign = GETSIGN(DatumGetPointer(entry->key));

        for (i = 0; i < siglen; i++) {
#else
        TRGM* res = NULL;
        text* val = DatumGetTextP(entry->key);

        res = generate_trgm(VARDATA(val), VARSIZE(val) - VARHDRSZ);
        retval = (GISTENTRY*)palloc(sizeof(GISTENTRY));
        gistentryinit(*retval, PointerGetDatum(res), entry->rel, entry->page, entry->offset, FALSE);
    } else if (ISSIGNKEY(DatumGetPointer(entry->key)) && !ISALLTRUE(DatumGetPointer(entry->key))) {
        int4 i, len;
        TRGM* res = NULL;
        BITVECP sign = GETSIGN(DatumGetPointer(entry->key));

        LOOPBYTE
        {
#endif /* PG_TRGM_STAGED_UPGRADE */
            if ((sign[i] & 0xff) != 0xff)
                PG_RETURN_POINTER(retval);
        }

#if defined(PG_TRGM_STAGED_UPGRADE)
        res = GtrgmAlloc(true, siglen, sign);
        retval = (GISTENTRY*)palloc(sizeof(GISTENTRY));
        gistentryinit(*retval, PointerGetDatum(res), entry->rel, entry->page, entry->offset, false);
#else
        len = CALCGTSIZE(SIGNKEY | ALLISTRUE, 0);
        res = (TRGM*)palloc(len);
        SET_VARSIZE(res, len);
        res->flag = SIGNKEY | ALLISTRUE;

        retval = (GISTENTRY*)palloc(sizeof(GISTENTRY));
        gistentryinit(*retval, PointerGetDatum(res), entry->rel, entry->page, entry->offset, FALSE);
#endif /* PG_TRGM_STAGED_UPGRADE */
    }
    PG_RETURN_POINTER(retval);
}

Datum gtrgm_decompress(PG_FUNCTION_ARGS)
{
    GISTENTRY* entry = (GISTENTRY*)PG_GETARG_POINTER(0);
#if defined(PG_TRGM_STAGED_UPGRADE)
    GISTENTRY* retval;
    text* key;

    key = DatumGetTextPP(entry->key);
#else
    GISTENTRY* retval = NULL;
    text* key = NULL;

    key = DatumGetTextP(entry->key);

#endif /* PG_TRGM_STAGED_UPGRADE */
    if (key != (text*)DatumGetPointer(entry->key)) {
        /* need to pass back the decompressed item */
        retval = (GISTENTRY*)palloc(sizeof(GISTENTRY));
        gistentryinit(*retval, PointerGetDatum(key), entry->rel, entry->page, entry->offset, entry->leafkey);
        PG_RETURN_POINTER(retval);
    } else {
        /* we can return the entry as-is */
        PG_RETURN_POINTER(entry);
    }
}

#if defined(PG_TRGM_STAGED_UPGRADE)
static int32 cnt_sml_sign_common(TRGM* qtrg, BITVECP sign, int siglen)
{
    int32 count = 0;
    int32 k;
    int32 len = ARRNELEM(qtrg);
    trgm* ptr = GETARR(qtrg);
    int32 tmp = 0;
#else
static int4 cnt_sml_sign_common(TRGM* qtrg, BITVECP sign)
{
    int4 count = 0;
    int4 k, len = ARRNELEM(qtrg);
    trgm* ptr = GETARR(qtrg);
    int4 tmp = 0;
#endif /* PG_TRGM_STAGED_UPGRADE */

    for (k = 0; k < len; k++) {
        CPTRGM(((char*)&tmp), ptr + k);
#if defined(PG_TRGM_STAGED_UPGRADE)
        count += GETBIT(sign, SignatureHashValue(tmp, siglen));
#else
        count += GETBIT(sign, HASHVAL(tmp));
#endif /* PG_TRGM_STAGED_UPGRADE */
    }

    return count;
}

Datum gtrgm_consistent(PG_FUNCTION_ARGS)
{
    GISTENTRY* entry = (GISTENTRY*)PG_GETARG_POINTER(0);
    text* query = PG_GETARG_TEXT_P(1);
    StrategyNumber strategy = (StrategyNumber)PG_GETARG_UINT16(2);

    bool* recheck = (bool*)PG_GETARG_POINTER(4);
#if defined(PG_TRGM_STAGED_UPGRADE)
    int siglen = TrigramSignatureLength();
    TRGM* key = (TRGM*)DatumGetPointer(entry->key);
    TRGM* qtrg;
    bool res;
    Size querysize = VARSIZE(query);
    GtrgmConsistentCache* cache;
    double nlimit;

    /*
     * We keep the extracted trigrams in cache, because trigram extraction is
     * relatively CPU-expensive.  When trying to reuse a cached value, check
     * strategy number not just query itself, because trigram extraction
     * depends on strategy.
     *
     * The cached structure is a single palloc chunk containing the
     * gtrgm_consistent_cache header, then the input query (4-byte length
     * word, uncompressed, starting at a MAXALIGN boundary), then the TRGM
     * value (also starting at a MAXALIGN boundary).  However we don't try to
     * include the regex graph (if any) in that struct.  (XXX currently, this
     * approach can leak regex graphs across index rescans.  Not clear if
     * that's worth fixing.)
     */
    cache = (GtrgmConsistentCache*)fcinfo->flinfo->fn_extra;
    if (cache == NULL || cache->strategy != strategy || VARSIZE(cache->query) != querysize ||
        memcmp((char*)cache->query, (char*)query, querysize) != 0) {
        GtrgmConsistentCache* newcache;
        TrgmPackedGraph* graph = NULL;
        Size qtrgsize;
#else
    TRGM* key = (TRGM*)DatumGetPointer(entry->key);
    TRGM* qtrg = NULL;
    bool res = false;
    Size querysize = VARSIZE(query);
    char *cache = (char*)fcinfo->flinfo->fn_extra, *cachedQuery = cache + MAXALIGN(sizeof(StrategyNumber));

    /*
     * Store both the strategy number and extracted trigrams in cache, because
     * trigram extraction is relatively CPU-expensive.	We must include
     * strategy number because trigram extraction depends on strategy.
     *
     * The cached structure contains the strategy number, then the input query
     * (starting at a MAXALIGN boundary), then the TRGM value (also starting
     * at a MAXALIGN boundary).
     */
    if (cache == NULL || strategy != *((StrategyNumber*)cache) || VARSIZE(cachedQuery) != querysize ||
        memcmp(cachedQuery, query, querysize) != 0) {
        char* newcache = NULL;
#endif /* PG_TRGM_STAGED_UPGRADE */

        switch (strategy) {
            case SimilarityStrategyNumber:
#if defined(PG_TRGM_STAGED_UPGRADE)
            case WORD_SIMILARITY_STRATEGY_NUMBER:
            case STRICT_WORD_SIMILARITY_STRATEGY_NUMBER:
            case EQUAL_STRATEGY_NUMBER:
                qtrg = GenerateTrgm(VARDATA(query), querysize - VARHDRSZ);
#else
                qtrg = generate_trgm(VARDATA(query), querysize - VARHDRSZ);
#endif /* PG_TRGM_STAGED_UPGRADE */
                break;
            case ILikeStrategyNumber:
#ifndef IGNORECASE
                elog(ERROR, "cannot handle ~~* with case-sensitive trigrams");
#endif
                /* FALL THRU */
            case LikeStrategyNumber:
#if defined(PG_TRGM_STAGED_UPGRADE)
                qtrg = GenerateWildcardTrgm(VARDATA(query), querysize - VARHDRSZ);
                break;
            case REG_EXP_I_CASE_STRATEGY_NUMBER:
#ifndef IGNORECASE
                elog(ERROR, "cannot handle ~* with case-sensitive trigrams");
#endif
                /* FALL THRU */
            case REG_EXP_STRATEGY_NUMBER:
                qtrg = createTrgmNFA(query, PG_GET_COLLATION(), &graph, fcinfo->flinfo->fn_mcxt);
                /* just in case an empty array is returned ... */
                if (qtrg && ARRNELEM(qtrg) <= 0) {
                    pfree(qtrg);
                    qtrg = NULL;
                }
#else
                qtrg = generate_wildcard_trgm(VARDATA(query), querysize - VARHDRSZ);
#endif /* PG_TRGM_STAGED_UPGRADE */
                break;
            default:
                elog(ERROR, "unrecognized strategy number: %d", strategy);
                qtrg = NULL; /* keep compiler quiet */
                break;
        }

#if defined(PG_TRGM_STAGED_UPGRADE)
        qtrgsize = qtrg ? VARSIZE(qtrg) : 0;

        newcache = (GtrgmConsistentCache*)MemoryContextAlloc(
            fcinfo->flinfo->fn_mcxt, MAXALIGN(sizeof(GtrgmConsistentCache)) + MAXALIGN(querysize) + qtrgsize);

        newcache->strategy = strategy;
        newcache->query = (text*)((char*)newcache + MAXALIGN(sizeof(GtrgmConsistentCache)));
        TrgmCopyMemory((char*)newcache->query, (char*)query, querysize);
        if (qtrg) {
            newcache->trigrams = (TRGM*)((char*)newcache->query + MAXALIGN(querysize));
            TrgmCopyMemory((char*)newcache->trigrams, (char*)qtrg, qtrgsize);
            /* release qtrg in case it was made in fn_mcxt */
            pfree(qtrg);
        } else {
            newcache->trigrams = NULL;
        }
        newcache->graph = graph;
#else
        newcache = (char*)MemoryContextAlloc(
            fcinfo->flinfo->fn_mcxt, MAXALIGN(sizeof(StrategyNumber)) + MAXALIGN(querysize) + VARSIZE(qtrg));
        cachedQuery = newcache + MAXALIGN(sizeof(StrategyNumber));

        *((StrategyNumber*)newcache) = strategy;
        memcpy(cachedQuery, query, querysize);
        memcpy(cachedQuery + MAXALIGN(querysize), qtrg, VARSIZE(qtrg));
#endif /* PG_TRGM_STAGED_UPGRADE */

        if (cache)
            pfree(cache);
#if defined(PG_TRGM_STAGED_UPGRADE)
        fcinfo->flinfo->fn_extra = (void*)newcache;
        cache = newcache;
    }

    qtrg = cache->trigrams;
#else
        fcinfo->flinfo->fn_extra = newcache;
    }

    qtrg = (TRGM*)(cachedQuery + MAXALIGN(querysize));
#endif /* PG_TRGM_STAGED_UPGRADE */

    switch (strategy) {
        case SimilarityStrategyNumber:
#if defined(PG_TRGM_STAGED_UPGRADE)
        case WORD_SIMILARITY_STRATEGY_NUMBER:
        case STRICT_WORD_SIMILARITY_STRATEGY_NUMBER:

            /*
             * Similarity search is exact. (Strict) word similarity search is
             * inexact
             */
            *recheck = (strategy != SimilarityStrategyNumber);

            nlimit = index_strategy_get_limit(strategy);
            if (GIST_LEAF(entry)) { /* all leafs contains orig trgm */
                double tmpsml = cnt_sml(qtrg, key, *recheck);

                res = (tmpsml >= nlimit);
#else
            /* Similarity search is exact */
            *recheck = false;

            if (GIST_LEAF(entry)) { /* all leafs contains orig trgm */
                float4 tmpsml = cnt_sml(key, qtrg);

                /* strange bug at freebsd 5.2.1 and gcc 3.3.3 */
                res = (*(int*)&tmpsml == *(int*)&trgm_limit || tmpsml > trgm_limit) ? true : false;
#endif /* PG_TRGM_STAGED_UPGRADE */
            } else if (ISALLTRUE(key)) { /* non-leaf contains signature */
                res = true;
            } else { /* non-leaf contains signature */
#if defined(PG_TRGM_STAGED_UPGRADE)
                int32 count = cnt_sml_sign_common(qtrg, GETSIGN(key), siglen);
                int32 len = ARRNELEM(qtrg);
#else
                int4 count = cnt_sml_sign_common(qtrg, GETSIGN(key));
                int4 len = ARRNELEM(qtrg);

#endif /* PG_TRGM_STAGED_UPGRADE */
                if (len == 0)
                    res = false;
                else
#if defined(PG_TRGM_STAGED_UPGRADE)
                    res = (((((float8)count) / ((float8)len))) >= nlimit);
#else
                    res = (((((float8)count) / ((float8)len))) >= trgm_limit) ? true : false;
#endif /* PG_TRGM_STAGED_UPGRADE */
            }
            break;
        case ILikeStrategyNumber:
#ifndef IGNORECASE
            elog(ERROR, "cannot handle ~~* with case-sensitive trigrams");
#endif
            /* FALL THRU */
        case LikeStrategyNumber:
#if defined(PG_TRGM_STAGED_UPGRADE)
        case EQUAL_STRATEGY_NUMBER:
            /* Wildcard and equal search are inexact */
#else
            /* Wildcard search is inexact */
#endif /* PG_TRGM_STAGED_UPGRADE */
            *recheck = true;

            /*
             * Check if all the extracted trigrams can be present in child
             * nodes.
             */
            if (GIST_LEAF(entry)) { /* all leafs contains orig trgm */
#if defined(PG_TRGM_STAGED_UPGRADE)
                res = TrgmContainedBy(qtrg, key);
#else
                res = trgm_contained_by(qtrg, key);
#endif /* PG_TRGM_STAGED_UPGRADE */
            } else if (ISALLTRUE(key)) { /* non-leaf contains signature */
                res = true;
            } else { /* non-leaf contains signature */
                int32 k, tmp = 0, len = ARRNELEM(qtrg);
                trgm* ptr = GETARR(qtrg);
                BITVECP sign = GETSIGN(key);

                res = true;
                for (k = 0; k < len; k++) {
                    CPTRGM(((char*)&tmp), ptr + k);
#if defined(PG_TRGM_STAGED_UPGRADE)
                    if (!GETBIT(sign, SignatureHashValue(tmp, siglen))) {
#else
                    if (!GETBIT(sign, HASHVAL(tmp))) {
#endif /* PG_TRGM_STAGED_UPGRADE */
                        res = false;
                        break;
                    }
                }
#if defined(PG_TRGM_STAGED_UPGRADE)
            }
            break;
        case REG_EXP_I_CASE_STRATEGY_NUMBER:
#ifndef IGNORECASE
            elog(ERROR, "cannot handle ~* with case-sensitive trigrams");
#endif
            /* FALL THRU */
        case REG_EXP_STRATEGY_NUMBER:
            /* Regexp search is inexact */
            *recheck = true;

            /* Check regex match as much as we can with available info */
            if (qtrg) {
                if (GIST_LEAF(entry)) { /* all leafs contains orig trgm */
                    bool* check;

                    check = TrgmPresenceMap(qtrg, key);
                    res = TrigramsMatchGraph(cache->graph, check);
                    pfree(check);
                } else if (ISALLTRUE(key)) { /* non-leaf contains signature */
                    res = true;
                } else { /* non-leaf contains signature */
                    int32 k;
                    int32 tmp = 0;
                    int32 len = ARRNELEM(qtrg);
                    trgm* ptr = GETARR(qtrg);
                    BITVECP sign = GETSIGN(key);
                    bool* check;

                    /*
                     * GETBIT() tests may give false positives, due to limited
                     * size of the sign array.  But since trigramsMatchGraph()
                     * implements a monotone boolean function, false positives
                     * in the check array can't lead to false negative answer.
                     * So we can apply trigramsMatchGraph despite uncertainty,
                     * and that usefully improves the quality of the search.
                     */
                    check = (bool*)palloc(len * sizeof(bool));
                    for (k = 0; k < len; k++) {
                        CPTRGM(((char*)&tmp), ptr + k);
                        check[k] = GETBIT(sign, SignatureHashValue(tmp, siglen));
                    }
                    res = TrigramsMatchGraph(cache->graph, check);
                    pfree(check);
                }
            } else {
                /* trigram-free query must be rechecked everywhere */
                res = true;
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

Datum gtrgm_distance(PG_FUNCTION_ARGS)
{
    GISTENTRY* entry = (GISTENTRY*)PG_GETARG_POINTER(0);
    text* query = PG_GETARG_TEXT_P(1);
    StrategyNumber strategy = (StrategyNumber)PG_GETARG_UINT16(2);

#if defined(PG_TRGM_STAGED_UPGRADE)
    bool legacyRecheck = false;
    bool* recheck = PG_NARGS() >= 5 ? (bool*)PG_GETARG_POINTER(4) : &legacyRecheck;
    int siglen = TrigramSignatureLength();
    TRGM* key = (TRGM*)DatumGetPointer(entry->key);
    TRGM* qtrg;
#else
    TRGM* key = (TRGM*)DatumGetPointer(entry->key);
    TRGM* qtrg = NULL;
#endif /* PG_TRGM_STAGED_UPGRADE */
    float8 res;
    Size querysize = VARSIZE(query);
    char* cache = (char*)fcinfo->flinfo->fn_extra;

    /*
     * Cache the generated trigrams across multiple calls with the same query.
     */
    if (cache == NULL || VARSIZE(cache) != querysize || memcmp(cache, query, querysize) != 0) {
#if defined(PG_TRGM_STAGED_UPGRADE)
        char* newcache;

        qtrg = GenerateTrgm(VARDATA(query), querysize - VARHDRSZ);
#else
        char* newcache = NULL;

        qtrg = generate_trgm(VARDATA(query), querysize - VARHDRSZ);
#endif /* PG_TRGM_STAGED_UPGRADE */

        newcache = (char*)MemoryContextAlloc(fcinfo->flinfo->fn_mcxt, MAXALIGN(querysize) + VARSIZE(qtrg));

        memcpy(newcache, query, querysize);
        memcpy(newcache + MAXALIGN(querysize), qtrg, VARSIZE(qtrg));
#if !defined(PG_TRGM_STAGED_UPGRADE)

#endif /* PG_TRGM_STAGED_UPGRADE */
        if (cache)
            pfree(cache);
        fcinfo->flinfo->fn_extra = newcache;
        cache = newcache;
    }

    qtrg = (TRGM*)(cache + MAXALIGN(querysize));

    switch (strategy) {
        case DistanceStrategyNumber:
#if defined(PG_TRGM_STAGED_UPGRADE)
        case WORD_DISTANCE_STRATEGY_NUMBER:
        case STRICT_WORD_DISTANCE_STRATEGY_NUMBER:
            /* Only plain trigram distance is exact */
            *recheck = (strategy != DistanceStrategyNumber);
            if (GIST_LEAF(entry)) { /* all leafs contains orig trgm */
                /*
                 * Prevent gcc optimizing the sml variable using volatile
                 * keyword. Otherwise res can differ from the
                 * word_similarity_dist_op() function.
                 */
                float4 volatile sml = cnt_sml(qtrg, key, *recheck);

                res = 1.0 - sml;
#else
            if (GIST_LEAF(entry)) { /* all leafs contains orig trgm */
                res = 1.0 - cnt_sml(key, qtrg);
#endif /* PG_TRGM_STAGED_UPGRADE */
            } else if (ISALLTRUE(key)) { /* all leafs contains orig trgm */
                res = 0.0;
            } else { /* non-leaf contains signature */
#if defined(PG_TRGM_STAGED_UPGRADE)
                int32 count = cnt_sml_sign_common(qtrg, GETSIGN(key), siglen);
                int32 len = ARRNELEM(qtrg);

                res = (len == 0) ? -1.0 : 1.0 - ((float8)count) / ((float8)len);
#else
                int4 count = cnt_sml_sign_common(qtrg, GETSIGN(key));
                int4 len = ARRNELEM(qtrg);

                res = (len == 0) ? -1.0 : (1.0 - (((float8)count) / ((float8)len)));
#endif /* PG_TRGM_STAGED_UPGRADE */
            }
            break;
        default:
            elog(ERROR, "unrecognized strategy number: %d", strategy);
            res = 0; /* keep compiler quiet */
            break;
    }

    PG_RETURN_FLOAT8(res);
}

#if defined(PG_TRGM_STAGED_UPGRADE)
static int32 unionkey(BITVECP sbase, TRGM* add, int siglen)
{
    int32 i;
#else
static int4 unionkey(BITVECP sbase, TRGM* add)
{
    int4 i;
#endif /* PG_TRGM_STAGED_UPGRADE */

    if (ISSIGNKEY(add)) {
        BITVECP sadd = GETSIGN(add);
#if !defined(PG_TRGM_STAGED_UPGRADE)

#endif /* PG_TRGM_STAGED_UPGRADE */
        if (ISALLTRUE(add))
            return 1;

#if defined(PG_TRGM_STAGED_UPGRADE)
        for (i = 0; i < siglen; i++) {
            sbase[i] |= sadd[i];
        }
    } else {
        trgm* ptr = GETARR(add);
        int32 tmp = 0;
#else
        LOOPBYTE
        sbase[i] |= sadd[i];
    } else {
        trgm* ptr = GETARR(add);
        int4 tmp = 0;
#endif /* PG_TRGM_STAGED_UPGRADE */

        for (i = 0; i < ARRNELEM(add); i++) {
            CPTRGM(((char*)&tmp), ptr + i);
#if defined(PG_TRGM_STAGED_UPGRADE)
            HashSignature(sbase, tmp, siglen);
#else
            HASH(sbase, tmp);
#endif /* PG_TRGM_STAGED_UPGRADE */
        }
    }
    return 0;
}

Datum gtrgm_union(PG_FUNCTION_ARGS)
{
    GistEntryVector* entryvec = (GistEntryVector*)PG_GETARG_POINTER(0);
#if defined(PG_TRGM_STAGED_UPGRADE)
    int32 len = entryvec->n;
    int* size = (int*)PG_GETARG_POINTER(1);
    int siglen = TrigramSignatureLength();
    int32 i;
    TRGM* result = GtrgmAlloc(false, siglen, NULL);
    BITVECP base = GETSIGN(result);

    for (i = 0; i < len; i++) {
        if (unionkey(base, GETENTRY(entryvec, i), siglen)) {
            result->flag = ALLISTRUE;
            SET_VARSIZE(result, CALCGTSIZE(ALLISTRUE, siglen));
#else
    int4 len = entryvec->n;
    int* size = (int*)PG_GETARG_POINTER(1);
    BITVEC base;
    int4 i;
    int4 flag = 0;
    TRGM* result = NULL;
    errno_t rc;

    rc = memset_s((void*)base, sizeof(BITVEC), 0, sizeof(BITVEC));
    securec_check_ss_c(rc, "\0", "\0");

    for (i = 0; i < len; i++) {
        if (unionkey(base, GETENTRY(entryvec, i))) {
            flag = ALLISTRUE;
#endif /* PG_TRGM_STAGED_UPGRADE */
            break;
        }
    }

#if defined(PG_TRGM_STAGED_UPGRADE)
    *size = VARSIZE(result);
#else
    flag |= SIGNKEY;
    len = CALCGTSIZE(flag, 0);
    result = (TRGM*)palloc(len);
    SET_VARSIZE(result, len);
    result->flag = flag;
    if (!ISALLTRUE(result))
        memcpy((void*)GETSIGN(result), (void*)base, sizeof(BITVEC));
    *size = len;
#endif /* PG_TRGM_STAGED_UPGRADE */

    PG_RETURN_POINTER(result);
}

Datum gtrgm_same(PG_FUNCTION_ARGS)
{
    TRGM* a = (TRGM*)PG_GETARG_POINTER(0);
    TRGM* b = (TRGM*)PG_GETARG_POINTER(1);
    bool* result = (bool*)PG_GETARG_POINTER(2);
#if defined(PG_TRGM_STAGED_UPGRADE)
    int siglen = TrigramSignatureLength();
#else

#endif /* PG_TRGM_STAGED_UPGRADE */
    if (ISSIGNKEY(a)) { /* then b also ISSIGNKEY */
        if (ISALLTRUE(a) && ISALLTRUE(b))
            *result = true;
        else if (ISALLTRUE(a))
            *result = false;
        else if (ISALLTRUE(b))
            *result = false;
        else {
#if defined(PG_TRGM_STAGED_UPGRADE)
            int32 i;
#else
            int4 i;
#endif /* PG_TRGM_STAGED_UPGRADE */
            BITVECP sa = GETSIGN(a), sb = GETSIGN(b);

            *result = true;
#if defined(PG_TRGM_STAGED_UPGRADE)
            for (i = 0; i < siglen; i++) {
#else
            LOOPBYTE
            {
#endif /* PG_TRGM_STAGED_UPGRADE */
                if (sa[i] != sb[i]) {
                    *result = false;
                    break;
                }
            }
        }
    } else { /* a and b ISARRKEY */
#if defined(PG_TRGM_STAGED_UPGRADE)
        int32 lena = ARRNELEM(a);
        int32 lenb = ARRNELEM(b);
#else
        int4 lena = ARRNELEM(a), lenb = ARRNELEM(b);

#endif /* PG_TRGM_STAGED_UPGRADE */
        if (lena != lenb)
            *result = false;
        else {
            trgm *ptra = GETARR(a), *ptrb = GETARR(b);
#if defined(PG_TRGM_STAGED_UPGRADE)
            int32 i;
#else
            int4 i;
#endif /* PG_TRGM_STAGED_UPGRADE */

            *result = true;
            for (i = 0; i < lena; i++)
                if (CMPTRGM(ptra + i, ptrb + i)) {
                    *result = false;
                    break;
                }
        }
    }

    PG_RETURN_POINTER(result);
}

#if defined(PG_TRGM_STAGED_UPGRADE)
static int32 sizebitvec(BITVECP sign, int siglen)
{
    return pg_popcount(sign, siglen);
}

static int Hemdistsign(BITVECP a, BITVECP b, int siglen)
#else
static int4 sizebitvec(BITVECP sign)
{
    return pg_popcount(sign, SIGLEN);
}

static int hemdistsign(BITVECP a, BITVECP b)
#endif /* PG_TRGM_STAGED_UPGRADE */
{
    int i, diff, dist = 0;

#if defined(PG_TRGM_STAGED_UPGRADE)
    for (i = 0; i < siglen; i++) {
        diff = (unsigned char)(a[i] ^ b[i]);
        /* Using the popcount functions here isn't likely to win */
#else
    LOOPBYTE
    {
        diff = (unsigned char)(a[i] ^ b[i]);
		/* Using the popcount functions here isn't likely to win */
#endif /* PG_TRGM_STAGED_UPGRADE */
        dist += pg_number_of_ones[diff];
    }
    return dist;
}

#if defined(PG_TRGM_STAGED_UPGRADE)
static int Hemdist(TRGM* a, TRGM* b, int siglen)
#else
static int hemdist(TRGM* a, TRGM* b)
#endif /* PG_TRGM_STAGED_UPGRADE */
{
    if (ISALLTRUE(a)) {
        if (ISALLTRUE(b))
            return 0;
        else
#if defined(PG_TRGM_STAGED_UPGRADE)
            return SignatureBitCount(siglen) - sizebitvec(GETSIGN(b), siglen);
    } else if (ISALLTRUE(b))
        return SignatureBitCount(siglen) - sizebitvec(GETSIGN(a), siglen);

    return Hemdistsign(GETSIGN(a), GETSIGN(b), siglen);
#else
            return SIGLENBIT - sizebitvec(GETSIGN(b));
    } else if (ISALLTRUE(b))
        return SIGLENBIT - sizebitvec(GETSIGN(a));

    return hemdistsign(GETSIGN(a), GETSIGN(b));
#endif /* PG_TRGM_STAGED_UPGRADE */
}

Datum gtrgm_penalty(PG_FUNCTION_ARGS)
{
    GISTENTRY* origentry = (GISTENTRY*)PG_GETARG_POINTER(0); /* always ISSIGNKEY */
    GISTENTRY* newentry = (GISTENTRY*)PG_GETARG_POINTER(1);
    float* penalty = (float*)PG_GETARG_POINTER(2);
#if defined(PG_TRGM_STAGED_UPGRADE)
    int siglen = TrigramSignatureLength();
#endif /* PG_TRGM_STAGED_UPGRADE */
    TRGM* origval = (TRGM*)DatumGetPointer(origentry->key);
    TRGM* newval = (TRGM*)DatumGetPointer(newentry->key);
    BITVECP orig = GETSIGN(origval);

    *penalty = 0.0;

    if (ISARRKEY(newval)) {
        char* cache = (char*)fcinfo->flinfo->fn_extra;
#if defined(PG_TRGM_STAGED_UPGRADE)
        TRGM* cachedVal = (TRGM*)(cache + MAXALIGN(siglen));
#else
        TRGM* cachedVal = (TRGM*)(cache + MAXALIGN(sizeof(BITVEC)));
#endif /* PG_TRGM_STAGED_UPGRADE */
        Size newvalsize = VARSIZE(newval);
        BITVECP sign;

        /*
         * Cache the sign data across multiple calls with the same newval.
         */
        if (cache == NULL || VARSIZE(cachedVal) != newvalsize || memcmp(cachedVal, newval, newvalsize) != 0) {
#if defined(PG_TRGM_STAGED_UPGRADE)
            char* newcache;

            newcache = (char*)MemoryContextAlloc(fcinfo->flinfo->fn_mcxt, MAXALIGN(siglen) + newvalsize);

            Makesign((BITVECP)newcache, newval, siglen);

            cachedVal = (TRGM*)(newcache + MAXALIGN(siglen));
            memcpy(cachedVal, newval, newvalsize);
#else
            char* newcache = NULL;

            newcache = (char*)MemoryContextAlloc(fcinfo->flinfo->fn_mcxt, MAXALIGN(sizeof(BITVEC)) + newvalsize);

            makesign((BITVECP)newcache, newval);

            cachedVal = (TRGM*)(newcache + MAXALIGN(sizeof(BITVEC)));
            memcpy(cachedVal, newval, newvalsize);

#endif /* PG_TRGM_STAGED_UPGRADE */
            if (cache)
                pfree(cache);
            fcinfo->flinfo->fn_extra = newcache;
            cache = newcache;
        }

        sign = (BITVECP)cache;
#if defined(PG_TRGM_STAGED_UPGRADE)
        if (ISALLTRUE(origval))
            *penalty = ((float)(SignatureBitCount(siglen) - sizebitvec(sign, siglen))) /
                       (float)(SignatureBitCount(siglen) + 1);
        else
            *penalty = Hemdistsign(sign, orig, siglen);
    } else
        *penalty = Hemdist(origval, newval, siglen);
#else

        if (ISALLTRUE(origval))
            *penalty = ((float)(SIGLENBIT - sizebitvec(sign))) / (float)(SIGLENBIT + 1);
        else
            *penalty = hemdistsign(sign, orig);
    } else
        *penalty = hemdist(origval, newval);
#endif /* PG_TRGM_STAGED_UPGRADE */
    PG_RETURN_POINTER(penalty);
}

typedef struct {
    bool allistrue;
#if defined(PG_TRGM_STAGED_UPGRADE)
    BITVECP sign;
} CACHESIGN;

static void Fillcache(CACHESIGN* item, TRGM* key, BITVECP sign, int siglen)
{
    item->allistrue = false;
    item->sign = sign;
    if (ISARRKEY(key))
        Makesign(item->sign, key, siglen);
#else
    BITVEC sign;
} CACHESIGN;

static void fillcache(CACHESIGN* item, TRGM* key)
{
    item->allistrue = false;
    if (ISARRKEY(key))
        makesign(item->sign, key);
#endif /* PG_TRGM_STAGED_UPGRADE */
    else if (ISALLTRUE(key))
        item->allistrue = true;
    else
#if defined(PG_TRGM_STAGED_UPGRADE)
        TrgmCopyMemory(item->sign, GETSIGN(key), siglen);
#else
        memcpy((void*)item->sign, (void*)GETSIGN(key), sizeof(BITVEC));
#endif /* PG_TRGM_STAGED_UPGRADE */
}

#define WISH_F(a, b, c) (double)(-(double)(((a) - (b)) * ((a) - (b)) * ((a) - (b))) * (c))
typedef struct {
    OffsetNumber pos;
#if defined(PG_TRGM_STAGED_UPGRADE)
    int32 cost;
} SPLITCOST;

static int Comparecost(const void* a, const void* b)
#else
    int4 cost;
} SPLITCOST;

static int comparecost(const void* a, const void* b)
#endif /* PG_TRGM_STAGED_UPGRADE */
{
    if (((const SPLITCOST*)a)->cost == ((const SPLITCOST*)b)->cost)
        return 0;
    else
        return (((const SPLITCOST*)a)->cost > ((const SPLITCOST*)b)->cost) ? 1 : -1;
}

#if defined(PG_TRGM_STAGED_UPGRADE)
static int Hemdistcache(CACHESIGN* a, CACHESIGN* b, int siglen)
#else
static int hemdistcache(CACHESIGN* a, CACHESIGN* b)
#endif /* PG_TRGM_STAGED_UPGRADE */
{
    if (a->allistrue) {
        if (b->allistrue)
            return 0;
        else
#if defined(PG_TRGM_STAGED_UPGRADE)
            return SignatureBitCount(siglen) - sizebitvec(b->sign, siglen);
    } else if (b->allistrue)
        return SignatureBitCount(siglen) - sizebitvec(a->sign, siglen);

    return Hemdistsign(a->sign, b->sign, siglen);
#else
            return SIGLENBIT - sizebitvec(b->sign);
    } else if (b->allistrue)
        return SIGLENBIT - sizebitvec(a->sign);

    return hemdistsign(a->sign, b->sign);
#endif /* PG_TRGM_STAGED_UPGRADE */
}

Datum gtrgm_picksplit(PG_FUNCTION_ARGS)
{
    GistEntryVector* entryvec = (GistEntryVector*)PG_GETARG_POINTER(0);
#if defined(PG_TRGM_STAGED_UPGRADE)
    OffsetNumber maxoff = entryvec->n - 1;
    GIST_SPLITVEC* v = (GIST_SPLITVEC*)PG_GETARG_POINTER(1);
    int siglen = TrigramSignatureLength();
    OffsetNumber k, j;
    TRGM* datumL;
    TRGM* datumR;
    BITVECP unionL;
    BITVECP unionR;
    int32 size_alpha;
    int32 size_beta;
    int32 size_waste;
    int32 waste = -1;
    int32 nbytes;
    OffsetNumber seed_1 = 0, seed_2 = 0;
    OffsetNumber* left;
    OffsetNumber* right;
    BITVECP ptr;
    int i;
    CACHESIGN* cache;
    char* cacheSign;
    SPLITCOST* costvector;

    /* cache the sign data for each existing item */
    cache = (CACHESIGN*)palloc(sizeof(CACHESIGN) * (maxoff + 1));
    cacheSign = (char*)palloc(siglen * (maxoff + 1));

    for (k = FirstOffsetNumber; k <= maxoff; k = OffsetNumberNext(k))
        Fillcache(&cache[k], GETENTRY(entryvec, k), &cacheSign[siglen * k], siglen);
#else
    OffsetNumber maxoff = entryvec->n - 2;
    GIST_SPLITVEC* v = (GIST_SPLITVEC*)PG_GETARG_POINTER(1);
    OffsetNumber k, j;
    TRGM *datum_l = NULL;
    TRGM *datum_r = NULL;
    BITVECP union_l = NULL;
    BITVECP union_r = NULL;
    int4 size_alpha, size_beta;
    int4 size_waste, waste = -1;
    int4 nbytes;
    OffsetNumber seed_1 = 0, seed_2 = 0;
    OffsetNumber *left = NULL;
    OffsetNumber *right = NULL;
    BITVECP ptr = NULL;
    int i;
    CACHESIGN* cache = NULL;
    SPLITCOST* costvector = NULL;
    errno_t rc;

    /* cache the sign data for each existing item */
    cache = (CACHESIGN*)palloc(sizeof(CACHESIGN) * (maxoff + 2));
    for (k = FirstOffsetNumber; k <= maxoff; k = OffsetNumberNext(k))
        fillcache(&cache[k], GETENTRY(entryvec, k));
#endif /* PG_TRGM_STAGED_UPGRADE */

    /* now find the two furthest-apart items */
    for (k = FirstOffsetNumber; k < maxoff; k = OffsetNumberNext(k)) {
        for (j = OffsetNumberNext(k); j <= maxoff; j = OffsetNumberNext(j)) {
#if defined(PG_TRGM_STAGED_UPGRADE)
            size_waste = Hemdistcache(&(cache[j]), &(cache[k]), siglen);
#else
            size_waste = hemdistcache(&(cache[j]), &(cache[k]));
#endif /* PG_TRGM_STAGED_UPGRADE */
            if (size_waste > waste) {
                waste = size_waste;
                seed_1 = k;
                seed_2 = j;
            }
        }
    }

    /* just in case we didn't make a selection ... */
    if (seed_1 == 0 || seed_2 == 0) {
        seed_1 = 1;
        seed_2 = 2;
    }

    /* initialize the result vectors */
#if defined(PG_TRGM_STAGED_UPGRADE)
    nbytes = maxoff * sizeof(OffsetNumber);
#else
    nbytes = (maxoff + 2) * sizeof(OffsetNumber);
#endif /* PG_TRGM_STAGED_UPGRADE */
    v->spl_left = left = (OffsetNumber*)palloc(nbytes);
    v->spl_right = right = (OffsetNumber*)palloc(nbytes);
    v->spl_nleft = 0;
    v->spl_nright = 0;

    /* form initial .. */
#if defined(PG_TRGM_STAGED_UPGRADE)
    datumL = GtrgmAlloc(cache[seed_1].allistrue, siglen, cache[seed_1].sign);
    datumR = GtrgmAlloc(cache[seed_2].allistrue, siglen, cache[seed_2].sign);

    unionL = GETSIGN(datumL);
    unionR = GETSIGN(datumR);

#else
    if (cache[seed_1].allistrue) {
        datum_l = (TRGM*)palloc(CALCGTSIZE(SIGNKEY | ALLISTRUE, 0));
        SET_VARSIZE(datum_l, CALCGTSIZE(SIGNKEY | ALLISTRUE, 0));
        datum_l->flag = SIGNKEY | ALLISTRUE;
    } else {
        datum_l = (TRGM*)palloc(CALCGTSIZE(SIGNKEY, 0));
        SET_VARSIZE(datum_l, CALCGTSIZE(SIGNKEY, 0));
        datum_l->flag = SIGNKEY;
        memcpy((void*)GETSIGN(datum_l), (void*)cache[seed_1].sign, sizeof(BITVEC));
    }
    if (cache[seed_2].allistrue) {
        datum_r = (TRGM*)palloc(CALCGTSIZE(SIGNKEY | ALLISTRUE, 0));
        SET_VARSIZE(datum_r, CALCGTSIZE(SIGNKEY | ALLISTRUE, 0));
        datum_r->flag = SIGNKEY | ALLISTRUE;
    } else {
        datum_r = (TRGM*)palloc(CALCGTSIZE(SIGNKEY, 0));
        SET_VARSIZE(datum_r, CALCGTSIZE(SIGNKEY, 0));
        datum_r->flag = SIGNKEY;
        memcpy((void*)GETSIGN(datum_r), (void*)cache[seed_2].sign, sizeof(BITVEC));
    }

    union_l = GETSIGN(datum_l);
    union_r = GETSIGN(datum_r);
    maxoff = OffsetNumberNext(maxoff);
    fillcache(&cache[maxoff], GETENTRY(entryvec, maxoff));
#endif /* PG_TRGM_STAGED_UPGRADE */
    /* sort before ... */
    costvector = (SPLITCOST*)palloc(sizeof(SPLITCOST) * maxoff);
    for (j = FirstOffsetNumber; j <= maxoff; j = OffsetNumberNext(j)) {
        costvector[j - 1].pos = j;
#if defined(PG_TRGM_STAGED_UPGRADE)
        size_alpha = Hemdistcache(&(cache[seed_1]), &(cache[j]), siglen);
        size_beta = Hemdistcache(&(cache[seed_2]), &(cache[j]), siglen);
        costvector[j - 1].cost = abs(size_alpha - size_beta);
    }
    qsort(costvector, maxoff, sizeof(SPLITCOST), Comparecost);
#else
        size_alpha = hemdistcache(&(cache[seed_1]), &(cache[j]));
        size_beta = hemdistcache(&(cache[seed_2]), &(cache[j]));
        costvector[j - 1].cost = abs(size_alpha - size_beta);
    }
    qsort((void*)costvector, maxoff, sizeof(SPLITCOST), comparecost);
#endif /* PG_TRGM_STAGED_UPGRADE */

    for (k = 0; k < maxoff; k++) {
        j = costvector[k].pos;
        if (j == seed_1) {
            *left++ = j;
            v->spl_nleft++;
            continue;
        } else if (j == seed_2) {
            *right++ = j;
            v->spl_nright++;
            continue;
        }

#if defined(PG_TRGM_STAGED_UPGRADE)
        if (ISALLTRUE(datumL) || cache[j].allistrue) {
            if (ISALLTRUE(datumL) && cache[j].allistrue) {
                size_alpha = 0;
            } else {
                size_alpha = SignatureBitCount(siglen) -
                             sizebitvec((cache[j].allistrue) ? GETSIGN(datumL) : GETSIGN(cache[j].sign), siglen);
            }
        } else {
            size_alpha = Hemdistsign(cache[j].sign, GETSIGN(datumL), siglen);
        }

        if (ISALLTRUE(datumR) || cache[j].allistrue) {
            if (ISALLTRUE(datumR) && cache[j].allistrue) {
                size_beta = 0;
            } else {
                size_beta = SignatureBitCount(siglen) -
                            sizebitvec((cache[j].allistrue) ? GETSIGN(datumR) : GETSIGN(cache[j].sign), siglen);
            }
        } else {
            size_beta = Hemdistsign(cache[j].sign, GETSIGN(datumR), siglen);
        }

        if (size_alpha < size_beta + WISH_F(v->spl_nleft, v->spl_nright, 0.1)) {
            if (ISALLTRUE(datumL) || cache[j].allistrue) {
                if (!ISALLTRUE(datumL)) {
                    TrgmSetMemory(GETSIGN(datumL), 0xff, siglen);
#else
        if (ISALLTRUE(datum_l) || cache[j].allistrue) {
            if (ISALLTRUE(datum_l) && cache[j].allistrue)
                size_alpha = 0;
            else
                size_alpha = SIGLENBIT - sizebitvec((cache[j].allistrue) ? GETSIGN(datum_l) : GETSIGN(cache[j].sign));
        } else
            size_alpha = hemdistsign(cache[j].sign, GETSIGN(datum_l));

        if (ISALLTRUE(datum_r) || cache[j].allistrue) {
            if (ISALLTRUE(datum_r) && cache[j].allistrue)
                size_beta = 0;
            else
                size_beta = SIGLENBIT - sizebitvec((cache[j].allistrue) ? GETSIGN(datum_r) : GETSIGN(cache[j].sign));
        } else
            size_beta = hemdistsign(cache[j].sign, GETSIGN(datum_r));

        if (size_alpha < size_beta + WISH_F(v->spl_nleft, v->spl_nright, 0.1)) {
            if (ISALLTRUE(datum_l) || cache[j].allistrue) {
                if (!ISALLTRUE(datum_l)) {
                    rc = memset_s(GETSIGN(datum_l), sizeof(BITVEC), 0xff, sizeof(BITVEC));
                    securec_check_ss_c(rc, "\0", "\0");
#endif /* PG_TRGM_STAGED_UPGRADE */
                }
            } else {
                ptr = cache[j].sign;
#if defined(PG_TRGM_STAGED_UPGRADE)
                for (i = 0; i < siglen; i++) {
                    unionL[i] |= ptr[i];
                }
#else
                LOOPBYTE
                union_l[i] |= ptr[i];
#endif /* PG_TRGM_STAGED_UPGRADE */
            }
            *left++ = j;
            v->spl_nleft++;
        } else {
#if defined(PG_TRGM_STAGED_UPGRADE)
            if (ISALLTRUE(datumR) || cache[j].allistrue) {
                if (!ISALLTRUE(datumR)) {
                    TrgmSetMemory(GETSIGN(datumR), 0xff, siglen);
#else
            if (ISALLTRUE(datum_r) || cache[j].allistrue) {
                if (!ISALLTRUE(datum_r)) {
                    rc = memset_s(GETSIGN(datum_r), sizeof(BITVEC), 0xff, sizeof(BITVEC));
                    securec_check_ss_c(rc, "\0", "\0");
#endif /* PG_TRGM_STAGED_UPGRADE */
                }
            } else {
                ptr = cache[j].sign;
#if defined(PG_TRGM_STAGED_UPGRADE)
                for (i = 0; i < siglen; i++) {
                    unionR[i] |= ptr[i];
                }
#else
                LOOPBYTE
                union_r[i] |= ptr[i];
#endif /* PG_TRGM_STAGED_UPGRADE */
            }
            *right++ = j;
            v->spl_nright++;
        }
    }

#if defined(PG_TRGM_STAGED_UPGRADE)
    v->spl_ldatum = PointerGetDatum(datumL);
    v->spl_rdatum = PointerGetDatum(datumR);
#else
    *right = *left = FirstOffsetNumber;
    v->spl_ldatum = PointerGetDatum(datum_l);
    v->spl_rdatum = PointerGetDatum(datum_r);
#endif /* PG_TRGM_STAGED_UPGRADE */

    PG_RETURN_POINTER(v);
}
