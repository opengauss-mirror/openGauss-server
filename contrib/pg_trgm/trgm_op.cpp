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
 * contrib/pg_trgm/trgm_op.c
 */
#include "postgres.h"
#include "knl/knl_variable.h"
#if defined(PG_TRGM_STAGED_UPGRADE)
#include "trgm_opengauss.h"
#endif /* PG_TRGM_STAGED_UPGRADE */

#include <ctype.h>

#if defined(PG_TRGM_STAGED_UPGRADE)
#include "catalog/pg_type.h"
#include "common/int.h"

#include "miscadmin.h"
#include "trgm.h"
#include "tsearch/ts_locale.h"
#include "utils/guc.h"
#include "utils/lsyscache.h"
#include "utils/memutils.h"
#include "utils/pg_crc.h"
#else
#include "trgm.h"

#include "catalog/pg_type.h"
#include "tsearch/ts_locale.h"
#endif /* PG_TRGM_STAGED_UPGRADE */

PG_MODULE_MAGIC;

#if defined(PG_TRGM_STAGED_UPGRADE)
/* GUC variables */
THR_LOCAL double similarity_threshold = 0.3f;
THR_LOCAL double word_similarity_threshold = 0.6f;
THR_LOCAL double strict_word_similarity_threshold = 0.5f;

extern "C" Datum set_limit(PG_FUNCTION_ARGS);
PG_FUNCTION_INFO_V1(set_limit);
extern "C" Datum show_limit(PG_FUNCTION_ARGS);
PG_FUNCTION_INFO_V1(show_limit);
extern "C" Datum show_trgm(PG_FUNCTION_ARGS);
PG_FUNCTION_INFO_V1(show_trgm);
extern "C" Datum similarity(PG_FUNCTION_ARGS);
PG_FUNCTION_INFO_V1(similarity);
extern "C" Datum word_similarity(PG_FUNCTION_ARGS);
PG_FUNCTION_INFO_V1(word_similarity);
extern "C" Datum strict_word_similarity(PG_FUNCTION_ARGS);
PG_FUNCTION_INFO_V1(strict_word_similarity);
extern "C" Datum similarity_dist(PG_FUNCTION_ARGS);
PG_FUNCTION_INFO_V1(similarity_dist);
extern "C" Datum similarity_op(PG_FUNCTION_ARGS);
PG_FUNCTION_INFO_V1(similarity_op);
extern "C" Datum word_similarity_op(PG_FUNCTION_ARGS);
PG_FUNCTION_INFO_V1(word_similarity_op);
extern "C" Datum word_similarity_commutator_op(PG_FUNCTION_ARGS);
PG_FUNCTION_INFO_V1(word_similarity_commutator_op);
extern "C" Datum word_similarity_dist_op(PG_FUNCTION_ARGS);
PG_FUNCTION_INFO_V1(word_similarity_dist_op);
extern "C" Datum word_similarity_dist_commutator_op(PG_FUNCTION_ARGS);
PG_FUNCTION_INFO_V1(word_similarity_dist_commutator_op);
extern "C" Datum strict_word_similarity_op(PG_FUNCTION_ARGS);
PG_FUNCTION_INFO_V1(strict_word_similarity_op);
extern "C" Datum strict_word_similarity_commutator_op(PG_FUNCTION_ARGS);
PG_FUNCTION_INFO_V1(strict_word_similarity_commutator_op);
extern "C" Datum strict_word_similarity_dist_op(PG_FUNCTION_ARGS);
PG_FUNCTION_INFO_V1(strict_word_similarity_dist_op);
extern "C" Datum strict_word_similarity_dist_commutator_op(PG_FUNCTION_ARGS);
PG_FUNCTION_INFO_V1(strict_word_similarity_dist_commutator_op);

/* Trigram with position */
typedef struct {
    trgm trg;
    int index;
} PosTrgm;

/* Trigram bound type */
typedef uint8 TrgmBound;
#define TRGM_BOUND_LEFT 0x01  /* trigram is left bound of word */
#define TRGM_BOUND_RIGHT 0x02 /* trigram is right bound of word */

/* Word similarity flags */
#define WORD_SIMILARITY_CHECK_ONLY \
    0x01 /* only check existence of similar
                                             * search pattern in text */
#define WORD_SIMILARITY_STRICT \
    0x02 /* force bounds of extent to match
                                             * word bounds */

/*
 * Module load callback
 */
extern "C" void _PG_init(void);

void _PG_init(void)
{
    /* Define custom GUC variables. */
    DefineCustomRealVariable("pg_trgm.similarity_threshold", "Sets the threshold used by the % operator.",
                             "Valid range is 0.0 .. 1.0.", &similarity_threshold, 0.3f, 0.0, 1.0, PGC_USERSET, 0, NULL,
                             NULL, NULL);
    DefineCustomRealVariable("pg_trgm.word_similarity_threshold", "Sets the threshold used by the <% operator.",
                             "Valid range is 0.0 .. 1.0.", &word_similarity_threshold, 0.6f, 0.0, 1.0, PGC_USERSET, 0,
                             NULL, NULL, NULL);
    DefineCustomRealVariable("pg_trgm.strict_word_similarity_threshold", "Sets the threshold used by the <<% operator.",
                             "Valid range is 0.0 .. 1.0.", &strict_word_similarity_threshold, 0.5f, 0.0, 1.0,
                             PGC_USERSET, 0, NULL, NULL, NULL);

    MARK_GUC_PREFIX_RESERVED("pg_trgm");
}

/*
 * Deprecated function.
 * Use "pg_trgm.similarity_threshold" GUC variable instead of this function.
 */
#else
float4 trgm_limit = 0.3f;

PG_FUNCTION_INFO_V1(set_limit);
extern "C" Datum set_limit(PG_FUNCTION_ARGS);

PG_FUNCTION_INFO_V1(show_limit);
extern "C" Datum show_limit(PG_FUNCTION_ARGS);

PG_FUNCTION_INFO_V1(show_trgm);
extern "C" Datum show_trgm(PG_FUNCTION_ARGS);

PG_FUNCTION_INFO_V1(similarity);
extern "C" Datum similarity(PG_FUNCTION_ARGS);

PG_FUNCTION_INFO_V1(similarity_dist);
extern "C" Datum similarity_dist(PG_FUNCTION_ARGS);

PG_FUNCTION_INFO_V1(similarity_op);
extern "C" Datum similarity_op(PG_FUNCTION_ARGS);

#endif /* PG_TRGM_STAGED_UPGRADE */
Datum set_limit(PG_FUNCTION_ARGS)
{
    float4 nlimit = PG_GETARG_FLOAT4(0);
#if defined(PG_TRGM_STAGED_UPGRADE)
    char* nlimitStr;
    Oid func_out_oid;
    bool isVarlena;

    getTypeOutputInfo(FLOAT4OID, &func_out_oid, &isVarlena);

    nlimitStr = OidOutputFunctionCall(func_out_oid, Float4GetDatum(nlimit));

    SetConfigOption("pg_trgm.similarity_threshold", nlimitStr, PGC_USERSET, PGC_S_SESSION);

    PG_RETURN_FLOAT4(similarity_threshold);
}

/*
 * Get similarity threshold for given index scan strategy number.
 */
double index_strategy_get_limit(StrategyNumber strategy)
{
    switch (strategy) {
        case SimilarityStrategyNumber:
            return similarity_threshold;
        case WORD_SIMILARITY_STRATEGY_NUMBER:
            return word_similarity_threshold;
        case STRICT_WORD_SIMILARITY_STRATEGY_NUMBER:
            return strict_word_similarity_threshold;
        default:
            elog(ERROR, "unrecognized strategy number: %d", strategy);
            break;
    }

    return 0.0; /* keep compiler quiet */
}

/*
 * Deprecated function.
 * Use "pg_trgm.similarity_threshold" GUC variable instead of this function.
 */
Datum show_limit(PG_FUNCTION_ARGS)
{
    PG_RETURN_FLOAT4(similarity_threshold);
}

static int CompTrgm(const void* a, const void* b)
#else

    if (nlimit < 0 || nlimit > 1.0)
        elog(ERROR, "wrong limit, should be between 0 and 1");
    trgm_limit = nlimit;
    PG_RETURN_FLOAT4(trgm_limit);
}

Datum show_limit(PG_FUNCTION_ARGS)
{
    PG_RETURN_FLOAT4(trgm_limit);
}

static int comp_trgm(const void* a, const void* b)
#endif /* PG_TRGM_STAGED_UPGRADE */
{
    return CMPTRGM(a, b);
}
#if !defined(PG_TRGM_STAGED_UPGRADE)

static int unique_array(trgm* a, int len)
{
    trgm *curend, *tmp;

    curend = tmp = a;
    while (tmp - a < len) {
        if (CMPTRGM(tmp, curend)) {
            curend++;
            CPTRGM(curend, tmp);
            tmp++;
        } else {
            tmp++;
        }
    }

    return curend + 1 - a;
}

#ifdef KEEPONLYALNUM
#define iswordchr(c) (t_isalpha(c) || t_isdigit(c))
#else
#define iswordchr(c) (!t_isspace(c))
#endif
#endif /* PG_TRGM_STAGED_UPGRADE */

/*
 * Finds first word in string, returns pointer to the word,
 * endword points to the character after word
 */
#if defined(PG_TRGM_STAGED_UPGRADE)
static char* FindWord(char* str, int lenstr, char** endword, int* charlen)
#else
static char* find_word(char* str, int lenstr, char** endword, int* charlen)
#endif /* PG_TRGM_STAGED_UPGRADE */
{
    char* beginword = str;

#if defined(PG_TRGM_STAGED_UPGRADE)
    while (beginword - str < lenstr && !IsWordCharacter(beginword)) {
        beginword += pg_mblen(beginword);
    }
#else
    while (beginword - str < lenstr && !iswordchr(beginword))
        beginword += pg_mblen(beginword);
#endif /* PG_TRGM_STAGED_UPGRADE */

    if (beginword - str >= lenstr)
        return NULL;

    *endword = beginword;
    *charlen = 0;
#if defined(PG_TRGM_STAGED_UPGRADE)
    while (*endword - str < lenstr && IsWordCharacter(*endword)) {
#else
    while (*endword - str < lenstr && iswordchr(*endword)) {
#endif /* PG_TRGM_STAGED_UPGRADE */
        *endword += pg_mblen(*endword);
        (*charlen)++;
    }

    return beginword;
}

#if defined(PG_TRGM_STAGED_UPGRADE)
/*
 * Reduce a trigram (three possibly multi-byte characters) to a trgm,
 * which is always exactly three bytes.  If we have three single-byte
 * characters, we just use them as-is; otherwise we form a hash value.
 */
void CompactTrigram(trgm* tptr, char* str, int bytelen)
{
    if (bytelen == 3) {
        CPTRGM(tptr, str);
    } else {
        pg_crc32 crc;

        INIT_LEGACY_CRC32(crc);
        COMP_LEGACY_CRC32(crc, str, bytelen);
        FIN_LEGACY_CRC32(crc);

        /*
         * use only 3 upper bytes from crc, hope, it's good enough hashing
         */
        CPTRGM(tptr, &crc);
    }
}
#else
#ifdef USE_WIDE_UPPER_LOWER
static void cnt_trigram(trgm* tptr, char* str, int bytelen)
{
    if (bytelen == 3) {
        CPTRGM(tptr, str);
    } else {
        pg_crc32 crc;

        INIT_CRC32(crc);
        COMP_CRC32(crc, str, bytelen);
        FIN_CRC32(crc);

        /*
         * use only 3 upper bytes from crc, hope, it's good enough hashing
         */
        CPTRGM(tptr, &crc);
    }
}
#endif
#endif /* PG_TRGM_STAGED_UPGRADE */

/*
 * Adds trigrams from words (already padded).
 */
#if defined(PG_TRGM_STAGED_UPGRADE)
static trgm* MakeTrigrams(trgm* tptr, char* str, int bytelen, int charlen)
#else
static trgm* make_trigrams(trgm* tptr, char* str, int bytelen, int charlen)
#endif /* PG_TRGM_STAGED_UPGRADE */
{
    char* ptr = str;

#if defined(PG_TRGM_STAGED_UPGRADE)
    if (charlen < TRIGRAM_CHARACTER_COUNT) {
#else
    if (charlen < 3) {
#endif /* PG_TRGM_STAGED_UPGRADE */
        return tptr;
    }

#if defined(PG_TRGM_STAGED_UPGRADE)
    if (bytelen > charlen) {
        /* Find multibyte character boundaries and apply compact_trigram */
        int lenfirst = pg_mblen(str), lenmiddle = pg_mblen(str + lenfirst),
            lenlast = pg_mblen(str + lenfirst + lenmiddle);

        while ((ptr - str) + lenfirst + lenmiddle + lenlast <= bytelen) {
            CompactTrigram(tptr, ptr, lenfirst + lenmiddle + lenlast);

            ptr += lenfirst;
            tptr++;

            lenfirst = lenmiddle;
            lenmiddle = lenlast;
            lenlast = pg_mblen(ptr + lenfirst + lenmiddle);
        }
    } else {
        /* Fast path when there are no multibyte characters */
#else
#ifdef USE_WIDE_UPPER_LOWER
    if (pg_database_encoding_max_length() > 1) {
        int lenfirst = pg_mblen(str), lenmiddle = pg_mblen(str + lenfirst),
            lenlast = pg_mblen(str + lenfirst + lenmiddle);

        while ((ptr - str) + lenfirst + lenmiddle + lenlast <= bytelen) {
            cnt_trigram(tptr, ptr, lenfirst + lenmiddle + lenlast);

            ptr += lenfirst;
            tptr++;

            lenfirst = lenmiddle;
            lenmiddle = lenlast;
            lenlast = pg_mblen(ptr + lenfirst + lenmiddle);
        }
    } else
#endif
    {
#endif /* PG_TRGM_STAGED_UPGRADE */
        Assert(bytelen == charlen);

        while (ptr - str < bytelen - 2 /* number of trigrams = strlen - 2 */) {
            CPTRGM(tptr, ptr);
            ptr++;
            tptr++;
        }
    }

    return tptr;
}

#if defined(PG_TRGM_STAGED_UPGRADE)
/*
 * Make array of trigrams without sorting and removing duplicate items.
 *
 * trg: where to return the array of trigrams.
 * str: source string, of length slen bytes.
 * bounds: where to return bounds of trigrams (if needed).
 *
 * Returns length of the generated array.
 */
static int GenerateTrgmOnly(trgm* trg, char* str, int slen, TrgmBound* bounds)
{
    trgm* tptr;
    char* buf;
    int charlen;
    int bytelen;
    char* bword;
    char* eword;

    if (slen + LPADDING + RPADDING < TRIGRAM_CHARACTER_COUNT || slen == 0) {
        return 0;
    }

    tptr = trg;

    /* Allocate a buffer for case-folded, blank-padded words */
    buf = (char*)palloc(slen * pg_database_encoding_max_length() + TRGM_MULTIBYTE_BUFFER_PADDING);
#else
TRGM* generate_trgm(char* str, int slen)
{
    TRGM* trg = NULL;
    char* buf = NULL;
    trgm* tptr = NULL;
    int len, charlen, bytelen;
    char *bword = NULL;
    char *eword = NULL;

    trg = (TRGM*)palloc(TRGMHDRSIZE + sizeof(trgm) * (slen / 2 + 1) * 3);
    trg->flag = ARRKEY;
    SET_VARSIZE(trg, TRGMHDRSIZE);

    if (slen + LPADDING + RPADDING < 3 || slen == 0) {
        return trg;
    }

    tptr = GETARR(trg);

    buf = (char*)palloc(sizeof(char) * (slen + 4));

#endif /* PG_TRGM_STAGED_UPGRADE */
    if (LPADDING > 0) {
        *buf = ' ';
        if (LPADDING > 1) {
            *(buf + 1) = ' ';
        }
    }

    eword = str;
#if defined(PG_TRGM_STAGED_UPGRADE)
    while ((bword = FindWord(eword, slen - (eword - str), &eword, &charlen)) != NULL) {
#else
    while ((bword = find_word(eword, slen - (eword - str), &eword, &charlen)) != NULL) {
#endif /* PG_TRGM_STAGED_UPGRADE */
#ifdef IGNORECASE
        bword = lowerstr_with_len(bword, eword - bword);
        bytelen = strlen(bword);
#else
        bytelen = eword - bword;
#endif

#if defined(PG_TRGM_STAGED_UPGRADE)
        TrgmCopyMemory(buf + LPADDING, bword, bytelen);
#else
        memcpy(buf + LPADDING, bword, bytelen);
#endif /* PG_TRGM_STAGED_UPGRADE */

#ifdef IGNORECASE
        pfree(bword);
#endif
#if defined(PG_TRGM_STAGED_UPGRADE)

#endif /* PG_TRGM_STAGED_UPGRADE */
        buf[LPADDING + bytelen] = ' ';
        buf[LPADDING + bytelen + 1] = ' ';

#if defined(PG_TRGM_STAGED_UPGRADE)
        /* Calculate trigrams marking their bounds if needed */
        if (bounds) {
            bounds[tptr - trg] |= TRGM_BOUND_LEFT;
        }
        tptr = MakeTrigrams(tptr, buf, bytelen + LPADDING + RPADDING, charlen + LPADDING + RPADDING);
        if (bounds) {
            bounds[tptr - trg - 1] |= TRGM_BOUND_RIGHT;
        }
#else
        /*
         * count trigrams
         */
        tptr = make_trigrams(tptr, buf, bytelen + LPADDING + RPADDING, charlen + LPADDING + RPADDING);
#endif /* PG_TRGM_STAGED_UPGRADE */
    }

    pfree(buf);

#if defined(PG_TRGM_STAGED_UPGRADE)
    return tptr - trg;
}

/*
 * Guard against possible overflow in the palloc requests below.  (We
 * don't worry about the additive constants, since palloc can detect
 * requests that are a little above MaxAllocSize --- we just need to
 * prevent integer overflow in the multiplications.)
 */
static void ProtectOutOfMem(int slen)
{
    if ((Size)(slen / TRGM_WORD_ALLOCATION_DIVISOR) >= (MaxAllocSize / (sizeof(trgm) * TRIGRAM_CHARACTER_COUNT)) ||
        (Size)slen >= (MaxAllocSize / pg_database_encoding_max_length())) {
        ereport(ERROR, (errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED), errmsg("out of memory")));
    }
}

/*
 * Make array of trigrams with sorting and removing duplicate items.
 *
 * str: source string, of length slen bytes.
 *
 * Returns the sorted array of unique trigrams.
 */
TRGM* GenerateTrgm(char* str, int slen)
{
    TRGM* trg;
    int len;

    ProtectOutOfMem(slen);

    trg =
        (TRGM*)palloc(TRGMHDRSIZE + sizeof(trgm) * (slen / TRGM_WORD_ALLOCATION_DIVISOR + 1) * TRIGRAM_CHARACTER_COUNT);
    trg->flag = ARRKEY;

    len = GenerateTrgmOnly(GETARR(trg), str, slen, NULL);
    SET_VARSIZE(trg, CALCGTSIZE(ARRKEY, len));
    if (len == 0) {
        return trg;
    }

    /*
     * Make trigrams unique.
     */
    if (len > 1) {
        qsort(GETARR(trg), len, sizeof(trgm), CompTrgm);
        len = Qunique(GETARR(trg), len, sizeof(trgm), CompTrgm);
#else
    if ((len = tptr - GETARR(trg)) == 0)
        return trg;

    if (len > 0) {
        qsort((void*)GETARR(trg), len, sizeof(trgm), comp_trgm);
        len = unique_array(GETARR(trg), len);
#endif /* PG_TRGM_STAGED_UPGRADE */
    }

    SET_VARSIZE(trg, CALCGTSIZE(ARRKEY, len));

    return trg;
}

#if defined(PG_TRGM_STAGED_UPGRADE)
/*
 * Make array of positional trigrams from two trigram arrays trg1 and trg2.
 *
 * trg1: trigram array of search pattern, of length len1. trg1 is required
 *		 word which positions don't matter and replaced with -1.
 * trg2: trigram array of text, of length len2. trg2 is haystack where we
 *		 search and have to store its positions.
 *
 * Returns concatenated trigram array.
 */
static PosTrgm* MakePositionalTrgm(trgm* trg1, int len1, trgm* trg2, int len2)
{
    PosTrgm* result;
    int i;
    int len = len1 + len2;

    result = (PosTrgm*)palloc(sizeof(PosTrgm) * len);

    for (i = 0; i < len1; i++) {
        TrgmCopyMemory(&result[i].trg, &trg1[i], sizeof(trgm));
        result[i].index = -1;
    }

    for (i = 0; i < len2; i++) {
        TrgmCopyMemory(&result[i + len1].trg, &trg2[i], sizeof(trgm));
        result[i + len1].index = i;
    }

    return result;
}

/*
 * Compare position trigrams: compare trigrams first and position second.
 */
static int CompPtrgm(const void* v1, const void* v2)
{
    const PosTrgm* p1 = (const PosTrgm*)v1;
    const PosTrgm* p2 = (const PosTrgm*)v2;
    int cmp;

    cmp = CMPTRGM(p1->trg, p2->trg);
    if (cmp != 0) {
        return cmp;
    }

    return pg_cmp_s32(p1->index, p2->index);
}

/*
 * Iterative search function which calculates maximum similarity with word in
 * the string. Maximum similarity is only calculated only if the flag
 * WORD_SIMILARITY_CHECK_ONLY isn't set.
 *
 * trg2indexes: array which stores indexes of the array "found".
 * found: array which stores true of false values.
 * ulen1: count of unique trigrams of array "trg1".
 * len2: length of array "trg2" and array "trg2indexes".
 * len: length of the array "found".
 * flags: set of boolean flags parameterizing similarity calculation.
 * bounds: whether each trigram is left/right bound of word.
 *
 * Returns word similarity.
 */
static float4 iterate_word_similarity(int* trg2indexes, bool* found, int ulen1, int len2, int len, uint8 flags,
                                      TrgmBound* bounds)
{
    int* lastpos;
    int i;
    int ulen2 = 0;
    int count = 0;
    int upper = -1;
    int lower;
    float4 smlr_cur;
    float4 smlr_max = 0.0f;
    double threshold;

    Assert(bounds || !(flags & WORD_SIMILARITY_STRICT));

    /* Select appropriate threshold */
    threshold = (flags & WORD_SIMILARITY_STRICT) ? strict_word_similarity_threshold : word_similarity_threshold;

    /*
     * Consider first trigram as initial lower bound for strict word
     * similarity, or initialize it later with first trigram present for plain
     * word similarity.
     */
    lower = (flags & WORD_SIMILARITY_STRICT) ? 0 : -1;

    /* Memorise last position of each trigram */
    lastpos = (int*)palloc(sizeof(int) * len);
    TrgmSetMemory(lastpos, -1, sizeof(int) * len);

    for (i = 0; i < len2; i++) {
        int trgindex;

        CHECK_FOR_INTERRUPTS();

        /* Get index of next trigram */
        trgindex = trg2indexes[i];

        /* Update last position of this trigram */
        if (lower >= 0 || found[trgindex]) {
            if (lastpos[trgindex] < 0) {
                ulen2++;
                if (found[trgindex]) {
                    count++;
                }
            }
            lastpos[trgindex] = i;
        }

        /*
         * Adjust upper bound if trigram is upper bound of word for strict
         * word similarity, or if trigram is present in required substring for
         * plain word similarity
         */
        if ((flags & WORD_SIMILARITY_STRICT) ? (bounds[i] & TRGM_BOUND_RIGHT) : found[trgindex]) {
            int prevLower;
            int tmpUlen2;
            int tmpLower;
            int tmpCount;

            upper = i;
            if (lower == -1) {
                lower = i;
                ulen2 = 1;
            }

            smlr_cur = CalcSimilarity(count, ulen1, ulen2);

            /* Also try to adjust lower bound for greater similarity */
            tmpCount = count;
            tmpUlen2 = ulen2;
            prevLower = lower;
            for (tmpLower = lower; tmpLower <= upper; tmpLower++) {
                float smlrTmp;
                int tmpTrgindex;

                /*
                 * Adjust lower bound only if trigram is lower bound of word
                 * for strict word similarity, or consider every trigram as
                 * lower bound for plain word similarity.
                 */
                if (!(flags & WORD_SIMILARITY_STRICT) || (bounds[tmpLower] & TRGM_BOUND_LEFT)) {
                    smlrTmp = CalcSimilarity(tmpCount, ulen1, tmpUlen2);
                    if (smlrTmp > smlr_cur) {
                        smlr_cur = smlrTmp;
                        ulen2 = tmpUlen2;
                        lower = tmpLower;
                        count = tmpCount;
                    }

                    /*
                     * If we only check that word similarity is greater than
                     * threshold we do not need to calculate a maximum
                     * similarity.
                     */
                    if ((flags & WORD_SIMILARITY_CHECK_ONLY) && smlr_cur >= threshold) {
                        break;
                    }
                }

                tmpTrgindex = trg2indexes[tmpLower];
                if (lastpos[tmpTrgindex] == tmpLower) {
                    tmpUlen2--;
                    if (found[tmpTrgindex]) {
                        tmpCount--;
                    }
                }
            }

            smlr_max = Max(smlr_max, smlr_cur);
            /*
             * if we only check that word similarity is greater than threshold
             * we do not need to calculate a maximum similarity.
             */
            if ((flags & WORD_SIMILARITY_CHECK_ONLY) && smlr_max >= threshold) {
                break;
            }

            for (tmpLower = prevLower; tmpLower < lower; tmpLower++) {
                int tmpTrgindex;

                tmpTrgindex = trg2indexes[tmpLower];
                if (lastpos[tmpTrgindex] == tmpLower) {
                    lastpos[tmpTrgindex] = -1;
                }
            }
        }
    }

    pfree(lastpos);

    return smlr_max;
}

/*
 * Calculate word similarity.
 * This function prepare two arrays: "trg2indexes" and "found". Then this arrays
 * are used to calculate word similarity using iterate_word_similarity().
 *
 * "trg2indexes" is array which stores indexes of the array "found".
 * In other words:
 * trg2indexes[j] = i;
 * found[i] = true (or false);
 * If found[i] == true then there is trigram trg2[j] in array "trg1".
 * If found[i] == false then there is not trigram trg2[j] in array "trg1".
 *
 * str1: search pattern string, of length slen1 bytes.
 * str2: text in which we are looking for a word, of length slen2 bytes.
 * flags: set of boolean flags parameterizing similarity calculation.
 *
 * Returns word similarity.
 */
static float4 calc_word_similarity(char* str1, int slen1, char* str2, int slen2, uint8 flags)
{
    bool* found;
    PosTrgm* ptrg;
    trgm* trg1;
    trgm* trg2;
    int len1;
    int len2;
    int len;
    int i;
    int j;
    int ulen1;
    int* trg2indexes;
    float4 result;
    TrgmBound* bounds;

    ProtectOutOfMem(slen1 + slen2);

    /* Make positional trigrams */
    trg1 = (trgm*)palloc(sizeof(trgm) * (slen1 / TRGM_WORD_ALLOCATION_DIVISOR + 1) * TRIGRAM_CHARACTER_COUNT);
    trg2 = (trgm*)palloc(sizeof(trgm) * (slen2 / TRGM_WORD_ALLOCATION_DIVISOR + 1) * TRIGRAM_CHARACTER_COUNT);
    if (flags & WORD_SIMILARITY_STRICT) {
        bounds = (TrgmBound*)palloc0(sizeof(TrgmBound) * (slen2 / TRGM_WORD_ALLOCATION_DIVISOR + 1) *
                                     TRIGRAM_CHARACTER_COUNT);
    } else {
        bounds = NULL;
    }

    len1 = GenerateTrgmOnly(trg1, str1, slen1, NULL);
    len2 = GenerateTrgmOnly(trg2, str2, slen2, bounds);

    ptrg = MakePositionalTrgm(trg1, len1, trg2, len2);
    len = len1 + len2;
    qsort(ptrg, len, sizeof(PosTrgm), CompPtrgm);

    pfree(trg1);
    pfree(trg2);

    /*
     * Merge positional trigrams array: enumerate each trigram and find its
     * presence in required word.
     */
    trg2indexes = (int*)palloc(sizeof(int) * len2);
    found = (bool*)palloc0(sizeof(bool) * len);

    ulen1 = 0;
    j = 0;
    for (i = 0; i < len; i++) {
        if (i > 0) {
            int cmp = CMPTRGM(ptrg[i - 1].trg, ptrg[i].trg);
            if (cmp != 0) {
                if (found[j]) {
                    ulen1++;
                }
                j++;
            }
        }

        if (ptrg[i].index >= 0) {
            trg2indexes[ptrg[i].index] = j;
        } else {
            found[j] = true;
        }
    }
    if (found[j]) {
        ulen1++;
    }

    /* Run iterative procedure to find maximum similarity with word */
    result = iterate_word_similarity(trg2indexes, found, ulen1, len2, len, flags, bounds);

    pfree(trg2indexes);
    pfree(found);
    pfree(ptrg);

    return result;
}

/*
 * Extract the next non-wildcard part of a search string, i.e. a word bounded
 * by '_' or '%' meta-characters, non-word characters or string end.
 *
 * str: source string, of length lenstr bytes (need not be null-terminated)
 * buf: where to return the substring (must be long enough)
 * *bytelen: receives byte length of the found substring
 * *charlen: receives character length of the found substring
 *
 * Returns pointer to end+1 of the found substring in the source string.
 * Returns NULL if no word found (in which case buf, bytelen, charlen not set)
 *
 * If the found word is bounded by non-word characters or string boundaries
 * then this function will include corresponding padding spaces into buf.
 */
static const char* GetWildcardPart(const char* str, int lenstr, char* buf, Size bufferSize, int* bytelen, int* charlen)
{
    const char* beginword = str;
    const char* endword;
#else
/*
 * Extract the next non-wildcard part of a search string, ie, a word bounded
 * by '_' or '%' meta-characters, non-word characters or string end.
 *
 * str: source string, of length lenstr bytes (need not be null-terminated)
 * buf: where to return the substring (must be long enough)
 * *bytelen: receives byte length of the found substring
 * *charlen: receives character length of the found substring
 *
 * Returns pointer to end+1 of the found substring in the source string.
 * Returns NULL if no word found (in which case buf, bytelen, charlen not set)
 *
 * If the found word is bounded by non-word characters or string boundaries
 * then this function will include corresponding padding spaces into buf.
 */
static const char* get_wildcard_part(const char* str, int lenstr, char* buf, int* bytelen, int* charlen)
{
    const char* beginword = str;
    const char* endword = NULL;
#endif /* PG_TRGM_STAGED_UPGRADE */
    char* s = buf;
    bool in_leading_wildcard_meta = false;
    bool in_trailing_wildcard_meta = false;
    bool in_escape = false;
    int clen;

    /*
     * Find the first word character, remembering whether preceding character
     * was wildcard meta-character.  Note that the in_escape state persists
     * from this loop to the next one, since we may exit at a word character
     * that is in_escape.
     */
    while (beginword - str < lenstr) {
        if (in_escape) {
#if defined(PG_TRGM_STAGED_UPGRADE)
            if (IsWordCharacter(beginword)) {
                break;
            }
#else
            if (iswordchr(beginword))
                break;
#endif /* PG_TRGM_STAGED_UPGRADE */
            in_escape = false;
            in_leading_wildcard_meta = false;
        } else {
            if (ISESCAPECHAR(beginword)) {
                in_escape = true;
#if defined(PG_TRGM_STAGED_UPGRADE)
            } else if (IsWildcardCharacter(beginword)) {
                in_leading_wildcard_meta = true;
            } else if (IsWordCharacter(beginword)) {
#else
            } else if (ISWILDCARDCHAR(beginword)) {
                in_leading_wildcard_meta = true;
            } else if (iswordchr(beginword)) {
#endif /* PG_TRGM_STAGED_UPGRADE */
                break;
            } else {
                in_leading_wildcard_meta = false;
            }
        }
        beginword += pg_mblen(beginword);
    }

    /*
     * Handle string end.
     */
    if (beginword - str >= lenstr)
        return NULL;

    /*
     * Add left padding spaces if preceding character wasn't wildcard
     * meta-character.
     */
    *charlen = 0;
    if (!in_leading_wildcard_meta) {
        if (LPADDING > 0) {
            *s++ = ' ';
            (*charlen)++;
            if (LPADDING > 1) {
                *s++ = ' ';
                (*charlen)++;
            }
        }
    }

    /*
     * Copy data into buf until wildcard meta-character, non-word character or
     * string boundary.  Strip escapes during copy.
     */
    endword = beginword;
    while (endword - str < lenstr) {
        clen = pg_mblen(endword);
        if (in_escape) {
#if defined(PG_TRGM_STAGED_UPGRADE)
            if (IsWordCharacter(endword)) {
                errno_t copyRc = memcpy_s(s, bufferSize - (s - buf), endword, clen);
                securec_check(copyRc, "", "");
#else
            if (iswordchr(endword)) {
                memcpy(s, endword, clen);
#endif /* PG_TRGM_STAGED_UPGRADE */
                (*charlen)++;
                s += clen;
            } else {
#if defined(PG_TRGM_STAGED_UPGRADE)
                /*
                 * Back up endword to the escape character when stopping at an
                 * escaped char, so that subsequent get_wildcard_part will
                 * restart from the escape character.  We assume here that
                 * escape chars are single-byte.
                 */
#else
                /*
                 * Back up endword to the escape character when stopping at
                 * an escaped char, so that subsequent get_wildcard_part will
                 * restart from the escape character.  We assume here that
                 * escape chars are single-byte.
                 */
#endif /* PG_TRGM_STAGED_UPGRADE */
                endword--;
                break;
            }
            in_escape = false;
        } else {
            if (ISESCAPECHAR(endword)) {
                in_escape = true;
#if defined(PG_TRGM_STAGED_UPGRADE)
            } else if (IsWildcardCharacter(endword)) {
                in_trailing_wildcard_meta = true;
                break;
            } else if (IsWordCharacter(endword)) {
                errno_t copyRc = memcpy_s(s, bufferSize - (s - buf), endword, clen);
                securec_check(copyRc, "", "");
#else
            } else if (ISWILDCARDCHAR(endword)) {
                in_trailing_wildcard_meta = true;
                break;
            } else if (iswordchr(endword)) {
                memcpy(s, endword, clen);
#endif /* PG_TRGM_STAGED_UPGRADE */
                (*charlen)++;
                s += clen;
            } else {
                break;
            }
        }
        endword += clen;
    }

    /*
     * Add right padding spaces if next character isn't wildcard
     * meta-character.
     */
    if (!in_trailing_wildcard_meta) {
        if (RPADDING > 0) {
            *s++ = ' ';
            (*charlen)++;
            if (RPADDING > 1) {
                *s++ = ' ';
                (*charlen)++;
            }
        }
    }

    *bytelen = s - buf;
    return endword;
}

/*
 * Generates trigrams for wildcard search string.
 *
 * Returns array of trigrams that must occur in any string that matches the
 * wildcard string.  For example, given pattern "a%bcd%" the trigrams
 * " a", "bcd" would be extracted.
 */
#if defined(PG_TRGM_STAGED_UPGRADE)
TRGM* GenerateWildcardTrgm(const char* str, int slen)
{
    TRGM* trg;
    char* buf;
    char* buf2;
    trgm* tptr;
    int len, charlen, bytelen;
    const char* eword;

    ProtectOutOfMem(slen);

    trg =
        (TRGM*)palloc(TRGMHDRSIZE + sizeof(trgm) * (slen / TRGM_WORD_ALLOCATION_DIVISOR + 1) * TRIGRAM_CHARACTER_COUNT);
    trg->flag = ARRKEY;
    SET_VARSIZE(trg, TRGMHDRSIZE);
    if (slen + LPADDING + RPADDING < TRIGRAM_CHARACTER_COUNT || slen == 0) {
#else
TRGM* generate_wildcard_trgm(const char* str, int slen)
{
    TRGM* trg = NULL;
    char *buf = NULL;
    char *buf2 = NULL;
    trgm* tptr = NULL;
    int len, charlen, bytelen;
    const char* eword = NULL;

    trg = (TRGM*)palloc(TRGMHDRSIZE + sizeof(trgm) * (slen / 2 + 1) * 3);
    trg->flag = ARRKEY;
    SET_VARSIZE(trg, TRGMHDRSIZE);

    if (slen + LPADDING + RPADDING < 3 || slen == 0) {
#endif /* PG_TRGM_STAGED_UPGRADE */
        return trg;
    }

    tptr = GETARR(trg);

#if defined(PG_TRGM_STAGED_UPGRADE)
    /* Allocate a buffer for blank-padded, but not yet case-folded, words */
    Size bufferSize = (Size)slen + TRGM_MULTIBYTE_BUFFER_PADDING;
    buf = (char*)palloc(bufferSize);
#else
    buf = (char*)palloc(sizeof(char) * (slen + 4));
#endif /* PG_TRGM_STAGED_UPGRADE */

    /*
     * Extract trigrams from each substring extracted by get_wildcard_part.
     */
    eword = str;
#if defined(PG_TRGM_STAGED_UPGRADE)
    while ((eword = GetWildcardPart(eword, slen - (eword - str), buf, bufferSize, &bytelen, &charlen)) != NULL) {
#else
    while ((eword = get_wildcard_part(eword, slen - (eword - str), buf, &bytelen, &charlen)) != NULL) {
#endif /* PG_TRGM_STAGED_UPGRADE */
#ifdef IGNORECASE
        buf2 = lowerstr_with_len(buf, bytelen);
        bytelen = strlen(buf2);
#else
        buf2 = buf;
#endif

        /*
         * count trigrams
         */
#if defined(PG_TRGM_STAGED_UPGRADE)
        tptr = MakeTrigrams(tptr, buf2, bytelen, charlen);

#else
        tptr = make_trigrams(tptr, buf2, bytelen, charlen);
#endif /* PG_TRGM_STAGED_UPGRADE */
#ifdef IGNORECASE
        pfree(buf2);
#endif
    }

    pfree(buf);
#if !defined(PG_TRGM_STAGED_UPGRADE)

#endif /* PG_TRGM_STAGED_UPGRADE */
    if ((len = tptr - GETARR(trg)) == 0)
        return trg;

    /*
     * Make trigrams unique.
     */
#if defined(PG_TRGM_STAGED_UPGRADE)
    if (len > 1) {
        qsort(GETARR(trg), len, sizeof(trgm), CompTrgm);
        len = Qunique(GETARR(trg), len, sizeof(trgm), CompTrgm);
#else
    if (len > 0) {
        qsort((void*)GETARR(trg), len, sizeof(trgm), comp_trgm);
        len = unique_array(GETARR(trg), len);
#endif /* PG_TRGM_STAGED_UPGRADE */
    }

    SET_VARSIZE(trg, CALCGTSIZE(ARRKEY, len));

    return trg;
}

uint32 trgm2int(trgm* ptr)
{
    uint32 val = 0;

    val |= *(((unsigned char*)ptr));
    val <<= 8;
    val |= *(((unsigned char*)ptr) + 1);
    val <<= 8;
    val |= *(((unsigned char*)ptr) + 2);

    return val;
}

Datum show_trgm(PG_FUNCTION_ARGS)
{
#if defined(PG_TRGM_STAGED_UPGRADE)
    text* in = PG_GETARG_TEXT_PP(0);
    TRGM* trg;
    Datum* d;
    ArrayType* a;
    trgm* ptr;
    int i;

    trg = GenerateTrgm(VARDATA_ANY(in), VARSIZE_ANY_EXHDR(in));
#else
    text* in = PG_GETARG_TEXT_P(0);
    TRGM* trg = NULL;
    Datum* d = NULL;
    ArrayType* a = NULL;
    trgm* ptr = NULL;
    int i;
    const int bufsize = 12;

    trg = generate_trgm(VARDATA(in), VARSIZE(in) - VARHDRSZ);
#endif /* PG_TRGM_STAGED_UPGRADE */
    d = (Datum*)palloc(sizeof(Datum) * (1 + ARRNELEM(trg)));

    for (i = 0, ptr = GETARR(trg); i < ARRNELEM(trg); i++, ptr++) {
#if defined(PG_TRGM_STAGED_UPGRADE)
        text* item = (text*)palloc(
            VARHDRSZ + Max(TRGM_HEX_BUFFER_SIZE, pg_database_encoding_max_length() * TRIGRAM_CHARACTER_COUNT));
        if (pg_database_encoding_max_length() > 1 && !ISPRINTABLETRGM(ptr)) {
            int trigramPrintRc =
                snprintf_s(VARDATA(item), TRGM_HEX_BUFFER_SIZE, TRGM_HEX_BUFFER_SIZE - 1, "0x%06x", trgm2int(ptr));
            securec_check_ss(trigramPrintRc, "", "");
#else
        text* item = (text*)palloc(VARHDRSZ + Max(bufsize, pg_database_encoding_max_length() * 3));

        if (pg_database_encoding_max_length() > 1 && !ISPRINTABLETRGM(ptr)) {
            int rc = snprintf_s(VARDATA(item), bufsize, bufsize - 1, "0x%06x", trgm2int(ptr));
            securec_check_ss(rc, "", "");
#endif /* PG_TRGM_STAGED_UPGRADE */
            SET_VARSIZE(item, VARHDRSZ + strlen(VARDATA(item)));
        } else {
            SET_VARSIZE(item, VARHDRSZ + 3);
            CPTRGM(VARDATA(item), ptr);
        }
        d[i] = PointerGetDatum(item);
    }

    a = construct_array(d, ARRNELEM(trg), TEXTOID, -1, false, 'i');

    for (i = 0; i < ARRNELEM(trg); i++)
        pfree(DatumGetPointer(d[i]));

    pfree(d);
    pfree(trg);
    PG_FREE_IF_COPY(in, 0);

    PG_RETURN_POINTER(a);
}

#if defined(PG_TRGM_STAGED_UPGRADE)
float4 cnt_sml(TRGM* trg1, TRGM* trg2, bool inexact)
#else
float4 cnt_sml(TRGM* trg1, TRGM* trg2)
#endif /* PG_TRGM_STAGED_UPGRADE */
{
    trgm *ptr1, *ptr2;
    int count = 0;
    int len1, len2;

    ptr1 = GETARR(trg1);
    ptr2 = GETARR(trg2);

    len1 = ARRNELEM(trg1);
    len2 = ARRNELEM(trg2);

    /* explicit test is needed to avoid 0/0 division when both lengths are 0 */
    if (len1 <= 0 || len2 <= 0)
        return (float4)0.0;

    while (ptr1 - GETARR(trg1) < len1 && ptr2 - GETARR(trg2) < len2) {
        int res = CMPTRGM(ptr1, ptr2);
#if !defined(PG_TRGM_STAGED_UPGRADE)

#endif /* PG_TRGM_STAGED_UPGRADE */
        if (res < 0)
            ptr1++;
        else if (res > 0)
            ptr2++;
        else {
            ptr1++;
            ptr2++;
            count++;
        }
    }

#if defined(PG_TRGM_STAGED_UPGRADE)
    /*
     * If inexact then len2 is equal to count, because we don't know actual
     * length of second string in inexact search and we can assume that count
     * is a lower bound of len2.
     */
    return CalcSimilarity(count, len1, inexact ? count : len2);
#else
#ifdef DIVUNION
    return ((float4)count) / ((float4)(len1 + len2 - count));
#else
    return ((float4)count) / ((float4)((len1 > len2) ? len1 : len2));
#endif
#endif /* PG_TRGM_STAGED_UPGRADE */
}

/*
 * Returns whether trg2 contains all trigrams in trg1.
 * This relies on the trigram arrays being sorted.
 */
#if defined(PG_TRGM_STAGED_UPGRADE)
bool TrgmContainedBy(TRGM* trg1, TRGM* trg2)
#else
bool trgm_contained_by(TRGM* trg1, TRGM* trg2)
#endif /* PG_TRGM_STAGED_UPGRADE */
{
    trgm *ptr1, *ptr2;
    int len1, len2;

    ptr1 = GETARR(trg1);
    ptr2 = GETARR(trg2);

    len1 = ARRNELEM(trg1);
    len2 = ARRNELEM(trg2);

    while (ptr1 - GETARR(trg1) < len1 && ptr2 - GETARR(trg2) < len2) {
        int res = CMPTRGM(ptr1, ptr2);
#if !defined(PG_TRGM_STAGED_UPGRADE)

#endif /* PG_TRGM_STAGED_UPGRADE */
        if (res < 0)
            return false;
        else if (res > 0)
            ptr2++;
        else {
            ptr1++;
            ptr2++;
        }
    }
    if (ptr1 - GETARR(trg1) < len1)
        return false;
    else
        return true;
}

#if defined(PG_TRGM_STAGED_UPGRADE)
/*
 * Return a palloc'd boolean array showing, for each trigram in "query",
 * whether it is present in the trigram array "key".
 * This relies on the "key" array being sorted, but "query" need not be.
 */
bool* TrgmPresenceMap(TRGM* query, TRGM* key)
{
    bool* result;
    trgm* ptrq = GETARR(query);
    trgm* ptrk = GETARR(key);
    int lenq = ARRNELEM(query);
    int lenk = ARRNELEM(key);
    int i;

    result = (bool*)palloc0(lenq * sizeof(bool));

    /* for each query trigram, do a binary search in the key array */
    for (i = 0; i < lenq; i++) {
        int lo = 0;
        int hi = lenk;

        while (lo < hi) {
            int mid = (lo + hi) / 2;
            int res = CMPTRGM(ptrq, ptrk + mid);
            if (res < 0) {
                hi = mid;
            } else if (res > 0) {
                lo = mid + 1;
            } else {
                result[i] = true;
                break;
            }
        }
        ptrq++;
    }

    return result;
}

Datum similarity(PG_FUNCTION_ARGS)
{
    text* in1 = PG_GETARG_TEXT_PP(0);
    text* in2 = PG_GETARG_TEXT_PP(1);
#else
Datum similarity(PG_FUNCTION_ARGS)
{
    text* in1 = PG_GETARG_TEXT_P(0);
    text* in2 = PG_GETARG_TEXT_P(1);
#endif /* PG_TRGM_STAGED_UPGRADE */
    TRGM *trg1, *trg2;
    float4 res;

#if defined(PG_TRGM_STAGED_UPGRADE)
    trg1 = GenerateTrgm(VARDATA_ANY(in1), VARSIZE_ANY_EXHDR(in1));
    trg2 = GenerateTrgm(VARDATA_ANY(in2), VARSIZE_ANY_EXHDR(in2));

    res = cnt_sml(trg1, trg2, false);
#else
    trg1 = generate_trgm(VARDATA(in1), VARSIZE(in1) - VARHDRSZ);
    trg2 = generate_trgm(VARDATA(in2), VARSIZE(in2) - VARHDRSZ);

    res = cnt_sml(trg1, trg2);
#endif /* PG_TRGM_STAGED_UPGRADE */

    pfree(trg1);
    pfree(trg2);
    PG_FREE_IF_COPY(in1, 0);
    PG_FREE_IF_COPY(in2, 1);

#if defined(PG_TRGM_STAGED_UPGRADE)
    PG_RETURN_FLOAT4(res);
}

Datum word_similarity(PG_FUNCTION_ARGS)
{
    text* in1 = PG_GETARG_TEXT_PP(0);
    text* in2 = PG_GETARG_TEXT_PP(1);
    float4 res;

    res = calc_word_similarity(VARDATA_ANY(in1), VARSIZE_ANY_EXHDR(in1), VARDATA_ANY(in2), VARSIZE_ANY_EXHDR(in2), 0);

    PG_FREE_IF_COPY(in1, 0);
    PG_FREE_IF_COPY(in2, 1);
    PG_RETURN_FLOAT4(res);
}

Datum strict_word_similarity(PG_FUNCTION_ARGS)
{
    text* in1 = PG_GETARG_TEXT_PP(0);
    text* in2 = PG_GETARG_TEXT_PP(1);
    float4 res;

    res = calc_word_similarity(VARDATA_ANY(in1), VARSIZE_ANY_EXHDR(in1), VARDATA_ANY(in2), VARSIZE_ANY_EXHDR(in2),
                               WORD_SIMILARITY_STRICT);

    PG_FREE_IF_COPY(in1, 0);
    PG_FREE_IF_COPY(in2, 1);
#endif /* PG_TRGM_STAGED_UPGRADE */
    PG_RETURN_FLOAT4(res);
}

Datum similarity_dist(PG_FUNCTION_ARGS)
{
    float4 res = DatumGetFloat4(DirectFunctionCall2(similarity, PG_GETARG_DATUM(0), PG_GETARG_DATUM(1)));

    PG_RETURN_FLOAT4(1.0 - res);
}

Datum similarity_op(PG_FUNCTION_ARGS)
{
    float4 res = DatumGetFloat4(DirectFunctionCall2(similarity, PG_GETARG_DATUM(0), PG_GETARG_DATUM(1)));

#if defined(PG_TRGM_STAGED_UPGRADE)
    PG_RETURN_BOOL(res >= similarity_threshold);
}

Datum word_similarity_op(PG_FUNCTION_ARGS)
{
    text* in1 = PG_GETARG_TEXT_PP(0);
    text* in2 = PG_GETARG_TEXT_PP(1);
    float4 res;

    res = calc_word_similarity(VARDATA_ANY(in1), VARSIZE_ANY_EXHDR(in1), VARDATA_ANY(in2), VARSIZE_ANY_EXHDR(in2),
                               WORD_SIMILARITY_CHECK_ONLY);

    PG_FREE_IF_COPY(in1, 0);
    PG_FREE_IF_COPY(in2, 1);
    PG_RETURN_BOOL(res >= word_similarity_threshold);
}

Datum word_similarity_commutator_op(PG_FUNCTION_ARGS)
{
    text* in1 = PG_GETARG_TEXT_PP(0);
    text* in2 = PG_GETARG_TEXT_PP(1);
    float4 res;

    res = calc_word_similarity(VARDATA_ANY(in2), VARSIZE_ANY_EXHDR(in2), VARDATA_ANY(in1), VARSIZE_ANY_EXHDR(in1),
                               WORD_SIMILARITY_CHECK_ONLY);

    PG_FREE_IF_COPY(in1, 0);
    PG_FREE_IF_COPY(in2, 1);
    PG_RETURN_BOOL(res >= word_similarity_threshold);
}

Datum word_similarity_dist_op(PG_FUNCTION_ARGS)
{
    text* in1 = PG_GETARG_TEXT_PP(0);
    text* in2 = PG_GETARG_TEXT_PP(1);
    float4 res;

    res = calc_word_similarity(VARDATA_ANY(in1), VARSIZE_ANY_EXHDR(in1), VARDATA_ANY(in2), VARSIZE_ANY_EXHDR(in2), 0);

    PG_FREE_IF_COPY(in1, 0);
    PG_FREE_IF_COPY(in2, 1);
    PG_RETURN_FLOAT4(1.0 - res);
}

Datum word_similarity_dist_commutator_op(PG_FUNCTION_ARGS)
{
    text* in1 = PG_GETARG_TEXT_PP(0);
    text* in2 = PG_GETARG_TEXT_PP(1);
    float4 res;

    res = calc_word_similarity(VARDATA_ANY(in2), VARSIZE_ANY_EXHDR(in2), VARDATA_ANY(in1), VARSIZE_ANY_EXHDR(in1), 0);

    PG_FREE_IF_COPY(in1, 0);
    PG_FREE_IF_COPY(in2, 1);
    PG_RETURN_FLOAT4(1.0 - res);
}

Datum strict_word_similarity_op(PG_FUNCTION_ARGS)
{
    text* in1 = PG_GETARG_TEXT_PP(0);
    text* in2 = PG_GETARG_TEXT_PP(1);
    float4 res;

    res = calc_word_similarity(VARDATA_ANY(in1), VARSIZE_ANY_EXHDR(in1), VARDATA_ANY(in2), VARSIZE_ANY_EXHDR(in2),
                               WORD_SIMILARITY_CHECK_ONLY | WORD_SIMILARITY_STRICT);

    PG_FREE_IF_COPY(in1, 0);
    PG_FREE_IF_COPY(in2, 1);
    PG_RETURN_BOOL(res >= strict_word_similarity_threshold);
}

Datum strict_word_similarity_commutator_op(PG_FUNCTION_ARGS)
{
    text* in1 = PG_GETARG_TEXT_PP(0);
    text* in2 = PG_GETARG_TEXT_PP(1);
    float4 res;

    res = calc_word_similarity(VARDATA_ANY(in2), VARSIZE_ANY_EXHDR(in2), VARDATA_ANY(in1), VARSIZE_ANY_EXHDR(in1),
                               WORD_SIMILARITY_CHECK_ONLY | WORD_SIMILARITY_STRICT);

    PG_FREE_IF_COPY(in1, 0);
    PG_FREE_IF_COPY(in2, 1);
    PG_RETURN_BOOL(res >= strict_word_similarity_threshold);
}

Datum strict_word_similarity_dist_op(PG_FUNCTION_ARGS)
{
    text* in1 = PG_GETARG_TEXT_PP(0);
    text* in2 = PG_GETARG_TEXT_PP(1);
    float4 res;

    res = calc_word_similarity(VARDATA_ANY(in1), VARSIZE_ANY_EXHDR(in1), VARDATA_ANY(in2), VARSIZE_ANY_EXHDR(in2),
                               WORD_SIMILARITY_STRICT);

    PG_FREE_IF_COPY(in1, 0);
    PG_FREE_IF_COPY(in2, 1);
    PG_RETURN_FLOAT4(1.0 - res);
}

Datum strict_word_similarity_dist_commutator_op(PG_FUNCTION_ARGS)
{
    text* in1 = PG_GETARG_TEXT_PP(0);
    text* in2 = PG_GETARG_TEXT_PP(1);
    float4 res;

    res = calc_word_similarity(VARDATA_ANY(in2), VARSIZE_ANY_EXHDR(in2), VARDATA_ANY(in1), VARSIZE_ANY_EXHDR(in1),
                               WORD_SIMILARITY_STRICT);

    PG_FREE_IF_COPY(in1, 0);
    PG_FREE_IF_COPY(in2, 1);
    PG_RETURN_FLOAT4(1.0 - res);
}
#else
    PG_RETURN_BOOL(res >= trgm_limit);
}
#endif /* PG_TRGM_STAGED_UPGRADE */
