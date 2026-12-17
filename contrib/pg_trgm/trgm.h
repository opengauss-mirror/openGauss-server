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
 * contrib/pg_trgm/trgm.h
 */
#ifndef __TRGM_H__
#define __TRGM_H__

#include "access/gist.h"
#include "access/itup.h"
#include "access/skey.h"
#include "storage/buf/bufpage.h"

static const int TRIGRAM_CHARACTER_COUNT = 3;
static const int LAST_TRIGRAM_CHARACTER = TRIGRAM_CHARACTER_COUNT - 1;
static const int TRGM_HEX_BUFFER_SIZE = 12;
static const int TRGM_WORD_ALLOCATION_DIVISOR = 2;
static const int TRGM_MULTIBYTE_BUFFER_PADDING = 4;

/*
 * Options ... but note that trgm_regexp.c effectively assumes these values
 * of LPADDING and RPADDING.
 */
#define LPADDING 2
#define RPADDING 1
#define KEEPONLYALNUM
/*
 * Caution: IGNORECASE macro means that trigrams are case-insensitive.
 * If this macro is disabled, the ~* and ~~* operators must be removed from
 * the operator classes, because we can't handle case-insensitive wildcard
 * search with case-sensitive trigrams.  Failure to do this will result in
 * "cannot handle ~*(~~*) with case-sensitive trigrams" errors.
 */
#define IGNORECASE
#define DIVUNION

/* operator strategy numbers */
#define SimilarityStrategyNumber 1
#define DistanceStrategyNumber 2
#define LikeStrategyNumber 3
#define ILikeStrategyNumber 4
#define REG_EXP_STRATEGY_NUMBER 5
#define REG_EXP_I_CASE_STRATEGY_NUMBER 6
#define WORD_SIMILARITY_STRATEGY_NUMBER 7
#define WORD_DISTANCE_STRATEGY_NUMBER 8
#define STRICT_WORD_SIMILARITY_STRATEGY_NUMBER 9
#define STRICT_WORD_DISTANCE_STRATEGY_NUMBER 10
#define EQUAL_STRATEGY_NUMBER 11

typedef char trgm[3];

#define CMPCHAR(a, b) (((a) == (b)) ? 0 : (((a) < (b)) ? -1 : 1))
#define CMPPCHAR(a, b, i) CMPCHAR(*(((const char*)(a)) + i), *(((const char*)(b)) + i))
#define CMPTRGM(a, b) \
    (CMPPCHAR(a, b, 0) ? CMPPCHAR(a, b, 0) : (CMPPCHAR(a, b, 1) ? CMPPCHAR(a, b, 1) : CMPPCHAR(a, b, 2)))

#define CPTRGM(a, b)                               \
    do {                                           \
        *(((char*)(a)) + 0) = *(((char*)(b)) + 0); \
        *(((char*)(a)) + 1) = *(((char*)(b)) + 1); \
        *(((char*)(a)) + 2) = *(((char*)(b)) + 2); \
    } while (0)

#ifdef KEEPONLYALNUM
static inline bool IsWordCharacter(const char* character)
{
    return IsAlphaNumeric(character);
}
#define ISPRINTABLECHAR(a) \
    (isascii(*(unsigned char*)(a)) && (isalnum(*(unsigned char*)(a)) || *(unsigned char*)(a) == ' '))
#else
static inline bool IsWordCharacter(const char* character)
{
    return !t_isspace(character);
}
#define ISPRINTABLECHAR(a) (isascii(*(unsigned char*)(a)) && isprint(*(unsigned char*)(a)))
#endif
#define ISPRINTABLETRGM(t) \
    (ISPRINTABLECHAR(((char*)(t))) && ISPRINTABLECHAR(((char*)(t)) + 1) && ISPRINTABLECHAR(((char*)(t)) + 2))

#define ISESCAPECHAR(x) (*(x) == '\\') /* Wildcard escape character */
static inline bool IsWildcardCharacter(const char* character)
{
    return *character == '_' || *character == '%';
}

/* Trigram value with a varlena header. */
typedef struct {
    int32 vlLen; /* varlena header (do not touch directly!) */
    uint8 flag;
    char data[FLEXIBLE_ARRAY_MEMBER];
} TRGM;

#define TRGMHDRSIZE (VARHDRSZ + sizeof(uint8))

/* gist */
#define SIGLEN_DEFAULT (sizeof(int) * 3)
#define BITBYTE 8

static inline int SignatureBitCount(int length)
{
    return length * BITBYTE - 1;
}

typedef char* BITVECP;

#define GETBYTE(x, i) (*((BITVECP)(x) + (int)((i) / BITBYTE)))
#define GETBITBYTE(x, i) ((((char)(x)) >> (i)) & 0x01)
#define CLRBIT(x, i) GETBYTE(x, i) &= ~(0x01 << ((i) % BITBYTE))
#define SETBIT(x, i) GETBYTE(x, i) |= (0x01 << ((i) % BITBYTE))
#define GETBIT(x, i) ((GETBYTE(x, i) >> ((i) % BITBYTE)) & 0x01)

static inline unsigned int SignatureHashValue(unsigned int value, int length)
{
    return value % SignatureBitCount(length);
}
static inline void HashSignature(BITVECP sign, unsigned int value, int length)
{
    SETBIT(sign, SignatureHashValue(value, length));
}

#define ARRKEY 0x01
#define SIGNKEY 0x02
#define ALLISTRUE 0x04

#define ISARRKEY(x) (((TRGM*)x)->flag & ARRKEY)
#define ISSIGNKEY(x) (((TRGM*)x)->flag & SIGNKEY)
#define ISALLTRUE(x) (((TRGM*)x)->flag & ALLISTRUE)

#define CALCGTSIZE(flag, len) \
    (TRGMHDRSIZE + (((flag)&ARRKEY) ? ((len) * sizeof(trgm)) : (((flag)&ALLISTRUE) ? 0 : (len))))
#define GETSIGN(x) ((BITVECP)((char*)x + TRGMHDRSIZE))
#define GETARR(x) ((trgm*)((char*)x + TRGMHDRSIZE))
#define ARRNELEM(x) ((VARSIZE(x) - TRGMHDRSIZE) / sizeof(trgm))

/*
 * If DIVUNION is defined then similarity formula is:
 * count / (len1 + len2 - count)
 * else if DIVUNION is not defined then similarity formula is:
 * count / max(len1, len2)
 */
#ifdef DIVUNION
static inline float4 CalcSimilarity(int count, int leftLength, int rightLength)
{
    return static_cast<float4>(count) / static_cast<float4>(leftLength + rightLength - count);
}
#else
static inline float4 CalcSimilarity(int count, int leftLength, int rightLength)
{
    return static_cast<float4>(count) / static_cast<float4>(Max(leftLength, rightLength));
}
#endif

typedef struct TrgmPackedGraph TrgmPackedGraph;

extern THR_LOCAL double similarity_threshold;
extern THR_LOCAL double word_similarity_threshold;
extern THR_LOCAL double strict_word_similarity_threshold;

extern double index_strategy_get_limit(StrategyNumber strategy);
extern uint32 trgm2int(trgm* ptr);
extern void CompactTrigram(trgm* tptr, char* str, int bytelen);
extern TRGM* GenerateTrgm(char* str, int slen);
extern TRGM* GenerateWildcardTrgm(const char* str, int slen);
extern float4 cnt_sml(TRGM* trg1, TRGM* trg2, bool inexact);
extern bool TrgmContainedBy(TRGM* trg1, TRGM* trg2);
extern bool* TrgmPresenceMap(TRGM* query, TRGM* key);
extern TRGM* createTrgmNFA(text* text_re, Oid collation, TrgmPackedGraph** graph, MemoryContext rcontext);
extern bool TrigramsMatchGraph(TrgmPackedGraph* graph, bool* check);

#endif /* __TRGM_H__ */
