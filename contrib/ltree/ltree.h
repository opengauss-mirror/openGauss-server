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

/* contrib/ltree/ltree.h */

#ifndef __LTREE_H__
#define __LTREE_H__

#include "fmgr.h"
#include "miscadmin.h"
#include "ltree_opengauss.h"
#include "tsearch/ts_locale.h"
#include "utils/memutils.h"

/* ltree */

/*
 * We want the maximum length of a label to be encoding-independent, so
 * set it somewhat arbitrarily at 1000 characters (not bytes), while using
 * uint16 fields to hold the byte length.
 */
#define LTREE_LABEL_MAX_CHARS 1000

/*
 * LOWER_NODE used to be defined in the Makefile via the compile flags.
 * However the MSVC build scripts neglected to do the same which resulted in
 * MSVC builds not using LOWER_NODE.  Since then, the MSVC scripts have been
 * modified to look for -D compile flags in Makefiles, so here, in order to
 * get the historic behavior of LOWER_NODE not being defined on MSVC, we only
 * define it when not building in that environment.  This is important as we
 * want to maintain the same LOWER_NODE behavior after a pg_upgrade.
 */
#ifndef _MSC_VER
#define LOWER_NODE
#endif

typedef struct {
    uint16 len; /* label string length in bytes */
    char name[FLEXIBLE_ARRAY_MEMBER];
} ltree_level;

#define LEVEL_HDRSIZE (offsetof(ltree_level, name))
#define LEVEL_NEXT(x) ((ltree_level*)(((char*)(x)) + MAXALIGN(((ltree_level*)(x))->len + LEVEL_HDRSIZE)))

typedef struct {
    int32 vlLen;     /* varlena header (do not touch directly!) */
    uint16 numlevel; /* number of labels */
    /* Array of maxalign'd ltree_level structs follows: */
    char data[FLEXIBLE_ARRAY_MEMBER];
} ltree;

#define LTREE_HDRSIZE MAXALIGN(offsetof(ltree, data))
#define LTREE_FIRST(x) ((ltree_level*)(((char*)(x)) + LTREE_HDRSIZE))
#define LTREE_MAX_LEVELS PG_UINT16_MAX /* ltree.numlevel is uint16 */

/* lquery */

/* lquery_variant: one branch of some OR'ed alternatives */
typedef struct {
    int32 val;  /* CRC of label string */
    uint16 len; /* label string length in bytes */
    uint8 flag; /* see LVAR_xxx flags below */
    char name[FLEXIBLE_ARRAY_MEMBER];
} lquery_variant;

/*
 * Note: these macros contain too many MAXALIGN calls and so will sometimes
 * overestimate the space needed for an lquery_variant.  However, we can't
 * change it without breaking on-disk compatibility for lquery.
 */
#define LVAR_HDRSIZE MAXALIGN(offsetof(lquery_variant, name))
#define LVAR_NEXT(x) ((lquery_variant*)(((char*)(x)) + MAXALIGN(((lquery_variant*)(x))->len) + LVAR_HDRSIZE))

#define LVAR_ANYEND 0x01    /* '*' flag: prefix match */
#define LVAR_INCASE 0x02    /* '@' flag: case-insensitive match */
#define LVAR_SUBLEXEME 0x04 /* '%' flag: word-wise match */

/*
 * In an lquery_level, "flag" contains the union of the variants' flags
 * along with possible LQL_xxx flags; so those bit sets can't overlap.
 *
 * "low" and "high" are nominally the minimum and maximum number of matches.
 * However, for backwards compatibility with pre-v13 on-disk lqueries,
 * non-'*' levels (those with numvar > 0) only have valid low/high if the
 * LQL_COUNT flag is set; otherwise those fields are zero, but the behavior
 * is as if they were both 1.
 */
typedef struct {
    uint16 totallen; /* total length of this level, in bytes */
    uint16 flag;     /* see LQL_xxx and LVAR_xxx flags */
    uint16 numvar;   /* number of variants; 0 means '*' */
    uint16 low;      /* minimum repeat count */
    uint16 high;     /* maximum repeat count */
    /* Array of maxalign'd lquery_variant structs follows: */
    char variants[FLEXIBLE_ARRAY_MEMBER];
} lquery_level;

#define LQL_HDRSIZE MAXALIGN(offsetof(lquery_level, variants))
#define LQL_NEXT(x) ((lquery_level*)(((char*)(x)) + MAXALIGN(((lquery_level*)(x))->totallen)))
#define LQL_FIRST(x) ((lquery_variant*)(((char*)(x)) + LQL_HDRSIZE))

#define LQL_NOT 0x10   /* level has '!' (NOT) prefix */
#define LQL_COUNT 0x20 /* level is non-'*' and has repeat counts */

#ifdef LOWER_NODE
#define FLG_CANLOOKSIGN(x) (((x) & (LQL_NOT | LVAR_ANYEND | LVAR_SUBLEXEME)) == 0)
#else
#define FLG_CANLOOKSIGN(x) (((x) & (LQL_NOT | LVAR_ANYEND | LVAR_SUBLEXEME | LVAR_INCASE)) == 0)
#endif
#define LQL_CANLOOKSIGN(x) FLG_CANLOOKSIGN(((lquery_level*)(x))->flag)

typedef struct {
    int32 vlLen;      /* varlena header (do not touch directly!) */
    uint16 numlevel;  /* number of lquery_levels */
    uint16 firstgood; /* number of leading simple-match levels */
    uint16 flag;      /* see LQUERY_xxx flags below */
    /* Array of maxalign'd lquery_level structs follows: */
    char data[FLEXIBLE_ARRAY_MEMBER];
} lquery;

#define LQUERY_HDRSIZE MAXALIGN(offsetof(lquery, data))
#define LQUERY_FIRST(x) ((lquery_level*)(((char*)(x)) + LQUERY_HDRSIZE))
#define LQUERY_MAX_LEVELS PG_UINT16_MAX /* lquery.numlevel is uint16 */

#define LQUERY_HASNOT 0x01

/* valid label chars are alphanumerics, underscores and hyphens */
static inline bool IsLabel(const char* character)
{
    return IsAlphaNumeric(character) || t_iseq(character, '_') || t_iseq(character, '-');
}

/* full text query */

/*
 * item in polish notation with back link
 * to left operand
 */
typedef struct ITEM {
    int16 type;
    int16 left;
    int32 val;
    uint8 flag;
    /* user-friendly value */
    uint8 length;
    uint16 distance;
} ITEM;

/*
 *Storage:
 *		(len)(size)(array of ITEM)(array of operand in user-friendly form)
 */
typedef struct {
    int32 vlLen; /* varlena header (do not touch directly!) */
    int32 size;
    char data[FLEXIBLE_ARRAY_MEMBER];
} ltxtquery;

#define HDRSIZEQT MAXALIGN(VARHDRSZ + sizeof(int32))
#define COMPUTESIZE(size, lenofoperand) (HDRSIZEQT + (size) * sizeof(ITEM) + (lenofoperand))
#define LTXTQUERY_TOO_BIG(size, lenofoperand) ((size) > (MaxAllocSize - HDRSIZEQT - (lenofoperand)) / sizeof(ITEM))
#define GETQUERY(x) (ITEM*)((char*)(x) + HDRSIZEQT)
#define GETOPERAND(x) ((char*)GETQUERY(x) + ((ltxtquery*)x)->size * sizeof(ITEM))

#define ISOPERATOR(x) ((x) == '!' || (x) == '&' || (x) == '|' || (x) == '(' || (x) == ')')

#define END 0
#define ERR 1
#define VAL 2
#define OPR 3
#define OPEN 4
#define CLOSE 5
#define VALTRUE 6 /* for stop words */
#define VALFALSE 7

/* use in array iterator */
extern "C" Datum ltree_isparent(PG_FUNCTION_ARGS);
extern "C" Datum ltree_risparent(PG_FUNCTION_ARGS);
extern "C" Datum ltq_regex(PG_FUNCTION_ARGS);
extern "C" Datum ltq_rregex(PG_FUNCTION_ARGS);
extern "C" Datum lt_q_regex(PG_FUNCTION_ARGS);
extern "C" Datum lt_q_rregex(PG_FUNCTION_ARGS);
extern "C" Datum ltxtq_exec(PG_FUNCTION_ARGS);
extern "C" Datum ltxtq_rexec(PG_FUNCTION_ARGS);
extern "C" Datum _ltq_regex(PG_FUNCTION_ARGS);
extern "C" Datum _ltq_rregex(PG_FUNCTION_ARGS);
extern "C" Datum _lt_q_regex(PG_FUNCTION_ARGS);
extern "C" Datum _lt_q_rregex(PG_FUNCTION_ARGS);
extern "C" Datum _ltxtq_exec(PG_FUNCTION_ARGS);
extern "C" Datum _ltxtq_rexec(PG_FUNCTION_ARGS);
extern "C" Datum _ltree_isparent(PG_FUNCTION_ARGS);
extern "C" Datum _ltree_risparent(PG_FUNCTION_ARGS);

/* Concatenation functions */
extern "C" Datum ltree_addltree(PG_FUNCTION_ARGS);
extern "C" Datum ltree_addtext(PG_FUNCTION_ARGS);
extern "C" Datum ltree_textadd(PG_FUNCTION_ARGS);

/* Util function */
extern "C" Datum ltree_in(PG_FUNCTION_ARGS);

template <typename Context>
static bool LtreeExecute(ITEM* curitem, Context* checkval, bool calcnot, bool (*chkcond)(Context*, ITEM*))
{
    /* Recursive expression evaluation retains the backend's stack guard. */
    check_stack_depth();
    if (curitem->type == VAL) {
        return chkcond(checkval, curitem);
    } else if (curitem->val == (int32)'!') {
        return calcnot ? !LtreeExecute(curitem + 1, checkval, calcnot, chkcond) : true;
    } else if (curitem->val == (int32)'&') {
        if (LtreeExecute(curitem + curitem->left, checkval, calcnot, chkcond)) {
            return LtreeExecute(curitem + 1, checkval, calcnot, chkcond);
        }
        return false;
    }
    if (LtreeExecute(curitem + curitem->left, checkval, calcnot, chkcond)) {
        return true;
    }
    return LtreeExecute(curitem + 1, checkval, calcnot, chkcond);
}

int LtreeCompare(const ltree* a, const ltree* b);
bool InnerIsparent(const ltree* c, const ltree* p);
bool CompareSubnode(ltree_level* t, char* qn, int len, int (*cmpptr)(const char*, const char*, size_t), bool anyend);
ltree* LcaInner(ltree** a, int len);
int LtreeStrncasecmp(const char* a, const char* b, size_t s);

/* fmgr macros for ltree objects */
static inline ltree* DatumGetLtreeP(Datum value)
{
    return (ltree*)PG_DETOAST_DATUM(value);
}
static inline ltree* DatumGetLtreePCopy(Datum value)
{
    return (ltree*)PG_DETOAST_DATUM_COPY(value);
}
static inline ltree* GetLtreeArgument(FunctionCallInfo fcinfo, int argument)
{
    return DatumGetLtreeP(PG_GETARG_DATUM(argument));
}
static inline ltree* GetLtreeArgumentCopy(FunctionCallInfo fcinfo, int argument)
{
    return DatumGetLtreePCopy(PG_GETARG_DATUM(argument));
}

static inline lquery* DatumGetLqueryP(Datum value)
{
    return (lquery*)PG_DETOAST_DATUM(value);
}
static inline lquery* DatumGetLqueryPCopy(Datum value)
{
    return (lquery*)PG_DETOAST_DATUM_COPY(value);
}
static inline lquery* GetLqueryArgument(FunctionCallInfo fcinfo, int argument)
{
    return DatumGetLqueryP(PG_GETARG_DATUM(argument));
}
static inline lquery* GetLqueryArgumentCopy(FunctionCallInfo fcinfo, int argument)
{
    return DatumGetLqueryPCopy(PG_GETARG_DATUM(argument));
}

static inline ltxtquery* DatumGetLtxtqueryP(Datum value)
{
    return (ltxtquery*)PG_DETOAST_DATUM(value);
}
static inline ltxtquery* DatumGetLtxtqueryPCopy(Datum value)
{
    return (ltxtquery*)PG_DETOAST_DATUM_COPY(value);
}
static inline ltxtquery* GetLtxtqueryArgument(FunctionCallInfo fcinfo, int argument)
{
    return DatumGetLtxtqueryP(PG_GETARG_DATUM(argument));
}
static inline ltxtquery* GetLtxtqueryArgumentCopy(FunctionCallInfo fcinfo, int argument)
{
    return DatumGetLtxtqueryPCopy(PG_GETARG_DATUM(argument));
}

/* GiST support for ltree */

#define BITBYTE 8
static inline int SignatureBitCount(int length)
{
    return length * BITBYTE;
}
#define LTREE_SIGLEN_DEFAULT (2 * sizeof(int32))
static inline int LtreeSignatureLength(void)
{
    return LTREE_SIGLEN_DEFAULT;
}

typedef unsigned char* BITVECP;

#define GETBYTE(x, i) (*((BITVECP)(x) + (int)((i) / BITBYTE)))
#define GETBITBYTE(x, i) (((unsigned char)(x)) >> i & 0x01)
#define CLRBIT(x, i) GETBYTE(x, i) &= ~(0x01 << ((i) % BITBYTE))
/* tsearch also defines SETBIT; ltree uses its own byte-addressed form. */
#undef SETBIT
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

/*
 * type of index key for ltree. Tree are combined B-Tree and R-Tree
 * Storage:
 *	Leaf pages
 *		(len)(flag)(ltree)
 *	Non-Leaf
 *				 (len)(flag)(sign)(left_ltree)(right_ltree)
 *		ALLTRUE: (len)(flag)(left_ltree)(right_ltree)
 *
 */

typedef struct {
    int32 vlLen; /* varlena header (do not touch directly!) */
    uint32 flag;
    char data[FLEXIBLE_ARRAY_MEMBER];
} ltree_gist;

#define LTG_ONENODE 0x01
#define LTG_ALLTRUE 0x02
#define LTG_NORIGHT 0x04

#define LTG_HDRSIZE MAXALIGN(VARHDRSZ + sizeof(uint32))
#define LTG_SIGN(x) ((BITVECP)(((char*)(x)) + LTG_HDRSIZE))
#define LTG_NODE(x) ((ltree*)(((char*)(x)) + LTG_HDRSIZE))
#define LTG_ISONENODE(x) (((ltree_gist*)(x))->flag & LTG_ONENODE)
#define LTG_ISALLTRUE(x) (((ltree_gist*)(x))->flag & LTG_ALLTRUE)
#define LTG_ISNORIGHT(x) (((ltree_gist*)(x))->flag & LTG_NORIGHT)
static inline ltree* LtreeLeftNode(const ltree_gist* key, int length)
{
    return (ltree*)(((char*)key) + LTG_HDRSIZE + (LTG_ISALLTRUE(key) ? 0 : length));
}
static inline ltree* LtreeStoredRightNode(const ltree_gist* key, int length)
{
    return (ltree*)(((char*)LtreeLeftNode(key, length)) + VARSIZE(LtreeLeftNode(key, length)));
}
static inline ltree* LtreeRightNode(const ltree_gist* key, int length)
{
    return LTG_ISNORIGHT(key) ? LtreeLeftNode(key, length) : LtreeStoredRightNode(key, length);
}

static inline ltree* LtreeGetLeftNode(const ltree_gist* key, int length)
{
    return LTG_ISONENODE(key) ? LTG_NODE(key) : LtreeLeftNode(key, length);
}
static inline ltree* LtreeGetRightNode(const ltree_gist* key, int length)
{
    return LTG_ISONENODE(key) ? LTG_NODE(key) : LtreeRightNode(key, length);
}

extern ltree_gist* LtreeGistAlloc(bool isalltrue, BITVECP sign, int siglen, ltree* left, ltree* right);

/* GiST support for ltree[] */

#define LTREE_ASIGLEN_DEFAULT (7 * sizeof(int32))
static inline int LtreeArraySignatureLength(void)
{
    return LTREE_ASIGLEN_DEFAULT;
}
static inline int ArraySignatureBitCount(int length)
{
    return length * BITBYTE;
}

static inline unsigned int ArraySignatureHashValue(unsigned int value, int length)
{
    return value % ArraySignatureBitCount(length);
}
static inline void HashArraySignature(BITVECP sign, unsigned int value, int length)
{
    SETBIT(sign, ArraySignatureHashValue(value, length));
}

/* type of key is the same to ltree_gist */

#endif
