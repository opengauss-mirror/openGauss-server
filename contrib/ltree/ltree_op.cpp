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
 * op function for ltree
 * Teodor Sigaev <teodor@stack.net>
 * contrib/ltree/ltree_op.c
 */
#include "postgres.h"
#include "knl/knl_variable.h"

#include <ctype.h>

#include "access/htup.h"
#include "catalog/pg_statistic.h"
#include "access/hash.h"
#include "ltree.h"
#include "utils/builtins.h"
#include "utils/lsyscache.h"
#include "utils/selfuncs.h"

static const int LTREE_HASH_MULTIPLIER_SHIFT = 5;

PG_MODULE_MAGIC;

/* compare functions */
extern "C" Datum ltree_cmp(PG_FUNCTION_ARGS);
PG_FUNCTION_INFO_V1(ltree_cmp);
extern "C" Datum ltree_lt(PG_FUNCTION_ARGS);
PG_FUNCTION_INFO_V1(ltree_lt);
extern "C" Datum ltree_le(PG_FUNCTION_ARGS);
PG_FUNCTION_INFO_V1(ltree_le);
extern "C" Datum ltree_eq(PG_FUNCTION_ARGS);
PG_FUNCTION_INFO_V1(ltree_eq);
extern "C" Datum ltree_ne(PG_FUNCTION_ARGS);
PG_FUNCTION_INFO_V1(ltree_ne);
extern "C" Datum ltree_ge(PG_FUNCTION_ARGS);
PG_FUNCTION_INFO_V1(ltree_ge);
extern "C" Datum ltree_gt(PG_FUNCTION_ARGS);
PG_FUNCTION_INFO_V1(ltree_gt);
extern "C" Datum hash_ltree(PG_FUNCTION_ARGS);
PG_FUNCTION_INFO_V1(hash_ltree);
extern "C" Datum hash_ltree_extended(PG_FUNCTION_ARGS);
PG_FUNCTION_INFO_V1(hash_ltree_extended);
extern "C" Datum nlevel(PG_FUNCTION_ARGS);
PG_FUNCTION_INFO_V1(nlevel);
extern "C" Datum ltree_isparent(PG_FUNCTION_ARGS);
PG_FUNCTION_INFO_V1(ltree_isparent);
extern "C" Datum ltree_risparent(PG_FUNCTION_ARGS);
PG_FUNCTION_INFO_V1(ltree_risparent);
extern "C" Datum subltree(PG_FUNCTION_ARGS);
PG_FUNCTION_INFO_V1(subltree);
extern "C" Datum subpath(PG_FUNCTION_ARGS);
PG_FUNCTION_INFO_V1(subpath);
extern "C" Datum ltree_index(PG_FUNCTION_ARGS);
PG_FUNCTION_INFO_V1(ltree_index);
extern "C" Datum ltree_addltree(PG_FUNCTION_ARGS);
PG_FUNCTION_INFO_V1(ltree_addltree);
extern "C" Datum ltree_addtext(PG_FUNCTION_ARGS);
PG_FUNCTION_INFO_V1(ltree_addtext);
extern "C" Datum ltree_textadd(PG_FUNCTION_ARGS);
PG_FUNCTION_INFO_V1(ltree_textadd);
extern "C" Datum lca(PG_FUNCTION_ARGS);
PG_FUNCTION_INFO_V1(lca);
extern "C" Datum ltree2text(PG_FUNCTION_ARGS);
PG_FUNCTION_INFO_V1(ltree2text);
extern "C" Datum text2ltree(PG_FUNCTION_ARGS);
PG_FUNCTION_INFO_V1(text2ltree);
extern "C" Datum ltreeparentsel(PG_FUNCTION_ARGS);
PG_FUNCTION_INFO_V1(ltreeparentsel);

int LtreeCompare(const ltree* a, const ltree* b)
{
    ltree_level* al = LTREE_FIRST(a);
    ltree_level* bl = LTREE_FIRST(b);
    int an = a->numlevel;
    int bn = b->numlevel;

    while (an > 0 && bn > 0) {
        int res;

        if ((res = memcmp(al->name, bl->name, Min(al->len, bl->len))) == 0) {
            if (al->len != bl->len)
                return (al->len - bl->len) * 10 * (an + 1);
        } else {
            if (res < 0) {
                res = -1;
            } else {
                res = 1;
            }
            return res * 10 * (an + 1);
        }

        an--;
        bn--;
        al = LEVEL_NEXT(al);
        bl = LEVEL_NEXT(bl);
    }

    return (a->numlevel - b->numlevel) * 10 * (an + 1);
}

#define RUNCMP                              \
    ltree* a = GetLtreeArgument(fcinfo, 0); \
    ltree* b = GetLtreeArgument(fcinfo, 1); \
    int res = LtreeCompare(a, b);           \
    PG_FREE_IF_COPY(a, 0);                  \
    PG_FREE_IF_COPY(b, 1)

Datum ltree_cmp(PG_FUNCTION_ARGS)
{
    RUNCMP;
    PG_RETURN_INT32(res);
}

Datum ltree_lt(PG_FUNCTION_ARGS)
{
    RUNCMP;
    PG_RETURN_BOOL(res < 0);
}

Datum ltree_le(PG_FUNCTION_ARGS)
{
    RUNCMP;
    PG_RETURN_BOOL(res <= 0);
}

Datum ltree_eq(PG_FUNCTION_ARGS)
{
    RUNCMP;
    PG_RETURN_BOOL(res == 0);
}

Datum ltree_ge(PG_FUNCTION_ARGS)
{
    RUNCMP;
    PG_RETURN_BOOL(res >= 0);
}

Datum ltree_gt(PG_FUNCTION_ARGS)
{
    RUNCMP;
    PG_RETURN_BOOL(res > 0);
}

Datum ltree_ne(PG_FUNCTION_ARGS)
{
    RUNCMP;
    PG_RETURN_BOOL(res != 0);
}

/* Compute a hash for the ltree */
Datum hash_ltree(PG_FUNCTION_ARGS)
{
    ltree* a = GetLtreeArgument(fcinfo, 0);
    uint32 result = 1;
    int an = a->numlevel;
    ltree_level* al = LTREE_FIRST(a);

    while (an > 0) {
        uint32 levelHash = DatumGetUInt32(hash_any((unsigned char*)al->name, al->len));

        /*
         * Combine hash values of successive elements by multiplying the
         * current value by 31 and adding on the new element's hash value.
         *
         * This method is borrowed from hash_array(), which see for further
         * commentary.
         */
        result = (result << LTREE_HASH_MULTIPLIER_SHIFT) - result + levelHash;

        an--;
        al = LEVEL_NEXT(al);
    }

    PG_FREE_IF_COPY(a, 0);
    PG_RETURN_UINT32(result);
}

/* Compute an extended hash for the ltree */
Datum hash_ltree_extended(PG_FUNCTION_ARGS)
{
    ltree* a = GetLtreeArgument(fcinfo, 0);
    const uint64 seed = PG_GETARG_INT64(1);
    uint64 result = 1;
    int an = a->numlevel;
    ltree_level* al = LTREE_FIRST(a);

    /*
     * If the path has length zero, return 1 + seed to ensure that the low 32
     * bits of the result match hash_ltree when the seed is 0, as required by
     * the hash index support functions, but to also return a different value
     * when there is a seed.
     */
    if (an == 0) {
        PG_FREE_IF_COPY(a, 0);
        PG_RETURN_INT64(result + seed);
    }

    while (an > 0) {
        uint64 levelHash = ltreeHashBytesExtended((unsigned char*)al->name, al->len, seed);

        result = (result << LTREE_HASH_MULTIPLIER_SHIFT) - result + levelHash;

        an--;
        al = LEVEL_NEXT(al);
    }

    PG_FREE_IF_COPY(a, 0);
    PG_RETURN_INT64(result);
}

Datum nlevel(PG_FUNCTION_ARGS)
{
    ltree* a = GetLtreeArgument(fcinfo, 0);
    int res = a->numlevel;

    PG_FREE_IF_COPY(a, 0);
    PG_RETURN_INT32(res);
}

bool InnerIsparent(const ltree* c, const ltree* p)
{
    ltree_level* cl = LTREE_FIRST(c);
    ltree_level* pl = LTREE_FIRST(p);
    int pn = p->numlevel;

    if (pn > c->numlevel)
        return false;

    while (pn > 0) {
        if (cl->len != pl->len)
            return false;
        if (memcmp(cl->name, pl->name, cl->len) != 0) {
            return false;
        }

        pn--;
        cl = LEVEL_NEXT(cl);
        pl = LEVEL_NEXT(pl);
    }
    return true;
}

Datum ltree_isparent(PG_FUNCTION_ARGS)
{
    ltree* c = GetLtreeArgument(fcinfo, 1);
    ltree* p = GetLtreeArgument(fcinfo, 0);
    bool res = InnerIsparent(c, p);

    PG_FREE_IF_COPY(c, 1);
    PG_FREE_IF_COPY(p, 0);
    PG_RETURN_BOOL(res);
}

Datum ltree_risparent(PG_FUNCTION_ARGS)
{
    ltree* c = GetLtreeArgument(fcinfo, 0);
    ltree* p = GetLtreeArgument(fcinfo, 1);
    bool res = InnerIsparent(c, p);

    PG_FREE_IF_COPY(c, 0);
    PG_FREE_IF_COPY(p, 1);
    PG_RETURN_BOOL(res);
}

static ltree* inner_subltree(ltree* t, int32 startpos, int32 endpos)
{
    char *start = NULL, *end = NULL;
    ltree_level* ptr = LTREE_FIRST(t);
    ltree* res;
    int i;

    if (startpos < 0 || endpos < 0 || startpos >= t->numlevel || startpos > endpos)
        ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE), errmsg("invalid positions")));
    if (endpos > t->numlevel)
        endpos = t->numlevel;

    start = end = (char*)ptr;
    for (i = 0; i < endpos; i++) {
        if (i == startpos)
            start = (char*)ptr;
        if (i == endpos - 1) {
            end = (char*)LEVEL_NEXT(ptr);
            break;
        }
        ptr = LEVEL_NEXT(ptr);
    }

    res = (ltree*)palloc0(LTREE_HDRSIZE + (end - start));
    SET_VARSIZE(res, LTREE_HDRSIZE + (end - start));
    res->numlevel = endpos - startpos;

    memcpy(LTREE_FIRST(res), start, end - start);

    return res;
}

Datum subltree(PG_FUNCTION_ARGS)
{
    ltree* t = GetLtreeArgument(fcinfo, 0);
    ltree* res = inner_subltree(t, PG_GETARG_INT32(1), PG_GETARG_INT32(2));

    PG_FREE_IF_COPY(t, 0);
    PG_RETURN_POINTER(res);
}

Datum subpath(PG_FUNCTION_ARGS)
{
    ltree* t = GetLtreeArgument(fcinfo, 0);
    int32 start = PG_GETARG_INT32(1);
    int32 len = (fcinfo->nargs == 3) ? PG_GETARG_INT32(2) : 0;
    int32 end;
    ltree* res;

    end = start + len;

    if (start < 0) {
        start = t->numlevel + start;
        end = start + len;
    }
    if (start < 0) { /* start > t->numlevel */
        start = t->numlevel + start;
        end = start + len;
    }

    if (len < 0)
        end = t->numlevel + len;
    else if (len == 0)
        end = (fcinfo->nargs == 3) ? start : 0xffff;

    res = inner_subltree(t, start, end);

    PG_FREE_IF_COPY(t, 0);
    PG_RETURN_POINTER(res);
}

static ltree* LtreeConcat(ltree* a, ltree* b)
{
    ltree* r;
    int numlevel = (int)a->numlevel + b->numlevel;
    if (numlevel > LTREE_MAX_LEVELS) {
        ereport(ERROR,
                (errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
                 errmsg("number of ltree levels (%d) exceeds the maximum allowed (%d)", numlevel, LTREE_MAX_LEVELS)));
    }

    r = (ltree*)palloc0(VARSIZE(a) + VARSIZE(b) - LTREE_HDRSIZE);
    SET_VARSIZE(r, VARSIZE(a) + VARSIZE(b) - LTREE_HDRSIZE);
    r->numlevel = (uint16)numlevel;

    Size leftBytes = VARSIZE(a) - LTREE_HDRSIZE;
    Size rightBytes = VARSIZE(b) - LTREE_HDRSIZE;
    Size resultBytes = VARSIZE(r) - LTREE_HDRSIZE;

    /* Empty ltree values contribute no payload and need no copy. */
    if (leftBytes != 0) {
        errno_t copyRc = memcpy_s(LTREE_FIRST(r), resultBytes, LTREE_FIRST(a), leftBytes);
        securec_check(copyRc, "", "");
    }
    if (rightBytes != 0) {
        errno_t copyRc = memcpy_s(((char*)LTREE_FIRST(r)) + leftBytes, resultBytes - leftBytes,
                                 LTREE_FIRST(b), rightBytes);
        securec_check(copyRc, "", "");
    }
    return r;
}

Datum ltree_addltree(PG_FUNCTION_ARGS)
{
    ltree* a = GetLtreeArgument(fcinfo, 0);
    ltree* b = GetLtreeArgument(fcinfo, 1);
    ltree* r;

    r = LtreeConcat(a, b);
    PG_FREE_IF_COPY(a, 0);
    PG_FREE_IF_COPY(b, 1);
    PG_RETURN_POINTER(r);
}

Datum ltree_addtext(PG_FUNCTION_ARGS)
{
    ltree* a = GetLtreeArgument(fcinfo, 0);
    text* b = PG_GETARG_TEXT_PP(1);
    char* s;
    ltree *r, *tmp;

    s = text_to_cstring(b);

    tmp = (ltree*)DatumGetPointer(DirectFunctionCall1(ltree_in, PointerGetDatum(s)));

    pfree(s);

    r = LtreeConcat(a, tmp);

    pfree(tmp);

    PG_FREE_IF_COPY(a, 0);
    PG_FREE_IF_COPY(b, 1);
    PG_RETURN_POINTER(r);
}

Datum ltree_index(PG_FUNCTION_ARGS)
{
    ltree* a = GetLtreeArgument(fcinfo, 0);
    ltree* b = GetLtreeArgument(fcinfo, 1);
    int start = (fcinfo->nargs == 3) ? PG_GETARG_INT32(2) : 0;
    int i, j;
    ltree_level *startptr, *aptr, *bptr;
    bool found = false;

    if (start < 0) {
        if (-start >= a->numlevel)
            start = 0;
        else
            start = (int)(a->numlevel) + start;
    }

    if (a->numlevel - start < b->numlevel || a->numlevel == 0 || b->numlevel == 0) {
        PG_FREE_IF_COPY(a, 0);
        PG_FREE_IF_COPY(b, 1);
        PG_RETURN_INT32(-1);
    }

    startptr = LTREE_FIRST(a);
    for (i = 0; i <= a->numlevel - b->numlevel; i++) {
        if (i >= start) {
            aptr = startptr;
            bptr = LTREE_FIRST(b);
            for (j = 0; j < b->numlevel; j++) {
                if (!(aptr->len == bptr->len && memcmp(aptr->name, bptr->name, aptr->len) == 0))
                    break;
                aptr = LEVEL_NEXT(aptr);
                bptr = LEVEL_NEXT(bptr);
            }

            if (j == b->numlevel) {
                found = true;
                break;
            }
        }
        startptr = LEVEL_NEXT(startptr);
    }

    if (!found)
        i = -1;

    PG_FREE_IF_COPY(a, 0);
    PG_FREE_IF_COPY(b, 1);
    PG_RETURN_INT32(i);
}

Datum ltree_textadd(PG_FUNCTION_ARGS)
{
    ltree* a = GetLtreeArgument(fcinfo, 1);
    text* b = PG_GETARG_TEXT_PP(0);
    char* s;
    ltree *r, *tmp;

    s = text_to_cstring(b);

    tmp = (ltree*)DatumGetPointer(DirectFunctionCall1(ltree_in, PointerGetDatum(s)));

    pfree(s);

    r = LtreeConcat(tmp, a);

    pfree(tmp);

    PG_FREE_IF_COPY(a, 1);
    PG_FREE_IF_COPY(b, 0);
    PG_RETURN_POINTER(r);
}

/*
 * Common code for variants of lca(), find longest common ancestor of inputs
 *
 * Returns NULL if there is no common ancestor, ie, the longest common
 * prefix is empty.
 */
ltree* LcaInner(ltree** a, int len)
{
    int tmp;
    int num;
    int i;
    int reslen;
    ltree** ptr;
    ltree_level *l1, *l2;
    ltree* res;

    if (len <= 0) {
        return NULL;
    } /* no inputs? */
    if ((*a)->numlevel == 0) {
        return NULL;
    } /* any empty input means NULL result */

    /* num is the length of the longest common ancestor so far */
    num = (*a)->numlevel - 1;

    /* Compare each additional input to *a */
    ptr = a + 1;
    while (ptr - a < len) {
        if ((*ptr)->numlevel == 0)
            return NULL;
        else if ((*ptr)->numlevel == 1)
            num = 0;
        else {
            l1 = LTREE_FIRST(*a);
            l2 = LTREE_FIRST(*ptr);
            tmp = Min(num, (*ptr)->numlevel - 1);
            num = 0;
            for (i = 0; i < tmp; i++) {
                if (l1->len == l2->len && memcmp(l1->name, l2->name, l1->len) == 0)
                    num = i + 1;
                else
                    break;
                l1 = LEVEL_NEXT(l1);
                l2 = LEVEL_NEXT(l2);
            }
        }
        ptr++;
    }

    /* Now compute size of result ... */
    reslen = LTREE_HDRSIZE;
    l1 = LTREE_FIRST(*a);
    for (i = 0; i < num; i++) {
        reslen += MAXALIGN(l1->len + LEVEL_HDRSIZE);
        l1 = LEVEL_NEXT(l1);
    }

    /* ... and construct it by copying from *a */
    res = (ltree*)palloc0(reslen);
    SET_VARSIZE(res, reslen);
    res->numlevel = num;

    l1 = LTREE_FIRST(*a);
    l2 = LTREE_FIRST(res);

    for (i = 0; i < num; i++) {
        Size remainingBytes = reslen - (((char*)l2) - ((char*)res));
        errno_t copyRc = memcpy_s(l2, remainingBytes, l1, MAXALIGN(l1->len + LEVEL_HDRSIZE));
        securec_check(copyRc, "", "");
        l1 = LEVEL_NEXT(l1);
        l2 = LEVEL_NEXT(l2);
    }

    return res;
}

Datum lca(PG_FUNCTION_ARGS)
{
    int i;
    ltree **a, *res;

    a = (ltree**)palloc(sizeof(ltree*) * fcinfo->nargs);
    for (i = 0; i < fcinfo->nargs; i++)
        a[i] = GetLtreeArgument(fcinfo, i);
    res = LcaInner(a, (int)fcinfo->nargs);
    for (i = 0; i < fcinfo->nargs; i++)
        PG_FREE_IF_COPY(a[i], i);
    pfree(a);
    if (res)
        PG_RETURN_POINTER(res);
    else
        PG_RETURN_NULL();
}

Datum text2ltree(PG_FUNCTION_ARGS)
{
    text* in = PG_GETARG_TEXT_PP(0);
    char* s;
    ltree* out;

    s = text_to_cstring(in);

    out = (ltree*)DatumGetPointer(DirectFunctionCall1(ltree_in, PointerGetDatum(s)));
    pfree(s);
    PG_FREE_IF_COPY(in, 0);
    PG_RETURN_POINTER(out);
}

Datum ltree2text(PG_FUNCTION_ARGS)
{
    ltree* in = GetLtreeArgument(fcinfo, 0);
    char* ptr;
    int i;
    ltree_level* curlevel;
    text* out;

    out = (text*)palloc(VARSIZE(in) + VARHDRSZ);
    ptr = VARDATA(out);
    curlevel = LTREE_FIRST(in);
    for (i = 0; i < in->numlevel; i++) {
        if (i != 0) {
            *ptr = '.';
            ptr++;
        }
        memcpy(ptr, curlevel->name, curlevel->len);
        ptr += curlevel->len;
        curlevel = LEVEL_NEXT(curlevel);
    }

    SET_VARSIZE(out, ptr - ((char*)out));
    PG_FREE_IF_COPY(in, 0);

    PG_RETURN_POINTER(out);
}

/* Native MCV/histogram selectivity (the server has no generic_restriction_selectivity). */
#define DEFAULT_PARENT_SEL 0.001

/*
 *	ltreeparentsel - Selectivity of parent relationship for ltree data types.
 */
Datum ltreeparentsel(PG_FUNCTION_ARGS)
{
    PlannerInfo* root = (PlannerInfo*)PG_GETARG_POINTER(0);
    Oid operator_oid = PG_GETARG_OID(1);
    List* args = (List*)PG_GETARG_POINTER(2);
    int varRelid = PG_GETARG_INT32(3);
    VariableStatData vardata;
    Node* other = NULL;
    bool varonleft = false;
    double selec;

    /*
     * If expression is not variable <@ something or something <@ variable,
     * then punt and return a default estimate.
     */
    if (!get_restriction_variable(root, args, varRelid, &vardata, &other, &varonleft))
        PG_RETURN_FLOAT8(DEFAULT_PARENT_SEL);

    /*
     * If the something is a NULL constant, assume operator is strict and
     * return zero, ie, operator will never return TRUE.
     */
    if (IsA(other, Const) && ((Const*)other)->constisnull) {
        ReleaseVariableStats(vardata);
        PG_RETURN_FLOAT8(0.0);
    }

    if (IsA(other, Const)) {
        /* Variable is being compared to a known non-null constant */
        Datum constval = ((Const*)other)->constvalue;
        FmgrInfo contproc;
        double mcvsum;
        bool inmcv;
        double mcvsel;
        double nullfrac;
        int hist_size;

        fmgr_info(get_opcode(operator_oid), &contproc);

        /*
         * Is the constant "<@" to any of the column's most common values?
         */
        mcvsel = mcv_selectivity(&vardata, &contproc, constval, varonleft, &mcvsum, InvalidOid, &inmcv);

        /*
         * If the histogram is large enough, see what fraction of it the
         * constant is "<@" to, and assume that's representative of the
         * non-MCV population.	Otherwise use the default selectivity for the
         * non-MCV population.
         */
        selec = histogram_selectivity(&vardata, &contproc, constval, varonleft, 10, 1, &hist_size);
        if (selec < 0) {
            /* Nope, fall back on default */
            selec = DEFAULT_PARENT_SEL;
        } else if (hist_size < 100) {
            /*
             * For histogram sizes from 10 to 100, we combine the histogram
             * and default selectivities, putting increasingly more trust in
             * the histogram for larger sizes.
             */
            double hist_weight = hist_size / 100.0;

            selec = selec * hist_weight + DEFAULT_PARENT_SEL * (1.0 - hist_weight);
        }

        /* In any case, don't believe extremely small or large estimates. */
        if (selec < 0.0001)
            selec = 0.0001;
        else if (selec > 0.9999)
            selec = 0.9999;

        if (HeapTupleIsValid(vardata.statsTuple))
            nullfrac = ((Form_pg_statistic)GETSTRUCT(vardata.statsTuple))->stanullfrac;
        else
            nullfrac = 0.0;

        /*
         * Now merge the results from the MCV and histogram calculations,
         * realizing that the histogram covers only the non-null values that
         * are not listed in MCV.
         */
        selec *= 1.0 - nullfrac - mcvsum;
        selec += mcvsel;
    } else
        selec = DEFAULT_PARENT_SEL;

    ReleaseVariableStats(vardata);

    /* result should be in range, but make sure... */
    CLAMP_PROBABILITY(selec);

    PG_RETURN_FLOAT8((float8)selec);
}
