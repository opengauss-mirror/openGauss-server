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
 * GiST support for ltree
 * Teodor Sigaev <teodor@stack.net>
 * contrib/ltree/ltree_gist.c
 */
#include "postgres.h"
#include "knl/knl_variable.h"

#include "access/gist.h"
#include "access/reloptions.h"
#include "access/skey.h"
#include "crc32.h"
#include "ltree.h"
#include "utils/array.h"

#define NEXTVAL(x) ((lquery*)((char*)(x) + INTALIGN(VARSIZE(x))))
#define ISEQ(a, b) ((a)->numlevel == (b)->numlevel && LtreeCompare(a, b) == 0)

extern "C" Datum ltree_gist_in(PG_FUNCTION_ARGS);
PG_FUNCTION_INFO_V1(ltree_gist_in);
extern "C" Datum ltree_gist_out(PG_FUNCTION_ARGS);
PG_FUNCTION_INFO_V1(ltree_gist_out);

Datum ltree_gist_in(PG_FUNCTION_ARGS)
{
    ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED), errmsg("cannot accept a value of type %s", "ltree_gist")));

    PG_RETURN_VOID(); /* keep compiler quiet */
}

Datum ltree_gist_out(PG_FUNCTION_ARGS)
{
    ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED), errmsg("cannot display a value of type %s", "ltree_gist")));

    PG_RETURN_VOID(); /* keep compiler quiet */
}

ltree_gist* LtreeGistAlloc(bool isalltrue, BITVECP sign, int siglen, ltree* left, ltree* right)
{
    int32 size = LTG_HDRSIZE + (isalltrue ? 0 : siglen) + (left ? VARSIZE(left) + (right ? VARSIZE(right) : 0) : 0);
    ltree_gist* result = (ltree_gist*)palloc(size);

    SET_VARSIZE(result, size);
    if (siglen) {
        result->flag = 0;

        if (isalltrue) {
            result->flag |= LTG_ALLTRUE;
        } else if (sign) {
            LtreeCopyMemory(LTG_SIGN(result), sign, siglen);
        } else {
            LtreeSetMemory(LTG_SIGN(result), 0, siglen);
        }

        if (left) {
            LtreeCopyMemory(LtreeLeftNode(result, siglen), left, VARSIZE(left));
            if (!right || left == right || ISEQ(left, right)) {
                result->flag |= LTG_NORIGHT;
            } else {
                LtreeCopyMemory(LtreeRightNode(result, siglen), right, VARSIZE(right));
            }
        }
    } else {
        Assert(left);
        result->flag = LTG_ONENODE;
        LtreeCopyMemory(LTG_NODE(result), left, VARSIZE(left));
    }

    return result;
}

extern "C" Datum ltree_compress(PG_FUNCTION_ARGS);
PG_FUNCTION_INFO_V1(ltree_compress);
extern "C" Datum ltree_decompress(PG_FUNCTION_ARGS);
PG_FUNCTION_INFO_V1(ltree_decompress);
extern "C" Datum ltree_same(PG_FUNCTION_ARGS);
PG_FUNCTION_INFO_V1(ltree_same);
extern "C" Datum ltree_union(PG_FUNCTION_ARGS);
PG_FUNCTION_INFO_V1(ltree_union);
extern "C" Datum ltree_penalty(PG_FUNCTION_ARGS);
PG_FUNCTION_INFO_V1(ltree_penalty);
extern "C" Datum ltree_picksplit(PG_FUNCTION_ARGS);
PG_FUNCTION_INFO_V1(ltree_picksplit);
extern "C" Datum ltree_consistent(PG_FUNCTION_ARGS);
PG_FUNCTION_INFO_V1(ltree_consistent);

#define GETENTRY(vec, pos) ((ltree_gist*)DatumGetPointer((vec)->vector[(pos)].key))

Datum ltree_compress(PG_FUNCTION_ARGS)
{
    GISTENTRY* entry = (GISTENTRY*)PG_GETARG_POINTER(0);
    GISTENTRY* retval = entry;

    if (entry->leafkey) { /* ltree */
        ltree* val = DatumGetLtreeP(entry->key);
        ltree_gist* key = LtreeGistAlloc(false, NULL, 0, val, 0);

        retval = (GISTENTRY*)palloc(sizeof(GISTENTRY));
        gistentryinit(*retval, PointerGetDatum(key), entry->rel, entry->page, entry->offset, false);
    }
    PG_RETURN_POINTER(retval);
}

Datum ltree_decompress(PG_FUNCTION_ARGS)
{
    GISTENTRY* entry = (GISTENTRY*)PG_GETARG_POINTER(0);
    ltree_gist* key = (ltree_gist*)PG_DETOAST_DATUM(entry->key);
    if (PointerGetDatum(key) != entry->key) {
        GISTENTRY* retval = (GISTENTRY*)palloc(sizeof(GISTENTRY));

        gistentryinit(*retval, PointerGetDatum(key), entry->rel, entry->page, entry->offset, false);
        PG_RETURN_POINTER(retval);
    }
    PG_RETURN_POINTER(entry);
}

Datum ltree_same(PG_FUNCTION_ARGS)
{
    ltree_gist* a = (ltree_gist*)PG_GETARG_POINTER(0);
    ltree_gist* b = (ltree_gist*)PG_GETARG_POINTER(1);
    bool* result = (bool*)PG_GETARG_POINTER(2);
    int siglen = LtreeSignatureLength();

    *result = false;
    if (LTG_ISONENODE(a) != LTG_ISONENODE(b))
        PG_RETURN_POINTER(result);
    if (LTG_ISONENODE(a))
        *result = ISEQ(LTG_NODE(a), LTG_NODE(b));
    else {
        int32 i;
        BITVECP sa = LTG_SIGN(a), sb = LTG_SIGN(b);
        if (LTG_ISALLTRUE(a) != LTG_ISALLTRUE(b))
            PG_RETURN_POINTER(result);
        if (!ISEQ(LtreeLeftNode(a, siglen), LtreeLeftNode(b, siglen))) {
            PG_RETURN_POINTER(result);
        }
        if (!ISEQ(LtreeRightNode(a, siglen), LtreeRightNode(b, siglen))) {
            PG_RETURN_POINTER(result);
        }

        *result = true;
        if (!LTG_ISALLTRUE(a)) {
            for (i = 0; i < siglen; i++) {
                if (sa[i] != sb[i]) {
                    *result = false;
                    break;
                }
            }
        }
    }

    PG_RETURN_POINTER(result);
}

static void Hashing(BITVECP sign, ltree* t, int siglen)
{
    int tlen = t->numlevel;
    ltree_level* cur = LTREE_FIRST(t);
    int hash;

    while (tlen > 0) {
        hash = LtreeCrc32Sz(cur->name, cur->len);
        HashSignature(sign, hash, siglen);
        cur = LEVEL_NEXT(cur);
        tlen--;
    }
}

Datum ltree_union(PG_FUNCTION_ARGS)
{
    GistEntryVector* entryvec = (GistEntryVector*)PG_GETARG_POINTER(0);
    int* size = (int*)PG_GETARG_POINTER(1);
    int siglen = LtreeSignatureLength();
    BITVECP base = (BITVECP)palloc0(siglen);
    int32 i;
    int32 j;
    ltree_gist *result, *cur;
    ltree *left = NULL, *right = NULL, *curtree;
    bool isalltrue = false;

    for (j = 0; j < entryvec->n; j++) {
        cur = GETENTRY(entryvec, j);
        if (LTG_ISONENODE(cur)) {
            curtree = LTG_NODE(cur);
            Hashing(base, curtree, siglen);
            if (!left || LtreeCompare(left, curtree) > 0) {
                left = curtree;
            }
            if (!right || LtreeCompare(right, curtree) < 0) {
                right = curtree;
            }
        } else {
            if (isalltrue || LTG_ISALLTRUE(cur))
                isalltrue = true;
            else {
                BITVECP sc = LTG_SIGN(cur);

                for (i = 0; i < siglen; i++) {
                    ((unsigned char*)base)[i] |= sc[i];
                }
            }

            curtree = LtreeLeftNode(cur, siglen);
            if (!left || LtreeCompare(left, curtree) > 0) {
                left = curtree;
            }
            curtree = LtreeRightNode(cur, siglen);
            if (!right || LtreeCompare(right, curtree) < 0) {
                right = curtree;
            }
        }
    }

    if (isalltrue == false) {
        isalltrue = true;
        for (i = 0; i < siglen; i++) {
            if (((unsigned char*)base)[i] != 0xff) {
                isalltrue = false;
                break;
            }
        }
    }

    result = LtreeGistAlloc(isalltrue, base, siglen, left, right);

    *size = VARSIZE(result);

    PG_RETURN_POINTER(result);
}

Datum ltree_penalty(PG_FUNCTION_ARGS)
{
    ltree_gist* origval = (ltree_gist*)DatumGetPointer(((GISTENTRY*)PG_GETARG_POINTER(0))->key);
    ltree_gist* newval = (ltree_gist*)DatumGetPointer(((GISTENTRY*)PG_GETARG_POINTER(1))->key);
    float* penalty = (float*)PG_GETARG_POINTER(2);
    int siglen = LtreeSignatureLength();
    int32 cmpr;
    int32 cmpl;

    cmpl = LtreeCompare(LtreeGetLeftNode(origval, siglen), LtreeGetLeftNode(newval, siglen));
    cmpr = LtreeCompare(LtreeGetRightNode(newval, siglen), LtreeGetRightNode(origval, siglen));

    *penalty = Max(cmpl, 0) + Max(cmpr, 0);

    PG_RETURN_POINTER(penalty);
}

/* used for sorting */
typedef struct rix {
    int index;
    ltree* r;
} RIX;

static int TreekeyCmp(const void* a, const void* b)
{
    return LtreeCompare(((const RIX*)a)->r, ((const RIX*)b)->r);
}

Datum ltree_picksplit(PG_FUNCTION_ARGS)
{
    GistEntryVector* entryvec = (GistEntryVector*)PG_GETARG_POINTER(0);
    GIST_SPLITVEC* v = (GIST_SPLITVEC*)PG_GETARG_POINTER(1);
    int siglen = LtreeSignatureLength();
    OffsetNumber j;
    int32 i;
    RIX* array;
    OffsetNumber maxoff;
    int nbytes;
    ltree *lu_l, *lu_r, *ru_l, *ru_r;
    ltree_gist *lu, *ru;
    BITVECP ls = (BITVECP)palloc0(siglen);
    BITVECP rs = (BITVECP)palloc0(siglen);
    bool lisat = false;
    bool risat = false;

    maxoff = entryvec->n - 1;
    nbytes = (maxoff + 2) * sizeof(OffsetNumber);
    v->spl_left = (OffsetNumber*)palloc(nbytes);
    v->spl_right = (OffsetNumber*)palloc(nbytes);
    v->spl_nleft = 0;
    v->spl_nright = 0;
    array = (RIX*)palloc(sizeof(RIX) * (maxoff + 1));

    /* copy the data into RIXes, and sort the RIXes */
    for (j = FirstOffsetNumber; j <= maxoff; j = OffsetNumberNext(j)) {
        array[j].index = j;
        lu = GETENTRY(entryvec, j); /* use as tmp val */
        array[j].r = LtreeGetLeftNode(lu, siglen);
    }

    qsort(&array[FirstOffsetNumber], maxoff - FirstOffsetNumber + 1, sizeof(RIX), TreekeyCmp);

    lu_l = lu_r = ru_l = ru_r = NULL;
    for (j = FirstOffsetNumber; j <= maxoff; j = OffsetNumberNext(j)) {
        lu = GETENTRY(entryvec, array[j].index); /* use as tmp val */
        if (j <= (maxoff - FirstOffsetNumber + 1) / 2) {
            v->spl_left[v->spl_nleft] = array[j].index;
            v->spl_nleft++;
            if (lu_r == NULL || LtreeCompare(LtreeGetRightNode(lu, siglen), lu_r) > 0) {
                lu_r = LtreeGetRightNode(lu, siglen);
            }
            if (LTG_ISONENODE(lu))
                Hashing(ls, LTG_NODE(lu), siglen);
            else {
                if (lisat || LTG_ISALLTRUE(lu))
                    lisat = true;
                else {
                    BITVECP sc = LTG_SIGN(lu);

                    for (i = 0; i < siglen; i++) {
                        ((unsigned char*)ls)[i] |= sc[i];
                    }
                }
            }
        } else {
            v->spl_right[v->spl_nright] = array[j].index;
            v->spl_nright++;
            if (ru_r == NULL || LtreeCompare(LtreeGetRightNode(lu, siglen), ru_r) > 0) {
                ru_r = LtreeGetRightNode(lu, siglen);
            }
            if (LTG_ISONENODE(lu))
                Hashing(rs, LTG_NODE(lu), siglen);
            else {
                if (risat || LTG_ISALLTRUE(lu))
                    risat = true;
                else {
                    BITVECP sc = LTG_SIGN(lu);

                    for (i = 0; i < siglen; i++) {
                        ((unsigned char*)rs)[i] |= sc[i];
                    }
                }
            }
        }
    }

    if (lisat == false) {
        lisat = true;
        for (i = 0; i < siglen; i++) {
            if (((unsigned char*)ls)[i] != 0xff) {
                lisat = false;
                break;
            }
        }
    }

    if (risat == false) {
        risat = true;
        for (i = 0; i < siglen; i++) {
            if (((unsigned char*)rs)[i] != 0xff) {
                risat = false;
                break;
            }
        }
    }

    lu_l = LtreeGetLeftNode(GETENTRY(entryvec, array[FirstOffsetNumber].index), siglen);
    lu = LtreeGistAlloc(lisat, ls, siglen, lu_l, lu_r);

    ru_l = LtreeGetLeftNode(GETENTRY(entryvec, array[1 + ((maxoff - FirstOffsetNumber + 1) / 2)].index), siglen);
    ru = LtreeGistAlloc(risat, rs, siglen, ru_l, ru_r);

    pfree(ls);
    pfree(rs);

    v->spl_ldatum = PointerGetDatum(lu);
    v->spl_rdatum = PointerGetDatum(ru);

    PG_RETURN_POINTER(v);
}

static bool GistIsparent(ltree_gist* key, ltree* query, int siglen)
{
    int32 numlevel = query->numlevel;
    int i;

    for (i = query->numlevel; i >= 0; i--) {
        query->numlevel = i;
        if (LtreeCompare(query, LtreeGetLeftNode(key, siglen)) >= 0 &&
            LtreeCompare(query, LtreeGetRightNode(key, siglen)) <= 0) {
            query->numlevel = numlevel;
            return true;
        }
    }

    query->numlevel = numlevel;
    return false;
}

static ltree* CopyLtree(ltree* src)
{
    Size bytes = VARSIZE(src);
    ltree* dst = (ltree*)palloc0(bytes);

    errno_t copyRc = memcpy_s(dst, bytes, src, bytes);
    securec_check(copyRc, "", "");
    return dst;
}

static bool GistIschild(ltree_gist* key, ltree* query, int siglen)
{
    ltree* left = CopyLtree(LtreeGetLeftNode(key, siglen));
    ltree* right = CopyLtree(LtreeGetRightNode(key, siglen));
    bool res = true;

    if (left->numlevel > query->numlevel)
        left->numlevel = query->numlevel;

    if (LtreeCompare(query, left) < 0) {
        res = false;
    }

    if (right->numlevel > query->numlevel)
        right->numlevel = query->numlevel;

    if (res && LtreeCompare(query, right) > 0) {
        res = false;
    }

    pfree(left);
    pfree(right);

    return res;
}

static bool GistQe(ltree_gist* key, lquery* query, int siglen)
{
    lquery_level* curq = LQUERY_FIRST(query);
    BITVECP sign = LTG_SIGN(key);
    int qlen = query->numlevel;

    if (LTG_ISALLTRUE(key))
        return true;

    while (qlen > 0) {
        if (curq->numvar && LQL_CANLOOKSIGN(curq)) {
            bool isexist = false;
            int vlen = curq->numvar;
            lquery_variant* curv = LQL_FIRST(curq);

            while (vlen > 0) {
                if (GETBIT(sign, SignatureHashValue(curv->val, siglen))) {
                    isexist = true;
                    break;
                }
                curv = LVAR_NEXT(curv);
                vlen--;
            }
            if (!isexist)
                return false;
        }

        curq = LQL_NEXT(curq);
        qlen--;
    }

    return true;
}

static int GistTqcmp(ltree* t, lquery* q)
{
    ltree_level* al = LTREE_FIRST(t);
    lquery_level* ql = LQUERY_FIRST(q);
    lquery_variant* bl;
    int an = t->numlevel;
    int bn = q->firstgood;
    int res = 0;

    while (an > 0 && bn > 0) {
        bl = LQL_FIRST(ql);
        if ((res = memcmp(al->name, bl->name, Min(al->len, bl->len))) == 0) {
            if (al->len != bl->len)
                return al->len - bl->len;
        } else
            return res;
        an--;
        bn--;
        al = LEVEL_NEXT(al);
        ql = LQL_NEXT(ql);
    }

    return Min(t->numlevel, q->firstgood) - q->firstgood;
}

static bool GistBetween(ltree_gist* key, lquery* query, int siglen)
{
    if (query->firstgood == 0)
        return true;

    if (GistTqcmp(LtreeGetLeftNode(key, siglen), query) > 0) {
        return false;
    }

    if (GistTqcmp(LtreeGetRightNode(key, siglen), query) < 0) {
        return false;
    }

    return true;
}

typedef struct LtreeSignature {
    BITVECP sign;
    int siglen;
} LtreeSignature;

static bool CheckconditionBit(LtreeSignature* sig, ITEM* val)
{
    return (FLG_CANLOOKSIGN(val->flag)) ? GETBIT(sig->sign, SignatureHashValue(val->val, sig->siglen)) : true;
}

static bool GistQtxt(ltree_gist* key, ltxtquery* query, int siglen)
{
    LtreeSignature sig;

    if (LTG_ISALLTRUE(key))
        return true;

    sig.sign = LTG_SIGN(key);
    sig.siglen = siglen;

    return LtreeExecute(GETQUERY(query), &sig, false, CheckconditionBit);
}

static bool arrq_cons(ltree_gist* key, ArrayType* _query, int siglen)
{
    lquery* query = (lquery*)ARR_DATA_PTR(_query);
    int num = ArrayGetNItems(ARR_NDIM(_query), ARR_DIMS(_query));
    if (ARR_NDIM(_query) > 1)
        ereport(ERROR, (errcode(ERRCODE_ARRAY_SUBSCRIPT_ERROR), errmsg("array must be one-dimensional")));
    if (array_contains_nulls(_query))
        ereport(ERROR, (errcode(ERRCODE_NULL_VALUE_NOT_ALLOWED), errmsg("array must not contain nulls")));

    while (num > 0) {
        if (GistQe(key, query, siglen) && GistBetween(key, query, siglen)) {
            return true;
        }
        num--;
        query = NEXTVAL(query);
    }
    return false;
}

Datum ltree_consistent(PG_FUNCTION_ARGS)
{
    GISTENTRY* entry = (GISTENTRY*)PG_GETARG_POINTER(0);
    StrategyNumber strategy = (StrategyNumber)PG_GETARG_UINT16(2);

    bool* recheck = (bool*)PG_GETARG_POINTER(4);
    int siglen = LtreeSignatureLength();
    ltree_gist* key = (ltree_gist*)DatumGetPointer(entry->key);
    void* query = NULL;
    bool res = false;

    /* All cases served by this function are exact */
    *recheck = false;

    switch (strategy) {
        case BTLessStrategyNumber:
            query = GetLtreeArgument(fcinfo, 1);
            res = (GIST_LEAF(entry)) ? (LtreeCompare((ltree*)query, LTG_NODE(key)) > 0)
                                     : (LtreeCompare((ltree*)query, LtreeGetLeftNode(key, siglen)) >= 0);
            break;
        case BTLessEqualStrategyNumber:
            query = GetLtreeArgument(fcinfo, 1);
            res = (LtreeCompare((ltree*)query, LtreeGetLeftNode(key, siglen)) >= 0);
            break;
        case BTEqualStrategyNumber:
            query = GetLtreeArgument(fcinfo, 1);
            if (GIST_LEAF(entry))
                res = (LtreeCompare((ltree*)query, LTG_NODE(key)) == 0);
            else
                res = (LtreeCompare((ltree*)query, LtreeGetLeftNode(key, siglen)) >= 0 &&
                       LtreeCompare((ltree*)query, LtreeGetRightNode(key, siglen)) <= 0);
            break;
        case BTGreaterEqualStrategyNumber:
            query = GetLtreeArgument(fcinfo, 1);
            res = (LtreeCompare((ltree*)query, LtreeGetRightNode(key, siglen)) <= 0);
            break;
        case BTGreaterStrategyNumber:
            query = GetLtreeArgument(fcinfo, 1);
            res = (GIST_LEAF(entry)) ? (LtreeCompare((ltree*)query, LtreeGetRightNode(key, siglen)) < 0)
                                     : (LtreeCompare((ltree*)query, LtreeGetRightNode(key, siglen)) <= 0);
            break;
        case 10:
            query = GetLtreeArgumentCopy(fcinfo, 1);
            res = (GIST_LEAF(entry)) ? InnerIsparent((ltree*)query, LTG_NODE(key))
                                     : GistIsparent(key, (ltree*)query, siglen);
            break;
        case 11:
            query = GetLtreeArgument(fcinfo, 1);
            res = (GIST_LEAF(entry)) ? InnerIsparent(LTG_NODE(key), (ltree*)query)
                                     : GistIschild(key, (ltree*)query, siglen);
            break;
        case 12:
        case 13:
            query = GetLqueryArgument(fcinfo, 1);
            if (GIST_LEAF(entry))
                res = DatumGetBool(
                    DirectFunctionCall2(ltq_regex, PointerGetDatum(LTG_NODE(key)), PointerGetDatum((lquery*)query)));
            else
                res = (GistQe(key, (lquery*)query, siglen) && GistBetween(key, (lquery*)query, siglen));
            break;
        case 14:
        case 15:
            query = GetLtxtqueryArgument(fcinfo, 1);
            if (GIST_LEAF(entry))
                res = DatumGetBool(DirectFunctionCall2(ltxtq_exec, PointerGetDatum(LTG_NODE(key)),
                                                       PointerGetDatum((ltxtquery*)query)));
            else
                res = GistQtxt(key, (ltxtquery*)query, siglen);
            break;
        case 16:
        case 17:
            query = PG_GETARG_ARRAYTYPE_P(1);
            if (GIST_LEAF(entry))
                res = DatumGetBool(DirectFunctionCall2(lt_q_regex, PointerGetDatum(LTG_NODE(key)),
                                                       PointerGetDatum((ArrayType*)query)));
            else
                res = arrq_cons(key, (ArrayType*)query, siglen);
            break;
        default:
            /* internal error */
            elog(ERROR, "unrecognized StrategyNumber: %d", strategy);
    }

    PG_FREE_IF_COPY(query, 1);
    PG_RETURN_BOOL(res);
}
