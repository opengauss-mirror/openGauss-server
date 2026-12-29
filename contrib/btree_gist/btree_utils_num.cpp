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
 * contrib/btree_gist/btree_utils_num.c
 */
#include "postgres.h"
#include "knl/knl_variable.h"
#include "btree_gist.h"
#include "btree_utils_num.h"
#include "utils/cash.h"
#include "utils/date.h"
#include "utils/timestamp.h"

static const int NUMERIC_KEY_BOUND_COUNT = 2;

template <typename Value>
static void GbtNumStoreBounds(GBT_NUMKEY* result, const Value* value, const gbtree_ninfo* tinfo)
{
    BtreeGistCopyMemory(result, value, tinfo->size);
    BtreeGistCopyMemory(result + tinfo->size, value, tinfo->size);
}

template <typename Value>
static void GbtNumStoreValue(GBT_NUMKEY* result, Value value, const gbtree_ninfo* tinfo)
{
    GbtNumStoreBounds(result, &value, tinfo);
}

static void GbtNumCompressDatum(GBT_NUMKEY* result, Datum key, const gbtree_ninfo* tinfo)
{
    switch (tinfo->t) {
        case GBT_T_BOOL:
            GbtNumStoreValue(result, DatumGetBool(key), tinfo);
            break;
        case gbt_t_int2:
            GbtNumStoreValue(result, DatumGetInt16(key), tinfo);
            break;
        case gbt_t_int4:
            GbtNumStoreValue(result, DatumGetInt32(key), tinfo);
            break;
        case gbt_t_int8:
            GbtNumStoreValue(result, DatumGetInt64(key), tinfo);
            break;
        case gbt_t_oid:
            GbtNumStoreValue(result, static_cast<int32>(DatumGetObjectId(key)), tinfo);
            break;
        case GBT_T_ENUM:
            GbtNumStoreValue(result, static_cast<int32>(DatumGetObjectId(key)), tinfo);
            break;
        case gbt_t_float4:
            GbtNumStoreValue(result, DatumGetFloat4(key), tinfo);
            break;
        case gbt_t_float8:
            GbtNumStoreValue(result, DatumGetFloat8(key), tinfo);
            break;
        case gbt_t_date:
            GbtNumStoreValue(result, DatumGetDateADT(key), tinfo);
            break;
        case gbt_t_time:
            GbtNumStoreValue(result, DatumGetTimeADT(key), tinfo);
            break;
        case gbt_t_ts:
            GbtNumStoreValue(result, DatumGetTimestamp(key), tinfo);
            break;
        case gbt_t_cash:
            GbtNumStoreValue(result, DatumGetCash(key), tinfo);
            break;
        default:
            GbtNumStoreBounds(result, DatumGetPointer(key), tinfo);
            break;
    }
}

GISTENTRY* gbt_num_compress(GISTENTRY* entry, const gbtree_ninfo* tinfo)
{
    if (!entry->leafkey) {
        return entry;
    }
    GBT_NUMKEY* bounds = (GBT_NUMKEY*)palloc0(tinfo->indexsize);
    Assert(tinfo->indexsize >= NUMERIC_KEY_BOUND_COUNT * tinfo->size);
    GbtNumCompressDatum(bounds, entry->key, tinfo);
    GISTENTRY* result = (GISTENTRY*)palloc(sizeof(GISTENTRY));
    gistentryinit(*result, PointerGetDatum(bounds), entry->rel, entry->page, entry->offset, false);
    return result;
}

/*
 * Convert a compressed leaf item back to the original type, for index-only
 * scans.
 */
GISTENTRY* gbt_num_fetch(GISTENTRY* entry, const gbtree_ninfo* tinfo)
{
    GISTENTRY* retval;
    Datum datum;

    Assert(tinfo->indexsize >= NUMERIC_KEY_BOUND_COUNT * tinfo->size);

    /*
     * Get the original Datum from the stored datum. On leaf entries, the
     * lower and upper bound are the same. We just grab the lower bound and
     * return it.
     */
    switch (tinfo->t) {
        case GBT_T_BOOL:
            datum = BoolGetDatum(*(bool*)entry->key);
            break;
        case gbt_t_int2:
            datum = Int16GetDatum(*(int16*)entry->key);
            break;
        case gbt_t_int4:
            datum = Int32GetDatum(*(int32*)entry->key);
            break;
        case gbt_t_int8:
            datum = Int64GetDatum(*(int64*)entry->key);
            break;
        case gbt_t_oid:
        case GBT_T_ENUM:
            datum = ObjectIdGetDatum(*(Oid*)entry->key);
            break;
        case gbt_t_float4:
            datum = Float4GetDatum(*(float4*)entry->key);
            break;
        case gbt_t_float8:
            datum = Float8GetDatum(*(float8*)entry->key);
            break;
        case gbt_t_date:
            datum = DateADTGetDatum(*(DateADT*)entry->key);
            break;
        case gbt_t_time:
            datum = TimeADTGetDatum(*(TimeADT*)entry->key);
            break;
        case gbt_t_ts:
            datum = TimestampGetDatum(*(Timestamp*)entry->key);
            break;
        case gbt_t_cash:
            datum = CashGetDatum(*(Cash*)entry->key);
            break;
        default:
            datum = entry->key;
    }

    retval = (GISTENTRY*)palloc(sizeof(GISTENTRY));
    gistentryinit(*retval, datum, entry->rel, entry->page, entry->offset, false);
    return retval;
}

/*
 ** The GiST union method for numerical values
 */

void* gbt_num_union(GBT_NUMKEY* out, const GistEntryVector* entryvec, const gbtree_ninfo* tinfo, FmgrInfo* flinfo)
{
    int i, numranges;
    GBT_NUMKEY* cur;
    GBT_NUMKEY_R o, c;

    numranges = entryvec->n;
    cur = (GBT_NUMKEY*)DatumGetPointer((entryvec->vector[0].key));

    o.lower = &((GBT_NUMKEY*)out)[0];
    o.upper = &((GBT_NUMKEY*)out)[tinfo->size];

    BtreeGistCopyMemory(out, cur, NUMERIC_KEY_BOUND_COUNT * tinfo->size);

    for (i = 1; i < numranges; i++) {
        cur = (GBT_NUMKEY*)DatumGetPointer((entryvec->vector[i].key));
        c.lower = &cur[0];
        c.upper = &cur[tinfo->size];
        /* if out->lower > cur->lower, adopt cur as lower */
        if (tinfo->fGt(o.lower, c.lower, flinfo)) {
            BtreeGistCopyMemory(const_cast<GBT_NUMKEY*>(o.lower), c.lower, tinfo->size);
        }
        /* if out->upper < cur->upper, adopt cur as upper */
        if (tinfo->fLt(o.upper, c.upper, flinfo)) {
            BtreeGistCopyMemory(const_cast<GBT_NUMKEY*>(o.upper), c.upper, tinfo->size);
        }
    }

    return out;
}

/*
 ** The GiST same method for numerical values
 */

bool gbt_num_same(const GBT_NUMKEY* a, const GBT_NUMKEY* b, const gbtree_ninfo* tinfo, FmgrInfo* flinfo)
{
    GBT_NUMKEY_R b1, b2;

    b1.lower = &(a[0]);
    b1.upper = &(a[tinfo->size]);
    b2.lower = &(b[0]);
    b2.upper = &(b[tinfo->size]);

    return (tinfo->fEq(b1.lower, b2.lower, flinfo) && tinfo->fEq(b1.upper, b2.upper, flinfo));
}

void gbt_num_bin_union(Datum* u, GBT_NUMKEY* e, const gbtree_ninfo* tinfo, FmgrInfo* flinfo)
{
    GBT_NUMKEY_R rd;

    rd.lower = &e[0];
    rd.upper = &e[tinfo->size];

    if (!DatumGetPointer(*u)) {
        *u = PointerGetDatum(palloc0(tinfo->indexsize));
        BtreeGistCopyMemory(&(((GBT_NUMKEY*)DatumGetPointer(*u))[0]), rd.lower, tinfo->size);
        BtreeGistCopyMemory(&(((GBT_NUMKEY*)DatumGetPointer(*u))[tinfo->size]), rd.upper, tinfo->size);
    } else {
        GBT_NUMKEY_R ur;

        ur.lower = &(((GBT_NUMKEY*)DatumGetPointer(*u))[0]);
        ur.upper = &(((GBT_NUMKEY*)DatumGetPointer(*u))[tinfo->size]);
        if (tinfo->fGt(ur.lower, rd.lower, flinfo)) {
            BtreeGistCopyMemory(const_cast<GBT_NUMKEY*>(ur.lower), rd.lower, tinfo->size);
        }
        if (tinfo->fLt(ur.upper, rd.upper, flinfo)) {
            BtreeGistCopyMemory(const_cast<GBT_NUMKEY*>(ur.upper), rd.upper, tinfo->size);
        }
    }
}

/*
 * The GiST consistent method
 *
 * Note: we currently assume that no datatypes that use this routine are
 * collation-aware; so we don't bother passing collation through.
 */
bool gbt_num_consistent(const GBT_NUMKEY_R* key, const GBT_NUMKEY* query, const StrategyNumber* strategy, bool isLeaf,
                        const gbtree_ninfo* tinfo, FmgrInfo* flinfo)
{
    bool retval;

    switch (*strategy) {
        case BTLessEqualStrategyNumber:
            retval = tinfo->fGe(query, key->lower, flinfo);
            break;
        case BTLessStrategyNumber:
            if (isLeaf) {
                retval = tinfo->fGt(query, key->lower, flinfo);
            } else {
                retval = tinfo->fGe(query, key->lower, flinfo);
            }
            break;
        case BTEqualStrategyNumber:
            if (isLeaf) {
                retval = tinfo->fEq(query, key->lower, flinfo);
            } else {
                retval = (tinfo->fLe(key->lower, query, flinfo) && tinfo->fLe(query, key->upper, flinfo));
            }
            break;
        case BTGreaterStrategyNumber:
            if (isLeaf) {
                retval = tinfo->fLt(query, key->upper, flinfo);
            } else {
                retval = tinfo->fLe(query, key->upper, flinfo);
            }
            break;
        case BTGreaterEqualStrategyNumber:
            retval = tinfo->fLe(query, key->upper, flinfo);
            break;
        case BtreeGistNotEqualStrategyNumber:
            retval = (!(tinfo->fEq(query, key->lower, flinfo) && tinfo->fEq(query, key->upper, flinfo)));
            break;
        default:
            retval = false;
    }

    return retval;
}

/*
 ** The GiST distance method (for KNN-Gist)
 */

float8 gbt_num_distance(const GBT_NUMKEY_R* key, const GBT_NUMKEY* query, bool isLeaf, const gbtree_ninfo* tinfo,
                        FmgrInfo* flinfo)
{
    float8 retval;

    if (tinfo->fDist == NULL) {
        elog(ERROR, "KNN search is not supported for btree_gist type %d", (int)tinfo->t);
    }
    if (tinfo->fLe(query, key->lower, flinfo)) {
        retval = tinfo->fDist(query, key->lower, flinfo);
    } else if (tinfo->fGe(query, key->upper, flinfo)) {
        retval = tinfo->fDist(query, key->upper, flinfo);
    } else {
        retval = 0.0;
    }

    return retval;
}

struct GbtNumSortContext {
    const gbtree_ninfo* typeInfo;
    FmgrInfo* functionInfo;
};

/* qsort_arg requires this untyped boundary; type-specific comparisons do not. */
static int GbtNumSortCompare(const void* left, const void* right, void* context)
{
    const GbtNumSortContext* sort = static_cast<const GbtNumSortContext*>(context);
    return sort->typeInfo->fCmp(static_cast<const Nsrt*>(left), static_cast<const Nsrt*>(right), sort->functionInfo);
}

GIST_SPLITVEC* gbt_num_picksplit(const GistEntryVector* entryvec, GIST_SPLITVEC* v, const gbtree_ninfo* tinfo,
                                 FmgrInfo* flinfo)
{
    OffsetNumber i, maxoff = entryvec->n - 1;
    Nsrt* arr;
    int nbytes;

    arr = (Nsrt*)palloc((maxoff + 1) * sizeof(Nsrt));
    nbytes = (maxoff + 2) * sizeof(OffsetNumber);
    v->spl_left = (OffsetNumber*)palloc(nbytes);
    v->spl_right = (OffsetNumber*)palloc(nbytes);
    v->spl_ldatum = PointerGetDatum(0);
    v->spl_rdatum = PointerGetDatum(0);
    v->spl_nleft = 0;
    v->spl_nright = 0;

    /* Sort entries */

    for (i = FirstOffsetNumber; i <= maxoff; i = OffsetNumberNext(i)) {
        arr[i].t = (GBT_NUMKEY*)DatumGetPointer((entryvec->vector[i].key));
        arr[i].i = i;
    }
    GbtNumSortContext sort = {tinfo, flinfo};
    qsort_arg(&arr[FirstOffsetNumber], maxoff - FirstOffsetNumber + 1, sizeof(Nsrt), GbtNumSortCompare, &sort);

    /* We do simply create two parts */

    for (i = FirstOffsetNumber; i <= maxoff; i = OffsetNumberNext(i)) {
        if (i <= (maxoff - FirstOffsetNumber + 1) / 2) {
            gbt_num_bin_union(&v->spl_ldatum, arr[i].t, tinfo, flinfo);
            v->spl_left[v->spl_nleft] = arr[i].i;
            v->spl_nleft++;
        } else {
            gbt_num_bin_union(&v->spl_rdatum, arr[i].t, tinfo, flinfo);
            v->spl_right[v->spl_nright] = arr[i].i;
            v->spl_nright++;
        }
    }

    return v;
}
