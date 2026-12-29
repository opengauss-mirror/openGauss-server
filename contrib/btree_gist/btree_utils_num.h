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
 * contrib/btree_gist/btree_utils_num.h
 */
#ifndef __BTREE_UTILS_NUM_H__
#define __BTREE_UTILS_NUM_H__

#include <float.h>
#include <math.h>
#include "access/gist.h"
#include "btree_gist.h"
#include "utils/rel.h"
#include "utils/rel_gs.h"

typedef char GBT_NUMKEY;

/* Better readable key */
typedef struct {
    const GBT_NUMKEY *lower, *upper;
} GBT_NUMKEY_R;

/* for sorting */
typedef struct {
    int i;
    GBT_NUMKEY* t;
} Nsrt;

/* type description */

typedef struct {
    /* Attribs */

    enum gbtree_type t; /* data type */
    int32 size;         /* size of type, 0 means variable */
    int32 indexsize;    /* size of datums stored in index */

    /* Methods */

    bool (*fGt)(const GBT_NUMKEY*, const GBT_NUMKEY*, FmgrInfo*);     /* greater than */
    bool (*fGe)(const GBT_NUMKEY*, const GBT_NUMKEY*, FmgrInfo*);     /* greater or equal */
    bool (*fEq)(const GBT_NUMKEY*, const GBT_NUMKEY*, FmgrInfo*);     /* equal */
    bool (*fLe)(const GBT_NUMKEY*, const GBT_NUMKEY*, FmgrInfo*);     /* less or equal */
    bool (*fLt)(const GBT_NUMKEY*, const GBT_NUMKEY*, FmgrInfo*);     /* less than */
    int (*fCmp)(const Nsrt*, const Nsrt*, FmgrInfo*);                 /* key compare function */
    float8 (*fDist)(const GBT_NUMKEY*, const GBT_NUMKEY*, FmgrInfo*); /* key distance function */
} gbtree_ninfo;

/*
 *	Numeric btree functions
 */

/*
 * Note: The factor 0.49 in following macro avoids floating point overflows
 */
#define penalty_num(result, olower, oupper, nlower, nupper)                                                      \
    do {                                                                                                         \
        double tmp = 0.0F;                                                                                       \
        (*(result)) = 0.0F;                                                                                      \
        if ((nupper) > (oupper))                                                                                 \
            tmp += (((double)nupper) * 0.49F - ((double)oupper) * 0.49F);                                        \
        if ((olower) > (nlower))                                                                                 \
            tmp += (((double)olower) * 0.49F - ((double)nlower) * 0.49F);                                        \
        if (tmp > 0.0F) {                                                                                        \
            (*(result)) += FLT_MIN;                                                                              \
            (*(result)) += (float)(((double)(tmp)) /                                                             \
                                   ((double)(tmp) + (((double)(oupper)) * 0.49F - ((double)(olower)) * 0.49F))); \
            (*(result)) *= (FLT_MAX / (((GISTENTRY*)PG_GETARG_POINTER(0))->rel->rd_att->natts + 1));             \
        }                                                                                                        \
    } while (0)

/*
 * Convert an Interval to an approximate equivalent number of seconds
 * (as a double).  Here because we need it for time/timetz as well as
 * interval.  See interval_cmp_internal for comparison.
 */
#define INTERVAL_TO_SEC(ivp)                                                                 \
    (((double)(ivp)->time) / ((double)USECS_PER_SEC) + (ivp)->day * (24.0 * SECS_PER_HOUR) + \
     (ivp)->month * (30.0 * SECS_PER_DAY))

template <typename Value>
static inline float8 FloatDistance(const GBT_NUMKEY* a, const GBT_NUMKEY* b)
{
    return fabs(static_cast<float8>(*reinterpret_cast<const Value*>(a)) -
                static_cast<float8>(*reinterpret_cast<const Value*>(b)));
}

extern Interval* abs_interval(Interval* a);

extern bool gbt_num_consistent(const GBT_NUMKEY_R* key, const GBT_NUMKEY* query, const StrategyNumber* strategy,
                               bool isLeaf, const gbtree_ninfo* tinfo, FmgrInfo* flinfo);

extern float8 gbt_num_distance(const GBT_NUMKEY_R* key, const GBT_NUMKEY* query, bool isLeaf,
                               const gbtree_ninfo* tinfo, FmgrInfo* flinfo);

extern GIST_SPLITVEC* gbt_num_picksplit(const GistEntryVector* entryvec, GIST_SPLITVEC* v, const gbtree_ninfo* tinfo,
                                        FmgrInfo* flinfo);

extern GISTENTRY* gbt_num_compress(GISTENTRY* entry, const gbtree_ninfo* tinfo);

extern GISTENTRY* gbt_num_fetch(GISTENTRY* entry, const gbtree_ninfo* tinfo);

extern void* gbt_num_union(GBT_NUMKEY* out, const GistEntryVector* entryvec, const gbtree_ninfo* tinfo,
                           FmgrInfo* flinfo);

extern bool gbt_num_same(const GBT_NUMKEY* a, const GBT_NUMKEY* b, const gbtree_ninfo* tinfo, FmgrInfo* flinfo);

extern void gbt_num_bin_union(Datum* u, GBT_NUMKEY* e, const gbtree_ninfo* tinfo, FmgrInfo* flinfo);

#endif
