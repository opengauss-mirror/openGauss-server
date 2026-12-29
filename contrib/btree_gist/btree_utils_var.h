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
 * contrib/btree_gist/btree_utils_var.h
 */
#ifndef __BTREE_UTILS_VAR_H__
#define __BTREE_UTILS_VAR_H__

#include "access/gist.h"
#include "btree_gist.h"
#include "mb/pg_wchar.h"

/* Variable length key */
typedef bytea GBT_VARKEY;

/* Better readable key */
typedef struct {
    bytea *lower, *upper;
} GBT_VARKEY_R;

/*
 * type description
 */
typedef struct {
    /* Attribs */

    enum gbtree_type t; /* data type */
    int32 eml;          /* cached pg_database_encoding_max_length (0:
                                 * undefined) */
    bool trnc;          /* truncate (=compress) key */

    /* Methods */

    bool (*fGt)(const GBT_VARKEY*, const GBT_VARKEY*, Oid, FmgrInfo*);   /* greater than */
    bool (*fGe)(const GBT_VARKEY*, const GBT_VARKEY*, Oid, FmgrInfo*);   /* greater equal */
    bool (*fEq)(const GBT_VARKEY*, const GBT_VARKEY*, Oid, FmgrInfo*);   /* equal */
    bool (*fLe)(const GBT_VARKEY*, const GBT_VARKEY*, Oid, FmgrInfo*);   /* less equal */
    bool (*fLt)(const GBT_VARKEY*, const GBT_VARKEY*, Oid, FmgrInfo*);   /* less than */
    int32 (*fCmp)(const GBT_VARKEY*, const GBT_VARKEY*, Oid, FmgrInfo*); /* compare */
    GBT_VARKEY* (*fL2n)(GBT_VARKEY*, FmgrInfo* flinfo);                  /* convert leaf to node */
} gbtree_vinfo;

extern GBT_VARKEY_R GbtVarKeyReadable(const GBT_VARKEY* k);

extern GBT_VARKEY* GbtVarKeyCopy(const GBT_VARKEY_R* u);

extern GISTENTRY* gbt_var_compress(GISTENTRY* entry, const gbtree_vinfo* tinfo);

extern GBT_VARKEY* gbt_var_union(const GistEntryVector* entryvec, int32* size, Oid collation, const gbtree_vinfo* tinfo,
                                 FmgrInfo* flinfo);

extern bool gbt_var_same(Datum d1, Datum d2, Oid collation, const gbtree_vinfo* tinfo, FmgrInfo* flinfo);

extern float* gbt_var_penalty(float* res, const GISTENTRY* o, const GISTENTRY* n, Oid collation,
                              const gbtree_vinfo* tinfo, FmgrInfo* flinfo);

extern bool gbt_var_consistent(GBT_VARKEY_R* key, const GBT_VARKEY* query, StrategyNumber strategy, Oid collation,
                               bool isLeaf, const gbtree_vinfo* tinfo, FmgrInfo* flinfo);

extern GIST_SPLITVEC* gbt_var_picksplit(const GistEntryVector* entryvec, GIST_SPLITVEC* v, Oid collation,
                                        const gbtree_vinfo* tinfo, FmgrInfo* flinfo);

extern void gbt_var_bin_union(Datum* u, GBT_VARKEY* e, Oid collation, const gbtree_vinfo* tinfo, FmgrInfo* flinfo);

#endif
