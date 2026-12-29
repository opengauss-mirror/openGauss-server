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
 * contrib/btree_gist/btree_gist.h
 */
#ifndef __BTREE_GIST_H__
#define __BTREE_GIST_H__

#include "access/nbtree.h"
#include "fmgr.h"

/* Bounded byte operations retain zero-length no-op semantics. */
template <typename Destination, typename Source>
static inline void BtreeGistCopyMemory(Destination* destination, const Source* source, Size bytes)
{
    if (bytes == 0) {
        return;
    }
    errno_t rc = memcpy_s(destination, bytes, source, bytes);
    securec_check(rc, "", "");
}

static const int COMPARISON_ARGUMENT_COUNT = 2;
static const int GIST_RECHECK_ARGUMENT = 4;

#define BtreeGistNotEqualStrategyNumber 6

/* Compatibility helpers kept private to this extension. */

static inline Datum btreeGistCallerFInfoCall2(PGFunction func, FmgrInfo* flinfo, Oid collation, Datum arg1, Datum arg2)
{
    LOCAL_FCINFO(info, COMPARISON_ARGUMENT_COUNT);
    InitFunctionCallInfoData(*info, flinfo, COMPARISON_ARGUMENT_COUNT, collation, NULL, NULL);
    info->args[0].value = arg1;
    info->args[0].isnull = false;
    info->args[1].value = arg2;
    info->args[1].isnull = false;
    Datum result = (*func)(info);
    if (info->isnull) {
        elog(ERROR, "btree_gist comparison returned NULL");
    }
    return result;
}

/* indexed types */

enum gbtree_type {
    gbt_t_var,
    gbt_t_int2,
    gbt_t_int4,
    gbt_t_int8,
    gbt_t_float4,
    gbt_t_float8,
    gbt_t_numeric,
    gbt_t_ts,
    gbt_t_cash,
    gbt_t_oid,
    gbt_t_time,
    gbt_t_date,
    gbt_t_intv,
    gbt_t_macad,
    GBT_T_MACAD8,
    gbt_t_text,
    gbt_t_bpchar,
    gbt_t_bytea,
    gbt_t_bit,
    GBT_T_BOOL,
    GBT_T_INET,
    GBT_T_UUID,
    GBT_T_ENUM,
};

#endif
