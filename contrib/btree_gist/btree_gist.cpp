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
 * contrib/btree_gist/btree_gist.c
 */
#include "postgres.h"
#include "knl/knl_variable.h"
#include "btree_gist.h"

#include "utils/builtins.h"

PG_MODULE_MAGIC;

extern "C" Datum gbt_decompress(PG_FUNCTION_ARGS);
extern "C" Datum gbtreekey_in(PG_FUNCTION_ARGS);
extern "C" Datum gbtreekey_out(PG_FUNCTION_ARGS);

PG_FUNCTION_INFO_V1(gbt_decompress);
PG_FUNCTION_INFO_V1(gbtreekey_in);
PG_FUNCTION_INFO_V1(gbtreekey_out);

/**************************************************
 * In/Out for keys
 **************************************************/

Datum gbtreekey_in(PG_FUNCTION_ARGS)
{
    Oid typioparam = PG_GETARG_OID(1);

    ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
                    errmsg("cannot accept a value of type %s",
                           format_type_extended(typioparam, -1, FORMAT_TYPE_ALLOW_INVALID))));

    PG_RETURN_VOID(); /* keep compiler quiet */
}

Datum gbtreekey_out(PG_FUNCTION_ARGS)
{
    /* Sadly, we do not receive any indication of the specific type */
    ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED), errmsg("cannot display a value of type %s", "gbtreekey?")));

    PG_RETURN_VOID(); /* keep compiler quiet */
}

/*
 ** GiST DeCompress methods
 ** do not do anything.
 */
Datum gbt_decompress(PG_FUNCTION_ARGS)
{
    PG_RETURN_POINTER(PG_GETARG_POINTER(0));
}
