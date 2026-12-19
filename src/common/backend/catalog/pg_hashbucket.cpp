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
 *
 * -------------------------------------------------------------------------
 *
 * pg_hashbucket.cpp
 *
 * IDENTIFICATION
 *     src/common/backend/catalog/pg_hashbucket.cpp
 *
 *-------------------------------------------------------------------------
 */

#include "postgres.h"
#include "utils/builtins.h"

#ifdef ENABLE_MULTIPLE_NODES
#include "knl/knl_variable.h"
#include "nodes/pg_list.h"
#include "pgxc/pgxc.h"

static void hashbucket_info_parse_string(char *string, List **vallist)
{
    char *nptr = string;
    char *endptr = NULL;

    while (1) {
        int val = strtoll(nptr, &endptr, 10);
        if (errno == ERANGE || nptr == endptr) {
            ereport(ERROR, (errcode(ERRCODE_INTERNAL_ERROR), errmsg("failed to parse digtal number in string: %m")));
        }
        *vallist = lappend_int(*vallist, val);
        if (*endptr == ' ') {
            nptr = endptr + 1;
        } else if (*endptr == '\0') {
            break;
        } else {
            ereport(ERROR,
                (errcode(ERRCODE_INTERNAL_ERROR), errmsg("failed to parse valid space separator in string")));
        }
    }
}
#endif

Datum set_hashbucket_info(PG_FUNCTION_ARGS)
{
#ifndef ENABLE_MULTIPLE_NODES
    DISTRIBUTED_FEATURE_NOT_SUPPORTED();
    PG_RETURN_NULL();
#else
    text *hashbucketIdInfo = PG_GETARG_TEXT_P(0);
    char *hashbucketIdStr = NULL;
    List *idList = NIL;
    ListCell *l = NULL;
    int i = 0;

    if (!isRestoreMode || u_sess->storage_cxt.dumpHashbucketIdNum != 0) {
        ereport(ERROR, (errcode(ERRCODE_INVALID_NAME), errmsg("should in restore mode")));
    }

    hashbucketIdStr = text_to_cstring(hashbucketIdInfo);
    hashbucket_info_parse_string(hashbucketIdStr, &idList);

    if (idList == NIL)
        ereport(ERROR, (errcode(ERRCODE_INVALID_NAME), errmsg("invalid hashbucketId syntax")));

    if (idList->length <= 1 || idList->length > BUCKETDATALEN) {
        ereport(ERROR, (errcode(ERRCODE_INVALID_NAME), errmsg("invalid hashbucketId syntax")));
    }

    u_sess->storage_cxt.dumpHashbucketIdNum = idList->length - 1;
    u_sess->storage_cxt.dumpHashbucketIds = (int2 *)MemoryContextAllocZero(
        THREAD_GET_MEM_CXT_GROUP(MEMORY_CONTEXT_STORAGE), (idList->length - 1) * sizeof(int2));
    foreach (l, idList) {
        int curval = lfirst_int(l);
        if (curval > BUCKETDATALEN || curval < 0) {
            ereport(ERROR, (errcode(ERRCODE_INVALID_NAME), errmsg("invalid bucket id syntax")));
        }
        /* The first value is the legacy bucket count. */
        if (i > 0) {
            u_sess->storage_cxt.dumpHashbucketIds[i - 1] = curval;
        }
        i++;
    }

    pfree_ext(hashbucketIdStr);
    list_free_ext(idList);

    PG_RETURN_BOOL(true);
#endif
}
