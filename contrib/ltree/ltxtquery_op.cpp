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
 * txtquery operations with ltree
 * Teodor Sigaev <teodor@stack.net>
 * contrib/ltree/ltxtquery_op.c
 */
#include "postgres.h"
#include "knl/knl_variable.h"

#include <ctype.h>

#include "ltree.h"
#include "miscadmin.h"

extern "C" Datum ltxtq_exec(PG_FUNCTION_ARGS);
PG_FUNCTION_INFO_V1(ltxtq_exec);
extern "C" Datum ltxtq_rexec(PG_FUNCTION_ARGS);
PG_FUNCTION_INFO_V1(ltxtq_rexec);

/*
 * check for boolean condition
 */
typedef struct {
    ltree* node;
    char* operand;
} CHKVAL;

static bool CheckconditionStr(CHKVAL* checkval, ITEM* val)
{
    ltree_level* level = LTREE_FIRST(checkval->node);
    int tlen = checkval->node->numlevel;
    char* op = checkval->operand + val->distance;
    int (*cmpptr)(const char*, const char*, size_t);

    cmpptr = (val->flag & LVAR_INCASE) ? LtreeStrncasecmp : strncmp;
    while (tlen > 0) {
        if (val->flag & LVAR_SUBLEXEME) {
            if (CompareSubnode(level, op, val->length, cmpptr, (val->flag & LVAR_ANYEND))) {
                return true;
            }
        } else if ((val->length == level->len || (level->len > val->length && (val->flag & LVAR_ANYEND))) &&
                   (*cmpptr)(op, level->name, val->length) == 0)
            return true;

        tlen--;
        level = LEVEL_NEXT(level);
    }

    return false;
}

Datum ltxtq_exec(PG_FUNCTION_ARGS)
{
    ltree* val = GetLtreeArgument(fcinfo, 0);
    ltxtquery* query = GetLtxtqueryArgument(fcinfo, 1);
    CHKVAL chkval;
    bool result;

    chkval.node = val;
    chkval.operand = GETOPERAND(query);

    result = LtreeExecute(GETQUERY(query), &chkval, true, CheckconditionStr);

    PG_FREE_IF_COPY(val, 0);
    PG_FREE_IF_COPY(query, 1);
    PG_RETURN_BOOL(result);
}

Datum ltxtq_rexec(PG_FUNCTION_ARGS)
{
    PG_RETURN_DATUM(DirectFunctionCall2(ltxtq_exec, PG_GETARG_DATUM(1), PG_GETARG_DATUM(0)));
}
