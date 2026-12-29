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
 * in/out function for ltree and lquery
 * Teodor Sigaev <teodor@stack.net>
 * contrib/ltree/ltree_io.c
 */
#include "postgres.h"
#include "knl/knl_variable.h"

#include <ctype.h>

#include "crc32.h"
#include "libpq/pqformat.h"
#include "ltree.h"
#include "utils/memutils.h"

static const int REPEAT_BOUND_COUNT = 2;
static const int REPEAT_BOUND_TEXT_WIDTH = 11;
static const int REPEAT_BOUND_PUNCTUATION = 3;
static const int WILDCARD_BOUND_PUNCTUATION = 4;

typedef struct {
    const char* start;
    int len; /* length in bytes */
    int flag;
    int wlen; /* length in characters */
} nodeitem;

#define LTPRS_WAITNAME 0
#define LTPRS_WAITDELIM 1

static bool FinishNodeitem(nodeitem* lptr, const char* ptr, bool isLquery, int pos, struct Node* escontext);

/*
 * expects a null terminated string
 * returns an ltree
 */
static ltree* ParseLtree(const char* buf, struct Node* escontext)
{
    const char* ptr;
    nodeitem *list, *lptr;
    int num = 0, totallen = 0;
    int state = LTPRS_WAITNAME;
    ltree* result;
    ltree_level* curlevel;
    int charlen;
    int pos = 1; /* character position for error messages */

#define UNCHAR \
    ereturn(escontext, NULL, errcode(ERRCODE_SYNTAX_ERROR), errmsg("ltree syntax error at character %d", pos))

    ptr = buf;
    while (*ptr) {
        charlen = pg_mblen(ptr);
        if (t_iseq(ptr, '.')) {
            num++;
        }
        ptr += charlen;
    }

    if (num + 1 > LTREE_MAX_LEVELS) {
        ereturn(escontext, NULL,
                (errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
                 errmsg("number of ltree labels (%d) exceeds the maximum allowed (%d)", num + 1, LTREE_MAX_LEVELS)));
    }
    list = lptr = (nodeitem*)palloc(sizeof(nodeitem) * (num + 1));
    ptr = buf;
    while (*ptr) {
        charlen = pg_mblen(ptr);

        switch (state) {
            case LTPRS_WAITNAME:
                if (IsLabel(ptr)) {
                    lptr->start = ptr;
                    lptr->wlen = 0;
                    state = LTPRS_WAITDELIM;
                } else {
                    UNCHAR;
                }
                break;
            case LTPRS_WAITDELIM:
                if (t_iseq(ptr, '.')) {
                    if (!FinishNodeitem(lptr, ptr, false, pos, escontext)) {
                        return NULL;
                    }
                    totallen += MAXALIGN(lptr->len + LEVEL_HDRSIZE);
                    lptr++;
                    state = LTPRS_WAITNAME;
                } else if (!IsLabel(ptr)) {
                    UNCHAR;
                }
                break;
            default:
                elog(ERROR, "internal error in ltree parser");
        }

        ptr += charlen;
        lptr->wlen++;
        pos++;
    }

    if (state == LTPRS_WAITDELIM) {
        if (!FinishNodeitem(lptr, ptr, false, pos, escontext)) {
            return NULL;
        }
        totallen += MAXALIGN(lptr->len + LEVEL_HDRSIZE);
        lptr++;
    } else if (!(state == LTPRS_WAITNAME && lptr == list))
        ereturn(escontext, NULL,
                (errcode(ERRCODE_SYNTAX_ERROR), errmsg("ltree syntax error"), errdetail("Unexpected end of input.")));

    result = (ltree*)palloc0(LTREE_HDRSIZE + totallen);
    SET_VARSIZE(result, LTREE_HDRSIZE + totallen);
    result->numlevel = lptr - list;
    curlevel = LTREE_FIRST(result);
    lptr = list;
    while (lptr - list < result->numlevel) {
        curlevel->len = (uint16)lptr->len;
        LtreeCopyMemory(curlevel->name, lptr->start, lptr->len);
        curlevel = LEVEL_NEXT(curlevel);
        lptr++;
    }

    pfree(list);
    return result;

#undef UNCHAR
}

/*
 * expects an ltree
 * returns a null terminated string
 */
static char* DeparseLtree(const ltree* in)
{
    char *buf, *ptr;
    int i;
    ltree_level* curlevel;

    ptr = buf = (char*)palloc(VARSIZE(in));
    curlevel = LTREE_FIRST(in);
    for (i = 0; i < in->numlevel; i++) {
        if (i != 0) {
            *ptr = '.';
            ptr++;
        }
        LtreeCopyMemory(ptr, curlevel->name, curlevel->len);
        ptr += curlevel->len;
        curlevel = LEVEL_NEXT(curlevel);
    }

    *ptr = '\0';
    return buf;
}

/*
 * Basic ltree I/O functions
 */
extern "C" Datum ltree_in(PG_FUNCTION_ARGS);
PG_FUNCTION_INFO_V1(ltree_in);
Datum ltree_in(PG_FUNCTION_ARGS)
{
    char* buf = (char*)PG_GETARG_POINTER(0);
    ltree* res;

    if ((res = ParseLtree(buf, fcinfo->context)) == NULL) {
        PG_RETURN_NULL();
    }

    PG_RETURN_POINTER(res);
}

extern "C" Datum ltree_out(PG_FUNCTION_ARGS);
PG_FUNCTION_INFO_V1(ltree_out);
Datum ltree_out(PG_FUNCTION_ARGS)
{
    ltree* in = GetLtreeArgument(fcinfo, 0);

    PG_RETURN_POINTER(DeparseLtree(in));
}

/*
 * ltree type send function
 *
 * The type is sent as text in binary mode, so this is almost the same
 * as the output function, but it's prefixed with a version number so we
 * can change the binary format sent in future if necessary. For now,
 * only version 1 is supported.
 */
extern "C" Datum ltree_send(PG_FUNCTION_ARGS);
PG_FUNCTION_INFO_V1(ltree_send);
Datum ltree_send(PG_FUNCTION_ARGS)
{
    ltree* in = GetLtreeArgument(fcinfo, 0);
    StringInfoData buf;
    int version = 1;
    char* res = DeparseLtree(in);

    pq_begintypsend(&buf);
    pq_sendint8(&buf, version);
    pq_sendtext(&buf, res, strlen(res));
    pfree(res);

    PG_RETURN_BYTEA_P(pq_endtypsend(&buf));
}

/*
 * ltree type recv function
 *
 * The type is sent as text in binary mode, so this is almost the same
 * as the input function, but it's prefixed with a version number so we
 * can change the binary format sent in future if necessary. For now,
 * only version 1 is supported.
 */
extern "C" Datum ltree_recv(PG_FUNCTION_ARGS);
PG_FUNCTION_INFO_V1(ltree_recv);
Datum ltree_recv(PG_FUNCTION_ARGS)
{
    StringInfo buf = (StringInfo)PG_GETARG_POINTER(0);
    int version = pq_getmsgint(buf, 1);
    char* str;
    int nbytes;
    ltree* res;

    if (version != 1) {
        elog(ERROR, "unsupported ltree version number %d", version);
    }

    str = pq_getmsgtext(buf, buf->len - buf->cursor, &nbytes);
    res = ParseLtree(str, NULL);
    pfree(str);

    PG_RETURN_POINTER(res);
}

#define LQPRS_WAITLEVEL 0
#define LQPRS_WAITDELIM 1
#define LQPRS_WAITOPEN 2
#define LQPRS_WAITFNUM 3
#define LQPRS_WAITSNUM 4
#define LQPRS_WAITND 5
#define LQPRS_WAITCLOSE 6
#define LQPRS_WAITEND 7
#define LQPRS_WAITVAR 8

#define GETVAR(x) (*((nodeitem**)LQL_FIRST(x)))
#define ITEMSIZE MAXALIGN(LQL_HDRSIZE + sizeof(nodeitem*))
#define NEXTLEV(x) ((lquery_level*)(((char*)(x)) + ITEMSIZE))

/*
 * expects a null terminated string
 * returns an lquery
 */
struct LqueryParser {
    const char*& cursor;
    int& state;
    nodeitem*& item;
    lquery_level*& level;
    bool& hasNot;
    int& variantCount;
    int& position;
    Node*& errorContext;
};

static bool LqueryParseWaitlevel(LqueryParser& parser)
{
    if (IsLabel(parser.cursor)) {
        GETVAR(parser.level) = parser.item = (nodeitem*)palloc0(sizeof(nodeitem) * (parser.variantCount + 1));
        parser.item->start = parser.cursor;
        parser.state = LQPRS_WAITDELIM;
        parser.level->numvar = 1;
    } else if (t_iseq(parser.cursor, '!')) {
        GETVAR(parser.level) = parser.item = (nodeitem*)palloc0(sizeof(nodeitem) * (parser.variantCount + 1));
        parser.item->start = parser.cursor + 1;
        parser.item->wlen = -1; /* compensate for counting ! below */
        parser.state = LQPRS_WAITDELIM;
        parser.level->numvar = 1;
        parser.level->flag |= LQL_NOT;
        parser.hasNot = true;
    } else if (t_iseq(parser.cursor, '*')) {
        parser.state = LQPRS_WAITOPEN;
    } else {
        ereturn(parser.errorContext, false, errcode(ERRCODE_SYNTAX_ERROR),
                errmsg("lquery syntax error at character %d", parser.position));
    }
    return true;
}

static bool LqueryParseWaitvar(LqueryParser& parser)
{
    if (IsLabel(parser.cursor)) {
        parser.item++;
        parser.item->start = parser.cursor;
        parser.state = LQPRS_WAITDELIM;
        parser.level->numvar++;
    } else {
        ereturn(parser.errorContext, false, errcode(ERRCODE_SYNTAX_ERROR),
                errmsg("lquery syntax error at character %d", parser.position));
    }
    return true;
}

static bool LqueryParseWaitdelim(LqueryParser& parser)
{
    if (t_iseq(parser.cursor, '@')) {
        parser.item->flag |= LVAR_INCASE;
        parser.level->flag |= LVAR_INCASE;
    } else if (t_iseq(parser.cursor, '*')) {
        parser.item->flag |= LVAR_ANYEND;
        parser.level->flag |= LVAR_ANYEND;
    } else if (t_iseq(parser.cursor, '%')) {
        parser.item->flag |= LVAR_SUBLEXEME;
        parser.level->flag |= LVAR_SUBLEXEME;
    } else if (t_iseq(parser.cursor, '|')) {
        if (!FinishNodeitem(parser.item, parser.cursor, true, parser.position, parser.errorContext)) {
            return false;
        }
        parser.state = LQPRS_WAITVAR;
    } else if (t_iseq(parser.cursor, '{')) {
        if (!FinishNodeitem(parser.item, parser.cursor, true, parser.position, parser.errorContext)) {
            return false;
        }
        parser.level->flag |= LQL_COUNT;
        parser.state = LQPRS_WAITFNUM;
    } else if (t_iseq(parser.cursor, '.')) {
        if (!FinishNodeitem(parser.item, parser.cursor, true, parser.position, parser.errorContext)) {
            return false;
        }
        parser.state = LQPRS_WAITLEVEL;
        parser.level = NEXTLEV(parser.level);
    } else if (IsLabel(parser.cursor)) {
        /* disallow more chars after a flag */
        if (parser.item->flag) {
            ereturn(parser.errorContext, false, errcode(ERRCODE_SYNTAX_ERROR),
                    errmsg("lquery syntax error at character %d", parser.position));
        }
    } else {
        ereturn(parser.errorContext, false, errcode(ERRCODE_SYNTAX_ERROR),
                errmsg("lquery syntax error at character %d", parser.position));
    }
    return true;
}

static bool LqueryParseWaitopen(LqueryParser& parser)
{
    if (t_iseq(parser.cursor, '{')) {
        parser.state = LQPRS_WAITFNUM;
    } else if (t_iseq(parser.cursor, '.')) {
        /* We only get here for '*', so these are correct defaults */
        parser.level->low = 0;
        parser.level->high = LTREE_MAX_LEVELS;
        parser.level = NEXTLEV(parser.level);
        parser.state = LQPRS_WAITLEVEL;
    } else {
        ereturn(parser.errorContext, false, errcode(ERRCODE_SYNTAX_ERROR),
                errmsg("lquery syntax error at character %d", parser.position));
    }
    return true;
}

static bool LqueryParseWaitfnum(LqueryParser& parser)
{
    if (t_iseq(parser.cursor, ',')) {
        parser.state = LQPRS_WAITSNUM;
    } else if (t_isdigit(parser.cursor)) {
        int low = atoi(parser.cursor);
        if (low < 0 || low > LTREE_MAX_LEVELS) {
            ereturn(parser.errorContext, NULL,
                    (errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED), errmsg("lquery syntax error"),
                     errdetail("Low limit (%d) exceeds the maximum allowed (%d), at character %d.", low,
                               LTREE_MAX_LEVELS, parser.position)));
        }

        parser.level->low = (uint16)low;
        parser.state = LQPRS_WAITND;
    } else {
        ereturn(parser.errorContext, false, errcode(ERRCODE_SYNTAX_ERROR),
                errmsg("lquery syntax error at character %d", parser.position));
    }
    return true;
}

static bool LqueryParseWaitsnum(LqueryParser& parser)
{
    if (t_isdigit(parser.cursor)) {
        int high = atoi(parser.cursor);
        if (high < 0 || high > LTREE_MAX_LEVELS) {
            ereturn(parser.errorContext, NULL,
                    (errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED), errmsg("lquery syntax error"),
                     errdetail("High limit (%d) exceeds the maximum allowed (%d), at character %d.", high,
                               LTREE_MAX_LEVELS, parser.position)));
        } else if (parser.level->low > high) {
            ereturn(parser.errorContext, NULL,
                    (errcode(ERRCODE_SYNTAX_ERROR), errmsg("lquery syntax error"),
                     errdetail("Low limit (%d) is greater than high limit (%d), at character %d.", parser.level->low,
                               high, parser.position)));
        }

        parser.level->high = (uint16)high;
        parser.state = LQPRS_WAITCLOSE;
    } else if (t_iseq(parser.cursor, '}')) {
        parser.level->high = LTREE_MAX_LEVELS;
        parser.state = LQPRS_WAITEND;
    } else {
        ereturn(parser.errorContext, false, errcode(ERRCODE_SYNTAX_ERROR),
                errmsg("lquery syntax error at character %d", parser.position));
    }
    return true;
}

static bool LqueryParseWaitclose(LqueryParser& parser)
{
    if (t_iseq(parser.cursor, '}')) {
        parser.state = LQPRS_WAITEND;
    } else if (!t_isdigit(parser.cursor)) {
        ereturn(parser.errorContext, false, errcode(ERRCODE_SYNTAX_ERROR),
                errmsg("lquery syntax error at character %d", parser.position));
    }
    return true;
}

static bool LqueryParseWaitnd(LqueryParser& parser)
{
    if (t_iseq(parser.cursor, '}')) {
        parser.level->high = parser.level->low;
        parser.state = LQPRS_WAITEND;
    } else if (t_iseq(parser.cursor, ',')) {
        parser.state = LQPRS_WAITSNUM;
    } else if (!t_isdigit(parser.cursor)) {
        ereturn(parser.errorContext, false, errcode(ERRCODE_SYNTAX_ERROR),
                errmsg("lquery syntax error at character %d", parser.position));
    }
    return true;
}

static bool LqueryParseWaitend(LqueryParser& parser)
{
    if (t_iseq(parser.cursor, '.')) {
        parser.state = LQPRS_WAITLEVEL;
        parser.level = NEXTLEV(parser.level);
    } else {
        ereturn(parser.errorContext, false, errcode(ERRCODE_SYNTAX_ERROR),
                errmsg("lquery syntax error at character %d", parser.position));
    }
    return true;
}

static bool LqueryParseCharacter(LqueryParser& parser)
{
    switch (parser.state) {
        case LQPRS_WAITLEVEL:
            return LqueryParseWaitlevel(parser);
        case LQPRS_WAITVAR:
            return LqueryParseWaitvar(parser);
        case LQPRS_WAITDELIM:
            return LqueryParseWaitdelim(parser);
        case LQPRS_WAITOPEN:
            return LqueryParseWaitopen(parser);
        case LQPRS_WAITFNUM:
            return LqueryParseWaitfnum(parser);
        case LQPRS_WAITSNUM:
            return LqueryParseWaitsnum(parser);
        case LQPRS_WAITCLOSE:
            return LqueryParseWaitclose(parser);
        case LQPRS_WAITND:
            return LqueryParseWaitnd(parser);
        case LQPRS_WAITEND:
            return LqueryParseWaitend(parser);
        default:
            elog(ERROR, "internal error in lquery parser");
    }
    return false;
}

static int LqueryResultSize(lquery_level* tmpql, int num)
{
    lquery_level* curqlevel;
    nodeitem* lptr;
    int totallen;
    curqlevel = tmpql;
    totallen = LQUERY_HDRSIZE;
    while ((char*)curqlevel - (char*)tmpql < num * ITEMSIZE) {
        totallen += LQL_HDRSIZE;
        if (curqlevel->numvar) {
            lptr = GETVAR(curqlevel);
            while (lptr - GETVAR(curqlevel) < curqlevel->numvar) {
                totallen += MAXALIGN(LVAR_HDRSIZE + lptr->len);
                lptr++;
            }
        }
        curqlevel = NEXTLEV(curqlevel);
    }

    return totallen;
}

static void LqueryCopyLevel(lquery* result, lquery_level* cur, lquery_level* curqlevel, bool& wasbad)
{
    lquery_variant* lrptr;
    nodeitem* lptr;
    if (curqlevel->numvar) {
        lrptr = LQL_FIRST(cur);
        lptr = GETVAR(curqlevel);
        while (lptr - GETVAR(curqlevel) < curqlevel->numvar) {
            cur->totallen += MAXALIGN(LVAR_HDRSIZE + lptr->len);
            lrptr->len = lptr->len;
            lrptr->flag = lptr->flag;
            lrptr->val = LtreeCrc32Sz(lptr->start, lptr->len);
            LtreeCopyMemory(lrptr->name, lptr->start, lptr->len);
            lptr++;
            lrptr = LVAR_NEXT(lrptr);
        }
        pfree(GETVAR(curqlevel));
        if (cur->numvar > 1 || cur->flag != 0) {
            /* Not a simple match */
            wasbad = true;
        } else if (wasbad == false) {
            /* count leading simple matches */
            (result->firstgood)++;
        }
    } else {
        /* '*', so this isn't a simple match */
        wasbad = true;
    }
}

static lquery* LqueryBuildResult(lquery_level* tmpql, int num, int totallen, bool hasnot)
{
    lquery* result;
    lquery_level* cur;
    lquery_level* curqlevel;
    bool wasbad = false;
    result = (lquery*)palloc0(totallen);
    SET_VARSIZE(result, totallen);
    result->numlevel = num;
    result->firstgood = 0;
    result->flag = 0;
    if (hasnot)
        result->flag |= LQUERY_HASNOT;
    cur = LQUERY_FIRST(result);
    curqlevel = tmpql;
    while ((char*)curqlevel - (char*)tmpql < num * ITEMSIZE) {
        LtreeCopyMemory(cur, curqlevel, LQL_HDRSIZE);
        cur->totallen = LQL_HDRSIZE;
        LqueryCopyLevel(result, cur, curqlevel, wasbad);
        curqlevel = NEXTLEV(curqlevel);
        cur = LQL_NEXT(cur);
    }

    return result;
}

static lquery* ParseLquery(const char* buf, struct Node* escontext)
{
    const char* ptr;
    int num = 0;
    int totallen = 0;
    int numOR = 0;
    int state = LQPRS_WAITLEVEL;
    lquery* result;
    nodeitem* lptr = NULL;
    lquery_level* curqlevel;
    lquery_level* tmpql;
    bool hasnot = false;
    int charlen;
    int pos = 1; /* character position for error messages */

    ptr = buf;
    while (*ptr) {
        charlen = pg_mblen(ptr);
        if (t_iseq(ptr, '.')) {
            num++;
        } else if (t_iseq(ptr, '|')) {
            numOR++;
        }

        ptr += charlen;
    }

    num++;
    if (num > LQUERY_MAX_LEVELS) {
        ereturn(escontext, NULL,
                (errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
                 errmsg("number of lquery items (%d) exceeds the maximum allowed (%d)", num, LQUERY_MAX_LEVELS)));
    }
    curqlevel = tmpql = (lquery_level*)palloc0(ITEMSIZE * num);
    LqueryParser parser = {ptr, state, lptr, curqlevel, hasnot, numOR, pos, escontext};
    ptr = buf;
    while (*ptr) {
        charlen = pg_mblen(ptr);
        if (!LqueryParseCharacter(parser)) {
            return NULL;
        }

        ptr += charlen;
        if (state == LQPRS_WAITDELIM) {
            lptr->wlen++;
        }
        pos++;
    }

    if (state == LQPRS_WAITDELIM) {
        if (!FinishNodeitem(lptr, ptr, true, pos, escontext)) {
            return NULL;
        }
    } else if (state == LQPRS_WAITOPEN) {
        curqlevel->high = LTREE_MAX_LEVELS;
    } else if (state != LQPRS_WAITEND) {
        ereturn(escontext, NULL,
                (errcode(ERRCODE_SYNTAX_ERROR), errmsg("lquery syntax error"), errdetail("Unexpected end of input.")));
    }

    totallen = LqueryResultSize(tmpql, num);
    result = LqueryBuildResult(tmpql, num, totallen, hasnot);

    pfree(tmpql);
    return result;
}

/*
 * Close out parsing an ltree or lquery nodeitem:
 * compute the correct length, and complain if it's not OK
 */
static bool FinishNodeitem(nodeitem* lptr, const char* ptr, bool isLquery, int pos, struct Node* escontext)
{
    if (isLquery) {
        /*
         * Back up over any flag characters, and discount them from length and
         * position.
         */
        while (ptr > lptr->start && strchr("@*%", ptr[-1]) != NULL) {
            ptr--;
            lptr->wlen--;
            pos--;
        }
    }

    /* Now compute the byte length, which we weren't tracking before. */
    lptr->len = ptr - lptr->start;

    /* Complain if it's empty or too long */
    if (lptr->len == 0) {
        ereturn(escontext, false,
                (errcode(ERRCODE_SYNTAX_ERROR),
                 isLquery ? errmsg("lquery syntax error at character %d", pos)
                          : errmsg("ltree syntax error at character %d", pos),
                 errdetail("Empty labels are not allowed.")));
    }
    if (lptr->wlen > LTREE_LABEL_MAX_CHARS) {
        ereturn(escontext, false,
                (errcode(ERRCODE_NAME_TOO_LONG), errmsg("label string is too long"),
                 errdetail("Label length is %d, must be at most %d, at character %d.", lptr->wlen,
                           LTREE_LABEL_MAX_CHARS, pos)));
    }
    return true;
}

/*
 * expects an lquery
 * returns a null terminated string
 */
static char* DeparseLquery(const lquery* in)
{
    char *buf, *ptr;
    int i, j, totallen = 1;
    lquery_level* curqlevel;
    lquery_variant* curtlevel;

    curqlevel = LQUERY_FIRST(in);
    for (i = 0; i < in->numlevel; i++) {
        totallen++;
        if (curqlevel->numvar) {
            totallen += 1 + (curqlevel->numvar * 4) + curqlevel->totallen;
            if (curqlevel->flag & LQL_COUNT) {
                totallen += REPEAT_BOUND_COUNT * REPEAT_BOUND_TEXT_WIDTH + REPEAT_BOUND_PUNCTUATION;
            }
        } else {
            totallen += REPEAT_BOUND_COUNT * REPEAT_BOUND_TEXT_WIDTH + WILDCARD_BOUND_PUNCTUATION;
        }
        curqlevel = LQL_NEXT(curqlevel);
    }

    ptr = buf = (char*)palloc(totallen);
    curqlevel = LQUERY_FIRST(in);
    for (i = 0; i < in->numlevel; i++) {
        if (i != 0) {
            *ptr = '.';
            ptr++;
        }
        if (curqlevel->numvar) {
            if (curqlevel->flag & LQL_NOT) {
                *ptr = '!';
                ptr++;
            }
            curtlevel = LQL_FIRST(curqlevel);
            for (j = 0; j < curqlevel->numvar; j++) {
                if (j != 0) {
                    *ptr = '|';
                    ptr++;
                }
                LtreeCopyMemory(ptr, curtlevel->name, curtlevel->len);
                ptr += curtlevel->len;
                if ((curtlevel->flag & LVAR_SUBLEXEME)) {
                    *ptr = '%';
                    ptr++;
                }
                if ((curtlevel->flag & LVAR_INCASE)) {
                    *ptr = '@';
                    ptr++;
                }
                if ((curtlevel->flag & LVAR_ANYEND)) {
                    *ptr = '*';
                    ptr++;
                }
                curtlevel = LVAR_NEXT(curtlevel);
            }
        } else {
            *ptr = '*';
            ptr++;
        }

        if ((curqlevel->flag & LQL_COUNT) || curqlevel->numvar == 0) {
            if (curqlevel->low == curqlevel->high) {
                int printRc1 = sprintf_s(ptr, totallen - (ptr - buf), "{%d}", curqlevel->low);
                securec_check_ss(printRc1, "", "");
            } else if (curqlevel->low == 0) {
                if (curqlevel->high == LTREE_MAX_LEVELS) {
                    if (curqlevel->numvar == 0) {
                        /* This is default for '*', so print nothing */
                        *ptr = '\0';
                    } else {
                        int printRc2 = sprintf_s(ptr, totallen - (ptr - buf), "{,}");
                        securec_check_ss(printRc2, "", "");
                    }
                } else {
                    int printRc3 = sprintf_s(ptr, totallen - (ptr - buf), "{,%d}", curqlevel->high);
                    securec_check_ss(printRc3, "", "");
                }
            } else if (curqlevel->high == LTREE_MAX_LEVELS) {
                int printRc4 = sprintf_s(ptr, totallen - (ptr - buf), "{%d,}", curqlevel->low);
                securec_check_ss(printRc4, "", "");
            } else {
                int printRc5 = sprintf_s(ptr, totallen - (ptr - buf), "{%d,%d}", curqlevel->low, curqlevel->high);
                securec_check_ss(printRc5, "", "");
            }
            ptr = strchr(ptr, '\0');
        }

        curqlevel = LQL_NEXT(curqlevel);
    }

    *ptr = '\0';
    return buf;
}

/*
 * Basic lquery I/O functions
 */
extern "C" Datum lquery_in(PG_FUNCTION_ARGS);
PG_FUNCTION_INFO_V1(lquery_in);
Datum lquery_in(PG_FUNCTION_ARGS)
{
    char* buf = (char*)PG_GETARG_POINTER(0);
    lquery* res;

    if ((res = ParseLquery(buf, fcinfo->context)) == NULL) {
        PG_RETURN_NULL();
    }

    PG_RETURN_POINTER(res);
}

extern "C" Datum lquery_out(PG_FUNCTION_ARGS);
PG_FUNCTION_INFO_V1(lquery_out);
Datum lquery_out(PG_FUNCTION_ARGS)
{
    lquery* in = GetLqueryArgument(fcinfo, 0);

    PG_RETURN_POINTER(DeparseLquery(in));
}

/*
 * lquery type send function
 *
 * The type is sent as text in binary mode, so this is almost the same
 * as the output function, but it's prefixed with a version number so we
 * can change the binary format sent in future if necessary. For now,
 * only version 1 is supported.
 */
extern "C" Datum lquery_send(PG_FUNCTION_ARGS);
PG_FUNCTION_INFO_V1(lquery_send);
Datum lquery_send(PG_FUNCTION_ARGS)
{
    lquery* in = GetLqueryArgument(fcinfo, 0);
    StringInfoData buf;
    int version = 1;
    char* res = DeparseLquery(in);

    pq_begintypsend(&buf);
    pq_sendint8(&buf, version);
    pq_sendtext(&buf, res, strlen(res));
    pfree(res);

    PG_RETURN_BYTEA_P(pq_endtypsend(&buf));
}

/*
 * lquery type recv function
 *
 * The type is sent as text in binary mode, so this is almost the same
 * as the input function, but it's prefixed with a version number so we
 * can change the binary format sent in future if necessary. For now,
 * only version 1 is supported.
 */
extern "C" Datum lquery_recv(PG_FUNCTION_ARGS);
PG_FUNCTION_INFO_V1(lquery_recv);
Datum lquery_recv(PG_FUNCTION_ARGS)
{
    StringInfo buf = (StringInfo)PG_GETARG_POINTER(0);
    int version = pq_getmsgint(buf, 1);
    char* str;
    int nbytes;
    lquery* res;

    if (version != 1) {
        elog(ERROR, "unsupported lquery version number %d", version);
    }

    str = pq_getmsgtext(buf, buf->len - buf->cursor, &nbytes);
    res = ParseLquery(str, NULL);
    pfree(str);

    PG_RETURN_POINTER(res);
}
