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
 * JSON conversions from PostgreSQL REL_17_0 contrib/hstore/hstore_io.c.
 * Keep the native hstore representation and C++ build.
 */
#include "postgres.h"
#include "hstore.h"
#include "lib/stringinfo.h"
#include "utils/builtins.h"
#include "utils/json.h"
#include "utils/jsonb.h"

/* RFC 8259 number grammar.  The native JSON lexer has no non-throwing
 * number-validation entry point.  Check bounded bytes without parsing a
 * numeric value: JSON permits exponents outside the numeric type's range.
 */
static bool hstoreIsValidJsonNumber(const char* str, size_t len)
{
    size_t i = 0;
    if (i < len && str[i] == '-') {
        ++i;
    }
    if (i == len) {
        return false;
    }
    if (str[i] == '0') {
        ++i;
    } else if (str[i] >= '1' && str[i] <= '9') {
        do {
            ++i;
        } while (i < len && str[i] >= '0' && str[i] <= '9');
    } else {
        return false;
    }
    if (i < len && str[i] == '.') {
        size_t start = ++i;
        while (i < len && str[i] >= '0' && str[i] <= '9') {
            ++i;
        }
        if (i == start) {
            return false;
        }
    }
    if (i < len && (str[i] == 'e' || str[i] == 'E')) {
        ++i;
        if (i < len && (str[i] == '+' || str[i] == '-')) {
            ++i;
        }
        size_t start = i;
        while (i < len && str[i] >= '0' && str[i] <= '9') {
            ++i;
        }
        if (i == start) {
            return false;
        }
    }
    return i == len;
}

/* Unlike PG17, native JsonbValue requires an explicit buffer-size estimate. */
static JsonbValue* hstorePushJsonbValue(JsonbParseState** state, int token, JsonbValue* value)
{
    if (value != NULL) {
        value->estSize = sizeof(JEntry);
        if (value->type == jbvString) {
            value->estSize += value->string.len;
        } else if (value->type == jbvNumeric) {
            value->estSize += sizeof(JEntry) + VARSIZE_ANY(value->numeric);
        }
    }
    return pushJsonbValue(state, token, value);
}

/*
 * hstore_to_json_loose
 *
 * This is a heuristic conversion to json which treats
 * 't' and 'f' as booleans and strings that look like numbers as numbers,
 * as long as they don't start with a leading zero followed by another digit
 * (think zip codes or phone numbers starting with 0).
 */
extern "C" Datum hstore_to_json_loose(PG_FUNCTION_ARGS);
PG_FUNCTION_INFO_V1(hstore_to_json_loose);
Datum hstore_to_json_loose(PG_FUNCTION_ARGS)
{
    HStore* in = PG_GETARG_HS(0);
    int i;
    int count = HS_COUNT(in);
    char* base = STRPTR(in);
    HEntry* entries = ARRPTR(in);
    StringInfoData tmp;
    StringInfoData dst;

    if (count == 0) {
        PG_RETURN_TEXT_P(cstring_to_text_with_len("{}", sizeof("{}") - 1));
    }

    initStringInfo(&tmp);
    initStringInfo(&dst);

    appendStringInfoChar(&dst, '{');

    for (i = 0; i < count; i++) {
        resetStringInfo(&tmp);
        appendBinaryStringInfo(&tmp, HS_KEY(entries, base, i), HS_KEYLEN(entries, i));
        escape_json(&dst, tmp.data);
        appendStringInfoString(&dst, ": ");
        if (HS_VALISNULL(entries, i)) {
            appendStringInfoString(&dst, "null");
        } else if (HS_VALLEN(entries, i) == 1 && *(HS_VAL(entries, base, i)) == 't') {
            /* guess that values of 't' or 'f' are booleans */
            appendStringInfoString(&dst, "true");
        } else if (HS_VALLEN(entries, i) == 1 && *(HS_VAL(entries, base, i)) == 'f') {
            appendStringInfoString(&dst, "false");
        } else {
            resetStringInfo(&tmp);
            appendBinaryStringInfo(&tmp, HS_VAL(entries, base, i), HS_VALLEN(entries, i));
            if (hstoreIsValidJsonNumber(tmp.data, tmp.len)) {
                appendBinaryStringInfo(&dst, tmp.data, tmp.len);
            } else {
                escape_json(&dst, tmp.data);
            }
        }

        if (i + 1 != count) {
            appendStringInfoString(&dst, ", ");
        }
    }
    appendStringInfoChar(&dst, '}');

    PG_RETURN_TEXT_P(cstring_to_text_with_len(dst.data, dst.len));
}

extern "C" Datum hstore_to_json(PG_FUNCTION_ARGS);
PG_FUNCTION_INFO_V1(hstore_to_json);
Datum hstore_to_json(PG_FUNCTION_ARGS)
{
    HStore* in = PG_GETARG_HS(0);
    int i;
    int count = HS_COUNT(in);
    char* base = STRPTR(in);
    HEntry* entries = ARRPTR(in);
    StringInfoData tmp;
    StringInfoData dst;

    if (count == 0) {
        PG_RETURN_TEXT_P(cstring_to_text_with_len("{}", sizeof("{}") - 1));
    }

    initStringInfo(&tmp);
    initStringInfo(&dst);

    appendStringInfoChar(&dst, '{');

    for (i = 0; i < count; i++) {
        resetStringInfo(&tmp);
        appendBinaryStringInfo(&tmp, HS_KEY(entries, base, i), HS_KEYLEN(entries, i));
        escape_json(&dst, tmp.data);
        appendStringInfoString(&dst, ": ");
        if (HS_VALISNULL(entries, i)) {
            appendStringInfoString(&dst, "null");
        } else {
            resetStringInfo(&tmp);
            appendBinaryStringInfo(&tmp, HS_VAL(entries, base, i), HS_VALLEN(entries, i));
            escape_json(&dst, tmp.data);
        }

        if (i + 1 != count) {
            appendStringInfoString(&dst, ", ");
        }
    }
    appendStringInfoChar(&dst, '}');

    PG_RETURN_TEXT_P(cstring_to_text_with_len(dst.data, dst.len));
}

extern "C" Datum hstore_to_jsonb(PG_FUNCTION_ARGS);
PG_FUNCTION_INFO_V1(hstore_to_jsonb);
Datum hstore_to_jsonb(PG_FUNCTION_ARGS)
{
    HStore* in = PG_GETARG_HS(0);
    int i;
    int count = HS_COUNT(in);
    char* base = STRPTR(in);
    HEntry* entries = ARRPTR(in);
    JsonbParseState* state = NULL;
    JsonbValue* res;

    (void)hstorePushJsonbValue(&state, WJB_BEGIN_OBJECT, NULL);

    for (i = 0; i < count; i++) {
        JsonbValue key;
        JsonbValue val;

        key.type = jbvString;
        key.string.len = HS_KEYLEN(entries, i);
        key.string.val = HS_KEY(entries, base, i);

        (void)hstorePushJsonbValue(&state, WJB_KEY, &key);
        if (HS_VALISNULL(entries, i)) {
            val.type = jbvNull;
        } else {
            val.type = jbvString;
            val.string.len = HS_VALLEN(entries, i);
            val.string.val = HS_VAL(entries, base, i);
        }
        (void)hstorePushJsonbValue(&state, WJB_VALUE, &val);
    }

    res = hstorePushJsonbValue(&state, WJB_END_OBJECT, NULL);

    PG_RETURN_POINTER(JsonbValueToJsonb(res));
}

extern "C" Datum hstore_to_jsonb_loose(PG_FUNCTION_ARGS);
PG_FUNCTION_INFO_V1(hstore_to_jsonb_loose);
Datum hstore_to_jsonb_loose(PG_FUNCTION_ARGS)
{
    HStore* in = PG_GETARG_HS(0);
    int i;
    int count = HS_COUNT(in);
    char* base = STRPTR(in);
    HEntry* entries = ARRPTR(in);
    JsonbParseState* state = NULL;
    JsonbValue* res;
    StringInfoData tmp;

    initStringInfo(&tmp);

    (void)hstorePushJsonbValue(&state, WJB_BEGIN_OBJECT, NULL);

    for (i = 0; i < count; i++) {
        JsonbValue key;
        JsonbValue val;

        key.type = jbvString;
        key.string.len = HS_KEYLEN(entries, i);
        key.string.val = HS_KEY(entries, base, i);

        (void)hstorePushJsonbValue(&state, WJB_KEY, &key);
        if (HS_VALISNULL(entries, i)) {
            val.type = jbvNull;
        } else if (HS_VALLEN(entries, i) == 1 && *(HS_VAL(entries, base, i)) == 't') {
            /* guess that values of 't' or 'f' are booleans */
            val.type = jbvBool;
            val.boolean = true;
        } else if (HS_VALLEN(entries, i) == 1 && *(HS_VAL(entries, base, i)) == 'f') {
            val.type = jbvBool;
            val.boolean = false;
        } else {
            resetStringInfo(&tmp);
            appendBinaryStringInfo(&tmp, HS_VAL(entries, base, i), HS_VALLEN(entries, i));
            if (hstoreIsValidJsonNumber(tmp.data, tmp.len)) {
                Datum numd;

                val.type = jbvNumeric;
                numd = DirectFunctionCall3(numeric_in, CStringGetDatum(tmp.data), ObjectIdGetDatum(InvalidOid),
                                           Int32GetDatum(-1));
                val.numeric = DatumGetNumeric(numd);
            } else {
                val.type = jbvString;
                val.string.len = HS_VALLEN(entries, i);
                val.string.val = HS_VAL(entries, base, i);
            }
        }
        (void)hstorePushJsonbValue(&state, WJB_VALUE, &val);
    }

    res = hstorePushJsonbValue(&state, WJB_END_OBJECT, NULL);

    PG_RETURN_POINTER(JsonbValueToJsonb(res));
}
