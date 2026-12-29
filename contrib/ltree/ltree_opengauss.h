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

/* Private compatibility for the openGauss C++ backend. */
#ifndef LTREE_OPENGAUSS_H
#define LTREE_OPENGAUSS_H
#include "tsearch/ts_locale.h"
#include "nodes/nodes.h"

/* Bounded byte operations retain zero-length no-op semantics. */
template <typename Destination, typename Source>
static inline void LtreeCopyMemory(Destination* destination, const Source* source, Size bytes)
{
    if (bytes == 0) {
        return;
    }
    errno_t rc = memcpy_s(destination, bytes, source, bytes);
    securec_check(rc, "", "");
}

template <typename Destination>
static inline void LtreeSetMemory(Destination* destination, int value, Size bytes)
{
    if (bytes == 0) {
        return;
    }
    errno_t rc = memset_s(destination, bytes, value, bytes);
    securec_check(rc, "", "");
}

/* openGauss input functions report errors directly (no ErrorSaveContext). */
#define ereturn(context, value, ...) ereport(ERROR, (__VA_ARGS__))
static inline bool SoftErrorOccurred(const Node* context)
{
    return false;
}
static inline bool IsAlphaNumeric(const char* character)
{
    return t_isalpha(character) || t_isdigit(character);
}
extern uint64 ltreeHashBytesExtended(const unsigned char* k, int keylen, uint64 seed);
#endif
