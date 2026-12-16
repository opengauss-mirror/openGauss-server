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

/* Compatibility helpers for the openGauss C++ backend. */
#ifndef TRGM_OPENGAUSS_H
#define TRGM_OPENGAUSS_H
#include "tsearch/ts_locale.h"
#include "nodes/nodes.h"

#include "utils/builtins.h"
#include "utils/memutils.h"
#include "utils/pg_crc.h"

/* Bounded byte operations retain zero-length no-op semantics. */
template <typename Destination, typename Source>
static inline void TrgmCopyMemory(Destination* destination, const Source* source, Size bytes)
{
    if (bytes == 0) {
        return;
    }
    errno_t rc = memcpy_s(destination, bytes, source, bytes);
    securec_check(rc, "", "");
}

template <typename Destination, typename Source>
static inline void TrgmMoveMemory(Destination* destination, const Source* source, Size bytes)
{
    if (bytes == 0) {
        return;
    }
    errno_t rc = memmove_s(destination, bytes, source, bytes);
    securec_check(rc, "", "");
}

template <typename Destination>
static inline void TrgmSetMemory(Destination* destination, int value, Size bytes)
{
    if (bytes == 0) {
        return;
    }
    errno_t rc = memset_s(destination, bytes, value, bytes);
    securec_check(rc, "", "");
}

#define INIT_LEGACY_CRC32 INIT_CRC32
#define COMP_LEGACY_CRC32 COMP_CRC32
#define FIN_LEGACY_CRC32 FIN_CRC32
#define MAX_MULTIBYTE_CHAR_LEN 4
static inline int pg_cmp_s32(int32 a, int32 b)
{
    return (a > b) - (a < b);
}
#define MARK_GUC_PREFIX_RESERVED EmitWarningsOnPlaceholders
static inline bool IsAlphaNumeric(const char* character)
{
    return t_isalpha(character) || t_isdigit(character);
}
#define COLOR_WHITE 0
#define COLOR_RAINBOW (-2)
template <typename Element>
static size_t Qunique(Element* base, size_t count, size_t width, int (*compare)(const void*, const void*))
{
    if (!count) {
        return 0;
    }
    char* bytes = (char*)base;
    size_t kept = 1;
    for (size_t i = 1; i < count; i++) {
        if (compare(bytes + (kept - 1) * width, bytes + i * width)) {
            if (kept != i) {
                TrgmMoveMemory(bytes + kept * width, bytes + i * width, width);
            }
            kept++;
        }
    }
    return kept;
}
#endif
