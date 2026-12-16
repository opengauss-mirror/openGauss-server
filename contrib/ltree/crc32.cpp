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
 * Portions Copyright (c) 1998-2010, Zend Technologies Ltd. (http://www.zend.com)
 */

/* Both POSIX and CRC32 checksums */

/* contrib/ltree/crc32.c */

/*
 * Implements CRC-32, as used in ltree.
 *
 * Note that the CRC is used in the on-disk format of GiST indexes, so we
 * must stay backwards-compatible!
 */

#include "postgres.h"
#include "knl/knl_variable.h"
#include "ltree.h"

#ifdef LOWER_NODE
#include <ctype.h>
#define TOLOWER(x) tolower((unsigned char)(x))
#else
#define TOLOWER(x) (x)
#endif

#include "utils/pg_crc.h"
#include "crc32.h"

unsigned int LtreeCrc32Sz(const char* buf, int size)
{
    pg_crc32 crc;
    const char* p = buf;

    INIT_TRADITIONAL_CRC32(crc);
    while (size > 0) {
        char c = (char)TOLOWER(*p);

        COMP_TRADITIONAL_CRC32(crc, &c, 1);
        size--;
        p++;
    }
    FIN_TRADITIONAL_CRC32(crc);
    return (unsigned int)crc;
}
