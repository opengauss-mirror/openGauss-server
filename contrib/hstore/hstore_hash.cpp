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
 * Seeded hash from PostgreSQL REL_17_0 src/common/hashfn.c (Bob Jenkins).
 * Portions Copyright (c) 1994-2024, PostgreSQL Global Development Group.
 * Private copy: the native server does not export hash_bytes_extended.
 */
#include <climits>

#include "postgres.h"
#include "hstore.h"

enum HashByteCount {
    HASH_BYTES_0,
    HASH_BYTES_1,
    HASH_BYTES_2,
    HASH_BYTES_3,
    HASH_BYTES_4,
    HASH_BYTES_5,
    HASH_BYTES_6,
    HASH_BYTES_7,
    HASH_BYTES_8,
    HASH_BYTES_9,
    HASH_BYTES_10,
    HASH_BYTES_11,
    HASH_BYTES_12
};
static const uint32 HASH_WORD_BITS = sizeof(uint32) * CHAR_BIT;
static const uint32 HASH_ALIGN_MASK = sizeof(uint32) - 1;
static const uint32 HASH_INITIAL_SEED = 0x9e3779b9;
static const uint32 HASH_INITIAL_BIAS = 3923095;
static const uint32 HASH_ROTATE_4 = 4;
static const uint32 HASH_ROTATE_6 = 6;
static const uint32 HASH_ROTATE_8 = 8;
static const uint32 HASH_ROTATE_11 = 11;
static const uint32 HASH_ROTATE_14 = 14;
static const uint32 HASH_ROTATE_16 = 16;
static const uint32 HASH_ROTATE_19 = 19;
static const uint32 HASH_ROTATE_24 = 24;
static const uint32 HASH_ROTATE_25 = 25;
static const uint32 HASH_BYTE_SHIFT = CHAR_BIT;
static const uint32 HASH_TWO_BYTE_SHIFT = CHAR_BIT * HASH_BYTES_2;
static const uint32 HASH_THREE_BYTE_SHIFT = CHAR_BIT * HASH_BYTES_3;

static uint32 HashRotate(uint32 value, uint32 bits)
{
    return (value << bits) | (value >> (HASH_WORD_BITS - bits));
}

static void HashMix(uint32& a, uint32& b, uint32& c)
{
    a -= c;
    a ^= HashRotate(c, HASH_ROTATE_4);
    c += b;
    b -= a;
    b ^= HashRotate(a, HASH_ROTATE_6);
    a += c;
    c -= b;
    c ^= HashRotate(b, HASH_ROTATE_8);
    b += a;
    a -= c;
    a ^= HashRotate(c, HASH_ROTATE_16);
    c += b;
    b -= a;
    b ^= HashRotate(a, HASH_ROTATE_19);
    a += c;
    c -= b;
    c ^= HashRotate(b, HASH_ROTATE_4);
    b += a;
}

static void HashFinalize(uint32& a, uint32& b, uint32& c)
{
    c ^= b;
    c -= HashRotate(b, HASH_ROTATE_14);
    a ^= c;
    a -= HashRotate(c, HASH_ROTATE_11);
    b ^= a;
    b -= HashRotate(a, HASH_ROTATE_25);
    c ^= b;
    c -= HashRotate(b, HASH_ROTATE_16);
    a ^= c;
    a -= HashRotate(c, HASH_ROTATE_4);
    b ^= a;
    b -= HashRotate(a, HASH_ROTATE_14);
    c ^= b;
    c -= HashRotate(b, HASH_ROTATE_24);
}

static uint32 HashReadUnalignedWord(const unsigned char* data)
{
#ifdef WORDS_BIGENDIAN
    return data[HASH_BYTES_3] + (static_cast<uint32>(data[HASH_BYTES_2]) << HASH_BYTE_SHIFT) +
           (static_cast<uint32>(data[HASH_BYTES_1]) << HASH_TWO_BYTE_SHIFT) +
           (static_cast<uint32>(data[HASH_BYTES_0]) << HASH_THREE_BYTE_SHIFT);
#else
    return data[HASH_BYTES_0] + (static_cast<uint32>(data[HASH_BYTES_1]) << HASH_BYTE_SHIFT) +
           (static_cast<uint32>(data[HASH_BYTES_2]) << HASH_TWO_BYTE_SHIFT) +
           (static_cast<uint32>(data[HASH_BYTES_3]) << HASH_THREE_BYTE_SHIFT);
#endif
}

static void HashAlignedBlocks(const unsigned char*& data, uint32& len, uint32& a, uint32& b, uint32& c)
{
    const uint32* words = reinterpret_cast<const uint32*>(data);
    while (len >= HASH_BYTES_12) {
        a += words[HASH_BYTES_0];
        b += words[HASH_BYTES_1];
        c += words[HASH_BYTES_2];
        HashMix(a, b, c);
        words += HASH_BYTES_3;
        len -= HASH_BYTES_12;
    }
    data = reinterpret_cast<const unsigned char*>(words);
}

static void HashUnalignedBlocks(const unsigned char*& data, uint32& len, uint32& a, uint32& b, uint32& c)
{
    while (len >= HASH_BYTES_12) {
        a += HashReadUnalignedWord(data);
        b += HashReadUnalignedWord(data + HASH_BYTES_4);
        c += HashReadUnalignedWord(data + HASH_BYTES_8);
        HashMix(a, b, c);
        data += HASH_BYTES_12;
        len -= HASH_BYTES_12;
    }
}

static void HashAlignedTail(const unsigned char* k, uint32 len, uint32& a, uint32& b, uint32& c)
{
    const uint32* ka = reinterpret_cast<const uint32*>(k);
#ifdef WORDS_BIGENDIAN
    switch (len) {
        case HASH_BYTES_11:
            c += ((uint32)k[HASH_BYTES_10] << HASH_BYTE_SHIFT);
            /* fall through */
        case HASH_BYTES_10:
            c += ((uint32)k[HASH_BYTES_9] << HASH_TWO_BYTE_SHIFT);
            /* fall through */
        case HASH_BYTES_9:
            c += ((uint32)k[HASH_BYTES_8] << HASH_THREE_BYTE_SHIFT);
            /* fall through */
        case HASH_BYTES_8:
            /* the lowest byte of c is reserved for the length */
            b += ka[HASH_BYTES_1];
            a += ka[HASH_BYTES_0];
            break;
        case HASH_BYTES_7:
            b += ((uint32)k[HASH_BYTES_6] << HASH_BYTE_SHIFT);
            /* fall through */
        case HASH_BYTES_6:
            b += ((uint32)k[HASH_BYTES_5] << HASH_TWO_BYTE_SHIFT);
            /* fall through */
        case HASH_BYTES_5:
            b += ((uint32)k[HASH_BYTES_4] << HASH_THREE_BYTE_SHIFT);
            /* fall through */
        case HASH_BYTES_4:
            a += ka[HASH_BYTES_0];
            break;
        case HASH_BYTES_3:
            a += ((uint32)k[HASH_BYTES_2] << HASH_BYTE_SHIFT);
            /* fall through */
        case HASH_BYTES_2:
            a += ((uint32)k[HASH_BYTES_1] << HASH_TWO_BYTE_SHIFT);
            /* fall through */
        case HASH_BYTES_1:
            a += ((uint32)k[HASH_BYTES_0] << HASH_THREE_BYTE_SHIFT);
            break;
        default:
            break;
    }
#else  /* !WORDS_BIGENDIAN */
    switch (len) {
        case HASH_BYTES_11:
            c += ((uint32)k[HASH_BYTES_10] << HASH_THREE_BYTE_SHIFT);
            /* fall through */
        case HASH_BYTES_10:
            c += ((uint32)k[HASH_BYTES_9] << HASH_TWO_BYTE_SHIFT);
            /* fall through */
        case HASH_BYTES_9:
            c += ((uint32)k[HASH_BYTES_8] << HASH_BYTE_SHIFT);
            /* fall through */
        case HASH_BYTES_8:
            /* the lowest byte of c is reserved for the length */
            b += ka[HASH_BYTES_1];
            a += ka[HASH_BYTES_0];
            break;
        case HASH_BYTES_7:
            b += ((uint32)k[HASH_BYTES_6] << HASH_TWO_BYTE_SHIFT);
            /* fall through */
        case HASH_BYTES_6:
            b += ((uint32)k[HASH_BYTES_5] << HASH_BYTE_SHIFT);
            /* fall through */
        case HASH_BYTES_5:
            b += k[HASH_BYTES_4];
            /* fall through */
        case HASH_BYTES_4:
            a += ka[HASH_BYTES_0];
            break;
        case HASH_BYTES_3:
            a += ((uint32)k[HASH_BYTES_2] << HASH_TWO_BYTE_SHIFT);
            /* fall through */
        case HASH_BYTES_2:
            a += ((uint32)k[HASH_BYTES_1] << HASH_BYTE_SHIFT);
            /* fall through */
        case HASH_BYTES_1:
            a += k[HASH_BYTES_0];
            break;
        default:
            break;
    }
#endif /* WORDS_BIGENDIAN */
}

static void HashUnalignedTail(const unsigned char* k, uint32 len, uint32& a, uint32& b, uint32& c)
{
#ifdef WORDS_BIGENDIAN
    switch (len) {
        case HASH_BYTES_11:
            c += ((uint32)k[HASH_BYTES_10] << HASH_BYTE_SHIFT);
            /* fall through */
        case HASH_BYTES_10:
            c += ((uint32)k[HASH_BYTES_9] << HASH_TWO_BYTE_SHIFT);
            /* fall through */
        case HASH_BYTES_9:
            c += ((uint32)k[HASH_BYTES_8] << HASH_THREE_BYTE_SHIFT);
            /* fall through */
        case HASH_BYTES_8:
            /* the lowest byte of c is reserved for the length */
            b += k[HASH_BYTES_7];
            /* fall through */
        case HASH_BYTES_7:
            b += ((uint32)k[HASH_BYTES_6] << HASH_BYTE_SHIFT);
            /* fall through */
        case HASH_BYTES_6:
            b += ((uint32)k[HASH_BYTES_5] << HASH_TWO_BYTE_SHIFT);
            /* fall through */
        case HASH_BYTES_5:
            b += ((uint32)k[HASH_BYTES_4] << HASH_THREE_BYTE_SHIFT);
            /* fall through */
        case HASH_BYTES_4:
            a += k[HASH_BYTES_3];
            /* fall through */
        case HASH_BYTES_3:
            a += ((uint32)k[HASH_BYTES_2] << HASH_BYTE_SHIFT);
            /* fall through */
        case HASH_BYTES_2:
            a += ((uint32)k[HASH_BYTES_1] << HASH_TWO_BYTE_SHIFT);
            /* fall through */
        case HASH_BYTES_1:
            a += ((uint32)k[HASH_BYTES_0] << HASH_THREE_BYTE_SHIFT);
            break;
        default:
            break;
    }
#else  /* !WORDS_BIGENDIAN */
    switch (len) {
        case HASH_BYTES_11:
            c += ((uint32)k[HASH_BYTES_10] << HASH_THREE_BYTE_SHIFT);
            /* fall through */
        case HASH_BYTES_10:
            c += ((uint32)k[HASH_BYTES_9] << HASH_TWO_BYTE_SHIFT);
            /* fall through */
        case HASH_BYTES_9:
            c += ((uint32)k[HASH_BYTES_8] << HASH_BYTE_SHIFT);
            /* fall through */
        case HASH_BYTES_8:
            /* the lowest byte of c is reserved for the length */
            b += ((uint32)k[HASH_BYTES_7] << HASH_THREE_BYTE_SHIFT);
            /* fall through */
        case HASH_BYTES_7:
            b += ((uint32)k[HASH_BYTES_6] << HASH_TWO_BYTE_SHIFT);
            /* fall through */
        case HASH_BYTES_6:
            b += ((uint32)k[HASH_BYTES_5] << HASH_BYTE_SHIFT);
            /* fall through */
        case HASH_BYTES_5:
            b += k[HASH_BYTES_4];
            /* fall through */
        case HASH_BYTES_4:
            a += ((uint32)k[HASH_BYTES_3] << HASH_THREE_BYTE_SHIFT);
            /* fall through */
        case HASH_BYTES_3:
            a += ((uint32)k[HASH_BYTES_2] << HASH_TWO_BYTE_SHIFT);
            /* fall through */
        case HASH_BYTES_2:
            a += ((uint32)k[HASH_BYTES_1] << HASH_BYTE_SHIFT);
            /* fall through */
        case HASH_BYTES_1:
            a += k[HASH_BYTES_0];
            break;
        default:
            break;
    }
#endif /* WORDS_BIGENDIAN */
}

uint64 hstoreHashBytesExtended(const unsigned char* data, int keylen, uint64 seed)
{
    uint32 len = keylen;
    uint32 a = HASH_INITIAL_SEED + len + HASH_INITIAL_BIAS;
    uint32 b = a;
    uint32 c = a;
    if (seed != 0) {
        a += static_cast<uint32>(seed >> HASH_WORD_BITS);
        b += static_cast<uint32>(seed);
        HashMix(a, b, c);
    }
    if ((reinterpret_cast<uintptr_t>(data) & HASH_ALIGN_MASK) == 0) {
        HashAlignedBlocks(data, len, a, b, c);
        HashAlignedTail(data, len, a, b, c);
    } else {
        HashUnalignedBlocks(data, len, a, b, c);
        HashUnalignedTail(data, len, a, b, c);
    }
    HashFinalize(a, b, c);
    return (static_cast<uint64>(b) << HASH_WORD_BITS) | c;
}
