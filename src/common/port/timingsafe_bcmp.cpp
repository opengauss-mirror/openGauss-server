/* -------------------------------------------------------------------------
 *
 * timingsafe_bcmp.cpp
 *	  Constant-time memory comparison for secrets (passwords, tokens).
 *
 * Based on OpenBSD timingsafe_bcmp / PostgreSQL src/port/timingsafe_bcmp.c.
 * Prefer OpenSSL CRYPTO_memcmp when SSL is enabled.
 *
 * Copyright (c) 2010 Damien Miller.  All rights reserved.
 *
 * Permission to use, copy, modify, and distribute this software for any
 * purpose with or without fee is hereby granted, provided that the above
 * copyright notice and this permission notice appear in all copies.
 *
 * THE SOFTWARE IS PROVIDED "AS IS" AND THE AUTHOR DISCLAIMS ALL WARRANTIES
 * WITH REGARD TO THIS SOFTWARE INCLUDING ALL IMPLIED WARRANTIES OF
 * MERCHANTABILITY AND FITNESS. IN NO EVENT SHALL THE AUTHOR BE LIABLE FOR
 * ANY SPECIAL, DIRECT, INDIRECT, OR CONSEQUENTIAL DAMAGES OR ANY DAMAGES
 * WHATSOEVER RESULTING FROM LOSS OF USE, DATA OR PROFITS, WHETHER IN AN
 * ACTION OF CONTRACT, NEGLIGENCE OR OTHER TORTIOUS ACTION, ARISING OUT OF
 * OR IN CONNECTION WITH THE USE OR PERFORMANCE OF THIS SOFTWARE.
 *
 * IDENTIFICATION
 *	  src/common/port/timingsafe_bcmp.cpp
 *
 * -------------------------------------------------------------------------
 */
#include "c.h"

#ifdef USE_SSL
#include <openssl/crypto.h>
#endif

int timingsafe_bcmp(const void* b1, const void* b2, size_t n)
{
#ifdef USE_SSL
    return CRYPTO_memcmp(b1, b2, n);
#else
    const unsigned char* p1 = (const unsigned char*)b1;
    const unsigned char* p2 = (const unsigned char*)b2;
    int ret = 0;

    for (; n > 0; n--) {
        ret |= *p1++ ^ *p2++;
    }
    return (ret != 0);
#endif
}
