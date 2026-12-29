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

/* src/bin/psql/mbprint.h */
#ifndef MBPRINT_H
#define MBPRINT_H

struct lineptr {
    unsigned char* ptr;
    int width;
};

extern unsigned char* mbvalidate(unsigned char* pwcs, int encoding);
extern int pg_wcswidth(const char* pwcs, size_t len, int encoding);
extern void pg_wcsformat(
    const unsigned char* pwcs, size_t len, int encoding, struct lineptr* lines, int count, int max_bytes);
extern void pg_wcssize(const unsigned char* pwcs, size_t len, int encoding, int* width, int* height, int* format_size);

#endif /* MBPRINT_H */

