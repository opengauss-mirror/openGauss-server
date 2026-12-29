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

/* src/interfaces/ecpg/include/pgtypes_date.h */

#ifndef PGTYPES_DATETIME
#define PGTYPES_DATETIME

#include <pgtypes_timestamp.h>

typedef long date;

#ifdef __cplusplus
extern "C" {
#endif

extern date* PGTYPESdate_new(void);
extern void PGTYPESdate_free(date*);
extern date PGTYPESdate_from_asc(char*, char**);
extern char* PGTYPESdate_to_asc(date);
extern date PGTYPESdate_from_timestamp(timestamp);
extern void PGTYPESdate_julmdy(date, int*);
extern void PGTYPESdate_mdyjul(int*, date*);
extern int PGTYPESdate_dayofweek(date);
extern void PGTYPESdate_today(date*);
extern int PGTYPESdate_defmt_asc(date*, const char*, char*);
extern int PGTYPESdate_fmt_asc(date, const char*, char*);

#ifdef __cplusplus
}
#endif

#endif /* PGTYPES_DATETIME */
