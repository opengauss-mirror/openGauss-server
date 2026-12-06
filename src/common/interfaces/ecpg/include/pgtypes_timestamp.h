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

/* src/interfaces/ecpg/include/pgtypes_timestamp.h */

#ifndef PGTYPES_TIMESTAMP
#define PGTYPES_TIMESTAMP

/* pgtypes_interval.h includes ecpg_config.h */
#include <pgtypes_interval.h>

#ifdef HAVE_INT64_TIMESTAMP
typedef int64 timestamp;
typedef int64 TimestampTz;
#else
typedef double timestamp;
typedef double TimestampTz;
#endif

#ifdef __cplusplus
extern "C" {
#endif

extern timestamp PGTYPEStimestamp_from_asc(char*, char**);
extern char* PGTYPEStimestamp_to_asc(timestamp);
extern int PGTYPEStimestamp_sub(timestamp*, timestamp*, interval*);
extern int PGTYPEStimestamp_fmt_asc(timestamp*, char*, int, const char*);
extern void PGTYPEStimestamp_current(timestamp*);
extern int PGTYPEStimestamp_defmt_asc(char*, const char*, timestamp*);
extern int PGTYPEStimestamp_add_interval(timestamp* tin, interval* span, timestamp* tout);
extern int PGTYPEStimestamp_sub_interval(timestamp* tin, interval* span, timestamp* tout);

#ifdef __cplusplus
}
#endif

#endif /* PGTYPES_TIMESTAMP */
