/* ---------------------------------------------------------------------------------------
 * 
 * build_query.h
 *        interfaces used by cm_ctl and gs_ctl to display build progress
 *
 * Copyright (c) 2026 Huawei Technologies Co., Ltd.
 * openGauss-server is licensed under Mulan PSL v2.
 * You can use this software according to the terms and conditions of the Mulan PSL v2.
 * You may obtain a copy of Mulan PSL v2 at:
 *          http://license.coscl.org.cn/MulanPSL2
 * THIS SOFTWARE IS PROVIDED ON AN "AS IS" BASIS, WITHOUT WARRANTIES OF ANY KIND,
 * EITHER EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO NON-INFRINGEMENT,
 * MERCHANTABILITY OR FIT FOR A PARTICULAR PURPOSE.
 * See the Mulan PSL v2 for more details.
 * Portions Copyright (c) 2010-2012, Postgres-XC Development Group
 * Portions Copyright (c) 1996-2011, PostgreSQL Global Development Group
 * 
 * IDENTIFICATION
 *        src/include/common/build_query/build_query.h
 *
 * ---------------------------------------------------------------------------------------
 */

#ifndef BUILD_QUERY_H
#define BUILD_QUERY_H

#include "c.h"
#include "replication/replicainternal.h"

#define KB_PER_MB (1024)
#define KB_PER_GB (1024 * 1024)
#define KB_PER_TB (1024 * 1024 * 1024)

#define S_PER_MIN 60
#define S_PER_H (60 * 60)

#define REPORT_TIMEOUT 30   /* report and calculate sync speed every 30s */
#define CACULATE_MIN_TIME 2 /* calculate sync speed at least every 2s */

extern char* show_estimated_time(int time);
extern char* show_datasize(uint64 size);
extern void UpdateDBStateFile(char* path, GaussState* state);

#endif

