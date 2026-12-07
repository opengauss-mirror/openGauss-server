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

/* --------------------------------------------------------------------
 * guc_sql.h
 *
 * External declarations pertaining to backend/utils/misc/guc-file.l
 * and backend/utils/misc/guc/guc_sql.cpp
 *
 * Portions Copyright (c) 2021, openGauss Contributors
 * Copyright (c) 2000-2012, PostgreSQL Global Development Group
 * Written by Peter Eisentraut <peter_e@gmx.net>.
 *
 * src/include/utils/guc_sql.h
 * --------------------------------------------------------------------
 */
#ifndef GUC_SQL_H
#define GUC_SQL_H

typedef struct behavior_compat_entry {
    const char* name; /* name of behavior compat entry */
    int64 flag;         /* bit flag position */
} behavior_compat_entry;

extern void InitSqlConfigureNames();
extern char* GetCompatOptions(const char* value);

#endif /* GUC_SQL_H */
