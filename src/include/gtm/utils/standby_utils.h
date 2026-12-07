/* -------------------------------------------------------------------------
 *
 * standby_utils.h
 *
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
 * Portions Copyright (c) 1996-2010, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 * Portions Copyright (c) 2010-2012 Postgres-XC Development Group
 *
 * src/include/gtm/standby_utils.h
 *
 * -------------------------------------------------------------------------
 */

#ifndef STANDBY_UTILS_H
#define STANDBY_UTILS_H

#include "gtm/gtm_c.h"

bool Recovery_IsPrimary(void);
bool Recovery_IsStandby(void);
bool Recovery_IsPending(void);
bool Recovery_InProgress(void);
GTMServerMode Recovery_Mode(void);

void Recovery_StandbySetStandby(GTMServerMode mode);
void Recovery_InitStandbyLock(void);
void Recovery_SetPosition(int HA, int local);
void Recovery_GetPosition(int* HA, int* local);

#endif
