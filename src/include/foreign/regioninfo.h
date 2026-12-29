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

/* ---------------------------------------------------------------------------------------
 * 
 * regioninfo.h
 *        support the obs foreign table, we get the region info from
 *        the region_map file, and clean the region info in database.
 * 
 * Portions Copyright (c) 1996-2012, PostgreSQL Global Development Group
 * 
 * IDENTIFICATION
 *        src/include/foreign/regioninfo.h
 *
 * ---------------------------------------------------------------------------------------
 */
#ifndef GAUSSDB_FOREIGN_REGIION_INFO
#define GAUSSDB_FOREIGN_REGIION_INFO

#include "postgres.h"
#include "knl/knl_variable.h"
#include "commands/defrem.h"
#include "nodes/parsenodes.h"

char* readDataFromJsonFile(char* region);

#endif
