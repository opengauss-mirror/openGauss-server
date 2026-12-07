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

/* --------------------------------------------------------------------------
 *
 * copyops.h
 *		Routines for manipulation of remote COPY data
 *
 *
 * Copyright (c) 2010-2012 Postgres-XC Development Group
 *
 *
 * IDENTIFICATION
 *		src/include/pgxc/copyops.h
 *
 * -------------------------------------------------------------------------
 */

#ifndef COPYOPS_H
#define COPYOPS_H

#include "access/tupdesc.h"

/* Type of data delimiter used for data redistribution using remote COPY */
#define COPYOPS_DELIMITER '\t'

extern char** CopyOps_RawDataToArrayField(TupleDesc tupdesc, char* message, int len);
extern char* CopyOps_BuildOneRowTo(TupleDesc tupdesc, Datum* values, const bool* nulls, int* len);

#endif
