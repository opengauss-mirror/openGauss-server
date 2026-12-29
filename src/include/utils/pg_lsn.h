/* ---------------------------------------------------------------------------------------
 * 
 * pg_lsn.h
 *      Declarations for operations on log sequence numbers (LSNs) of
 *		PostgreSQL.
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
 * Portions Copyright (c) 1996-2017, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 *
 * IDENTIFICATION
 *        src/include/utils/pg_lsn.h
 *
 * ---------------------------------------------------------------------------------------
 */
#ifndef PG_LSN_H
#define PG_LSN_H

#include "fmgr.h"
#include "access/xlogdefs.h"

#define DatumGetLSN(X) ((XLogRecPtr)DatumGetInt64(X))
#define LSNGetDatum(X) (Int64GetDatum((int64)(X)))

#define PG_GETARG_LSN(n) DatumGetLSN(PG_GETARG_DATUM(n))
#define PG_RETURN_LSN(x) return LSNGetDatum(x)
#ifdef ENABLE_NEON
extern XLogRecPtr pg_lsn_in_internal(const char *str, bool *have_error);
#endif
#endif /* PG_LSN_H */
