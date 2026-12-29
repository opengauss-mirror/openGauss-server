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

/*
 * This file and its contents are licensed under the Apache License 2.0.
 * Please see the included NOTICE for copyright information and
 * LICENSE-APACHE for a copy of the license.
 */
#ifndef TIMESCALEDB_TIME_BUCKET_H
#define TIMESCALEDB_TIME_BUCKET_H

#include <postgres.h>
#include <fmgr.h>

#include "export.h"

extern "C"  TSDLLEXPORT Datum ts_int16_bucket(PG_FUNCTION_ARGS);
extern "C"  TSDLLEXPORT Datum ts_int32_bucket(PG_FUNCTION_ARGS);
extern "C"  TSDLLEXPORT Datum ts_int64_bucket(PG_FUNCTION_ARGS);
extern "C"  TSDLLEXPORT Datum ts_date_bucket(PG_FUNCTION_ARGS);
extern "C"  TSDLLEXPORT Datum ts_timestamp_bucket(PG_FUNCTION_ARGS);
extern "C"  TSDLLEXPORT Datum ts_timestamptz_bucket(PG_FUNCTION_ARGS);

extern TSDLLEXPORT int64 ts_time_bucket_by_type(int64 interval, int64 timestamp, Oid type);

#endif /* TIMESCALEDB_TIME_BUCKET_H */
