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
 * This file and its contents are licensed under the Timescale License.
 * Please see the included NOTICE for copyright information and
 * LICENSE-TIMESCALE for a copy of the license.
 */

#ifndef TIMESCALEDB_TSL_NODES_GAPFILL_H
#define TIMESCALEDB_TSL_NODES_GAPFILL_H

#include <postgres.h>
#include <fmgr.h>

#define GAPFILL_FUNCTION "time_bucket_gapfill"
#define GAPFILL_LOCF_FUNCTION "locf"
#define GAPFILL_INTERPOLATE_FUNCTION "interpolate"

extern "C" Datum gapfill_marker(PG_FUNCTION_ARGS);
extern "C" Datum gapfill_int16_time_bucket(PG_FUNCTION_ARGS);
extern "C" Datum gapfill_int32_time_bucket(PG_FUNCTION_ARGS);
extern "C" Datum gapfill_int64_time_bucket(PG_FUNCTION_ARGS);
extern "C" Datum gapfill_timestamp_time_bucket(PG_FUNCTION_ARGS);
extern "C" Datum gapfill_timestamptz_time_bucket(PG_FUNCTION_ARGS);
extern "C" Datum gapfill_date_time_bucket(PG_FUNCTION_ARGS);

#endif /* TIMESCALEDB_TSL_NODES_GAPFILL_H */
