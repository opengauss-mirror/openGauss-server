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
#ifndef TIMESCALEDB_TSL_CONTINUOUS_AGGS_DROP_H
#define TIMESCALEDB_TSL_CONTINUOUS_AGGS_DROP_H

#include <postgres.h>

#include <chunk.h>

extern void ts_continuous_agg_drop_chunks_by_chunk_id(
	int32 raw_hypertable_id, Chunk **chunks_ptr, Size num_chunks,

	Datum older_than_datum, Datum newer_than_datum, Oid older_than_type, Oid newer_than_type,
	bool cascade, int32 log_level, bool user_supplied_table_name);

#endif /* TIMESCALEDB_TSL_CONTINUOUS_AGGS_DROP_H */
