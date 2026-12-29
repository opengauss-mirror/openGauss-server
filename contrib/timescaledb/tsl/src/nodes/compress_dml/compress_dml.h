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
#ifndef TIMESCALEDB_COMPRESS_CHUNK_DML_H
#define TIMESCALEDB_COMPRESS_CHUNK_DML_H

#include <postgres.h>
#include <nodes/execnodes.h>
#include <foreign/fdwapi.h>

#include "hypertable.h"

typedef struct CompressChunkDmlPath
{
	ExtensiblePath cpath;
	Oid chunk_relid;
} CompressChunkDmlPath;

typedef struct CompressChunkDmlState
{
	ExtensiblePlanState cscan_state;
	Oid chunk_relid;
} CompressChunkDmlState;

Path *compress_chunk_dml_generate_paths(Path *subpath, Chunk *chunk);

#define COMPRESS_CHUNK_DML_STATE_NAME "CompressChunkDmlState"
#endif
