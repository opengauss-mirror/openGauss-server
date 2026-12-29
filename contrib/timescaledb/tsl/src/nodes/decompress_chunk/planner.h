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

#ifndef TIMESCALEDB_DECOMPRESS_CHUNK_PLANNER_H
#define TIMESCALEDB_DECOMPRESS_CHUNK_PLANNER_H

#include <postgres.h>

extern Plan *decompress_chunk_plan_create(PlannerInfo *root, RelOptInfo *rel, ExtensiblePath *path,
										  List *tlist, List *clauses, List *custom_plans);

extern void _decompress_chunk_init(void);

#endif /* TIMESCALEDB_DECOMPRESS_CHUNK_PLANNER_H */
