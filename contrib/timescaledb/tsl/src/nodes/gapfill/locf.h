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

#ifndef TIMESCALEDB_TSL_NODES_GAPFILL_LOCF_H
#define TIMESCALEDB_TSL_NODES_GAPFILL_LOCF_H

#include <postgres.h>

#include "nodes/gapfill/gapfill.h"
#include "nodes/gapfill/exec.h"

typedef struct GapFillLocfColumnState
{
	GapFillColumnState base;
	Expr *lookup_last;
	Datum value;
	bool isnull;
	bool treat_null_as_missing;
} GapFillLocfColumnState;

void gapfill_locf_initialize(GapFillLocfColumnState *, GapFillState *, FuncExpr *);
void gapfill_locf_group_change(GapFillLocfColumnState *);
void gapfill_locf_tuple_returned(GapFillLocfColumnState *, Datum, bool);
void gapfill_locf_calculate(GapFillLocfColumnState *, GapFillState *, int64, Datum *, bool *);

#endif /* TIMESCALEDB_TSL_NODES_GAPFILL_LOCF_H */
