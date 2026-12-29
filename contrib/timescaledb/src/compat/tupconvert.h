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
#ifndef TIMESCALEDB_COMPAT_TUPCONVERT_H
#define TIMESCALEDB_COMPAT_TUPCONVERT_H

#include <postgres.h>
#include <access/attnum.h>
#include <executor/tuptable.h>

#define execute_attr_map_slot(attrmap, in_slot, out_slot)                                          \
	ts_execute_attr_map_slot(attrmap, in_slot, out_slot)

extern TupleTableSlot *ts_execute_attr_map_slot(AttrNumber *attrmap, TupleTableSlot *in_slot,
												TupleTableSlot *out_slot);

#endif /* TIMESCALEDB_COMPAT_TUPCONVERT_H */
