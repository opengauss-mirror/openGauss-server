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
#ifndef TIMESCALEDB_COMPAT_TUPTABLE_H
#define TIMESCALEDB_COMPAT_TUPTABLE_H

#include <postgres.h>
#include <executor/tuptable.h>

#define ExecFetchSlotHeapTuple(slot, materialize, should_free)                                     \
	ts_exec_fetch_slot_heap_tuple(slot, materialize, should_free)

extern HeapTuple ts_exec_fetch_slot_heap_tuple(TupleTableSlot *slot, bool materialize,
											   bool *should_free);
extern void ts_tuptableslot_set_table_oid(TupleTableSlot *slot, Oid table_oid);

#endif /* TIMESCALEDB_COMPAT_TUPTABLE_H */
