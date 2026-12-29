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
#ifndef TIMESCALEDB_SCAN_ITERATOR_H
#define TIMESCALEDB_SCAN_ITERATOR_H
#include <postgres.h>

#include "scanner.h"

#define EMBEDDED_SCAN_KEY_SIZE 5

typedef struct ScanIterator
{
	ScannerCtx ctx;
	TupleInfo *tinfo;
	InternalScannerCtx ictx;
	ScanKeyData scankey[EMBEDDED_SCAN_KEY_SIZE];
} ScanIterator;

#define ts_scan_iterator_create(catalog_table_id, lock_mode, mctx)                                 \
	(ScanIterator)                                                                                 \
	{                                                                                              \
		.ctx = {                                                                                   \
		.table = catalog_get_table_id(ts_catalog_get(), catalog_table_id),                                             \
		.index = 0,                                              								   \
		.scankey = 0,                                              						   \
		.nkeys = 0,                                             	 						   \
		.norderbys = 0,                                             				 			   \
		.limit = 0,                                              								   \
		.want_itup = false,                                             						   \
		.lockmode = lock_mode,                                              						   \
		.result_mctx = mctx,                                              						   \
		.tuplock = NULL,                                                                           \
		.scandirection = ForwardScanDirection,                                                     \
		.data = 0,                                                                              \
		.prescan = 0,                                                                              \
		.postscan = 0,                                                                             \
		.filter = 0,                                                                               \
		.tuple_found = 0,                                                                \
		}                                                                                          \
	}

static inline TupleInfo *
ts_scan_iterator_tuple_info(ScanIterator *iterator)
{
	return iterator->tinfo;
}

static inline HeapTuple
ts_scan_iterator_tuple(ScanIterator *iterator)
{
	return iterator->tinfo->tuple;
}

static inline TupleDesc
ts_scan_iterator_tupledesc(ScanIterator *iterator)
{
	return iterator->tinfo->desc;
}

void TSDLLEXPORT ts_scan_iterator_close(ScanIterator *iterator);

void TSDLLEXPORT ts_scan_iterator_scan_key_init(ScanIterator *iterator, AttrNumber attributeNumber,
												StrategyNumber strategy, RegProcedure procedure,
												Datum argument);

/* You must use `ts_scan_iterator_close` if terminating this loop early */
#define ts_scanner_foreach(scan_iterator)                                                          \
	for (ts_scanner_start_scan(&(scan_iterator)->ctx, &(scan_iterator)->ictx);                     \
		 ((scan_iterator)->tinfo =                                                                 \
			  ts_scanner_next(&(scan_iterator)->ctx, &(scan_iterator)->ictx)) != NULL;)

#endif /* TIMESCALEDB_SCAN_ITERATOR_H */
