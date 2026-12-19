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
 * ---------------------------------------------------------------------------------------
 *
 * hbucket_am.h
 *	  Table scan handler declarations.
 *
 *
 * IDENTIFICATION
 *        src/include/access/hbucket_am.h
 *
 * ---------------------------------------------------------------------------------------
 */

#ifndef HASHPART_AM_H
#define HASHPART_AM_H

#include "access/relscan.h"
#include "access/heapam.h"
#include "utils/relcache.h"
#include "access/tableam.h"
#include "nodes/execnodes.h"

#define GetTableScanDesc(scan, rel)   (scan)
#define GetIndexScanDesc(scan)        (scan)

extern TableScanDesc scan_handler_tbl_beginscan(Relation relation, Snapshot snapshot, int nkeys, ScanKey key,
        ScanState* sstate = NULL, bool isRangeScanInRedis = false);
extern void scan_handler_tbl_markpos(TableScanDesc scan);
extern void scan_handler_tbl_restrpos(TableScanDesc scan);
extern void scan_handler_tbl_init_parallel_seqscan(TableScanDesc scan, int32 dop, ScanDirection dir);
extern TableScanDesc scan_handler_tbl_beginscan_bm(Relation relation, Snapshot snapshot, int nkeys, ScanKey key);
extern TableScanDesc scan_handler_tbl_beginscan_sampling(Relation relation, Snapshot snapshot, int nkeys, ScanKey key, bool allow_strat, bool allow_sync, ScanState* sstate);
extern Tuple scan_handler_tbl_getnext(TableScanDesc scan, ScanDirection direction, bool* has_cur_xact_write = NULL);
extern void scan_handler_tbl_endscan(TableScanDesc scan);
extern void scan_handler_tbl_rescan(TableScanDesc scan, struct ScanKeyData* key);
typedef struct TableAmNdpRoutine_hook {
    TableScanDesc (*scan_begin)(Relation relation, Snapshot snapshot, int nkeys, ScanKey key,
        ScanState* sstate, RangeScanInRedis rangeScanInRedis);
    void (*scan_init_parallel_seqscan)(TableScanDesc sscan, int32 dop, ScanDirection dir);
    void (*scan_rescan)(TableScanDesc sscan, ScanKey key);
    void (*scan_end)(TableScanDesc sscan);
    Tuple (*scan_getnexttuple)(TableScanDesc sscan, ScanDirection direction, TupleTableSlot* slot);
    void (*handle_hashaggslot)(AggState* aggstate, HeapTupleData* tts_minhdr);
} TableAmNdpRoutine_hook, *TableAmNdpRoutine_hook_type;
extern PGDLLIMPORT TableAmNdpRoutine_hook_type ndp_tableam;

#endif /* HASHPART_AM_H */
