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
 *
 * -------------------------------------------------------------------------
 *
 * hbindex_am.cpp
 *	  Index scan handlers.
 *
 * IDENTIFICATION
 *	  src/gausskernel/storage/access/hbstore/hbindex_am.cpp
 *
 * -------------------------------------------------------------------------
 */
#include "postgres.h"

#include "access/hbucket_am.h"
#include "access/tableam.h"


/* ------------------------------------------------------------------------
 * common scan handler
 *     Reconstruct these functions into the hook API in the future.
 * ------------------------------------------------------------------------
 */

IndexScanDesc scan_handler_idx_beginscan(Relation heap_relation, Relation index_relation, Snapshot snapshot,
    int nkeys, int norderbys, ScanState* scan_state, ParallelIndexScanDesc pscan, int dop, int nodeid)
{
    return index_beginscan(heap_relation, index_relation, snapshot, nkeys, norderbys, scan_state, pscan, dop,
                           nodeid);
}

void scan_handler_idx_parallelscan_initialize(Relation heap_relation,
    Relation index_relation, ParallelIndexScanDesc p_index_scan)
{
    index_parallelscan_initialize(heap_relation, index_relation, p_index_scan);
}

IndexScanDesc scan_handler_idx_beginscan_bitmap(Relation indexRelation, Snapshot snapshot, int nkeys, ScanState* scan_state)
{
    return index_beginscan_bitmap(indexRelation, snapshot, nkeys, scan_state);
}

void scan_handler_idx_rescan(IndexScanDesc scan, ScanKey key, int nkeys, ScanKey orderbys, int norderbys, int dop,
                             int plan_nodeid)
{
    Assert(scan != NULL);

    index_rescan(scan, key, nkeys, orderbys, norderbys, dop, plan_nodeid);
}

void scan_handler_idx_rescan_parallel(IndexScanDesc scan)
{
    Assert(scan != NULL);
    IndexRescanParallel(scan);
}

void scan_handler_idx_endscan(IndexScanDesc scan)
{
    Assert(scan != NULL);

    index_endscan(scan);
}

void scan_handler_idx_markpos(IndexScanDesc scan)
{
    Assert(scan != NULL);
    index_markpos(GetIndexScanDesc(scan));
}

void scan_handler_idx_restrpos(IndexScanDesc scan)
{
    Assert(scan != NULL);
    index_restrpos(GetIndexScanDesc(scan));
}

HeapTuple scan_handler_idx_fetch_heap(IndexScanDesc scan)
{
    Assert(scan != NULL);
    return (HeapTuple)IndexFetchTuple(GetIndexScanDesc(scan));
}

HeapTuple scan_handler_idx_getnext(IndexScanDesc scan, ScanDirection direction, bool* has_cur_xact_write)
{
    Assert(scan != NULL);

    return (HeapTuple)index_getnext(scan, direction, has_cur_xact_write);
}

ItemPointer scan_handler_idx_getnext_tid(IndexScanDesc scan, ScanDirection direction)
{
    Assert(scan != NULL);

    return index_getnext_tid(scan, direction);
}

int64 scan_handler_idx_getbitmap(IndexScanDesc scan, TIDBitmap* bitmap)
{
    Assert(scan != NULL);

    return index_getbitmap(scan, bitmap);
}
