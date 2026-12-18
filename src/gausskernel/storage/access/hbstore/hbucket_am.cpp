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
 * hbucket_am.cpp
 *	  Table scan handlers.
 *
 * IDENTIFICATION
 *	  src/gausskernel/storage/access/hbstore/hbucket_am.cpp
 *
 * -------------------------------------------------------------------------
 */

#include "postgres.h"

#include "access/hbucket_am.h"
#include "access/tableam.h"
#include "executor/node/nodeSeqscan.h"
#include "nodes/plannodes.h"
#include "utils/rel.h"


/* ------------------------------------------------------------------------
 * common scan handler
 *     Reconstruct these functions into the hook API in the future.
 * ------------------------------------------------------------------------
 */
TableAmNdpRoutine_hook_type ndp_tableam = NULL;

TableScanDesc scan_handler_tbl_beginscan(Relation relation, Snapshot snapshot,
    int nkeys, ScanKey key, ScanState* sstate, bool isRangeScanInRedis)
{
    RangeScanInRedis rangeScanInRedis = reset_scan_qual(relation, sstate, isRangeScanInRedis);

    if (sstate != NULL && sstate->ps.plan->ndp_pushdown_optimized) {
        return ndp_tableam->scan_begin(relation, snapshot, nkeys, key, sstate, rangeScanInRedis);
    }
    return tableam_scan_begin(relation, snapshot, nkeys, key, rangeScanInRedis);
}

void scan_handler_tbl_markpos(TableScanDesc scan)
{
    tableam_scan_markpos(scan);
}

void scan_handler_tbl_restrpos(TableScanDesc scan)
{
    tableam_scan_restrpos(scan);
}

void scan_handler_tbl_init_parallel_seqscan(TableScanDesc scan, int32 dop, ScanDirection dir)
{
    if (scan->ndp_pushdown_optimized) {
        ndp_tableam->scan_init_parallel_seqscan(scan, dop, dir);
    } else {
        tableam_scan_init_parallel_seqscan(scan, dop, dir);
    }
}


TableScanDesc scan_handler_tbl_beginscan_bm(Relation relation, Snapshot snapshot, int nkeys, ScanKey key)
{
    return tableam_scan_begin_bm(relation, snapshot, nkeys, key);
}

TableScanDesc scan_handler_tbl_beginscan_sampling(Relation relation, Snapshot snapshot,
    int nkeys, ScanKey key, bool allow_strat, bool allow_sync, ScanState* sstate)
{
    if (RelationIsCUFormat(relation)) {
        return tableam_scan_begin_sampling(relation, snapshot,
            nkeys, key, allow_strat, allow_sync, sstate->rangeScanInRedis);
    }


    RangeScanInRedis rangeScanInRedis = reset_scan_qual(relation, sstate);
    return tableam_scan_begin_sampling(relation, snapshot, nkeys, key,
        allow_strat, allow_sync, rangeScanInRedis);
}

Tuple scan_handler_tbl_getnext(TableScanDesc scan, ScanDirection direction, bool* has_cur_xact_write)
{
    Assert(scan != NULL);
    return tableam_scan_getnexttuple(scan, direction, has_cur_xact_write);
}

void scan_handler_tbl_endscan(TableScanDesc scan)
{
    if (scan->ndp_pushdown_optimized) {
        ndp_tableam->scan_end(scan);
    } else {
        tableam_scan_end(scan);
    }
}

void scan_handler_tbl_rescan(TableScanDesc scan, struct ScanKeyData* key)
{
    if (scan->ndp_pushdown_optimized) {
        ndp_tableam->scan_rescan(scan, key);
    } else {
        tableam_scan_rescan(scan, key);
    }
}
