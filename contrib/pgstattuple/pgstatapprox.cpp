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

/*-------------------------------------------------------------------------
 *
 * pgstatapprox.c
 *		  Bloat estimation functions
 *
 * Copyright (c) 2014-2024, PostgreSQL Global Development Group
 *
 * IDENTIFICATION
 *		  contrib/pgstattuple/pgstatapprox.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"
#include "knl/knl_variable.h"
#include "opengauss.h"
#include "utils/snapmgr.h"

#include "access/heapam.h"
#include "access/htup.h"
#include "access/multixact.h"
#include "access/transam.h"
#include "access/visibilitymap.h"
#include "access/xact.h"
#include "catalog/namespace.h"
#include "catalog/pg_am.h"
#include "commands/vacuum.h"
#include "funcapi.h"
#include "miscadmin.h"
#include "storage/buf/bufmgr.h"
#include "storage/freespace.h"
#include "storage/lmgr.h"
#include "storage/procarray.h"
#include "utils/builtins.h"

static const double PERCENTAGE_SCALE = 100.0;

extern "C" {
Datum pgstattuple_approx(PG_FUNCTION_ARGS);
Datum pgstattuple_approx_v1_5(PG_FUNCTION_ARGS);
}

PG_FUNCTION_INFO_V1(pgstattuple_approx);
PG_FUNCTION_INFO_V1(pgstattuple_approx_v1_5);

Datum pgstattuple_approx_internal(Oid relid, FunctionCallInfo fcinfo);

typedef struct output_type {
    uint64 tableLen;
    double scannedPercent;
    uint64 tupleCount;
    uint64 tupleLen;
    double tuplePercent;
    uint64 deadTupleCount;
    uint64 deadTupleLen;
    double deadTuplePercent;
    uint64 freeSpace;
    double freePercent;
} output_type;

#define NUM_OUTPUT_COLUMNS 10

/*
 * This function takes an already open relation and scans its pages,
 * skipping those that have the corresponding visibility map bit set.
 * For pages we skip, we find the free space from the free space map
 * and approximate tuple_len on that basis. For the others, we count
 * the exact number of dead tuples etc.
 *
 * This scan is loosely based on vacuumlazy.c:lazy_scan_heap(), but
 * we do not try to avoid skipping single pages.
 */
static void StatApproxHeapPage(Relation rel, Buffer buf, Page page, BlockNumber blkno, TransactionId oldestXmin,
                               output_type* stat)
{
    OffsetNumber offnum;
    OffsetNumber maxoff;
    maxoff = PageGetMaxOffsetNumber(page);

    for (offnum = FirstOffsetNumber; offnum <= maxoff; offnum = OffsetNumberNext(offnum)) {
        ItemId itemid;
        HeapTupleData tuple;

        itemid = PageGetItemId(page, offnum);
        if (!ItemIdIsUsed(itemid) || ItemIdIsRedirected(itemid) || ItemIdIsDead(itemid)) {
            continue;
        }

        Assert(ItemIdIsNormal(itemid));

        ItemPointerSet(&(tuple.t_self), blkno, offnum);

        tuple.t_data = (HeapTupleHeader)PageGetItem(page, itemid);
        tuple.t_len = ItemIdGetLength(itemid);
        tuple.t_tableOid = RelationGetRelid(rel);
        tuple.t_bucketId = InvalidBktId;
        HeapTupleCopyBaseFromPage(&tuple, page);

        /*
         * We follow VACUUM's lead in counting INSERT_IN_PROGRESS tuples
         * as "dead" while DELETE_IN_PROGRESS tuples are "live".  We don't
         * bother distinguishing tuples inserted/deleted by our own
         * transaction.
         */
        switch (HeapTupleSatisfiesVacuum(&tuple, oldestXmin, buf)) {
            case HEAPTUPLE_LIVE:
            case HEAPTUPLE_DELETE_IN_PROGRESS:
                stat->tupleLen += tuple.t_len;
                stat->tupleCount++;
                break;
            case HEAPTUPLE_DEAD:
            case HEAPTUPLE_RECENTLY_DEAD:
            case HEAPTUPLE_INSERT_IN_PROGRESS:
                stat->deadTupleLen += tuple.t_len;
                stat->deadTupleCount++;
                break;
            default:
                elog(ERROR, "unexpected HeapTupleSatisfiesVacuum result");
                break;
        }
    }
}

static void statapprox_heap(Relation rel, output_type* stat)
{
    BlockNumber scanned;
    BlockNumber nblocks;
    BlockNumber blkno;
    Buffer vmbuffer = InvalidBuffer;
    BufferAccessStrategy bstrategy;
    TransactionId OldestXmin;

    OldestXmin = GetOldestXmin(rel);
    bstrategy = GetAccessStrategy(BAS_BULKREAD);

    nblocks = RelationGetNumberOfBlocks(rel);
    scanned = 0;

    for (blkno = 0; blkno < nblocks; blkno++) {
        Buffer buf;
        Page page;
        Size freespace;

        CHECK_FOR_INTERRUPTS();

        /*
         * If the page has only visible tuples, then we can find out the free
         * space from the FSM and move on.
         */
        if (visibilitymap_test(rel, blkno, &vmbuffer)) {
            freespace = GetRecordedFreeSpace(rel, blkno);
            stat->tupleLen += BLCKSZ - freespace;
            stat->freeSpace += freespace;
            continue;
        }

        buf = ReadBufferExtended(rel, MAIN_FORKNUM, blkno, RBM_NORMAL, bstrategy);

        LockBuffer(buf, BUFFER_LOCK_SHARE);

        page = BufferGetPage(buf);
        /*
         * It's not safe to call PageGetHeapFreeSpace() on new pages, so we
         * treat them as being free space for our purposes.
         */
        if (!PageIsNew(page)) {
            stat->freeSpace += PageGetHeapFreeSpace(page);
        } else {
            stat->freeSpace += BLCKSZ - SizeOfPageHeaderData;
        }

        /* We may count the page as scanned even if it's new/empty */
        scanned++;

        if (PageIsNew(page) || PageIsEmpty(page)) {
            UnlockReleaseBuffer(buf);
            continue;
        }

        /*
         * Look at each tuple on the page and decide whether it's live or
         * dead, then count it and its size. Unlike lazy_scan_heap, we can
         * afford to ignore problems and special cases.
         */
        StatApproxHeapPage(rel, buf, page, blkno, OldestXmin, stat);

        UnlockReleaseBuffer(buf);
    }

    stat->tableLen = (uint64)nblocks * BLCKSZ;

    /*
     * We don't know how many tuples are in the pages we didn't scan, so
     * extrapolate the live-tuple count to the whole table in the same way
     * that VACUUM does.  (Like VACUUM, we're not taking a random sample, so
     * just extrapolating linearly seems unsafe.)  There should be no dead
     * tuples in all-visible pages, so no correction is needed for that, and
     * we already accounted for the space in those pages, too.
     */
    double estimate = vac_estimate_reltuples(rel, nblocks, scanned, stat->tupleCount);
    stat->tupleCount = (uint64)Max(estimate, 0.0);

    /*
     * Calculate percentages if the relation has one or more pages.
     */
    if (nblocks != 0) {
        stat->scannedPercent = PERCENTAGE_SCALE * scanned / nblocks;
        stat->tuplePercent = PERCENTAGE_SCALE * stat->tupleLen / stat->tableLen;
        stat->deadTuplePercent = PERCENTAGE_SCALE * stat->deadTupleLen / stat->tableLen;
        stat->freePercent = PERCENTAGE_SCALE * stat->freeSpace / stat->tableLen;
    }

    if (BufferIsValid(vmbuffer)) {
        ReleaseBuffer(vmbuffer);
        vmbuffer = InvalidBuffer;
    }
}

/*
 * Returns estimated live/dead tuple statistics for the given relid.
 *
 * The superuser() check here must be kept as the library might be upgraded
 * without the extension being upgraded, meaning that in pre-1.5 installations
 * these functions could be called by any user.
 */
Datum pgstattuple_approx(PG_FUNCTION_ARGS)
{
    Oid relid = PG_GETARG_OID(0);
    if (!superuser()) {
        ereport(ERROR,
                (errcode(ERRCODE_INSUFFICIENT_PRIVILEGE), errmsg("must be superuser to use pgstattuple functions")));
    }

    PG_RETURN_DATUM(pgstattuple_approx_internal(relid, fcinfo));
}

/*
 * As of pgstattuple version 1.5, we no longer need to check if the user
 * is a superuser because we REVOKE EXECUTE on the SQL function from PUBLIC.
 * Users can then grant access to it based on their policies.
 *
 * Otherwise identical to pgstattuple_approx (above).
 */
Datum pgstattuple_approx_v1_5(PG_FUNCTION_ARGS)
{
    Oid relid = PG_GETARG_OID(0);

    PG_RETURN_DATUM(pgstattuple_approx_internal(relid, fcinfo));
}

Datum pgstattuple_approx_internal(Oid relid, FunctionCallInfo fcinfo)
{
    Relation rel;
    output_type stat = {0};
    TupleDesc tupdesc;
    bool nulls[NUM_OUTPUT_COLUMNS];
    Datum values[NUM_OUTPUT_COLUMNS];
    HeapTuple ret;
    int i = 0;

    if (get_call_result_type(fcinfo, NULL, &tupdesc) != TYPEFUNC_COMPOSITE) {
        elog(ERROR, "return type must be a row type");
    }

    if (tupdesc->natts != NUM_OUTPUT_COLUMNS) {
        elog(ERROR, "incorrect number of output arguments");
    }

    rel = relation_open(relid, AccessShareLock);
    pgstat_check_storage(rel);

    /*
     * Reject attempts to read non-local temporary relations; we would be
     * likely to get wrong data since we have no visibility into the owning
     * session's local buffers.
     */
    if (RELATION_IS_OTHER_TEMP(rel)) {
        ereport(ERROR,
                (errcode(ERRCODE_FEATURE_NOT_SUPPORTED), errmsg("cannot access temporary tables of other sessions")));
    }

    /*
     * We support only relation kinds with a visibility map and a free space
     * map.
     */
    if (!(rel->rd_rel->relkind == RELKIND_RELATION || rel->rd_rel->relkind == RELKIND_MATVIEW ||
          rel->rd_rel->relkind == RELKIND_TOASTVALUE)) {
        ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
                        errmsg("relation \"%s\" is of wrong relation kind", RelationGetRelationName(rel))));
    }

    if (RelationIsUstoreFormat(rel)) {
        /* UStore has no heap VM: inspect every on-page version, not undo. */
        pgstattuple_type exact = {0};
        pgstat_ustore(rel, true, &exact);
        stat.tableLen = exact.tableLen;
        stat.scannedPercent = exact.tableLen ? PERCENTAGE_SCALE : 0.0;
        stat.tupleCount = exact.tupleCount;
        stat.tupleLen = exact.tupleLen;
        stat.deadTupleCount = exact.deadTupleCount;
        stat.deadTupleLen = exact.deadTupleLen;
        stat.freeSpace = exact.freeSpace;
        if (stat.tableLen) {
            stat.tuplePercent = PERCENTAGE_SCALE * stat.tupleLen / stat.tableLen;
            stat.deadTuplePercent = PERCENTAGE_SCALE * stat.deadTupleLen / stat.tableLen;
            stat.freePercent = PERCENTAGE_SCALE * stat.freeSpace / stat.tableLen;
        }
    } else {
        statapprox_heap(rel, &stat);
    }

    relation_close(rel, AccessShareLock);

    PgstattupleSetMemory(nulls, 0, sizeof(nulls));

    values[i++] = Int64GetDatum(stat.tableLen);
    values[i++] = Float8GetDatum(stat.scannedPercent);
    values[i++] = Int64GetDatum(stat.tupleCount);
    values[i++] = Int64GetDatum(stat.tupleLen);
    values[i++] = Float8GetDatum(stat.tuplePercent);
    values[i++] = Int64GetDatum(stat.deadTupleCount);
    values[i++] = Int64GetDatum(stat.deadTupleLen);
    values[i++] = Float8GetDatum(stat.deadTuplePercent);
    values[i++] = Int64GetDatum(stat.freeSpace);
    values[i++] = Float8GetDatum(stat.freePercent);

    ret = heap_form_tuple(tupdesc, values, nulls);
    return HeapTupleGetDatum(ret);
}
