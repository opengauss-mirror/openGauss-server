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
 * contrib/pgstattuple/pgstattuple.c
 *
 * Copyright (c) 2001,2002	Tatsuo Ishii
 *
 * Permission to use, copy, modify, and distribute this software and
 * its documentation for any purpose, without fee, and without a
 * written agreement is hereby granted, provided that the above
 * copyright notice and this paragraph and the following two
 * paragraphs appear in all copies.
 *
 * IN NO EVENT SHALL THE AUTHOR BE LIABLE TO ANY PARTY FOR DIRECT,
 * INDIRECT, SPECIAL, INCIDENTAL, OR CONSEQUENTIAL DAMAGES, INCLUDING
 * LOST PROFITS, ARISING OUT OF THE USE OF THIS SOFTWARE AND ITS
 * DOCUMENTATION, EVEN IF THE UNIVERSITY OF CALIFORNIA HAS BEEN ADVISED
 * OF THE POSSIBILITY OF SUCH DAMAGE.
 *
 * THE AUTHOR SPECIFICALLY DISCLAIMS ANY WARRANTIES, INCLUDING, BUT NOT
 * LIMITED TO, THE IMPLIED WARRANTIES OF MERCHANTABILITY AND FITNESS FOR
 * A PARTICULAR PURPOSE.  THE SOFTWARE PROVIDED HEREUNDER IS ON AN "AS
 * IS" BASIS, AND THE AUTHOR HAS NO OBLIGATIONS TO PROVIDE MAINTENANCE,
 * SUPPORT, UPDATES, ENHANCEMENTS, OR MODIFICATIONS.
 */

#include "postgres.h"
#include "knl/knl_variable.h"
#include "opengauss.h"
#include "access/ustore/knl_upage.h"
#include "access/ustore/knl_uvisibility.h"
#include "storage/procarray.h"
#include "utils/snapmgr.h"

#include "access/gist_private.h"
#include "access/hash.h"
#include "access/heapam.h"
#include "access/nbtree.h"
#include "access/relscan.h"
#include "catalog/namespace.h"
#include "catalog/pg_am.h"
#include "funcapi.h"
#include "miscadmin.h"
#include "storage/buf/bufmgr.h"
#include "storage/lmgr.h"
#include "utils/builtins.h"

static const double PERCENTAGE_SCALE = 100.0;

PG_MODULE_MAGIC;

extern "C" {
Datum pgstattuple(PG_FUNCTION_ARGS);
Datum pgstattuple_v1_5(PG_FUNCTION_ARGS);
Datum pgstattuplebyid(PG_FUNCTION_ARGS);
Datum pgstattuplebyid_v1_5(PG_FUNCTION_ARGS);
}

PG_FUNCTION_INFO_V1(pgstattuple);
PG_FUNCTION_INFO_V1(pgstattuple_v1_5);
PG_FUNCTION_INFO_V1(pgstattuplebyid);
PG_FUNCTION_INFO_V1(pgstattuplebyid_v1_5);

/*
 * struct pgstattuple_type
 *
 * tuple_percent, dead_tuple_percent and free_percent are computable,
 * so not defined here.
 */
typedef void (*pgstat_page)(pgstattuple_type*, Relation, BlockNumber, BufferAccessStrategy);

static Datum build_pgstattuple_type(pgstattuple_type* stat, FunctionCallInfo fcinfo);
static Datum pgstat_relation(Relation rel, FunctionCallInfo fcinfo);
static Datum pgstat_heap(Relation rel, FunctionCallInfo fcinfo);
static void pgstat_btree_page(pgstattuple_type* stat, Relation rel, BlockNumber blkno, BufferAccessStrategy bstrategy);
static void pgstat_hash_page(pgstattuple_type* stat, Relation rel, BlockNumber blkno, BufferAccessStrategy bstrategy);
static void pgstat_gist_page(pgstattuple_type* stat, Relation rel, BlockNumber blkno, BufferAccessStrategy bstrategy);
static Datum pgstat_index(Relation rel, BlockNumber start, pgstat_page pagefn, FunctionCallInfo fcinfo);
static void pgstat_index_page(pgstattuple_type* stat, Page page, OffsetNumber minoff, OffsetNumber maxoff);

/*
 * build_pgstattuple_type -- build a pgstattuple_type tuple
 */
static Datum build_pgstattuple_type(pgstattuple_type* stat, FunctionCallInfo fcinfo)
{
#define NCOLUMNS 9
#define NCHARS 314

    HeapTuple tuple;
    char* values[NCOLUMNS];
    char values_buf[NCOLUMNS][NCHARS];
    int i;
    double tuple_percent;
    double dead_tuple_percent;
    double free_percent; /* free/reusable space in % */
    TupleDesc tupdesc;
    AttInMetadata* attinmeta;

    /* Build a tuple descriptor for our result type */
    if (get_call_result_type(fcinfo, NULL, &tupdesc) != TYPEFUNC_COMPOSITE)
        elog(ERROR, "return type must be a row type");

    /*
     * Generate attribute metadata needed later to produce tuples from raw C
     * strings
     */
    attinmeta = TupleDescGetAttInMetadata(tupdesc);
    if (stat->tableLen == 0) {
        tuple_percent = 0.0;
        dead_tuple_percent = 0.0;
        free_percent = 0.0;
    } else {
        tuple_percent = PERCENTAGE_SCALE * stat->tupleLen / stat->tableLen;
        dead_tuple_percent = PERCENTAGE_SCALE * stat->deadTupleLen / stat->tableLen;
        free_percent = PERCENTAGE_SCALE * stat->freeSpace / stat->tableLen;
    }

    /*
     * Prepare a values array for constructing the tuple. This should be an
     * array of C strings which will be processed later by the appropriate
     * "in" functions.
     */
    for (i = 0; i < NCOLUMNS; i++)
        values[i] = values_buf[i];
    i = 0;
    int printRc1 = snprintf_s(values[i++], NCHARS, NCHARS - 1, INT64_FORMAT, stat->tableLen);
    securec_check_ss(printRc1, "", "");
    int printRc2 = snprintf_s(values[i++], NCHARS, NCHARS - 1, INT64_FORMAT, stat->tupleCount);
    securec_check_ss(printRc2, "", "");
    int printRc3 = snprintf_s(values[i++], NCHARS, NCHARS - 1, INT64_FORMAT, stat->tupleLen);
    securec_check_ss(printRc3, "", "");
    int printRc4 = snprintf_s(values[i++], NCHARS, NCHARS - 1, "%.2f", tuple_percent);
    securec_check_ss(printRc4, "", "");
    int printRc5 = snprintf_s(values[i++], NCHARS, NCHARS - 1, INT64_FORMAT, stat->deadTupleCount);
    securec_check_ss(printRc5, "", "");
    int printRc6 = snprintf_s(values[i++], NCHARS, NCHARS - 1, INT64_FORMAT, stat->deadTupleLen);
    securec_check_ss(printRc6, "", "");
    int printRc7 = snprintf_s(values[i++], NCHARS, NCHARS - 1, "%.2f", dead_tuple_percent);
    securec_check_ss(printRc7, "", "");
    int printRc8 = snprintf_s(values[i++], NCHARS, NCHARS - 1, INT64_FORMAT, stat->freeSpace);
    securec_check_ss(printRc8, "", "");
    int printRc9 = snprintf_s(values[i++], NCHARS, NCHARS - 1, "%.2f", free_percent);
    securec_check_ss(printRc9, "", "");

    /* build a tuple */
    tuple = BuildTupleFromCStrings(attinmeta, values);

    /* make the tuple into a datum */
    return HeapTupleGetDatum(tuple);
}

/* ----------
 * pgstattuple:
 * returns live/dead tuples info
 *
 * C FUNCTION definition
 * pgstattuple(text) returns pgstattuple_type
 *
 * The superuser() check here must be kept as the library might be upgraded
 * without the extension being upgraded, meaning that in pre-1.5 installations
 * these functions could be called by any user.
 * ----------
 */

Datum pgstattuple(PG_FUNCTION_ARGS)
{
    text* relname = PG_GETARG_TEXT_PP(0);
    RangeVar* relrv;
    Relation rel;

    if (!superuser())
        ereport(ERROR,
                (errcode(ERRCODE_INSUFFICIENT_PRIVILEGE), errmsg("must be superuser to use pgstattuple functions")));

    /* open relation */
    relrv = makeRangeVarFromNameList(textToQualifiedNameList(relname));
    rel = relation_openrv(relrv, AccessShareLock);
    pgstat_check_storage(rel);

    PG_RETURN_DATUM(pgstat_relation(rel, fcinfo));
}

/*
 * As of pgstattuple version 1.5, we no longer need to check if the user
 * is a superuser because we REVOKE EXECUTE on the function from PUBLIC.
 * Users can then grant access to it based on their policies.
 *
 * Otherwise identical to pgstattuple (above).
 */
Datum pgstattuple_v1_5(PG_FUNCTION_ARGS)
{
    text* relname = PG_GETARG_TEXT_PP(0);
    RangeVar* relrv;
    Relation rel;

    /* open relation */
    relrv = makeRangeVarFromNameList(textToQualifiedNameList(relname));
    rel = relation_openrv(relrv, AccessShareLock);
    pgstat_check_storage(rel);

    PG_RETURN_DATUM(pgstat_relation(rel, fcinfo));
}

/* Must keep superuser() check, see above. */
Datum pgstattuplebyid(PG_FUNCTION_ARGS)
{
    Oid relid = PG_GETARG_OID(0);
    Relation rel;

    if (!superuser())
        ereport(ERROR,
                (errcode(ERRCODE_INSUFFICIENT_PRIVILEGE), errmsg("must be superuser to use pgstattuple functions")));

    /* open relation */
    rel = relation_open(relid, AccessShareLock);
    pgstat_check_storage(rel);

    PG_RETURN_DATUM(pgstat_relation(rel, fcinfo));
}

/* Remove superuser() check for 1.5 version, see above */
Datum pgstattuplebyid_v1_5(PG_FUNCTION_ARGS)
{
    Oid relid = PG_GETARG_OID(0);
    Relation rel;

    /* open relation */
    rel = relation_open(relid, AccessShareLock);
    pgstat_check_storage(rel);

    PG_RETURN_DATUM(pgstat_relation(rel, fcinfo));
}

/*
 * pgstat_relation
 */
static Datum pgstat_relation(Relation rel, FunctionCallInfo fcinfo)
{
    const char* err;

    /*
     * Reject attempts to read non-local temporary relations; we would be
     * likely to get wrong data since we have no visibility into the owning
     * session's local buffers.
     */
    if (RELATION_IS_OTHER_TEMP(rel))
        ereport(ERROR,
                (errcode(ERRCODE_FEATURE_NOT_SUPPORTED), errmsg("cannot access temporary tables of other sessions")));
    if (rel->rd_rel->relkind == RELKIND_RELATION || rel->rd_rel->relkind == RELKIND_MATVIEW ||
        rel->rd_rel->relkind == RELKIND_TOASTVALUE || RELKIND_IS_SEQUENCE(rel->rd_rel->relkind)) {
        if (RelationIsUstoreFormat(rel)) {
            pgstattuple_type stat = {0};
            pgstat_ustore(rel, false, &stat);
            relation_close(rel, AccessShareLock);
            return build_pgstattuple_type(&stat, fcinfo);
        }
        return pgstat_heap(rel, fcinfo);
    } else if (rel->rd_rel->relkind == RELKIND_INDEX) {
        /* see pgstatindex_impl */
        if (!rel->rd_index->indisvalid) {
            ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                            errmsg("index \"%s\" is not valid", RelationGetRelationName(rel))));
        }

        switch (rel->rd_rel->relam) {
            case BTREE_AM_OID:
            case UBTREE_AM_OID:
                return pgstat_index(rel, BTREE_METAPAGE + 1, pgstat_btree_page, fcinfo);
            case HASH_AM_OID:
                return pgstat_index(rel, HASH_METAPAGE + 1, pgstat_hash_page, fcinfo);
            case GIST_AM_OID:
                return pgstat_index(rel, GIST_ROOT_BLKNO, pgstat_gist_page, fcinfo);
            case GIN_AM_OID:
                err = "gin index";
                break;
            case SPGIST_AM_OID:
                err = "spgist index";
                break;
            default:
                err = "unknown index";
                break;
        }
        ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
                        errmsg("index \"%s\" (%s) is not supported", RelationGetRelationName(rel), err)));
    } else {
        ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
                        errmsg("cannot get tuple-level statistics for relation \"%s\"", RelationGetRelationName(rel))));
    }

    return 0; /* should not happen */
}

/*
 * pgstat_heap -- returns live/dead tuples info in a heap
 */
static Datum pgstat_heap(Relation rel, FunctionCallInfo fcinfo)
{
    TableScanDesc scan;

    HeapTuple tuple;
    BlockNumber nblocks;
    BlockNumber block = 0; /* next block to count free space in */
    BlockNumber tupblock;
    Buffer buffer;
    pgstattuple_type stat = {0};
    SnapshotData dirty = {};

    /* Disable syncscan because we assume we scan from block zero upwards */
    scan = heap_beginscan_strat(rel, SnapshotAny, 0, NULL, true, false);

    InitDirtySnapshot(dirty);

    nblocks = scan->rs_nblocks; /* # blocks to be scanned */

    /* scan the relation */
    while ((tuple = heap_getnext(scan, ForwardScanDirection)) != NULL) {
        CHECK_FOR_INTERRUPTS();

        /* must hold a buffer lock to call HeapTupleSatisfiesVisibility */
        LockBuffer(scan->rs_cbuf, BUFFER_LOCK_SHARE);
        if (HeapTupleSatisfiesVisibility(tuple, &dirty, scan->rs_cbuf)) {
            stat.tupleLen += tuple->t_len;
            stat.tupleCount++;
        } else {
            stat.deadTupleLen += tuple->t_len;
            stat.deadTupleCount++;
        }

        LockBuffer(scan->rs_cbuf, BUFFER_LOCK_UNLOCK);

        /*
         * To avoid physically reading the table twice, try to do the
         * free-space scan in parallel with the heap scan.  However,
         * heap_getnext may find no tuples on a given page, so we cannot
         * simply examine the pages returned by the heap scan.
         */
        tupblock = ItemPointerGetBlockNumber(&tuple->t_self);

        while (block <= tupblock) {
            CHECK_FOR_INTERRUPTS();

            buffer = ReadBufferExtended(rel, MAIN_FORKNUM, block, RBM_NORMAL, scan->rs_strategy);
            LockBuffer(buffer, BUFFER_LOCK_SHARE);
            stat.freeSpace += PageGetHeapFreeSpace((Page)BufferGetPage(buffer));
            UnlockReleaseBuffer(buffer);
            block++;
        }
    }

    while (block < nblocks) {
        CHECK_FOR_INTERRUPTS();

        buffer = ReadBufferExtended(rel, MAIN_FORKNUM, block, RBM_NORMAL, scan->rs_strategy);
        LockBuffer(buffer, BUFFER_LOCK_SHARE);
        stat.freeSpace += PageGetHeapFreeSpace((Page)BufferGetPage(buffer));
        UnlockReleaseBuffer(buffer);
        block++;
    }

    heap_endscan(scan);
    relation_close(rel, AccessShareLock);

    stat.tableLen = (uint64)nblocks * BLCKSZ;

    return build_pgstattuple_type(&stat, fcinfo);
}

/*
 * pgstat_btree_page -- check tuples in a btree page
 */
static void pgstat_btree_page(pgstattuple_type* stat, Relation rel, BlockNumber blkno, BufferAccessStrategy bstrategy)
{
    Buffer buf;
    Page page;

    buf = ReadBufferExtended(rel, MAIN_FORKNUM, blkno, RBM_NORMAL, bstrategy);
    LockBuffer(buf, BT_READ);
    page = BufferGetPage(buf);
    /* Page is valid, see what to do with it */
    if (PageIsNew(page)) {
        /* fully empty page */
        stat->freeSpace += BLCKSZ;
    } else {
        BTPageOpaqueInternal opaque;

        opaque = BTPageGetOpaqueInternal(page);
        if (P_IGNORE(opaque)) {
            /* deleted or half-dead page */
            stat->freeSpace += BLCKSZ;
        } else if (P_ISLEAF(opaque)) {
            pgstat_index_page(stat, page, P_FIRSTDATAKEY(opaque), PageGetMaxOffsetNumber(page));
        } else {
            /* internal page */
        }
    }

    _bt_relbuf(rel, buf);
}

/*
 * pgstat_hash_page -- check tuples in a hash page
 */
static void pgstat_hash_page(pgstattuple_type* stat, Relation rel, BlockNumber blkno, BufferAccessStrategy bstrategy)
{
    Buffer buf;
    Page page;

    buf = _hash_getbuf_with_strategy(rel, blkno, HASH_READ, 0, bstrategy);
    page = BufferGetPage(buf);
    if (PageGetSpecialSize(page) == MAXALIGN(sizeof(HashPageOpaqueData))) {
        HashPageOpaque opaque;

        opaque = ((HashPageOpaque)PageGetSpecialPointer(page));
        switch (opaque->hasho_flag & LH_PAGE_TYPE) {
            case LH_UNUSED_PAGE:
                stat->freeSpace += BLCKSZ;
                break;
            case LH_BUCKET_PAGE:
            case LH_OVERFLOW_PAGE:
                pgstat_index_page(stat, page, FirstOffsetNumber, PageGetMaxOffsetNumber(page));
                break;
            case LH_BITMAP_PAGE:
            case LH_META_PAGE:
            default:
                break;
        }
    } else {
        /* maybe corrupted */
    }

    _hash_relbuf(rel, buf);
}

/*
 * pgstat_gist_page -- check tuples in a gist page
 */
static void pgstat_gist_page(pgstattuple_type* stat, Relation rel, BlockNumber blkno, BufferAccessStrategy bstrategy)
{
    Buffer buf;
    Page page;

    buf = ReadBufferExtended(rel, MAIN_FORKNUM, blkno, RBM_NORMAL, bstrategy);
    LockBuffer(buf, GIST_SHARE);
    gistcheckpage(rel, buf);
    page = BufferGetPage(buf);
    if (GistPageIsLeaf(page)) {
        pgstat_index_page(stat, page, FirstOffsetNumber, PageGetMaxOffsetNumber(page));
    } else {
        /* root or node */
    }

    UnlockReleaseBuffer(buf);
}

/*
 * pgstat_index -- returns live/dead tuples info in a generic index
 */
static Datum pgstat_index(Relation rel, BlockNumber start, pgstat_page pagefn, FunctionCallInfo fcinfo)
{
    BlockNumber nblocks;
    BlockNumber blkno;
    BufferAccessStrategy bstrategy;
    pgstattuple_type stat = {0};

    /* prepare access strategy for this index */
    bstrategy = GetAccessStrategy(BAS_BULKREAD);

    blkno = start;
    for (;;) {
        /* Get the current relation length */
        LockRelationForExtension(rel, ExclusiveLock);
        nblocks = RelationGetNumberOfBlocks(rel);
        UnlockRelationForExtension(rel, ExclusiveLock);

        /* Quit if we've scanned the whole relation */
        if (blkno >= nblocks) {
            stat.tableLen = (uint64)nblocks * BLCKSZ;

            break;
        }

        for (; blkno < nblocks; blkno++) {
            CHECK_FOR_INTERRUPTS();

            pagefn(&stat, rel, blkno, bstrategy);
        }
    }

    relation_close(rel, AccessShareLock);

    return build_pgstattuple_type(&stat, fcinfo);
}

/*
 * pgstat_index_page -- for generic index page
 */
static void pgstat_index_page(pgstattuple_type* stat, Page page, OffsetNumber minoff, OffsetNumber maxoff)
{
    OffsetNumber i;

    stat->freeSpace += PageGetFreeSpace(page);

    for (i = minoff; i <= maxoff; i = OffsetNumberNext(i)) {
        ItemId itemid = PageGetItemId(page, i);
        if (ItemIdIsDead(itemid)) {
            stat->deadTupleCount++;
            stat->deadTupleLen += ItemIdGetLength(itemid);
        } else {
            stat->tupleCount++;
            stat->tupleLen += ItemIdGetLength(itemid);
        }
    }
}

/*
 * UStore has a distinct page header, row pointers and transaction slots.
 * Never pass its pages through heap visibility or heap free-space routines.
 * Only versions still stored on the data pages contribute to tuple bytes.
 */
static bool PgstatUstoreTupleLive(UHeapTuple tuple, Buffer buf, Relation rel, bool vacuumSemantics,
                                  TransactionId oldest, Snapshot dirty)
{
    bool live;
    if (vacuumSemantics) {
        TransactionId xid;
        UHTSVResult result = UHeapTupleSatisfiesOldestXmin(tuple, oldest, buf, false, NULL, &xid, NULL, rel);
        live = result == UHEAPTUPLE_LIVE || result == UHEAPTUPLE_DELETE_IN_PROGRESS;
    } else {
        live = UHeapTupleSatisfiesVisibility(tuple, dirty, buf);
    }
    return live;
}

static void PgstatUstorePage(Relation rel, Buffer buf, Page page, BlockNumber blk, bool vacuumSemantics,
                             TransactionId oldest, SnapshotData& dirty, pgstattuple_type* stat)
{
    OffsetNumber maxoff = UHeapPageGetMaxOffsetNumber(page);
    for (OffsetNumber off = FirstOffsetNumber; off <= maxoff; ++off) {
        RowPtr* rp = UPageGetRowPtr(page, off);
        if (!RowPtrIsNormal(rp)) {
            continue;
        }
        UHeapTupleData tuple = {0};
        tuple.disk_tuple = (UHeapDiskTuple)UPageGetRowData(page, rp);
        tuple.disk_tuple_size = RowPtrGetLen(rp);
        tuple.table_oid = RelationGetRelid(rel);
        tuple.xc_node_id = u_sess->pgxc_cxt.PGXCNodeIdentifier;
        ItemPointerSet(&tuple.ctid, blk, off);
        UHeapTupleCopyBaseFromPage(&tuple, page);
        bool live = PgstatUstoreTupleLive(&tuple, buf, rel, vacuumSemantics, oldest, &dirty);
        if (live) {
            stat->tupleCount++;
            stat->tupleLen += tuple.disk_tuple_size;
        } else {
            stat->deadTupleCount++;
            stat->deadTupleLen += tuple.disk_tuple_size;
        }
    }
}

void pgstat_ustore(Relation rel, bool vacuumSemantics, pgstattuple_type* stat)
{
    BlockNumber nblocks = RelationGetNumberOfBlocks(rel);
    BufferAccessStrategy strategy = GetAccessStrategy(BAS_BULKREAD);
    TransactionId oldest = vacuumSemantics ? GetOldestXmin(rel) : InvalidTransactionId;
    SnapshotData dirty = {};
    InitDirtySnapshot(dirty);
    for (BlockNumber blk = 0; blk < nblocks; ++blk) {
        CHECK_FOR_INTERRUPTS();
        Buffer buf = ReadBufferExtended(rel, MAIN_FORKNUM, blk, RBM_NORMAL, strategy);
        LockBuffer(buf, BUFFER_LOCK_SHARE);
        Page page = BufferGetPage(buf);
        if (PageIsNew(page)) {
            stat->freeSpace += BLCKSZ - SizeOfUHeapPageHeaderData;
        } else {
            stat->freeSpace += PageGetUHeapFreeSpace(page);
            PgstatUstorePage(rel, buf, page, blk, vacuumSemantics, oldest, dirty, stat);
        }
        UnlockReleaseBuffer(buf);
    }
    stat->tableLen = (uint64)nblocks * BLCKSZ;
    FreeAccessStrategy(strategy);
}
