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
/* -------------------------------------------------------------------------
 *
 * nbtree.cpp
 *	  Implementation of Lehman and Yao's btree management algorithm for
 *	  openGauss.
 *
 * NOTES
 *	  This file contains only the public interface routines.
 *
 *
 * Portions Copyright (c) 1996-2012, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 *
 * IDENTIFICATION
 *	  src/gausskernel/storage/access/nbtree/nbtree.cpp
 *
 * -------------------------------------------------------------------------
 */
#include "postgres.h"
#include "knl/knl_variable.h"
#include "access/nbtree.h"
#include "access/relscan.h"
#include "access/tableam.h"
#include "access/xlog.h"
#include "catalog/index.h"
#include "commands/vacuum.h"
#include "pgstat.h"
#include "storage/buf/bufmgr.h"
#include "storage/indexfsm.h"
#include "storage/ipc.h"
#include "storage/lmgr.h"
#include "storage/smgr/smgr.h"
#include "tcop/tcopprot.h"
#include "utils/aiomem.h"
#include "utils/memutils.h"
#include "vecexecutor/vecnodes.h"
#include "vecexecutor/vecnodecstorescan.h"
#include "commands/tablespace.h"
#include "access/amapi.h"
#include "replication/ss_disaster_cluster.h"

/* Working state needed by btvacuumpage */
typedef struct {
    IndexVacuumInfo *info;
    IndexBulkDeleteResult *stats;
    IndexBulkDeleteCallback callback;
    void *callback_state;
    BTCycleId cycleid;
    BlockNumber totFreePages;      /* true total # of free pages */
    MemoryContext pagedelcontext;
} BTVacState;

#ifdef ENABLE_NEON
typedef struct BTVacuumPrefetchState {
    BlockNumber next_block;
    int maximum;
} BTVacuumPrefetchState;

static inline int btvacuum_prefetch_target_pages(void)
{
    return Max(u_sess->storage_cxt.target_prefetch_pages, 0);
}

static inline void btvacuum_prefetch_init(BTVacuumPrefetchState *prefetch_state, BlockNumber blkno)
{
    prefetch_state->next_block = blkno;
    prefetch_state->maximum = btvacuum_prefetch_target_pages();
}

static void btvacuum_prefetch_window(Relation rel, BTVacuumPrefetchState *prefetch_state,
                                     BlockNumber blkno, BlockNumber num_pages)
{
    if (prefetch_state->maximum <= 0) {
        return;
    }
    if (prefetch_state->next_block < blkno) {
        prefetch_state->next_block = blkno;
    }
    for (; prefetch_state->next_block < num_pages &&
           prefetch_state->next_block < blkno + prefetch_state->maximum;
         prefetch_state->next_block++) {
        PrefetchBuffer(rel, MAIN_FORKNUM, prefetch_state->next_block);
    }
}

static inline void btvacuum_prefetch_next(Relation rel, BTVacuumPrefetchState *prefetch_state, BlockNumber num_pages)
{
    if (prefetch_state->maximum > 0 && prefetch_state->next_block < num_pages) {
        PrefetchBuffer(rel, MAIN_FORKNUM, prefetch_state->next_block++);
    }
}
#endif

/*
 * BTPARALLEL_NOT_INITIALIZED indicates that the scan has not started.
 *
 * BTPARALLEL_ADVANCING indicates that some process is advancing the scan to
 * a new page; others must wait.
 *
 * BTPARALLEL_IDLE indicates that no backend is currently advancing the scan
 * to a new page; some process can start doing that.
 *
 * BTPARALLEL_DONE indicates that the scan is complete (including error exit).
 * We reach this state once for every distinct combination of array keys.
 */
typedef enum BTPS_State {
    BTPARALLEL_NOT_INITIALIZED,
    BTPARALLEL_ADVANCING,
    BTPARALLEL_IDLE,
    BTPARALLEL_DONE
} BTPS_State;

/*
 * BTParallelScanDescData contains btree specific shared information required
 * for parallel scan.
 */
typedef struct BTParallelScanDescData {
    BlockNumber btps_scanPage;  /* latest or next page to be scanned */
    BTPS_State  btpsPageStatus;/* indicates whether next page is available
                                 * for scan. see above for possible states of
                                 * parallel scan. */
    int btpsArrayKeyCount;     /* count indicating number of array
                                         * scan keys processed by parallel
                                         * scan */
} BTParallelScanDescData;

typedef struct BTParallelScanDescData *BTParallelScanDesc;

static void btvacuumscan(IndexVacuumInfo *info, IndexBulkDeleteResult *stats, IndexBulkDeleteCallback callback,
                         void *callback_state, BTCycleId cycleid);
static void btvacuumpage(BTVacState *vstate, BlockNumber blkno, BlockNumber orig_blkno);

static IndexTuple btgetindextuple(IndexScanDesc scan, ScanDirection dir, BlockNumber heapTupleBlkOffset);

static BTVacuumPosting btree_vacuum_posting(BTVacState *vac_state, IndexTuple posting, OffsetNumber updated_offset,
                                            int *num_remaining, Oid part_oid, int2 block_id);

IndexAmRoutine *get_index_amroutine_for_nbtree()
{
    IndexAmRoutine *amroutine = makeNode(IndexAmRoutine);

    amroutine->ambuild = btbuild_internal;
    amroutine->ambuildempty = btbuildempty_internal;
    amroutine->aminsert = btinsert_internal;
    amroutine->ambulkdelete = btbulkdelete_internal;
    amroutine->amvacuumcleanup = btvacuumcleanup_internal;
    amroutine->amcanreturn = btcanreturn_internal;
    amroutine->ambeginscan = btbeginscan_internal;
    amroutine->amrescan = btrescan_internal;
    amroutine->amgettuple = _bt_gettuple_internal;
    amroutine->amgetbitmap= btgetbitmap_internal;
    amroutine->amendscan = btendscan_internal;
    amroutine->ammarkpos = btmarkpos_internal;
    amroutine->amrestrpos = btrestrpos_internal;
    amroutine->ammerge = btmerge_internal;

    return amroutine;
}

/*
 *	btbuild() -- build a new btree index.
 */
Datum btbuild(PG_FUNCTION_ARGS)
{
    Relation heap = (Relation)PG_GETARG_POINTER(0);
    Relation index = (Relation)PG_GETARG_POINTER(1);
    IndexInfo *indexInfo = (IndexInfo *)PG_GETARG_POINTER(2);
    IndexBuildResult *result = btbuild_internal(heap, index, indexInfo);
    PG_RETURN_POINTER(result);
}

IndexBuildResult *btbuild_internal(Relation heap, Relation index, IndexInfo *indexInfo)
{
#ifdef USE_SPQ
    if (enable_spq_btbuild(index)) {
        return spqbtbuild(heap, index, indexInfo);
    }
#endif
    IndexBuildResult *result = NULL;
    double reltuples = 0;
    BTBuildState buildstate;
    double* allPartTuples = NULL;

    buildstate.isUnique = indexInfo->ii_Unique;
    buildstate.haveDead = false;
    buildstate.heapRel = heap;
    buildstate.spool = NULL;
    buildstate.spool2 = NULL;
    buildstate.indtuples = 0;
    buildstate.btleader = NULL;

#ifdef BTREE_BUILD_STATS
    if (u_sess->attr.attr_resource.log_btree_build_stats) {
        ResetUsage();
    }
#endif /* BTREE_BUILD_STATS */

    /* We expect to be called exactly once for any index relation. If that's
     * not the case, big trouble's what we have. */
    if (RelationGetNumberOfBlocks(index) != 0) {
        ereport(ERROR, (errcode(ERRCODE_INDEX_CORRUPTED),
                        errmsg("index \"%s\" already contains data", RelationGetRelationName(index))));
    }

    reltuples = _bt_spools_heapscan(heap, index, &buildstate, indexInfo, &allPartTuples);

    /*
     * Finish the build by (1) completing the sort of the spool file, (2)
     * inserting the sorted tuples into btree pages and (3) building the upper
     * levels.
     */
    _bt_leafbuild(buildstate.spool, buildstate.spool2);
    _bt_spooldestroy(buildstate.spool);
    if (buildstate.spool2) {
        _bt_spooldestroy(buildstate.spool2);
    }
    if (buildstate.btleader) {
        _bt_end_parallel();
    }

#ifdef BTREE_BUILD_STATS
    if (u_sess->attr.attr_resource.log_btree_build_stats) {
        ShowUsage("BTREE BUILD STATS");
        ResetUsage();
    }
#endif /* BTREE_BUILD_STATS */

    // Return statistics
    result = (IndexBuildResult *)palloc(sizeof(IndexBuildResult));
    result->heap_tuples = reltuples;
    result->index_tuples = buildstate.indtuples;
    result->all_part_tuples = allPartTuples;

    return result;
}

/*
 * Per-tuple callback from IndexBuildHeapScan
 */
void btbuildCallback(Relation index, HeapTuple htup, Datum *values, const bool *isnull, bool tupleIsAlive,
                            void *state)
{
    BTBuildState *buildstate = (BTBuildState *)state;

    // insert the index tuple into the appropriate spool file for subsequent processing
    if (tupleIsAlive || buildstate->spool2 == NULL) {
        _bt_spool(buildstate->spool, &htup->t_self, values, isnull);
    } else {
        /* dead tuples are put into spool2 */
        buildstate->haveDead = true;
        _bt_spool(buildstate->spool2, &htup->t_self, values, isnull);
    }

    buildstate->indtuples += 1;
}

/*
 *	btbuildempty() -- build an empty btree index in the initialization fork
 */
Datum btbuildempty(PG_FUNCTION_ARGS)
{
    Relation index = (Relation)PG_GETARG_POINTER(0);
    btbuildempty_internal(index);
    PG_RETURN_VOID();

}
void btbuildempty_internal(Relation index)
{
    Page metapage;
    char* unaligned_buffer = NULL;

    /* Construct metapage. */
    ADIO_RUN()
    {
        metapage = (Page)adio_align_alloc(BLCKSZ);
    }
    ADIO_ELSE()
    {
        if (ENABLE_DSS) {
            unaligned_buffer = (char*)palloc(BLCKSZ + ALIGNOF_BUFFER);
            metapage = (Page)BUFFERALIGN(unaligned_buffer);
        } else {
            metapage = (Page)palloc(BLCKSZ);
        }
    }
    ADIO_END();

    STORAGE_SPACE_OPERATION(index, BLCKSZ);

    /* Ensure rd_smgr is open (could have been closed by relcache flush!) */
    RelationOpenSmgr(index);

    _bt_initmetapage(metapage, P_NONE, 0, btree_allequalimage(index, false), IsSystemRelation(index));

    /*
     * Write the page and log it.  It might seem that an immediate sync
     * would be sufficient to guarantee that the file exists on disk, but
     * recovery itself might remove it while replaying, for example, an
     * XLOG_DBASE_CREATE or XLOG_TBLSPC_CREATE record.  Therefore, we
     * need this even when wal_level=minimal.
     */
    PageSetChecksumInplace(metapage, BTREE_METAPAGE);
    smgrwrite(index->rd_smgr, INIT_FORKNUM, BTREE_METAPAGE, (char *)metapage, true);

    log_newpage(&index->rd_smgr->smgr_rnode.node, INIT_FORKNUM, BTREE_METAPAGE, metapage, false);

    /*
     * An immediate sync is require even if we xlog'd the page, because the
     * write did not go through shared_buffers and therefore a concurrent
     * checkpoint may have move the redo pointer past our xlog record.
     */
    smgrimmedsync(index->rd_smgr, INIT_FORKNUM);

    ADIO_RUN()
    {
        adio_align_free(metapage);
    }
    ADIO_ELSE()
    {
        if (ENABLE_DSS) {
            pfree(unaligned_buffer);
        } else {
            pfree(metapage);
        }
    }
    ADIO_END();
}

/*
 *	btinsert() -- insert an index tuple into a btree.
 *
 *		Descend the tree recursively, find the appropriate location for our
 *		new tuple, and put it there.
 */
Datum btinsert(PG_FUNCTION_ARGS)
{
    Relation rel = (Relation)PG_GETARG_POINTER(0);
    Datum *values = (Datum *)PG_GETARG_POINTER(1);
    bool *isnull = (bool *)PG_GETARG_POINTER(2);
    ItemPointer ht_ctid = (ItemPointer)PG_GETARG_POINTER(3);
    Relation heapRel = (Relation)PG_GETARG_POINTER(4);
    IndexUniqueCheck checkUnique = (IndexUniqueCheck)PG_GETARG_INT32(5);
    bool result = btinsert_internal(rel, values, isnull, ht_ctid, heapRel, checkUnique);
    PG_RETURN_BOOL(result);
}

bool btinsert_internal(Relation rel, Datum *values, const bool *isnull, ItemPointer ht_ctid, Relation heapRel, IndexUniqueCheck checkUnique)
{
    bool result = false;
    IndexTuple itup;

    /* skip inserting if global temp table index does not exist */
    if (RELATION_IS_GLOBAL_TEMP(rel)) {
        if (rel->rd_smgr == NULL) {
            /* Open it at the smgr level if not already done */
            RelationOpenSmgr(rel);
        }
        if (!smgrexists(rel->rd_smgr, MAIN_FORKNUM)) {
            return result;
        }
    }

    /* generate an index tuple */
    itup = index_form_tuple(RelationGetDescr(rel), values, isnull);
    itup->t_tid = *ht_ctid;

    result = _bt_doinsert(rel, itup, checkUnique, heapRel, values, isnull);

    pfree(itup);

    return result;
}

/*
 *	btgettuple() -- Get the next tuple in the scan.
 */
Datum btgettuple(PG_FUNCTION_ARGS)
{
    IndexScanDesc scan = (IndexScanDesc)PG_GETARG_POINTER(0);
    ScanDirection dir = (ScanDirection)PG_GETARG_INT32(1);

    if (scan == NULL) {
        ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE), errmsg("Invalid arguments for function btgettuple")));
    }

    bool res = _bt_gettuple_internal(scan, dir);

    PG_RETURN_BOOL(res);
}

/*
 * btgetbitmap() -- gets all matching tuples, and adds them to a bitmap
 */
Datum btgetbitmap(PG_FUNCTION_ARGS)
{
    IndexScanDesc scan = (IndexScanDesc)PG_GETARG_POINTER(0);
    TIDBitmap *tbm = (TIDBitmap *)PG_GETARG_POINTER(1);
    int64 ntids = btgetbitmap_internal(scan, tbm);
    PG_RETURN_INT64(ntids);
}

int64 btgetbitmap_internal(IndexScanDesc scan, TIDBitmap *tbm)
{
    BTScanOpaque so = (BTScanOpaque)scan->opaque;
    int64 ntids = 0;
    ItemPointer heapTid;
    Oid currPartOid;
    int2 bucketid;
    TBMHandler tbm_handler = tbm_get_handler(tbm);

    /*
     * If we have any array keys, initialize them.
     */
    if (so->numArrayKeys) {
        /* punt if we have any unsatisfiable array keys */
        if (so->numArrayKeys < 0) {
            return ntids;
        }

        _bt_start_array_keys(scan, ForwardScanDirection);
    }

    /* This loop handles advancing to the next array elements, if any */
    do {
        /* Fetch the first page & tuple */
        if (_bt_first(scan, ForwardScanDirection)) {
            /* Save tuple ID, and continue scanning */
            heapTid = &scan->xs_ctup.t_self;
            currPartOid = so->currPos.items[so->currPos.itemIndex].partitionOid;
            bucketid = so->currPos.items[so->currPos.itemIndex].bucketid;
            tbm_handler._add_tuples(tbm, heapTid, 1, false, currPartOid, bucketid);
            ntids++;

            for (;;) {
                /*
                 * Advance to next tuple within page.  This is the same as the
                 * easy case in _bt_next().
                 */
                if (++so->currPos.itemIndex > so->currPos.lastItem) {
                    /* let _bt_next do the heavy lifting */
                    if (!_bt_next(scan, ForwardScanDirection)) {
                        break;
                    }
                }

                /* Save tuple ID, and continue scanning */
                heapTid = &so->currPos.items[so->currPos.itemIndex].heapTid;
                currPartOid = so->currPos.items[so->currPos.itemIndex].partitionOid;
                bucketid = so->currPos.items[so->currPos.itemIndex].bucketid;
                tbm_handler._add_tuples(tbm, heapTid, 1, false, currPartOid, bucketid);
                ntids++;
            }
        }
        /* Now see if we have more array keys to deal with */
    } while (so->numArrayKeys && _bt_advance_array_keys(scan, ForwardScanDirection));
    
    return ntids;
}

Datum cbtreegetbitmap(PG_FUNCTION_ARGS)
{
    IndexScanDesc scan = (IndexScanDesc)PG_GETARG_POINTER(0);
    IndexSortState *sort = (IndexSortState *)PG_GETARG_POINTER(1);
    VectorBatch *tids = (VectorBatch *)PG_GETARG_POINTER(2);

    ScalarVector *vecs = tids->m_arr;
    int offset = 0;
    BTScanOpaque so = (BTScanOpaque)scan->opaque;
    ItemPointer heapTid;

    int64 ntids = 0;

    /* Fetch the first page & tuple */
    if (_bt_first(scan, ForwardScanDirection)) {
        /* Save tuple ID, and continue scanning */
        heapTid = &scan->xs_ctup.t_self;
        ItemPointer itemP = (ItemPointer) & (vecs[0].m_vals[offset]);
        itemP->ip_blkid = heapTid->ip_blkid;
        itemP->ip_posid = heapTid->ip_posid;
        offset++;
        ntids++;

        for (;;) {
            /*
             * Advance to next tuple within page.  This is the same as the
             * easy case in _bt_next().
             */
            if (++so->currPos.itemIndex > so->currPos.lastItem) {
                /* let _bt_next do the heavy lifting */
                if (!_bt_next(scan, ForwardScanDirection)) {
                    sort->m_tidEnd = true;
                    break;
                }
            }

            /* Save tuple ID, and continue scanning */
            heapTid = &so->currPos.items[so->currPos.itemIndex].heapTid;
            itemP = (ItemPointer) & (vecs[0].m_vals[offset]);
            itemP->ip_blkid = heapTid->ip_blkid;
            itemP->ip_posid = heapTid->ip_posid;
            offset++;
            if (offset == BatchMaxSize) {
                vecs[0].m_rows = offset;
                tids->m_rows = offset;
                PutBatchToSorter(sort, tids);
                tids->Reset(true);
                offset = 0;
            }
            ntids++;
        }
        if (offset > 0) {
            vecs[0].m_rows = offset;
            tids->m_rows = offset;
            PutBatchToSorter(sort, tids);
        }
    }

    PG_RETURN_INT64(ntids);
}

/*
 *	btbeginscan() -- start a scan on a btree index
 */
Datum btbeginscan(PG_FUNCTION_ARGS)
{
    Relation rel = (Relation)PG_GETARG_POINTER(0);
    int nkeys = PG_GETARG_INT32(1);
    int norderbys = PG_GETARG_INT32(2);
    IndexScanDesc scan = btbeginscan_internal(rel, nkeys, norderbys);
    PG_RETURN_POINTER(scan);
}

IndexScanDesc btbeginscan_internal(Relation rel, int nkeys, int norderbys)
{
    IndexScanDesc scan;
    BTScanOpaque so;

    /* no order by operators allowed */
    Assert(norderbys == 0);

    /* get the scan */
    scan = RelationGetIndexScan(rel, nkeys, norderbys);

    /* allocate private workspace */
    so = (BTScanOpaque)palloc(sizeof(BTScanOpaqueData));
    so->currPos.buf = so->markPos.buf = InvalidBuffer;
    if (scan->numberOfKeys > 0) {
        so->keyData = (ScanKey)palloc(scan->numberOfKeys * sizeof(ScanKeyData));
    } else {
        so->keyData = NULL;
    }

    so->arrayKeyData = NULL; /* assume no array keys for now */
    so->numArrayKeys = 0;
    so->arrayKeys = NULL;
    so->arrayContext = NULL;
    so->killedItems = NULL; /* until needed */
    so->numKilled = 0;
    so->arrayKeyCount = 0;

    /*
     * We don't know yet whether the scan will be index-only, so we do not
     * allocate the tuple workspace arrays until btrescan.	However, we set up
     * scan->xs_itupdesc whether we'll need it or not, since that's so cheap.
     */
    so->currTuples = so->markTuples = NULL;
    so->currPos.nextTupleOffset = 0;
    so->markPos.nextTupleOffset = 0;

    /* used only in ubtree */
    so->lastSelfModifiedItup = NULL;
    so->lastSelfModifiedItupBufferSize = 0;
    so->indexInfo = NULL;
    so->fakeEstate = NULL;

    scan->xs_itupdesc = RelationGetDescr(rel);
    scan->opaque = so;

    return scan;
}

/*
 *	btrescan() -- rescan an index relation
 */
Datum btrescan(PG_FUNCTION_ARGS)
{
    IndexScanDesc scan = (IndexScanDesc)PG_GETARG_POINTER(0);
    ScanKey scankey = (ScanKey)PG_GETARG_POINTER(1);
    int nkeys = PG_GETARG_INT32(2);
    ScanKey orderbys = (ScanKey)PG_GETARG_POINTER(3);
    int norderbys = PG_GETARG_INT32(4);
    btrescan_internal(scan, scankey, nkeys, orderbys, norderbys);
    PG_RETURN_VOID();
}

void btrescan_internal(IndexScanDesc scan, ScanKey scankey, int nkeys, ScanKey orderbys, int norderbys)
{
    /* remaining arguments are ignored */
    BTScanOpaque so = (BTScanOpaque)scan->opaque;

    /* we aren't holding any read locks, but gotta drop the pins */
    if (BTScanPosIsValid(so->currPos)) {
        /* Before leaving current page, deal with any killed items */
        if (so->numKilled > 0) {
            _bt_killitems(scan, false);
        }
        ReleaseBuffer(so->currPos.buf);
        so->currPos.buf = InvalidBuffer;
    }

    if (BTScanPosIsValid(so->markPos)) {
        ReleaseBuffer(so->markPos.buf);
        so->markPos.buf = InvalidBuffer;
    }
    so->markItemIndex = -1;
    so->firstPage = false;

    /*
     * Allocate tuple workspace arrays, if needed for an index-only scan and
     * not already done in a previous rescan call.	To save on palloc
     * overhead, both workspaces are allocated as one palloc block; only this
     * function and btendscan know that.
     *
     * NOTE: this data structure also makes it safe to return data from a
     * "name" column, even though btree name_ops uses an underlying storage
     * datatype of cstring.  The risk there is that "name" is supposed to be
     * padded to NAMEDATALEN, but the actual index tuple is probably shorter.
     * However, since we only return data out of tuples sitting in the
     * currTuples array, a fetch of NAMEDATALEN bytes can at worst pull some
     * data out of the markTuples array --- running off the end of memory for
     * a SIGSEGV is not possible.  Yeah, this is ugly as sin, but it beats
     * adding special-case treatment for name_ops elsewhere.
     */
    if (scan->xs_want_itup && so->currTuples == NULL) {
        so->currTuples = (char *)palloc(BLCKSZ << 1);
        so->markTuples = so->currTuples + BLCKSZ;
    }

    /*
     * Reset the scan keys. Note that keys ordering stuff moved to _bt_first.
     * - vadim 05/05/97
     */
    if (scankey && scan->numberOfKeys > 0) {
        errno_t rc = memmove_s(scan->keyData, scan->numberOfKeys * sizeof(ScanKeyData), scankey,
                               scan->numberOfKeys * sizeof(ScanKeyData));
        securec_check(rc, "", "");
    }
    so->numberOfKeys = 0; /* until _bt_preprocess_keys sets it */

    /* If any keys are SK_SEARCHARRAY type, set up array-key info */
    _bt_preprocess_array_keys(scan);
}

/*
 *	btendscan() -- close down a scan
 */
Datum btendscan(PG_FUNCTION_ARGS)
{
    IndexScanDesc scan = (IndexScanDesc)PG_GETARG_POINTER(0);
    btendscan_internal(scan);
    PG_RETURN_VOID();
}

void btendscan_internal(IndexScanDesc scan)
{
    BTScanOpaque so = (BTScanOpaque)scan->opaque;

    /* we aren't holding any read locks, but gotta drop the pins */
    if (BTScanPosIsValid(so->currPos)) {
        /* Before leaving current page, deal with any killed items */
        if (so->numKilled > 0) {
            _bt_killitems(scan, false);
        }
        ReleaseBuffer(so->currPos.buf);
        so->currPos.buf = InvalidBuffer;
    }

    if (BTScanPosIsValid(so->markPos)) {
        ReleaseBuffer(so->markPos.buf);
        so->markPos.buf = InvalidBuffer;
    }
    so->markItemIndex = -1;

    /* Release storage */
    FREE_POINTER(so->keyData);
    /* so->arrayKeyData and so->arrayKeys are in arrayContext */
    if (so->arrayContext != NULL) {
        MemoryContextDelete(so->arrayContext);
    }
    FREE_POINTER(so->killedItems);
    FREE_POINTER(so->currTuples);

    /* so->markTuples should not be pfree'd, see btrescan */
    pfree(so);    
}

/*
 *	btmarkpos() -- save current scan position
 */
Datum btmarkpos(PG_FUNCTION_ARGS)
{
    IndexScanDesc scan = (IndexScanDesc)PG_GETARG_POINTER(0);
    btmarkpos_internal(scan);
    PG_RETURN_VOID();
}

void btmarkpos_internal(IndexScanDesc scan)
{
    BTScanOpaque so = (BTScanOpaque)scan->opaque;

    /* we aren't holding any read locks, but gotta drop the pin */
    if (BTScanPosIsValid(so->markPos)) {
        ReleaseBuffer(so->markPos.buf);
        so->markPos.buf = InvalidBuffer;
    }

    /*
     * Just record the current itemIndex.  If we later step to next page
     * before releasing the marked position, _bt_steppage makes a full copy of
     * the currPos struct in markPos.  If (as often happens) the mark is moved
     * before we leave the page, we don't have to do that work.
     */
    if (BTScanPosIsValid(so->currPos)) {
        so->markItemIndex = so->currPos.itemIndex;
    } else {
        so->markItemIndex = -1;
    }

    /* Also record the current positions of any array keys */
    if (so->numArrayKeys) {
        _bt_mark_array_keys(scan);
    }    
}
/*
 *	btrestrpos() -- restore scan to last saved position
 */
Datum btrestrpos(PG_FUNCTION_ARGS)
{
    IndexScanDesc scan = (IndexScanDesc)PG_GETARG_POINTER(0);
    btrestrpos_internal(scan);
    PG_RETURN_VOID();
}

void btrestrpos_internal(IndexScanDesc scan)
{
    BTScanOpaque so = (BTScanOpaque)scan->opaque;

    /* Restore the marked positions of any array keys */
    if (so->numArrayKeys) {
        _bt_restore_array_keys(scan);
    }

    if (so->markItemIndex >= 0) {
        /*
         * The mark position is on the same page we are currently on. Just
         * restore the itemIndex.
         */
        so->currPos.itemIndex = so->markItemIndex;
    } else {
        /* we aren't holding any read locks, but gotta drop the pin */
        if (BTScanPosIsValid(so->currPos)) {
            /* Before leaving current page, deal with any killed items */
            if (so->numKilled > 0 && so->currPos.buf != so->markPos.buf) {
                _bt_killitems(scan, false);
            }
            ReleaseBuffer(so->currPos.buf);
            so->currPos.buf = InvalidBuffer;
        }

        if (BTScanPosIsValid(so->markPos)) {
            /* bump pin on mark buffer for assignment to current buffer */
            IncrBufferRefCount(so->markPos.buf);
            errno_t rc = memcpy_s(&so->currPos,
                                  offsetof(BTScanPosData, items[1]) + so->markPos.lastItem * sizeof(BTScanPosItem),
                                  &so->markPos,
                                  offsetof(BTScanPosData, items[1]) + so->markPos.lastItem * sizeof(BTScanPosItem));
            securec_check(rc, "", "");
            if (so->currTuples) {
                rc = memcpy_s(so->currTuples, (size_t)so->markPos.nextTupleOffset, so->markTuples,
                              (size_t)so->markPos.nextTupleOffset);
                securec_check(rc, "", "");
            }
        }
    }
}


/*
 * Btinitparallelscan -- initialize BTParallelScanDesc for parallel btree scan
 */
void Btinitparallelscan(void *target)
{
    BTParallelScanDesc btTarget = (BTParallelScanDesc) target;

    LWLockAcquire(ParallelIndexScanLock, LW_EXCLUSIVE);
    btTarget->btps_scanPage = InvalidBlockNumber;
    btTarget->btpsPageStatus = BTPARALLEL_NOT_INITIALIZED;
    btTarget->btpsArrayKeyCount = 0;
    LWLockRelease(ParallelIndexScanLock);
}

/*
 *  btparallelrescan() -- reset parallel scan
 */
void btparallelrescan(IndexScanDesc scan)
{
    BTParallelScanDesc btscan;
    ParallelIndexScanDesc parallel_scan = scan->parallelScan;

    Assert(parallel_scan);

    btscan = (BTParallelScanDesc) parallel_scan->psBtpscan;

    /*
     * In theory, we don't need to acquire the spinlock here, because there
     * shouldn't be any other workers running at this point, but we do so for
     * consistency.
     */
    LWLockAcquire(ParallelIndexScanLock, LW_EXCLUSIVE);
    btscan->btps_scanPage = InvalidBlockNumber;
    btscan->btpsPageStatus = BTPARALLEL_NOT_INITIALIZED;
    btscan->btpsArrayKeyCount = 0;
    LWLockRelease(ParallelIndexScanLock);
}

/*
 * _bt_parallel_seize() -- Begin the process of advancing the scan to a new
 *      page.  Other scans must wait until we call bt_parallel_release() or
 *      bt_parallel_done().
 *
 * The return value is true if we successfully seized the scan and false
 * if we did not.  The latter case occurs if no pages remain for the current
 * set of scankeys.
 *
 * If the return value is true, *pageno returns the next or current page
 * of the scan (depending on the scan direction).  An invalid block number
 * means the scan hasn't yet started, and P_NONE means we've reached the end.
 * The first time a participating process reaches the last page, it will return
 * true and set *pageno to P_NONE; after that, further attempts to seize the
 * scan will return false.
 *
 * Callers should ignore the value of pageno if the return value is false.
 */
bool _bt_parallel_seize(IndexScanDesc scan, BlockNumber *pageno)
{
    BTScanOpaque so = (BTScanOpaque) scan->opaque;
    BTPS_State  pageStatus;
    bool        exitLoop = false;
    bool        status = true;
    ParallelIndexScanDesc parallel_scan = scan->parallelScan;
    BTParallelScanDesc btscan;

    *pageno = P_NONE;

    btscan = (BTParallelScanDesc) (parallel_scan->psBtpscan);
    
    while (1) {
        LWLockAcquire(ParallelIndexScanLock, LW_EXCLUSIVE);
        pageStatus = btscan->btpsPageStatus;

        if (so->arrayKeyCount < btscan->btpsArrayKeyCount) {
            /* Parallel scan has already advanced to a new set of scankeys. */
            status = false;
        } else if (pageStatus == BTPARALLEL_DONE) {
            /*
             * We're done with this set of scankeys.  This may be the end, or
             * there could be more sets to try.
             */
            status = false;
        } else if (pageStatus != BTPARALLEL_ADVANCING) {
            /*
             * We have successfully seized control of the scan for the purpose
             * of advancing it to a new page!
             */
            btscan->btpsPageStatus = BTPARALLEL_ADVANCING;
            *pageno = btscan->btps_scanPage;
            exitLoop = true;
        }
        LWLockRelease(ParallelIndexScanLock);
        if (exitLoop || !status) {
            break;
        }
    }

    return status;
}

/*
 * _bt_parallel_release() -- Complete the process of advancing the scan to a
 *      new page.  We now have the new value btps_scanPage; some other backend
 *      can now begin advancing the scan.
 */
void _bt_parallel_release(IndexScanDesc scan, BlockNumber scan_page)
{
    ParallelIndexScanDesc parallel_scan = scan->parallelScan;
    BTParallelScanDesc btscan;

    btscan = (BTParallelScanDesc) (parallel_scan->psBtpscan);

    {
        LWLockAcquire(ParallelIndexScanLock, LW_EXCLUSIVE);
        btscan->btps_scanPage = scan_page;
        btscan->btpsPageStatus = BTPARALLEL_IDLE;
        LWLockRelease(ParallelIndexScanLock);
    }
}

/*
 * _bt_parallel_done() -- Mark the parallel scan as complete.
 *
 * When there are no pages left to scan, this function should be called to
 * notify other workers.  Otherwise, they might wait forever for the scan to
 * advance to the next page.
 */
void _bt_parallel_done(IndexScanDesc scan)
{
    BTScanOpaque so = (BTScanOpaque) scan->opaque;
    ParallelIndexScanDesc parallel_scan = scan->parallelScan;
    BTParallelScanDesc btscan;
    bool        statusChanged = false;

    /* Do nothing, for non-parallel scans */
    if (parallel_scan == NULL) {
        return;
    }

    btscan = (BTParallelScanDesc) (parallel_scan->psBtpscan);

    /*
     * Mark the parallel scan as done for this combination of scan keys,
     * unless some other process already did so.  See also
     * _bt_advance_array_keys.
     */
    {
        LWLockAcquire(ParallelIndexScanLock, LW_EXCLUSIVE);
        if (so->arrayKeyCount >= btscan->btpsArrayKeyCount
                && btscan->btpsPageStatus != BTPARALLEL_DONE) {
            btscan->btpsPageStatus = BTPARALLEL_DONE;
            statusChanged = true;
        }
        LWLockRelease(ParallelIndexScanLock);
    }
}

/*
 * _bt_parallel_advance_array_keys() -- Advances the parallel scan for array
 *          keys.
 *
 * Updates the count of array keys processed for both local and parallel
 * scans.
 */
void _bt_parallel_advance_array_keys(IndexScanDesc scan)
{
    BTScanOpaque so = (BTScanOpaque) scan->opaque;
    ParallelIndexScanDesc parallel_scan = scan->parallelScan;
    BTParallelScanDesc btscan;

    btscan = (BTParallelScanDesc) (parallel_scan->psBtpscan);

    so->arrayKeyCount++;
    LWLockAcquire(ParallelIndexScanLock, LW_EXCLUSIVE);
    if (btscan->btpsPageStatus == BTPARALLEL_DONE) {
        btscan->btps_scanPage = InvalidBlockNumber;
        btscan->btpsPageStatus = BTPARALLEL_NOT_INITIALIZED;
        btscan->btpsArrayKeyCount++;
    }
    LWLockRelease(ParallelIndexScanLock);
}

/*
 * Bulk deletion of all index entries pointing to a set of heap tuples.
 * The set of target tuples is specified via a callback routine that tells
 * whether any given heap tuple (identified by ItemPointer) is being deleted.
 *
 * Result: a palloc'd struct containing statistical info for VACUUM displays.
 */
Datum btbulkdelete(PG_FUNCTION_ARGS)
{
    IndexVacuumInfo *info = (IndexVacuumInfo *)PG_GETARG_POINTER(0);
    IndexBulkDeleteResult *volatile stats = (IndexBulkDeleteResult *)PG_GETARG_POINTER(1);
    IndexBulkDeleteCallback callback = (IndexBulkDeleteCallback)PG_GETARG_POINTER(2);
    void *callback_state = (void *)PG_GETARG_POINTER(3);
    stats = btbulkdelete_internal(info, stats, callback, callback_state);
    PG_RETURN_POINTER(stats);
}

IndexBulkDeleteResult *btbulkdelete_internal(IndexVacuumInfo *info, IndexBulkDeleteResult *stats, IndexBulkDeleteCallback callback, const void *callback_state)
{
    Relation rel = info->index;
    BTCycleId cycleid;

    /* allocate stats if first time through, else re-use existing struct */
    if (stats == NULL)
        stats = (IndexBulkDeleteResult *)palloc0(sizeof(IndexBulkDeleteResult));

    /* Establish the vacuum cycle ID to use for this scan */
    /* The ENSURE stuff ensures we clean up shared memory on failure */
    PG_ENSURE_ERROR_CLEANUP(_bt_end_vacuum_callback, PointerGetDatum(rel));
    {
        cycleid = _bt_start_vacuum(rel);

        btvacuumscan(info, stats, callback, (void *)callback_state, cycleid);
    }
    PG_END_ENSURE_ERROR_CLEANUP(_bt_end_vacuum_callback, PointerGetDatum(rel));
    _bt_end_vacuum(rel);

    return stats;
}

/*
 * Post-VACUUM cleanup.
 *
 * Result: a palloc'd struct containing statistical info for VACUUM displays.
 */
Datum btvacuumcleanup(PG_FUNCTION_ARGS)
{
    IndexVacuumInfo *info = (IndexVacuumInfo *)PG_GETARG_POINTER(0);
    IndexBulkDeleteResult *stats = (IndexBulkDeleteResult *)PG_GETARG_POINTER(1);
    stats = btvacuumcleanup_internal(info, stats);
    PG_RETURN_POINTER(stats);
}

IndexBulkDeleteResult *btvacuumcleanup_internal(IndexVacuumInfo *info, IndexBulkDeleteResult *stats)
{   
  /* No-op in ANALYZE ONLY mode */
    if (info->analyze_only) {
        return stats;
    }

    /*
     * If btbulkdelete was called, we need not do anything, just return the
     * stats from the latest btbulkdelete call.  If it wasn't called, we must
     * still do a pass over the index, to recycle any newly-recyclable pages
     * and to obtain index statistics.
     *
     * Since we aren't going to actually delete any leaf items, there's no
     * need to go through all the vacuum-cycle-ID pushups.
     */
    if (stats == NULL) {
        stats = (IndexBulkDeleteResult *)palloc0(sizeof(IndexBulkDeleteResult));
        btvacuumscan(info, stats, NULL, NULL, 0);
    }

    /* Finally, vacuum the FSM */
    IndexFreeSpaceMapVacuum(info->index);

    /*
     * It's quite possible for us to be fooled by concurrent page splits into
     * double-counting some index tuples, so disbelieve any total that exceeds
     * the underlying heap's count ... if we know that accurately.  Otherwise
     * this might just make matters worse.
     */
    if (!info->estimated_count && stats->num_index_tuples > info->num_heap_tuples) {
        stats->num_index_tuples = info->num_heap_tuples;
    }

    return stats;
}

/*
 * btvacuumscan --- scan the index for VACUUMing purposes
 *
 * This combines the functions of looking for leaf tuples that are deletable
 * according to the vacuum callback, looking for empty pages that can be
 * deleted, and looking for old deleted pages that can be recycled.  Both
 * btbulkdelete and btvacuumcleanup invoke this (the latter only if no
 * btbulkdelete call occurred).
 *
 * The caller is responsible for initially allocating/zeroing a stats struct
 * and for obtaining a vacuum cycle ID if necessary.
 */
static void btvacuumscan(IndexVacuumInfo *info, IndexBulkDeleteResult *stats, IndexBulkDeleteCallback callback,
                         void *callback_state, BTCycleId cycleid)
{
    Relation rel = info->index;
    BTVacState vstate;
    BlockNumber num_pages;
    BlockNumber blkno;
    bool needLock = false;
#ifdef ENABLE_NEON
    BTVacuumPrefetchState prefetch_state;
#endif

    /*
     * Reset counts that will be incremented during the scan; needed in case
     * of multiple scans during a single VACUUM command
     */
    stats->estimated_count = false;
    stats->num_index_tuples = 0;
    stats->pages_deleted = 0;

    /* Set up info to pass down to btvacuumpage */
    vstate.info = info;
    vstate.stats = stats;
    vstate.callback = callback;
    vstate.callback_state = callback_state;
    vstate.cycleid = cycleid;
    vstate.totFreePages = 0;

    /* Create a temporary memory context to run _bt_pagedel in */
    vstate.pagedelcontext = AllocSetContextCreate(CurrentMemoryContext, "_bt_pagedel", ALLOCSET_DEFAULT_MINSIZE,
                                                  ALLOCSET_DEFAULT_INITSIZE, ALLOCSET_DEFAULT_MAXSIZE);

    /*
     * The outer loop iterates over all index pages except the metapage, in
     * physical order (we hope the kernel will cooperate in providing
     * read-ahead for speed).  It is critical that we visit all leaf pages,
     * including ones added after we start the scan, else we might fail to
     * delete some deletable tuples.  Hence, we must repeatedly check the
     * relation length.  We must acquire the relation-extension lock while
     * doing so to avoid a race condition: if someone else is extending the
     * relation, there is a window where bufmgr/smgr have created a new
     * all-zero page but it hasn't yet been write-locked by _bt_getbuf(). If
     * we manage to scan such a page here, we'll improperly assume it can be
     * recycled.  Taking the lock synchronizes things enough to prevent a
     * problem: either num_pages won't include the new page, or _bt_getbuf
     * already has write lock on the buffer and it will be fully initialized
     * before we can examine it.  (See also vacuumlazy.c, which has the same
     * issue.)	Also, we need not worry if a page is added immediately after
     * we look; the page splitting code already has write-lock on the left
     * page before it adds a right page, so we must already have processed any
     * tuples due to be moved into such a page.
     *
     * We can skip locking for new or temp relations, however, since no one
     * else could be accessing them.
     */
    needLock = !RELATION_IS_LOCAL(rel);

    blkno = BTREE_METAPAGE + 1;
#ifdef ENABLE_NEON
    btvacuum_prefetch_init(&prefetch_state, blkno);
#endif
    for (;;) {
        /* Get the current relation length */
        if (needLock) {
            LockRelationForExtension(rel, ExclusiveLock);
        }
        num_pages = RelationGetNumberOfBlocks(rel);
        if (needLock) {
            UnlockRelationForExtension(rel, ExclusiveLock);
        }

        /* Quit if we've scanned the whole relation */
        if (blkno >= num_pages) {
            break;
        }

#ifdef ENABLE_NEON
        btvacuum_prefetch_window(rel, &prefetch_state, blkno, num_pages);
#endif

        /* Iterate over pages, then loop back to recheck length */
        for (; blkno < num_pages; blkno++) {
#ifdef ENABLE_NEON
            btvacuum_prefetch_next(rel, &prefetch_state, num_pages);
#endif
            btvacuumpage(&vstate, blkno, blkno);
        }
    }

    MemoryContextDelete(vstate.pagedelcontext);

    /* update statistics */
    stats->num_pages = num_pages;
    stats->pages_free = vstate.totFreePages;
}

/*
 * btvacuumpage --- VACUUM one page
 *
 * This processes a single page for btvacuumscan().  In some cases we
 * must go back and re-examine previously-scanned pages; this routine
 * recurses when necessary to handle that case.
 *
 * blkno is the page to process.  orig_blkno is the highest block number
 * reached by the outer btvacuumscan loop (the same as blkno, unless we
 * are recursing to re-examine a previous page).
 */
static void btvacuumpage(BTVacState *vstate, BlockNumber blkno, BlockNumber orig_blkno)
{
    IndexVacuumInfo *info = vstate->info;
    IndexBulkDeleteResult *stats = vstate->stats;
    IndexBulkDeleteCallback callback = vstate->callback;
    void *callback_state = vstate->callback_state;
    Relation rel = info->index;
    bool delete_now = false;
    BlockNumber recurse_to;
    Buffer buf;
    Page page;
    BTPageOpaqueInternal opaque;

restart:
    delete_now = false;
    recurse_to = P_NONE;

    /* call vacuum_delay_point while not holding any buffer lock */
    vacuum_delay_point();

    /*
     * We can't use _bt_getbuf() here because it always applies
     * _bt_checkpage(), which will barf on an all-zero page. We want to
     * recycle all-zero pages, not fail.  Also, we want to use a nondefault
     * buffer access strategy.
     */
    buf = ReadBufferExtended(rel, MAIN_FORKNUM, blkno, RBM_NORMAL, info->strategy);
    _bt_checkbuffer_valid(rel, buf);
    LockBuffer(buf, BT_READ);
    page = BufferGetPage(buf);
    opaque = (BTPageOpaqueInternal)PageGetSpecialPointer(page);
    if (!PageIsNew(page)) {
        _bt_checkpage(rel, buf);
    }

    /*
     * If we are recursing, the only case we want to do anything with is a
     * live leaf page having the current vacuum cycle ID.  Any other state
     * implies we already saw the page (eg, deleted it as being empty).
     */
    if (blkno != orig_blkno) {
        if (_bt_page_recyclable(page) || P_IGNORE(opaque) || !P_ISLEAF(opaque) ||
            opaque->btpo_cycleid != vstate->cycleid) {
            _bt_relbuf(rel, buf);
            return;
        }
    }

    /* Page is valid, see what to do with it */
    if (_bt_page_recyclable(page)) {
        /* Okay to recycle this page */
        RecordFreeIndexPage(rel, blkno);
        vstate->totFreePages++;
        stats->pages_deleted++;
    } else if (P_ISDELETED(opaque)) {
        /* Already deleted, but can't recycle yet */
        stats->pages_deleted++;
    } else if (P_ISHALFDEAD(opaque)) {
        /* Half-dead, try to delete */
        delete_now = true;
    } else if (P_ISLEAF(opaque)) {
        OffsetNumber deletable[MaxIndexTuplesPerPage];
        BTVacuumPosting updatable[MaxIndexTuplesPerPage];
        int num_deletable = 0;
        int num_updatable = 0;
        int num_dead_heap_tids = 0;
        int num_live_heap_tids = 0;
        OffsetNumber offnum, minoff, maxoff;

        /*
         * Trade in the initial read lock for a super-exclusive write lock on
         * this page.  We must get such a lock on every leaf page over the
         * course of the vacuum scan, whether or not it actually contains any
         * deletable tuples --- see nbtree/README.
         */
        LockBuffer(buf, BUFFER_LOCK_UNLOCK);
        LockBufferForCleanup(buf);

        /*
         * Check whether we need to recurse back to earlier pages.	What we
         * are concerned about is a page split that happened since we started
         * the vacuum scan.  If the split moved some tuples to a lower page
         * then we might have missed 'em.  If so, set up for tail recursion.
         * (Must do this before possibly clearing btpo_cycleid below!)
         */
        if (vstate->cycleid != 0 && opaque->btpo_cycleid == vstate->cycleid && !(opaque->btpo_flags & BTP_SPLIT_END) &&
            !P_RIGHTMOST(opaque) && opaque->btpo_next < orig_blkno) {
            recurse_to = opaque->btpo_next;
        }

        /*
         * Scan over all items to see which ones need deleted according to the
         * callback function.
         */
        minoff = P_FIRSTDATAKEY(opaque);
        maxoff = PageGetMaxOffsetNumber(page);
        if (callback) {
            for (offnum = minoff; offnum <= maxoff; offnum = OffsetNumberNext(offnum)) {
                IndexTuple itup = (IndexTuple)PageGetItem(page, PageGetItemId(page, offnum));
                ItemPointer htup = &(itup->t_tid);

                /*
                 * During Hot Standby we currently assume that
                 * XLOG_BTREE_VACUUM records do not produce conflicts. That is
                 * only true as long as the callback function depends only
                 * upon whether the index tuple refers to heap tuples removed
                 * in the initial heap scan. When vacuum starts it derives a
                 * value of OldestXmin. Backends taking later snapshots could
                 * have a RecentGlobalXmin with a later xid than the vacuum's
                 * OldestXmin, so it is possible that row versions deleted
                 * after OldestXmin could be marked as killed by other
                 * backends. The callback function *could* look at the index
                 * tuple state in isolation and decide to delete the index
                 * tuple, though currently it does not. If it ever did, we
                 * would need to reconsider whether XLOG_BTREE_VACUUM records
                 * should cause conflicts. If they did cause conflicts they
                 * would be fairly harsh conflicts, since we haven't yet
                 * worked out a way to pass a useful value for
                 * latestRemovedXid on the XLOG_BTREE_VACUUM records. This
                 * applies to *any* type of index that marks index tuples as
                 * killed.
                 */
                Oid partOid = InvalidOid;
                int2 bktId = InvalidBktId;
                if (RelationIsGlobalIndex(rel)) {
                    partOid = index_getattr_tableoid(rel, itup);
                }
                if (RelationIsCrossBucketIndex(rel)) {
                    bktId = index_getattr_bucketid(rel, itup);
                }
                Assert(!btree_tuple_is_pivot(itup));
                if (!btree_tuple_is_posting(itup)) {
                    if (callback(htup, callback_state, partOid, bktId)) {
                        deletable[num_deletable++] = offnum;
                        num_dead_heap_tids++;
                    } else {
                        num_live_heap_tids++;
                    }
                } else {
                    Assert(t_thrd.proc->workingVersionNum >= NBTREE_DEDUPLICATION_VERSION_NUM);
                    int num_remaining;
                    BTVacuumPosting vac_posting = btree_vacuum_posting(vstate, itup, offnum, &num_remaining, partOid, bktId);

                    if (vac_posting == NULL) {
                        Assert(num_remaining == btree_tuple_get_nposting(itup));
                    } else if (num_remaining > 0) {
                        Assert(num_remaining < btree_tuple_get_nposting(itup));
                        updatable[num_updatable++] = vac_posting;
                        num_dead_heap_tids += btree_tuple_get_nposting(itup) - num_remaining;
                    } else {
                        Assert(num_remaining == 0);
                        deletable[num_deletable++] = offnum;
                        num_dead_heap_tids += btree_tuple_get_nposting(itup);
                        pfree(vac_posting);
                    }
                    num_live_heap_tids += num_remaining;
                }
            }
        }

        if (num_deletable > 0 || num_updatable > 0) {
            /*
             * Notice that the issued XLOG_BTREE_VACUUM WAL record includes an
             * instruction to the replay code to get cleanup lock on all pages
             * between the previous lastBlockVacuumed and this page.  This
             * ensures that WAL replay locks all leaf pages at some point.
             *
             * Since we can visit leaf pages out-of-order when recursing,
             * replay might end up locking such pages an extra time, but it
             * doesn't seem worth the amount of bookkeeping it'd take to avoid
             * that.
             */
            Assert(num_dead_heap_tids >= Max(num_deletable, 1));
            Assert(num_deletable > 0 || updatable > 0);
            _bt_delitems_vacuum(rel, buf, deletable, num_deletable, updatable, num_updatable,
                                0);

            stats->tuples_removed += num_dead_heap_tids;
            /* must recompute maxoff */
            maxoff = PageGetMaxOffsetNumber(page);

			for (int i = 0; i < num_updatable; i++)
				pfree(updatable[i]);
        } else {
            Assert(num_dead_heap_tids == 0);
            /*
             * If the page has been split during this vacuum cycle, it seems
             * worth expending a write to clear btpo_cycleid even if we don't
             * have any deletions to do.  (If we do, _bt_delitems_vacuum takes
             * care of this.)  This ensures we won't process the page again.
             * We treat this like a hint-bit update because there's no need to
             * WAL-log it.
             */
            if (vstate->cycleid != 0 && opaque->btpo_cycleid == vstate->cycleid) {
                opaque->btpo_cycleid = 0;
                MarkBufferDirtyHint(buf, true);
            }
        }

        /*
         * If it's now empty, try to delete; else count the live tuples. We
         * don't delete when recursing, though, to avoid putting entries into
         * freePages out-of-order (doesn't seem worth any extra code to handle
         * the case).
         */
        if (minoff > maxoff) {
            delete_now = (blkno == orig_blkno);
        } else if (callback) {
            stats->num_index_tuples += num_live_heap_tids;
        } else {
            stats->num_index_tuples += maxoff - minoff + 1;
        }

        Assert(!delete_now || num_live_heap_tids == 0);
    }

    if (delete_now) {
        /* Run pagedel in a temp context to avoid memory leakage */
        MemoryContextReset(vstate->pagedelcontext);
        MemoryContext oldcontext = MemoryContextSwitchTo(vstate->pagedelcontext);

        int ndel = _bt_pagedel(rel, buf, NULL);
        if (ndel) {
            /* count only this page, else may double-count parent */
            stats->pages_deleted++;
        }

        MemoryContextSwitchTo(oldcontext);
        /* pagedel released buffer, so we shouldn't */
    } else {
        _bt_relbuf(rel, buf);
    }

    /*
     * This is really tail recursion, but if the compiler is too stupid to
     * optimize it as such, we'd eat an uncomfortably large amount of stack
     * space per recursion level (due to the deletable[] array). A failure is
     * improbable since the number of levels isn't likely to be large ... but
     * just in case, let's hand-optimize into a loop.
     */
    if (recurse_to != P_NONE) {
        blkno = recurse_to;
        goto restart;
    }
}

/*
 *	btcanreturn() -- Check whether btree indexes support index-only scans.
 *
 * btrees always do, so this is trivial.
 */
Datum btcanreturn(PG_FUNCTION_ARGS)
{
    PG_RETURN_BOOL(true);
}

/* btmerge() -- merge 2 or more ordered btree-indexes together */
Datum btmerge(PG_FUNCTION_ARGS)
{
    /*
     * support max four indexes merge into one
     * must be an empty index relation
     */
    Relation dstIdxRel = (Relation)PG_GETARG_POINTER(0);
    List *srcIdxRelScans = (List *)PG_GETARG_POINTER(1);
    List *srcPartMergeOffsets = (List *)PG_GETARG_POINTER(2);
    IndexBuildResult *result = btmerge_internal(dstIdxRel, srcIdxRelScans, srcPartMergeOffsets);
    PG_RETURN_POINTER(result);
}

IndexBuildResult *btmerge_internal(Relation dstIdxRel, List *srcIdxRelScans, List *srcPartMergeOffsets)
{
    List *orderedTupleList = NIL;
    ListCell *cell1 = NULL;
    ListCell *cell2 = NULL;
    BlockNumber offset_itup = 0;
    IndexTuple load_itup = NULL;
    ScanDirection dir = ForwardScanDirection;
    IndexScanDesc srcIdxRelScan = NULL;
    BTOrderedIndexListElement *ele = NULL;
    TupleDesc tupdes = RelationGetDescr(dstIdxRel);
    int keysz = IndexRelationGetNumberOfKeyAttributes(dstIdxRel);
    BTScanInsert itup_key = _bt_mkscankey(dstIdxRel, NULL);
    BTWriteState wstate;
    BTPageState *state = NULL;
    IndexBuildResult *result = NULL;
    double indextuples = 0;

    itup_key->allequalimage = btree_allequalimage(dstIdxRel, true);

    /*
     * 2 steps:
     * 1 read in all index tuples from index files;
     * 2 merge sort, act like _bt_load.
     */
    /*
     * the preparation of merge
     * read from src index relation and insert them into ordered index list
     */
    forboth(cell1, srcIdxRelScans, cell2, srcPartMergeOffsets)
    {
        srcIdxRelScan = (IndexScanDesc)lfirst(cell1);
        offset_itup = (BlockNumber)lfirst_int(cell2);

        load_itup = btgetindextuple(srcIdxRelScan, dir, offset_itup);
        orderedTupleList = insert_ordered_index(orderedTupleList, tupdes, itup_key->scankeys, keysz, load_itup, offset_itup,
                                                srcIdxRelScan);
    }

    wstate.heap = NULL;
    wstate.index = dstIdxRel;
    wstate.inskey = itup_key;
    /*
     * We need to log index creation in WAL iff WAL archiving/streaming is
     * enabled UNLESS the index isn't WAL-logged anyway.
     */
    wstate.btws_use_wal = XLogIsNeeded() && RelationNeedsWAL(wstate.index);

    /* reserve the metapage */
    wstate.btws_pages_alloced = BTREE_METAPAGE + 1;
    wstate.btws_pages_written = 0;
    wstate.btws_zeropage = NULL; /* until needed */

    /* This loop handles advancing to the next array elements, if any */
    while (orderedTupleList != NULL) {
        // get the first element from orderedTupleList.
        ele = (BTOrderedIndexListElement *)linitial(orderedTupleList);
        if (ele == NULL) {
            orderedTupleList = list_delete_first(orderedTupleList);
        } else {
            srcIdxRelScan = ele->indexScanDesc;
            offset_itup = ele->heapModifiedOffset;
            load_itup = ele->itup;

            /* When we see first tuple, create first index page */
            if (state == NULL) {
                state = _bt_pagestate(&wstate, 0);
            }

            // add index tuple load_itup, remove it from orderedTupleList
            _bt_buildadd(&wstate, state, load_itup, 0);
            indextuples += 1;
            orderedTupleList = list_delete_first(orderedTupleList);
            pfree(ele);

            // load next index tuple
            load_itup = btgetindextuple(srcIdxRelScan, dir, offset_itup);
            // insert load index tuple into orderedTupleList
            orderedTupleList = insert_ordered_index(orderedTupleList, tupdes, itup_key->scankeys, keysz, load_itup,
                                                    offset_itup, srcIdxRelScan);
        }
    };

    /* Close down final pages and write the metapage */
    _bt_uppershutdown(&wstate, state);

    // clean up
    pfree(itup_key);

    /*
     * If the index is WAL-logged, we must fsync it down to disk before it's
     * safe to commit the transaction.	(For a non-WAL-logged index we don't
     * care since the index will be uninteresting after a crash anyway.)
     *
     * It's obvious that we must do this when not WAL-logging the build. It's
     * less obvious that we have to do it even if we did WAL-log the index
     * pages.  The reason is that since we're building outside shared buffers,
     * a CHECKPOINT occurring during the build has no way to flush the
     * previously written data to disk (indeed it won't know the index even
     * exists).  A crash later on would replay WAL from the checkpoint,
     * therefore it wouldn't replay our earlier WAL entries. If we do not
     * fsync those pages here, they might still not be on disk when the crash
     * occurs.
     */
    if (RelationNeedsWAL(wstate.index)) {
        RelationOpenSmgr(wstate.index);
        smgrimmedsync(wstate.index->rd_smgr, MAIN_FORKNUM);
    }

    /*
     * Return statistics
     */
    result = (IndexBuildResult *)palloc(sizeof(IndexBuildResult));

    result->heap_tuples = indextuples;
    result->index_tuples = indextuples;

    return result;
}

static IndexTuple btgetindextuple(IndexScanDesc scan, ScanDirection dir, BlockNumber heapTupleBlkOffset)
{
    while (true) {
        bool found = _bt_gettuple_internal(scan, dir);
        /* Reset kill flag immediately for safety */
        scan->kill_prior_tuple = false;
        /* If we're out of index entries, we're done */
        if (!found) {
            /* ... but first, release any held pin on a heap page */
            if (BufferIsValid(scan->xs_cbuf)) {
                ReleaseBuffer(scan->xs_cbuf);
                scan->xs_cbuf = InvalidBuffer;
            }
            return NULL;
        }
        if (!scan->xs_want_bucketid || scan->xs_cbi_scan->mergingBktId == scan->xs_cbi_scan->bucketid) {
            break;
        }
    }

    /* Return the index tuple we found. */
    if (heapTupleBlkOffset != 0) {
        IndexTuple itup = scan->xs_itup;
        BlockNumber dest_blkno = ItemPointerGetBlockNumber(&(itup->t_tid));

        dest_blkno += heapTupleBlkOffset;
        ItemPointerSetBlockNumber(&(itup->t_tid), dest_blkno);
    }
    return scan->xs_itup;
}

static BTVacuumPosting btree_vacuum_posting(BTVacState *vac_state, IndexTuple posting, OffsetNumber updated_offset,
                                            int *num_remaining, Oid part_oid, int2 block_id)
{
    int num_live = 0;
    int num_item = btree_tuple_get_nposting(posting);
    ItemPointer items = btree_tuple_get_posting(posting);
    BTVacuumPosting vacposting = NULL;

    for (int i = 0; i < num_item; i++) {
        if (!vac_state->callback(items + i, vac_state->callback_state, part_oid, block_id)) {
            num_live++;
        } else if (vacposting == NULL) {
            vacposting = (BTVacuumPosting)palloc(offsetof(BTVacuumPostingData, delete_tids) + num_item * sizeof(uint16));

            vacposting->itup = posting;
            vacposting->updated_offset = updated_offset;
            vacposting->num_deleted_tids = 0;
            vacposting->delete_tids[vacposting->num_deleted_tids++] = i;
        } else {
            /* Second or subsequent dead table TID */
            vacposting->delete_tids[vacposting->num_deleted_tids++] = i;
        }
    }

    *num_remaining = num_live;
    return vacposting;
}

/*
 * btestimateparallelscan -- estimate storage for BTParallelScanDescData
 */
void* Btbuildparallelscan(void)
{
    BTParallelScanDesc btPscan = (BTParallelScanDesc)palloc(sizeof(BTParallelScanDescData));
    return (void*)btPscan;
}
