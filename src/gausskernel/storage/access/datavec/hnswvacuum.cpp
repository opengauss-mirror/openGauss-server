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
 * This file contains code from different sources, governed by different open source licenses.
 *
 * 1. Code originating from the PostgreSQL project:
 *    - Portions Copyright (c) 1996-2023, PostgreSQL Global Development Group
 *    - This code is licensed under the PostgreSQL License.
 *    - Permission is granted to use, copy, modify, and distribute this software in source and binary forms,
 *      provided that the above copyright notice, this condition list, and the following disclaimer
 *      are retained in source distributions, and reproduced in documentation/material provided with
 *      binary distributions.
 *
 * 2. Modifications and new code by Huawei Technologies Co., Ltd.:
 *    - This code is licensed under the Mulan Permissive Software License, Version 2 (Mulan PSL v2).
 *    - Full license text available at: http://license.coscl.org.cn/MulanPSL2
 *
 * 3. General Disclaimer (as required by the PostgreSQL License):
 *    - THIS SOFTWARE IS PROVIDED BY THE COPYRIGHT HOLDERS AND CONTRIBUTORS "AS IS" AND ANY EXPRESS
 *      OR IMPLIED WARRANTIES, INCLUDING, BUT NOT LIMITED TO, THE IMPLIED WARRANTIES OF MERCHANTABILITY
 *      AND FITNESS FOR A PARTICULAR PURPOSE ARE DISCLAIMED. IN NO EVENT SHALL THE COPYRIGHT OWNER OR
 *      CONTRIBUTORS BE LIABLE FOR ANY DIRECT, INDIRECT, INCIDENTAL, SPECIAL, EXEMPLARY, OR CONSEQUENTIAL
 *      DAMAGES (INCLUDING, BUT NOT LIMITED TO, PROCUREMENT OF SUBSTITUTE GOODS OR SERVICES; LOSS OF USE,
 *      DATA, OR PROFITS; OR BUSINESS INTERRUPTION) HOWEVER CAUSED AND ON ANY THEORY OF LIABILITY, WHETHER
 *      IN CONTRACT, STRICT LIABILITY, OR TORT (INCLUDING NEGLIGENCE OR OTHERWISE) ARISING IN ANY WAY OUT
 *      OF THE USE OF THIS SOFTWARE, EVEN IF ADVISED OF THE POSSIBILITY OF SUCH DAMAGE.
 *
 * By using this file, you acknowledge that you must comply with all applicable terms of both the
 * PostgreSQL License and the Mulan PSL v2 for the respective code portions you utilize.
 * -------------------------------------------------------------------------
 *
 * hnswvacuum.cpp
 *
 * IDENTIFICATION
 *        src/gausskernel/storage/access/datavec/hnswvacuum.cpp
 *
 * -------------------------------------------------------------------------
 */
#include "postgres.h"

#include <cmath>

#include "access/generic_xlog.h"
#include "commands/vacuum.h"
#include "access/datavec/hnsw.h"
#include "access/datavec/hnsw_vector_storage.h"
#include "access/datavec/vector_storage.h"
#include "storage/buf/bufmgr.h"
#include "storage/lmgr.h"
#include "catalog/index.h"
#include "utils/memutils.h"

static const uint32 HNSW_DEAD_PAYLOADS_INITIAL_CAPACITY = 256;

static void HnswCheckGraphTraversalPage(Relation index, Page page, BlockNumber blkno)
{
    uint8 role = HnswPageGetRole(page);
    if (unlikely(role == HNSW_PAGE_ROLE_PAYLOAD)) {
        ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED),
            errmsg("hnsw graph traversal for relation \"%s\" reached payload page at block %u",
                   RelationGetRelationName(index), blkno)));
    }
    Assert(role == HNSW_PAGE_ROLE_GRAPH);
}

/*
 * Check if deleted list contains an index TID
 */
static bool DeletedContains(tidhash_hash *deleted, ItemPointer indextid)
{
    return tidhash_lookup(deleted, *indextid) != NULL;
}

/*
 * Remove deleted heap TIDs
 *
 * OK to remove for entry point, since always considered for searches and inserts
 */
static void RemoveHeapTids(HnswVacuumState *vacuumstate)
{
    BlockNumber blkno = vacuumstate->hnswHeadBlkno;
    HnswElement highestPoint = &vacuumstate->highestPoint;
    Relation index = vacuumstate->index;
    BufferAccessStrategy bas = vacuumstate->bas;
    HnswElement entryPoint = HnswGetEntryPoint(vacuumstate->index);
    IndexBulkDeleteResult *stats = vacuumstate->stats;

    /* Store separately since highestPoint.level is uint8 */
    int highestLevel = -1;

    /* Initialize highest point */
    highestPoint->blkno = InvalidBlockNumber;
    highestPoint->offno = InvalidOffsetNumber;

    while (BlockNumberIsValid(blkno)) {
        Buffer buf;
        Page page;
        GenericXLogState *state;
        OffsetNumber offno;
        OffsetNumber maxoffno;
        bool updated = false;

        vacuum_delay_point();

        buf = ReadBufferExtended(index, MAIN_FORKNUM, blkno, RBM_NORMAL, bas);
        LockBuffer(buf, BUFFER_LOCK_EXCLUSIVE);
        page = BufferGetPage(buf);
        HnswCheckGraphTraversalPage(index, page, blkno);
        state = GenericXLogStart(index);
        page = GenericXLogRegisterBuffer(state, buf, 0);
        maxoffno = PageGetMaxOffsetNumber(page);

        /* Iterate over nodes */
        for (offno = FirstOffsetNumber; offno <= maxoffno; offno = OffsetNumberNext(offno)) {
            HnswElementTuple etup = (HnswElementTuple)PageGetItem(page, PageGetItemId(page, offno));
            int idx = 0;
            bool itemUpdated = false;

            /* Skip neighbor tuples */
            if (!HnswIsElementTuple(etup))
                continue;

            if (ItemPointerIsValid(&etup->heaptids[0])) {
                for (int i = 0; i < HNSW_HEAPTIDS; i++) {
                    /* Stop at first unused */
                    if (!ItemPointerIsValid(&etup->heaptids[i]))
                        break;

                    if (vacuumstate->callback(&etup->heaptids[i], vacuumstate->callbackState, InvalidOid,
                                              InvalidBktId)) {
                        itemUpdated = true;
                        stats->tuples_removed++;
                    } else {
                        /* Move to front of list */
                        etup->heaptids[idx++] = etup->heaptids[i];
                        stats->num_index_tuples++;
                    }
                }

                if (itemUpdated) {
                    /* Mark rest as invalid */
                    for (int i = idx; i < HNSW_HEAPTIDS; i++)
                        ItemPointerSetInvalid(&etup->heaptids[i]);

                    updated = true;
                }
            }

            if (!ItemPointerIsValid(&etup->heaptids[0])) {
                ItemPointerData ip;
                bool found;

                /* Add to deleted list */
                ItemPointerSet(&ip, blkno, offno);

                tidhash_insert(vacuumstate->deleted, ip, &found);
                Assert(!found);
                if (HnswElementTupleHasVectorStorage(etup)) {
                    HnswElementTupleV2PayloadData *payloads = HnswElementTupleGetPayloads(etup);

                    if (ItemPointerIsValid(&payloads->raw.tid)) {
                        /* Retain the owner TID so recycle can clear it atomically. */
                        tidhash_insert(vacuumstate->deadPayloads, ip, &found);
                    }
                }
            } else if (etup->level > highestLevel &&
                       !(entryPoint != NULL && blkno == entryPoint->blkno && offno == entryPoint->offno)) {
                /* Keep track of highest non-entry point */
                highestPoint->blkno = blkno;
                highestPoint->offno = offno;
                highestPoint->level = etup->level;
                highestLevel = etup->level;
            }
        }

        blkno = HnswPageGetOpaque(page)->nextblkno;

        if (updated)
            GenericXLogFinish(state);
        else
            GenericXLogAbort(state);

        UnlockReleaseBuffer(buf);
    }
}

/*
 * Check for deleted neighbors
 */
static bool NeedsUpdated(HnswVacuumState *vacuumstate, HnswElement element)
{
    Relation index = vacuumstate->index;
    BufferAccessStrategy bas = vacuumstate->bas;
    Buffer buf;
    Page page;
    HnswNeighborTuple ntup;
    bool needsUpdated = false;

    buf = ReadBufferExtended(index, MAIN_FORKNUM, element->neighborPage, RBM_NORMAL, bas);
    LockBuffer(buf, BUFFER_LOCK_SHARE);
    page = BufferGetPage(buf);
    ntup = (HnswNeighborTuple)PageGetItem(page, PageGetItemId(page, element->neighborOffno));

    Assert(HnswIsNeighborTuple(ntup));

    /* Check neighbors */
    for (int i = 0; i < ntup->count; i++) {
        ItemPointer indextid = &ntup->indextids[i];

        if (!ItemPointerIsValid(indextid))
            continue;

        /* Check if in deleted list */
        if (DeletedContains(vacuumstate->deleted, indextid)) {
            needsUpdated = true;
            break;
        }
    }

    /* Also update if layer 0 is not full */
    /* This could indicate too many candidates being deleted during insert */
    if (!needsUpdated)
        needsUpdated = !ItemPointerIsValid(&ntup->indextids[ntup->count - 1]);

    UnlockReleaseBuffer(buf);

    return needsUpdated;
}

/*
 * Repair graph for a single element
 */
static void RepairGraphElement(HnswVacuumState *vacuumstate, HnswElement element, HnswElement entryPoint)
{
    Relation index = vacuumstate->index;
    Buffer buf;
    Page page;
    GenericXLogState *state;
    int m = vacuumstate->m;
    int efConstruction = vacuumstate->efConstruction;
    FmgrInfo *procinfo = vacuumstate->procinfo;
    Oid collation = vacuumstate->collation;
    BufferAccessStrategy bas = vacuumstate->bas;
    HnswNeighborTuple ntup = vacuumstate->ntup;
    Size ntupSize = vacuumstate->vectorPayloadStorage ?
        HnswNeighborTupleSizeV2(element->level, m) : HNSW_NEIGHBOR_TUPLE_SIZE(element->level, m);
    char *base = NULL;

    /* Skip if element is entry point */
    if (entryPoint != NULL && element->blkno == entryPoint->blkno && element->offno == entryPoint->offno) {
        return;
    }

    /* Init fields */
    HnswInitNeighbors(base, element, m, NULL);
    element->heaptidsLength = 0;

    /* Find neighbors for element, skipping itself */
    HnswFindElementNeighbors(base, element, entryPoint, index, procinfo, collation,
                             m, efConstruction, true, false, NULL, vacuumstate->enableRabitQ,
                             vacuumstate->rbqDiskParams, vacuumstate->enableLsg);
    /* Zero memory for each element */
    MemSet(ntup, 0, HNSW_TUPLE_ALLOC_SIZE);

    /* Update neighbor tuple */
    /* Do this before getting page to minimize locking */
    HnswSetNeighborTuple(base, ntup, element, m, vacuumstate->vectorPayloadStorage);

    /* Get neighbor page */
    buf = ReadBufferExtended(index, MAIN_FORKNUM, element->neighborPage, RBM_NORMAL, bas);
    LockBuffer(buf, BUFFER_LOCK_EXCLUSIVE);
    state = GenericXLogStart(index);
    page = GenericXLogRegisterBuffer(state, buf, 0);
    /* Overwrite tuple */
    if (!page_index_tuple_overwrite(page, element->neighborOffno, (Item)ntup, ntupSize))
        elog(ERROR, "failed to add index item to \"%s\"", RelationGetRelationName(index));

    /* Commit */
    GenericXLogFinish(state);
    UnlockReleaseBuffer(buf);

    /* Update neighbors */
    HnswUpdateNeighborsOnDisk(index, procinfo, collation, element, m, true, false,
                              vacuumstate->enableRabitQ, vacuumstate->rbqDiskParams, vacuumstate->enableLsg);
}

/*
 * Repair graph entry point
 */
static void RepairGraphEntryPoint(HnswVacuumState *vacuumstate)
{
    Relation index = vacuumstate->index;
    HnswElement highestPoint = &vacuumstate->highestPoint;
    HnswElement entryPoint;
    MemoryContext oldCtx = MemoryContextSwitchTo(vacuumstate->tmpCtx);

    if (!BlockNumberIsValid(highestPoint->blkno))
        highestPoint = NULL;

    /*
     * Repair graph for highest non-entry point. Highest point may be outdated
     * due to inserts that happen during and after RemoveHeapTids.
     */
    if (highestPoint != NULL) {
        /* Get a shared lock */
        LockPage(index, HNSW_UPDATE_LOCK, ShareLock);

        /* Load element */
        HnswLoadElement(highestPoint, NULL, NULL, index, vacuumstate->procinfo, vacuumstate->collation,
                        true, NULL, vacuumstate->enableRabitQ, NULL, vacuumstate->rbqDiskParams);

        /* Repair if needed */
        if (NeedsUpdated(vacuumstate, highestPoint))
            RepairGraphElement(vacuumstate, highestPoint, HnswGetEntryPoint(index));

        /* Release lock */
        UnlockPage(index, HNSW_UPDATE_LOCK, ShareLock);
    }

    /* Prevent concurrent inserts when possibly updating entry point */
    LockPage(index, HNSW_UPDATE_LOCK, ExclusiveLock);

    /* Get latest entry point */
    entryPoint = HnswGetEntryPoint(index);
    if (entryPoint != NULL) {
        ItemPointerData epData;

        ItemPointerSet(&epData, entryPoint->blkno, entryPoint->offno);

        if (DeletedContains(vacuumstate->deleted, &epData)) {
            /*
             * Replace the entry point with the highest point. If highest
             * point is outdated and empty, the entry point will be empty
             * until an element is repaired.
             */
            HnswUpdateMetaPage(index, HNSW_UPDATE_ENTRY_ALWAYS, highestPoint, InvalidBlockNumber, MAIN_FORKNUM, false);
        } else {
            /*
             * Repair the entry point with the highest point. If highest point
             * is outdated, this can remove connections at higher levels in
             * the graph until they are repaired, but this should be fine.
             */
            HnswLoadElement(entryPoint, NULL, NULL, index, vacuumstate->procinfo, vacuumstate->collation,
                            true, NULL, vacuumstate->enableRabitQ, NULL, vacuumstate->rbqDiskParams);

            if (NeedsUpdated(vacuumstate, entryPoint)) {
                /* Reset neighbors from previous update */
                if (highestPoint != NULL)
                    HnswPtrStore((char *)NULL, highestPoint->neighbors, (HnswNeighborArrayPtr *)NULL);

                RepairGraphElement(vacuumstate, entryPoint, highestPoint);
            }
        }
    }

    /* Release lock */
    UnlockPage(index, HNSW_UPDATE_LOCK, ExclusiveLock);

    /* Reset memory context */
    MemoryContextSwitchTo(oldCtx);
    MemoryContextReset(vacuumstate->tmpCtx);
}

/*
 * Repair graph for all elements
 */
static void RepairGraph(HnswVacuumState *vacuumstate)
{
    Relation index = vacuumstate->index;
    BufferAccessStrategy bas = vacuumstate->bas;
    BlockNumber blkno = vacuumstate->hnswHeadBlkno;

    /*
     * Wait for inserts to complete. Inserts before this point may have
     * neighbors about to be deleted. Inserts after this point will not.
     */
    LockPage(index, HNSW_UPDATE_LOCK, ExclusiveLock);
    UnlockPage(index, HNSW_UPDATE_LOCK, ExclusiveLock);

    /* Repair entry point first */
    RepairGraphEntryPoint(vacuumstate);

    while (BlockNumberIsValid(blkno)) {
        Buffer buf;
        Page page;
        OffsetNumber offno;
        OffsetNumber maxoffno;
        List *elements = NIL;
        ListCell *lc2;
        MemoryContext oldCtx;

        vacuum_delay_point();

        oldCtx = MemoryContextSwitchTo(vacuumstate->tmpCtx);

        buf = ReadBufferExtended(index, MAIN_FORKNUM, blkno, RBM_NORMAL, bas);
        LockBuffer(buf, BUFFER_LOCK_SHARE);
        page = BufferGetPage(buf);
        HnswCheckGraphTraversalPage(index, page, blkno);
        maxoffno = PageGetMaxOffsetNumber(page);

        /*
         * Only collect live (blkno, offno) while the graph page is locked.
         * V2 tuples store a payload tid overlay in etup->data, not an inline
         * vector; HnswLoadElementFromTuple would datumCopy that overlay and
         * TRAP on an unknown varlena tag. Pin the payload after dropping the
         * graph buffer (payload-then-graph is the insert lock order; LoadElement
         * releases the graph buffer before pin).
         */
        for (offno = FirstOffsetNumber; offno <= maxoffno; offno = OffsetNumberNext(offno)) {
            HnswElementTuple etup = (HnswElementTuple)PageGetItem(page, PageGetItemId(page, offno));
            HnswElement element;

            /* Skip neighbor tuples */
            if (!HnswIsElementTuple(etup))
                continue;

            /* Skip updating neighbors if being deleted */
            if (!ItemPointerIsValid(&etup->heaptids[0]))
                continue;

            element = HnswInitElementFromBlock(blkno, offno);
            elements = lappend(elements, element);
        }

        blkno = HnswPageGetOpaque(page)->nextblkno;

        UnlockReleaseBuffer(buf);

        /* Update neighbor pages */
        foreach (lc2, elements) {
            HnswElement element = (HnswElement)lfirst(lc2);
            HnswElement entryPoint;
            LOCKMODE lockmode = ShareLock;

            if (!HnswLoadElement(element, NULL, NULL, index, vacuumstate->procinfo, vacuumstate->collation,
                                 true, NULL, vacuumstate->enableRabitQ, NULL, vacuumstate->rbqDiskParams)) {
                continue;
            }

            /* Check if any neighbors point to deleted values */
            if (!NeedsUpdated(vacuumstate, element))
                continue;

            /* Get a shared lock */
            LockPage(index, HNSW_UPDATE_LOCK, lockmode);

            /* Refresh entry point for each element */
            entryPoint = HnswGetEntryPoint(index);
            /* Prevent concurrent inserts when likely updating entry point */
            if (entryPoint == NULL || element->level > entryPoint->level) {
                /* Release shared lock */
                UnlockPage(index, HNSW_UPDATE_LOCK, lockmode);

                /* Get exclusive lock */
                lockmode = ExclusiveLock;
                LockPage(index, HNSW_UPDATE_LOCK, lockmode);

                /* Get latest entry point after lock is acquired */
                entryPoint = HnswGetEntryPoint(index);
            }

            /* Repair connections */
            RepairGraphElement(vacuumstate, element, entryPoint);

            /*
             * Update metapage if needed. Should only happen if entry point
             * was replaced and highest point was outdated.
             */
            if (entryPoint == NULL || element->level > entryPoint->level)
                HnswUpdateMetaPage(index, HNSW_UPDATE_ENTRY_GREATER, element, InvalidBlockNumber, MAIN_FORKNUM, false);

            /* Release lock */
            UnlockPage(index, HNSW_UPDATE_LOCK, lockmode);
        }

        /* Reset memory context */
        MemoryContextSwitchTo(oldCtx);
        MemoryContextReset(vacuumstate->tmpCtx);
    }
}

/*
 * Mark items as deleted
 */
static void MarkDeleted(HnswVacuumState *vacuumstate)
{
    BlockNumber blkno = vacuumstate->hnswHeadBlkno;
    BlockNumber insertPage = InvalidBlockNumber;
    Relation index = vacuumstate->index;
    BufferAccessStrategy bas = vacuumstate->bas;

    /*
     * Wait for index scans to complete. Scans before this point may contain
     * tuples about to be deleted. Scans after this point will not, since the
     * graph has been repaired.
     */
    LockPage(index, HNSW_SCAN_LOCK, ExclusiveLock);
    UnlockPage(index, HNSW_SCAN_LOCK, ExclusiveLock);

    while (BlockNumberIsValid(blkno)) {
        Buffer buf;
        Page page;
        GenericXLogState *state;
        OffsetNumber offno;
        OffsetNumber maxoffno;

        vacuum_delay_point();

        buf = ReadBufferExtended(index, MAIN_FORKNUM, blkno, RBM_NORMAL, bas);

        /*
         * ambulkdelete cannot delete entries from pages that are pinned by
         * other backends
         *
         * https://www.postgresql.org/docs/current/index-locking.html
         */
        LockBufferForCleanup(buf);

        page = BufferGetPage(buf);
        HnswCheckGraphTraversalPage(index, page, blkno);
        state = GenericXLogStart(index);
        page = GenericXLogRegisterBuffer(state, buf, 0);
        maxoffno = PageGetMaxOffsetNumber(page);

        /* Update element and neighbors together */
        for (offno = FirstOffsetNumber; offno <= maxoffno; offno = OffsetNumberNext(offno)) {
            HnswElementTuple etup = (HnswElementTuple)PageGetItem(page, PageGetItemId(page, offno));
            HnswNeighborTuple ntup;
            Buffer nbuf;
            Page npage;
            BlockNumber neighborPage;
            OffsetNumber neighborOffno;

            /* Skip neighbor tuples */
            if (!HnswIsElementTuple(etup))
                continue;

            /* Skip deleted tuples */
            if (etup->deleted) {
                /* Set to first free page */
                if (!BlockNumberIsValid(insertPage))
                    insertPage = blkno;

                continue;
            }

            /* Skip live tuples */
            if (ItemPointerIsValid(&etup->heaptids[0]))
                continue;

            /* Get neighbor page */
            neighborPage = ItemPointerGetBlockNumber(&etup->neighbortid);
            neighborOffno = ItemPointerGetOffsetNumber(&etup->neighbortid);

            if (neighborPage == blkno) {
                nbuf = buf;
                npage = page;
            } else {
                nbuf = ReadBufferExtended(index, MAIN_FORKNUM, neighborPage, RBM_NORMAL, bas);
                LockBuffer(nbuf, BUFFER_LOCK_EXCLUSIVE);
                npage = GenericXLogRegisterBuffer(state, nbuf, 0);
            }

            ntup = (HnswNeighborTuple)PageGetItem(npage, PageGetItemId(npage, neighborOffno));

            /* Overwrite element */
            etup->deleted = 1;
            /* Keep external references until VecPayloadRecycle commits their removal. */
            if (!HnswElementTupleIsVectorStorage(etup)) {
                if (vacuumstate->enableRabitQ) {
                    MemSet(&etup->data, 0, vacuumstate->rbqcodesSize);
                } else {
                    MemSet(&etup->data, 0, VARSIZE_ANY(&etup->data));
                }
            }

            /* Overwrite neighbors */
            for (int i = 0; i < ntup->count; i++)
                ItemPointerSetInvalid(&ntup->indextids[i]);
            if (HnswIsNeighborTupleV2(ntup)) {
                for (int i = 0; i < ntup->count; i++)
                    ItemPointerSetInvalid(&ntup->indextids[ntup->count + i]);
            }

            /* Increment version */
            /* This is used to avoid incorrect reads for iterative scans */
            /* Reserve some bits for future use */
            etup->version++;
            if (etup->version > HNSW_ELEMENT_TUPLE_MAX_VERSION)
                etup->version = HNSW_ELEMENT_TUPLE_MIN_VERSION;
            ntup->version = etup->version;

            /*
             * We modified the tuples in place, no need to call
             * page_index_tuple_overwrite
             */

            /* Commit */
            GenericXLogFinish(state);
            if (nbuf != buf)
                UnlockReleaseBuffer(nbuf);

            /* Set to first free page */
            if (!BlockNumberIsValid(insertPage))
                insertPage = blkno;

            /* Prepare new xlog */
            state = GenericXLogStart(index);
            page = GenericXLogRegisterBuffer(state, buf, 0);
        }

        blkno = HnswPageGetOpaque(page)->nextblkno;

        GenericXLogAbort(state);
        UnlockReleaseBuffer(buf);
    }

    /* Update insert page last, after everything has been marked as deleted */
    HnswUpdateMetaPage(index, 0, NULL, insertPage, MAIN_FORKNUM, false);
}

/*
 * Payload pages are marked dead only after the graph lock is dropped, so insert
 * (payload then graph) cannot deadlock with vacuum (graph then payload).
 */
static void MarkPayloadsDead(HnswVacuumState *vacuumstate)
{
    Relation index = vacuumstate->index;
    tidhash_iterator iter;
    TidHashEntry *entry;

    if (vacuumstate->deadPayloads == NULL || !vacuumstate->vectorPayloadStorage) {
        return;
    }

    tidhash_start_iterate(vacuumstate->deadPayloads, &iter);
    while ((entry = tidhash_iterate(vacuumstate->deadPayloads, &iter)) != NULL) {
        VecPayloadRecycle(index, MAIN_FORKNUM, &entry->tid);
    }
}

/*
 * Initialize the vacuum state
 */
static void InitVacuumRbqState(HnswVacuumState *vacuumstate, IndexVacuumInfo *info, RabitQConfig *rbqConfig, int dim)
{
    if (!vacuumstate->enableRabitQ) {
        vacuumstate->rbqDiskParams = NULL;
        return;
    }

    if (info->heaprel == NULL) {
        ereport(ERROR, (errmsg("HNSW RabitQ bulkdelete need heap relation.")));
    }

    RabitqInsertOnDiskParams *params = (RabitqInsertOnDiskParams *)palloc(sizeof(RabitqInsertOnDiskParams));
    params->heap = info->heaprel;
    params->normprocinfo = HnswOptionalProcInfo(vacuumstate->index, HNSW_NORM_PROC);
    params->collation = vacuumstate->collation;
    params->funcType = GetFunctionType(vacuumstate->procinfo, params->normprocinfo);
    params->heapTuple = (HeapTupleData *)heaptup_alloc(BLCKSZ);
    params->indexInfo = BuildIndexInfo(vacuumstate->index);
    params->vtrans = rbqConfig->vtrans;
    vacuumstate->rbqDiskParams = params;
    vacuumstate->rbqcodesSize = rbqCodeSize(dim, rbqConfig->reType == SQ8);

    if (rbqConfig->sq != NULL) {
        pfree(rbqConfig->sq);
    }
    pfree(rbqConfig);
}

static void InitVacuumState(HnswVacuumState *vacuumstate, IndexVacuumInfo *info, IndexBulkDeleteResult *stats,
                            IndexBulkDeleteCallback callback, void *callbackState)
{
    Relation index = info->index;
    float *centroid;
    int dim = TupleDescAttr(index->rd_att, 0)->atttypmod;

    if (stats == NULL)
        stats = (IndexBulkDeleteResult *)palloc0(sizeof(IndexBulkDeleteResult));

    vacuumstate->index = index;
    vacuumstate->stats = stats;
    vacuumstate->callback = callback;
    vacuumstate->callbackState = callbackState;
    vacuumstate->vectorPayloadLen = 0;
    vacuumstate->vectorPayloadStorage =
        HnswRelationHasVectorPayloadStorage(index, NULL, &vacuumstate->vectorPayloadLen);
    vacuumstate->efConstruction = HnswGetEfConstruction(index);
    vacuumstate->bas = GetAccessStrategy(BAS_BULKREAD);
    vacuumstate->procinfo = index_getprocinfo(index, 1, HNSW_DISTANCE_PROC);
    vacuumstate->collation = index->rd_indcollation[0];
    vacuumstate->enableLsg = HnswGetEnableLsg(index);
    vacuumstate->ntup = (HnswNeighborTuple)palloc0(HNSW_TUPLE_ALLOC_SIZE);
    vacuumstate->tmpCtx =
        AllocSetContextCreate(CurrentMemoryContext, "Hnsw vacuum temporary context", ALLOCSET_DEFAULT_SIZES);

    /* Get m from metapage */
    HnswGetMetaPageInfo(index, &vacuumstate->m, NULL);

    RabitQConfig *rbqConfig = InitRbqConfigOnDisk(index, &vacuumstate->enableRabitQ, &centroid, dim);
    InitVacuumRbqState(vacuumstate, info, rbqConfig, dim);

    vacuumstate->hnswHeadBlkno = HnswGetGraphHeadBlkno(index);

    /* Create hash table */
    vacuumstate->deleted = tidhash_create(CurrentMemoryContext, 256, NULL);
    vacuumstate->deadPayloads = tidhash_create(CurrentMemoryContext, HNSW_DEAD_PAYLOADS_INITIAL_CAPACITY, NULL);
}

/*
 * Free resources
 */
static void FreeVacuumState(HnswVacuumState *vacuumstate)
{
    tidhash_destroy(vacuumstate->deleted);
    if (vacuumstate->deadPayloads != NULL) {
        tidhash_destroy(vacuumstate->deadPayloads);
    }
    FreeAccessStrategy(vacuumstate->bas);
    pfree(vacuumstate->ntup);
    if (vacuumstate->enableRabitQ) {
        pfree(vacuumstate->rbqDiskParams->heapTuple);
        pfree(vacuumstate->rbqDiskParams->indexInfo);
        pfree(vacuumstate->rbqDiskParams->vtrans);
        pfree(vacuumstate->rbqDiskParams);
    }
    MemoryContextDelete(vacuumstate->tmpCtx);
}

/*
 * Bulk delete tuples from the index
 */
IndexBulkDeleteResult *hnswbulkdelete_internal(IndexVacuumInfo *info, IndexBulkDeleteResult *stats,
                                               IndexBulkDeleteCallback callback, void *callbackState)
{
    HnswVacuumState vacuumstate;

    InitVacuumState(&vacuumstate, info, stats, callback, callbackState);

    /* Pass 1: Remove heap TIDs */
    RemoveHeapTids(&vacuumstate);

    /* Pass 2: Repair graph */
    RepairGraph(&vacuumstate);

    /* Pass 3: Mark as deleted */
    MarkDeleted(&vacuumstate);

    /* Pass 4: payload DEAD + VBP invalidate, without holding a graph buffer */
    MarkPayloadsDead(&vacuumstate);

    FreeVacuumState(&vacuumstate);

    return vacuumstate.stats;
}

/*
 * Clean up after a VACUUM operation
 */
IndexBulkDeleteResult *hnswvacuumcleanup_internal(IndexVacuumInfo *info, IndexBulkDeleteResult *stats)
{
    if (info->analyze_only)
        return stats;

    /*
     * stats is NULL if ambulkdelete was not called. Cleanup-only VACUUM does
     * not mutate graph or payload state.
     */
    if (stats == NULL)
        return NULL;

    stats->num_pages = RelationGetNumberOfBlocks(info->index);

    return stats;
}
