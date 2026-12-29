/* -------------------------------------------------------------------------
 *
 * hio.h
 *	  openGauss heap access method input/output definitions.
 *
 *
 * Copyright (c) 2026 Huawei Technologies Co., Ltd.
 * openGauss-server is licensed under Mulan PSL v2.
 * You can use this software according to the terms and conditions of the Mulan PSL v2.
 * You may obtain a copy of Mulan PSL v2 at:
 *          http://license.coscl.org.cn/MulanPSL2
 * THIS SOFTWARE IS PROVIDED ON AN "AS IS" BASIS, WITHOUT WARRANTIES OF ANY KIND,
 * EITHER EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO NON-INFRINGEMENT,
 * MERCHANTABILITY OR FIT FOR A PARTICULAR PURPOSE.
 * See the Mulan PSL v2 for more details.
 * Portions Copyright (c) 1996-2012, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 *
 * src/include/access/hio.h
 *
 * -------------------------------------------------------------------------
 */
#ifndef HIO_H
#define HIO_H

#include "access/heapam.h"
#include "access/htup.h"
#include "utils/relcache.h"
#include "storage/buf/buf.h"
#include "storage/buf/bufmgr.h"

/*
 * state for bulk inserts --- private to heapam.c and hio.c
 *
 * If current_buf isn't InvalidBuffer, then we are holding an extra pin
 * on that buffer.
 *
 * "typedef struct BulkInsertStateData *BulkInsertState" is in heapam.h
 */
typedef struct BulkInsertStateData {
    BufferAccessStrategy strategy; /* our BULKWRITE strategy object */
    Buffer current_buf;            /* current insertion target page */
    /*
     * State for bulk extensions.
     *
     * next_free..last_free are further pages reserved for this bulk insert.
     * Pages added for other waiters are recorded in the FSM instead, so this
     * range must not cover them. The pages may already be in use by the time
     * we read them, so rechecks are needed.
     *
     * XXX: Eventually these should probably live in RelationData instead,
     * alongside targetblock.
     *
     * already_extended_by remembers the size of the most recent contended
     * extension. It may guide another contended extension, but must not make
     * later uncontended extensions allocate speculative pages.
     *
     * extended_rnode is the relation those block numbers belong to. One
     * BulkInsertState is reused across partitions, so the numbers must be
     * dropped when the relation changes.
     */
    BlockNumber next_free;
    BlockNumber last_free;
    uint32 already_extended_by;
    RelFileNode extended_rnode;
} BulkInsertStateData;

extern void RelationPutHeapTuple(Relation relation, Buffer buffer, HeapTuple tuple, TransactionId xid);
extern Buffer RelationGetBufferForTuple(Relation relation, Size len, Buffer otherBuffer, int options,
    BulkInsertState bistate, Buffer* vmbuffer, Buffer* vmbuffer_other, BlockNumber end_rel_block, int num_pages = 0);
extern Buffer RelationGetNewBufferForBulkInsert(Relation relation, Size len, Size dictSize, BulkInsertState bistate);
extern Buffer ReadBufferBI(Relation relation, BlockNumber targetBlock, ReadBufferMode mode, BulkInsertState bistate);
extern void RelationAddExtraBlocks(Relation relation, BulkInsertState bistate);

#endif /* HIO_H */
