/* -------------------------------------------------------------------------
 *
 * knl_undorequest.h
 * access interfaces for the async rollback hash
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
 *
 * IDENTIFICATION
 * opengauss_server/src/include/access/ustore/knl_undorequest.h
 * -------------------------------------------------------------------------
 */


#ifndef KNL_UNDOREQUEST_H
#define KNL_UNDOREQUEST_H

#include "access/ustore/undo/knl_uundotype.h"
#include "access/ustore/knl_uundovec.h"
#include "utils/rel.h"

/* Maximum size of the cache of undo records in a single rollback, 64M. */
const uint64 MAX_UNDO_APPLY_SIZE = 64 * 1024 * 1024;

typedef struct RollbackRequestsHashKey {
    TransactionId xid;
    UndoRecPtr startUndoPtr;
} RollbackRequestsHashKey;

typedef struct RollbackRequestsHashEntry {
    TransactionId xid;
    UndoRecPtr startUndoPtr;
    UndoRecPtr endUndoPtr;
    Oid dbid;
    UndoSlotPtr slotPtr;
    bool launched;
} RollbackRequestsHashEntry;

typedef struct UndoRecInfo {
    int index;       /* Index of the element to make qsort stable. */
    UndoRecPtr urp;  /* undo recptr (undo record location). */
    UndoRecord *uur; /* actual undo record. */
} UndoRecInfo;

typedef struct UndoRelationData {
    Relation rel;
    Partition partition;
    Relation relation; /* dummy relation if rel is partitioned, otherwise same as rel */
    bool isPartitioned;
} UndoRelationData;

typedef enum RollbackReturnType {
    ROLLBACK_OK         = 0,
    ROLLBACK_ERR        = -1,
    ROLLBACK_OK_NOEXIST = -2
} RollbackReturnType;

typedef enum RollBackTypeForAlterTable {
    ROLLBACK_OP_FOR_MOVE_TBLSPC = 0,
    ROLLBACK_OP_FOR_MERGE_PARTITION = 1,
    ROLLBACK_OP_FOR_EXCHANGE_PARTITION = 2
} RollBackTypeForAlterTable;

typedef struct PartitionToastInfo {
    Oid srcPartTupleOid;
    Oid destPartTupleOid;
    Oid srcToastRelOid;
    Oid destToastRelOid;
    TupleDesc tupDesc;
    HTAB *chunkIdHashTable;
} PartitionToastInfo;

Size AsyncRollbackRequestsHashSize(void);
Size AsyncRollbackHashShmemSize(void);
void AsyncRollbackHashShmemInit(void);

RollbackRequestsHashEntry *GetNextRollbackRequest();
bool IsRollbackRequestHashFull();
bool AddRollbackRequest(TransactionId xid, UndoRecPtr fromAddr, UndoRecPtr toAddr, Oid dbid, UndoSlotPtr slotPtr);
bool RemoveRollbackRequest(TransactionId xid, UndoRecPtr startAddr, ThreadId pid);
void ReportFailedRollbackRequest(TransactionId xid, UndoRecPtr fromAddr, UndoRecPtr toAddr, Oid dbid);
bool VerifyAndDoUndoActions(TransactionId fullXid, UndoRecPtr fromUrecptr, UndoRecPtr toUrecptr,
    bool isTopTxn, bool isVerify, bool is_async_rollback);
void ExecuteUndoActions(TransactionId fullXid, UndoRecPtr fromUrecptr, UndoRecPtr toUrecptr, UndoSlotPtr slotPtr,
bool nopartial, UndoPersistence plevel, bool is_async_rollback, undo::TransactionSlot *slot, bool need_check_rollback);
void ExecuteUndoActionsPage(UndoRecPtr urp, Relation relation, Buffer buf, TransactionId xid);
int UHeapUndoActions(URecVector *urecvector, int startIdx, int endIdx, TransactionId xid, Oid reloid, Oid partitionoid,
    BlockNumber blkno, bool isFullChain, int preRetCode, Oid *preReloid, Oid *prePartitionoid, bool is_sync_rollback);
void ExecuteUndoForInsert(Relation rel, Buffer buffer, OffsetNumber off, TransactionId xid);
void ExecuteUndoForInsertRecovery(Buffer buffer, OffsetNumber off, TransactionId xid, bool relhasindex, int *tdid);

bool UHeapUndoActionsOpenRelation(Oid reloid, Oid partitionoid, UndoRelationData *relationData);
void UHeapUndoActionsCloseRelation(UndoRelationData *relationData);
bool UHeapUndoActionsFindRelidByRelfilenode(RelFileNode *relfilenode, Oid *reloid, Oid *partitionoid);
bool ExecuteUndoActionsForPartition(Relation src, SMgrRelation dest, ForkNumber forkNum, BlockNumber srcBlkno,
    BlockNumber destBlkno, RollBackTypeForAlterTable opType, PartitionToastInfo *toastInfo = NULL);
int GetUndoApplySize();
int UBTreePCRRollback(URecVector *urecvec, int startIdx, int endIdx, TransactionId xid, Oid reloid, Oid partitionoid,
    BlockNumber blkno, bool isFullChain, int preRetCode, Oid *preReloid, Oid *prePartitionoid, bool is_sync_rollback);
#endif
