/* -------------------------------------------------------------------------
 *
 * knl_uundoapi.h
 * c++ code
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
 * src/include/access/ustore/undo/knl_uundoapi.h
 *
 * -------------------------------------------------------------------------
 */

#ifndef __KNL_UUNDOAPI_H__
#define __KNL_UUNDOAPI_H__

#include "c.h"
#include "access/ustore/undo/knl_uundotxn.h"
#include "access/ustore/undo/knl_uundotype.h"
#include "access/ustore/undo/knl_uundoxlog.h"
#include "access/ustore/undo/knl_uundozone.h"

namespace undo {
bool CheckNeedSwitch(UndoPersistence upersistence);

void RollbackIfUndoExceeds(TransactionId xid, uint64 size);

UndoRecPtr AllocateUndoSpace(TransactionId xid, UndoPersistence upersistence, uint64 size,
    bool needSwitch, XlogUndoMeta *xlundometa);

void UndoRecycleMain();

bool IsSkipInsertUndo(UndoRecPtr urp);
bool IsSkipInsertSlot(UndoSlotPtr urp);

/* Check undo record valid.. */
UndoRecordState CheckUndoRecordValid(UndoRecPtr urp, bool checkForceRecycle, TransactionId *lastXid);

void CheckPointUndoSystemMeta(XLogRecPtr checkPointRedo);

void RecoveryUndoSystemMeta();

void AllocateUndoZone(TransactionId cur_xid);

void UpdateRollbackFinish(UndoSlotPtr slotPtr);
void RedoRollbackFinish(UndoSlotPtr slotPtr, XLogRecPtr lsn);

void UndoLogInit();
void OnUndoExit(int code, Datum arg);

UndoRecPtr AdvanceUndoPtr(UndoRecPtr undoPtr, uint64 size);

void PrepareUndoMeta(XlogUndoMeta *meta, UndoPersistence upersistence, 
    UndoRecPtr lastRecord, UndoRecPtr lastRecordSize);
void FinishUndoMeta(UndoPersistence upersistence);
void UpdateTransactionSlot(TransactionId xid, XlogUndoMeta *meta, UndoRecPtr startUndoPtr,
    UndoPersistence upersistence);
void SetUndoMetaLSN(XLogRecPtr lsn);
void RedoUndoMeta(XLogReaderState *record, XlogUndoMeta *meta, UndoRecPtr startUndoPtr, 
    UndoRecPtr lastRecord, uint32 lastRecordSize);
void ReleaseSlotBuffer();
void InitUndoCountThreshold();
void RebuildUndoZoneBitmap();
UndoRecPtr GetPrevUrp(UndoRecPtr currUrp);
void InitUndoZoneLock();
void ResetUndoZoneLock();
} // namespace undo

extern void GetUndoFileDirectory(char *path, int len, UndoPersistence upersistence);
bool CheckUndoMetaBuf(char *undoMeta);
#endif // __KNL_UUNDOAPI_H__
