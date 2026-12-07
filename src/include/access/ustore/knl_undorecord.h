/* -------------------------------------------------------------------------
 *
 * knl_undorecord.h
 * the xact access interfaces of inplace update engine.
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
 * opengauss_server/src/include/access/ustore/knl_undorecord.h
 * -------------------------------------------------------------------------
 */

#ifndef KNL_UNDORECORD_H
#define KNL_UNDORECORD_H

#include "access/ustore/knl_utype.h"

typedef struct UndoRecordData {
    RmgrId rmid;
    uint16 size;
    UndoRecordAddress prev;
    uint8 data[FLEXIBLE_ARRAY_MEMBER];
} UndoRecordData;

typedef UndoRecordData *UndoRecord;

#endif
