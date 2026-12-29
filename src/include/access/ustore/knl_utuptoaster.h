/* -------------------------------------------------------------------------
 *
 * knl_utuptoaster.h
 * the access interfaces of ustore tuple toaster.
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
 * src/include/access/ustore/knl_utuptoaster.h
 * -------------------------------------------------------------------------
 */

#ifndef KNL_TUPTOASTER_H
#define KNL_TUPTOASTER_H

#include "access/ustore/knl_utuple.h"

#define EXTERN_UHEAP_TUPLES_PER_PAGE (4)
#define UTOAST_TUPLES_PER_PAGE (4)

/*
 * Find the maximum size of a tuple if there are to be N utuples per page.
 */
#define UHeapMaximumBytesPerTuple(tuplesPerPage)                                                                 \
    MAXALIGN_DOWN((BLCKSZ - MAXALIGN(SizeOfUHeapPageHeaderData + (UHEAP_DEFAULT_TOAST_TD_COUNT * sizeof(TD)) + \
        UHEAP_SPECIAL_SIZE + (tuplesPerPage) * sizeof(ItemIdData))) /                                            \
        (tuplesPerPage))

#define UTOAST_TUPLE_THRESHOLD UHeapMaximumBytesPerTuple(UTOAST_TUPLES_PER_PAGE)

#define UTOAST_TUPLE_TARGET UTOAST_TUPLE_THRESHOLD

#define EXTERN_UHEAP_TUPLE_MAX_SIZE UHeapMaximumBytesPerTuple(EXTERN_UHEAP_TUPLES_PER_PAGE)

#define UTOAST_MAX_CHUNK_SIZE                                                                                   \
    (EXTERN_UHEAP_TUPLE_MAX_SIZE - MAXALIGN(offsetof(UHeapDiskTupleData, data)) - sizeof(Oid) - sizeof(int32) - \
        VARHDRSZ)

#define CHUNK_ID_ATTR 2
#define CHUNK_DATA_ATTR 3

#define ATTR_FIRST 1
#define ATTR_SECOND 2
#define ATTR_THIRD 3

void UHeapToastDelete(Relation relation, UHeapTuple utuple);
UHeapTuple UHeapToastInsertOrUpdate(Relation relation, UHeapTuple newtup, UHeapTuple oldtup, int options);
extern struct varlena *UHeapInternalToastFetchDatum(struct varatt_external toastPointer, Relation toastrel,
    Relation toastidx);
extern struct varlena *UHeapInternalToastFetchDatumSlice(struct varatt_external toast_pointer, Relation toastrel,
    Relation toastidx, int64 sliceoffset, int32 length);
#endif
