/* -------------------------------------------------------------------------
 *
 * knl_uhio.h
 * the I/O interfaces of inplace update engine.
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
 * src/include/access/ustore/knl_uhio.h
 * -------------------------------------------------------------------------
 */

#ifndef KNL_UIO_H
#define KNL_UIO_H

#include "access/hio.h"

/* "options" flag bits for heap_insert */
#define UHEAP_INSERT_SKIP_WAL HEAP_INSERT_SKIP_WAL
#define UHEAP_INSERT_SKIP_FSM HEAP_INSERT_SKIP_FSM
#define UHEAP_INSERT_FROZEN HEAP_INSERT_FROZEN
#define UHEAP_INSERT_EXTEND 0x0020

#define GET_BUF_FOR_UTUPLE_LOOP_LIMIT 2

extern BlockNumber RelationPruneOptional(Relation relation, Size requiredSize);
extern BlockNumber RelationPruneBlockAndReturn(Relation relation, BlockNumber start_block,
    BlockNumber max_blocks_to_scan, Size required_size, BlockNumber *next_block);

extern Buffer RelationGetBufferForUTuple(Relation relation, Size len, Buffer otherBuffer, int options,
    BulkInsertState bistate);

#endif
