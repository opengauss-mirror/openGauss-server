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
 * storage_gtt.h
 *      prototypes for functions in backend/catalog/storage_gtt.c
 *
 * Portions Copyright (c) 1996-2012, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 * Portions Copyright (c) 2010-2012 Postgres-XC Development Group
 *
 * src/include/catalog/storage_gtt.h
 *
 * -------------------------------------------------------------------------
 */
#ifndef STORAGE_GTT_H
#define STORAGE_GTT_H

#include "access/htup.h"
#include "storage/buf/block.h"
#include "storage/smgr/relfilenode.h"
#include "nodes/execnodes.h"
#include "utils/relcache.h"

extern Size active_gtt_shared_hash_size(void);
extern void active_gtt_shared_hash_init(void);
extern void remember_gtt_storage_info(const RelFileNode rnode, Relation rel);
extern void forget_gtt_storage_info(Oid relid, const RelFileNode relfilenode, bool isCommit);
extern bool is_other_backend_use_gtt(Oid relid);
extern bool gtt_storage_attached(Oid relid);
extern Bitmapset *copy_active_gtt_bitmap(Oid relid);
extern void up_gtt_att_statistic(
    Oid reloid, int attnum, int natts, TupleDesc tupleDescriptor, Datum* values, bool* isnull);
extern HeapTuple get_gtt_att_statistic(Oid reloid, int attnum);
extern void release_gtt_statistic_cache(HeapTuple tup);
extern void up_gtt_relstats(const Relation relation,
                            BlockNumber numPages,
                            double numTuples,
                            BlockNumber numAllVisiblePages,
                            TransactionId relfrozenxid);
extern bool get_gtt_relstats(
    Oid relid, BlockNumber* relpages, double* reltuples, BlockNumber* relallvisible, TransactionId* relfrozenxid);
extern void init_gtt_storage(CmdType operation, ResultRelInfo *resultRelInfo);
extern Oid gtt_fetch_current_relfilenode(Oid relid);
extern void gtt_switch_rel_relfilenode(Oid rel1, Oid relfilenode1, Oid rel2, Oid relfilenode2, bool footprint,
                                       TransactionId frozenXid);
extern void gtt_create_storage_files(Oid relid);
extern void remove_gtt_att_statistic(Oid reloid, int attnum);
extern void CheckGttTableInUse(Relation rel);
#endif  /* STORAGE_GTT_H */
