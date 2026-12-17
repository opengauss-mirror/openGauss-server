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

/* Native physical storage checks shared only inside pgstattuple. */
#ifndef PGSTATTUPLE_OPENGAUSS_H
#define PGSTATTUPLE_OPENGAUSS_H
#include "access/heapam.h"
#include "catalog/pg_class.h"
#include "utils/rel.h"
#include "utils/rel_gs.h"

/* Bounded byte operations retain zero-length no-op semantics. */
template <typename Destination>
static inline void PgstattupleSetMemory(Destination* destination, int value, Size bytes)
{
    if (bytes == 0) {
        return;
    }
    errno_t rc = memset_s(destination, bytes, value, bytes);
    securec_check(rc, "", "");
}

typedef struct pgstattuple_type {
    uint64 tableLen;
    uint64 tupleCount;
    uint64 tupleLen;
    uint64 deadTupleCount;
    uint64 deadTupleLen;
    uint64 freeSpace;
} pgstattuple_type;

static inline void pgstat_check_storage(Relation rel)
{
    if (RelationIsPartitioned(rel) || RelationIsColStore(rel) || RelationIsSegmentTable(rel) ||
        RELATION_OWN_BUCKET(rel)) {
        ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
                        errmsg("pgstattuple requires a non-partitioned, non-bucket, non-segment row relation")));
    }
}

/* Inspect UStore data pages; undo history and auxiliary forks are excluded. */
extern void pgstat_ustore(Relation rel, bool vacuumSemantics, pgstattuple_type* stat);
#endif
