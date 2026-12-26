/*
 * Copyright (c) Huawei Technologies Co., Ltd.
 * openGauss is licensed under Mulan PSL v2.
 * http://license.coscl.org.cn/MulanPSL2
 */
#ifndef BM25_AUX_INDEX_H
#define BM25_AUX_INDEX_H

#include "postgres.h"
#include "storage/lock/lock.h"
#include "utils/rel.h"
#include "utils/relcache.h"

/*
 * Persistent roles, independent of the auxiliary relation's SQL name.
 * V2 keys are (heap_key int8, term_key bytea, part_no int8), INCLUDE payload.
 * The position codec validates full terms when their bounded binary keys collide.
 */
enum Bm25AuxIndexRole {
    /* Role 1 is reserved for the incompatible document-wide experimental format. */
    BM25_AUX_POSITION_V2 = 2
};

/*
 * Only native btree options use this extension. Keep the StdRdOptions prefix
 * and its layout unchanged for every existing table and access method.
 */
struct Bm25AuxBtreeOptions {
    StdRdOptions standard;
    int64 bm25AuxOwner;
    int bm25AuxRole;
};

bool Bm25IsAuxIndex(Relation relation, Oid* owner = NULL, Bm25AuxIndexRole* role = NULL);
Oid Bm25FindAuxIndex(Relation owner, Bm25AuxIndexRole role, bool missingOk = false);
/* False leaves MAIN empty for a subsequent native bulk build by the caller. */
Oid Bm25CreateAuxIndex(Relation heap, Relation owner, Bm25AuxIndexRole role, bool initializeStorage = true);
Relation Bm25OpenAuxIndex(Relation heap, Relation owner, Bm25AuxIndexRole role,
    LOCKMODE lockmode, bool missingOk = false);

/* Caller holds AccessExclusiveLock; the new empty storage is transactional. */
void Bm25ResetAuxIndex(Relation auxiliary, bool initializeStorage = true);

/* index_create calls this before publishing its first command counter. */
void Bm25AuxIndexCatalogCreated(Relation heap, Relation auxiliary, Datum reloptions);

#endif /* BM25_AUX_INDEX_H */
