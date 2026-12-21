/*
 * Copyright (c) Huawei Technologies Co., Ltd.
 * openGauss is licensed under Mulan PSL v2.
 * http://license.coscl.org.cn/MulanPSL2
 */
#include "postgres.h"
#include "knl/knl_variable.h"

#include "access/datavec/bm25_aux_index.h"
#include "access/genam.h"
#include "access/heapam.h"
#include "access/nbtree.h"
#include "access/reloptions.h"
#include "access/xact.h"
#include "catalog/dependency.h"
#include "catalog/index.h"
#include "catalog/indexing.h"
#include "catalog/pg_am.h"
#include "catalog/pg_class.h"
#include "catalog/pg_depend.h"
#include "catalog/pg_index.h"
#include "catalog/pg_namespace.h"
#include "catalog/pg_opclass.h"
#include "catalog/pg_type.h"
#include "commands/tablecmds.h"
#include "miscadmin.h"
#include "nodes/makefuncs.h"
#include "storage/lmgr.h"
#include "utils/array.h"
#include "utils/builtins.h"
#include "utils/fmgroids.h"
#include "utils/inval.h"
#include "utils/knl_localsysdbcache.h"
#include "utils/lsyscache.h"
#include "utils/syscache.h"

namespace {

/* SQL index creation cannot manufacture the ownership dependency. */
static THR_LOCAL Oid creatingOwner = InvalidOid;
static THR_LOCAL int creatingRole = 0;

/*
 * A parent relation lock protects the ownership mapping from independent DDL.
 * Cache validated mappings or a confirmed absence, using relation identities.
 * A bounded POD cache needs no cross-session memory-context ownership; relcache
 * invalidation also clears entries created by a subsequently aborted command.
 */
struct AuxiliaryCacheEntry {
    Oid database;
    Oid owner;
    RelFileNode ownerNode;
    int role;
    Oid auxiliary;
};

static const unsigned int AUXILIARY_CACHE_SIZE = 64;
static THR_LOCAL AuxiliaryCacheEntry auxiliaryCache[AUXILIARY_CACHE_SIZE];
static THR_LOCAL unsigned int auxiliaryCacheNext = 0;

static void InvalidateAuxiliaryCache(Datum argument, Oid relation)
{
    (void)argument;
    for (unsigned int i = 0; i < AUXILIARY_CACHE_SIZE; ++i) {
        AuxiliaryCacheEntry& entry = auxiliaryCache[i];
        if (!OidIsValid(relation) || entry.owner == relation || entry.auxiliary == relation) {
            entry.owner = InvalidOid;
        }
    }
}

static void EnsureAuxiliaryCacheCallback()
{
    knl_u_inval_context* context = GetInvalCxt();
    for (int i = 0; i < context->relcache_callback_count; ++i) {
        if (context->relcache_callback_list[i].function == InvalidateAuxiliaryCache) {
            return;
        }
    }
    InvalidateAuxiliaryCache((Datum)0, InvalidOid);
    CacheRegisterThreadRelcacheCallback(InvalidateAuxiliaryCache, (Datum)0);
}

static AuxiliaryCacheEntry* FindCachedAuxiliary(Relation owner, Bm25AuxIndexRole role)
{
    for (unsigned int i = 0; i < AUXILIARY_CACHE_SIZE; ++i) {
        AuxiliaryCacheEntry& entry = auxiliaryCache[i];
        if (OidIsValid(entry.owner) && entry.database == u_sess->proc_cxt.MyDatabaseId &&
            entry.owner == RelationGetRelid(owner) && entry.role == (int)role &&
            RelFileNodeEquals(entry.ownerNode, owner->rd_node)) {
            return &entry;
        }
    }
    return NULL;
}

static void CacheAuxiliary(Relation owner, Bm25AuxIndexRole role, Oid auxiliary)
{
    AuxiliaryCacheEntry& entry = auxiliaryCache[auxiliaryCacheNext++ % AUXILIARY_CACHE_SIZE];
    entry.database = u_sess->proc_cxt.MyDatabaseId;
    entry.owner = RelationGetRelid(owner);
    entry.ownerNode = owner->rd_node;
    entry.role = (int)role;
    entry.auxiliary = auxiliary;
}

static void InvalidAuxiliary(Relation relation)
{
    ereport(ERROR, (errcode(ERRCODE_INDEX_CORRUPTED),
        errmsg("invalid BM25 auxiliary index \"%s\"", RelationGetRelationName(relation))));
}

static bool ReadMarker(Relation relation, Oid* owner, Bm25AuxIndexRole* role)
{
    if (relation->rd_rel->relkind != RELKIND_INDEX || relation->rd_rel->relam != BTREE_AM_OID ||
        relation->rd_options == NULL) {
        return false;
    }
    if (VARSIZE(relation->rd_options) < sizeof(Bm25AuxBtreeOptions)) {
        return false;
    }
    const Bm25AuxBtreeOptions* options = (const Bm25AuxBtreeOptions*)relation->rd_options;
    if (options->bm25AuxOwner == 0 && options->bm25AuxRole == 0) {
        return false;
    }
    if (options->bm25AuxRole == 1) {
        ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
            errmsg("the document-wide BM25 auxiliary V1 format is not supported by this binary"),
            errhint("Use a new index built by this binary; keep the previous experimental data with its original binary.")));
    }
    if (options->bm25AuxOwner <= 0 || options->bm25AuxOwner > INT64CONST(4294967295) ||
        options->bm25AuxRole != BM25_AUX_POSITION_V2) {
        InvalidAuxiliary(relation);
    }
    *owner = (Oid)options->bm25AuxOwner;
    *role = (Bm25AuxIndexRole)options->bm25AuxRole;
    return true;
}

static bool OwnerMatchesHeap(Oid owner, Oid heap)
{
    HeapTuple classTuple = SearchSysCache1(RELOID, ObjectIdGetDatum(owner));
    if (!HeapTupleIsValid(classTuple)) {
        return false;
    }
    const Form_pg_class ownerClass = (Form_pg_class)GETSTRUCT(classTuple);
    const bool bm25 = ownerClass->relkind == RELKIND_INDEX && ownerClass->relam == BM25_AM_OID;
    ReleaseSysCache(classTuple);
    if (!bm25) {
        return false;
    }
    HeapTuple indexTuple = SearchSysCache1(INDEXRELID, ObjectIdGetDatum(owner));
    if (!HeapTupleIsValid(indexTuple)) {
        return false;
    }
    const bool matches = ((Form_pg_index)GETSTRUCT(indexTuple))->indrelid == heap;
    ReleaseSysCache(indexTuple);
    return matches;
}

static bool HasOwnershipDependency(Oid auxiliary, Oid owner)
{
    Relation dependencies = heap_open(DependRelationId, AccessShareLock);
    ScanKeyData keys[2];
    ScanKeyInit(&keys[0], Anum_pg_depend_classid, BTEqualStrategyNumber, F_OIDEQ,
        ObjectIdGetDatum(RelationRelationId));
    ScanKeyInit(&keys[1], Anum_pg_depend_objid, BTEqualStrategyNumber, F_OIDEQ,
        ObjectIdGetDatum(auxiliary));
    SysScanDesc scan = systable_beginscan(dependencies, DependDependerIndexId, true, NULL, 2, keys);
    bool found = false;
    HeapTuple tuple;
    while (HeapTupleIsValid(tuple = systable_getnext(scan))) {
        const Form_pg_depend dependency = (Form_pg_depend)GETSTRUCT(tuple);
        if (dependency->objsubid == 0 && dependency->refclassid == RelationRelationId &&
            dependency->refobjid == owner && dependency->refobjsubid == 0 &&
            dependency->deptype == DEPENDENCY_INTERNAL) {
            found = true;
            break;
        }
    }
    systable_endscan(scan);
    heap_close(dependencies, AccessShareLock);
    return found;
}

static void CheckOwner(Relation heap, Relation owner)
{
    if (owner->rd_rel->relkind != RELKIND_INDEX || owner->rd_rel->relam != BM25_AM_OID ||
        owner->rd_index == NULL || owner->rd_index->indrelid != RelationGetRelid(heap) ||
        !RelationIsPermanent(heap) || !RelationIsRelation(heap) || !RelationIsRowFormat(heap) ||
        !RelationIsAstoreFormat(heap) || RelationIsPartitioned(heap) || RelationIsPartition(heap) ||
        RelationIsBucket(heap) || RELATION_HAS_BUCKET(heap) || RelationIsSegmentTable(heap)) {
        ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
            errmsg("a BM25 auxiliary index requires its owning BM25 index and original permanent Astore heap")));
    }
}

static void CheckDescriptor(Relation auxiliary)
{
    const TupleDesc descriptor = RelationGetDescr(auxiliary);
    if (auxiliary->rd_index == NULL || auxiliary->rd_index->indnatts != 4 ||
        IndexRelationGetNumberOfKeyAttributes(auxiliary) != 3 || descriptor->natts != 4 ||
        descriptor->attrs[0].atttypid != INT8OID || descriptor->attrs[1].atttypid != BYTEAOID ||
        descriptor->attrs[2].atttypid != INT8OID || descriptor->attrs[3].atttypid != BYTEAOID ||
        auxiliary->rd_index->indisunique) {
        InvalidAuxiliary(auxiliary);
    }
}

static void InitializeEmpty(Relation heap, Relation auxiliary)
{
    /* The normal native bulk loader writes the MAIN metapage and logs/fsyncs it. */
    UtilityDesc memory;
    errno_t rc = memset_s(&memory, sizeof(memory), 0, sizeof(memory));
    securec_check(rc, "", "");
    BTSpool* spool = _bt_spoolinit(heap, auxiliary, false, false, &memory);
    _bt_leafbuild(spool, NULL);
    _bt_spooldestroy(spool);
    index_update_stats(auxiliary, false, false, InvalidOid, InvalidOid, 0.0);
}

} // namespace

bool Bm25IsAuxIndex(Relation relation, Oid* owner, Bm25AuxIndexRole* role)
{
    Oid recordedOwner;
    Bm25AuxIndexRole recordedRole;
    if (!ReadMarker(relation, &recordedOwner, &recordedRole)) {
        return false;
    }
    CheckDescriptor(relation);
    if (recordedOwner == RelationGetRelid(relation) ||
        !OwnerMatchesHeap(recordedOwner, relation->rd_index->indrelid) ||
        !HasOwnershipDependency(RelationGetRelid(relation), recordedOwner)) {
        InvalidAuxiliary(relation);
    }
    if (owner != NULL) {
        *owner = recordedOwner;
    }
    if (role != NULL) {
        *role = recordedRole;
    }
    return true;
}

void Bm25AuxIndexCatalogCreated(Relation heap, Relation auxiliary, Datum reloptions)
{
    if (auxiliary->rd_rel->relam != BTREE_AM_OID) {
        return;
    }
    /* A freshly heap_created index has not parsed rd_options yet. */
    bytea* parsed = default_reloptions(reloptions, false, RELOPT_KIND_BTREE);
    if (parsed == NULL) {
        return;
    }
    const Bm25AuxBtreeOptions* options = (const Bm25AuxBtreeOptions*)parsed;
    const int64 ownerValue = options->bm25AuxOwner;
    const int roleValue = options->bm25AuxRole;
    pfree(parsed);
    if (ownerValue == 0 && roleValue == 0) {
        return;
    }
    if (ownerValue <= 0 || ownerValue > INT64CONST(4294967295) || roleValue != BM25_AUX_POSITION_V2) {
        InvalidAuxiliary(auxiliary);
    }
    const Oid owner = (Oid)ownerValue;
    const Bm25AuxIndexRole role = (Bm25AuxIndexRole)roleValue;
    if (owner != creatingOwner || (int)role != creatingRole ||
        !OwnerMatchesHeap(owner, RelationGetRelid(heap))) {
        ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
            errmsg("BM25 auxiliary index options are reserved for internal index creation")));
    }
    ObjectAddress child;
    ObjectAddress parent;
    child.classId = parent.classId = RelationRelationId;
    child.objectId = RelationGetRelid(auxiliary);
    parent.objectId = owner;
    child.objectSubId = parent.objectSubId = 0;
    recordDependencyOn(&child, &parent, DEPENDENCY_INTERNAL);
    InvalidateAuxiliaryCache((Datum)0, owner);
    CacheInvalidateRelcacheByRelid(owner);
}

Oid Bm25FindAuxIndex(Relation owner, Bm25AuxIndexRole role, bool missingOk)
{
    if (owner->rd_rel->relkind != RELKIND_INDEX || owner->rd_rel->relam != BM25_AM_OID ||
        role != BM25_AUX_POSITION_V2) {
        ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE), errmsg("invalid BM25 auxiliary index owner or role")));
    }
    /* Registration is idempotent and must follow thread-pool session changes. */
    EnsureAuxiliaryCacheCallback();
    const AuxiliaryCacheEntry* cached = FindCachedAuxiliary(owner, role);
    if (cached != NULL) {
        if (!OidIsValid(cached->auxiliary) && !missingOk) {
            ereport(ERROR, (errcode(ERRCODE_INDEX_CORRUPTED),
                errmsg("BM25 index \"%s\" is missing its auxiliary index", RelationGetRelationName(owner))));
        }
        return cached->auxiliary;
    }
    Relation dependencies = heap_open(DependRelationId, AccessShareLock);
    ScanKeyData keys[2];
    ScanKeyInit(&keys[0], Anum_pg_depend_refclassid, BTEqualStrategyNumber, F_OIDEQ,
        ObjectIdGetDatum(RelationRelationId));
    ScanKeyInit(&keys[1], Anum_pg_depend_refobjid, BTEqualStrategyNumber, F_OIDEQ,
        ObjectIdGetDatum(RelationGetRelid(owner)));
    SysScanDesc scan = systable_beginscan(dependencies, DependReferenceIndexId, true, NULL, 2, keys);
    Oid result = InvalidOid;
    HeapTuple tuple;
    while (HeapTupleIsValid(tuple = systable_getnext(scan))) {
        const Form_pg_depend dependency = (Form_pg_depend)GETSTRUCT(tuple);
        if (dependency->classid != RelationRelationId || dependency->objsubid != 0 ||
            dependency->refobjsubid != 0 || dependency->deptype != DEPENDENCY_INTERNAL) {
            continue;
        }
        const Oid candidate = dependency->objid;
        if (get_rel_relkind(candidate) != RELKIND_INDEX) {
            continue;
        }
        Relation auxiliary = index_open(candidate, AccessShareLock);
        Oid recordedOwner;
        Bm25AuxIndexRole recordedRole;
        const bool matches = Bm25IsAuxIndex(auxiliary, &recordedOwner, &recordedRole) &&
            recordedOwner == RelationGetRelid(owner) && recordedRole == role;
        index_close(auxiliary, AccessShareLock);
        if (matches) {
            if (OidIsValid(result)) {
                ereport(ERROR, (errcode(ERRCODE_INDEX_CORRUPTED),
                    errmsg("BM25 index \"%s\" has duplicate auxiliary index roles", RelationGetRelationName(owner))));
            }
            result = candidate;
        }
    }
    systable_endscan(scan);
    heap_close(dependencies, AccessShareLock);
    if (!OidIsValid(result) && !missingOk) {
        ereport(ERROR, (errcode(ERRCODE_INDEX_CORRUPTED),
            errmsg("BM25 index \"%s\" is missing its auxiliary index", RelationGetRelationName(owner))));
    }
    // Cache the inline case too, so inserts need no repeat pg_depend scan.
    CacheAuxiliary(owner, role, result);
    return result;
}

Oid Bm25CreateAuxIndex(Relation heap, Relation owner, Bm25AuxIndexRole role, bool initializeStorage)
{
    CheckOwner(heap, owner);
    if (role != BM25_AUX_POSITION_V2 || OidIsValid(creatingOwner) ||
        OidIsValid(Bm25FindAuxIndex(owner, role, true))) {
        ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
            errmsg("BM25 auxiliary index already exists or its creation state is invalid")));
    }
    const char* name = psprintf("pg_bm25_aux_%u_p2", RelationGetRelid(owner));
    if (OidIsValid(get_relname_relid(name, RelationGetNamespace(heap)))) {
        ereport(ERROR, (errcode(ERRCODE_DUPLICATE_TABLE),
            errmsg("relation \"%s\" already exists", name)));
    }
    List* expressions = list_make4(makeNullConst(INT8OID, -1, InvalidOid),
        makeNullConst(BYTEAOID, -1, InvalidOid), makeNullConst(INT8OID, -1, InvalidOid),
        makeNullConst(BYTEAOID, -1, InvalidOid));
    IndexInfo* info = makeIndexInfo(4, expressions, NIL, NIL, false, true, false);
    info->ii_NumIndexKeyAttrs = 3;
    Oid collations[3] = {InvalidOid, InvalidOid, InvalidOid};
    /* bytea_ops has no fixed pg_opclass OID; resolve the native catalog entry. */
    const Oid byteaClass = GetSysCacheOid3(CLAAMNAMENSP, ObjectIdGetDatum(BTREE_AM_OID),
        CStringGetDatum("bytea_ops"), ObjectIdGetDatum(PG_CATALOG_NAMESPACE));
    if (!OidIsValid(byteaClass)) {
        ereport(ERROR, (errcode(ERRCODE_UNDEFINED_OBJECT), errmsg("native bytea btree operator class is missing")));
    }
    Oid classes[3] = {INT8_BTREE_OPS_OID, byteaClass, INT8_BTREE_OPS_OID};
    int16 options[3] = {0, 0, 0};
    Datum optionValues[3] = {
        CStringGetTextDatum(psprintf("bm25_aux_owner=%u", RelationGetRelid(owner))),
        CStringGetTextDatum(psprintf("bm25_aux_role=%d", (int)role)),
        CStringGetTextDatum("deduplication=off")
    };
    Datum reloptions = PointerGetDatum(construct_array(optionValues, 3, TEXTOID, -1, false, 'i'));
    IndexCreateExtraArgs extra;
    SetIndexCreateExtraArgs(&extra, InvalidOid, false, false);
    volatile Oid indexId = InvalidOid;
    creatingOwner = RelationGetRelid(owner);
    creatingRole = (int)role;
    PG_TRY();
    {
        indexId = index_create(heap, name, InvalidOid, InvalidOid, info,
            list_make4((void*)"heap_key", (void*)"term_key", (void*)"part_no", (void*)"payload"),
            BTREE_AM_OID, owner->rd_rel->reltablespace, collations, classes, options, reloptions,
            false, false, false, false, true, true, false, &extra);
        creatingOwner = InvalidOid;
        creatingRole = 0;
    }
    PG_CATCH();
    {
        creatingOwner = InvalidOid;
        creatingRole = 0;
        PG_RE_THROW();
    }
    PG_END_TRY();
    Relation auxiliary = index_open((Oid)indexId, AccessExclusiveLock);
    if (!Bm25IsAuxIndex(auxiliary)) {
        InvalidAuxiliary(auxiliary);
    }
    if (initializeStorage) {
        InitializeEmpty(heap, auxiliary);
    }
    index_close(auxiliary, NoLock);
    return (Oid)indexId;
}

Relation Bm25OpenAuxIndex(Relation heap, Relation owner, Bm25AuxIndexRole role, LOCKMODE lockmode, bool missingOk)
{
    CheckOwner(heap, owner);
    const Oid indexId = Bm25FindAuxIndex(owner, role, missingOk);
    if (!OidIsValid(indexId)) {
        return NULL;
    }
    Relation auxiliary = index_open(indexId, lockmode);
    Oid recordedOwner;
    Bm25AuxIndexRole recordedRole;
    /* index_open can process invalidations; do not trust an evicted mapping. */
    const AuxiliaryCacheEntry* cached = FindCachedAuxiliary(owner, role);
    const bool mapped = cached != NULL && cached->auxiliary == indexId;
    const bool valid = mapped ? ReadMarker(auxiliary, &recordedOwner, &recordedRole) :
        Bm25IsAuxIndex(auxiliary, &recordedOwner, &recordedRole);
    CheckDescriptor(auxiliary);
    if (!valid ||
        recordedOwner != RelationGetRelid(owner) || recordedRole != role ||
        auxiliary->rd_index->indrelid != RelationGetRelid(heap)) {
        InvalidAuxiliary(auxiliary);
    }
    if (!mapped) {
        CacheAuxiliary(owner, role, indexId);
    }
    return auxiliary;
}

void Bm25ResetAuxIndex(Relation auxiliary, bool initializeStorage)
{
    if (!Bm25IsAuxIndex(auxiliary)) {
        InvalidAuxiliary(auxiliary);
    }
    LockRelation(auxiliary, AccessExclusiveLock);
    CheckTableNotInUse(auxiliary, "REINDEX BM25 AUXILIARY INDEX");
    Relation heap = heap_open(auxiliary->rd_index->indrelid, NoLock);
    RelationSetNewRelfilenode(auxiliary, InvalidTransactionId, InvalidMultiXactId);
    CommandCounterIncrement();
    if (initializeStorage) {
        InitializeEmpty(heap, auxiliary);
    }
    heap_close(heap, NoLock);
}
