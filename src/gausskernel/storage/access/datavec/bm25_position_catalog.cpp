/*
 * Copyright (c) Huawei Technologies Co., Ltd.
 * openGauss is licensed under Mulan PSL v2.
 * http://license.coscl.org.cn/MulanPSL2
 */

#include <algorithm>
#include <array>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <limits>
#include <map>
#include <memory>
#include <mutex>
#include <new>
#include <stdexcept>
#include <sys/stat.h>
#include <utility>
#include <unistd.h>

#include "access/datavec/bm25.h"
#include "access/datavec/bm25_position_am.h"
#include "access/datavec/bm25_position_catalog.h"
#include "access/datavec/bm25_position_document.h"
#include "access/genam.h"
#include "access/heapam.h"
#include "access/nbtree.h"
#include "access/tableam.h"
#include "access/transam.h"
#include "access/xact.h"
#include "access/xlog.h"
#include "catalog/index.h"
#include "catalog/heap.h"
#include "catalog/indexing.h"
#include "catalog/pg_am.h"
#include "catalog/pg_authid.h"
#include "catalog/pg_namespace.h"
#include "catalog/pg_partition_fn.h"
#include "catalog/pg_type.h"
#include "commands/sequence.h"
#include "fmgr.h"
#include "knl/knl_thread.h"
#include "knl/knl_variable.h"
#include "mb/pg_wchar.h"
#include "miscadmin.h"
#include "pgxc/pgxc.h"
#include "storage/lmgr.h"
#include "storage/smgr/fd.h"
#include "utils/acl.h"
#include "utils/catcache.h"
#include "utils/fmgroids.h"
#include "utils/inval.h"
#include "utils/lsyscache.h"
#include "utils/memutils.h"
#include "utils/partitionmap.h"
#include "utils/sec_rls_utils.h"
#include "utils/snapmgr.h"
#include "utils/syscache.h"
#include "utils/timestamp.h"

namespace bm25_position {
namespace {

constexpr const char* ANALYZER_TABLE = "pg_bm25_position_analyzer";
constexpr const char* BINDING_TABLE = "pg_bm25_position_binding";
constexpr const char* INDEX_TABLE = "pg_bm25_position_index";
constexpr const char* STATS_TABLE = "pg_bm25_position_stats";
constexpr const char* STATS_TERM_TABLE = "pg_bm25_position_stats_term";
constexpr const char* VERSION_SEQUENCE = "pg_bm25_position_version_seq";
constexpr const char* ANALYZER_KEY = "pg_bm25_position_analyzer_pkey";
constexpr const char* BINDING_KEY = "pg_bm25_position_binding_pkey";
constexpr const char* INDEX_KEY = "pg_bm25_position_index_pkey";
constexpr const char* STATS_COLUMN_KEY = "pg_bm25_position_stats_column_index";
constexpr const char* STATS_TERM_KEY = "pg_bm25_position_stats_term_lookup_index";
constexpr std::size_t RESOURCE_LIMIT = 32 * 1024 * 1024;
constexpr const char* RESOURCE_NAMES[] = {"dictionary", "hmm", "user_dictionary", "idf", "stop_words"};
constexpr const char* DEFAULT_RESOURCE_FILES[] = {
    "jieba.dict.utf8", "hmm_model.utf8", "user.dict.utf8", "idf.utf8", "stop_words.utf8"
};
constexpr Oid ANALYZER_TYPES[] = {INT8OID, INT4OID, BOOLOID, BOOLOID, BYTEAOID, BYTEAOID, BYTEAOID, BYTEAOID, BYTEAOID};
constexpr Oid BINDING_TYPES[] = {OIDOID, INT2OID, INT8OID};
constexpr Oid INDEX_TYPES[] = {OIDOID, OIDOID, INT2OID, INT8OID};
constexpr Oid STATS_TYPES[] = {INT8OID, OIDOID, INT2OID, INT8OID, INT8OID, INT8OID, BOOLOID, TIMESTAMPTZOID};
constexpr Oid STATS_TERM_TYPES[] = {INT8OID, BYTEAOID, INT8OID, INT8OID};

struct AnalyzerCacheKey {
    Oid catalog;
    RelFileNode node;
    std::int64_t version;
    BlockNumber block;
    OffsetNumber offset;
    TransactionId xmin;

    bool operator==(const AnalyzerCacheKey& other) const
    {
        return catalog == other.catalog && RelFileNodeEquals(node, other.node) && version == other.version &&
            block == other.block && offset == other.offset && xmin == other.xmin;
    }
};

using AnalyzerRef = std::shared_ptr<JiebaPositionAnalyzer>;

struct AnalyzerCacheEntry {
    AnalyzerCacheKey key;
    AnalyzerRef analyzer;
};

// Materializing a Jieba trie for each tuple is expensive. Bound the number of
// cached versions; statement/index work contexts keep evicted analyzers alive.
std::array<AnalyzerCacheEntry, 4> analyzerCache;
std::mutex analyzerCacheLock;
std::size_t nextAnalyzerCacheEntry = 0;

AnalyzerRef FindCachedAnalyzer(const AnalyzerCacheKey& key)
{
    std::lock_guard<std::mutex> lock(analyzerCacheLock);
    for (const auto& entry : analyzerCache) {
        if (entry.analyzer && entry.key == key) {
            return entry.analyzer;
        }
    }
    return {};
}

void RememberAnalyzer(const AnalyzerCacheKey& key, AnalyzerRef& analyzer)
{
    AnalyzerRef displaced;
    {
        std::lock_guard<std::mutex> lock(analyzerCacheLock);
        for (const auto& entry : analyzerCache) {
            if (entry.analyzer && entry.key == key) {
                // Another backend published while we parsed. Use its instance.
                displaced = std::move(analyzer);
                analyzer = entry.analyzer;
                return;
            }
        }
        auto& entry = analyzerCache[nextAnalyzerCacheEntry];
        displaced = std::move(entry.analyzer);
        entry.key = key;
        entry.analyzer = analyzer;
        nextAnalyzerCacheEntry = (nextAnalyzerCacheEntry + 1) % analyzerCache.size();
    }
}

template <typename T>
struct ContextObject {
    MemoryContextCallback callback;
    T value;
};

template <typename T>
void DeleteContextObject(std::shared_ptr<void> handle)
{
    auto* node = static_cast<ContextObject<T>*>(handle.get());
    node->~ContextObject<T>();
}

template <typename T>
T& NewContextObject(MemoryContext context)
{
    void* storage = MemoryContextAlloc(context, sizeof(ContextObject<T>));
    ContextObject<T>* node = nullptr;
    try {
        node = new (storage) ContextObject<T>{};
    } catch (const std::bad_alloc&) {
        ereport(ERROR, (errcode(ERRCODE_OUT_OF_MEMORY), errmsg("out of memory allocating positional BM25 state")));
    }
    node->callback.func = DeleteContextObject<T>;
    // Aliasing an empty shared pointer needs no separate control-block allocation.
    node->callback.arg = std::shared_ptr<void>(std::shared_ptr<void>(), node);
    MemoryContextRegisterResetCallback(context, &node->callback);
    return node->value;
}

void AllocateFrequencies(CorpusStats& result, std::size_t count)
{
    try {
        result.documentFrequencies.resize(count);
    } catch (const std::bad_alloc&) {
        ereport(ERROR, (errcode(ERRCODE_OUT_OF_MEMORY), errmsg("out of memory allocating positional BM25 frequencies")));
    }
}

void CheckSnapshot(Snapshot snapshot)
{
    if (snapshot == nullptr || !IsMVCCSnapshot(snapshot)) {
        ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
            errmsg("positional BM25 requires an MVCC snapshot")));
    }
}

void CheckMetadataSnapshot(Snapshot snapshot)
{
    if (snapshot != SnapshotSelf) {
        CheckSnapshot(snapshot);
    }
}

bool IsTextColumn(Relation relation, AttrNumber attr)
{
    TupleDesc desc = RelationGetDescr(relation);
    return attr > 0 && attr <= desc->natts && !TupleDescAttr(desc, attr - 1)->attisdropped &&
        TupleDescAttr(desc, attr - 1)->atttypid == TEXTOID;
}

template <std::size_t N>
Relation OpenCatalog(const char* name, const Oid (&types)[N], LOCKMODE lock = AccessShareLock)
{
    Oid oid = get_relname_relid(name, PG_CATALOG_NAMESPACE);
    if (!OidIsValid(oid)) {
        return nullptr;
    }
    Relation relation = heap_open(oid, lock);
    TupleDesc desc = RelationGetDescr(relation);
    bool valid = relation->rd_rel->relnamespace == PG_CATALOG_NAMESPACE &&
        relation->rd_rel->relowner == BOOTSTRAP_SUPERUSERID && relation->rd_rel->relkind == RELKIND_RELATION &&
        relation->rd_rel->relpersistence == RELPERSISTENCE_PERMANENT && !RelationIsUstoreFormat(relation) &&
        !RelationIsColStore(relation) && !RelationIsPartitioned(relation) &&
        desc->natts == static_cast<int>(N);
    for (std::size_t i = 0; valid && i < N; ++i) {
        valid = !TupleDescAttr(desc, i)->attisdropped && TupleDescAttr(desc, i)->atttypid == types[i];
    }
    if (!valid) {
        ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED), errmsg("invalid positional BM25 catalog \"%s\"", name)));
    }
    return relation;
}

template <std::size_t N>
Relation OpenCatalogForWrite(const char* name, const Oid (&types)[N])
{
    Relation relation = OpenCatalog(name, types, RowExclusiveLock);
    if (relation == nullptr) {
        ereport(ERROR, (errcode(ERRCODE_UNDEFINED_TABLE), errmsg("positional BM25 catalog \"%s\" is missing", name)));
    }
    return relation;
}

void CheckAdmin()
{
    if (!superuser() || InSecurityRestrictedOperation()) {
        ereport(ERROR, (errcode(ERRCODE_INSUFFICIENT_PRIVILEGE),
            errmsg("must be system administrator to manage positional BM25 metadata")));
    }
    if (u_sess->attr.attr_common.XactReadOnly || RecoveryInProgress()) {
        ereport(ERROR, (errcode(ERRCODE_READ_ONLY_SQL_TRANSACTION),
            errmsg("cannot manage positional BM25 metadata in a read-only transaction")));
    }
}

std::int64_t NextVersion()
{
    const Oid oid = get_relname_relid(VERSION_SEQUENCE, PG_CATALOG_NAMESPACE);
    if (!OidIsValid(oid)) {
        ereport(ERROR, (errcode(ERRCODE_UNDEFINED_TABLE), errmsg("positional BM25 version sequence is missing")));
    }
    Relation sequence = relation_open(oid, AccessShareLock);
    if (sequence->rd_rel->relnamespace != PG_CATALOG_NAMESPACE ||
        sequence->rd_rel->relowner != BOOTSTRAP_SUPERUSERID || !RELKIND_IS_SEQUENCE(sequence->rd_rel->relkind) ||
        sequence->rd_rel->relpersistence != RELPERSISTENCE_PERMANENT) {
        ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED), errmsg("invalid positional BM25 version sequence")));
    }
    const auto value = nextval_internal(oid, false, false);
    relation_close(sequence, NoLock);
    if (value <= 0 || value > std::numeric_limits<std::int64_t>::max()) {
        ereport(ERROR, (errcode(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE), errmsg("positional BM25 version exhausted")));
    }
    return static_cast<std::int64_t>(value);
}

template <std::size_t N>
void InsertTuple(Relation relation, Datum (&values)[N], CatalogIndexState indexes = nullptr)
{
    bool nulls[N] = {};
    HeapTuple tuple = heap_form_tuple(RelationGetDescr(relation), values, nulls);
    if (indexes == nullptr) {
        CatalogTupleInsert(relation, tuple);
    } else {
        simple_heap_insert(relation, tuple);
        CatalogIndexInsert(indexes, tuple);
    }
    heap_freetuple(tuple);
}

SysScanDesc BeginCatalogScan(Relation catalog, const char* indexName, Snapshot snapshot, int count, ScanKey keys)
{
    Oid index = get_relname_relid(indexName, PG_CATALOG_NAMESPACE);
    // These indexes are owned and installed with the catalog. A missing index
    // can be handled by a keyed heap scan during an upgrade or repair.
    bool useIndex = OidIsValid(index) && IndexGetRelation(index, true) == RelationGetRelid(catalog);
    return systable_beginscan(catalog, index, useIndex, snapshot, count, keys);
}

void ColumnScanKeys(ScanKey keys, Oid heap, AttrNumber attribute, AttrNumber first)
{
    ScanKeyInit(&keys[0], first, BTEqualStrategyNumber, F_OIDEQ, ObjectIdGetDatum(heap));
    if (attribute != InvalidAttrNumber) {
        ScanKeyInit(&keys[1], first + 1, BTEqualStrategyNumber, F_INT2EQ, Int16GetDatum(attribute));
    }
}

std::int64_t TermHash(const std::string& term)
{
    // Stable across restarts and architectures. Compare the actual bytes after lookup.
    std::uint64_t hash = UINT64_C(14695981039346656037);
    for (unsigned char octet : term) {
        hash = (hash ^ octet) * UINT64_C(1099511628211);
    }
    return static_cast<std::int64_t>(hash >> 1);
}

bool WritableColumn(Relation heap, AttrNumber attribute)
{
    const bool supportedLayout = RelationIsNonpartitioned(heap) ||
        (RelationIsCommonPartitioned(heap) && heap->partMap != nullptr && PartitionMapIsRange(heap->partMap));
    return IsTextColumn(heap, attribute) && RelationIsRelation(heap) &&
        heap->rd_rel->relnamespace != PG_CATALOG_NAMESPACE && heap->rd_rel->relpersistence == RELPERSISTENCE_PERMANENT &&
        !heap->rd_rel->relhassubclass && supportedLayout && !RelationIsPartition(heap) && !RELATION_OWN_BUCKET(heap) &&
        !RelationIsColStore(heap) && !RelationIsUstoreFormat(heap);
}

Oid LogicalIndexOid(Relation index)
{
    // A local index leaf shares the logical parent's pg_index descriptor.
    return RelationIsPartition(index) ? index->rd_index->indexrelid : RelationGetRelid(index);
}

Relation OpenIndexBindingHeap(Relation heap, Relation index)
{
    if (!RelationIsPartition(index)) {
        return heap;
    }
    if (index->rd_index == nullptr || !RelationIsPartition(heap) ||
        heap->parentId != index->rd_index->indrelid || RelationGetRelid(heap) != index->rd_partHeapOid ||
        index->parentId != index->rd_index->indexrelid) {
        ereport(ERROR, (errcode(ERRCODE_INVALID_OBJECT_DEFINITION), errmsg("invalid positional BM25 local index leaf")));
    }
    return heap_open(heap->parentId, AccessShareLock);
}

Datum RequiredAttribute(HeapTuple tuple, Relation relation, AttrNumber number)
{
    bool isNull = false;
    Datum result = heap_getattr(tuple, number, RelationGetDescr(relation), &isNull);
    if (isNull) {
        ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED),
            errmsg("NULL value in positional BM25 catalog \"%s\"", RelationGetRelationName(relation))));
    }
    return result;
}

void RemoveCorpusVersion(Relation versions, Relation terms, HeapTuple tuple)
{
    ScanKeyData key;
    ScanKeyInit(&key, 1, BTEqualStrategyNumber, F_INT8EQ, RequiredAttribute(tuple, versions, 1));
    SysScanDesc scan = BeginCatalogScan(terms, STATS_TERM_KEY, SnapshotSelf, 1, &key);
    HeapTuple term;
    while ((term = systable_getnext(scan)) != nullptr) {
        CHECK_FOR_INTERRUPTS();
        CatalogTupleDelete(terms, &term->t_self);
    }
    systable_endscan(scan);
    CatalogTupleDelete(versions, &tuple->t_self);
}

std::uint64_t ReadCount(HeapTuple tuple, Relation relation, AttrNumber number)
{
    auto result = DatumGetInt64(RequiredAttribute(tuple, relation, number));
    if (result < 0) {
        ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED), errmsg("negative positional BM25 corpus count")));
    }
    return static_cast<std::uint64_t>(result);
}

void CheckResource(bytea* value)
{
    const auto size = VARSIZE_ANY_EXHDR(value);
    if (size > RESOURCE_LIMIT || !pg_verify_mbstr(PG_UTF8, VARDATA_ANY(value), size, true)) {
        ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
            errmsg("positional BM25 analyzer resource is too large or not valid UTF-8")));
    }
}

bytea* ReadInstalledResource(const char* base, const char* name)
{
    char path[MAXPGPATH];
    if (snprintf_s(path, sizeof(path), sizeof(path) - 1, "%s/%s", base, name) < 0) {
        ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE), errmsg("positional BM25 resource path is too long")));
    }
    FILE* file = AllocateFileNoSymlink(path, false);
    if (file == nullptr) {
        ereport(ERROR, (errcode_for_file_access(), errmsg("cannot open installed BM25 resource \"%s\": %m", name)));
    }
    struct stat st;
    if (fstat(fileno(file), &st) != 0) {
        ereport(ERROR, (errcode_for_file_access(), errmsg("cannot stat installed BM25 resource \"%s\": %m", name)));
    }
    if (!S_ISREG(st.st_mode) || st.st_size < 0 || static_cast<std::uint64_t>(st.st_size) > RESOURCE_LIMIT) {
        ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
            errmsg("invalid size or type of installed BM25 resource \"%s\"", name)));
    }
    const auto size = static_cast<std::size_t>(st.st_size);
    auto* value = static_cast<bytea*>(palloc(VARHDRSZ + size));
    SET_VARSIZE(value, VARHDRSZ + size);
    const bool complete = std::fread(VARDATA(value), 1, size, file) == size &&
        std::fgetc(file) == EOF && !ferror(file);
    if (FreeFile(file) != 0 || !complete) {
        ereport(ERROR, (errcode_for_file_access(), errmsg("could not read installed BM25 resource \"%s\"", name)));
    }
    return value;
}

class TemporaryResources {
public:
    TemporaryResources()
    {
        if (mkdtemp(path_) == nullptr) {
            throw std::runtime_error("could not create private analyzer resource directory");
        }
        try {
            for (std::size_t i = 0; i < paths_.size(); ++i) {
                paths_[i] = std::string(path_) + "/" + RESOURCE_NAMES[i];
            }
        } catch (...) {
            rmdir(path_);
            throw;
        }
    }

    ~TemporaryResources()
    {
        for (const auto& path : paths_) {
            if (!path.empty()) {
                unlink(path.c_str());
            }
        }
        rmdir(path_);
    }

    void Write(std::size_t index, const char* bytes, std::size_t size) const
    {
        FILE* stream = std::fopen(paths_[index].c_str(), "wb");
        if (stream == nullptr) {
            throw std::runtime_error("could not open temporary analyzer resource");
        }
        bool written = std::fwrite(bytes, 1, size, stream) == size;
        const int result = std::fclose(stream);
        if (!written || result != 0) {
            throw std::runtime_error("could not write temporary analyzer resource");
        }
    }

    const std::string& operator[](std::size_t index) const { return paths_[index]; }

private:
    char path_[32] = "./bm25_analyzer.XXXXXX";
    std::array<std::string, 5> paths_;
};

void MaterializeAnalyzer(AnalyzerRef& analyzer, bool useHmm, bool foldAscii, bytea* const (&values)[5])
{
    JiebaPositionStatus status = JIEBA_POSITION_RESOURCE_FAILURE;
    try {
        TemporaryResources files;
        const char* paths[5];
        for (std::size_t i = 0; i < lengthof(paths); ++i) {
            files.Write(i, VARDATA_ANY(values[i]), VARSIZE_ANY_EXHDR(values[i]));
            paths[i] = files[i].c_str();
        }
        JiebaPositionAnalyzer* created = nullptr;
        status = jieba_position_create(paths, useHmm, foldAscii, &created);
        if (status == JIEBA_POSITION_OK) {
            analyzer.reset(created, jieba_position_destroy);
        }
    } catch (const std::bad_alloc&) {
        ereport(ERROR, (errcode(ERRCODE_OUT_OF_MEMORY), errmsg("out of memory loading positional BM25 analyzer")));
    } catch (const std::exception& error) {
        ereport(ERROR, (errcode(ERRCODE_IO_ERROR), errmsg("could not load positional BM25 analyzer: %s", error.what())));
    }
    if (status != JIEBA_POSITION_OK) {
        const int code = status == JIEBA_POSITION_OUT_OF_MEMORY ? ERRCODE_OUT_OF_MEMORY :
            status == JIEBA_POSITION_LIMIT_EXCEEDED ? ERRCODE_PROGRAM_LIMIT_EXCEEDED : ERRCODE_INVALID_PARAMETER_VALUE;
        ereport(ERROR, (errcode(code), errmsg("could not initialize positional BM25 analyzer"),
            errdetail("Tokenizer returned status %d.", static_cast<int>(status))));
    }
}

std::size_t FindTerm(const AnalyzedText& query, const char* term, std::size_t bytes)
{
    const auto found = std::lower_bound(query.terms.begin(), query.terms.end(), term,
        [bytes](const AnalyzedTerm& entry, const char* lookup) {
            return entry.text.compare(0, entry.text.size(), lookup, bytes) < 0;
        });
    if (found == query.terms.end() || found->text.compare(0, found->text.size(), term, bytes) != 0) {
        return query.terms.size();
    }
    return static_cast<std::size_t>(found - query.terms.begin());
}

void CheckCorpusCounts(const CorpusStats& stats)
{
    if (stats.totalTerms < stats.documents || (stats.documents == 0 && stats.totalTerms != 0)) {
        ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED), errmsg("inconsistent positional BM25 corpus counts")));
    }
}

template <typename ConsumeDocument>
void ScanCorpusHeap(Relation heap, AttrNumber attribute, Snapshot snapshot, const LoadedAnalyzer& analyzer,
    AnalyzedText& document, const ConsumeDocument& consume)
{
    TableScanDesc scan = tableam_scan_begin(heap, snapshot, 0, nullptr);
    HeapTuple tuple;
    while ((tuple = static_cast<HeapTuple>(tableam_scan_getnexttuple(scan, ForwardScanDirection))) != nullptr) {
        CHECK_FOR_INTERRUPTS();
        bool isNull = false;
        Datum datum = heap_getattr(tuple, attribute, RelationGetDescr(heap), &isNull);
        if (isNull) {
            continue;
        }
        auto* field = DatumGetTextPP(datum);
        const auto status = AnalyzeText(analyzer.tokenizer, VARDATA_ANY(field), VARSIZE_ANY_EXHDR(field),
            false, document);
        if (reinterpret_cast<const char*>(field) != DatumGetPointer(datum)) {
            pfree(field);
        }
        if (status != JIEBA_POSITION_OK) {
            ereport(ERROR, (errcode(ERRCODE_DATA_EXCEPTION), errmsg("could not analyze positional BM25 corpus")));
        }
        if (document.length != 0) {
            consume(document);
        }
    }
    tableam_scan_end(scan);
}

template <typename ConsumeDocument>
void ScanColumnCorpus(Relation heap, AttrNumber attribute, Snapshot snapshot, const LoadedAnalyzer& analyzer,
    AnalyzedText& document, const ConsumeDocument& consume)
{
    if (!RelationIsPartitioned(heap)) {
        ScanCorpusHeap(heap, attribute, snapshot, analyzer, document, consume);
        return;
    }
    // The score uses the logical heap's entire corpus, independent of query partition pruning.
    List* partitions = relationGetPartitionOidList(heap);
    ListCell* cell = nullptr;
    foreach (cell, partitions) {
        CHECK_FOR_INTERRUPTS();
        Partition partition = partitionOpen(heap, lfirst_oid(cell), AccessShareLock);
        Relation leaf = partitionGetRelation(heap, partition);
        ScanCorpusHeap(leaf, attribute, snapshot, analyzer, document, consume);
        releaseDummyRelation(&leaf);
        partitionClose(heap, partition, NoLock);
    }
    releasePartitionOidList(&partitions);
}

} // namespace

bool ResolveColumnAnalyzer(Relation heap, AttrNumber attribute, Snapshot snapshot, std::int64_t* version)
{
    CheckMetadataSnapshot(snapshot);
    if (!IsTextColumn(heap, attribute)) {
        return false;
    }
    Relation bindings = OpenCatalog(BINDING_TABLE, BINDING_TYPES);
    if (bindings == nullptr) {
        return false;
    }
    ScanKeyData keys[2];
    ColumnScanKeys(keys, RelationIsPartition(heap) ? heap->parentId : RelationGetRelid(heap), attribute, 1);
    SysScanDesc scan = BeginCatalogScan(bindings, BINDING_KEY, snapshot, 2, keys);
    HeapTuple tuple;
    std::int64_t result = 0;
    while ((tuple = systable_getnext(scan)) != nullptr) {
        if (result != 0) {
            ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED), errmsg("duplicate positional BM25 column binding")));
        }
        result = DatumGetInt64(RequiredAttribute(tuple, bindings, 3));
        if (result <= 0) {
            ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED), errmsg("invalid positional BM25 analyzer version")));
        }
    }
    systable_endscan(scan);
    heap_close(bindings, AccessShareLock);
    *version = result;
    return result != 0;
}

bool ResolveIndexAnalyzer(Relation index, Snapshot snapshot, std::int64_t* version)
{
    CheckMetadataSnapshot(snapshot);
    if (index->rd_rel->relam != BM25_AM_OID || index->rd_index == nullptr ||
        IndexRelationGetNumberOfAttributes(index) != 1 || index->rd_index->indkey.values[0] <= 0) {
        return false;
    }
    Relation indexes = OpenCatalog(INDEX_TABLE, INDEX_TYPES);
    if (indexes == nullptr) {
        return false;
    }
    ScanKeyData key;
    ScanKeyInit(&key, 1, BTEqualStrategyNumber, F_OIDEQ, ObjectIdGetDatum(LogicalIndexOid(index)));
    SysScanDesc scan = BeginCatalogScan(indexes, INDEX_KEY, snapshot, 1, &key);
    HeapTuple tuple;
    std::int64_t resolved = 0;
    while ((tuple = systable_getnext(scan)) != nullptr) {
        if (resolved != 0 || DatumGetObjectId(RequiredAttribute(tuple, indexes, 2)) != index->rd_index->indrelid ||
            DatumGetInt16(RequiredAttribute(tuple, indexes, 3)) != index->rd_index->indkey.values[0]) {
            ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED), errmsg("invalid positional BM25 index binding")));
        }
        resolved = DatumGetInt64(RequiredAttribute(tuple, indexes, 4));
        if (resolved <= 0) {
            ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED), errmsg("invalid positional BM25 index analyzer version")));
        }
    }
    systable_endscan(scan);
    heap_close(indexes, AccessShareLock);
    *version = resolved;
    return resolved != 0;
}

void RecordIndexAnalyzer(Relation heap, Relation index, AttrNumber attribute, std::int64_t version)
{
    Relation logicalHeap = OpenIndexBindingHeap(heap, index);
    if (!WritableColumn(logicalHeap, attribute) || index->rd_rel->relam != BM25_AM_OID ||
        index->rd_index == nullptr || IndexRelationGetNumberOfAttributes(index) != 1 ||
        index->rd_index->indrelid != RelationGetRelid(logicalHeap) ||
        index->rd_index->indkey.values[0] != attribute || version <= 0) {
        ereport(ERROR, (errcode(ERRCODE_INVALID_OBJECT_DEFINITION), errmsg("unsupported positional BM25 index binding")));
    }
    // Callers hold the DDL locks covering the logical index. Never update the
    // row: the same OID may temporarily have two relfilenodes during REINDEX.
    std::int64_t recorded = 0;
    if (ResolveIndexAnalyzer(index, SnapshotSelf, &recorded)) {
        if (recorded != version) {
            ereport(ERROR, (errcode(ERRCODE_INVALID_OBJECT_DEFINITION),
                errmsg("cannot change the analyzer of an existing positional BM25 index")));
        }
    } else {
        // The caller has already loaded the immutable analyzer from the catalog.
        Relation indexes = OpenCatalogForWrite(INDEX_TABLE, INDEX_TYPES);
        Datum values[] = {ObjectIdGetDatum(LogicalIndexOid(index)), ObjectIdGetDatum(RelationGetRelid(logicalHeap)),
            Int16GetDatum(attribute), Int64GetDatum(version)};
        InsertTuple(indexes, values);
        heap_close(indexes, NoLock);
    }
    if (logicalHeap != heap) {
        heap_close(logicalHeap, AccessShareLock);
    }
}

LoadedAnalyzer LoadAnalyzer(std::int64_t version, Snapshot snapshot, MemoryContext owner)
{
    CheckMetadataSnapshot(snapshot);
    if (GetDatabaseEncoding() != PG_UTF8 || version <= 0) {
        ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
            errmsg("positional BM25 requires a bound analyzer version and a UTF-8 database")));
    }
    Relation analyzers = OpenCatalog(ANALYZER_TABLE, ANALYZER_TYPES);
    if (analyzers == nullptr) {
        ereport(ERROR, (errcode(ERRCODE_UNDEFINED_TABLE), errmsg("positional BM25 analyzer catalog is unavailable")));
    }
    ScanKeyData key;
    ScanKeyInit(&key, 1, BTEqualStrategyNumber, F_INT8EQ, Int64GetDatum(version));
    SysScanDesc scan = BeginCatalogScan(analyzers, ANALYZER_KEY, snapshot, 1, &key);
    auto& analyzer = NewContextObject<AnalyzerRef>(owner);
    AnalyzerCacheKey cacheKey{};
    bool cacheable = false;
    HeapTuple tuple;
    bytea* resources[5] = {};
    bool useHmm = false;
    bool foldAscii = false;
    bool found = false;
    while ((tuple = systable_getnext(scan)) != nullptr) {
        if (found || static_cast<std::uint32_t>(DatumGetInt32(RequiredAttribute(tuple, analyzers, 2))) !=
            JIEBA_POSITION_ANALYZER_REVISION) {
            ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED),
                errmsg("duplicate or unsupported positional BM25 analyzer version")));
        }
        // Always prove version visibility first, even when its resources are cached.
        cacheKey = AnalyzerCacheKey{RelationGetRelid(analyzers), analyzers->rd_node, version,
            ItemPointerGetBlockNumber(&tuple->t_self), ItemPointerGetOffsetNumber(&tuple->t_self),
            HeapTupleGetRawXmin(tuple)};
        cacheable = !TransactionIdIsCurrentTransactionId(cacheKey.xmin);
        if (cacheable) {
            analyzer = FindCachedAnalyzer(cacheKey);
        }
        if (!analyzer) {
            useHmm = DatumGetBool(RequiredAttribute(tuple, analyzers, 3));
            foldAscii = DatumGetBool(RequiredAttribute(tuple, analyzers, 4));
            for (int i = 0; i < 5; ++i) {
                resources[i] = DatumGetByteaPCopy(RequiredAttribute(tuple, analyzers, 5 + i));
                CheckResource(resources[i]);
            }
        }
        found = true;
    }
    systable_endscan(scan);
    heap_close(analyzers, AccessShareLock);
    if (!found) {
        ereport(ERROR, (errcode(ERRCODE_UNDEFINED_OBJECT), errmsg("positional BM25 analyzer version does not exist")));
    }

    if (!analyzer) {
        MaterializeAnalyzer(analyzer, useHmm, foldAscii, resources);
        if (cacheable) {
            RememberAnalyzer(cacheKey, analyzer);
        }
        for (auto* resource : resources) {
            pfree(resource);
        }
    }
    return LoadedAnalyzer{version, analyzer.get()};
}

static std::int64_t RegisterAnalyzerInternal(bool useHmm, bool foldAscii, bytea* const (&resources)[5])
{
    if (GetDatabaseEncoding() != PG_UTF8) {
        ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
            errmsg("positional BM25 analyzer registration requires a single-node UTF-8 database")));
    }
    Relation analyzers = OpenCatalogForWrite(ANALYZER_TABLE, ANALYZER_TYPES);
    for (auto* resource : resources) {
        if (resource == nullptr) {
            ereport(ERROR, (errcode(ERRCODE_NULL_VALUE_NOT_ALLOWED), errmsg("missing positional BM25 resource")));
        }
        CheckResource(resource);
    }
    {
        AnalyzerRef validation;
        MaterializeAnalyzer(validation, useHmm, foldAscii, resources);
    }
    auto version = NextVersion();
    Datum values[] = {Int64GetDatum(version), Int32GetDatum(JIEBA_POSITION_ANALYZER_REVISION),
        BoolGetDatum(useHmm), BoolGetDatum(foldAscii), PointerGetDatum(resources[0]), PointerGetDatum(resources[1]),
        PointerGetDatum(resources[2]), PointerGetDatum(resources[3]), PointerGetDatum(resources[4])};
    InsertTuple(analyzers, values);
    heap_close(analyzers, NoLock);
    return version;
}

std::int64_t RegisterAnalyzer(bool useHmm, bool foldAscii, bytea* const (&resources)[5])
{
    CheckAdmin();
    return RegisterAnalyzerInternal(useHmm, foldAscii, resources);
}

static std::int64_t ResolveOrRegisterLogicalBuildAnalyzer(Relation heap, Relation index, AttrNumber attribute)
{
    if (!WritableColumn(heap, attribute) || GetDatabaseEncoding() != PG_UTF8) {
        ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED), errmsg("unsupported positional BM25 column")));
    }
    auto requested = Bm25GetRequestedAnalyzerVersion(index);
    const char* dictPath = Bm25GetDictPath(index);
    const bool customPath = dictPath != nullptr && dictPath[0] != '\0' &&
        pg_strcasecmp(dictPath, DEFAULT_TOKENIZER_CACHE_KEY) != 0;
    if (customPath) {
        CheckAdmin();
        if (requested != 0) {
            ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
                errmsg("positional BM25 index cannot specify both analyzer_version and a custom dict_path")));
        }
    }

    std::int64_t version = 0;
    auto importAnalyzer = [](const char* path) {
        char* resolved = Bm25ValidateDictPath(path);
        bytea* resources[lengthof(DEFAULT_RESOURCE_FILES)] = {};
        for (std::size_t i = 0; i < lengthof(DEFAULT_RESOURCE_FILES); ++i) {
            resources[i] = ReadInstalledResource(resolved, DEFAULT_RESOURCE_FILES[i]);
        }
        const auto imported = RegisterAnalyzerInternal(true, true, resources);
        for (auto* resource : resources) {
            pfree(resource);
        }
        pfree(resolved);
        return imported;
    };
    if (customPath) {
        requested = importAnalyzer(dictPath);
    }
    if (ResolveColumnAnalyzer(heap, attribute, SnapshotSelf, &version)) {
        return requested != 0 ? requested : version;
    }

    // Plain CREATE INDEX holds ShareLock on the table. Serialize first binding
    // independently so concurrent builds don't need to upgrade their heap locks.
    Relation bindings = OpenCatalogForWrite(BINDING_TABLE, BINDING_TYPES);
    LockDatabaseObject(RelationGetRelid(bindings), RelationGetRelid(heap), attribute, ExclusiveLock);
    if (!ResolveColumnAnalyzer(heap, attribute, SnapshotSelf, &version)) {
        if (requested == 0) {
            char* installed = Bm25GetDefaultDictBasePath();
            requested = importAnalyzer(installed);
            pfree(installed);
        }
        // The enclosing index build loads and validates the version before commit.
        Datum values[] = {ObjectIdGetDatum(RelationGetRelid(heap)), Int16GetDatum(attribute), Int64GetDatum(requested)};
        InsertTuple(bindings, values);
        CacheInvalidateRelcache(heap);
    }
    heap_close(bindings, NoLock);
    return requested != 0 ? requested : version;
}

std::int64_t ResolveOrRegisterBuildAnalyzer(Relation heap, Relation index, AttrNumber attribute)
{
    Relation logicalHeap = OpenIndexBindingHeap(heap, index);
    const auto version = ResolveOrRegisterLogicalBuildAnalyzer(logicalHeap, index, attribute);
    if (logicalHeap != heap) {
        heap_close(logicalHeap, AccessShareLock);
    }
    return version;
}

static bool HasPreparedPositionIndex(Relation heap, AttrNumber attribute, std::int64_t version)
{
    List* indexes = RelationGetIndexList(heap);
    ListCell* cell = nullptr;
    bool found = false;
    foreach (cell, indexes) {
        Relation index = try_relation_open(lfirst_oid(cell), AccessShareLock);
        if (index == nullptr) {
            continue;
        }
        std::int64_t recorded = 0;
        found = index->rd_rel->relam == BM25_AM_OID && Bm25HasPositions(index) && index->rd_index != nullptr &&
            IndexIsValid(index->rd_index) && index->rd_index->indkey.values[0] == attribute &&
            ResolveIndexAnalyzer(index, SnapshotSelf, &recorded) && recorded == version;
        relation_close(index, AccessShareLock);
        if (found) {
            break;
        }
    }
    list_free(indexes);
    return found;
}

void BindColumnAnalyzer(Relation heap, AttrNumber attribute, std::int64_t version, Snapshot snapshot,
    bool replaceExisting)
{
    CheckAdmin();
    CheckSnapshot(snapshot);
    if (!WritableColumn(heap, attribute)) {
        ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED), errmsg("unsupported positional BM25 column")));
    }
    // Hold the table lock through commit: no simultaneous index definition, drop or binding switch.
    LockRelationOid(RelationGetRelid(heap), AccessExclusiveLock);
    Relation bindings = OpenCatalogForWrite(BINDING_TABLE, BINDING_TYPES);
    Relation analyzers = OpenCatalog(ANALYZER_TABLE, ANALYZER_TYPES);
    if (analyzers == nullptr || version <= 0) {
        ereport(ERROR, (errcode(ERRCODE_UNDEFINED_OBJECT), errmsg("positional BM25 analyzer version does not exist")));
    }
    ScanKeyData analyzerKey;
    ScanKeyInit(&analyzerKey, 1, BTEqualStrategyNumber, F_INT8EQ, Int64GetDatum(version));
    SysScanDesc scan = BeginCatalogScan(analyzers, ANALYZER_KEY, snapshot, 1, &analyzerKey);
    HeapTuple tuple;
    bool found = false;
    while ((tuple = systable_getnext(scan)) != nullptr) {
        if (DatumGetInt32(RequiredAttribute(tuple, analyzers, 2)) == JIEBA_POSITION_ANALYZER_REVISION) {
            found = true;
            break;
        }
    }
    systable_endscan(scan);
    heap_close(analyzers, AccessShareLock);
    if (!found) {
        ereport(ERROR, (errcode(ERRCODE_UNDEFINED_OBJECT), errmsg("positional BM25 analyzer version does not exist")));
    }

    ScanKeyData bindingKeys[2];
    ColumnScanKeys(bindingKeys, RelationGetRelid(heap), attribute, 1);
    scan = BeginCatalogScan(bindings, BINDING_KEY, SnapshotSelf, 2, bindingKeys);
    Datum values[] = {ObjectIdGetDatum(RelationGetRelid(heap)), Int16GetDatum(attribute), Int64GetDatum(version)};
    bool changed = false;
    found = false;
    while ((tuple = systable_getnext(scan)) != nullptr) {
        found = true;
        if (replaceExisting && DatumGetInt64(RequiredAttribute(tuple, bindings, 3)) != version) {
            if (!HasPreparedPositionIndex(heap, attribute, version)) {
                ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                    errmsg("a matching positional BM25 index is required before switching the column analyzer")));
            }
            CorpusStats corpus{};
            AnalyzedText noTerms{};
            Oid sourceIndex = InvalidOid;
            if (!ReadColumnIndexCorpus(heap, attribute, snapshot, LoadedAnalyzer{version, nullptr},
                noTerms, InvalidOid, &corpus, &sourceIndex) &&
                !ReadPublishedCorpus(heap, attribute, snapshot, LoadedAnalyzer{version, nullptr}, noTerms, &corpus)) {
                ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                    errmsg("index-local or published positional BM25 statistics are required before switching the column analyzer")));
            }
            bool nulls[] = {false, false, false};
            bool replace[] = {false, false, true};
            HeapTuple replacement = heap_modify_tuple(tuple, RelationGetDescr(bindings), values, nulls, replace);
            CatalogTupleUpdate(bindings, &tuple->t_self, replacement);
            heap_freetuple(replacement);
            changed = true;
        }
        break;
    }
    systable_endscan(scan);
    if (!found) {
        InsertTuple(bindings, values);
        changed = true;
    }
    heap_close(bindings, NoLock);
    if (changed) {
        CacheInvalidateRelcache(heap);
    }
}

bool CanUseSharedCorpus(Relation heap, AttrNumber attribute)
{
    if (!WritableColumn(heap, attribute) || CheckEnableRlsPolicies(heap, GetUserId()) == RLS_ENABLED) {
        return false;
    }
    const Oid relation = RelationGetRelid(heap);
    const Oid user = GetUserId();
    return pg_class_aclcheck(relation, user, ACL_SELECT) == ACLCHECK_OK ||
        pg_attribute_aclcheck(relation, attribute, user, ACL_SELECT) == ACLCHECK_OK;
}

static bool UsableCorpusIndex(Relation index, Relation heap, AttrNumber attribute, Snapshot snapshot,
    std::int64_t analyzer)
{
    if (index->rd_rel->relkind != RELKIND_INDEX || index->rd_rel->relam != BM25_AM_OID ||
        index->rd_index == nullptr || index->rd_index->indrelid != RelationGetRelid(heap) ||
        !IndexIsValid(index->rd_index) || !index->rd_index->indisready ||
        !GetIndexVisibleStateByTuple(index->rd_indextuple) ||
        !GetIndexEnableStateByTuple(index->rd_indextuple) || !Bm25HasPositions(index) ||
        !RelationIsPermanent(index) || RelationIsPartitioned(index) != RelationIsPartitioned(heap) ||
        RelationIsPartition(index) ||
        RelationIsBucket(index) || RelationIsSegmentTable(index) || RELATION_OWN_BUCKET(index) ||
        index->rd_index->indnatts != 1 || IndexRelationGetNumberOfKeyAttributes(index) != 1 ||
        index->rd_index->indkey.values[0] != attribute || RelationGetDescr(index)->attrs[0].atttypid != TEXTOID ||
        RelationGetIndexPredicate(index) != NIL || RelationGetIndexExpressions(index) != NIL) {
        return false;
    }
    if (index->rd_index->indcheckxmin) {
        const TransactionId xmin = HeapTupleGetRawXmin(index->rd_indextuple);
        if (!TransactionIdPrecedes(xmin, snapshot->xmin)) {
            const CommitSeqNo csn = TransactionIdGetCommitSeqNo(xmin, false, true, false, nullptr);
            if (!COMMITSEQNO_IS_COMMITTED(csn) || csn >= snapshot->snapshotcsn) {
                return false;
            }
        }
    }
    std::int64_t recorded = 0;
    return ResolveIndexAnalyzer(index, snapshot, &recorded) && recorded == analyzer;
}

Oid FindPositionIndexPartition(Oid indexOid, Oid heapOid)
{
    CatCList* matches = SearchSysCacheList2(PARTINDEXTBLPARENTOID, ObjectIdGetDatum(heapOid),
        ObjectIdGetDatum(indexOid));
    Oid leafOid = InvalidOid;
    if (matches->n_members == 1) {
        leafOid = HeapTupleGetOid(t_thrd.lsc_cxt.FetchTupleFromCatCList(matches, 0));
    }
    ReleaseSysCacheList(matches);
    return leafOid;
}

static bool ReadRangeIndexCorpus(Relation index, Relation heap, Snapshot snapshot,
    const AnalyzedText& query, CorpusStats* output)
{
    MemoryContext work = AllocSetContextCreate(CurrentMemoryContext, "BM25 RANGE index corpus", ALLOCSET_SMALL_SIZES);
    auto& result = NewContextObject<CorpusStats>(work);
    auto& leafStats = NewContextObject<CorpusStats>(work);
    AllocateFrequencies(result, query.terms.size());
    // A deterministic diagnostic identifier for the vector of leaf generations.
    std::uint64_t generation = UINT64_C(14695981039346656037);
    List* heapLeaves = relationGetPartitionOidList(heap);
    ListCell* cell = nullptr;
    bool complete = true;
    foreach (cell, heapLeaves) {
        CHECK_FOR_INTERRUPTS();
        const Oid heapOid = lfirst_oid(cell);
        Partition heapLeaf = tryPartitionOpen(heap, heapOid, AccessShareLock);
        if (heapLeaf == nullptr) {
            complete = false;
            break;
        }
        // Retain the table-partition lock while this statement can reuse the corpus.
        partitionClose(heap, heapLeaf, NoLock);
        const Oid leafOid = FindPositionIndexPartition(RelationGetRelid(index), heapOid);
        if (!OidIsValid(leafOid)) {
            complete = false;
            break;
        }
        Partition partition = tryPartitionOpen(index, leafOid, AccessShareLock);
        if (partition == nullptr) {
            complete = false;
            break;
        }
        if (partition->pd_part->indisusable && partition->pd_part->indextblid == heapOid) {
            Relation leaf = partitionGetRelation(index, partition);
            complete = ReadPositionIndexCorpus(leaf, snapshot, query, &leafStats);
            releaseDummyRelation(&leaf);
        } else {
            complete = false;
        }
        partitionClose(index, partition, complete ? NoLock : AccessShareLock);
        if (!complete) {
            break;
        }
        if (leafStats.documentFrequencies.size() != result.documentFrequencies.size() ||
            result.documents > UINT64_MAX - leafStats.documents ||
            result.totalTerms > UINT64_MAX - leafStats.totalTerms) {
            ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED), errmsg("invalid positional BM25 RANGE corpus counts")));
        }
        result.documents += leafStats.documents;
        result.totalTerms += leafStats.totalTerms;
        for (std::size_t i = 0; i < result.documentFrequencies.size(); ++i) {
            // The leaf reader bounds each DF by the leaf's document count.
            result.documentFrequencies[i] += leafStats.documentFrequencies[i];
        }
        generation = (generation ^ leafOid) * UINT64_C(1099511628211);
        generation = (generation ^ static_cast<std::uint64_t>(leafStats.version)) * UINT64_C(1099511628211);
    }
    releasePartitionOidList(&heapLeaves);
    if (!complete) {
        MemoryContextDelete(work);
        return false;
    }
    CheckCorpusCounts(result);
    result.version = static_cast<std::int64_t>((generation >> 1) | 1);
    *output = std::move(result);
    MemoryContextDelete(work);
    return true;
}

bool ReadColumnIndexCorpus(Relation heap, AttrNumber attribute, Snapshot snapshot, const LoadedAnalyzer& analyzer,
    const AnalyzedText& query, Oid preferredIndex, CorpusStats* output, Oid* sourceIndex)
{
    CheckSnapshot(snapshot);
    *sourceIndex = InvalidOid;
    if (!CanUseSharedCorpus(heap, attribute) || snapshot->takenDuringRecovery || RecoveryInProgress()) {
        return false;
    }
    List* indexes = OidIsValid(preferredIndex) ? list_make1_oid(preferredIndex) : RelationGetIndexList(heap);
    ListCell* cell = nullptr;
    bool found = false;
    foreach (cell, indexes) {
        Relation index = try_relation_open(lfirst_oid(cell), AccessShareLock);
        if (index == nullptr) {
            continue;
        }
        bool usable = false;
        try {
            if (UsableCorpusIndex(index, heap, attribute, snapshot, analyzer.version)) {
                usable = RelationIsPartitioned(heap) ? ReadRangeIndexCorpus(index, heap, snapshot, query, output) :
                    ReadPositionIndexCorpus(index, snapshot, query, output);
            }
        } catch (...) {
            relation_close(index, AccessShareLock);
            list_free(indexes);
            throw;
        }
        if (usable) {
            *sourceIndex = RelationGetRelid(index);
            // Keep the selected logical index stable for later score calls
            // in this transaction. Resource-owner cleanup releases the lock.
            relation_close(index, NoLock);
            found = true;
            break;
        }
        relation_close(index, AccessShareLock);
    }
    list_free(indexes);
    return found;
}

bool ReadPublishedCorpus(Relation heap, AttrNumber attribute, Snapshot snapshot, const LoadedAnalyzer& analyzer,
    const AnalyzedText& query, CorpusStats* output)
{
    CheckSnapshot(snapshot);
    if (!CanUseSharedCorpus(heap, attribute)) {
        return false;
    }
    Relation versions = OpenCatalog(STATS_TABLE, STATS_TYPES);
    if (versions == nullptr) {
        return false;
    }
    ScanKeyData keys[3];
    ColumnScanKeys(keys, RelationGetRelid(heap), attribute, 2);
    ScanKeyInit(&keys[2], 4, BTEqualStrategyNumber, F_INT8EQ, Int64GetDatum(analyzer.version));
    SysScanDesc scan = BeginCatalogScan(versions, STATS_COLUMN_KEY, snapshot, 3, keys);
    HeapTuple tuple;
    MemoryContext work = AllocSetContextCreate(CurrentMemoryContext, "BM25 published corpus", ALLOCSET_SMALL_SIZES);
    auto& result = NewContextObject<CorpusStats>(work);
    while ((tuple = systable_getnext(scan)) != nullptr) {
        if (!DatumGetBool(RequiredAttribute(tuple, versions, 7))) {
            continue;
        }
        auto version = DatumGetInt64(RequiredAttribute(tuple, versions, 1));
        if (version > result.version) {
            result.version = version;
            result.documents = ReadCount(tuple, versions, 5);
            result.totalTerms = ReadCount(tuple, versions, 6);
        }
    }
    systable_endscan(scan);
    heap_close(versions, AccessShareLock);
    if (result.version == 0) {
        MemoryContextDelete(work);
        return false;
    }
    CheckCorpusCounts(result);
    Relation terms = OpenCatalog(STATS_TERM_TABLE, STATS_TERM_TYPES);
    if (terms == nullptr) {
        ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED), errmsg("published positional BM25 term catalog is missing")));
    }
    AllocateFrequencies(result, query.terms.size());
    for (std::size_t i = 0; i < query.terms.size(); ++i) {
        const auto& lookup = query.terms[i].text;
        ScanKeyInit(&keys[0], 1, BTEqualStrategyNumber, F_INT8EQ, Int64GetDatum(result.version));
        ScanKeyInit(&keys[1], 4, BTEqualStrategyNumber, F_INT8EQ, Int64GetDatum(TermHash(lookup)));
        scan = BeginCatalogScan(terms, STATS_TERM_KEY, snapshot, 2, keys);
        while ((tuple = systable_getnext(scan)) != nullptr) {
            Datum datum = RequiredAttribute(tuple, terms, 2);
            auto* term = DatumGetByteaPP(datum);
            const bool matches = lookup.size() == VARSIZE_ANY_EXHDR(term) &&
                std::memcmp(lookup.data(), VARDATA_ANY(term), lookup.size()) == 0;
            if (reinterpret_cast<const char*>(term) != DatumGetPointer(datum)) {
                pfree(term);
            }
            if (!matches) {
                continue;
            }
            auto df = ReadCount(tuple, terms, 3);
            if (df == 0 || df > result.documents || result.documentFrequencies[i] != 0) {
                ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED), errmsg("invalid positional BM25 document frequency")));
            }
            result.documentFrequencies[i] = df;
        }
        systable_endscan(scan);
    }
    heap_close(terms, AccessShareLock);
    *output = std::move(result);
    MemoryContextDelete(work);
    return true;
}

bool ComputeColumnCorpus(Relation heap, AttrNumber attribute, Snapshot snapshot, const LoadedAnalyzer& analyzer,
    const AnalyzedText& query, CorpusStats* output)
{
    CheckSnapshot(snapshot);
    if (!CanUseSharedCorpus(heap, attribute)) {
        return false;
    }
    MemoryContext work = AllocSetContextCreate(CurrentMemoryContext, "BM25 scanned corpus", ALLOCSET_SMALL_SIZES);
    auto& result = NewContextObject<CorpusStats>(work);
    auto& document = NewContextObject<AnalyzedText>(work);
    AllocateFrequencies(result, query.terms.size());
    ScanColumnCorpus(heap, attribute, snapshot, analyzer, document, [&](const AnalyzedText& analyzed) {
        if (result.documents == std::numeric_limits<std::uint64_t>::max() ||
            result.totalTerms > std::numeric_limits<std::uint64_t>::max() - analyzed.length) {
            ereport(ERROR, (errcode(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE), errmsg("positional BM25 corpus is too large")));
        }
        ++result.documents;
        result.totalTerms += analyzed.length;
        for (const auto& term : analyzed.terms) {
            const std::size_t termIndex = FindTerm(query, term.text.data(), term.text.size());
            if (termIndex != query.terms.size()) {
                ++result.documentFrequencies[termIndex];
            }
        }
    });
    *output = std::move(result);
    MemoryContextDelete(work);
    return true;
}

static std::int64_t PublishColumnCorpus(Relation heap, AttrNumber attribute, Snapshot snapshot,
    const LoadedAnalyzer& analyzer)
{
    Relation versions = OpenCatalogForWrite(STATS_TABLE, STATS_TYPES);
    Relation terms = OpenCatalogForWrite(STATS_TERM_TABLE, STATS_TERM_TYPES);
    auto version = NextVersion();
    // Bound memory before enabling a publisher for this layout. A later implementation can spill.
    constexpr std::size_t MAX_UNIQUE_TERMS = 1024 * 1024;
    constexpr std::size_t MAX_TERM_BYTES = 64 * 1024 * 1024;
    constexpr auto MAX_COUNT = std::numeric_limits<std::int64_t>::max();
    MemoryContext work = AllocSetContextCreate(CurrentMemoryContext, "BM25 corpus publication", ALLOCSET_SMALL_SIZES);
    auto& frequencies = NewContextObject<std::map<std::string, std::int64_t>>(work);
    auto& document = NewContextObject<AnalyzedText>(work);
    std::size_t termBytes = 0;
    std::int64_t documents = 0;
    std::int64_t totalTerms = 0;
    ScanColumnCorpus(heap, attribute, snapshot, analyzer, document, [&](const AnalyzedText& analyzed) {
        if (documents == MAX_COUNT || static_cast<std::uint64_t>(MAX_COUNT - totalTerms) < analyzed.length) {
            ereport(ERROR, (errcode(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE), errmsg("positional BM25 corpus is too large")));
        }
        ++documents;
        totalTerms += static_cast<std::int64_t>(analyzed.length);
        for (const auto& term : analyzed.terms) {
            auto existing = frequencies.lower_bound(term.text);
            if (existing != frequencies.end() && existing->first == term.text) {
                ++existing->second;
                continue;
            }
            if (frequencies.size() >= MAX_UNIQUE_TERMS || term.text.size() > MAX_TERM_BYTES - termBytes) {
                ereport(ERROR, (errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
                    errmsg("positional BM25 corpus vocabulary exceeds the publication budget")));
            }
            try {
                frequencies.emplace_hint(existing, term.text, 1);
            } catch (const std::bad_alloc&) {
                ereport(ERROR, (errcode(ERRCODE_OUT_OF_MEMORY), errmsg("out of memory computing positional BM25 DF")));
            }
            termBytes += term.text.size();
        }
    });

    // No snapshot may see the complete bit without seeing all term rows from the same transaction.
    Datum header[] = {Int64GetDatum(version), ObjectIdGetDatum(RelationGetRelid(heap)), Int16GetDatum(attribute),
        Int64GetDatum(analyzer.version), Int64GetDatum(documents), Int64GetDatum(totalTerms), BoolGetDatum(true),
        TimestampTzGetDatum(GetCurrentTimestamp())};
    InsertTuple(versions, header);
    CatalogIndexState termIndexes = CatalogOpenIndexes(terms);
    for (const auto& entry : frequencies) {
        CHECK_FOR_INTERRUPTS();
        auto* term = static_cast<bytea*>(palloc(VARHDRSZ + entry.first.size()));
        SET_VARSIZE(term, VARHDRSZ + entry.first.size());
        std::copy(entry.first.begin(), entry.first.end(), VARDATA(term));
        Datum values[] = {Int64GetDatum(version), PointerGetDatum(term), Int64GetDatum(entry.second),
            Int64GetDatum(TermHash(entry.first))};
        InsertTuple(terms, values, termIndexes);
        pfree(term);
    }
    CatalogCloseIndexes(termIndexes);

    // The publisher lock serializes this scan with other refreshes and binding changes.
    // MVCC keeps the old header and DFs visible to readers with an older snapshot;
    // ordinary VACUUM can reclaim those tuples when their snapshot horizon advances.
    ScanKeyData keys[4];
    ColumnScanKeys(keys, RelationGetRelid(heap), attribute, 2);
    ScanKeyInit(&keys[2], 4, BTEqualStrategyNumber, F_INT8EQ, Int64GetDatum(analyzer.version));
    ScanKeyInit(&keys[3], 1, BTLessStrategyNumber, F_INT8LT, Int64GetDatum(version));
    SysScanDesc old = BeginCatalogScan(versions, STATS_COLUMN_KEY, SnapshotSelf, 4, keys);
    HeapTuple tuple;
    while ((tuple = systable_getnext(old)) != nullptr) {
        CHECK_FOR_INTERRUPTS();
        RemoveCorpusVersion(versions, terms, tuple);
    }
    systable_endscan(old);
    MemoryContextDelete(work);
    heap_close(terms, NoLock);
    heap_close(versions, NoLock);
    return version;
}

static std::int64_t RefreshColumnCorpus(Oid heapOid, AttrNumber attribute, bool useSpecifiedAnalyzer,
    std::int64_t analyzerVersion)
{
    CheckAdmin();
    Snapshot snapshot = GetActiveSnapshot();
    CheckSnapshot(snapshot);
    // Serialize publishers and exclude binding switches and DDL through commit.
    // Ordinary writes remain compatible with this lock and obey our scan snapshot.
    Relation heap = heap_open(heapOid, ShareUpdateExclusiveLock);
    if (!CanUseSharedCorpus(heap, attribute)) {
        ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
            errmsg("cannot publish positional BM25 statistics for this corpus")));
    }
    std::int64_t snapshotBinding = 0;
    if (!ResolveColumnAnalyzer(heap, attribute, snapshot, &snapshotBinding)) {
        ereport(ERROR, (errcode(ERRCODE_UNDEFINED_OBJECT), errmsg("no positional BM25 analyzer is bound to column")));
    }
    std::int64_t currentBinding = 0;
    if (!ResolveColumnAnalyzer(heap, attribute, SnapshotSelf, &currentBinding) || currentBinding != snapshotBinding) {
        ereport(ERROR, (errcode(ERRCODE_T_R_SERIALIZATION_FAILURE),
            errmsg("positional BM25 column binding changed since the refresh snapshot")));
    }
    MemoryContext work = AllocSetContextCreate(CurrentMemoryContext, "BM25 statistics refresh", ALLOCSET_SMALL_SIZES);
    auto analyzer = LoadAnalyzer(useSpecifiedAnalyzer ? analyzerVersion : snapshotBinding, snapshot, work);
    auto published = PublishColumnCorpus(heap, attribute, snapshot, analyzer);
    MemoryContextDelete(work);
    heap_close(heap, NoLock);
    return published;
}

void RemoveColumnCatalogEntries(Oid heap, AttrNumber attribute)
{
    // Do not recurse when installing or rolling back the metadata tables.
    if (get_rel_namespace(heap) == PG_CATALOG_NAMESPACE) {
        return;
    }
    Relation bindings = OpenCatalog(BINDING_TABLE, BINDING_TYPES, RowExclusiveLock);
    if (bindings == nullptr) {
        return; // Catalog upgrade has not installed the feature.
    }
    const int count = attribute == InvalidAttrNumber ? 1 : 2;
    ScanKeyData keys[2];
    ColumnScanKeys(keys, heap, attribute, 1);
    SysScanDesc scan = BeginCatalogScan(bindings, BINDING_KEY, SnapshotSelf, count, keys);
    HeapTuple tuple;
    bool removed = false;
    while ((tuple = systable_getnext(scan)) != nullptr) {
        CatalogTupleDelete(bindings, &tuple->t_self);
        removed = true;
    }
    systable_endscan(scan);
    heap_close(bindings, removed ? NoLock : RowExclusiveLock);
    if (!removed) {
        return;
    }

    Relation versions = OpenCatalogForWrite(STATS_TABLE, STATS_TYPES);
    Relation terms = OpenCatalogForWrite(STATS_TERM_TABLE, STATS_TERM_TYPES);
    ColumnScanKeys(keys, heap, attribute, 2);
    scan = BeginCatalogScan(versions, STATS_COLUMN_KEY, SnapshotSelf, count, keys);
    while ((tuple = systable_getnext(scan)) != nullptr) {
        CHECK_FOR_INTERRUPTS();
        RemoveCorpusVersion(versions, terms, tuple);
    }
    systable_endscan(scan);
    heap_close(terms, NoLock);
    heap_close(versions, NoLock);
}

void RemoveIndexCatalogEntry(Oid index)
{
    Relation indexes = OpenCatalog(INDEX_TABLE, INDEX_TYPES, RowExclusiveLock);
    if (indexes == nullptr) {
        return;
    }
    ScanKeyData key;
    ScanKeyInit(&key, 1, BTEqualStrategyNumber, F_OIDEQ, ObjectIdGetDatum(index));
    SysScanDesc scan = BeginCatalogScan(indexes, INDEX_KEY, SnapshotSelf, 1, &key);
    HeapTuple tuple;
    bool removed = false;
    while ((tuple = systable_getnext(scan)) != nullptr) {
        CatalogTupleDelete(indexes, &tuple->t_self);
        removed = true;
    }
    systable_endscan(scan);
    heap_close(indexes, removed ? NoLock : RowExclusiveLock);
}

} // namespace bm25_position

Datum bm25_position_register_analyzer(PG_FUNCTION_ARGS)
{
    bm25_position::CheckAdmin();
    bytea* resources[] = {PG_GETARG_BYTEA_PP(0), PG_GETARG_BYTEA_PP(1), PG_GETARG_BYTEA_PP(2),
        PG_GETARG_BYTEA_PP(3), PG_GETARG_BYTEA_PP(4)};
    auto version = bm25_position::RegisterAnalyzer(PG_GETARG_BOOL(5), PG_GETARG_BOOL(6), resources);
    for (int i = 0; i < 5; ++i) {
        PG_FREE_IF_COPY(resources[i], i);
    }
    PG_RETURN_INT64(version);
}

Datum bm25_position_bind(PG_FUNCTION_ARGS)
{
    bm25_position::CheckAdmin();
    Relation heap = heap_open(PG_GETARG_OID(0), AccessExclusiveLock);
    bm25_position::BindColumnAnalyzer(heap, PG_GETARG_INT16(1), PG_GETARG_INT64(2), GetActiveSnapshot(), true);
    heap_close(heap, NoLock);
    PG_RETURN_VOID();
}

Datum bm25_position_refresh_stats(PG_FUNCTION_ARGS)
{
    PG_RETURN_INT64(bm25_position::RefreshColumnCorpus(PG_GETARG_OID(0), PG_GETARG_INT16(1), false, 0));
}

Datum bm25_position_refresh_stats_for_analyzer(PG_FUNCTION_ARGS)
{
    PG_RETURN_INT64(bm25_position::RefreshColumnCorpus(
        PG_GETARG_OID(0), PG_GETARG_INT16(1), true, PG_GETARG_INT64(2)));
}

