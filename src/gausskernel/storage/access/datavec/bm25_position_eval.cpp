/*
 * Copyright (c) Huawei Technologies Co., Ltd.
 * openGauss is licensed under Mulan PSL v2.
 * http://license.coscl.org.cn/MulanPSL2
 */
#include "postgres.h"

#include <algorithm>
#include <array>
#include <cstring>
#include <list>
#include <new>

#include "access/datavec/bm25_position_eval.h"
#include "access/datavec/bm25_position_scan.h"
#include "access/heapam.h"
#include "fmgr.h"
#include "knl/knl_session.h"
#include "miscadmin.h"
#include "parser/parsetree.h"
#include "utils/memutils.h"
#include "utils/snapmgr.h"

namespace bm25_position {
namespace {

struct QueryEntry {
    Index rte = 0;
    AttrNumber attr = 0;
    Oid user = InvalidOid;
    unsigned long long used = 0;
    bool scoreReady = false;
    std::string raw;
    CorpusStats corpus;
    PreparedPositionQuery prepared{};
};

struct StatementCache {
    MemoryContextCallback callback;
    Snapshot snapshot = nullptr;
    double k1 = 0;
    double b = 0;
    unsigned long long clock = 0;
    std::array<QueryEntry, 8> queries;
    std::list<LoadedAnalyzer> analyzers;
    AnalyzedText document{};
    std::vector<const std::vector<std::uint64_t>*> positions;
    std::vector<PhraseTerm> phrase;
};

void DeleteStatementCache(std::shared_ptr<void> storage)
{
    static_cast<StatementCache*>(storage.get())->~StatementCache();
}

StatementCache& GetCache(EState* estate)
{
    if (estate == nullptr || estate->es_snapshot == nullptr || !IsMVCCSnapshot(estate->es_snapshot)) {
        ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
            errmsg("positional BM25 requires an executor MVCC snapshot")));
    }
    auto* cache = static_cast<StatementCache*>(estate->es_bm25_position_cache);
    if (cache == nullptr) {
        void* storage = MemoryContextAlloc(estate->es_query_cxt, sizeof(StatementCache));
        cache = new (storage) StatementCache{};
        cache->callback.func = DeleteStatementCache;
        cache->callback.arg = std::shared_ptr<void>(std::shared_ptr<void>(), cache);
        MemoryContextRegisterResetCallback(estate->es_query_cxt, &cache->callback);
        cache->k1 = u_sess->attr.attr_sql.bm25_k1;
        cache->b = u_sess->attr.attr_sql.bm25_b;
        estate->es_bm25_position_cache = cache;
    }
    if (cache->snapshot != estate->es_snapshot) {
        cache->snapshot = estate->es_snapshot;
        for (auto& entry : cache->queries) {
            entry.rte = 0;
        }
    }
    return *cache;
}

RangeTblEntry* CheckSource(EState* estate, const Bm25PositionExpr* expr)
{
    if (expr->rteIndex == 0 || expr->rteIndex > static_cast<Index>(list_length(estate->es_range_table))) {
        ereport(ERROR, (errcode(ERRCODE_INTERNAL_ERROR), errmsg("invalid positional BM25 range table index")));
    }
    RangeTblEntry* rte = rt_fetch(expr->rteIndex, estate->es_range_table);
    if (rte->rtekind != RTE_RELATION || rte->relid != expr->relationOid || expr->attno <= 0 ||
        rte->checkAsUser != expr->checkAsUser) {
        ereport(ERROR, (errcode(ERRCODE_INTERNAL_ERROR), errmsg("invalid positional BM25 column binding")));
    }
    return rte;
}

void AnalyzeDatum(const LoadedAnalyzer& analyzer, text* value, bool query, AnalyzedText& output)
{
    auto status = AnalyzeText(analyzer.tokenizer, VARDATA_ANY(value), VARSIZE_ANY_EXHDR(value), query, output);
    if (status != JIEBA_POSITION_OK) {
        int code = status == JIEBA_POSITION_OUT_OF_MEMORY ? ERRCODE_OUT_OF_MEMORY :
            (status == JIEBA_POSITION_LIMIT_EXCEEDED ? ERRCODE_PROGRAM_LIMIT_EXCEEDED : ERRCODE_DATA_EXCEPTION);
        ereport(ERROR, (errcode(code), errmsg("could not analyze positional BM25 %s", query ? "query" : "document")));
    }
}

LoadedAnalyzer GetAnalyzer(EState* estate, StatementCache& cache, Relation heap, AttrNumber attr)
{
    std::int64_t version = 0;
    if (!ResolveColumnAnalyzer(heap, attr, estate->es_snapshot, &version)) {
        ereport(ERROR, (errcode(ERRCODE_UNDEFINED_OBJECT), errmsg("column has no positional BM25 analyzer binding")));
    }
    for (const auto& analyzer : cache.analyzers) {
        if (analyzer.version == version) {
            return analyzer;
        }
    }
    cache.analyzers.push_back(LoadAnalyzer(version, estate->es_snapshot, estate->es_query_cxt));
    return cache.analyzers.back();
}

QueryEntry& Lookup(StatementCache& cache, const Bm25PositionExpr* expr, text* query, Oid user)
{
    QueryEntry* oldest = &cache.queries.front();
    const auto bytes = static_cast<std::size_t>(VARSIZE_ANY_EXHDR(query));
    for (auto& entry : cache.queries) {
        if (entry.rte == expr->rteIndex && entry.attr == expr->attno && entry.user == user &&
            entry.raw.size() == bytes && std::memcmp(entry.raw.data(), VARDATA_ANY(query), bytes) == 0) {
            return entry;
        }
        if (entry.rte == 0 || (oldest->rte != 0 && entry.used < oldest->used)) {
            oldest = &entry;
        }
    }
    oldest->rte = 0;
    return *oldest;
}

void LoadScores(StatementCache& cache, Relation heap, AttrNumber attr, QueryEntry& entry, bool publishedOnly)
{
    auto& result = entry.prepared;
    auto& corpus = entry.corpus;
    if (!ReadPublishedCorpus(heap, attr, cache.snapshot, result.analyzer, result.terms, &corpus)) {
        if (publishedOnly) {
            return;
        }
        if (!ComputeColumnCorpus(heap, attr, cache.snapshot, result.analyzer, result.terms, &corpus)) {
            ereport(ERROR, (errcode(ERRCODE_INSUFFICIENT_PRIVILEGE),
                errmsg("cannot construct an authorized corpus for positional BM25 scoring")));
        }
    }
    result.parameters = ScoringParameters{cache.k1, cache.b, corpus.AverageLength()};
    result.statsVersion = corpus.version;
    if (!result.parameters.IsValid() || corpus.documentFrequencies.size() != result.terms.terms.size()) {
        ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED), errmsg("invalid positional BM25 corpus statistics")));
    }
    result.idf.resize(result.terms.terms.size());
    for (std::size_t i = 0; i < result.idf.size(); ++i) {
        result.idf[i] = ComputeIdf(corpus.documents, corpus.documentFrequencies[i]);
    }
    entry.scoreReady = true;
}

void MapDocumentTerms(StatementCache& cache, const AnalyzedText& query)
{
    const auto& document = cache.document.terms;
    cache.positions.assign(query.terms.size(), nullptr);
    auto first = document.begin();
    for (std::size_t i = 0; i < query.terms.size(); ++i) {
        first = std::lower_bound(first, document.end(), query.terms[i].text,
            [](const AnalyzedTerm& term, const std::string& key) { return term.text < key; });
        if (first == document.end()) {
            break;
        }
        if (first->text == query.terms[i].text) {
            cache.positions[i] = &first->positions;
            ++first;
        }
    }
}

} // namespace

const PreparedPositionQuery& PreparePositionQuery(EState* estate, const Bm25PositionExpr* expr,
    Datum query, bool score, bool publishedOnly)
{
    try {
        auto& cache = GetCache(estate);
        auto* value = DatumGetTextPP(query);
        const Oid user = GetUserId();
        auto& entry = Lookup(cache, expr, value, user);
        if (entry.rte == 0 || (score && !entry.scoreReady)) {
            RangeTblEntry* rte = CheckSource(estate, expr);
            Relation heap = heap_open(rte->relid, AccessShareLock);
            if (entry.rte == 0) {
                entry.prepared.analyzer = GetAnalyzer(estate, cache, heap, expr->attno);
                AnalyzeDatum(entry.prepared.analyzer, value, true, entry.prepared.terms);
                entry.raw.assign(VARDATA_ANY(value), VARSIZE_ANY_EXHDR(value));
                entry.prepared.statsVersion = 0;
                entry.prepared.idf.clear();
                entry.scoreReady = false;
                entry.user = user;
                entry.attr = expr->attno;
                entry.rte = expr->rteIndex;
            }
            if (score && !entry.prepared.terms.terms.empty()) {
                if ((OidIsValid(rte->checkAsUser) && rte->checkAsUser != user) || rte->security_barrier ||
                    rte->securityQuals != NIL || !CanUseSharedCorpus(heap, expr->attno)) {
                    ereport(ERROR, (errcode(ERRCODE_INSUFFICIENT_PRIVILEGE),
                        errmsg("positional BM25 scoring requires an authorized column corpus")));
                }
                LoadScores(cache, heap, expr->attno, entry, publishedOnly);
            }
            heap_close(heap, AccessShareLock);
        }
        if (reinterpret_cast<const char*>(value) != DatumGetPointer(query)) {
            pfree(value);
        }
        entry.used = ++cache.clock;
        return entry.prepared;
    } catch (const std::bad_alloc&) {
        ereport(ERROR, (errcode(ERRCODE_OUT_OF_MEMORY), errmsg("out of memory preparing positional BM25 query")));
    }
    pg_unreachable();
}

} // namespace bm25_position

Datum Bm25EvaluatePositionExpr(ExprContext* econtext, const Bm25PositionExpr* expr, Datum document,
    bool documentNull, Datum query, bool queryNull, Datum mode, bool modeNull, bool* resultNull)
{
    using namespace bm25_position;
    const bool match = IsBm25MatchFunction(expr->funcid);
    const bool phrase = expr->funcid == BM25_MATCH_PHRASE_PROC_OID;
    *resultNull = queryNull || (match && documentNull) || (expr->matchMode != NULL && modeNull);
    if (*resultNull) {
        return (Datum)0;
    }
    if (documentNull) {
        return Float8GetDatum(0.0);
    }
    bool matchAll = false;
    if (expr->matchMode != NULL && !Bm25ParseMatchMode(mode, &matchAll)) {
        ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
            errmsg("invalid bm25_match operator"), errhint("Use 'or' or 'and'.")));
    }

    try {
        auto* estate = econtext == nullptr ? nullptr : econtext->ecxt_estate;
        const auto& prepared = PreparePositionQuery(estate, expr, query, !match);
        if (prepared.terms.terms.empty()) {
            return match ? BoolGetDatum(false) : Float8GetDatum(0.0);
        }
        auto& cache = GetCache(estate);
        auto* field = DatumGetTextPP(document);
        AnalyzeDatum(prepared.analyzer, field, false, cache.document);
        if (reinterpret_cast<const char*>(field) != DatumGetPointer(document)) {
            pfree(field);
        }
        MapDocumentTerms(cache, prepared.terms);
        if (phrase) {
            cache.phrase.clear();
            for (const auto& occurrence : prepared.terms.phrase) {
                cache.phrase.push_back(PhraseTerm{occurrence.position, cache.positions[occurrence.termIndex]});
            }
            return BoolGetDatum(MatchOrderedPhrase(cache.phrase));
        }
        if (match) {
            for (const auto* positions : cache.positions) {
                if ((positions != nullptr) != matchAll) {
                    return BoolGetDatum(!matchAll);
                }
            }
            return BoolGetDatum(matchAll);
        }
        double score = 0.0;
        for (std::size_t i = 0; i < prepared.idf.size(); ++i) {
            if (cache.positions[i] != nullptr) {
                score += TermScore(prepared.parameters, cache.positions[i]->size(), cache.document.length,
                    prepared.idf[i], prepared.terms.terms[i].positions.size());
            }
        }
        return Float8GetDatum(score);
    } catch (const std::bad_alloc&) {
        ereport(ERROR, (errcode(ERRCODE_OUT_OF_MEMORY), errmsg("out of memory evaluating positional BM25 expression")));
    }
    pg_unreachable();
}
