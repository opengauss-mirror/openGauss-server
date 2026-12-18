/*
 * Copyright (c) 2026 Huawei Technologies Co., Ltd.
 * openGauss is licensed under Mulan PSL v2.
 * http://license.coscl.org.cn/MulanPSL2
 */
#include "postgres.h"

#include <algorithm>
#include <limits>
#include <map>
#include <memory>
#include <new>

#include "access/datavec/bm25.h"
#include "access/datavec/bm25_aux_index.h"
#include "access/datavec/bm25_aux_position.h"
#include "access/datavec/bm25_position_am.h"
#include "access/datavec/bm25_position_catalog.h"
#include "access/datavec/bm25_position_eval.h"
#include "access/datavec/bm25_position_expr.h"
#include "access/datavec/bm25_plain_topk.h"
#include "access/datavec/bm25_position_topk.h"
#include "access/datavec/bm25_position_topk_scan.h"
#include "access/heapam.h"
#include "access/tableam.h"
#include "access/transam.h"
#include "access/xlog.h"
#include "catalog/heap.h"
#include "catalog/index.h"
#include "catalog/pg_am.h"
#include "catalog/pg_type.h"
#include "executor/executor.h"
#include "executor/instrument.h"
#include "knl/knl_session.h"
#include "miscadmin.h"
#include "storage/lmgr.h"
#include "utils/memutils.h"
#include "utils/sortsupport.h"

namespace {
using namespace bm25_position;
using SegmentDirectories = std::vector<std::vector<BlockDirectoryEntry>>;
constexpr std::size_t MAX_POSITION_PAGE_CACHES = 64;

std::uint64_t SharedReads()
{
    const auto* usage = u_sess->instr_cxt.pg_buffer_usage;
    return usage == nullptr ? 0 : usage->shared_blks_read;
}

std::uint64_t SharedAccesses()
{
    const auto* usage = u_sess->instr_cxt.pg_buffer_usage;
    return usage == nullptr ? 0 : usage->shared_blks_read + usage->shared_blks_hit;
}

struct SqlOrder {
    SortSupportData score;
    SortSupportData secondary;
    Oid secondaryType;
};

Datum SecondaryDatum(std::int64_t value, Oid type)
{
    switch (type) {
        case INT2OID: return Int16GetDatum(static_cast<int16>(value));
        case INT4OID: return Int32GetDatum(static_cast<int32>(value));
        default: return Int64GetDatum(value);
    }
}

int CompareRows(const RankedRow& a, const RankedRow& b, void* context)
{
    auto& order = *static_cast<SqlOrder*>(context);
    const int score = ApplySortComparator(Float8GetDatum(a.score), a.scoreIsNull,
        Float8GetDatum(b.score), b.scoreIsNull, &order.score);
    return score != 0 ? score : ApplySortComparator(SecondaryDatum(a.secondary.value, order.secondaryType),
        a.secondary.isNull, SecondaryDatum(b.secondary.value, order.secondaryType), b.secondary.isNull,
        &order.secondary);
}

void IndexCorruption(Relation index)
{
    ereport(ERROR, (errcode(ERRCODE_INDEX_CORRUPTED),
        errmsg("invalid positional BM25 postings in index \"%s\"", RelationGetRelationName(index))));
}

class PostingReader final : public KeyCursor, public ScoreCursor {
public:
    PostingReader(Relation index, const SegmentDirectories& directories, ScanCounters& counters,
        const PositionTileSnapshots& tiles, bool cachePositions = false,
        AuxPositionReader* auxiliary = nullptr, const std::string* term = nullptr)
        : index_(index), source_(index, &counters, nullptr, cachePositions, &tiles), counters_(counters),
          auxiliary_(auxiliary), term_(term)
    {
        segments_.reserve(directories.size());
        std::vector<BlockCursor*> readers;
        readers.reserve(directories.size());
        for (const auto& directory : directories) {
            segments_.emplace_back(new BlockCursor(source_, directory, &counters));
            readers.push_back(segments_.back().get());
        }
        merged_.reset(new MergedPostingCursor(readers));
    }

    ScanStep Seek(RowKey target, RowKey& found) override
    {
        CHECK_FOR_INTERRUPTS();
        const auto before = SharedReads();
        const auto result = Check(merged_->Seek(target, found));
        counters_.postingPageReads += SharedReads() - before;
        return result;
    }

    ScanStep Read(RowKey key, TermFrequency& frequency) override
    {
        const auto before = SharedReads();
        const auto result = Check(merged_->Read(key, frequency));
        counters_.postingPageReads += SharedReads() - before;
        return result;
    }

    bool AdvanceShallow(RowKey key, TermRange& result) override
    {
        if (!merged_->AdvanceShallow(key, result)) {
            IndexCorruption(index_);
            return false;
        }
        return true;
    }

    bool ScoreUpper(RowKey key, const ScoringParameters& parameters, double idf, std::uint64_t queryTf,
        RowKey& lastKey, double& upper, ScanCounters* counters) override
    {
        if (!merged_->ScoreUpper(key, parameters, idf, queryTf, lastKey, upper, counters)) {
            IndexCorruption(index_);
            return false;
        }
        return true;
    }

    ScanStep ReadPositions(RowKey key, const TermFrequency& frequency, std::vector<std::uint64_t>& positions)
    {
        const auto before = SharedReads();
        ScanStep result;
        if (auxiliary_ != nullptr) {
            const auto accesses = SharedAccesses();
            result = auxiliary_->Read(key, *term_, frequency.documentLength, positions);
            counters_.postingPageAccesses += SharedAccesses() - accesses;
            if (result != ScanStep::Found || positions.size() != frequency.tf) {
                IndexCorruption(index_);
            }
        } else {
            result = Check(merged_->ReadPositions(key, positions));
        }
        counters_.postingPageReads += SharedReads() - before;
        return result;
    }

private:
    ScanStep Check(ScanStep result)
    {
        if (result == ScanStep::Error) {
            IndexCorruption(index_);
        }
        return result;
    }

    Relation index_;
    RelationPostingSource source_;
    ScanCounters& counters_;
    std::vector<std::unique_ptr<BlockCursor>> segments_;
    std::unique_ptr<MergedPostingCursor> merged_;
    AuxPositionReader* auxiliary_;
    const std::string* term_;
};

struct IndexedTerm {
    std::string text;
    SegmentDirectories directories;
    PositionTileSnapshots tiles;
    std::uint64_t postings = 0;
    std::unique_ptr<PostingReader> exact;
};

struct IndexReader {
    Relation relation;
    StorageRoot root;
    TermDirectory directory;
    std::unique_ptr<AuxPositionReader> auxiliary;
    std::map<std::string, IndexedTerm> terms;
};

std::uint64_t AddCount(std::uint64_t a, std::uint64_t b)
{
    constexpr auto limit = std::numeric_limits<std::uint64_t>::max();
    return b > limit - a ? limit : a + b;
}

struct PhraseTree {
    // Match leaves use a term union/intersection; phrase leaves also verify
    // positions. Branches retain SQL order for admission checks.
    bool leaf = false;
    bool intersection = false;
    bool matchPhrase = false;
    std::uint64_t estimatedRows = 0;
    std::vector<std::pair<std::uint64_t, KeyCursor*>> pendingCursors;
    std::vector<std::unique_ptr<PhraseTree>> children;
    std::vector<std::unique_ptr<PostingReader>> candidates;
    std::vector<PostingReader*> terms;
    std::vector<TermFrequency> frequencies;
    std::vector<std::uint64_t> termFrequencies;
    std::vector<LazyPhraseTerm> phrase;
    LazyPhraseScratch phraseScratch;
    std::unique_ptr<BooleanCursor> keys;
    PreparedPositionQuery query{};

    struct LoadContext {
        PhraseTree* tree;
        RowKey row;
    };

    static ScanStep LoadPositions(void* opaque, std::size_t term, std::vector<std::uint64_t>& result)
    {
        const auto& context = *static_cast<LoadContext*>(opaque);
        return context.tree->terms[term]->ReadPositions(context.row, context.tree->frequencies[term], result);
    }

    bool Matches(RowKey row)
    {
        if (estimatedRows == 0) {
            return false;
        }
        if (leaf) {
            if (!matchPhrase) {
                for (auto* term : terms) {
                    TermFrequency frequency{};
                    if ((term->Read(row, frequency) == ScanStep::Found) != intersection) {
                        return !intersection;
                    }
                }
                return intersection;
            }
            for (std::size_t i = 0; i < terms.size(); ++i) {
                if (terms[i]->Read(row, frequencies[i]) != ScanStep::Found) {
                    return false;
                }
                termFrequencies[i] = frequencies[i].tf;
            }
            LoadContext context{this, row};
            return MatchOrderedPhraseLazy(phrase, termFrequencies, LoadPositions, &context, phraseScratch);
        }
        for (const auto& child : children) {
            if (child->Matches(row) != intersection) {
                return !intersection;
            }
        }
        return intersection;
    }
};

class PositionAdmission final : public AdmissionFilter {
public:
    PositionAdmission(ExtensiblePlanState* state, PhraseTree& phrase, AttrNumber secondary, Oid secondaryType,
        IndexScanDesc fetch,
        bool verifyIndexedPhrases, ScanCounters& counters)
        : state_(state), phrase_(phrase), secondary_(secondary), secondaryType_(secondaryType), fetch_(fetch),
          verifyIndexedPhrases_(verifyIndexedPhrases), counters_(counters)
    {}

    ScanStep Check(RowKey row, SecondaryKey& secondary) override
    {
        CHECK_FOR_INTERRUPTS();
        auto* plan = &state_->ss.ps;
        auto* econtext = plan->ps_ExprContext;
        auto* slot = state_->ss.ss_ScanTupleSlot;
        ++counters_.heapFetches;
        const auto before = SharedReads();
        const bool visible = Bm25FetchPositionHeapTuple(state_->ss.ss_currentRelation, plan->state->es_snapshot,
            row, slot, fetch_, true);
        counters_.heapPageReads += SharedReads() - before;
        if (!visible) {
            return ScanStep::End;
        }
        econtext->ecxt_scantuple = slot;
        const bool accepted = ExecQual(plan->qual, econtext) && (!verifyIndexedPhrases_ || phrase_.Matches(row));
        if (accepted) {
            const Datum value = tableam_tslot_getattr(slot, secondary_, &secondary.isNull);
            secondary.value = secondary.isNull ? 0 : secondaryType_ == INT2OID ? DatumGetInt16(value) :
                secondaryType_ == INT4OID ? DatumGetInt32(value) : DatumGetInt64(value);
        }
        ExecClearTuple(slot);
        econtext->ecxt_scantuple = NULL;
        ResetExprContext(econtext);
        return accepted ? ScanStep::Found : ScanStep::End;
    }

private:
    ExtensiblePlanState* state_;
    PhraseTree& phrase_;
    AttrNumber secondary_;
    Oid secondaryType_;
    IndexScanDesc fetch_;
    bool verifyIndexedPhrases_;
    ScanCounters& counters_;
};

struct ScanAttempt {
    MemoryContextCallback callback;
    std::vector<Relation> openedIndexes;
    std::vector<Relation> guardedIndexes;
    std::vector<std::unique_ptr<IndexReader>> indexes;
    std::unique_ptr<PhraseTree> phrase;
    std::vector<PreparedPositionQuery> scoreQueries;
    ScoreExpression scores;
    TopKScratch scratch;
};

void DestroyScanAttempt(std::shared_ptr<void> handle)
{
    static_cast<ScanAttempt*>(handle.get())->~ScanAttempt();
}

bool EligibleIndex(Relation index, Relation heap, Snapshot snapshot)
{
    if (index->rd_rel->relkind != RELKIND_INDEX || index->rd_rel->relam != BM25_AM_OID ||
        index->rd_index == NULL || index->rd_index->indrelid != RelationGetRelid(heap) ||
        !IndexIsValid(index->rd_index) || !GetIndexVisibleStateByTuple(index->rd_indextuple) ||
        !GetIndexEnableStateByTuple(index->rd_indextuple) ||
        !Bm25HasPositions(index) || !RelationIsPermanent(index) ||
        RelationIsPartitioned(index) || RelationIsPartition(index) ||
        RelationIsBucket(index) || RelationIsSegmentTable(index) || RELATION_OWN_BUCKET(index) ||
        index->rd_index->indnatts != 1 || IndexRelationGetNumberOfKeyAttributes(index) != 1 ||
        index->rd_index->indkey.values[0] <= 0 || RelationGetDescr(index)->attrs[0].atttypid != TEXTOID ||
        RelationGetIndexPredicate(index) != NIL || RelationGetIndexExpressions(index) != NIL) {
        return false;
    }
    if (index->rd_index->indcheckxmin) {
        const TransactionId xmin = HeapTupleGetRawXmin(index->rd_indextuple);
        if (!TransactionIdPrecedes(xmin, snapshot->xmin)) {
            const CommitSeqNo csn = TransactionIdGetCommitSeqNo(xmin, false, true, false, NULL);
            if (!COMMITSEQNO_IS_COMMITTED(csn) || csn >= snapshot->snapshotcsn) {
                return false;
            }
        }
    }
    return true;
}

class PrepareScan {
public:
    PrepareScan(ScanAttempt& attempt, ExtensiblePlanState* state, bool verifyIndexedPhrases, ScanCounters& counters,
        Bm25PositionScanDiagnostic& diagnostic)
        : attempt_(attempt), state_(state), heap_(state->ss.ss_currentRelation),
          snapshot_(state->ss.ps.state->es_snapshot), verifyIndexedPhrases_(verifyIndexedPhrases), counters_(counters),
          diagnostic_(diagnostic)
    {}

    bool OpenIndexes(List* indexOids)
    {
        if (snapshot_ == NULL || snapshot_->satisfies != SNAPSHOT_MVCC || snapshot_->regd_count == 0 ||
            snapshot_->takenDuringRecovery || RecoveryInProgress() || heap_ == NULL ||
            !RelationIsRelation(heap_) || !RelationIsPermanent(heap_) || !RelationIsRowFormat(heap_) ||
            !RelationIsAstoreFormat(heap_) || RelationIsPartitioned(heap_) || RelationIsPartition(heap_) ||
            RelationIsBucket(heap_) || RelationIsSegmentTable(heap_) || RELATION_OWN_BUCKET(heap_) ||
            state_->ss.ps.state->es_epqTuple != NULL || state_->ss.ps.state->es_epqTupleSlot != NULL) {
            return Fail("unsupported relation or MVCC snapshot");
        }
        attempt_.openedIndexes.reserve(list_length(indexOids));
        attempt_.guardedIndexes.reserve(list_length(indexOids));
        ListCell* lc = NULL;
        foreach (lc, indexOids) {
            Relation index = try_relation_open(lfirst_oid(lc), AccessShareLock);
            if (index == NULL) {
                return Fail("planned positional BM25 index is unavailable");
            }
            attempt_.openedIndexes.push_back(index);
            if (!EligibleIndex(index, heap_, snapshot_)) {
                return Fail("planned positional BM25 index is not eligible for the snapshot");
            }
            std::int64_t version = 0;
            std::int64_t binding = 0;
            const AttrNumber attr = index->rd_index->indkey.values[0];
            if (!ResolveColumnAnalyzer(heap_, attr, snapshot_, &binding) ||
                !ResolveIndexAnalyzer(index, snapshot_, &version) || binding != version) {
                return Fail("planned positional BM25 index no longer matches the column analyzer");
            }
            ReportSource(attr, version, 0);
            attempt_.indexes.emplace_back(new IndexReader{});
            auto& reader = *attempt_.indexes.back();
            reader.relation = index;
            const Oid auxiliaryId = Bm25FindAuxIndex(index, BM25_AUX_POSITION_V2, true);
            if (OidIsValid(auxiliaryId)) {
                Relation auxiliary = index_open(auxiliaryId, AccessShareLock);
                attempt_.openedIndexes.push_back(auxiliary);
                reader.auxiliary.reset(new AuxPositionReader(auxiliary, &counters_));
            }
            if (PositionOnlineReclaimEnabled(index)) {
                LockPage(index, POSITION_RECYCLE_GUARD_BLOCK, ShareLock);
                attempt_.guardedIndexes.push_back(index);
            }
            const auto before = SharedReads();
            reader.root = ReadPositionRoot(index, &counters_);
            if (!ReadPositionTermDirectory(index, reader.root, reader.directory, &counters_) ||
                reader.directory.analyzerVersion != static_cast<std::uint64_t>(version)) {
                IndexCorruption(index);
            }
            counters_.directoryPageReads += SharedReads() - before;
        }
        return !attempt_.indexes.empty() || Fail("no usable positional BM25 index");
    }

    bool BuildPhrase(Node* expr, PhraseTree& phrase)
    {
        auto& cursors = phrase.pendingCursors;
        if (IsA(expr, Bm25PositionExpr)) {
            phrase.leaf = true;
            auto* leaf = (Bm25PositionExpr*)expr;
            if (!IsBm25MatchFunction(leaf->funcid)) {
                return Fail("unsupported positional BM25 predicate");
            }
            phrase.matchPhrase = leaf->funcid == BM25_MATCH_PHRASE_PROC_OID;
            bool isNull = false;
            IndexReader* index = nullptr;
            if (!GetQuery(leaf, false, phrase.query, isNull, &index, &phrase.intersection)) {
                return false;
            }
            const auto& terms = phrase.query.terms;
            if (!isNull && !terms.terms.empty()) {
                for (const auto& term : terms.terms) {
                    auto& entry = GetTerm(*index, term.text);
                    if (!phrase.intersection && entry.postings == 0) {
                        continue;
                    }
                    phrase.candidates.emplace_back(new PostingReader(index->relation, entry.directories, counters_,
                        entry.tiles));
                    if (verifyIndexedPhrases_) {
                        phrase.terms.push_back(GetExactReader(*index, entry, phrase.matchPhrase));
                    }
                    cursors.emplace_back(entry.postings, phrase.candidates.back().get());
                }
                if (verifyIndexedPhrases_ && phrase.matchPhrase) {
                    phrase.frequencies.resize(terms.terms.size());
                    phrase.termFrequencies.resize(terms.terms.size());
                    for (const auto& occurrence : terms.phrase) {
                        phrase.phrase.push_back(LazyPhraseTerm{occurrence.position, occurrence.termIndex});
                    }
                }
            }
        } else {
            if (!IsA(expr, BoolExpr)) {
                return Fail("unsupported positional BM25 predicate");
            }
            auto* boolean = (BoolExpr*)expr;
            if (boolean->boolop != AND_EXPR && boolean->boolop != OR_EXPR) {
                return Fail("unsupported positional BM25 predicate");
            }
            phrase.intersection = boolean->boolop == AND_EXPR;
            ListCell* lc = NULL;
            foreach (lc, boolean->args) {
                phrase.children.emplace_back(new PhraseTree());
                auto& child = *phrase.children.back();
                if (!BuildPhrase((Node*)lfirst(lc), child)) {
                    return false;
                }
                cursors.emplace_back(child.estimatedRows, child.keys.get());
            }
        }
        if (phrase.intersection && !cursors.empty()) {
            std::stable_sort(cursors.begin(), cursors.end(),
                [](const std::pair<std::uint64_t, KeyCursor*>& a,
                    const std::pair<std::uint64_t, KeyCursor*>& b) { return a.first < b.first; });
            phrase.estimatedRows = cursors.front().first;
        }
        std::vector<KeyCursor*> keys;
        for (const auto& cursor : cursors) {
            keys.push_back(cursor.second);
            if (!phrase.intersection) {
                phrase.estimatedRows = AddCount(phrase.estimatedRows, cursor.first);
            }
        }
        phrase.keys.reset(new BooleanCursor(
            phrase.intersection ? BooleanCursor::Operation::Intersection : BooleanCursor::Operation::Union, keys));
        return true;
    }

    bool BuildScores(Node* score, std::size_t depth = 0)
    {
        auto& expression = attempt_.scores;
        if (score == NULL || depth >= MAX_SCORE_GROUPS) {
            return Fail("unsupported positional BM25 score expression");
        }
        if (IsA(score, OpExpr)) {
            auto* plus = (OpExpr*)score;
            if (plus->opno != BM25_POSITION_FLOAT8_ADD_OP || list_length(plus->args) != 2) {
                return Fail("unsupported positional BM25 score expression");
            }
            if (!BuildScores((Node*)linitial(plus->args), depth + 1) ||
                !BuildScores((Node*)lsecond(plus->args), depth + 1)) {
                return false;
            }
            expression.ops.push_back(SCORE_ADD);
            return true;
        }
        if (!IsA(score, Bm25PositionExpr) || expression.groups.size() == MAX_SCORE_GROUPS ||
            ((Bm25PositionExpr*)score)->funcid != BM25_POSITION_SCORE_PROC_OID) {
            return Fail("unsupported positional BM25 score expression");
        }
        expression.ops.push_back(expression.groups.size());
        attempt_.scoreQueries.emplace_back();
        auto& query = attempt_.scoreQueries.back();
        expression.groups.emplace_back();
        auto& group = expression.groups.back();
        // Empty analyzed queries score zero without consulting the corpus.
        group.parameters = ScoringParameters{0.0, 0.0, 1.0};
        IndexReader* index = nullptr;
        if (!GetQuery((Bm25PositionExpr*)score, true, query, group.nullQuery, &index)) {
            return false;
        }
        if (group.nullQuery || query.terms.terms.empty()) {
            return true;
        }
        group.parameters = query.parameters;
        for (std::size_t i = 0; i < query.terms.terms.size(); ++i) {
            const auto& term = query.terms.terms[i];
            auto& entry = GetTerm(*index, term.text);
            // Missing terms contribute exactly zero, including when an OR leaf
            // still supplies candidates through other words.
            if (entry.postings == 0) {
                continue;
            }
            group.terms.push_back(ScoreTerm{GetExactReader(*index, entry, false), query.idf[i],
                term.positions.size()});
        }
        return true;
    }

    const char* Reason() const
    {
        return reason_;
    }

private:
    void ReportSource(AttrNumber attribute, std::int64_t analyzer, std::int64_t stats,
        Oid statsIndex = InvalidOid)
    {
        for (int i = 0; i < diagnostic_.sourceCount; ++i) {
            auto& source = diagnostic_.sources[i];
            if (source.attribute == attribute && source.analyzer == analyzer) {
                if (stats != 0) {
                    source.stats = stats;
                    source.statsIndex = statsIndex;
                }
                return;
            }
        }
        if (diagnostic_.sourceCount < Bm25PositionScanDiagnostic::MAX_SOURCES) {
            diagnostic_.sources[diagnostic_.sourceCount++] = {attribute, analyzer, stats, statsIndex};
        }
    }

    bool Fail(const char* reason)
    {
        reason_ = reason;
        return false;
    }

    bool GetQuery(Bm25PositionExpr* expr, bool score, PreparedPositionQuery& prepared,
        bool& isNull, IndexReader** index, bool* intersection = nullptr)
    {
        auto* plan = &state_->ss.ps;
        auto* econtext = plan->ps_ExprContext;
        Bm25CheckPositionExprExecute(expr->funcid);
        if (intersection != nullptr) {
            *intersection = expr->funcid == BM25_MATCH_PHRASE_PROC_OID;
            if (expr->matchMode != NULL) {
                ExprState* modeInput = ExecInitExprByRecursion(expr->matchMode, plan);
                const Datum mode = ExecEvalExprSwitchContext(modeInput, econtext, &isNull);
                const bool valid = isNull || Bm25ParseMatchMode(mode, intersection);
                ResetExprContext(econtext);
                if (!valid) {
                    // Let the ordinary plan raise for invalid modes only when
                    // the SQL expression is actually evaluated on a row.
                    return Fail("invalid BM25 match mode");
                }
                if (isNull) {
                    return true;
                }
            }
        }
        ExprState* input = ExecInitExprByRecursion(expr->query, plan);
        const Datum query = ExecEvalExprSwitchContext(input, econtext, &isNull);
        if (isNull) {
            ResetExprContext(econtext);
            return true;
        }
        std::int64_t version = 0;
        if (!ResolveColumnAnalyzer(heap_, expr->attno, snapshot_, &version)) {
            return Fail("no analyzer bound to the indexed column");
        }
        for (const auto& reader : attempt_.indexes) {
            if (reader->relation->rd_index->indkey.values[0] == expr->attno &&
                reader->directory.analyzerVersion == static_cast<std::uint64_t>(version)) {
                *index = reader.get();
                break;
            }
        }
        if (*index == nullptr) {
            return Fail("no usable positional BM25 index for the bound analyzer");
        }
        if (score && !CanUseSharedCorpus(heap_, expr->attno)) {
            return Fail("no authorized shared BM25 corpus");
        }
        // Tokenize first. A positional index with metapage statistics can
        // provide BM25 parameters directly, while legacy indexes retain the
        // published catalog path.
        prepared = PreparePositionQuery(plan->state, expr, query, false);
        Oid statsIndex = InvalidOid;
        if (score && !prepared.terms.terms.empty()) {
            CorpusStats corpus{};
            if (ReadColumnIndexCorpus(heap_, expr->attno, snapshot_, prepared.analyzer,
                prepared.terms, RelationGetRelid((*index)->relation), &corpus, &statsIndex)) {
                IndexReader* selected = nullptr;
                for (const auto& reader : attempt_.indexes) {
                    if (RelationGetRelid(reader->relation) == statsIndex) {
                        selected = reader.get();
                        break;
                    }
                }
                if (selected == nullptr) {
                    return Fail("selected BM25 statistics index is not available to the native scan");
                }
                *index = selected;
                prepared = BindPositionIndexCorpus(plan->state, expr, query, statsIndex, corpus, &counters_);
            } else {
                prepared = PreparePositionQuery(plan->state, expr, query, true, true);
            }
        }
        ResetExprContext(econtext);
        if (score && !prepared.terms.terms.empty() && prepared.statsVersion == 0) {
            return Fail("no published BM25 corpus statistics in the statement snapshot");
        }
        ReportSource(expr->attno, prepared.analyzer.version, prepared.statsVersion, prepared.statsIndex);
        return true;
    }

    PostingReader* GetExactReader(IndexReader& index, IndexedTerm& term, bool cachePositions)
    {
        // Exact row reads do not consume the independent forward-only candidate cursor.
        if (term.exact == nullptr) {
            const bool cache = cachePositions && term.postings != 0 && positionPageCaches_ < MAX_POSITION_PAGE_CACHES;
            term.exact.reset(new PostingReader(index.relation, term.directories, counters_, term.tiles, cache,
                index.auxiliary.get(), &term.text));
            positionPageCaches_ += cache;
        }
        return term.exact.get();
    }

    IndexedTerm& GetTerm(IndexReader& index, const std::string& term)
    {
        const auto inserted = index.terms.emplace(term, IndexedTerm{});
        auto& result = inserted.first->second;
        if (inserted.second) {
            result.text = term;
            const auto before = SharedReads();
            if (!LoadPositionTermSegments(index.relation, index.root, index.directory, term, result.directories,
                &counters_, &result.tiles)) {
                IndexCorruption(index.relation);
            }
            counters_.directoryPageReads += SharedReads() - before;
            for (const auto& segment : result.directories) {
                for (const auto& block : segment) {
                    result.postings = AddCount(result.postings, block.header.postingCount);
                }
            }
        }
        return result;
    }

    ScanAttempt& attempt_;
    ExtensiblePlanState* state_;
    Relation heap_;
    Snapshot snapshot_;
    bool verifyIndexedPhrases_;
    ScanCounters& counters_;
    Bm25PositionScanDiagnostic& diagnostic_;
    std::size_t positionPageCaches_ = 0;
    const char* reason_ = NULL;
};
} // namespace

namespace bm25_position {
bool TryLockPositionRecycle(Relation index)
{
    if (!PositionOnlineReclaimEnabled(index)) {
        return false;
    }
    LOCKTAG tag;
    const auto& id = index->rd_lockInfo.lockRelId;
    SET_LOCKTAG_PAGE(tag, id.dbId, id.relId, id.bktId, POSITION_RECYCLE_GUARD_BLOCK);
    // Heavyweight locks do not conflict with other locks held by this backend.
    // A nested writer must not recycle pages under an outer TopK scan.
    return !CheckLock(&tag, ShareLock, false) && !CheckLock(&tag, ExclusiveLock, false) &&
        ConditionalLockPage(index, POSITION_RECYCLE_GUARD_BLOCK, ExclusiveLock);
}

void UnlockPositionRecycle(Relation index)
{
    UnlockPage(index, POSITION_RECYCLE_GUARD_BLOCK, ExclusiveLock);
}
} // namespace bm25_position

bool Bm25ReadPositionTopK(ExtensiblePlanState* state, MemoryContext attemptContext,
    const bm25_position::TopKOptions& options, std::vector<bm25_position::RankedRow>& rows,
    bm25_position::ScanCounters& counters, Bm25PositionScanDiagnostic& diagnostic,
    const char** fallbackReason)
{
    counters = {};
    const auto* dispatchedPlan = (const ExtensiblePlan*)state->ss.ps.plan;
    if (list_length(dispatchedPlan->extensible_private) > BM25_PLAN_PLAIN_INDEX &&
        intVal(list_nth(dispatchedPlan->extensible_private, BM25_PLAN_PLAIN_INDEX)) != 0) {
        return Bm25ReadPlainLikeTopK(state, attemptContext, options, rows, counters, diagnostic, fallbackReason);
    }
    try {
        MemoryContext work = AllocSetContextCreate(attemptContext, "BM25 Position Posting Readers",
            ALLOCSET_DEFAULT_SIZES);
        MemoryContext previous = MemoryContextSwitchTo(work);
        auto* attempt = new (palloc(sizeof(ScanAttempt))) ScanAttempt{};
        attempt->callback.func = DestroyScanAttempt;
        attempt->callback.arg = std::shared_ptr<void>(std::shared_ptr<void>(), attempt);
        MemoryContextRegisterResetCallback(work, &attempt->callback);

        const auto* plan = (const ExtensiblePlan*)state->ss.ps.plan;
        auto* indexes = (List*)linitial(plan->extensible_private);
        const auto secondary = static_cast<AttrNumber>(intVal(list_nth(plan->extensible_private,
            BM25_PLAN_SECONDARY_ATTNO)));
        const Oid secondaryType = intVal(list_nth(plan->extensible_private, BM25_PLAN_SECONDARY_TYPE));
        const bool verifyIndexedPhrases = intVal(list_nth(plan->extensible_private, BM25_PLAN_RECHECK)) == 0;
        PrepareScan prep(*attempt, state, verifyIndexedPhrases, counters, diagnostic);
        attempt->phrase.reset(new PhraseTree());
        bool ok = prep.OpenIndexes(indexes) &&
            prep.BuildPhrase((Node*)linitial(plan->extensible_exprs), *attempt->phrase) &&
            prep.BuildScores((Node*)lsecond(plan->extensible_exprs));
        if (ok) {
            const auto* sort = (const Sort*)linitial(plan->extensible_plans);
            SqlOrder order{};
            order.secondaryType = secondaryType;
            order.score.ssup_cxt = order.secondary.ssup_cxt = work;
            order.score.ssup_collation = sort->collations[0];
            order.secondary.ssup_collation = sort->collations[1];
            order.score.ssup_nulls_first = options.scoreNullsFirst;
            order.secondary.ssup_nulls_first = options.secondaryNullsFirst;
            PrepareSortSupportFromOrderingOp(sort->sortOperators[0], &order.score);
            PrepareSortSupportFromOrderingOp(sort->sortOperators[1], &order.secondary);
            TopKOptions sqlOptions = options;
            sqlOptions.compare = CompareRows;
            sqlOptions.compareContext = &order;
            // Do not skip evaluation of residual SQL qualifiers.
            sqlOptions.allowScorePrecheck = verifyIndexedPhrases && state->ss.ps.qual == NIL;
            IndexScanDesc fetch = Bm25PositionCreateFetch(work);
            PositionAdmission admission(state, *attempt->phrase, secondary, secondaryType, fetch,
                verifyIndexedPhrases, counters);
            ok = CollectTopK(*attempt->phrase->keys, admission, attempt->scores, sqlOptions, rows, &counters,
                &attempt->scratch);
            // On ERROR the resource owner releases the pin.
            Bm25PositionReleaseFetchBuffer(fetch);
        }
        // Dispose of the posting cursors before allowing any retired page to be reused.
        // ERROR paths release the guards with the transaction's other heavyweight locks.
        attempt->phrase.reset();
        attempt->indexes.clear();
        for (auto index : attempt->guardedIndexes) {
            UnlockPage(index, POSITION_RECYCLE_GUARD_BLOCK, ShareLock);
        }
        for (auto index : attempt->openedIndexes) {
            relation_close(index, AccessShareLock);
        }
        ExecClearTuple(state->ss.ss_ScanTupleSlot);
        ResetExprContext(state->ss.ps.ps_ExprContext);
        *fallbackReason = ok ? NULL : (prep.Reason() != NULL ? prep.Reason() : "unsupported BM25 ranking");
        MemoryContextSwitchTo(previous);
        MemoryContextDelete(work);
        return ok;
    } catch (const std::bad_alloc&) {
        ereport(ERROR, (errcode(ERRCODE_OUT_OF_MEMORY), errmsg("out of memory scanning positional BM25 indexes")));
    }
    pg_unreachable();
}
