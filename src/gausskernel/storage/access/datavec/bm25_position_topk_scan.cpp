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
#include "access/datavec/bm25_position_am.h"
#include "access/datavec/bm25_position_catalog.h"
#include "access/datavec/bm25_position_eval.h"
#include "access/datavec/bm25_position_expr.h"
#include "access/datavec/bm25_position_topk.h"
#include "access/datavec/bm25_position_topk_scan.h"
#include "access/heapam.h"
#include "access/tableam.h"
#include "access/transam.h"
#include "access/tuptoaster.h"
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

std::uint64_t WorkMemoryLimit()
{
    const auto kib = u_sess->attr.attr_memory.work_mem;
    return kib <= 0 ? 0 : ScanMemoryProduct(static_cast<std::uint64_t>(kib), 1024);
}

std::uint64_t SharedReads()
{
    const auto* usage = u_sess->instr_cxt.pg_buffer_usage;
    return usage == nullptr ? 0 : usage->shared_blks_read;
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
        const PositionTileSnapshots& tiles, bool cachePositions = false)
        : index_(index), source_(index, &counters, nullptr, cachePositions, &tiles), counters_(counters)
    {
        // Each segment retains its last decoded key/stat arrays and byte
        // scratch. Use its actual block headers, including decoder old/new
        // buffers, rather than charging the global maximum block size.
        std::uint64_t bytes = sizeof(PostingReader) * 2;
        std::uint64_t packedBytes = 0;
        for (const auto& directory : directories) {
            std::uint64_t postings = 0;
            std::uint64_t stream = 0;
            for (const auto& block : directory) {
                const auto& h = block.header;
                postings = std::max(postings, static_cast<std::uint64_t>(h.postingCount));
                stream = std::max(stream, static_cast<std::uint64_t>(
                    std::max(h.keyBytes, std::max(h.statsBytes, h.positionBytes))));
                if (PositionAddressSlot(block.block) != 0) {
                    const auto payload = ScanMemorySum(BM25_POSITION_BLOCK_HEADER_SIZE,
                        ScanMemorySum(h.keyBytes, ScanMemorySum(h.statsBytes, h.positionBytes)));
                    packedBytes = std::max(packedBytes, payload);
                }
            }
            const auto arrays = ScanMemoryProduct(postings, sizeof(RowKey) + sizeof(PostingBlockRowStats));
            bytes = ScanMemorySum(bytes, ScanMemoryProduct(2, ScanMemorySum(arrays, stream)));
            // BlockCursor, union state, independent impact memo, pointer
            // vectors and constructor temporaries for this segment.
            bytes = ScanMemorySum(bytes, 2 * (sizeof(BlockCursor) + 192 + 4 * sizeof(void*)));
        }
        bytes = ScanMemorySum(bytes, ScanMemoryProduct(2, packedBytes));
        bytes = ScanMemorySum(bytes, cachePositions ? 8192 : 0);
        ChargeScanMemory(&counters, bytes);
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
        // Consecutive pre-Seek skips may never call this reader's Seek.
        CHECK_FOR_INTERRUPTS();
        if (!merged_->ScoreUpper(key, parameters, idf, queryTf, lastKey, upper, counters)) {
            IndexCorruption(index_);
            return false;
        }
        return true;
    }

    ScanStep ReadPositions(RowKey key, std::vector<std::uint64_t>& positions)
    {
        const auto before = SharedReads();
        const auto result = Check(merged_->ReadPositions(key, positions));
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
};

struct IndexedTerm {
    SegmentDirectories directories;
    PositionTileSnapshots tiles;
    std::uint64_t postings = 0;
    std::uint64_t maxTf = 0;
    bool disjointTree = false;
    std::unique_ptr<PostingReader> exact;
};

struct IndexReader {
    Relation relation;
    StorageRoot root;
    TermDirectory directory;
    std::map<std::string, IndexedTerm> terms;
    std::map<std::string, bool> presentTerms;
    PositionCorpusStats corpus;
    bool corpusChecked = false;
};

std::uint64_t AddCount(std::uint64_t a, std::uint64_t b)
{
    constexpr auto limit = std::numeric_limits<std::uint64_t>::max();
    return b > limit - a ? limit : a + b;
}

struct PhraseTree {
    // Term leaves use a union/intersection. Phrase leaves also verify positions.
    bool leaf = false;
    bool intersection = false;
    bool matchPhrase = false;
    bool definitelyEmpty = false;
    IndexReader* index = nullptr;
    std::uint64_t estimatedRows = 0;
    std::vector<std::pair<std::uint64_t, KeyCursor*>> pendingCursors;
    std::vector<std::unique_ptr<PhraseTree>> children;
    std::vector<std::unique_ptr<PostingReader>> candidates;
    std::vector<PostingReader*> terms;
    std::vector<std::vector<std::uint64_t>> termPositions;
    std::vector<PhraseTerm> phrase;
    std::unique_ptr<BooleanCursor> keys;
    PreparedPositionQuery query{};
    ScanCounters* counters = nullptr;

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
            {
                ScopedScanTimer timer(counters, ScanTiming::PositionRead);
                for (std::size_t i = 0; i < terms.size(); ++i) {
                    if (terms[i]->ReadPositions(row, termPositions[i]) != ScanStep::Found) {
                        return false;
                    }
                }
            }
            ScopedScanTimer timer(counters, ScanTiming::PositionMatch);
            return MatchOrderedPhrase(phrase);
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
    PositionAdmission(ExtensiblePlanState* state, Relation heap, PhraseTree& phrase, AttrNumber secondary,
        Oid secondaryType, IndexScanDesc fetch,
        bool verifyIndexedPhrases, ScanCounters& counters)
        : state_(state), heap_(heap), phrase_(phrase), secondary_(secondary), secondaryType_(secondaryType), fetch_(fetch),
          verifyIndexedPhrases_(verifyIndexedPhrases), counters_(counters)
    {}

    ScanStep Check(RowKey row, SecondaryKey& secondary) override
    {
        CHECK_FOR_INTERRUPTS();
        auto* plan = &state_->ss.ps;
        auto* econtext = plan->ps_ExprContext;
        auto* slot = state_->ss.ss_ScanTupleSlot;
        bool accepted = false;
        {
            ScopedScanTimer timer(&counters_, ScanTiming::HeapQual);
            ++counters_.heapFetches;
            const auto before = SharedReads();
            const bool visible = Bm25FetchPositionHeapTuple(heap_, plan->state->es_snapshot,
                row, slot, fetch_, true);
            counters_.heapPageReads += SharedReads() - before;
            if (!visible) {
                return ScanStep::End;
            }
            econtext->ecxt_scantuple = slot;
            accepted = ExecQual(plan->qual, econtext);
        }
        accepted = accepted && (!verifyIndexedPhrases_ || phrase_.Matches(row));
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
    Relation heap_;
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
    struct IndexPartition {
        Relation parent;
        Partition part;
        Relation leaf;
    };
    std::vector<IndexPartition> indexPartitions;
    std::vector<std::unique_ptr<IndexReader>> indexes;
    std::unique_ptr<PhraseTree> phrase;
    std::vector<PreparedPositionQuery> scoreQueries;
    ScoreExpression scores;
    TopKScratch scratch;
    CorpusStats corpusScratch{};
    ScanMemoryBudget memory{0};
};

void DestroyScanAttempt(std::shared_ptr<void> handle)
{
    static_cast<ScanAttempt*>(handle.get())->~ScanAttempt();
}

bool EligibleIndex(Relation index, Relation heap, Snapshot snapshot)
{
    if (index->rd_rel->relkind != RELKIND_INDEX || index->rd_rel->relam != BM25_AM_OID ||
        index->rd_index == NULL || index->rd_index->indrelid != RelationGetRelid(heap) ||
        !IndexIsValid(index->rd_index) || !index->rd_index->indisready ||
        !GetIndexVisibleStateByTuple(index->rd_indextuple) ||
        !GetIndexEnableStateByTuple(index->rd_indextuple) ||
        !Bm25HasPositions(index) || !RelationIsPermanent(index) ||
        RelationIsPartition(index) ||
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
    PrepareScan(ScanAttempt& attempt, ExtensiblePlanState* state, Relation heap, bool verifyIndexedPhrases,
        ScanCounters& counters, Bm25PositionScanDiagnostic& diagnostic)
        : attempt_(attempt), state_(state), heap_(heap), logicalHeap_(state->ss.ss_currentRelation),
          snapshot_(state->ss.ps.state->es_snapshot), verifyIndexedPhrases_(verifyIndexedPhrases), counters_(counters),
          diagnostic_(diagnostic)
    {}

    bool OpenIndexes(List* indexOids)
    {
        if (snapshot_ == NULL || snapshot_->satisfies != SNAPSHOT_MVCC || snapshot_->regd_count == 0 ||
            snapshot_->takenDuringRecovery || RecoveryInProgress() || heap_ == NULL ||
            !RelationIsRelation(heap_) || !RelationIsPermanent(heap_) || !RelationIsRowFormat(heap_) ||
            !RelationIsAstoreFormat(heap_) || RelationIsPartitioned(heap_) ||
            RelationIsBucket(heap_) || RelationIsSegmentTable(heap_) || RELATION_OWN_BUCKET(heap_) ||
            state_->ss.ps.state->es_epqTuple != NULL || state_->ss.ps.state->es_epqTupleSlot != NULL) {
            return Fail("unsupported relation or MVCC snapshot");
        }
        ChargeScanMemory(&counters_, ScanMemoryProduct(static_cast<std::uint64_t>(list_length(indexOids)),
            2 * (2 * sizeof(Relation) + sizeof(std::unique_ptr<IndexReader>))));
        attempt_.openedIndexes.reserve(list_length(indexOids));
        attempt_.indexPartitions.reserve(list_length(indexOids));
        attempt_.guardedIndexes.reserve(list_length(indexOids));
        attempt_.indexes.reserve(list_length(indexOids));
        ListCell* lc = NULL;
        foreach (lc, indexOids) {
            Relation index = try_relation_open(lfirst_oid(lc), AccessShareLock);
            if (index == NULL) {
                return Fail("planned positional BM25 index is unavailable");
            }
            attempt_.openedIndexes.push_back(index);
            const bool partitioned = heap_ != logicalHeap_;
            if (RelationIsPartitioned(index) != partitioned || !EligibleIndex(index, logicalHeap_, snapshot_)) {
                return Fail("planned positional BM25 index is not eligible for the snapshot");
            }
            std::int64_t version = 0;
            std::int64_t binding = 0;
            const AttrNumber attr = index->rd_index->indkey.values[0];
            if (!ResolveColumnAnalyzer(logicalHeap_, attr, snapshot_, &binding) ||
                !ResolveIndexAnalyzer(index, snapshot_, &version) || binding != version) {
                return Fail("planned positional BM25 index no longer matches the column analyzer");
            }
            if (partitioned) {
                const Oid leafOid = FindPositionIndexPartition(RelationGetRelid(index), RelationGetRelid(heap_));
                Partition part = OidIsValid(leafOid) ? tryPartitionOpen(index, leafOid, AccessShareLock) : NULL;
                if (part == NULL) {
                    return Fail("planned positional BM25 index partition is unavailable");
                }
                attempt_.indexPartitions.push_back({index, part, NULL});
                auto& entry = attempt_.indexPartitions.back();
                if (!part->pd_part->indisusable || part->pd_part->indextblid != RelationGetRelid(heap_)) {
                    return Fail("planned positional BM25 index partition is unusable");
                }
                index = entry.leaf = partitionGetRelation(entry.parent, part);
            }
            ReportSource(attr, version, 0);
            ChargeScanMemory(&counters_, 2 * sizeof(IndexReader) + 512);
            attempt_.indexes.emplace_back(new IndexReader{});
            auto& reader = *attempt_.indexes.back();
            reader.relation = index;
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
        // Prepare each query exactly once before opening any posting tree.
        // In particular, an empty later AND branch must not make us capture
        // every leaf of an earlier common word first.
        return PreparePhrase(expr, phrase) && BuildPhraseReaders(phrase);
    }

    bool PreparePhrase(Node* expr, PhraseTree& phrase)
    {
        phrase.counters = &counters_;
        if (IsA(expr, Bm25PositionExpr)) {
            phrase.leaf = true;
            auto* leaf = (Bm25PositionExpr*)expr;
            if (!IsBm25MatchFunction(leaf->funcid)) {
                return Fail("unsupported positional BM25 predicate");
            }
            phrase.matchPhrase = leaf->funcid == BM25_MATCH_PHRASE_PROC_OID;
            bool isNull = false;
            if (!GetQuery(leaf, false, phrase.query, isNull, &phrase.index, true, &phrase.intersection)) {
                return false;
            }
            const auto& terms = phrase.query.terms;
            phrase.definitelyEmpty = isNull || terms.terms.empty();
            if (phrase.intersection && !phrase.definitelyEmpty) {
                for (const auto& term : terms.terms) {
                    if (!TermMayExist(*phrase.index, term.text)) {
                        phrase.definitelyEmpty = true;
                        break;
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
            phrase.definitelyEmpty = !phrase.intersection;
            ChargeScanMemory(&counters_, ScanMemoryProduct(static_cast<std::uint64_t>(list_length(boolean->args)),
                2 * (sizeof(PhraseTree) + sizeof(std::pair<std::uint64_t, KeyCursor*>) + 4 * sizeof(void*) + 32)));
            phrase.children.reserve(list_length(boolean->args));
            ListCell* lc = NULL;
            foreach (lc, boolean->args) {
                phrase.children.emplace_back(new PhraseTree());
                auto& child = *phrase.children.back();
                if (!PreparePhrase((Node*)lfirst(lc), child)) {
                    return false;
                }
                phrase.definitelyEmpty = phrase.intersection ?
                    phrase.definitelyEmpty || child.definitelyEmpty :
                    phrase.definitelyEmpty && child.definitelyEmpty;
            }
        }
        return true;
    }

    bool BuildPhraseReaders(PhraseTree& phrase)
    {
        auto& cursors = phrase.pendingCursors;
        if (!phrase.definitelyEmpty && phrase.leaf) {
            const auto& terms = phrase.query.terms;
            auto& index = *phrase.index;
            ChargeScanMemory(&counters_, ScanMemoryProduct(terms.terms.size(),
                2 * (sizeof(std::unique_ptr<PostingReader>) + sizeof(PostingReader*) +
                    sizeof(std::pair<std::uint64_t, KeyCursor*>) + sizeof(std::vector<std::uint64_t>) +
                    4 * sizeof(void*) + 32)));
            if (verifyIndexedPhrases_ && phrase.matchPhrase) {
                ChargeScanMemory(&counters_, ScanMemoryProduct(terms.phrase.size(), 2 * sizeof(PhraseTerm)));
            }
            for (const auto& term : terms.terms) {
                auto& entry = GetTerm(index, term.text);
                if (!phrase.intersection && entry.postings == 0) {
                    continue;
                }
                std::unique_ptr<PostingReader> candidate(new PostingReader(index.relation, entry.directories,
                    counters_, entry.tiles));
                phrase.candidates.push_back(std::move(candidate));
                if (verifyIndexedPhrases_) {
                    if (phrase.matchPhrase) {
                        // DecodePositionSlice can hold both the old and replacement vectors.
                        ChargeScanMemory(&counters_, ScanMemoryProduct(entry.maxTf, 2 * sizeof(std::uint64_t)));
                    }
                    phrase.terms.push_back(GetExactReader(index, entry, phrase.matchPhrase));
                }
                cursors.emplace_back(entry.postings, phrase.candidates.back().get());
            }
            if (verifyIndexedPhrases_ && phrase.matchPhrase) {
                phrase.termPositions.resize(terms.terms.size());
                for (const auto& occurrence : terms.phrase) {
                    phrase.phrase.push_back(PhraseTerm{
                        occurrence.position, &phrase.termPositions[occurrence.termIndex]});
                }
            }
        } else if (!phrase.definitelyEmpty) {
            for (const auto& owned : phrase.children) {
                auto& child = *owned;
                if (!BuildPhraseReaders(child)) {
                    return false;
                }
                // Empty OR branches cannot produce a candidate. Keep their
                // PhraseTree for SQL-order verification without opening trees.
                if (phrase.intersection || !child.definitelyEmpty) {
                    cursors.emplace_back(child.estimatedRows, child.keys.get());
                }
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

    bool BuildScores(Node* score, std::size_t depth = 0, bool loadPostings = true)
    {
        auto& expression = attempt_.scores;
        ChargeScanMemory(&counters_, 2 * (sizeof(std::size_t) + sizeof(ScoreGroup) + sizeof(PreparedPositionQuery)));
        if (score == NULL || depth >= MAX_SCORE_GROUPS) {
            return Fail("unsupported positional BM25 score expression");
        }
        if (IsA(score, OpExpr)) {
            auto* plus = (OpExpr*)score;
            if (plus->opno != BM25_POSITION_FLOAT8_ADD_OP || list_length(plus->args) != 2) {
                return Fail("unsupported positional BM25 score expression");
            }
            if (!BuildScores((Node*)linitial(plus->args), depth + 1, loadPostings) ||
                !BuildScores((Node*)lsecond(plus->args), depth + 1, loadPostings)) {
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
        if (!GetQuery((Bm25PositionExpr*)score, true, query, group.nullQuery, &index, loadPostings)) {
            return false;
        }
        if (group.nullQuery || query.terms.terms.empty() || !loadPostings) {
            return true;
        }
        group.parameters = query.parameters;
        ChargeScanMemory(&counters_, ScanMemoryProduct(query.terms.terms.size(), 2 * sizeof(ScoreTerm)));
        for (std::size_t i = 0; i < query.terms.terms.size(); ++i) {
            const auto& term = query.terms.terms[i];
            auto& entry = GetTerm(*index, term.text);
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
    bool TermMayExist(IndexReader& index, const std::string& term)
    {
        // Legacy formats keep their existing load path. Only a live diskhash
        // lookup proves absence; corpus DF may lag concurrent DML.
        if (!index.directory.HasDiskHashBuckets()) {
            return true;
        }
        const auto known = index.presentTerms.find(term);
        if (known != index.presentTerms.end()) {
            return known->second;
        }
        ChargeScanMemory(&counters_, ScanMemorySum(256, ScanMemoryProduct(term.size(), 2)));
        ScopedScanTimer timer(&counters_, ScanTiming::LookupCapture);
        const auto before = SharedReads();
        const auto bucket = static_cast<BlockNumber>(TermBucketNumber(term) + 1);
        LockPage(index.relation, POSITION_STORAGE_META_BLOCK, ShareLock);
        LockPage(index.relation, bucket, ShareLock);
        bool present;
        try {
            present = !LookupPositionBucketTerm(index.relation, index.root, index.directory,
                TermBucketNumber(term), term, &counters_).Empty();
        } catch (...) {
            UnlockPage(index.relation, bucket, ShareLock);
            UnlockPage(index.relation, POSITION_STORAGE_META_BLOCK, ShareLock);
            throw;
        }
        UnlockPage(index.relation, bucket, ShareLock);
        UnlockPage(index.relation, POSITION_STORAGE_META_BLOCK, ShareLock);
        counters_.directoryPageReads += SharedReads() - before;
        // A new term published after this check belongs to a writer which
        // cannot have committed before our already-registered heap snapshot.
        // Its rows cannot turn an absent required word into a visible match.
        index.presentTerms.emplace(term, present);
        return present;
    }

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
        bool& isNull, IndexReader** index, bool loadStatistics = true, bool* intersection = nullptr)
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
        // Check raw text length without detoasting/decompressing it first.
        // The analyzer/cache/copy can expand each input byte into tokens,
        // strings, maps, positions and IDFs; reserve their combined envelope
        // before PreparePositionQuery performs any of those allocations.
        const auto raw = static_cast<std::uint64_t>(toast_raw_datum_size(query));
        const auto queryBytes = raw > VARHDRSZ ? raw - VARHDRSZ : 0;
        ChargeScanMemory(&counters_, ScanMemorySum(4096, ScanMemoryProduct(queryBytes, 256)));
        std::int64_t version = 0;
        if (!ResolveColumnAnalyzer(logicalHeap_, expr->attno, snapshot_, &version)) {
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
        if (score && !CanUseSharedCorpus(logicalHeap_, expr->attno)) {
            return Fail("no authorized shared BM25 corpus");
        }
        // Tokenize without invoking a second provider/capture. Auto corpus DFs
        // come from the same budgeted directories used for native scoring.
        prepared = PreparePositionQuery(plan->state, expr, query, false);
        if (score && loadStatistics && !prepared.terms.terms.empty() && RelationIsPartitioned(logicalHeap_)) {
            prepared = PreparePositionQuery(plan->state, expr, query, true);
        } else if (score && loadStatistics && !prepared.terms.terms.empty()) {
            Oid sourceIndex = InvalidOid;
            auto& corpus = attempt_.corpusScratch;
            const bool selected = GetPositionCorpusSource(plan->state, expr, prepared.analyzer.version,
                &sourceIndex, &corpus);
            if (selected && OidIsValid(sourceIndex)) {
                *index = nullptr;
                for (const auto& reader : attempt_.indexes) {
                    if (RelationGetRelid(reader->relation) == sourceIndex) {
                        *index = reader.get();
                        break;
                    }
                }
                if (*index == nullptr) {
                    return Fail("selected BM25 statistics index is not available to the native scan");
                }
            }
            auto& reader = **index;
            if (!selected && !reader.corpusChecked) {
                const auto before = SharedReads();
                ReadPositionCorpusStats(reader.relation, &reader.corpus);
                ++counters_.directoryPageAccesses;
                reader.corpusChecked = true;
                counters_.directoryPageReads += SharedReads() - before;
            }
            const bool useIndexCorpus = selected ? OidIsValid(sourceIndex) : reader.corpus.available;
            if (useIndexCorpus) {
                ChargeScanMemory(&counters_, ScanMemoryProduct(prepared.terms.terms.size(),
                    2 * sizeof(std::uint64_t)));
                corpus.documentFrequencies.resize(prepared.terms.terms.size());
                for (std::size_t i = 0; i < prepared.terms.terms.size(); ++i) {
                    auto& term = GetTerm(reader, prepared.terms.terms[i].text);
                    if (!term.disjointTree) {
                        return Fail("auto BM25 statistics require disjoint ordered posting trees");
                    }
                    corpus.documentFrequencies[i] = term.postings;
                }
                if (!selected) {
                    // Match the ordinary provider's first-source timing: fix
                    // N/T after all DF captures, without recapturing any tree.
                    const auto before = SharedReads();
                    if (!ReadPositionCorpusStats(reader.relation, &reader.corpus) || !reader.corpus.available) {
                        IndexCorruption(reader.relation);
                    }
                    ++counters_.directoryPageAccesses;
                    counters_.directoryPageReads += SharedReads() - before;
                    corpus.version = static_cast<std::int64_t>(reader.corpus.generation);
                    corpus.documents = reader.corpus.documents;
                    corpus.totalTerms = reader.corpus.totalTerms;
                }
                for (auto& frequency : corpus.documentFrequencies) {
                    frequency = std::min(frequency, corpus.documents);
                }
                prepared = BindPositionIndexCorpus(plan->state, expr, query,
                    RelationGetRelid(reader.relation), corpus, &counters_);
            } else {
                // Known legacy indexes retain their published-statistics path.
                // Do not replace an earlier scalar/catalog source mid-statement.
                prepared = PreparePositionQuery(plan->state, expr, query, true, true);
            }
        }
        ResetExprContext(econtext);
        if (score && loadStatistics && !prepared.terms.terms.empty() && prepared.statsVersion == 0) {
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
            term.exact.reset(new PostingReader(index.relation, term.directories, counters_, term.tiles, cache));
            positionPageCaches_ += cache;
        }
        return term.exact.get();
    }

    IndexedTerm& GetTerm(IndexReader& index, const std::string& term)
    {
        const auto known = index.terms.find(term);
        if (known != index.terms.end()) {
            return known->second;
        }
        ChargeScanMemory(&counters_, ScanMemorySum(2 * (sizeof(IndexedTerm) + sizeof(std::string) +
            4 * sizeof(void*)), ScanMemoryProduct(term.size(), 2)));
        const auto inserted = index.terms.emplace(term, IndexedTerm{});
        auto& result = inserted.first->second;
        if (inserted.second) {
            ScopedScanTimer timer(&counters_, ScanTiming::LookupCapture);
            const auto before = SharedReads();
            if (!LoadPositionTermSegments(index.relation, index.root, index.directory, term, result.directories,
                &counters_, &result.tiles, &result.disjointTree)) {
                IndexCorruption(index.relation);
            }
            counters_.directoryPageReads += SharedReads() - before;
            for (const auto& segment : result.directories) {
                for (const auto& block : segment) {
                    result.postings = AddCount(result.postings, block.header.postingCount);
                    result.maxTf = std::max(result.maxTf, block.header.maxTf);
                }
            }
        }
        return result;
    }

    ScanAttempt& attempt_;
    ExtensiblePlanState* state_;
    Relation heap_;
    Relation logicalHeap_;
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

static bool ReadPositionTopKLeaf(ExtensiblePlanState* state, MemoryContext attemptContext, Relation heap,
    const bm25_position::TopKOptions& options, std::vector<bm25_position::RankedRow>& rows,
    bm25_position::ScanCounters& counters, Bm25PositionScanDiagnostic& diagnostic,
    const char** fallbackReason, std::uint64_t retainedBytes)
{
    const bool timingEnabled = counters.timingEnabled;
    counters = {};
    counters.timingEnabled = timingEnabled;
    ScopedScanTimer executionTimer(&counters, ScanTiming::Execution);
    try {
        MemoryContext work = AllocSetContextCreate(attemptContext, "BM25 Position Posting Readers",
            ALLOCSET_DEFAULT_SIZES);
        MemoryContext previous = MemoryContextSwitchTo(work);
        auto* attempt = new (palloc(sizeof(ScanAttempt))) ScanAttempt{};
        attempt->callback.func = DestroyScanAttempt;
        attempt->callback.arg = std::shared_ptr<void>(std::shared_ptr<void>(), attempt);
        MemoryContextRegisterResetCallback(work, &attempt->callback);
        attempt->memory = ScanMemoryBudget(WorkMemoryLimit());
        counters.memoryBudget = &attempt->memory;

        const auto* plan = (const ExtensiblePlan*)state->ss.ps.plan;
        auto* indexes = (List*)linitial(plan->extensible_private);
        const auto secondary = static_cast<AttrNumber>(intVal(list_nth(plan->extensible_private,
            BM25_PLAN_SECONDARY_ATTNO)));
        const Oid secondaryType = intVal(list_nth(plan->extensible_private, BM25_PLAN_SECONDARY_TYPE));
        const bool verifyIndexedPhrases = intVal(list_nth(plan->extensible_private, BM25_PLAN_RECHECK)) == 0;
        PrepareScan prep(*attempt, state, heap, verifyIndexedPhrases, counters, diagnostic);
        bool ok = false;
        const char* reason = NULL;
        IndexScanDesc fetch = NULL;
        try {
            // Retained K rows, heap growth/result swap, small score/control
            // structures, sort support and the reusable heap fetch descriptor.
            ChargeScanMemory(&counters, ScanMemorySum(retainedBytes, ScanMemorySum(2 * sizeof(ScanAttempt) + 16384,
                ScanMemoryProduct(options.k, 4 * sizeof(RankedRow)))));
            ChargeScanMemory(&counters, 2 * sizeof(PhraseTree));
            attempt->phrase.reset(new PhraseTree());
            {
                ScopedScanTimer timer(&counters, ScanTiming::Prepare);
                ok = prep.OpenIndexes(indexes) &&
                    prep.BuildPhrase((Node*)linitial(plan->extensible_exprs), *attempt->phrase) &&
                    prep.BuildScores((Node*)lsecond(plan->extensible_exprs), 0, !attempt->phrase->definitelyEmpty);
            }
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
                fetch = Bm25PositionCreateFetch(work);
                PositionAdmission admission(state, heap, *attempt->phrase, secondary, secondaryType, fetch,
                    verifyIndexedPhrases, counters);
                ok = CollectTopK(*attempt->phrase->keys, admission, attempt->scores, sqlOptions, rows, &counters,
                    &attempt->scratch);
            }
            reason = ok ? NULL : (prep.Reason() != NULL ? prep.Reason() : "unsupported BM25 ranking");
        } catch (const ScanMemoryBudgetExceeded&) {
            // All C++ temporaries have unwound. AM/tree helpers release their
            // logical root/meta/bucket locks before propagating this exception.
            // Dispose retained cursors below before releasing recycle guards.
            ok = false;
            reason = "BM25 scan memory exceeds work_mem";
            rows.clear();
        }
        if (fetch != NULL) {
            // Backend ERROR paths release the pin through the resource owner.
            Bm25PositionReleaseFetchBuffer(fetch);
        }
        // Dispose of the posting cursors before allowing any retired page to be reused.
        // ERROR paths release the guards with the transaction's other heavyweight locks.
        attempt->phrase.reset();
        attempt->indexes.clear();
        for (auto index : attempt->guardedIndexes) {
            UnlockPage(index, POSITION_RECYCLE_GUARD_BLOCK, ShareLock);
        }
        for (auto& entry : attempt->indexPartitions) {
            if (entry.leaf != NULL) {
                releaseDummyRelation(&entry.leaf);
            }
            partitionClose(entry.parent, entry.part, AccessShareLock);
        }
        for (auto index : attempt->openedIndexes) {
            relation_close(index, AccessShareLock);
        }
        ExecClearTuple(state->ss.ss_ScanTupleSlot);
        ResetExprContext(state->ss.ps.ps_ExprContext);
        *fallbackReason = reason;
        counters.reservedMemoryBytes = attempt->memory.Used();
        counters.memoryLimitBytes = attempt->memory.Limit();
        counters.memoryBudget = nullptr;
        MemoryContextSwitchTo(previous);
        MemoryContextDelete(work);
        return ok;
    } catch (const std::bad_alloc&) {
        ereport(ERROR, (errcode(ERRCODE_OUT_OF_MEMORY), errmsg("out of memory scanning positional BM25 indexes")));
    }
    pg_unreachable();
}

static void AccumulateLeafCounters(bm25_position::ScanCounters& total, const bm25_position::ScanCounters& leaf)
{
    if (!total.hasThreshold && leaf.hasThreshold) {
        total.hasThreshold = true;
        total.firstThresholdRow = leaf.firstThresholdRow;
        total.firstThresholdScore = leaf.firstThresholdScore;
    }
    if (total.skippedRanges == 0 && leaf.skippedRanges != 0) {
        total.firstSkippedRow = leaf.firstSkippedRow;
        total.firstSkippedEnd = leaf.firstSkippedEnd;
    }
    total.candidates += leaf.candidates;
    total.candidateSeekCalls += leaf.candidateSeekCalls;
    total.preseekBoundChecks += leaf.preseekBoundChecks;
    total.preseekComputedRanges += leaf.preseekComputedRanges;
    total.preseekSkippedRanges += leaf.preseekSkippedRanges;
    total.preseekForcedSeeks += leaf.preseekForcedSeeks;
    total.filtered += leaf.filtered;
    total.scored += leaf.scored;
    total.scorePrechecks += leaf.scorePrechecks;
    total.scorePruned += leaf.scorePruned;
    total.skippedRanges += leaf.skippedRanges;
    total.boundRanges += leaf.boundRanges;
    total.termBoundComputations += leaf.termBoundComputations;
    total.pairedTermBounds += leaf.pairedTermBounds;
    total.fallbackTermBounds += leaf.fallbackTermBounds;
    total.pruningPauses += leaf.pruningPauses;
    total.pruningPausedCandidates += leaf.pruningPausedCandidates;
    total.heapFetches += leaf.heapFetches;
    total.keyDecodes += leaf.keyDecodes;
    total.tfDecodes += leaf.tfDecodes;
    total.positionDecodes += leaf.positionDecodes;
    total.directoryPageAccesses += leaf.directoryPageAccesses;
    total.postingPageAccesses += leaf.postingPageAccesses;
    total.directoryPageReads += leaf.directoryPageReads;
    total.postingPageReads += leaf.postingPageReads;
    total.heapPageReads += leaf.heapPageReads;
    total.pairedImpactFormulaEvaluations += leaf.pairedImpactFormulaEvaluations;
    total.pairedImpactMemoHits += leaf.pairedImpactMemoHits;
    total.reservedMemoryBytes = std::max(total.reservedMemoryBytes, leaf.reservedMemoryBytes);
    total.memoryLimitBytes = leaf.memoryLimitBytes;
    for (std::size_t i = 0; i < static_cast<std::size_t>(bm25_position::ScanTiming::Count); ++i) {
        total.timingNanos[i] += leaf.timingNanos[i];
    }
}

struct PartitionRanking {
    MemoryContextCallback callback;
    std::vector<bm25_position::RankedRow> rows;
};

static void DestroyPartitionRanking(std::shared_ptr<void> handle)
{
    static_cast<PartitionRanking*>(handle.get())->~PartitionRanking();
}

bool Bm25ReadPositionTopK(ExtensiblePlanState* state, MemoryContext attemptContext,
    const bm25_position::TopKOptions& options, std::vector<bm25_position::RankedRow>& rows,
    bm25_position::ScanCounters& counters, Bm25PositionScanDiagnostic& diagnostic,
    const char** fallbackReason, List* partitions)
{
    Relation parent = state->ss.ss_currentRelation;
    if (!RelationIsPartitioned(parent)) {
        return ReadPositionTopKLeaf(state, attemptContext, parent, options, rows, counters, diagnostic,
            fallbackReason, 0);
    }
    if (partitions == NIL) {
        return true;
    }
    try {
        const auto* plan = (const ExtensiblePlan*)state->ss.ps.plan;
        const auto* sort = (const Sort*)linitial(plan->extensible_plans);
        SqlOrder order{};
        order.secondaryType = intVal(list_nth(plan->extensible_private, BM25_PLAN_SECONDARY_TYPE));
        order.score.ssup_cxt = order.secondary.ssup_cxt = attemptContext;
        order.score.ssup_collation = sort->collations[0];
        order.secondary.ssup_collation = sort->collations[1];
        order.score.ssup_nulls_first = options.scoreNullsFirst;
        order.secondary.ssup_nulls_first = options.secondaryNullsFirst;
        PrepareSortSupportFromOrderingOp(sort->sortOperators[0], &order.score);
        PrepareSortSupportFromOrderingOp(sort->sortOperators[1], &order.secondary);
        const auto less = [&order](const RankedRow& a, const RankedRow& b) {
            return CompareRows(a, b, &order) < 0;
        };
        // Keep one bounded heap and one leaf result. TIDs are comparable only
        // within a leaf and carry their partition OID back to the executor.
        std::uint64_t heapBytes = ScanMemoryProduct(options.k, sizeof(RankedRow));
        if (heapBytes > WorkMemoryLimit() / 2) {
            *fallbackReason = "BM25 partition merge exceeds work_mem";
            return false;
        }
        rows.reserve(options.k);
        auto* ranking = new (MemoryContextAlloc(attemptContext, sizeof(PartitionRanking))) PartitionRanking{};
        ranking->callback.func = DestroyPartitionRanking;
        ranking->callback.arg = std::shared_ptr<void>(std::shared_ptr<void>(), ranking);
        MemoryContextRegisterResetCallback(attemptContext, &ranking->callback);
        auto& local = ranking->rows;
        ListCell* cell = NULL;
        foreach (cell, partitions) {
            CHECK_FOR_INTERRUPTS();
            Partition partition = (Partition)lfirst(cell);
            Relation leaf = partitionGetRelation(parent, partition);
            ScanCounters leafCounters{};
            leafCounters.timingEnabled = counters.timingEnabled;
            const bool ok = ReadPositionTopKLeaf(state, attemptContext, leaf, options, local, leafCounters,
                diagnostic, fallbackReason, heapBytes);
            releaseDummyRelation(&leaf);
            AccumulateLeafCounters(counters, leafCounters);
            if (!ok) {
                rows.clear();
                return false;
            }
            for (auto& row : local) {
                row.partition = PartitionGetPartid(partition);
                if (rows.size() < options.k) {
                    rows.push_back(row);
                    std::push_heap(rows.begin(), rows.end(), less);
                } else if (less(row, rows.front())) {
                    std::pop_heap(rows.begin(), rows.end(), less);
                    rows.back() = row;
                    std::push_heap(rows.begin(), rows.end(), less);
                }
            }
            std::vector<RankedRow>().swap(local);
        }
        std::sort_heap(rows.begin(), rows.end(), less);
        return true;
    } catch (const std::bad_alloc&) {
        ereport(ERROR, (errcode(ERRCODE_OUT_OF_MEMORY), errmsg("out of memory merging positional BM25 partitions")));
    }
    pg_unreachable();
}
