#include "access/datavec/bm25_position_scan.h"

#include <algorithm>
#include <cassert>
#include <cmath>
#include <cstdint>
#include <limits>
#include <numeric>
#include <vector>

namespace {

using namespace bm25_position;

class MemoryBlocks final : public PostingSource {
public:
    void Add(const std::vector<BlockPosting>& postings)
    {
        PostingBlockData data;
        assert(EncodePostingBlock(postings, &data));
        PostingBlockHeader header{};
        assert(ValidatePostingBlock(data));
        assert(DecodePostingBlockHeader(PostingBlockBytes(data.header.data(), data.header.size()), &header));
        directory.push_back(BlockDirectoryEntry{blocks.size(), header});
        blocks.push_back(std::move(data));
    }

    bool ReadBytes(std::uint64_t block, PostingStream stream, std::size_t offset, std::size_t size,
        std::vector<std::uint8_t>& bytes) override
    {
        if (block >= blocks.size()) {
            return false;
        }
        const auto& data = blocks[static_cast<std::size_t>(block)];
        const std::vector<std::uint8_t>* source = nullptr;
        switch (stream) {
            case PostingStream::Keys:
                ++keyReads;
                source = &data.keys;
                break;
            case PostingStream::Stats:
                ++statsReads;
                source = &data.stats;
                break;
            case PostingStream::Positions:
                ++positionReads;
                source = &data.positions;
                break;
        }
        if (source == nullptr || offset > source->size() || size > source->size() - offset) {
            return false;
        }
        bytes.assign(source->data() + offset, source->data() + offset + size);
        return true;
    }

    std::vector<PostingBlockData> blocks;
    std::vector<BlockDirectoryEntry> directory;
    std::size_t keyReads = 0;
    std::size_t statsReads = 0;
    std::size_t positionReads = 0;
};

class MonotonicKeys final : public KeyCursor {
public:
    explicit MonotonicKeys(const std::vector<RowKey>& keys) : keys_(keys) {}

    ScanStep Seek(RowKey target, RowKey& found) override
    {
        assert(target >= last_);
        ++calls;
        last_ = target;
        const auto next = std::lower_bound(keys_.begin(), keys_.end(), target);
        if (next == keys_.end()) {
            return ScanStep::End;
        }
        found = *next;
        return ScanStep::Found;
    }

    std::size_t calls = 0;

private:
    std::vector<RowKey> keys_;
    RowKey last_ = 0;
};

class DocumentFilter final : public AdmissionFilter {
public:
    DocumentFilter(BlockCursor& a1, BlockCursor& a2, BlockCursor& b, BlockCursor& c)
        : a1_(a1), a2_(a2), b_(b), c_(c)
    {}

    ScanStep Check(RowKey key, SecondaryKey& secondary) override
    {
        secondary = SecondaryKey{static_cast<std::int64_t>(key), false};
        if (key == 1) {
            return ScanStep::End;
        }
        std::vector<std::uint64_t> first, second;
        const auto cFound = c_.ReadPositions(key, first);
        if (cFound != ScanStep::End) {
            return cFound;
        }
        const auto a1Found = a1_.ReadPositions(key, first);
        const auto a2Found = a2_.ReadPositions(key, second);
        if (a1Found == ScanStep::Error || a2Found == ScanStep::Error) {
            return ScanStep::Error;
        }
        if (a1Found == ScanStep::End || a2Found == ScanStep::End ||
            !MatchOrderedPhrase({PhraseTerm{0, &first}, PhraseTerm{1, &second}})) {
            return ScanStep::End;
        }
        return b_.ReadPositions(key, first);
    }

private:
    BlockCursor& a1_;
    BlockCursor& a2_;
    BlockCursor& b_;
    BlockCursor& c_;
};

void TestMultiIndexSearch()
{
    MemoryBlocks a1, a2, b, c;
    a1.Add({{1, 12, {0, 2, 4, 6, 8}}, {2, 2, {0}}, {3, 2, {1}}});
    a2.Add({{1, 12, {1, 3, 5, 7, 9}}, {2, 2, {1}}, {3, 2, {0}}});
    b.Add({{1, 5, {0, 1, 2, 3, 4}}, {2, 1, {0}}});
    c.Add({{3, 1, {0}}});
    for (RowKey first = 4; first < 64; first += 4) {
        std::vector<BlockPosting> postings;
        for (RowKey key = first; key < first + 4; ++key) {
            postings.push_back({key, 128, {0}});
        }
        c.Add(postings);
    }
    BlockCursor a1Candidate(a1, a1.directory), a2Candidate(a2, a2.directory), bCandidate(b, b.directory),
        cCandidate(c, c.directory);
    BlockCursor a1Reader(a1, a1.directory), a2Reader(a2, a2.directory), bReader(b, b.directory),
        cReader(c, c.directory);
    BooleanCursor a(BooleanCursor::Operation::Intersection, {&a1Candidate, &a2Candidate});
    BooleanCursor ab(BooleanCursor::Operation::Intersection, {&bCandidate, &a});
    BooleanCursor candidates(BooleanCursor::Operation::Union, {&ab, &cCandidate});
    DocumentFilter filter(a1Reader, a2Reader, bReader, cReader);
    const ScoringParameters parameters{1.2, 0.75, 4.0};
    const ScoreExpression expression{
        {{parameters, {{&a1Reader, 3, 1}, {&a2Reader, 3, 1}}, false},
            {parameters, {{&bReader, 1, 1}}, false}, {parameters, {{&cReader, 0.5, 1}}, false}},
        {0, 1, SCORE_ADD, 2, SCORE_ADD}};

    std::vector<RankedRow> rows;
    ScanCounters counters{};
    assert(CollectTopK(candidates, filter, expression, {2, true, false}, rows, &counters));
    assert(rows.size() == 2);
    assert(rows[0].row == 2 && rows[1].row == 3);
    // Row 3 matches only C. Its reversed A phrase still contributes both terms.
    const auto expected = (TermScore(parameters, 1, 2, 3, 1) + TermScore(parameters, 1, 2, 3, 1)) +
        TermScore(parameters, 1, 1, 0.5, 1);
    assert(rows[1].score == expected);
    assert(counters.skippedRanges > 0);
    assert(c.keyReads < c.blocks.size() && c.positionReads == 1);
}

void TestNestedSeek()
{
    MonotonicKeys a({1, 50, 100}), b({100}), c({5, 7, 100, 101});
    BooleanCursor ab(BooleanCursor::Operation::Intersection, {&a, &b});
    BooleanCursor root(BooleanCursor::Operation::Union, {&ab, &c});
    RowKey found = 0;
    for (const RowKey key : {5u, 7u, 100u, 101u}) {
        assert(root.Seek(found + 1, found) == ScanStep::Found && found == key);
    }
    assert(root.Seek(102, found) == ScanStep::End);
}

void TestLazyPositionReads()
{
    std::vector<std::uint64_t> frequent(120000);
    std::iota(frequent.begin(), frequent.end(), 0);
    const std::vector<BlockPosting> postings{
        {1, 150000, std::move(frequent), true}, {2, 30, {0, 4, 15}}, {3, 20, {7}}};
    MemoryBlocks source;
    source.Add(postings);
    source.directory.front().impacts = BuildBlockImpacts(postings);
    ScanCounters counters{};
    BlockCursor cursor(source, source.directory, &counters);
    double upper = 0;
    RowKey last = 0;
    const ScoringParameters parameters{1.2, 0.75, 100};
    assert(cursor.ScoreUpper(1, parameters, 2.0, 1, last, upper) && last == 3);
    std::vector<BlockPosting> rewrite;
    for (const auto& row : postings) {
        TermFrequency actual{};
        bool owner = !row.accountingOwner;
        assert(cursor.Read(row.key, actual) == ScanStep::Found);
        assert(actual.tf == row.positions.size() && actual.documentLength == row.documentLength);
        assert(cursor.ReadAccountingOwner(row.key, owner) == ScanStep::Found && owner == row.accountingOwner);
        assert(upper >= TermScore(parameters, actual.tf, actual.documentLength, 2.0, 1));
        rewrite.emplace_back(row.key, actual.documentLength, std::vector<std::uint64_t>{}, owner);
    }
    assert(source.positionReads == 0 && counters.positionDecodes == 0);

    // A short posting after a long one must only decode its own position slice.
    assert(cursor.ReadPositions(2, rewrite[1].positions) == ScanStep::Found);
    assert(rewrite[1].positions == postings[1].positions && counters.positionDecodes == 3);
    assert(cursor.ReadPositions(1, rewrite[0].positions) == ScanStep::Found);
    assert(cursor.ReadPositions(3, rewrite[2].positions) == ScanStep::Found);
    assert(source.positionReads == 3 && counters.positionDecodes == 120004);
    PostingBlockData repacked;
    assert(EncodePostingBlock(rewrite, &repacked) && ValidatePostingBlock(repacked));
    const auto& original = source.blocks.front();
    assert(repacked.header == original.header && repacked.keys == original.keys &&
        repacked.stats == original.stats && repacked.positions == original.positions);
}

void TestUnionDoesNotReseekAheadOrExhaustedChildren()
{
    MonotonicKeys dense({1, 2, 3, 4}), ahead({10}), exhausted({});
    BooleanCursor root(BooleanCursor::Operation::Union, {&dense, &ahead, &exhausted});
    RowKey found = 0;
    for (const RowKey key : {1u, 2u, 3u, 4u, 10u}) {
        assert(root.Seek(found + 1, found) == ScanStep::Found && found == key);
    }
    assert(ahead.calls == 1 && exhausted.calls == 1);
    assert(root.Seek(11, found) == ScanStep::End);
    assert(dense.calls == 5 && ahead.calls == 2 && exhausted.calls == 1);
}

void TestOverlappingSegments()
{
    MemoryBlocks newer, older;
    newer.Add({{3, 3, {0, 1, 2}}, {7, 4, {1}}});
    older.Add({{1, 4, {0}}, {3, 3, {0, 1, 2}}, {5, 1, {0}}});
    BlockCursor recent(newer, newer.directory), base(older, older.directory);
    MergedPostingCursor merged({&recent, &base});
    RowKey found = 0;
    for (const RowKey key : {1u, 3u, 5u, 7u}) {
        assert(merged.Seek(found + 1, found) == ScanStep::Found && found == key);
    }
    assert(merged.Seek(8, found) == ScanStep::End);

    TermRange range{};
    assert(merged.AdvanceShallow(1, range) && range.lastKey == 2 && range.maxTf == 3);
    assert(merged.AdvanceShallow(3, range) && range.lastKey == 5 && range.maxTf == 3 &&
        range.minDocumentLength == 1);
    TermFrequency frequency{};
    assert(merged.Read(3, frequency) == ScanStep::Found && frequency.tf == 3);
    std::vector<std::uint64_t> positions;
    assert(merged.ReadPositions(3, positions) == ScanStep::Found && positions.size() == 3);
    assert(older.statsReads == 0 && older.positionReads == 0);
}

void TestInterleavedPostingLookups()
{
    MemoryBlocks source;
    source.Add({{1, 4, {0}}, {3, 5, {0, 2}}, {5, 6, {2, 4, 5}}, {7, 7, {4}}});
    source.Add({{20, 5, {0, 3}}, {22, 6, {1}}, {24, 8, {1, 2, 3}}});
    source.Add({{100, 4, {0}}, {102, 9, {0, 2, 4}}});
    BlockCursor cursor(source, source.directory);
    RowKey key = 0;
    TermRange range{};
    TermFrequency frequency{};
    std::vector<std::uint64_t> positions;

    assert(cursor.Seek(2, key) == ScanStep::Found && key == 3);
    assert(cursor.Seek(4, key) == ScanStep::Found && key == 5);
    assert(cursor.AdvanceShallow(99, range) && range.lastKey == 99 && range.maxTf == 0);
    assert(cursor.ReadPositions(3, positions) == ScanStep::Found &&
        (positions == std::vector<std::uint64_t>{0, 2}));
    assert(cursor.Read(4, frequency) == ScanStep::End);
    assert(cursor.Read(5, frequency) == ScanStep::Found && frequency.tf == 3 && frequency.documentLength == 6);
    assert(cursor.Seek(8, key) == ScanStep::Found && key == 20);
    assert(cursor.Read(21, frequency) == ScanStep::End);
    assert(cursor.Seek(25, key) == ScanStep::Found && key == 100);
    assert(cursor.Seek(103, key) == ScanStep::End);
    assert(cursor.ReadPositions(24, positions) == ScanStep::Found &&
        (positions == std::vector<std::uint64_t>{1, 2, 3}));
}

void TestImpactMemoAcrossOverlappingRanges()
{
    MemoryBlocks wide, narrow;
    wide.Add({{1, 10, {0}}, {12, 4, {0, 1, 2, 3}}});
    narrow.Add({{2, 10, {0}}});
    narrow.Add({{4, 10, {0}}});
    wide.directory[0].impacts = {{4, 4}};
    narrow.directory[0].impacts = {{1, 10}};
    narrow.directory[1].impacts = {{1, 10}};

    BlockCursor base(wide, wide.directory), delta(narrow, narrow.directory);
    MergedPostingCursor cursor({&delta, &base});
    ScanCounters counters{};
    const ScoringParameters parameters{1.2, 0.75, 8.0};
    RowKey last = 0;
    double upper = 0.0;
    assert(cursor.ScoreUpper(2, parameters, 1, 1, last, upper, &counters) && last == 2);
    assert(cursor.ScoreUpper(4, parameters, 1, 1, last, upper, &counters) && last == 4);
    assert(upper == TermScore(parameters, 4, 4, 1, 1));
    assert(counters.pairedImpactMemoHits == 1 && counters.pairedImpactFormulaEvaluations == 3);

    // Different score groups can share these exact readers.
    const ScoringParameters other{2.0, 0.5, 9.0};
    assert(cursor.ScoreUpper(4, other, 1, 1, last, upper, &counters));
    assert(upper == TermScore(other, 4, 4, 1, 1));
    assert(cursor.ScoreUpper(4, other, 2, 1, last, upper, &counters));
    assert(upper == TermScore(other, 4, 4, 2, 1));
    assert(cursor.ScoreUpper(4, other, 2, 2, last, upper, &counters));
    assert(upper == TermScore(other, 4, 4, 2, 2));
    assert(counters.pairedImpactMemoHits == 1 && counters.pairedImpactFormulaEvaluations == 9);

    MergedPostingCursor budgeted({&delta, &base});
    ScanMemoryBudget budget(1);
    counters.memoryBudget = &budget;
    // The backend reserves the per-segment memo before constructing the cursor.
    // Neither the first bound nor its reuse should charge the budget again.
    ChargeScanMemory(&counters, budget.Limit());
    assert(budgeted.ScoreUpper(4, parameters, 1, 1, last, upper, &counters));
    assert(budgeted.ScoreUpper(4, parameters, 1, 1, last, upper, &counters));
    assert(upper == TermScore(parameters, 4, 4, 1, 1) && counters.pairedImpactMemoHits == 3);
    bool rejected = false;
    try {
        ChargeScanMemory(&counters, 1);
    } catch (const ScanMemoryBudgetExceeded&) {
        rejected = true;
    }
    assert(rejected && budget.Used() == budget.Limit());
}

void TestFragmentedRanges()
{
    // The same reader alternates between wide multi-row blocks and sparse
    // singletons. Probe forward, backwards, and inside both streams' gaps.
    MemoryBlocks narrow, wide;
    std::vector<RowKey> keys;
    for (RowKey i = 0; i < 400; ++i) {
        const auto base = i * 16;
        wide.Add({{base + 1, 2, {0}}, {base + 9, 20, {1, 3, 5, 7}}});
        narrow.Add({{base + 5, 3, {0, 1, 2}}});
        keys.insert(keys.end(), {base + 1, base + 5, base + 9});
    }
    BlockCursor a(narrow, narrow.directory), b(wide, wide.directory);
    MergedPostingCursor cursor({&a, &b});
    const ScoringParameters parameters{1.2, 0.75, 8};
    for (const auto from : {1u, 7u, 5u, 9u, 10u, 11u, 18u, 29u, 500u, 700u, 6010u, 7200u, 5u}) {
        RowKey last;
        double upper;
        assert(cursor.ScoreUpper(from, parameters, 1.5, 2, last, upper) && last >= from);
        for (auto it = std::lower_bound(keys.begin(), keys.end(), from); it != keys.end() && *it <= last; ++it) {
            TermFrequency f{};
            assert(cursor.Read(*it, f) == ScanStep::Found);
            assert(upper >= TermScore(parameters, f.tf, f.documentLength, 1.5, 2));
        }
    }
    for (RowKey key = 1; key < 6550; key += 1 + key % 233) {
        auto it = std::lower_bound(keys.begin(), keys.end(), key);
        RowKey hit = 0;
        auto step = cursor.Seek(key, hit);
        assert(it == keys.end() ? step == ScanStep::End : step == ScanStep::Found && *it == hit);
    }
}

class ReverseId final : public AdmissionFilter {
public:
    ScanStep Check(RowKey row, SecondaryKey& secondary) override
    {
        ++calls;
        secondary = SecondaryKey{-static_cast<std::int64_t>(row), false};
        return ScanStep::Found;
    }
    std::size_t calls = 0;
};

class UniformScore final : public ScoreCursor {
public:
    ScanStep Read(RowKey, TermFrequency& frequency) override
    {
        frequency = TermFrequency{1, 1};
        return ScanStep::Found;
    }

    bool AdvanceShallow(RowKey row, TermRange& range) override
    {
        ++boundCalls;
        range = row <= 6 ? TermRange{6, 1, 1, true} :
            TermRange{std::numeric_limits<RowKey>::max(), 0, 0, false};
        return true;
    }

    std::size_t boundCalls = 0;
};

void TestBoundReuseAcrossTiesAndUnknownRanges()
{
    MonotonicKeys keys({1, 2, 3, 4, 5, 6, 7, 8, 9});
    ReverseId filter;
    UniformScore score;
    std::vector<RankedRow> rows;
    ScanCounters counters{};
    const ScoringParameters parameters{1.2, 0.75, 1.0};
    assert(CollectTopK(keys, filter, {{{parameters, {{&score, 1, 1}}, false}}, {0}}, {1, true, false}, rows,
        &counters));
    assert(rows.size() == 1 && rows[0].row == 9);
    assert(score.boundCalls == 2 && counters.boundRanges == 2 && counters.skippedRanges == 0);
    assert(counters.scorePrechecks == 8 && counters.scorePruned == 0 && filter.calls == 9);
    assert(counters.hasThreshold && counters.firstThresholdRow == 1 &&
        counters.firstThresholdScore == TermScore(parameters, 1, 1, 1, 1));
}

class AlignedScore final : public ScoreCursor {
public:
    explicit AlignedScore(RowKey width, RowKey best = 0) : width_(width), best_(best) {}

    ScanStep Read(RowKey row, TermFrequency& frequency) override
    {
        frequency = TermFrequency{row == best_ ? 4u : 1u, 4u};
        return ScanStep::Found;
    }

    bool AdvanceShallow(RowKey row, TermRange& range) override
    {
        ++boundCalls;
        const RowKey last = ((row - 1) / width_ + 1) * width_;
        const bool containsBest = best_ != 0 && best_ >= row && best_ <= last;
        range = TermRange{last, containsBest ? 4u : 1u, 4, true};
        return true;
    }

    std::size_t boundCalls = 0;

private:
    RowKey width_;
    RowKey best_;
};

void TestIndependentTermBoundsAndScratchReset()
{
    AlignedScore narrow(2), wide(9);
    ReverseId filter;
    const ScoringParameters parameters{1.2, 0.75, 4.0};
    const ScoreExpression expression{{{parameters, {{&narrow, 1, 1}, {&wide, 1, 1}}, false}}, {0}};
    std::vector<RankedRow> rows;
    ScanCounters counters{};
    TopKScratch scratch;
    for (std::size_t run = 1; run <= 2; ++run) {
        MonotonicKeys keys({1, 2, 3, 4, 5, 6, 7, 8, 9});
        assert(CollectTopK(keys, filter, expression, {1, true, false}, rows, &counters, &scratch));
        assert(rows.size() == 1 && rows[0].row == 9);
        // The final pre-Seek probe also reaches the next wide segment.
        assert(counters.boundRanges == 6 && counters.termBoundComputations == 7);
        assert(narrow.boundCalls == 5 * run && wide.boundCalls == 2 * run);
    }
}

void TestPreseekPrunesBeforeCandidateReads()
{
    std::vector<RowKey> all;
    for (RowKey row = 1; row <= 260; ++row) {
        all.push_back(row);
    }
    const ScoringParameters parameters{1.2, 0.75, 4.0};
    AlignedScore score(1, 1);
    const ScoreExpression expression{{{parameters, {{&score, 1, 1}}, false}}, {0}};
    std::vector<RankedRow> rows;
    ScanCounters counters{};
    for (const bool allowScorePrecheck : {true, false}) {
        MonotonicKeys keys(all);
        ReverseId filter;
        TopKOptions options{1, true, false};
        options.allowScorePrecheck = allowScorePrecheck;
        assert(CollectTopK(keys, filter, expression, options, rows, &counters));
        assert(rows.size() == 1 && rows[0].row == 1);
        // Even if the score stream extends beyond the candidates, force
        // progress checks. Interval pruning is safe with residual predicates.
        assert(keys.calls == 4 && counters.candidateSeekCalls == keys.calls);
        assert(counters.preseekForcedSeeks == 3 && counters.preseekSkippedRanges >= 260);
        assert(filter.calls == 1 && counters.scorePrechecks == 0);
    }
}

void TestAdaptiveBoundsScoreWhilePausedAndResume()
{
    std::vector<RowKey> all;
    for (RowKey row = 1; row <= 5000; ++row) {
        all.push_back(row);
    }
    MonotonicKeys keys(all);
    // Equal scores first, then a better row reached while bound checking is paused.
    AlignedScore score(1, 512);
    const ScoringParameters parameters{1.2, 0.75, 4.0};
    const ScoreExpression expression{{{parameters, {{&score, 1, 1}}, false}}, {0}};
    ReverseId filter;
    std::vector<RankedRow> rows;
    ScanCounters counters{};
    assert(CollectTopK(keys, filter, expression, {1, true, false}, rows, &counters));
    assert(rows.size() == 1 && rows[0].row == 512);
    assert(rows[0].score == TermScore(parameters, 4, 4, 1, 1));
    assert(counters.pruningPauses == 1 && counters.pruningPausedCandidates > 512);
    assert(counters.skippedRanges > 0 && counters.scorePruned > 0 && filter.calls == 512);
}

void TestParenthesizedScoreOrder()
{
    // One row has 1 and two half-ULP scores, another scores exactly 1. The
    // latter wins ties by the secondary sort key. The SQL parentheses decide.
    MemoryBlocks unit, tiny;
    unit.Add({{1, 1, {0}}, {2, 1, {0}}});
    tiny.Add({{1, 1, {0}}});
    BlockCursor unitCursor(unit, unit.directory), tinyCursor(tiny, tiny.directory);
    const ScoringParameters parameters{0.0, 0.0, 1.0};
    const auto halfUlp = std::ldexp(1.0, -53);
    const std::vector<ScoreGroup> groups{{parameters, {{&unitCursor, 1, 1}}, false},
        {parameters, {{&tinyCursor, halfUlp, 1}}, false}, {parameters, {{&tinyCursor, halfUlp, 1}}, false}};
    ReverseId filter;
    MonotonicKeys leftKeys({1, 2, 3, 4});
    MonotonicKeys rightKeys({1, 2, 3, 4});
    std::vector<RankedRow> rows;
    ScanCounters counters{};
    assert(CollectTopK(leftKeys, filter, {groups, {0, 1, SCORE_ADD, 2, SCORE_ADD}},
        {1, true, false}, rows, &counters));
    assert(rows.size() == 1 && rows[0].row == 2 && rows[0].score == 1.0);
    assert(counters.skippedRanges == 1);
    assert(CollectTopK(rightKeys, filter, {groups, {0, 1, 2, SCORE_ADD, SCORE_ADD}},
        {1, true, false}, rows, &counters));
    assert(rows.size() == 1 && rows[0].row == 1 && rows[0].score == std::nextafter(1.0, 2.0));
    assert(counters.skippedRanges == 1);
}

void TestTiesAndNull()
{
    MonotonicKeys emptyK({1});
    ReverseId filter;
    std::vector<RankedRow> rows;
    assert(CollectTopK(emptyK, filter, {}, {0, true, false}, rows));
    assert(emptyK.calls == 0 && filter.calls == 0);

    MonotonicKeys ties({1, 2, 3, 4, 5});
    ScanCounters counters{};
    assert(CollectTopK(ties, filter, {}, {2, true, false}, rows, &counters));
    assert(rows.size() == 2 && rows[0].row == 5 && rows[1].row == 4);
    assert(counters.skippedRanges == 0);

    MonotonicKeys nulls({1, 2, 3, 4, 5});
    assert(CollectTopK(nulls, filter, {{{{1.2, 0.75, 1}, {}, true}}, {0}}, {2, true, false}, rows,
        &counters));
    assert(rows.size() == 2 && rows[0].row == 5 && rows[1].row == 4 && rows[0].scoreIsNull);
    assert(counters.skippedRanges == 0 && counters.scored == 0 && !counters.hasThreshold);
    assert(counters.scorePrechecks == 0 && counters.scorePruned == 0);
}

} // namespace

int main()
{
    TestNestedSeek();
    TestLazyPositionReads();
    TestUnionDoesNotReseekAheadOrExhaustedChildren();
    TestOverlappingSegments();
    TestInterleavedPostingLookups();
    TestImpactMemoAcrossOverlappingRanges();
    TestFragmentedRanges();
    TestBoundReuseAcrossTiesAndUnknownRanges();
    TestIndependentTermBoundsAndScratchReset();
    TestPreseekPrunesBeforeCandidateReads();
    TestAdaptiveBoundsScoreWhilePausedAndResume();
    TestParenthesizedScoreOrder();
    TestTiesAndNull();
    TestMultiIndexSearch();
}
