/*
 * Copyright (c) 2026 Huawei Technologies Co., Ltd.
 * Licensed under Mulan PSL v2.
 * You can use this software according to the terms and conditions of the Mulan PSL v2.
 * You may obtain a copy of Mulan PSL v2 at:
 *     http://license.coscl.org.cn/MulanPSL2
 */

#include "access/datavec/bm25_position_scan.h"

#include <algorithm>
#include <array>
#include <cmath>
#include <limits>

namespace bm25_position {

template<typename Row, typename FrequencyOf>
static std::vector<TermFrequency> BuildBlockImpacts(const std::vector<Row>& postings, FrequencyOf frequencyOf)
{
    if (postings.size() <= 1) {
        return {};
    }
    // Scan highest TF first; a pair is useful only when it improves the shortest length.
    std::array<TermFrequency, MAX_BLOCK_IMPACTS> frontier;
    std::vector<TermFrequency> order;
    order.reserve(postings.size());
    for (const auto& posting : postings) {
        order.push_back(frequencyOf(posting));
    }
    std::sort(order.begin(), order.end(), [](const TermFrequency& a, const TermFrequency& b) {
        return a.tf == b.tf ? a.documentLength < b.documentLength : a.tf > b.tf;
    });
    std::size_t count = 0;
    for (const auto& pair : order) {
        if (count == 0 || pair.documentLength < frontier[count - 1].documentLength) {
            if (count == frontier.size()) {
                return {};
            }
            frontier[count++] = pair;
        }
    }
    std::reverse(frontier.begin(), frontier.begin() + count);
    return std::vector<TermFrequency>(frontier.begin(), frontier.begin() + count);
}

std::vector<TermFrequency> BuildBlockImpacts(const std::vector<BlockPosting>& postings)
{
    return BuildBlockImpacts(postings, [](const BlockPosting& posting) {
        return TermFrequency{posting.positions.size(), posting.documentLength};
    });
}

std::vector<TermFrequency> BuildBlockImpacts(const std::vector<PostingBlockRowStats>& stats)
{
    return BuildBlockImpacts(stats, [](const PostingBlockRowStats& row) {
        return TermFrequency{row.tf, row.documentLength};
    });
}

static double ScoreImpacts(const std::vector<TermFrequency>& impacts, const ScoringParameters& parameters,
    double idf, std::uint64_t queryTf)
{
    double upper = 0.0;
    for (const auto& pair : impacts) {
        // These are actual pairs. Use the exact scorer, whose nonnegative operations preserve the dominance order.
        const double score = TermScore(parameters, pair.tf, pair.documentLength, idf, queryTf);
        if (!std::isfinite(score)) {
            return std::numeric_limits<double>::infinity();
        }
        upper = std::max(upper, score);
    }
    return upper;
}

bool ScoreCursor::ScoreUpper(RowKey firstKey, const ScoringParameters& parameters, double idf,
    std::uint64_t queryTf, RowKey& lastKey, double& upper, ScanCounters* counters)
{
    TermRange range{};
    if (!AdvanceShallow(firstKey, range) || range.lastKey < firstKey) {
        return false;
    }
    lastKey = range.lastKey;
    if (!range.known) {
        if (counters != nullptr) {
            ++counters->fallbackTermBounds;
        }
        upper = std::numeric_limits<double>::infinity();
        return true;
    }
    if (range.impacts == nullptr || range.impacts->empty()) {
        if (counters != nullptr && range.maxTf != 0) {
            ++counters->fallbackTermBounds;
        }
        upper = TermUpperBound(parameters, range.maxTf, range.minDocumentLength, idf, queryTf);
        return true;
    }
    upper = ScoreImpacts(*range.impacts, parameters, idf, queryTf);
    if (counters != nullptr) {
        ++counters->pairedTermBounds;
    }
    return true;
}

BooleanCursor::BooleanCursor(Operation operation, const std::vector<KeyCursor*>& children)
    : operation_(operation), children_(children),
      unionChildren_(operation == Operation::Union ? children.size() : 0)
{}

ScanStep BooleanCursor::Seek(RowKey target, RowKey& found)
{
    if (children_.empty() || exhausted_) {
        return ScanStep::End;
    }
    // A child intersection may have advanced past another branch's hit.
    if (hasKey_ && cachedKey_ >= target) {
        found = cachedKey_;
        return ScanStep::Found;
    }

    if (operation_ == Operation::Union) {
        bool any = false;
        for (std::size_t i = 0; i < children_.size(); ++i) {
            auto& next = unionChildren_[i];
            if (next.step == ScanStep::End) {
                continue;
            }
            if (next.step != ScanStep::Found || next.key < target) {
                auto* child = children_[i];
                next.step = child == nullptr ? ScanStep::Error : child->Seek(target, next.key);
                if (next.step == ScanStep::Error || (next.step == ScanStep::Found && next.key < target)) {
                    next.step = ScanStep::Error;
                    return ScanStep::Error;
                }
            }
            if (next.step == ScanStep::Found && (!any || next.key < found)) {
                any = true;
                found = next.key;
            }
        }
        if (any) {
            cachedKey_ = found;
            hasKey_ = true;
        } else {
            exhausted_ = true;
        }
        return any ? ScanStep::Found : ScanStep::End;
    }

    for (std::size_t i = 0; i < children_.size();) {
        RowKey key = 0;
        const ScanStep step = children_[i] == nullptr ? ScanStep::Error : children_[i]->Seek(target, key);
        if (step != ScanStep::Found) {
            exhausted_ = step == ScanStep::End;
            return step;
        }
        if (key < target) {
            return ScanStep::Error;
        }
        if (key != target) {
            target = key;
            i = (i == 0) ? 1 : 0;
        } else {
            ++i;
        }
    }
    found = target;
    cachedKey_ = found;
    hasKey_ = true;
    return ScanStep::Found;
}

namespace {

// Most requests revisit the current interval or move to its immediate successor.
// A hint narrows the search without depending on the order of exact reads or shallow probes.
template <typename Entry, typename KeyOf>
inline std::size_t LowerBoundFromHint(const std::vector<Entry>& entries, RowKey target, std::size_t hint, KeyOf keyOf)
{
    const auto count = entries.size();
    std::size_t first = 0;
    std::size_t last = count;
    if (hint < count) {
        if (target > keyOf(entries[hint])) {
            ++hint;
            if (hint == count || target <= keyOf(entries[hint])) {
                return hint;
            }
            first = hint + 1;
        } else {
            if (hint == 0 || target > keyOf(entries[hint - 1])) {
                return hint;
            }
            last = hint;
        }
    } else if (count == 0 || target > keyOf(entries.back())) {
        return count;
    }
    const auto it = std::lower_bound(entries.begin() + first, entries.begin() + last, target,
        [keyOf](const Entry& entry, RowKey key) { return keyOf(entry) < key; });
    return static_cast<std::size_t>(it - entries.begin());
}

} // namespace

BlockCursor::BlockCursor(PostingSource& source, const std::vector<BlockDirectoryEntry>& directory,
    ScanCounters* counters)
    : source_(source), directory_(directory), counters_(counters), blockHint_(directory.size()),
      loadedKeyBlock_(directory.size()), loadedStatsBlock_(directory.size())
{
    for (std::size_t i = 0; i < directory_.size(); ++i) {
        const auto& header = directory_[i].header;
        if (!block_detail::IsValidHeader(header) || (i != 0 && directory_[i - 1].header.lastKey >= header.firstKey)) {
            valid_ = false;
            break;
        }
    }
}

std::size_t BlockCursor::FindBlock(RowKey target)
{
    blockHint_ = LowerBoundFromHint(directory_, target, blockHint_,
        [](const BlockDirectoryEntry& entry) { return entry.header.lastKey; });
    return blockHint_;
}

std::size_t BlockCursor::FindKey(RowKey target)
{
    keyHint_ = LowerBoundFromHint(keys_, target, keyHint_, [](RowKey key) { return key; });
    return keyHint_;
}

void BlockCursor::ReleaseLargeScratch()
{
    constexpr std::size_t RETAINED_SCRATCH_LIMIT = 8 * 1024;
    if (scratch_.capacity() > RETAINED_SCRATCH_LIMIT) {
        std::vector<std::uint8_t>().swap(scratch_);
    }
}

bool BlockCursor::LoadKeys(std::size_t block)
{
    if (loadedKeyBlock_ == block) {
        return true;
    }
    const auto& entry = directory_[block];
    const bool decoded = source_.ReadBytes(entry.block, PostingStream::Keys, 0, entry.header.keyBytes, scratch_) &&
        DecodePostingBlockKeys(entry.header, PostingBlockBytes(scratch_), &keys_);
    ReleaseLargeScratch();
    if (!decoded) {
        return false;
    }
    if (counters_ != nullptr) {
        counters_->keyDecodes += keys_.size();
    }
    loadedKeyBlock_ = block;
    keyHint_ = 0;
    return true;
}

ScanStep BlockCursor::Seek(RowKey target, RowKey& found)
{
    if (!valid_) {
        return ScanStep::Error;
    }
    const auto block = FindBlock(target);
    if (block == directory_.size()) {
        return ScanStep::End;
    }
    const auto& header = directory_[block].header;
    // A verified directory's first key is already a candidate. This lets
    // whole blocks be pruned without loading even the key stream.
    if (target <= header.firstKey) {
        found = header.firstKey;
        return ScanStep::Found;
    }
    if (target == header.lastKey) {
        found = header.lastKey;
        return ScanStep::Found;
    }
    if (!LoadKeys(block)) {
        return ScanStep::Error;
    }
    const auto next = FindKey(target);
    if (next == keys_.size()) {
        return ScanStep::Error;
    }
    found = keys_[next];
    return ScanStep::Found;
}

ScanStep BlockCursor::ReadStats(RowKey key, const PostingBlockRowStats*& stats)
{
    if (!valid_) {
        return ScanStep::Error;
    }
    const auto block = FindBlock(key);
    if (block == directory_.size() || key < directory_[block].header.firstKey) {
        return ScanStep::End;
    }
    const auto& entry = directory_[block];
    std::size_t row;
    if (key == entry.header.firstKey) {
        row = 0;
    } else if (key == entry.header.lastKey) {
        row = entry.header.postingCount - 1;
    } else {
        if (!LoadKeys(block)) {
            return ScanStep::Error;
        }
        row = FindKey(key);
        if (row == keys_.size() || keys_[row] != key) {
            return ScanStep::End;
        }
    }
    if (loadedStatsBlock_ != block) {
        const bool decoded = source_.ReadBytes(entry.block, PostingStream::Stats, 0, entry.header.statsBytes, scratch_) &&
            DecodePostingBlockStats(entry.header, PostingBlockBytes(scratch_), &stats_);
        ReleaseLargeScratch();
        if (!decoded) {
            return ScanStep::Error;
        }
        if (counters_ != nullptr) {
            counters_->tfDecodes += stats_.size();
        }
        loadedStatsBlock_ = block;
    }
    stats = &stats_[row];
    return ScanStep::Found;
}

ScanStep BlockCursor::Read(RowKey key, TermFrequency& result)
{
    const PostingBlockRowStats* stats = nullptr;
    const auto step = ReadStats(key, stats);
    if (step == ScanStep::Found) {
        result = TermFrequency{stats->tf, stats->documentLength};
    }
    return step;
}

ScanStep BlockCursor::ReadAccountingOwner(RowKey key, bool& owner)
{
    const PostingBlockRowStats* stats = nullptr;
    const auto step = ReadStats(key, stats);
    if (step == ScanStep::Found) {
        owner = HasAccountingOwner(*stats);
    }
    return step;
}

bool BlockCursor::AdvanceShallow(RowKey firstKey, TermRange& result)
{
    if (!valid_) {
        return false;
    }
    const auto block = FindBlock(firstKey);
    if (block == directory_.size()) {
        result = TermRange{std::numeric_limits<RowKey>::max(), 0, 0, true};
    } else {
        const auto& entry = directory_[block];
        const auto& header = entry.header;
        result = firstKey < header.firstKey ? TermRange{header.firstKey - 1, 0, 0, true} :
            TermRange{header.lastKey, header.maxTf, header.minDocumentLength, true, &entry.impacts};
    }
    return true;
}

ScanStep BlockCursor::ReadPositions(RowKey key, std::vector<std::uint64_t>& positions)
{
    const PostingBlockRowStats* stats = nullptr;
    const auto step = ReadStats(key, stats);
    if (step != ScanStep::Found) {
        return step;
    }
    const bool decoded = source_.ReadBytes(directory_[loadedStatsBlock_].block, PostingStream::Positions,
        PostingPositionOffset(*stats), stats->positionBytes, scratch_) && scratch_.size() == stats->positionBytes &&
        DecodePostingPositionSlice(PostingBlockBytes(scratch_), stats->tf, &positions);
    ReleaseLargeScratch();
    if (!decoded) {
        return ScanStep::Error;
    }
    if (counters_ != nullptr) {
        counters_->positionDecodes += positions.size();
    }
    return ScanStep::Found;
}

MergedPostingCursor::MergedPostingCursor(const std::vector<BlockCursor*>& segments)
    : segments_(segments), impactMemos_(segments.size()),
      keys_(BooleanCursor::Operation::Union, std::vector<KeyCursor*>(segments.begin(), segments.end()))
{}

ScanStep MergedPostingCursor::Seek(RowKey target, RowKey& found)
{
    return keys_.Seek(target, found);
}

ScanStep MergedPostingCursor::Read(RowKey key, TermFrequency& result)
{
    for (auto* segment : segments_) {
        const auto step = segment == nullptr ? ScanStep::Error : segment->Read(key, result);
        if (step != ScanStep::End) {
            return step;
        }
    }
    return ScanStep::End;
}

ScanStep MergedPostingCursor::ReadAccountingOwner(RowKey key, bool& owner)
{
    for (auto* segment : segments_) {
        const auto step = segment == nullptr ? ScanStep::Error : segment->ReadAccountingOwner(key, owner);
        if (step != ScanStep::End) {
            return step;
        }
    }
    return ScanStep::End;
}

bool MergedPostingCursor::AdvanceShallow(RowKey firstKey, TermRange& result)
{
    result = TermRange{std::numeric_limits<RowKey>::max(), 0, 0, true};
    for (auto* segment : segments_) {
        TermRange range{};
        if (segment == nullptr || !segment->AdvanceShallow(firstKey, range)) {
            return false;
        }
        result.known = result.known && range.known;
        result.lastKey = std::min(result.lastKey, range.lastKey);
        if (range.maxTf != 0) {
            result.minDocumentLength = result.maxTf == 0 ? range.minDocumentLength :
                std::min(result.minDocumentLength, range.minDocumentLength);
            result.maxTf = std::max(result.maxTf, range.maxTf);
        }
    }
    return true;
}

bool MergedPostingCursor::ScoreUpper(RowKey firstKey, const ScoringParameters& parameters, double idf,
    std::uint64_t queryTf, RowKey& lastKey, double& upper, ScanCounters* counters)
{
    lastKey = std::numeric_limits<RowKey>::max();
    upper = 0.0;
    TermRange fallback{lastKey, 0, 0, true};
    bool usedImpacts = false;
    for (std::size_t i = 0; i < segments_.size(); ++i) {
        auto* segment = segments_[i];
        TermRange range{};
        if (segment == nullptr || !segment->AdvanceShallow(firstKey, range) || range.lastKey < firstKey) {
            return false;
        }
        lastKey = std::min(lastKey, range.lastKey);
        if (range.known && range.impacts != nullptr && !range.impacts->empty()) {
            usedImpacts = true;
            auto& memo = impactMemos_[i];
            if (memo.impacts == range.impacts && memo.parameters.k1 == parameters.k1 &&
                memo.parameters.b == parameters.b && memo.parameters.averageLength == parameters.averageLength &&
                memo.idf == idf && memo.queryTf == queryTf) {
                if (counters != nullptr) {
                    ++counters->pairedImpactMemoHits;
                }
            } else {
                memo.impacts = range.impacts;
                memo.parameters = parameters;
                memo.idf = idf;
                memo.queryTf = queryTf;
                memo.upper = ScoreImpacts(*range.impacts, parameters, idf, queryTf);
                if (counters != nullptr) {
                    ++counters->pairedImpactFormulaEvaluations;
                }
            }
            upper = std::max(upper, memo.upper);
        } else {
            fallback.known = fallback.known && range.known;
            if (range.maxTf != 0) {
                fallback.minDocumentLength = fallback.maxTf == 0 ? range.minDocumentLength :
                    std::min(fallback.minDocumentLength, range.minDocumentLength);
                fallback.maxTf = std::max(fallback.maxTf, range.maxTf);
            }
        }
    }
    if (!fallback.known || fallback.maxTf != 0) {
        const double fallbackUpper = fallback.known ?
            TermUpperBound(parameters, fallback.maxTf, fallback.minDocumentLength, idf, queryTf) :
            std::numeric_limits<double>::infinity();
        upper = std::max(upper, fallbackUpper);
        if (counters != nullptr) {
            ++counters->fallbackTermBounds;
        }
    }
    if (counters != nullptr && usedImpacts) {
        ++counters->pairedTermBounds;
    }
    return true;
}

ScanStep MergedPostingCursor::ReadPositions(RowKey key, std::vector<std::uint64_t>& positions)
{
    for (auto* segment : segments_) {
        const auto step = segment == nullptr ? ScanStep::Error : segment->ReadPositions(key, positions);
        if (step != ScanStep::End) {
            return step;
        }
    }
    return ScanStep::End;
}

bool MatchOrderedPhrase(const std::vector<PhraseTerm>& terms)
{
    if (terms.empty()) {
        return false;
    }
    std::size_t anchor = 0;
    for (std::size_t i = 0; i < terms.size(); ++i) {
        if (terms[i].documentPositions == nullptr || terms[i].documentPositions->empty() ||
            (i > 0 && terms[i - 1].queryPosition >= terms[i].queryPosition)) {
            return false;
        }
        if (terms[i].documentPositions->size() < terms[anchor].documentPositions->size()) {
            anchor = i;
        }
    }

    const auto queryBase = terms.front().queryPosition;
    const auto anchorOffset = terms[anchor].queryPosition - queryBase;
    const auto lastOffset = terms.back().queryPosition - queryBase;
    for (const auto pos : *terms[anchor].documentPositions) {
        if (pos < anchorOffset) {
            continue;
        }
        const auto base = pos - anchorOffset;
        if (lastOffset > std::numeric_limits<std::uint64_t>::max() - base) {
            break;
        }
        bool matches = true;
        for (std::size_t i = 0; i < terms.size(); ++i) {
            const auto& positions = *terms[i].documentPositions;
            if (i != anchor && !std::binary_search(positions.begin(), positions.end(),
                base + (terms[i].queryPosition - queryBase))) {
                matches = false;
                break;
            }
        }
        if (matches) {
            return true;
        }
    }
    return false;
}

namespace {

struct BetterRank {
    const TopKOptions& options;

    bool operator()(const RankedRow& a, const RankedRow& b) const
    {
        if (options.compare != nullptr) {
            const int cmp = options.compare(a, b, options.compareContext);
            return cmp == 0 ? a.row < b.row : cmp < 0;
        }
        if (a.scoreIsNull != b.scoreIsNull) {
            return a.scoreIsNull == options.scoreNullsFirst;
        }
        if (!a.scoreIsNull && a.score != b.score) {
            return a.score > b.score;
        }
        if (a.secondary.isNull != b.secondary.isNull) {
            return a.secondary.isNull == options.secondaryNullsFirst;
        }
        if (!a.secondary.isNull && a.secondary.value != b.secondary.value) {
            return a.secondary.value < b.secondary.value;
        }
        return a.row < b.row;
    }
};

bool ValidateScoreExpression(const ScoreExpression& expression)
{
    if (expression.groups.empty()) {
        return expression.ops.empty();
    }
    if (expression.groups.size() > MAX_SCORE_GROUPS) {
        return false;
    }
    std::size_t depth = 0;
    std::size_t nextGroup = 0;
    for (const auto op : expression.ops) {
        if (op == SCORE_ADD) {
            if (depth < 2) {
                return false;
            }
            --depth;
        } else {
            if (op != nextGroup || nextGroup == expression.groups.size()) {
                return false;
            }
            ++nextGroup;
            ++depth;
        }
    }
    return depth == 1 && nextGroup == expression.groups.size();
}

template <typename EvaluateGroup, typename Add>
bool EvaluateScoreExpression(const ScoreExpression& expression, EvaluateGroup evaluateGroup, Add add, double& result)
{
    double stack[MAX_SCORE_GROUPS];
    std::size_t depth = 0;
    for (const auto op : expression.ops) {
        if (op == SCORE_ADD) {
            --depth;
            stack[depth - 1] = add(stack[depth - 1], stack[depth]);
        } else {
            if (!evaluateGroup(expression.groups[op], stack[depth])) {
                return false;
            }
            ++depth;
        }
    }
    result = depth == 0 ? 0.0 : stack[0];
    return true;
}

bool ScoreAt(const ScoreExpression& expression, RowKey key, double& score)
{
    const auto exactGroup = [key](const ScoreGroup& group, double& subtotal) {
        subtotal = 0.0;
        for (const auto& term : group.terms) {
            TermFrequency frequency{};
            const auto step = term.cursor->Read(key, frequency);
            if (step == ScanStep::Error) {
                return false;
            }
            if (step == ScanStep::Found) {
                const double termScore = TermScore(group.parameters, frequency.tf, frequency.documentLength,
                    term.idf, term.queryTf);
                if (!std::isfinite(termScore)) {
                    return false;
                }
                subtotal += termScore;
            }
        }
        return true;
    };
    return EvaluateScoreExpression(expression, exactGroup, [](double lhs, double rhs) { return lhs + rhs; }, score) &&
        std::isfinite(score);
}

bool RangeBound(const ScoreExpression& expression, RowKey from, std::vector<TopKScratch::TermBound>& termBounds,
    RowKey& last, double& upper, ScanCounters& stats)
{
    last = std::numeric_limits<RowKey>::max();
    auto cached = termBounds.begin();
    const auto boundGroup = [from, &last, &cached, &stats](const ScoreGroup& group, double& subtotal) {
        subtotal = 0.0;
        for (const auto& term : group.terms) {
            auto& bound = *cached++;
            // A joint range can end while another term's range still covers later candidates.
            if (!bound.valid || from > bound.lastKey) {
                if (!term.cursor->ScoreUpper(from, group.parameters, term.idf, term.queryTf,
                    bound.lastKey, bound.upper, &stats) || bound.lastKey < from) {
                    return false;
                }
                bound.valid = true;
                ++stats.termBoundComputations;
            }
            last = std::min(last, bound.lastKey);
            subtotal = AddUpperBound(subtotal, bound.upper);
        }
        return true;
    };
    return EvaluateScoreExpression(expression, boundGroup, AddUpperBound, upper);
}

} // namespace

bool CollectTopK(KeyCursor& candidates, AdmissionFilter& filter, const ScoreExpression& expression,
    const TopKOptions& options, std::vector<RankedRow>& result, ScanCounters* counters,
    TopKScratch* scratch)
{
    ScanCounters localStats{};
    auto& stats = counters == nullptr ? localStats : *counters;
    stats.candidates = 0;
    stats.candidateSeekCalls = 0;
    stats.preseekBoundChecks = 0;
    stats.preseekComputedRanges = 0;
    stats.preseekSkippedRanges = 0;
    stats.preseekForcedSeeks = 0;
    stats.filtered = 0;
    stats.scored = 0;
    stats.scorePrechecks = 0;
    stats.scorePruned = 0;
    stats.skippedRanges = 0;
    stats.boundRanges = 0;
    stats.termBoundComputations = 0;
    stats.pairedTermBounds = 0;
    stats.fallbackTermBounds = 0;
    stats.pairedImpactFormulaEvaluations = 0;
    stats.pairedImpactMemoHits = 0;
    stats.pruningPauses = 0;
    stats.pruningPausedCandidates = 0;
    stats.hasThreshold = false;
    stats.firstThresholdRow = 0;
    stats.firstThresholdScore = 0.0;
    stats.firstSkippedRow = 0;
    stats.firstSkippedEnd = 0;
    if (options.k == 0) {
        result.clear();
        return true;
    }

    if (!ValidateScoreExpression(expression)) {
        return false;
    }
    bool nullScore = false;
    std::size_t termCount = 0;
    for (const auto& group : expression.groups) {
        nullScore = nullScore || group.nullQuery;
        termCount += group.terms.size();
        if (!group.nullQuery && !group.parameters.IsValid()) {
            return false;
        }
        for (const auto& term : group.terms) {
            if (term.cursor == nullptr || !std::isfinite(term.idf) || term.idf < 0 || term.queryTf == 0) {
                return false;
            }
        }
    }

    const BetterRank better{options};
    TopKScratch local;
    auto& work = scratch == nullptr ? local : *scratch;
    auto& heap = work.ranked;
    heap.clear();
    const bool allowScorePrecheck = options.allowScorePrecheck && !nullScore;
    if (!nullScore) {
        work.termBounds.assign(termCount, TopKScratch::TermBound{});
    }
    constexpr RowKey lastPossible = std::numeric_limits<RowKey>::max();
    constexpr std::uint32_t unproductiveRangeLimit = 128;
    constexpr std::uint32_t pauseLength = 4096;
    constexpr std::uint32_t preseekRangeLimit = 128;
    std::uint32_t unproductiveRanges = 0;
    std::uint32_t pauseRemaining = 0;
    std::uint32_t consecutivePreseekSkips = 0;
    bool hasBound = false;
    RowKey boundEnd = 0;
    double bound = 0.0;
    for (RowKey target = 0;;) {
        // Filtering can end before an independent scoring column. Bound the
        // number of score intervals visited before checking candidate progress.
        const bool forceSeek = consecutivePreseekSkips == preseekRangeLimit;
        stats.preseekForcedSeeks += forceSeek;
        bool skipBeforeSeek = false;
        {
            ScopedScanTimer timer(&stats, ScanTiming::Bound);
            // The heap contains only admitted rows. A strict score bound for
            // every key in this interval can reject it before AND/OR candidate
            // discovery, including when scoring and filtering use other terms.
            if (!forceSeek && !nullScore && heap.size() == options.k && pauseRemaining == 0) {
                ++stats.preseekBoundChecks;
                if (!hasBound || target > boundEnd) {
                    if (hasBound && ++unproductiveRanges == unproductiveRangeLimit) {
                        // No candidate has been consumed yet. The after-Seek
                        // path counts down the first of these paused rows.
                        pauseRemaining = pauseLength;
                        unproductiveRanges = 0;
                        hasBound = false;
                        ++stats.pruningPauses;
                    } else {
                        if (!RangeBound(expression, target, work.termBounds, boundEnd, bound, stats)) {
                            return false;
                        }
                        hasBound = true;
                        ++stats.boundRanges;
                        ++stats.preseekComputedRanges;
                    }
                }
                // Equal primary scores still need admission and the SQL tie-break.
                skipBeforeSeek = hasBound && bound < heap.front().score;
            }
        }
        if (skipBeforeSeek) {
            if (stats.skippedRanges == 0) {
                stats.firstSkippedRow = target;
                stats.firstSkippedEnd = boundEnd;
            }
            ++stats.skippedRanges;
            ++stats.preseekSkippedRanges;
            ++consecutivePreseekSkips;
            hasBound = false;
            unproductiveRanges = 0;
            if (boundEnd == lastPossible) {
                break;
            }
            target = boundEnd + 1;
            continue;
        }
        RowKey row = 0;
        ScanStep step;
        {
            ScopedScanTimer timer(&stats, ScanTiming::CandidateSeek);
            ++stats.candidateSeekCalls;
            step = candidates.Seek(target, row);
        }
        consecutivePreseekSkips = 0;
        if (step == ScanStep::End) {
            break;
        }
        if (step == ScanStep::Error || row < target) {
            return false;
        }
        ++stats.candidates;
        RowKey last = row;
        bool skip = false;
        {
            ScopedScanTimer timer(&stats, ScanTiming::Bound);
            if (pauseRemaining != 0) {
                --pauseRemaining;
                ++stats.pruningPausedCandidates;
            } else if (!nullScore && heap.size() == options.k) {
                // A bound computed for an earlier candidate still covers the
                // suffix of that range. Compare it to the current threshold.
                if (!hasBound || row > boundEnd) {
                    if (hasBound && ++unproductiveRanges == unproductiveRangeLimit) {
                        // Check every row for a while, then try pruning again in the next range.
                        pauseRemaining = pauseLength - 1;
                        unproductiveRanges = 0;
                        hasBound = false;
                        ++stats.pruningPauses;
                        ++stats.pruningPausedCandidates;
                    } else {
                        if (!RangeBound(expression, row, work.termBounds, boundEnd, bound, stats)) {
                            return false;
                        }
                        hasBound = true;
                        ++stats.boundRanges;
                    }
                }
                // Equal primary scores can still change the answer via the secondary key.
                skip = hasBound && bound < heap.front().score;
            }
            }

        if (skip) {
            if (stats.skippedRanges == 0) {
                stats.firstSkippedRow = row;
                stats.firstSkippedEnd = boundEnd;
            }
            ++stats.skippedRanges;
            last = boundEnd;
            hasBound = false;
            unproductiveRanges = 0;
        } else {
            RankedRow current{row, 0.0, nullScore, {0, false}};
            const bool precheck = allowScorePrecheck && heap.size() == options.k;
            if (precheck) {
                {
                    ScopedScanTimer timer(&stats, ScanTiming::Score);
                    if (!ScoreAt(expression, row, current.score)) {
                        return false;
                    }
                }
                ++stats.scorePrechecks;
                // The heap contains only admitted rows. Equal scores still need the SQL tie-break.
                if (current.score < heap.front().score) {
                    ++stats.scorePruned;
                    if (row == lastPossible) {
                        break;
                    }
                    target = row + 1;
                    continue;
                }
            }
            ScanStep admitted;
            {
                ScopedScanTimer timer(&stats, ScanTiming::Admission);
                admitted = filter.Check(row, current.secondary);
            }
            if (admitted == ScanStep::Error) {
                return false;
            }
            if (admitted == ScanStep::End) {
                ++stats.filtered;
            } else {
                if (!nullScore) {
                    if (!precheck) {
                        ScopedScanTimer timer(&stats, ScanTiming::Score);
                        if (!ScoreAt(expression, row, current.score)) {
                            return false;
                        }
                    }
                    ++stats.scored;
                }
                ScopedScanTimer timer(&stats, ScanTiming::TopK);
                if (heap.size() == options.k && better(current, heap.front())) {
                    std::pop_heap(heap.begin(), heap.end(), better);
                    heap.pop_back();
                }
                if (heap.size() < options.k) {
                    heap.push_back(current);
                    std::push_heap(heap.begin(), heap.end(), better);
                    if (!nullScore && !stats.hasThreshold && heap.size() == options.k) {
                        stats.hasThreshold = true;
                        stats.firstThresholdRow = row;
                        stats.firstThresholdScore = heap.front().score;
                    }
                }
            }
        }
        if (last == lastPossible) {
            break;
        }
        target = last + 1;
    }

    {
        ScopedScanTimer timer(&stats, ScanTiming::TopK);
        std::sort_heap(heap.begin(), heap.end(), better);
        result.swap(heap);
        heap.clear();
    }
    return true;
}

} // namespace bm25_position
