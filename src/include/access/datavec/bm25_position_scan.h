/*
 * Copyright (c) 2026 Huawei Technologies Co., Ltd.
 * Licensed under Mulan PSL v2.
 * You can use this software according to the terms and conditions of the Mulan PSL v2.
 * You may obtain a copy of Mulan PSL v2 at:
 *     http://license.coscl.org.cn/MulanPSL2
 */

#ifndef BM25_POSITION_SCAN_H
#define BM25_POSITION_SCAN_H

#include <cstddef>
#include <cstdint>
#include <chrono>
#include <limits>
#include <vector>

#include "access/datavec/bm25_position_block.h"
#include "access/datavec/bm25_position_score.h"

namespace bm25_position {

using RowKey = std::uint64_t;

enum class ScanStep { Found, End, Error };

// Timings are inclusive: Prepare contains LookupCapture; LookupCapture contains
// NodeDecode and DeltaEncode; Admission contains HeapQual and position work.
// CollectTopK must preserve these fields populated during query preparation.
enum class ScanTiming : std::size_t {
    Execution, Prepare, LookupCapture, NodeDecode, DeltaEncode, CandidateSeek,
    Bound, Score, Admission, HeapQual, PositionRead, PositionMatch, TopK, Output, Count
};

// Backend scans reserve a conservative envelope before growing their private
// C++ containers. Portable callers and maintenance operations leave this unset.
// Exhaustion is a C++ exception so temporary objects unwind before the backend
// closes the attempt and selects its retained ordinary SQL plan.
struct ScanMemoryBudgetExceeded {};

inline std::uint64_t ScanMemorySum(std::uint64_t a, std::uint64_t b)
{
    const auto limit = std::numeric_limits<std::uint64_t>::max();
    return b > limit - a ? limit : a + b;
}

inline std::uint64_t ScanMemoryProduct(std::uint64_t a, std::uint64_t b)
{
    const auto limit = std::numeric_limits<std::uint64_t>::max();
    return a != 0 && b > limit / a ? limit : a * b;
}

class ScanMemoryBudget {
public:
    explicit ScanMemoryBudget(std::uint64_t limit = 0) : limit_(limit) {}

    void Charge(std::uint64_t bytes)
    {
        if (used_ > limit_ || bytes > limit_ - used_) {
            throw ScanMemoryBudgetExceeded{};
        }
        used_ += bytes;
    }

    std::uint64_t Used() const { return used_; }
    std::uint64_t Limit() const { return limit_; }

private:
    std::uint64_t limit_;
    std::uint64_t used_ = 0;
};

struct ScanCounters {
    std::uint64_t candidates;
    std::uint64_t candidateSeekCalls;
    std::uint64_t preseekBoundChecks;
    std::uint64_t preseekComputedRanges;
    std::uint64_t preseekSkippedRanges;
    std::uint64_t preseekForcedSeeks;
    std::uint64_t filtered;
    std::uint64_t scored;
    std::uint64_t scorePrechecks;
    std::uint64_t scorePruned;
    std::uint64_t skippedRanges;
    std::uint64_t boundRanges;
    std::uint64_t termBoundComputations;
    std::uint64_t pairedTermBounds;
    std::uint64_t fallbackTermBounds;
    std::uint64_t pruningPauses;
    std::uint64_t pruningPausedCandidates;
    RowKey firstThresholdRow;
    double firstThresholdScore;
    bool hasThreshold;
    std::uint64_t heapFetches;
    std::uint64_t keyDecodes;
    std::uint64_t tfDecodes;
    std::uint64_t positionDecodes;
    std::uint64_t directoryPageAccesses;
    std::uint64_t postingPageAccesses;
    std::uint64_t directoryPageReads;
    std::uint64_t postingPageReads;
    std::uint64_t heapPageReads;
    RowKey firstSkippedRow;
    RowKey firstSkippedEnd;
    std::uint64_t pairedImpactFormulaEvaluations = 0;
    std::uint64_t pairedImpactMemoHits = 0;
    bool timingEnabled = false;
    std::uint64_t timingNanos[static_cast<std::size_t>(ScanTiming::Count)]{};
    ScanMemoryBudget* memoryBudget = nullptr;
    std::uint64_t directoryScratchBytes = 0;
    std::uint64_t reservedMemoryBytes = 0;
    std::uint64_t memoryLimitBytes = 0;
};

inline void ChargeScanMemory(ScanCounters* counters, std::uint64_t bytes)
{
    if (counters != nullptr && counters->memoryBudget != nullptr) {
        counters->memoryBudget->Charge(bytes);
    }
}

inline void ReserveScanMemory(ScanCounters* counters, std::uint64_t& reserved, std::uint64_t desired)
{
    if (desired > reserved) {
        ChargeScanMemory(counters, desired - reserved);
        reserved = desired;
    }
}

// A disabled timer performs no clock calls. Backend callers enable this only
// for EXPLAIN ANALYZE TIMING ON; standalone tests can opt in explicitly.
class ScopedScanTimer final {
public:
    ScopedScanTimer(ScanCounters* counters, ScanTiming phase)
        : total_(counters != nullptr && counters->timingEnabled ?
            &counters->timingNanos[static_cast<std::size_t>(phase)] : nullptr)
    {
        if (total_ != nullptr) {
            started_ = std::chrono::steady_clock::now();
        }
    }

    ~ScopedScanTimer()
    {
        if (total_ != nullptr) {
            *total_ += static_cast<std::uint64_t>(std::chrono::duration_cast<std::chrono::nanoseconds>(
                std::chrono::steady_clock::now() - started_).count());
        }
    }

    ScopedScanTimer(const ScopedScanTimer&) = delete;
    ScopedScanTimer& operator=(const ScopedScanTimer&) = delete;

private:
    std::uint64_t* total_;
    std::chrono::steady_clock::time_point started_;
};

class KeyCursor {
public:
    virtual ~KeyCursor() {}
    // Return the first key >= target; targets for one cursor must not decrease.
    virtual ScanStep Seek(RowKey target, RowKey& found) = 0;
};

class BooleanCursor final : public KeyCursor {
public:
    enum class Operation { Intersection, Union };

    // Children are independently positioned and owned by the caller.
    // For intersections, place the cheapest/rarest driver first.
    BooleanCursor(Operation operation, const std::vector<KeyCursor*>& children);
    ScanStep Seek(RowKey target, RowKey& found) override;

private:
    struct UnionChild {
        RowKey key = 0;
        ScanStep step = ScanStep::Error; // No result from this child yet.
    };

    Operation operation_;
    std::vector<KeyCursor*> children_;
    std::vector<UnionChild> unionChildren_;
    RowKey cachedKey_ = 0;
    bool hasKey_ = false;
    bool exhausted_ = false;
};

struct PhraseTerm {
    std::uint64_t queryPosition;
    const std::vector<std::uint64_t>* documentPositions;
};

// Positions in each list are sorted, distinct and belong to the same visible document.
// Repeated query words may refer to the same list.
bool MatchOrderedPhrase(const std::vector<PhraseTerm>& terms);

struct TermFrequency {
    std::uint64_t tf;
    std::uint64_t documentLength;
};

struct TermRange {
    RowKey lastKey;
    std::uint64_t maxTf;
    std::uint64_t minDocumentLength;
    bool known;
    const std::vector<TermFrequency>* impacts = nullptr;
};

class ScoreCursor {
public:
    virtual ~ScoreCursor() {}
    // Read TF/length for this exact key. End means no term at the key.
    virtual ScanStep Read(RowKey key, TermFrequency& result) = 0;
    // May not consume the exact read at firstKey. Unknown bounds need a
    // lastKey too. A known maxTf of zero certifies absence across all segments.
    virtual bool AdvanceShallow(RowKey firstKey, TermRange& result) = 0;
    virtual bool ScoreUpper(RowKey firstKey, const ScoringParameters& parameters, double idf,
        std::uint64_t queryTf, RowKey& lastKey, double& upper, ScanCounters* counters = nullptr);
};

enum class PostingStream { Keys, Stats, Positions };

class PostingSource {
public:
    virtual ~PostingSource() {}
    virtual bool ReadBytes(std::uint64_t block, PostingStream stream, std::size_t offset, std::size_t size,
        std::vector<std::uint8_t>& bytes) = 0;
};

struct BlockDirectoryEntry {
    std::uint64_t block;
    PostingBlockHeader header;
    std::vector<TermFrequency> impacts{};
};

constexpr std::size_t MAX_BLOCK_IMPACTS = 8;
std::vector<TermFrequency> BuildBlockImpacts(const std::vector<BlockPosting>& postings);
std::vector<TermFrequency> BuildBlockImpacts(const std::vector<PostingBlockRowStats>& stats);

// A cursor for one immutable, nonoverlapping segment. The caller pins its
// directory generation and supplies summaries verified before publication.
class BlockCursor final : public KeyCursor, public ScoreCursor {
public:
    BlockCursor(PostingSource& source, const std::vector<BlockDirectoryEntry>& directory,
        ScanCounters* counters = nullptr);
    ScanStep Seek(RowKey target, RowKey& found) override;
    ScanStep Read(RowKey key, TermFrequency& result) override;
    bool AdvanceShallow(RowKey firstKey, TermRange& result) override;
    ScanStep ReadPositions(RowKey key, std::vector<std::uint64_t>& positions);
    ScanStep ReadAccountingOwner(RowKey key, bool& owner);
    /* Preserve stored TF without loading external position payloads during rewrites. */

private:
    std::size_t FindBlock(RowKey target);
    std::size_t FindKey(RowKey target);
    bool LoadKeys(std::size_t block);
    ScanStep ReadStats(RowKey key, const PostingBlockRowStats*& stats);
    void ReleaseLargeScratch();

    PostingSource& source_;
    const std::vector<BlockDirectoryEntry>& directory_;
    ScanCounters* counters_;
    std::size_t blockHint_;
    std::size_t keyHint_ = 0;
    std::size_t loadedKeyBlock_;
    std::size_t loadedStatsBlock_;
    bool valid_ = true;
    std::vector<RowKey> keys_;
    std::vector<PostingBlockRowStats> stats_;
    std::vector<std::uint8_t> scratch_;
};

// Readers belong to the same pinned directory generation and are ordered
// from highest to lowest precedence. Each hit is a complete logical posting.
class MergedPostingCursor final : public KeyCursor, public ScoreCursor {
public:
    explicit MergedPostingCursor(const std::vector<BlockCursor*>& segments);
    ScanStep Seek(RowKey target, RowKey& found) override;
    ScanStep Read(RowKey key, TermFrequency& result) override;
    bool AdvanceShallow(RowKey firstKey, TermRange& result) override;
    bool ScoreUpper(RowKey firstKey, const ScoringParameters& parameters, double idf,
        std::uint64_t queryTf, RowKey& lastKey, double& upper, ScanCounters* counters = nullptr) override;
    ScanStep ReadPositions(RowKey key, std::vector<std::uint64_t>& positions);
    ScanStep ReadAccountingOwner(RowKey key, bool& owner);

private:
    struct ImpactMemo {
        const std::vector<TermFrequency>* impacts = nullptr;
        ScoringParameters parameters{};
        double idf = 0.0;
        std::uint64_t queryTf = 0;
        double upper = 0.0;
    };

    std::vector<BlockCursor*> segments_;
    // Directory impacts are immutable for this cursor's entire lifetime.
    // Keep independent entries: a short delta range must not evict the base.
    std::vector<ImpactMemo> impactMemos_;
    BooleanCursor keys_;
};

struct ScoreTerm {
    ScoreCursor* cursor;
    double idf;
    std::uint64_t queryTf;
};

struct ScoreGroup {
    ScoringParameters parameters;
    // The caller supplies terms in the same deterministic order as the SQL reference path.
    std::vector<ScoreTerm> terms;
    bool nullQuery;
};

constexpr std::size_t MAX_SCORE_GROUPS = 32;
constexpr std::size_t SCORE_ADD = MAX_SCORE_GROUPS;

struct ScoreExpression {
    std::vector<ScoreGroup> groups;
    // Postorder instructions: an index pushes the next group score; SCORE_ADD
    // combines the top two scores in the grouping of the original SQL tree.
    std::vector<std::size_t> ops;
};

struct SecondaryKey {
    std::int64_t value;
    bool isNull;
};

class AdmissionFilter {
public:
    virtual ~AdmissionFilter() {}
    // Return Found only for a visible row satisfying the full SQL predicate.
    // End rejects this candidate; Error aborts the scan.
    virtual ScanStep Check(RowKey row, SecondaryKey& secondaryKey) = 0;
};

struct RankedRow {
    RowKey row;
    double score;
    bool scoreIsNull;
    SecondaryKey secondary;
    std::uint32_t partition = 0;
};

struct TopKOptions {
    std::size_t k;
    bool scoreNullsFirst;
    bool secondaryNullsFirst;
    int (*compare)(const RankedRow&, const RankedRow&, void*) = nullptr;
    void* compareContext = nullptr;
    bool allowScorePrecheck = true;
};

struct TopKScratch {
    struct TermBound {
        RowKey lastKey = 0;
        double upper = 0.0;
        bool valid = false;
    };

    std::vector<RankedRow> ranked;
    std::vector<TermBound> termBounds;
};

// The comparator must sort by score DESC for score pruning. The default
// comparator uses an ascending integer secondary key for standalone callers.
// Result is replaced only after a complete, successful scan.
// Only collector counters are written; admission and posting counters are
// accumulated independently by the supplied cursors and filter.
// Backend callers supply separate, context-owned scratch for error cleanup.
bool CollectTopK(KeyCursor& candidates, AdmissionFilter& filter, const ScoreExpression& expression,
    const TopKOptions& options, std::vector<RankedRow>& result, ScanCounters* counters = nullptr,
    TopKScratch* scratch = nullptr);

} // namespace bm25_position

#endif
