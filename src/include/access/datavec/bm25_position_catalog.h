/*
 * Copyright (c) Huawei Technologies Co., Ltd.
 * openGauss is licensed under Mulan PSL v2.
 * http://license.coscl.org.cn/MulanPSL2
 */
#ifndef BM25_POSITION_CATALOG_H
#define BM25_POSITION_CATALOG_H

#include "postgres.h"
#include "access/datavec/bm25_position_metadata_hooks.h"
#include "utils/relcache.h"
#include "utils/snapshot.h"

#include <cstdint>
#include <vector>

struct JiebaPositionAnalyzer;

namespace bm25_position {

struct AnalyzedText;

struct LoadedAnalyzer {
    std::int64_t version;
    const JiebaPositionAnalyzer* tokenizer;
};

struct CorpusStats {
    std::int64_t version;
    std::uint64_t documents;
    std::uint64_t totalTerms;
    // In the deterministic order of the query's distinct terms.
    std::vector<std::uint64_t> documentFrequencies;

    double AverageLength() const
    {
        return documents == 0 ? 1.0 : static_cast<double>(totalTerms) / static_cast<double>(documents);
    }
};

// Resolve independently of the existence and visibility of physical indexes.
// A RANGE heap leaf resolves its parent table's column binding.
// Metadata writers may pass SnapshotSelf while holding the heap DDL lock.
bool ResolveColumnAnalyzer(Relation heap, AttrNumber attribute, Snapshot snapshot, std::int64_t* version);
// First CREATE INDEX can establish the binding under the heap's ShareLock.
// Subsequent builds can pin a different analyzer without changing the binding.
std::int64_t ResolveOrRegisterBuildAnalyzer(Relation heap, Relation index, AttrNumber attribute);

// A logical index keeps one analyzer for its lifetime, including REINDEX,
// and all its LOCAL RANGE index leaves use that same binding.
// SnapshotSelf is accepted for kernel DDL under the physical index locks.
bool ResolveIndexAnalyzer(Relation index, Snapshot snapshot, std::int64_t* version);
void RecordIndexAnalyzer(Relation heap, Relation index, AttrNumber attribute, std::int64_t version);

// The returned handle and loaded data are owned by the supplied context. Kernel
// AM callers with a pinned physical version may use SnapshotSelf for DML.
LoadedAnalyzer LoadAnalyzer(std::int64_t version, Snapshot snapshot, MemoryContext owner);

// Administrative operations. Resources are copied into the immutable catalog.
std::int64_t RegisterAnalyzer(bool useHmm, bool foldAscii, bytea* const (&resources)[5]);
void BindColumnAnalyzer(Relation heap, AttrNumber attribute, std::int64_t version, Snapshot snapshot,
    bool replaceExisting);

// The provider must have already proved that its base relation has no view barrier or inherited children.
// Pass the logical heap. The corpus of a RANGE heap covers every physical leaf.
// Return false if the current role cannot read the complete column corpus.
bool CanUseSharedCorpus(Relation heap, AttrNumber attribute);

// Read a complete published version for this query as of its snapshot. An absent term in that version has DF=0.
bool ReadPublishedCorpus(Relation heap, AttrNumber attribute, Snapshot snapshot, const LoadedAnalyzer& analyzer,
    const AnalyzedText& query, CorpusStats* output);

// Missing or ambiguous mapping makes the LOCAL positional index unavailable.
Oid FindPositionIndexPartition(Oid indexOid, Oid heapOid);

// Read the physical corpus maintained by one usable positional index. Once a
// statement selects an index it passes that OID back, rather than changing its
// scoring source while evaluating later expressions. A selected index's
// AccessShareLock is retained until transaction end, preventing concurrent
// REINDEX or replacement of that physical source.
bool ReadColumnIndexCorpus(Relation heap, AttrNumber attribute, Snapshot snapshot, const LoadedAnalyzer& analyzer,
    const AnalyzedText& query, Oid preferredIndex, CorpusStats* output, Oid* sourceIndex);

// Compute only the DFs required by this query. Returns false where a separate security-aware plan is required.
bool ComputeColumnCorpus(Relation heap, AttrNumber attribute, Snapshot snapshot, const LoadedAnalyzer& analyzer,
    const AnalyzedText& query, CorpusStats* output);

} // namespace bm25_position

#endif
