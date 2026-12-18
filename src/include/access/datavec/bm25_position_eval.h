/*
 * Copyright (c) Huawei Technologies Co., Ltd.
 * openGauss is licensed under Mulan PSL v2.
 * http://license.coscl.org.cn/MulanPSL2
 */
#ifndef BM25_POSITION_EVAL_H
#define BM25_POSITION_EVAL_H

#include "access/datavec/bm25_position_catalog.h"
#include "access/datavec/bm25_position_document.h"
#include "access/datavec/bm25_position_expr.h"
#include "access/datavec/bm25_position_score.h"

namespace bm25_position {

struct ScanCounters;

struct PreparedPositionQuery {
    LoadedAnalyzer analyzer;
    AnalyzedText terms;
    ScoringParameters parameters;
    std::vector<double> idf;
    std::int64_t statsVersion;
    Oid statsIndex = InvalidOid;
};

// Input is a non-NULL text Datum and expr has a final planned RTE number.
// The reference is borrowed and can be invalidated by a subsequent lookup.
const PreparedPositionQuery& PreparePositionQuery(EState* estate, const Bm25PositionExpr* expr,
    Datum query, bool score, bool publishedOnly = false);

// Return a previously selected scoring source for this statement column. An
// invalid index identifies the legacy catalog/heap corpus. Totals are frozen
// when first selected, independently of the replaceable query-text cache.
bool GetPositionCorpusSource(EState* estate, const Bm25PositionExpr* expr,
    std::int64_t analyzer, Oid* index, CorpusStats* totals);

// Native scans supply the corpus captured with their already budgeted posting
// directories. Pin its parameters/DFs in the statement cache so SQL rechecks and
// an ordinary fallback use the same scoring inputs after query-cache eviction.
const PreparedPositionQuery& BindPositionIndexCorpus(EState* estate, const Bm25PositionExpr* expr,
    Datum query, Oid index, const CorpusStats& corpus, ScanCounters* counters = nullptr);

} // namespace bm25_position
#endif
