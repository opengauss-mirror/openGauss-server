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

struct PreparedPositionQuery {
    LoadedAnalyzer analyzer;
    AnalyzedText terms;
    ScoringParameters parameters;
    std::vector<double> idf;
    std::int64_t statsVersion;
};

// Input is a non-NULL text Datum and expr has a final planned RTE number.
// The reference is borrowed and can be invalidated by a subsequent lookup.
const PreparedPositionQuery& PreparePositionQuery(EState* estate, const Bm25PositionExpr* expr,
    Datum query, bool score, bool publishedOnly = false);

} // namespace bm25_position
#endif
