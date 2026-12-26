/*
 * Copyright (c) Huawei Technologies Co., Ltd.
 * openGauss is licensed under Mulan PSL v2.
 * http://license.coscl.org.cn/MulanPSL2
 */

#ifndef BM25_POSITION_DOCUMENT_H
#define BM25_POSITION_DOCUMENT_H

#include <cstdint>
#include <string>
#include <vector>

#include "position_tokenizer.h"

namespace bm25_position {

struct AnalyzedTerm {
    std::string text;
    std::vector<std::uint64_t> positions;
};

struct PhraseOccurrence {
    std::size_t termIndex;
    std::uint64_t position;
};

struct AnalyzedText {
    std::uint64_t length;
    // Deterministic term order for both scoring and statistics.
    std::vector<AnalyzedTerm> terms;
    // The query path needs the ordered sequence, including repeated terms.
    std::vector<PhraseOccurrence> phrase;
};

// keepPhraseOrder is false on the document build path. Term frequency is
// the number of retained positions for a term, and length counts retained tokens.
JiebaPositionStatus AnalyzeText(const JiebaPositionAnalyzer* analyzer, const char* text, std::size_t bytes,
    bool keepPhraseOrder, AnalyzedText& output);

} // namespace bm25_position

#endif
