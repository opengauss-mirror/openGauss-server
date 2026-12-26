/*
 * Copyright (c) Huawei Technologies Co., Ltd.
 * openGauss is licensed under Mulan PSL v2.
 * http://license.coscl.org.cn/MulanPSL2
 */

#include "access/datavec/bm25_position_document.h"

#include <algorithm>
#include <cstring>
#include <new>
#include <utility>

namespace bm25_position {
namespace {
struct TokenizedResult {
    JiebaPositionResult data{};

    ~TokenizedResult()
    {
        jieba_position_free_result(&data);
    }
};
} // namespace

JiebaPositionStatus AnalyzeText(const JiebaPositionAnalyzer* analyzer, const char* text, std::size_t bytes,
    bool keepPhraseOrder, AnalyzedText& output)
{
    TokenizedResult result;
    const auto status = jieba_position_tokenize(analyzer, text, bytes, nullptr, &result.data);
    if (status != JIEBA_POSITION_OK) {
        return status;
    }
    try {
        const auto& tokens = result.data;
        std::vector<const JiebaPositionToken*> ordered;
        ordered.reserve(tokens.count);
        for (std::size_t i = 0; i < tokens.count; ++i) {
            ordered.push_back(&tokens.tokens[i]);
        }
        std::sort(ordered.begin(), ordered.end(), [&](const JiebaPositionToken* lhs, const JiebaPositionToken* rhs) {
            const int termOrder = std::memcmp(tokens.terms + lhs->term_offset, tokens.terms + rhs->term_offset,
                std::min(lhs->term_length, rhs->term_length));
            if (termOrder != 0) {
                return termOrder < 0;
            }
            return lhs->term_length == rhs->term_length ? lhs->position < rhs->position
                                                       : lhs->term_length < rhs->term_length;
        });

        AnalyzedText analyzed{};
        analyzed.length = tokens.count;
        if (keepPhraseOrder) {
            analyzed.phrase.reserve(tokens.count);
        }
        for (const auto* token : ordered) {
            const char* term = tokens.terms + token->term_offset;
            if (analyzed.terms.empty() || analyzed.terms.back().text.compare(0, std::string::npos,
                    term, token->term_length) != 0) {
                analyzed.terms.push_back(AnalyzedTerm{std::string(term, token->term_length), {}});
            }
            analyzed.terms.back().positions.push_back(token->position);
            if (keepPhraseOrder) {
                analyzed.phrase.push_back(PhraseOccurrence{analyzed.terms.size() - 1, token->position});
            }
        }
        if (keepPhraseOrder) {
            std::sort(analyzed.phrase.begin(), analyzed.phrase.end(),
                [](const PhraseOccurrence& lhs, const PhraseOccurrence& rhs) { return lhs.position < rhs.position; });
        }
        output = std::move(analyzed);
    } catch (const std::bad_alloc&) {
        return JIEBA_POSITION_OUT_OF_MEMORY;
    }
    return JIEBA_POSITION_OK;
}

} // namespace bm25_position
