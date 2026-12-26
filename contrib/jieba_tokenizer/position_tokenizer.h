/*
 * Ordered token stream for openGauss positional BM25.
 */
#ifndef JIEBA_POSITION_TOKENIZER_H
#define JIEBA_POSITION_TOKENIZER_H

#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

/* Bump only when token or position semantics change. */
#define JIEBA_POSITION_ANALYZER_REVISION 1u

typedef struct JiebaPositionAnalyzer JiebaPositionAnalyzer;
typedef int32_t JiebaPositionStatus;

enum {
    JIEBA_POSITION_OK = 0,
    JIEBA_POSITION_INVALID_UTF8,
    JIEBA_POSITION_LIMIT_EXCEEDED,
    JIEBA_POSITION_TOKENIZER_FAILURE,
    JIEBA_POSITION_OUT_OF_MEMORY,
    JIEBA_POSITION_INVALID_ARGUMENT,
    JIEBA_POSITION_RESOURCE_FAILURE
};

typedef struct {
    size_t max_input_bytes;
    size_t max_term_bytes;
    size_t max_positions;
} JiebaPositionLimits;

typedef struct {
    uint32_t term_offset;
    uint32_t term_length;
    uint32_t position;
    uint32_t byte_offset;
    uint32_t byte_length;
} JiebaPositionToken;

typedef struct {
    const JiebaPositionToken* tokens;
    const char* terms;
    size_t count;
    size_t terms_size;
} JiebaPositionResult;

/*
 * Supply the dictionary, HMM model, user dictionary, IDF, and stopword file
 * paths in order. They must remain unchanged during construction. The
 * resulting analyzer owns all loaded resources and never needs these files
 * again. An empty user dictionary file is allowed. On failure *out is NULL.
 */
JiebaPositionStatus jieba_position_create(const char* const paths[5], uint8_t use_hmm,
    uint8_t fold_ascii_case, JiebaPositionAnalyzer** out);
void jieba_position_destroy(JiebaPositionAnalyzer* analyzer);

/*
 * NULL limits select the defaults (4 MiB input, 64 KiB term, 1M positions).
 * Positions are zero-based: punctuation and stopwords consume one position;
 * whitespace consumes none. Each record refers to the normalized bytes in the
 * shared terms buffer and the original bytes in the input. Neither requires
 * NUL termination. Initialize *output to zero and free it before reuse. An
 * empty result or any failure produces an all-zero result.
 */
JiebaPositionStatus jieba_position_tokenize(const JiebaPositionAnalyzer* analyzer, const char* input,
    size_t size, const JiebaPositionLimits* limits, JiebaPositionResult* output);
void jieba_position_free_result(JiebaPositionResult* output);

#ifdef __cplusplus
}
#endif

#endif
