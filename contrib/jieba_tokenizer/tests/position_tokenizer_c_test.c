/* Exercise the public tokenizer contract from a C translation unit. */
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "position_tokenizer.h"

static void Check(int condition, const char* message)
{
    if (!condition) {
        fprintf(stderr, "%s\n", message);
        exit(EXIT_FAILURE);
    }
}

static int IsEmpty(const JiebaPositionResult* result)
{
    return result->tokens == NULL && result->terms == NULL && result->count == 0 && result->terms_size == 0;
}

static void CheckToken(const JiebaPositionResult* result, size_t index, const char* term, uint32_t position,
    uint32_t byteOffset, uint32_t byteLength)
{
    const JiebaPositionToken* token;
    size_t length = strlen(term);

    Check(index < result->count && result->tokens != NULL && result->terms != NULL, "token missing");
    token = &result->tokens[index];
    Check(token->term_length == length && token->term_offset <= result->terms_size &&
        length <= result->terms_size - token->term_offset, "invalid term slice");
    Check(memcmp(result->terms + token->term_offset, term, length) == 0, "wrong term bytes");
    Check(token->position == position && token->byte_offset == byteOffset && token->byte_length == byteLength,
        "wrong position or source span");
}

static void CheckFailure(const JiebaPositionAnalyzer* analyzer, const char* input, size_t size,
    const JiebaPositionLimits* limits, JiebaPositionStatus expected)
{
    JiebaPositionResult result = {0};
    Check(jieba_position_tokenize(analyzer, input, size, limits, &result) == expected, "wrong failure status");
    Check(IsEmpty(&result), "failure returned a partial result");
    jieba_position_free_result(&result);
    Check(IsEmpty(&result), "releasing a failed result changed it");
}

static void CheckDefaultAnalyzer(const JiebaPositionAnalyzer* analyzer)
{
    static const char input[] = "Elastic\xC2\xA0" "search\xEF\xBC\x8C" "ELASTIC AND search";
    /* Nanjing City / Yangtze River Bridge under the default dictionary. */
    static const char text[] = "\xE5\x8D\x97\xE4\xBA\xAC\xE5\xB8\x82"
        "\xE9\x95\xBF\xE6\xB1\x9F\xE5\xA4\xA7\xE6\xA1\xA5";
    static const char invalid[] = "a\xED\xA0\x80";
    JiebaPositionResult result = {0};
    JiebaPositionResult next = {0};
    JiebaPositionLimits limits = { sizeof(input), 256, 64 };
    char longInput[257];
    char longTerm[257];

    Check(jieba_position_tokenize(analyzer, input, sizeof(input) - 1, NULL, &result) == JIEBA_POSITION_OK,
        "valid input failed");
    Check(result.count == 4, "wrong occurrence count");
    CheckToken(&result, 0, "elastic", 0, 0, 7);
    CheckToken(&result, 1, "search", 1, 9, 6);
    CheckToken(&result, 2, "elastic", 3, 18, 7);
    CheckToken(&result, 3, "search", 5, 30, 6);

    Check(jieba_position_tokenize(analyzer, text, sizeof(text) - 1, NULL, &next) == JIEBA_POSITION_OK,
        "Chinese input failed");
    Check(next.count == 2, "the default dictionary should emit only the two main Chinese terms");
    CheckToken(&next, 0, "\xE5\x8D\x97\xE4\xBA\xAC\xE5\xB8\x82", 0, 0, 9);
    CheckToken(&next, 1, "\xE9\x95\xBF\xE6\xB1\x9F\xE5\xA4\xA7\xE6\xA1\xA5", 1, 9, 12);
    jieba_position_free_result(&next);
    Check(IsEmpty(&next), "release did not clear the result");
    CheckToken(&result, 3, "search", 5, 30, 6);
    jieba_position_free_result(&result);
    jieba_position_free_result(&result);
    Check(IsEmpty(&result), "double release did not preserve the empty result");

    memset(longInput, 'X', sizeof(longInput) - 1);
    memset(longTerm, 'x', sizeof(longTerm) - 1);
    longInput[sizeof(longInput) - 1] = '\0';
    longTerm[sizeof(longTerm) - 1] = '\0';
    Check(jieba_position_tokenize(analyzer, longInput, sizeof(longInput) - 1, NULL, &result) == JIEBA_POSITION_OK &&
        result.count == 1, "long term was rejected");
    CheckToken(&result, 0, longTerm, 0, 0, 256);
    jieba_position_free_result(&result);

    limits.max_input_bytes = sizeof(longInput) - 1;
    limits.max_term_bytes = 64;
    CheckFailure(analyzer, longInput, sizeof(longInput) - 1, &limits, JIEBA_POSITION_LIMIT_EXCEEDED);
    limits.max_input_bytes = sizeof(input) - 2;
    CheckFailure(analyzer, input, sizeof(input) - 1, &limits, JIEBA_POSITION_LIMIT_EXCEEDED);
    limits.max_input_bytes = sizeof(input) - 1;
    limits.max_positions = 2;
    CheckFailure(analyzer, input, sizeof(input) - 1, &limits, JIEBA_POSITION_LIMIT_EXCEEDED);
    CheckFailure(analyzer, invalid, sizeof(invalid) - 1, NULL, JIEBA_POSITION_INVALID_UTF8);
    CheckFailure(analyzer, NULL, 0, NULL, JIEBA_POSITION_INVALID_ARGUMENT);

    Check(jieba_position_tokenize(analyzer, "", 0, NULL, &result) == JIEBA_POSITION_OK && IsEmpty(&result),
        "empty input failed");
    Check(jieba_position_tokenize(analyzer, "AND", 3, NULL, &result) == JIEBA_POSITION_OK && IsEmpty(&result),
        "stopword-only input must return an empty result");
    Check(jieba_position_tokenize(analyzer, "Elastic", 7, NULL, &result) == JIEBA_POSITION_OK && result.count == 1,
        "analyzer did not recover after rejected inputs");
    jieba_position_free_result(&result);
}

int main(int argc, char** argv)
{
    static const char* const names[] = {
        "jieba.dict.utf8", "hmm_model.utf8", "user.dict.utf8", "idf.utf8", "stop_words.utf8"
    };
    static const char text[] = "\xE5\x8D\x97\xE4\xBA\xAC\xE5\xB8\x82"
        "\xE9\x95\xBF\xE6\xB1\x9F\xE5\xA4\xA7\xE6\xA1\xA5";
    char buffers[5][4096];
    const char* paths[5];
    JiebaPositionAnalyzer* analyzer = NULL;
    JiebaPositionResult result = {0};
    size_t i;

    Check(argc == 3, "Pass the jieba_dict directory and the custom user dictionary");
    for (i = 0; i < sizeof(names) / sizeof(names[0]); ++i) {
        const int length = snprintf(buffers[i], sizeof(buffers[i]), "%s/%s", argv[1], names[i]);
        Check(length >= 0 && (size_t)length < sizeof(buffers[i]), "dictionary path too long");
        paths[i] = buffers[i];
    }
    Check(jieba_position_create(paths, 1, 1, &analyzer) == JIEBA_POSITION_OK && analyzer != NULL,
        "cannot create default analyzer");
    CheckDefaultAnalyzer(analyzer);
    jieba_position_destroy(analyzer);
    analyzer = NULL;

    paths[2] = argv[2];
    Check(jieba_position_create(paths, 1, 0, &analyzer) == JIEBA_POSITION_OK && analyzer != NULL,
        "cannot create custom analyzer");
    Check(jieba_position_tokenize(analyzer, "AND", 3, NULL, &result) == JIEBA_POSITION_OK && result.count == 1,
        "case folding disabled must preserve uppercase stopword variants");
    CheckToken(&result, 0, "AND", 0, 0, 3);
    jieba_position_free_result(&result);
    Check(jieba_position_tokenize(analyzer, text, sizeof(text) - 1, NULL, &result) == JIEBA_POSITION_OK &&
        result.count == 1, "the custom dictionary must define word boundaries");
    CheckToken(&result, 0, text, 0, 0, (uint32_t)(sizeof(text) - 1));
    jieba_position_free_result(&result);
    jieba_position_destroy(analyzer);
    analyzer = NULL;

    paths[0] = "";
    Check(jieba_position_create(paths, 1, 0, &analyzer) == JIEBA_POSITION_INVALID_ARGUMENT && analyzer == NULL,
        "empty dictionary path must not create an analyzer");
    paths[0] = argv[1]; /* A directory cannot be parsed as a dictionary. */
    Check(jieba_position_create(paths, 1, 0, &analyzer) == JIEBA_POSITION_RESOURCE_FAILURE && analyzer == NULL,
        "invalid dictionary resource must not create an analyzer");
    jieba_position_destroy(NULL);
    jieba_position_free_result(NULL);
    return EXIT_SUCCESS;
}
