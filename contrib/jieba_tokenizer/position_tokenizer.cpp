/*
 * Ordered token stream for openGauss positional BM25.
 */
#include "position_tokenizer.h"

#include <algorithm>
#include <cerrno>
#include <cmath>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <limits>
#include <new>
#include <stdexcept>
#include <string>
#include <unordered_set>
#include <utility>
#include <vector>

#include "cppjieba/Jieba.hpp"

struct JiebaPositionAnalyzer {
    JiebaPositionAnalyzer(const char* const paths[5], bool useHmm, bool foldAsciiCase,
        std::unordered_set<std::string>&& words)
        : segmenter(paths[0], paths[1], paths[2], paths[3], paths[4]),
          stopWords(std::move(words)), useHmm(useHmm), foldAsciiCase(foldAsciiCase)
    {}

    cppjieba::Jieba segmenter;
    std::unordered_set<std::string> stopWords;
    bool useHmm;
    bool foldAsciiCase;
};

namespace {

constexpr JiebaPositionLimits DEFAULT_LIMITS = {4 * 1024 * 1024, 64 * 1024, 1024 * 1024};

struct RuneRange {
    std::uint32_t first;
    std::uint32_t last;
};

// Keep punctuation properties independent of the server locale.
#include "unicode/punctuation_16_0_0.h"

bool IsPunctuation(std::uint32_t rune)
{
    const auto* end = PUNCTUATION + sizeof(PUNCTUATION) / sizeof(PUNCTUATION[0]);
    const auto* range = std::lower_bound(PUNCTUATION, end, rune,
        [](const RuneRange& item, std::uint32_t value) { return item.last < value; });
    return range != end && range->first <= rune;
}

// Unicode White_Space. The segments are frozen as part of JIEBA_POSITION_ANALYZER_REVISION.
bool IsWhitespace(std::uint32_t rune)
{
    return (rune >= 0x09 && rune <= 0x0D) || rune == 0x20 || rune == 0x85 || rune == 0xA0 ||
        rune == 0x1680 || (rune >= 0x2000 && rune <= 0x200A) || rune == 0x2028 || rune == 0x2029 ||
        rune == 0x202F || rune == 0x205F || rune == 0x3000;
}

bool DecodeRune(const char* input, std::size_t size, std::uint32_t& rune, std::size_t& length)
{
    const auto lead = static_cast<unsigned char>(input[0]);
    if (lead == 0) {
        return false; // SQL text cannot include embedded NUL.
    }
    if (lead < 0x80) {
        rune = lead;
        length = 1;
        return true;
    }
    if (lead < 0xC2 || lead > 0xF4) {
        return false;
    }
    length = lead < 0xE0 ? 2 : (lead < 0xF0 ? 3 : 4);
    if (size < length) {
        return false;
    }
    const auto trail = static_cast<unsigned char>(input[1]);
    if ((lead == 0xE0 && trail < 0xA0) || (lead == 0xED && trail >= 0xA0) ||
        (lead == 0xF0 && trail < 0x90) || (lead == 0xF4 && trail >= 0x90)) {
        return false;
    }
    rune = lead & (0x7F >> length);
    for (std::size_t i = 1; i < length; ++i) {
        const auto octet = static_cast<unsigned char>(input[i]);
        if ((octet & 0xC0) != 0x80) {
            return false;
        }
        rune = (rune << 6) | (octet & 0x3F);
    }
    return true;
}

void FoldAscii(std::string& term)
{
    for (auto& ch : term) {
        if (ch >= 'A' && ch <= 'Z') {
            ch = static_cast<char>(ch - 'A' + 'a');
        }
    }
}

bool ValidNumber(const std::string& token, bool positive)
{
    char* end = nullptr;
    const double number = std::strtod(token.c_str(), &end);
    return end == token.c_str() + token.size() && end != token.c_str() && std::isfinite(number) &&
        (!positive || number > 0.0);
}

bool ValidUtf8Word(const std::string& word)
{
    if (word.empty()) {
        return false;
    }
    for (std::size_t offset = 0; offset < word.size();) {
        std::uint32_t rune;
        std::size_t length;
        if (!DecodeRune(word.data() + offset, word.size() - offset, rune, length)) {
            return false;
        }
        offset += length;
    }
    return true;
}

// Check the dictionary syntax before entering Jieba, whose parser uses XCHECK.
bool CheckDictionary(const char* path, bool user, bool idf)
{
    std::ifstream stream(path);
    if (!stream.is_open()) {
        return false;
    }
    std::string line;
    std::vector<std::string> parts;
    std::size_t lines = 0;
    double total = 0.0;
    while (std::getline(stream, line)) {
        ++lines;
        if (line.empty() && (user || idf)) {
            continue;
        }
        limonp::Split(line, parts, " ");
        const auto n = parts.size();
        if (n == 0 || !ValidUtf8Word(parts[0])) {
            return false;
        }
        if (user) {
            if (n > 3) {
                return false;
            }
            if (n == 3) {
                char* end = nullptr;
                errno = 0;
                const long frequency = std::strtol(parts[1].c_str(), &end, 10);
                if (end == parts[1].c_str() || end != parts[1].c_str() + parts[1].size() || errno != 0 ||
                    frequency <= 0 || frequency > std::numeric_limits<int>::max()) {
                    return false;
                }
            }
        } else {
            if (n != (idf ? 2 : 3) || !ValidNumber(parts[1], true)) {
                return false;
            }
            total += std::strtod(parts[1].c_str(), nullptr);
        }
    }
    if (stream.bad() || !stream.eof()) {
        return false;
    }
    if (user) {
        return true;
    }
    // The legacy IDF reader checks its average, including empty lines in the divisor.
    return lines != 0 && std::isfinite(total) && (idf ? total / lines : total) > 0.0;
}

bool CheckHmm(const char* path)
{
    std::ifstream stream(path);
    if (!stream.is_open()) {
        return false;
    }
    std::string line;
    std::vector<std::string> parts;
    std::vector<std::string> emit;
    unsigned records = 0;
    while (records < 9 && std::getline(stream, line)) {
        limonp::Trim(line);
        if (line.empty() || line[0] == '#') {
            continue;
        }
        if (records < 5) {
            limonp::Split(line, parts, " ");
            if (parts.size() != 4 || !std::all_of(parts.begin(), parts.end(),
                [](const std::string& part) { return ValidNumber(part, false); })) {
                return false;
            }
        } else {
            limonp::Split(line, parts, ",");
            for (const auto& element : parts) {
                limonp::Split(element, emit, ":");
                if (emit.size() != 2 || !ValidUtf8Word(emit[0]) || !cppjieba::IsSingleWord(emit[0]) ||
                    !ValidNumber(emit[1], false)) {
                    return false;
                }
            }
        }
        ++records;
    }
    return records == 9;
}

bool LoadStopWords(const char* path, bool foldAsciiCase, std::unordered_set<std::string>& words)
{
    std::ifstream stream(path, std::ios::binary);
    if (!stream.is_open()) {
        return false;
    }
    std::string line;
    bool nonemptyFile = false;
    while (std::getline(stream, line)) {
        nonemptyFile = true;
        if (!line.empty() && line.back() == '\r') {
            line.pop_back();
        }
        if (foldAsciiCase) {
            FoldAscii(line);
        }
        if (!line.empty()) {
            words.insert(std::move(line));
        }
    }
    return nonemptyFile && !stream.bad() && stream.eof();
}

JiebaPositionStatus PackResult(const std::vector<JiebaPositionToken>& records, const std::string& terms,
    JiebaPositionResult& output)
{
    if (records.empty()) {
        return JIEBA_POSITION_OK;
    }
    if (records.size() > (std::numeric_limits<std::size_t>::max() - terms.size()) / sizeof(JiebaPositionToken)) {
        return JIEBA_POSITION_LIMIT_EXCEEDED;
    }
    const std::size_t recordBytes = records.size() * sizeof(JiebaPositionToken);
    void* allocation = std::malloc(recordBytes + terms.size());
    if (allocation == nullptr) {
        return JIEBA_POSITION_OUT_OF_MEMORY;
    }
    auto* recordBuffer = static_cast<JiebaPositionToken*>(allocation);
    auto* termBuffer = static_cast<char*>(allocation) + recordBytes;
    std::memcpy(recordBuffer, records.data(), recordBytes);
    std::memcpy(termBuffer, terms.data(), terms.size());
    output = {recordBuffer, termBuffer, records.size(), terms.size()};
    return JIEBA_POSITION_OK;
}

} // namespace

JiebaPositionStatus jieba_position_create(const char* const paths[5], uint8_t use_hmm, uint8_t fold_ascii_case,
    JiebaPositionAnalyzer** out)
{
    if (out == nullptr) {
        return JIEBA_POSITION_INVALID_ARGUMENT;
    }
    *out = nullptr;
    if (paths == nullptr || use_hmm > 1 || fold_ascii_case > 1) {
        return JIEBA_POSITION_INVALID_ARGUMENT;
    }
    for (std::size_t i = 0; i < 5; ++i) {
        if (paths[i] == nullptr || paths[i][0] == '\0') {
            return JIEBA_POSITION_INVALID_ARGUMENT;
        }
    }
    // Jieba splits its user dictionary argument on these characters. The C
    // interface requires exactly one path; validate the same file it will open.
    if (std::strpbrk(paths[2], "|;") != nullptr) {
        return JIEBA_POSITION_INVALID_ARGUMENT;
    }
    try {
        std::unordered_set<std::string> stopWords;
        if (!CheckDictionary(paths[0], false, false) || !CheckHmm(paths[1]) ||
            !CheckDictionary(paths[2], true, false) || !CheckDictionary(paths[3], false, true) ||
            !LoadStopWords(paths[4], fold_ascii_case != 0, stopWords)) {
            return JIEBA_POSITION_RESOURCE_FAILURE;
        }
        *out = new JiebaPositionAnalyzer(paths, use_hmm != 0, fold_ascii_case != 0, std::move(stopWords));
        return JIEBA_POSITION_OK;
    } catch (const std::bad_alloc&) {
        return JIEBA_POSITION_OUT_OF_MEMORY;
    } catch (const std::length_error&) {
        return JIEBA_POSITION_LIMIT_EXCEEDED;
    } catch (...) {
        return JIEBA_POSITION_RESOURCE_FAILURE;
    }
}

void jieba_position_destroy(JiebaPositionAnalyzer* analyzer)
{
    delete analyzer;
}

JiebaPositionStatus jieba_position_tokenize(const JiebaPositionAnalyzer* analyzer, const char* input, size_t size,
    const JiebaPositionLimits* limits, JiebaPositionResult* output)
{
    if (output == nullptr) {
        return JIEBA_POSITION_INVALID_ARGUMENT;
    }
    *output = {};
    if (analyzer == nullptr || input == nullptr) {
        return JIEBA_POSITION_INVALID_ARGUMENT;
    }
    const auto& bounds = limits == nullptr ? DEFAULT_LIMITS : *limits;
    // cppjieba emits 32-bit byte offsets and uses an int in its HMM backtracking.
    if (size > bounds.max_input_bytes || size >= static_cast<std::size_t>(std::numeric_limits<int>::max())) {
        return JIEBA_POSITION_LIMIT_EXCEEDED;
    }
    try {
        std::string sentence(input, size);
        std::vector<std::uint32_t> punctuation;
        for (std::size_t offset = 0; offset < size;) {
            std::uint32_t rune;
            std::size_t length;
            if (!DecodeRune(input + offset, size - offset, rune, length)) {
                return JIEBA_POSITION_INVALID_UTF8;
            }
            const bool punct = IsPunctuation(rune);
            if (punct || IsWhitespace(rune)) {
                // Force boundaries while preserving byte offsets. One punctuation code point consumes one slot.
                for (std::size_t i = 0; i < length; ++i) {
                    sentence[offset + i] = ' ';
                }
                if (punct) {
                    if (punctuation.size() >= bounds.max_positions) {
                        return JIEBA_POSITION_LIMIT_EXCEEDED;
                    }
                    punctuation.push_back(static_cast<std::uint32_t>(offset));
                }
            }
            offset += length;
        }

        std::vector<cppjieba::Word> words;
        analyzer->segmenter.Cut(sentence, words, analyzer->useHmm);
        std::vector<JiebaPositionToken> retained;
        std::string terms;
        retained.reserve(std::min(words.size(), bounds.max_positions));
        std::size_t expectedOffset = 0;
        std::size_t punctIndex = 0;
        std::uint32_t position = 0;
        for (auto& word : words) {
            const auto length = word.word.size();
            if (word.offset != expectedOffset || length == 0 || length > size - expectedOffset) {
                return JIEBA_POSITION_TOKENIZER_FAILURE;
            }
            expectedOffset += length;
            if (word.word == " ") {
                if (punctIndex < punctuation.size() && punctuation[punctIndex] == word.offset) {
                    if (position >= bounds.max_positions) {
                        return JIEBA_POSITION_LIMIT_EXCEEDED;
                    }
                    ++position;
                    ++punctIndex;
                }
                continue;
            }
            if (position >= bounds.max_positions || length > bounds.max_term_bytes) {
                return JIEBA_POSITION_LIMIT_EXCEEDED;
            }
            if (analyzer->foldAsciiCase) {
                FoldAscii(word.word);
            }
            if (analyzer->stopWords.count(word.word) == 0) {
                // The accepted word slices are disjoint and bounded by input size.
                const auto offset = static_cast<std::uint32_t>(terms.size());
                const auto wordLength = static_cast<std::uint32_t>(length);
                terms.append(word.word);
                retained.push_back({offset, wordLength, position, word.offset, wordLength});
            }
            ++position;
        }
        if (expectedOffset != size || punctIndex != punctuation.size()) {
            return JIEBA_POSITION_TOKENIZER_FAILURE;
        }
        return PackResult(retained, terms, *output);
    } catch (const std::bad_alloc&) {
        return JIEBA_POSITION_OUT_OF_MEMORY;
    } catch (const std::length_error&) {
        return JIEBA_POSITION_LIMIT_EXCEEDED;
    } catch (...) {
        return JIEBA_POSITION_TOKENIZER_FAILURE;
    }
}

void jieba_position_free_result(JiebaPositionResult* output)
{
    if (output != nullptr) {
        std::free(const_cast<JiebaPositionToken*>(output->tokens));
        *output = {};
    }
}
