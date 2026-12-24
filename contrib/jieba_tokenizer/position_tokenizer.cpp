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

// Unicode 16.0.0 General_Category=P*. Keep this independent of the server locale.
constexpr RuneRange PUNCTUATION[] = {
    {0x21, 0x23}, {0x25, 0x2A}, {0x2C, 0x2F}, {0x3A, 0x3B},
    {0x3F, 0x40}, {0x5B, 0x5D}, {0x5F, 0x5F}, {0x7B, 0x7B},
    {0x7D, 0x7D}, {0xA1, 0xA1}, {0xA7, 0xA7}, {0xAB, 0xAB},
    {0xB6, 0xB7}, {0xBB, 0xBB}, {0xBF, 0xBF}, {0x37E, 0x37E},
    {0x387, 0x387}, {0x55A, 0x55F}, {0x589, 0x58A}, {0x5BE, 0x5BE},
    {0x5C0, 0x5C0}, {0x5C3, 0x5C3}, {0x5C6, 0x5C6}, {0x5F3, 0x5F4},
    {0x609, 0x60A}, {0x60C, 0x60D}, {0x61B, 0x61B}, {0x61D, 0x61F},
    {0x66A, 0x66D}, {0x6D4, 0x6D4}, {0x700, 0x70D}, {0x7F7, 0x7F9},
    {0x830, 0x83E}, {0x85E, 0x85E}, {0x964, 0x965}, {0x970, 0x970},
    {0x9FD, 0x9FD}, {0xA76, 0xA76}, {0xAF0, 0xAF0}, {0xC77, 0xC77},
    {0xC84, 0xC84}, {0xDF4, 0xDF4}, {0xE4F, 0xE4F}, {0xE5A, 0xE5B},
    {0xF04, 0xF12}, {0xF14, 0xF14}, {0xF3A, 0xF3D}, {0xF85, 0xF85},
    {0xFD0, 0xFD4}, {0xFD9, 0xFDA}, {0x104A, 0x104F}, {0x10FB, 0x10FB},
    {0x1360, 0x1368}, {0x1400, 0x1400}, {0x166E, 0x166E}, {0x169B, 0x169C},
    {0x16EB, 0x16ED}, {0x1735, 0x1736}, {0x17D4, 0x17D6}, {0x17D8, 0x17DA},
    {0x1800, 0x180A}, {0x1944, 0x1945}, {0x1A1E, 0x1A1F}, {0x1AA0, 0x1AA6},
    {0x1AA8, 0x1AAD}, {0x1B4E, 0x1B4F}, {0x1B5A, 0x1B60}, {0x1B7D, 0x1B7F},
    {0x1BFC, 0x1BFF}, {0x1C3B, 0x1C3F}, {0x1C7E, 0x1C7F}, {0x1CC0, 0x1CC7},
    {0x1CD3, 0x1CD3}, {0x2010, 0x2027}, {0x2030, 0x2043}, {0x2045, 0x2051},
    {0x2053, 0x205E}, {0x207D, 0x207E}, {0x208D, 0x208E}, {0x2308, 0x230B},
    {0x2329, 0x232A}, {0x2768, 0x2775}, {0x27C5, 0x27C6}, {0x27E6, 0x27EF},
    {0x2983, 0x2998}, {0x29D8, 0x29DB}, {0x29FC, 0x29FD}, {0x2CF9, 0x2CFC},
    {0x2CFE, 0x2CFF}, {0x2D70, 0x2D70}, {0x2E00, 0x2E2E}, {0x2E30, 0x2E4F},
    {0x2E52, 0x2E5D}, {0x3001, 0x3003}, {0x3008, 0x3011}, {0x3014, 0x301F},
    {0x3030, 0x3030}, {0x303D, 0x303D}, {0x30A0, 0x30A0}, {0x30FB, 0x30FB},
    {0xA4FE, 0xA4FF}, {0xA60D, 0xA60F}, {0xA673, 0xA673}, {0xA67E, 0xA67E},
    {0xA6F2, 0xA6F7}, {0xA874, 0xA877}, {0xA8CE, 0xA8CF}, {0xA8F8, 0xA8FA},
    {0xA8FC, 0xA8FC}, {0xA92E, 0xA92F}, {0xA95F, 0xA95F}, {0xA9C1, 0xA9CD},
    {0xA9DE, 0xA9DF}, {0xAA5C, 0xAA5F}, {0xAADE, 0xAADF}, {0xAAF0, 0xAAF1},
    {0xABEB, 0xABEB}, {0xFD3E, 0xFD3F}, {0xFE10, 0xFE19}, {0xFE30, 0xFE52},
    {0xFE54, 0xFE61}, {0xFE63, 0xFE63}, {0xFE68, 0xFE68}, {0xFE6A, 0xFE6B},
    {0xFF01, 0xFF03}, {0xFF05, 0xFF0A}, {0xFF0C, 0xFF0F}, {0xFF1A, 0xFF1B},
    {0xFF1F, 0xFF20}, {0xFF3B, 0xFF3D}, {0xFF3F, 0xFF3F}, {0xFF5B, 0xFF5B},
    {0xFF5D, 0xFF5D}, {0xFF5F, 0xFF65}, {0x10100, 0x10102}, {0x1039F, 0x1039F},
    {0x103D0, 0x103D0}, {0x1056F, 0x1056F}, {0x10857, 0x10857}, {0x1091F, 0x1091F},
    {0x1093F, 0x1093F}, {0x10A50, 0x10A58}, {0x10A7F, 0x10A7F}, {0x10AF0, 0x10AF6},
    {0x10B39, 0x10B3F}, {0x10B99, 0x10B9C}, {0x10D6E, 0x10D6E}, {0x10EAD, 0x10EAD},
    {0x10F55, 0x10F59}, {0x10F86, 0x10F89}, {0x11047, 0x1104D}, {0x110BB, 0x110BC},
    {0x110BE, 0x110C1}, {0x11140, 0x11143}, {0x11174, 0x11175}, {0x111C5, 0x111C8},
    {0x111CD, 0x111CD}, {0x111DB, 0x111DB}, {0x111DD, 0x111DF}, {0x11238, 0x1123D},
    {0x112A9, 0x112A9}, {0x113D4, 0x113D5}, {0x113D7, 0x113D8}, {0x1144B, 0x1144F},
    {0x1145A, 0x1145B}, {0x1145D, 0x1145D}, {0x114C6, 0x114C6}, {0x115C1, 0x115D7},
    {0x11641, 0x11643}, {0x11660, 0x1166C}, {0x116B9, 0x116B9}, {0x1173C, 0x1173E},
    {0x1183B, 0x1183B}, {0x11944, 0x11946}, {0x119E2, 0x119E2}, {0x11A3F, 0x11A46},
    {0x11A9A, 0x11A9C}, {0x11A9E, 0x11AA2}, {0x11B00, 0x11B09}, {0x11BE1, 0x11BE1},
    {0x11C41, 0x11C45}, {0x11C70, 0x11C71}, {0x11EF7, 0x11EF8}, {0x11F43, 0x11F4F},
    {0x11FFF, 0x11FFF}, {0x12470, 0x12474}, {0x12FF1, 0x12FF2}, {0x16A6E, 0x16A6F},
    {0x16AF5, 0x16AF5}, {0x16B37, 0x16B3B}, {0x16B44, 0x16B44}, {0x16D6D, 0x16D6F},
    {0x16E97, 0x16E9A}, {0x16FE2, 0x16FE2}, {0x1BC9F, 0x1BC9F}, {0x1DA87, 0x1DA8B},
    {0x1E5FF, 0x1E5FF}, {0x1E95E, 0x1E95F},
};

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
