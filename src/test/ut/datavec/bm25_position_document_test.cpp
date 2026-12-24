#include "access/datavec/bm25_position_document.h"
#include "access/datavec/bm25_position_scan.h"

#include <array>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <string>
#include <vector>

int main(int argc, char** argv)
{
    using namespace bm25_position;
    assert(argc == 2);
    const std::string dir(argv[1]);
    const std::array<std::string, 5> resources{dir + "/jieba.dict.utf8", dir + "/hmm_model.utf8",
        dir + "/user.dict.utf8", dir + "/idf.utf8", dir + "/stop_words.utf8"};
    const char* paths[] = {resources[0].c_str(), resources[1].c_str(), resources[2].c_str(),
        resources[3].c_str(), resources[4].c_str()};
    JiebaPositionAnalyzer* handle = nullptr;
    assert(jieba_position_create(paths, 1, 1, &handle) == JIEBA_POSITION_OK);
    std::unique_ptr<JiebaPositionAnalyzer, decltype(&jieba_position_destroy)> analyzer(handle, jieba_position_destroy);
    const std::string text("Zoo the apple zoo");
    AnalyzedText query{};
    assert(AnalyzeText(analyzer.get(), text.data(), text.size(), true, query) == JIEBA_POSITION_OK);
    assert(query.length == 3 && query.terms.size() == 2 && query.phrase.size() == 3);
    assert(query.terms[0].text == "apple" && query.terms[1].text == "zoo");
    assert((query.terms[1].positions == std::vector<std::uint64_t>{0, 3}));

    const auto matches = [&](const std::string& input) {
        AnalyzedText doc{};
        assert(AnalyzeText(analyzer.get(), input.data(), input.size(), false, doc) == JIEBA_POSITION_OK);
        assert(doc.phrase.empty());
        std::vector<PhraseTerm> phrase;
        for (const auto& hit : query.phrase) {
            const auto& expected = query.terms[hit.termIndex].text;
            const std::vector<std::uint64_t>* positions = nullptr;
            for (const auto& term : doc.terms) {
                if (term.text == expected) {
                    positions = &term.positions;
                    break;
                }
            }
            phrase.push_back(PhraseTerm{hit.position, positions});
        }
        return MatchOrderedPhrase(phrase);
    };
    assert(matches("zoo the apple zoo"));
    assert(!matches("zoo apple zoo"));
    assert(!matches("apple the zoo zoo"));
    assert(!matches("zoo the apple"));

    const char invalid[] = {static_cast<char>(0xff)};
    assert(AnalyzeText(analyzer.get(), invalid, sizeof(invalid), true, query) == JIEBA_POSITION_INVALID_UTF8);
    assert(query.length == 3 && query.terms[1].text == "zoo");
    assert(AnalyzeText(analyzer.get(), "", 0, true, query) == JIEBA_POSITION_OK);
    assert(query.length == 0 && query.terms.empty() && query.phrase.empty());
}
