/*
 * Copyright (c) Huawei Technologies Co., Ltd.
 *
 * openGauss is licensed under Mulan PSL v2.
 * You can use this software according to the terms and conditions of the Mulan PSL v2.
 * You may obtain a copy of Mulan PSL v2 at:
 *
 *          http://license.coscl.org.cn/MulanPSL2
 *
 * THIS SOFTWARE IS PROVIDED ON AN "AS IS" BASIS, WITHOUT WARRANTIES OF ANY KIND,
 * EITHER EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO NON-INFRINGEMENT,
 * MERCHANTABILITY OR FIT FOR A PARTICULAR PURPOSE.
 *
 * Standalone: c++ -std=c++11 -Isrc/include src/test/unit/datavec/bm25_position_score_test.cpp
 */

#include "access/datavec/bm25_position_score.h"

#include <cstdlib>
#include <iostream>

namespace {

void Require(bool condition, const char* description)
{
    if (!condition) {
        std::cerr << description << '\n';
        std::exit(EXIT_FAILURE);
    }
}

void TestScoringContract()
{
    using namespace bm25_position;
    const ScoringParameters params = { 1.2, 0.75, 100.0 };

    Require(std::abs(TermScore(params, 1, 2, 1.0, 1) - 1.6691957511380882) < 1e-14, "BM25 score");
    Require(TermScore(params, 1, 2, 1.0, 3) == 3.0 * TermScore(params, 1, 2, 1.0, 1), "query term frequency");
    Require(TermScore(params, 0, 0, 1.0, 1) == 0.0, "empty document");
    Require(ComputeIdf(0, 0) == std::log1p(1.0), "empty corpus with a new term");
    Require(ComputeIdf(100, 0) > ComputeIdf(100, 1), "unseen term smoothing");
    Require(ComputeIdf(UINT64_MAX, UINT64_MAX - 1) > ComputeIdf(UINT64_MAX, UINT64_MAX), "large distinct counts");
    Require(std::isnan(ComputeIdf(1, 2)), "inconsistent statistics");
    Require(std::isnan(TermScore(params, 2, 1, 1.0, 1)), "inconsistent posting");
    Require(std::isinf(TermUpperBound(params, 1, 0, 1.0, 1)), "unknown block minimum length");
    Require(std::isinf(TermUpperBound(params, 1, 1, -1.0, 1)), "negative weight is not prunable");
    Require(std::isinf(AddUpperBound(-1.0, 2.0)), "negative summand is not prunable");
    Require(TermUpperBound(params, 0, 0, 1.0, 1) == 0.0, "known empty block");
}

void TestConservativeBounds()
{
    using namespace bm25_position;
    const double idfs[] = { ComputeIdf(100, 0), ComputeIdf(100, 100), ComputeIdf(UINT64_MAX, UINT64_MAX) };
    const double k1Values[] = { 0.0, 1.2, 3.0 };
    const double bValues[] = { 0.0, 0.75, 1.0, std::nextafter(1.0, 0.0) };
    const double averageLengths[] = { 1.0, 100.0, static_cast<double>(UINT64_MAX) };
    const std::uint64_t counts[] = { 1, 2, 10, 65536, UINT64_C(9007199254740993), UINT64_MAX };

    for (double k1 : k1Values) {
        for (double b : bValues) {
            for (double averageLength : averageLengths) {
                const ScoringParameters params = { k1, b, averageLength };
                for (double idf : idfs) {
                    for (std::uint64_t tf : counts) {
                        for (std::uint64_t dl : counts) {
                            if (tf > dl) {
                                continue;
                            }
                            for (std::uint64_t maxTf : counts) {
                                if (maxTf < tf) {
                                    continue;
                                }
                                const double score = TermScore(params, tf, dl, idf, 7);
                                const double loose = TermUpperBound(params, maxTf, 1, idf, 7);
                                const double tight = TermUpperBound(params, tf, dl, idf, 7);
                                Require(std::isfinite(score) && score >= 0.0, "finite nonnegative score");
                                Require(std::isfinite(tight) && tight >= score, "tight block underbounds actual score");
                                Require(std::isfinite(loose) && loose >= score, "loose block underbounds actual score");
                                const double tiny = TermScore(params, 1, UINT64_MAX, idfs[2], 1);
                                const double tinyBound = TermUpperBound(params, 1, UINT64_MAX, idfs[2], 1);
                                Require(AddUpperBound(AddUpperBound(loose, tinyBound), tight) >=
                                    (score + tiny) + score, "sum of bounds underbounds the SQL expression");
                            }
                        }
                    }
                }
            }
        }
    }
}

}  // namespace

int main()
{
    TestScoringContract();
    TestConservativeBounds();
    return EXIT_SUCCESS;
}
