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
 */

#ifndef BM25_POSITION_SCORE_H
#define BM25_POSITION_SCORE_H

#include <cmath>
#include <cstdint>
#include <limits>

namespace bm25_position {

struct ScoringParameters {
    double k1;
    double b;
    double averageLength;

    bool IsValid() const
    {
        return k1 >= 0.0 && k1 <= 3.0 && b >= 0.0 && b <= 1.0 &&
            std::isfinite(averageLength) && averageLength >= 1.0;
    }
};

inline double ComputeIdf(std::uint64_t n, std::uint64_t df)
{
    if (df > n) {
        return std::numeric_limits<double>::quiet_NaN();
    }
    // Subtract as integers, so nearby counts above 2^53 do not collapse first.
    return std::log1p((static_cast<double>(n - df) + 0.5) / (static_cast<double>(df) + 0.5));
}

inline double TermScore(const ScoringParameters& params, std::uint64_t tf, std::uint64_t dl,
    double idf, std::uint64_t queryTf)
{
    if (!params.IsValid() || tf > dl || !std::isfinite(idf) || idf < 0.0) {
        return std::numeric_limits<double>::quiet_NaN();
    }
    if (tf == 0 || queryTf == 0 || idf == 0.0) {
        return 0.0;
    }

    // Divide the numerator and denominator by TF. This keeps TF in a single
    // denominator branch and avoids a large intermediate numerator.
    const double lengthFactor = (1.0 - params.b) + params.b * (static_cast<double>(dl) / params.averageLength);
    const double denominator = 1.0 + (params.k1 * lengthFactor) / static_cast<double>(tf);
    const double normalized = (params.k1 + 1.0) / denominator;
    const double score = (idf * normalized) * static_cast<double>(queryTf);
    return std::isfinite(score) ? score : std::numeric_limits<double>::quiet_NaN();
}

namespace score_detail {

inline double RoundUp(double value)
{
    return std::nextafter(value, std::numeric_limits<double>::infinity());
}

inline double RoundDownNonNegative(double value)
{
    // All callers enclose nonnegative intermediates.
    return value > 0.0 ? std::nextafter(value, 0.0) : 0.0;
}

}  // namespace score_detail

inline double TermUpperBound(const ScoringParameters& params, std::uint64_t maxTf, std::uint64_t minDl,
    double idf, std::uint64_t queryTf)
{
    if (!params.IsValid() || !std::isfinite(idf) || idf < 0.0 || (maxTf != 0 && minDl == 0)) {
        return std::numeric_limits<double>::infinity();
    }
    if (maxTf == 0 || queryTf == 0 || idf == 0.0) {
        return 0.0;
    }

    using score_detail::RoundDownNonNegative;
    using score_detail::RoundUp;

    // Use lower bounds for the denominator and upper bounds for the
    // numerator, reciprocation and every subsequent scaling step. The two
    // extrema can come from different documents (maxTf may exceed minDl).
    const double dlLower = RoundDownNonNegative(static_cast<double>(minDl));
    const double tfUpper = RoundUp(static_cast<double>(maxTf));
    const double relativeLengthLower = RoundDownNonNegative(dlLower / params.averageLength);
    const double lengthFactorLower = RoundDownNonNegative(RoundDownNonNegative(1.0 - params.b) +
        RoundDownNonNegative(params.b * relativeLengthLower));
    const double penaltyLower = RoundDownNonNegative(params.k1 * lengthFactorLower);
    const double denominatorLower = RoundDownNonNegative(1.0 + RoundDownNonNegative(penaltyLower / tfUpper));
    const double numeratorUpper = RoundUp(params.k1 + 1.0);
    const double normalizedUpper = RoundUp(numeratorUpper / denominatorLower);
    const double weightedUpper = RoundUp(idf * normalizedUpper);
    return RoundUp(weightedUpper * RoundUp(static_cast<double>(queryTf)));
}

/* Combine bounds in the same expression tree as exact scores. */
inline double AddUpperBound(double lhs, double rhs)
{
    if (!std::isfinite(lhs) || !std::isfinite(rhs) || lhs < 0.0 || rhs < 0.0) {
        return std::numeric_limits<double>::infinity();
    }
    if (lhs == 0.0 || rhs == 0.0) {
        return lhs + rhs;
    }
    return score_detail::RoundUp(lhs + rhs);
}

}  // namespace bm25_position

#endif
