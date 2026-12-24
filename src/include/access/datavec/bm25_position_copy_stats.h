/*
 * Copyright (c) 2026 Huawei Technologies Co., Ltd.
 * openGauss is licensed under Mulan PSL v2.
 * http://license.coscl.org.cn/MulanPSL2
 */

#ifndef BM25_POSITION_COPY_STATS_H
#define BM25_POSITION_COPY_STATS_H

#include <cstdint>

namespace bm25_position {

struct CopyWriteStats;
CopyWriteStats* BeginCopyWriteStats();
void EndCopyWriteStats(CopyWriteStats* stats, bool report);
void RecordLegacyPositionWrite(std::uint64_t postings, std::uint64_t positionBytes);

} // namespace bm25_position

#endif
