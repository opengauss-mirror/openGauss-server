/*
 * Copyright (c) 2026 Huawei Technologies Co., Ltd.
 * openGauss-server is licensed under Mulan PSL v2.
 * You can use this software according to the terms and conditions of the Mulan PSL v2.
 * You may obtain a copy of Mulan PSL v2 at:
 *          http://license.coscl.org.cn/MulanPSL2
 * THIS SOFTWARE IS PROVIDED ON AN "AS IS" BASIS, WITHOUT WARRANTIES OF ANY KIND,
 * EITHER EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO NON-INFRINGEMENT,
 * MERCHANTABILITY OR FIT FOR A PARTICULAR PURPOSE.
 * See the Mulan PSL v2 for more details.
 */

/* Optional, per-session instrumentation owned by pg_stat_statements.
 * A NULL session pointer keeps the additional collection disabled. */
#ifndef PGSS_INSTRUMENT_H
#define PGSS_INSTRUMENT_H

#include "portability/instr_time.h"

struct BufferUsage;

typedef struct PgssUsage {
    /* Current simple-protocol statement boundaries. Pointer equality avoids
     * applying outer-statement offsets to nested SPI parsing. */
    const char* querySource;
    int queryLocation;
    int queryLen;
    /* Fusion bypasses Executor hooks; callbacks exist only while preloaded. */
    bool (*fusionEnabled)(void);
    void (*fusionReport)(uint64, const char*, double, uint64, const struct BufferUsage*, const struct PgssUsage*);
    uint64 fusionCalls;
    uint64 sharedReadExtra;
    uint64 localReadExtra;
    uint64 walRecords;
    uint64 walFpi;
    uint64 walBytes;
    instr_time sharedBlkReadTime;
    instr_time sharedBlkWriteTime;
    instr_time localBlkReadTime;
    instr_time localBlkWriteTime;
    instr_time tempBlkReadTime;
    instr_time tempBlkWriteTime;
} PgssUsage;

typedef struct PgssInstrumentation {
    PgssUsage start;
    PgssUsage total;
} PgssInstrumentation;

static inline void PgssAccumulateTimes(PgssUsage* dst, const PgssUsage* add, const PgssUsage* sub)
{
    INSTR_TIME_ACCUM_DIFF(dst->sharedBlkReadTime, add->sharedBlkReadTime, sub->sharedBlkReadTime);
    INSTR_TIME_ACCUM_DIFF(dst->sharedBlkWriteTime, add->sharedBlkWriteTime, sub->sharedBlkWriteTime);
    INSTR_TIME_ACCUM_DIFF(dst->localBlkReadTime, add->localBlkReadTime, sub->localBlkReadTime);
    INSTR_TIME_ACCUM_DIFF(dst->localBlkWriteTime, add->localBlkWriteTime, sub->localBlkWriteTime);
    INSTR_TIME_ACCUM_DIFF(dst->tempBlkReadTime, add->tempBlkReadTime, sub->tempBlkReadTime);
    INSTR_TIME_ACCUM_DIFF(dst->tempBlkWriteTime, add->tempBlkWriteTime, sub->tempBlkWriteTime);
}

static inline void PgssUsageAccumDiff(PgssUsage* dst, const PgssUsage* add, const PgssUsage* sub)
{
    dst->sharedReadExtra += add->sharedReadExtra - sub->sharedReadExtra;
    dst->localReadExtra += add->localReadExtra - sub->localReadExtra;
    dst->walRecords += add->walRecords - sub->walRecords;
    dst->walFpi += add->walFpi - sub->walFpi;
    dst->walBytes += add->walBytes - sub->walBytes;
    PgssAccumulateTimes(dst, add, sub);
}

#endif
