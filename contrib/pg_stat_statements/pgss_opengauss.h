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

/* PostgreSQL 17 algorithms with the original openGauss query walker/API. */
#ifndef PGSS_OPENGAUSS_H
#define PGSS_OPENGAUSS_H

#include "executor/instrument.h"
#include "nodes/parsenodes.h"

/* Bounded byte operations retain zero-length no-op semantics. */
template <typename Destination, typename Source>
static inline void PgssCopyMemory(Destination* destination, const Source* source, Size bytes)
{
    if (bytes == 0) {
        return;
    }
    errno_t rc = memcpy_s(destination, bytes, source, bytes);
    securec_check(rc, "", "");
}

template <typename Destination>
static inline void PgssSetMemory(Destination* destination, int value, Size bytes)
{
    if (bytes == 0) {
        return;
    }
    errno_t rc = memset_s(destination, bytes, value, bytes);
    securec_check(rc, "", "");
}

#define JUMBLE_SIZE 1024
typedef struct LocationLen {
    int location;
    int length;
} LocationLen;

typedef struct JumbleState {
    unsigned char* jumble;
    Size jumbleLen;
    LocationLen* clocations;
    int clocationsBufSize;
    int clocationsCount;
    int highestExternParamId;
} JumbleState;

/* Keep the legacy kernel's EXPLAIN counters intact. The six new timers and
 * WAL counters live in an optional session allocation, never native views. */
typedef struct PgssBufferUsage : BufferUsage {
    instr_time sharedBlkReadTime;
    instr_time sharedBlkWriteTime;
    instr_time localBlkReadTime;
    instr_time localBlkWriteTime;
    instr_time tempBlkReadTime;
    instr_time tempBlkWriteTime;
} PgssBufferUsage;
typedef PgssUsage WalUsage;
struct JitInstrumentation;

static PgssUsage *&PgssSessionUsageSlot(void);
#define pgss_session_usage (PgssSessionUsageSlot())
static bool PgssFusionEnabled(void);
static void pgss_fusion_report(uint64, const char*, double, uint64, const BufferUsage*, const PgssUsage*);
static void PgssMaxAssign(int, void*);
static void PgssTrackAssign(int, void*);
static uint64 pgss_hash64(const unsigned char*, int);
static void AppendJumble(JumbleState*, const unsigned char*, Size);
static void JumbleQuery(JumbleState*, Query*);
static void JumbleRangeTable(JumbleState*, List*);
static void JumbleExpr(JumbleState*, Node*);
static void RecordConstLocation(JumbleState*, int);
static const char* CleanQuerytext(const char*, int*, int*);

#endif
