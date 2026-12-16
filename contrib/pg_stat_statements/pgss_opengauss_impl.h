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

/* openGauss hook signatures and optional instrumentation. Included once. */
/* PGC_POSTMASTER GUC storage is normally process-global in openGauss.
 * Resolve its configured value into this plugin's session-owned storage. */
#ifndef PGSS_OPENGAUSS_IMPL_H
#define PGSS_OPENGAUSS_IMPL_H

static const uint64 PGSS_FNV_PRIME = UINT64CONST(1099511628211);
static const int PGSS_FINGERPRINT_FINAL_SHIFT = 33;
static const int PGSS_INITIAL_CONSTANT_LOCATIONS = 32;
static void PgssMaxAssign(int value, void* extra)
{
    pgss_max = value;
}

static void PgssTrackAssign(int value, void* extra)
{
    u_sess->instr_cxt.pgssUsage = value == PGSS_TRACK_NONE ? NULL : pgss_session_usage;
}

static uint64 pgss_hash64(const unsigned char* bytes, int length)
{
    /* A genuinely 64-bit fingerprint; unlike the old uint32 -> bigint cast.
     * Query IDs are local implementation details, not portable PG IDs. */
    uint64 hash = UINT64CONST(0xcbf29ce484222325);
    for (int i = 0; i < length; i++) {
        hash ^= bytes[i];
        hash *= PGSS_FNV_PRIME;
    }
    hash ^= hash >> PGSS_FINGERPRINT_FINAL_SHIFT;
    hash *= UINT64CONST(0xff51afd7ed558ccd);
    hash ^= hash >> PGSS_FINGERPRINT_FINAL_SHIFT;
    return hash ? hash : 1;
}

static const char* CleanQuerytext(const char* text, int* location, int* len)
{
    int start = Max(*location, 0);
    int length = *len > 0 ? *len : (int)strlen(text + start);
    while (length > 0 && isspace((unsigned char)text[start])) {
        start++;
        length--;
    }
    while (length > 0 && isspace((unsigned char)text[start + length - 1])) {
        length--;
    }
    *location = start;
    *len = length;
    return text + start;
}

static void pgss_set_io(PgssBufferUsage* dst, const PgssUsage* src)
{
    dst->shared_blks_read += src->sharedReadExtra;
    dst->local_blks_read += src->localReadExtra;

    dst->sharedBlkReadTime = src->sharedBlkReadTime;
    dst->sharedBlkWriteTime = src->sharedBlkWriteTime;
    dst->localBlkReadTime = src->localBlkReadTime;
    dst->localBlkWriteTime = src->localBlkWriteTime;
    dst->tempBlkReadTime = src->tempBlkReadTime;
    dst->tempBlkWriteTime = src->tempBlkWriteTime;
}

static PgssBufferUsage PgssBufferCurrent()
{
    PgssBufferUsage result;
    PgssSetMemory(&result, 0, sizeof(result));
    *(BufferUsage*)&result = *u_sess->instr_cxt.pg_buffer_usage;
    if (pgss_session_usage) {
        pgss_set_io(&result, pgss_session_usage);
    }
    return result;
}

static PgssUsage pgss_usage_current()
{
    PgssUsage result;
    PgssSetMemory(&result, 0, sizeof(result));
    if (pgss_session_usage) {
        result = *pgss_session_usage;
    }
    return result;
}

static void PgssBufferDiff(PgssBufferUsage* dst, const PgssBufferUsage* add, const PgssBufferUsage* sub)
{
    PgssSetMemory(dst, 0, sizeof(*dst));

    dst->shared_blks_hit = add->shared_blks_hit - sub->shared_blks_hit;
    dst->shared_blks_read = add->shared_blks_read - sub->shared_blks_read;
    dst->shared_blks_dirtied = add->shared_blks_dirtied - sub->shared_blks_dirtied;
    dst->shared_blks_written = add->shared_blks_written - sub->shared_blks_written;
    dst->local_blks_hit = add->local_blks_hit - sub->local_blks_hit;
    dst->local_blks_read = add->local_blks_read - sub->local_blks_read;
    dst->local_blks_dirtied = add->local_blks_dirtied - sub->local_blks_dirtied;
    dst->local_blks_written = add->local_blks_written - sub->local_blks_written;
    dst->temp_blks_read = add->temp_blks_read - sub->temp_blks_read;
    dst->temp_blks_written = add->temp_blks_written - sub->temp_blks_written;

    INSTR_TIME_ACCUM_DIFF(dst->sharedBlkReadTime, add->sharedBlkReadTime, sub->sharedBlkReadTime);
    INSTR_TIME_ACCUM_DIFF(dst->sharedBlkWriteTime, add->sharedBlkWriteTime, sub->sharedBlkWriteTime);
    INSTR_TIME_ACCUM_DIFF(dst->localBlkReadTime, add->localBlkReadTime, sub->localBlkReadTime);
    INSTR_TIME_ACCUM_DIFF(dst->localBlkWriteTime, add->localBlkWriteTime, sub->localBlkWriteTime);
    INSTR_TIME_ACCUM_DIFF(dst->tempBlkReadTime, add->tempBlkReadTime, sub->tempBlkReadTime);
    INSTR_TIME_ACCUM_DIFF(dst->tempBlkWriteTime, add->tempBlkWriteTime, sub->tempBlkWriteTime);
}

static bool PgssFusionEnabled(void)
{
    return PgssEnabled(nesting_level);
}

static void pgss_fusion_report(uint64 id, const char* source, double elapsed, uint64 rows, const BufferUsage* base,
                               const PgssUsage* extra)
{
    PgssBufferUsage buffers = {};
    *(BufferUsage*)&buffers = *base;
    pgss_set_io(&buffers, extra);
    pgss_store(source, id, 0, -1, PGSS_EXEC, elapsed, rows, &buffers, extra, NULL, NULL);
}

static void pgss_post_parse_analyze(ParseState* pstate, Query* query)
{
    /* Preload installs worker-local hooks into a startup session. Bind the
     * real logical session on its first statement without reloading other
     * modules or requiring a thread-pool-specific kernel callback. */
    PgssInitSession();
    if (!pgss && IsUnderPostmaster) {
        PgssShmemStartup();
    }
    if (prev_post_parse_analyze_hook) {
        prev_post_parse_analyze_hook(pstate, query);
    }
    if (!pgss || !pgss_hash || !pstate->p_sourcetext) {
        return;
    }
    if (query->utilityStmt) {
        /* Underlying PREPARE/EXECUTE plans retain their structural ID. */
        query->queryId = 0;
        return;
    }

    JumbleState state;
    PgssSetMemory(&state, 0, sizeof(state));
    state.jumble = (unsigned char*)palloc(JUMBLE_SIZE);
    state.clocationsBufSize = PGSS_INITIAL_CONSTANT_LOCATIONS;
    state.clocations = (LocationLen*)palloc(PGSS_INITIAL_CONSTANT_LOCATIONS * sizeof(LocationLen));
    JumbleQuery(&state, query);
    query->queryId = pgss_hash64(state.jumble, state.jumbleLen);
    if (!PgssEnabled(nesting_level)) {
        pfree(state.jumble);
        pfree(state.clocations);
        return;
    }
    /* Keep parse-time text even when there are no constants, since the
     * planner hook has no source-text argument on openGauss. */
    int location = 0;
    int length = -1;
    PgssUsage* usage = u_sess->instr_cxt.pgssUsage;
    if (usage && usage->querySource == pstate->p_sourcetext) {
        location = usage->queryLocation;
        length = usage->queryLen;
    }
    pgss_store(pstate->p_sourcetext, query->queryId, location, length, PGSS_INVALID, 0, 0, NULL, NULL, NULL, &state);
    pfree(state.jumble);
    pfree(state.clocations);
}

static PlannedStmt* pgss_planner(Query* parse, int cursorOptions, ParamListInfo boundParams)
{
    PlannedStmt* result = NULL;
    bool enabled = PgssEnabled(nesting_level) && pgss_track_planning && parse->queryId != 0;
    uint64 id = parse->queryId;
    instr_time start;
    PgssBufferUsage before;
    PgssUsage wal_before;
    if (enabled) {
        before = PgssBufferCurrent();
        wal_before = pgss_usage_current();
        INSTR_TIME_SET_CURRENT(start);
    }
    nesting_level++;
    PG_TRY();
    {
        if (prev_planner_hook) {
            result = prev_planner_hook(parse, cursorOptions, boundParams);
        } else if ((IS_PGXC_COORDINATOR || IS_SINGLE_NODE) && !IsConnFromCoord()) {
            result = pgxc_planner(parse, cursorOptions, boundParams);
        } else {
            result = planner_hook ? planner_hook(parse, cursorOptions, boundParams)
                                  : standard_planner(parse, cursorOptions, boundParams);
        }
    }
    PG_CATCH();
    {
        nesting_level--;
        PG_RE_THROW();
    }
    PG_END_TRY();
    nesting_level--;
    result->pgssQueryId = id;
    if (enabled) {
        instr_time elapsed;
        INSTR_TIME_SET_CURRENT(elapsed);
        INSTR_TIME_SUBTRACT(elapsed, start);
        PgssBufferUsage current = PgssBufferCurrent();
        PgssBufferUsage delta;
        PgssUsage wal_current = pgss_usage_current();
        PgssUsage wal_delta = {};
        PgssBufferDiff(&delta, &current, &before);
        PgssUsageAccumDiff(&wal_delta, &wal_current, &wal_before);
        const char* source = t_thrd.postgres_cxt.debug_query_string;
        pgss_store(source ? source : "", id, 0, -1, PGSS_PLAN, INSTR_TIME_GET_MILLISEC(elapsed), 0, &delta, &wal_delta,
                   NULL, NULL);
    }
    return result;
}

static void pgss_ExecutorStart(QueryDesc* queryDesc, int eflags)
{
    if (prev_ExecutorStart) {
        prev_ExecutorStart(queryDesc, eflags);
    } else {
        standard_ExecutorStart(queryDesc, eflags);
    }
    if (PgssEnabled(nesting_level) && queryDesc->plannedstmt->pgssQueryId != 0) {
        MemoryContext old = MemoryContextSwitchTo(queryDesc->estate->es_query_cxt);
        if (!queryDesc->totaltime) {
            queryDesc->totaltime = InstrAlloc(1, INSTRUMENT_ALL);
        }
        if (!queryDesc->totaltime->pgssUsage) {
            queryDesc->totaltime->pgssUsage = (PgssInstrumentation*)palloc0(sizeof(PgssInstrumentation));
        }
        MemoryContextSwitchTo(old);
    }
}

static void pgss_ExecutorRun(QueryDesc* queryDesc, ScanDirection direction, long count)
{
    nesting_level++;
    PG_TRY();
    {
        if (prev_ExecutorRun) {
            prev_ExecutorRun(queryDesc, direction, count);
        } else {
            standard_ExecutorRun(queryDesc, direction, count);
        }
    }
    PG_CATCH();
    {
        nesting_level--;
        PG_RE_THROW();
    }
    PG_END_TRY();
    nesting_level--;
}

static void pgss_ExecutorFinish(QueryDesc* queryDesc)
{
    nesting_level++;
    PG_TRY();
    {
        if (prev_ExecutorFinish) {
            prev_ExecutorFinish(queryDesc);
        } else {
            standard_ExecutorFinish(queryDesc);
        }
    }
    PG_CATCH();
    {
        nesting_level--;
        PG_RE_THROW();
    }
    PG_END_TRY();
    nesting_level--;
}

static void pgss_ExecutorEnd(QueryDesc* queryDesc)
{
    if (queryDesc->plannedstmt->pgssQueryId != 0 && queryDesc->totaltime && PgssEnabled(nesting_level)) {
        InstrEndLoop(queryDesc->totaltime);
        PgssBufferUsage buffers;
        PgssUsage extra = {};
        PgssSetMemory(&buffers, 0, sizeof(buffers));
        *(BufferUsage*)&buffers = queryDesc->totaltime->bufusage;
        if (queryDesc->totaltime->pgssUsage) {
            extra = queryDesc->totaltime->pgssUsage->total;
        }
        pgss_set_io(&buffers, &extra);
        pgss_store(queryDesc->sourceText, queryDesc->plannedstmt->pgssQueryId, 0, -1, PGSS_EXEC,
                   queryDesc->totaltime->total * MSECS_PER_SEC, (uint64)queryDesc->totaltime->ntuples, &buffers, &extra,
                   NULL, NULL);
    }
    if (prev_ExecutorEnd) {
        prev_ExecutorEnd(queryDesc);
    } else {
        standard_ExecutorEnd(queryDesc);
    }
}

static void pgss_ProcessUtility(processutility_context* ctx, DestReceiver* dest,
#ifdef PGXC
                                bool sentToRemote,
#endif
                                char* completionTag, ProcessUtilityContext context, bool isCTAS)
{
    Node* tree = ctx->parse_tree;
    const char* source = ctx->query_string;
    bool bump = !IsA(tree, ExecuteStmt) && !IsA(tree, PrepareStmt);
    bool enabled = bump && pgss_track_utility && PgssEnabled(nesting_level) && source;
    uint64 id = enabled ? pgss_hash64((const unsigned char*)source, strlen(source)) : 0;
    instr_time start;
    PgssBufferUsage before;
    PgssUsage wal_before;
    if (enabled) {
        before = PgssBufferCurrent();
        wal_before = pgss_usage_current();
        INSTR_TIME_SET_CURRENT(start);
    }
    if (bump) {
        nesting_level++;
    }
    PG_TRY();
    {
        if (prev_ProcessUtility) {
            prev_ProcessUtility(ctx, dest,
#ifdef PGXC
                                sentToRemote,
#endif
                                completionTag, context, isCTAS);
        } else {
            standard_ProcessUtility(ctx, dest,
#ifdef PGXC
                                    sentToRemote,
#endif
                                    completionTag, context, isCTAS);
        }
    }
    PG_CATCH();
    {
        if (bump) {
            nesting_level--;
        }
        PG_RE_THROW();
    }
    PG_END_TRY();
    if (bump) {
        nesting_level--;
    }
    if (enabled) {
        instr_time elapsed;
        INSTR_TIME_SET_CURRENT(elapsed);
        INSTR_TIME_SUBTRACT(elapsed, start);
        uint64 rows = 0;
        if (completionTag) {
            if (sscanf(completionTag, "COPY " UINT64_FORMAT, &rows) != 1 &&
                sscanf(completionTag, "FETCH " UINT64_FORMAT, &rows) != 1 &&
                sscanf(completionTag, "SELECT " UINT64_FORMAT, &rows) != 1) {
                rows = 0;
            }
        }
        PgssBufferUsage current = PgssBufferCurrent();
        PgssBufferUsage delta;
        PgssUsage wal_current = pgss_usage_current();
        PgssUsage wal_delta = {};
        PgssBufferDiff(&delta, &current, &before);
        PgssUsageAccumDiff(&wal_delta, &wal_current, &wal_before);
        pgss_store(source, id, 0, -1, PGSS_EXEC, INSTR_TIME_GET_MILLISEC(elapsed), rows, &delta, &wal_delta, NULL,
                   NULL);
    }
}

void _PG_fini(void)
{
    t_thrd.storage_cxt.shmem_startup_hook = prev_shmem_startup_hook;
    post_parse_analyze_hook = prev_post_parse_analyze_hook;
    u_sess->hook_cxt.pluginPlannerHook = (void*)prev_planner_hook;
    ExecutorStart_hook = prev_ExecutorStart;
    ExecutorRun_hook = prev_ExecutorRun;
    ExecutorFinish_hook = prev_ExecutorFinish;
    ExecutorEnd_hook = prev_ExecutorEnd;
    ProcessUtility_hook = prev_ProcessUtility;
    u_sess->instr_cxt.pgssUsage = NULL;
}

#endif /* PGSS_OPENGAUSS_IMPL_H */
