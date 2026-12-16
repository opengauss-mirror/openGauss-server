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

/*-------------------------------------------------------------------------
 *
 * pg_stat_statements.c
 *		Track statement planning and execution times as well as resource
 *		usage across a whole database cluster.
 *
 * Execution costs are totaled for each distinct source query, and kept in
 * a shared hashtable.  (We track only as many distinct queries as will fit
 * in the designated amount of shared memory.)
 *
 * Starting in Postgres 9.2, this module normalized query entries.  As of
 * Postgres 14, the normalization is done by the core if compute_query_id is
 * enabled, or optionally by third-party modules. This openGauss adaptation
 * keeps query-tree normalization in the extension.
 *
 * To facilitate presenting entries to users, we create "representative" query
 * strings in which constants are replaced with parameter symbols ($n), to
 * make it clearer what a normalized entry can represent.  To save on shared
 * memory, and to avoid having to truncate oversized query strings, we store
 * these strings in a temporary external query-texts file.  Offsets into this
 * file are kept in shared memory.
 *
 * Note about locking issues: to create or delete an entry in the shared
 * hashtable, one must hold pgss->lock exclusively.  Modifying any field
 * in an entry except the counters requires the same.  To look up an entry,
 * one must hold the lock shared.  To read or update the counters within
 * an entry, one must hold the lock shared or exclusive (so the entry doesn't
 * disappear!) and also take the entry's mutex spinlock.
 * The shared state variable pgss->extent (the next free spot in the external
 * query-text file) should be accessed only while holding either the
 * pgss->mutex spinlock, or exclusive lock on pgss->lock.  We use the mutex to
 * allow reserving file space while holding only shared lock on pgss->lock.
 * Rewriting the entire external query-text file, eg for garbage collection,
 * requires holding pgss->lock exclusively; this allows individual entries
 * in the file to be read or written while holding only shared lock.
 *
 *
 * Copyright (c) 2008-2024, PostgreSQL Global Development Group
 *
 * IDENTIFICATION
 *	  contrib/pg_stat_statements/pg_stat_statements.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"
#include "knl/knl_variable.h"
#include "access/hash.h"
#include "storage/smgr/fd.h"
#include "storage/lock/lwlock.h"
#include "storage/shmem.h"
#include "pgss_opengauss.h"

#include <math.h>
#include <sys/stat.h>
#include <unistd.h>

#include "catalog/pg_authid.h"
#include "executor/instrument.h"
#include "funcapi.h"
#include "mb/pg_wchar.h"
#include "miscadmin.h"
#include "optimizer/planner.h"
#include "optimizer/pgxcplan.h"
#include "parser/analyze.h"
#include "parser/parsetree.h"
#include "parser/scanner.h"
#include "parser/scansup.h"
#include "pgstat.h"
#include "storage/ipc.h"
#include "storage/spin.h"
#include "tcop/utility.h"
#include "utils/acl.h"
#include "utils/builtins.h"
#include "utils/memutils.h"
#include "utils/timestamp.h"

static const int PGSS_DEFAULT_MAX_STATEMENTS = 5000;
static const int PGSS_QUERY_BUFFER_INITIAL_SIZE = 2048;
static const int PGSS_MIN_STATEMENTS = 100;
static const int PGSS_CAPACITY_GROWTH = 2;
static const int PGSS_RESET_QUERYID_ARGUMENT = 2;
static const int PGSS_RESET_MINMAX_ARGUMENT = 3;
static const int PGSS_JIT_FIELDS_BEFORE_V11 = 8;
static const int PGSS_MEDIAN_DIVISOR = 2;
static const int PGSS_QUERY_FILE_SLACK_FACTOR = 2;
static const int PGSS_PARAMETER_EXTRA_BYTES = 10;

PG_MODULE_MAGIC;

/* Location of permanent stats file (valid when database is shut down) */
#define PGSS_DUMP_FILE "global/pg_stat_statements.stat"

/*
 * Location of external query text file.
 */
#define PGSS_TEXT_FILE "global/pgss_query_texts.stat"

/* Magic number identifying the stats file format */
static const uint32 PGSS_FILE_HEADER = 0x20261116;

/* PostgreSQL major version number, changes in which invalidate all entries */
static const uint32 PGSS_PG_MAJOR_VERSION = PG_VERSION_NUM / 100;

/* XXX: Should USAGE_EXEC reflect execution time and/or buffer usage? */
#define USAGE_EXEC(duration) (1.0)
#define USAGE_INIT (1.0)              /* including initial planning */
#define ASSUMED_MEDIAN_INIT (10.0)    /* initial assumed median usage */
#define ASSUMED_LENGTH_INIT 1024      /* initial assumed mean query length */
#define USAGE_DECREASE_FACTOR (0.99)  /* decreased every entry_dealloc */
#define STICKY_DECREASE_FACTOR (0.50) /* factor for sticky entries */
#define USAGE_DEALLOC_PERCENT 5       /* free this % of entries at once */

/*
 * Extension version number, for supporting older extension versions' objects
 */
typedef enum PgssVersion {
    PGSS_V1_0 = 0,
    PGSS_V1_1,
    PGSS_V1_2,
    PGSS_V1_3,
    PGSS_V1_8,
    PGSS_V1_9,
    PGSS_V1_10,
    PGSS_V1_11,
} PgssVersion;

typedef enum PgssStoreKind {
    PGSS_INVALID = -1,

    /*
     * PGSS_PLAN and PGSS_EXEC must be respectively 0 and 1 as they're used to
     * reference the underlying values in the arrays in the Counters struct,
     * and this order is required in pg_stat_statements_internal().
     */
    PGSS_PLAN = 0,
    PGSS_EXEC,

    PGSS_NUMKIND /* Must be last value of this enum */
} PgssStoreKind;

/*
 * Hashtable key that defines the identity of a hashtable entry.  We separate
 * queries by user and by database even if they are otherwise identical.
 *
 * If you add a new key to this struct, make sure to teach pgss_store() to
 * zero the padding bytes.  Otherwise, things will break, because pgss_hash is
 * created using HASH_BLOBS, and thus tag_hash is used to hash this.

 */
typedef struct pgssHashKey {
    Oid userid;     /* user OID */
    Oid dbid;       /* database OID */
    uint64 queryid; /* query identifier */
    bool toplevel;  /* query executed at top level */
} pgssHashKey;

/*
 * The actual stats counters kept within pgssEntry.
 */
typedef struct Counters {
    int64 calls[PGSS_NUMKIND];       /* # of times planned/executed */
    double totalTime[PGSS_NUMKIND];  /* total planning/execution time,
                                             * in msec */
    double minTime[PGSS_NUMKIND];    /* minimum planning/execution time in
                                         * msec since min/max reset */
    double maxTime[PGSS_NUMKIND];    /* maximum planning/execution time in
                                         * msec since min/max reset */
    double meanTime[PGSS_NUMKIND];   /* mean planning/execution time in
                                             * msec */
    double sumVarTime[PGSS_NUMKIND]; /* sum of variances in
                                             * planning/execution time in msec */
    int64 rows;                      /* total # of retrieved or affected rows */
    int64 sharedBlksHit;             /* # of shared buffer hits */
    int64 sharedBlksRead;            /* # of shared disk blocks read */
    int64 sharedBlksDirtied;         /* # of shared disk blocks dirtied */
    int64 sharedBlksWritten;         /* # of shared disk blocks written */
    int64 localBlksHit;              /* # of local buffer hits */
    int64 localBlksRead;             /* # of local disk blocks read */
    int64 localBlksDirtied;          /* # of local disk blocks dirtied */
    int64 localBlksWritten;          /* # of local disk blocks written */
    int64 tempBlksRead;              /* # of temp blocks read */
    int64 tempBlksWritten;           /* # of temp blocks written */
    double sharedBlkReadTime;        /* time spent reading shared blocks,
                                         * in msec */
    double sharedBlkWriteTime;       /* time spent writing shared blocks,
                                         * in msec */
    double localBlkReadTime;         /* time spent reading local blocks, in
                                         * msec */
    double localBlkWriteTime;        /* time spent writing local blocks, in
                                         * msec */
    double tempBlkReadTime;          /* time spent reading temp blocks, in msec */
    double tempBlkWriteTime;         /* time spent writing temp blocks, in
                                         * msec */
    double usage;                    /* usage factor */
    int64 walRecords;                /* # of WAL records generated */
    int64 walFpi;                    /* # of WAL full page images generated */
    uint64 walBytes;                 /* total amount of WAL generated in bytes */
    int64 jitFunctions;              /* total number of JIT functions emitted */
    double jitGenerationTime;        /* total time to generate jit code */
    int64 jitInliningCount;          /* number of times inlining time has been
                                     * > 0 */
    double jitDeformTime;            /* total time to deform tuples in jit code */
    int64 jitDeformCount;            /* number of times deform time has been >
                                     * 0 */

    double jitInliningTime;     /* total time to inline jit code */
    int64 jitOptimizationCount; /* number of times optimization time
                                         * has been > 0 */
    double jitOptimizationTime; /* total time to optimize jit code */
    int64 jitEmissionCount;     /* number of times emission time has been
                                     * > 0 */
    double jitEmissionTime;     /* total time to emit jit code */
} Counters;

static inline bool IsSticky(const Counters& counters)
{
    return counters.calls[PGSS_PLAN] + counters.calls[PGSS_EXEC] == 0;
}

/*
 * Global statistics for pg_stat_statements
 */
typedef struct pgssGlobalStats {
    int64 dealloc;          /* # of times entries were deallocated */
    TimestampTz statsReset; /* timestamp with all stats reset */
} pgssGlobalStats;

/*
 * Statistics per statement
 *
 * Note: in event of a failure in garbage collection of the query text file,
 * we reset query_offset to zero and query_len to -1.  This will be seen as
 * an invalid state by qtext_fetch().
 */
typedef struct pgssEntry {
    pgssHashKey key;              /* hash key of entry - MUST BE FIRST */
    Counters counters;            /* the statistics for this query */
    Size queryOffset;             /* query text offset in external file */
    int queryLen;                 /* # of valid bytes in query string, or -1 */
    int encoding;                 /* query text encoding */
    TimestampTz statsSince;       /* timestamp of entry allocation */
    TimestampTz minmaxStatsSince; /* timestamp of last min/max values reset */
    slock_t mutex;                /* protects the counters only */
} pgssEntry;

/*
 * Global shared state
 */
typedef struct pgssSharedState {
    LWLock* lock;          /* protects hashtable search/modification */
    double curMedianUsage; /* current median usage in hashtable */
    Size meanQueryLen;     /* current mean entry text length */
    slock_t mutex;         /* protects following fields only: */
    Size extent;           /* current extent of query file */
    int nWriters;          /* number of active writers to query file */
    int gcCount;           /* query file garbage collection cycle count */
    pgssGlobalStats stats; /* global statistics for pgss */
} pgssSharedState;

/*---- Local variables ----*/

/* Saved hook values in case of unload */

static THR_LOCAL shmem_startup_hook_type prev_shmem_startup_hook = NULL;
static THR_LOCAL post_parse_analyze_hook_type prev_post_parse_analyze_hook = NULL;
static THR_LOCAL ExecutorStart_hook_type prev_ExecutorStart = NULL;
static THR_LOCAL ExecutorRun_hook_type prev_ExecutorRun = NULL;
static THR_LOCAL ExecutorFinish_hook_type prev_ExecutorFinish = NULL;
static THR_LOCAL ExecutorEnd_hook_type prev_ExecutorEnd = NULL;
static THR_LOCAL ProcessUtility_hook_type prev_ProcessUtility = NULL;

/* Links to shared memory state */
static THR_LOCAL pgssSharedState* pgss = NULL;
static THR_LOCAL HTAB* pgss_hash = NULL;

/*---- GUC variables ----*/

typedef enum {
    PGSS_TRACK_NONE, /* track no statements */
    PGSS_TRACK_TOP,  /* only top level statements */
    PGSS_TRACK_ALL,  /* all statements, including nested ones */
} PGSSTrackLevel;

static const struct config_enum_entry track_options[] = {
    {"none", PGSS_TRACK_NONE, false}, {"top", PGSS_TRACK_TOP, false}, {"all", PGSS_TRACK_ALL, false}, {NULL, 0, false}};

/* Configuration and instrumentation follow the logical session, not its
 * current pool worker. Hook chains and shared-memory attachments remain
 * worker-local because those kernel hooks are thread-local. */
typedef struct PgssSessionState {
    bool initialized;
    int nesting;
    int capacity;
    int track;
    bool utility;
    bool planning;
    bool save;
    planner_hook_type previousPlanner;
    PgssUsage *usage;
} PgssSessionState;

static PgssSessionState *PgssSession(void)
{
    void **slot = find_rendezvous_variable("pg_stat_statements.session");
    if (*slot == NULL) {
        PgssSessionState *state = (PgssSessionState *)MemoryContextAllocZero(
            u_sess->top_mem_cxt, sizeof(PgssSessionState));
        state->capacity = PGSS_DEFAULT_MAX_STATEMENTS;
        state->track = PGSS_TRACK_TOP;
        state->utility = true;
        state->save = true;
        *slot = state;
    }
    return (PgssSessionState *)*slot;
}

static PgssUsage *&PgssSessionUsageSlot(void)
{
    return PgssSession()->usage;
}

#define nesting_level (PgssSession()->nesting)
#define pgss_max (PgssSession()->capacity)
#define pgss_track (PgssSession()->track)
#define pgss_track_utility (PgssSession()->utility)
#define pgss_track_planning (PgssSession()->planning)
#define pgss_save (PgssSession()->save)
#define prev_planner_hook (PgssSession()->previousPlanner)

static inline bool PgssEnabled(int level)
{
    return pgss_track == PGSS_TRACK_ALL || (pgss_track == PGSS_TRACK_TOP && level == 0);
}

static inline void RecordGcQtexts(void)
{
    pgssSharedState* state = pgss;
    SpinLockAcquire(&state->mutex);
    state->gcCount++;
    SpinLockRelease(&state->mutex);
}

/*---- Function declarations ----*/

extern "C" Datum pg_stat_statements_reset(PG_FUNCTION_ARGS);
extern "C" Datum pg_stat_statements_reset_1_7(PG_FUNCTION_ARGS);
extern "C" Datum pg_stat_statements_reset_1_11(PG_FUNCTION_ARGS);
extern "C" Datum pg_stat_statements_1_2(PG_FUNCTION_ARGS);
extern "C" Datum pg_stat_statements_1_3(PG_FUNCTION_ARGS);
extern "C" Datum pg_stat_statements_1_8(PG_FUNCTION_ARGS);
extern "C" Datum pg_stat_statements_1_9(PG_FUNCTION_ARGS);
extern "C" Datum pg_stat_statements_1_10(PG_FUNCTION_ARGS);
extern "C" Datum pg_stat_statements_1_11(PG_FUNCTION_ARGS);
extern "C" Datum pg_stat_statements(PG_FUNCTION_ARGS);
extern "C" Datum pg_stat_statements_info(PG_FUNCTION_ARGS);
extern "C" void _PG_init(void);
extern "C" void _PG_fini(void);
PG_FUNCTION_INFO_V1(pg_stat_statements_reset);
PG_FUNCTION_INFO_V1(pg_stat_statements_reset_1_7);
PG_FUNCTION_INFO_V1(pg_stat_statements_reset_1_11);
PG_FUNCTION_INFO_V1(pg_stat_statements_1_2);
PG_FUNCTION_INFO_V1(pg_stat_statements_1_3);
PG_FUNCTION_INFO_V1(pg_stat_statements_1_8);
PG_FUNCTION_INFO_V1(pg_stat_statements_1_9);
PG_FUNCTION_INFO_V1(pg_stat_statements_1_10);
PG_FUNCTION_INFO_V1(pg_stat_statements_1_11);
PG_FUNCTION_INFO_V1(pg_stat_statements);
PG_FUNCTION_INFO_V1(pg_stat_statements_info);

static void PgssShmemStartup(void);
static void pgss_shmem_shutdown(int code, Datum arg);
static void pgss_post_parse_analyze(ParseState*, Query*);
static PlannedStmt* pgss_planner(Query*, int, ParamListInfo);
static void pgss_ExecutorStart(QueryDesc*, int);
static void pgss_ExecutorRun(QueryDesc*, ScanDirection, long);
static void pgss_ExecutorFinish(QueryDesc*);
static void pgss_ExecutorEnd(QueryDesc*);
static void pgss_ProcessUtility(processutility_context*, DestReceiver*,
#ifdef PGXC
                                bool,
#endif
                                char*, ProcessUtilityContext, bool);
static void pgss_store(const char* query, uint64 queryId, int queryLocation, int queryLen, PgssStoreKind kind,
                       double totalTime, uint64 rows, const PgssBufferUsage* bufusage, const WalUsage* walusage,
                       const struct JitInstrumentation* jitusage, JumbleState* jstate);
static void pg_stat_statements_internal(FunctionCallInfo fcinfo, PgssVersion apiVersion, bool showtext);
static Size pgss_memsize(void);
static pgssEntry* entry_alloc(pgssHashKey* key, Size query_offset, int queryLen, int encoding, bool sticky);
static void EntryDealloc(void);
static bool qtext_store(const char* query, int queryLen, Size* query_offset, int* gcCount);
static char* qtext_load_file(Size* buffer_size);
static char* qtext_fetch(Size query_offset, int queryLen, char* buffer, Size buffer_size);
static bool NeedGcQtexts(void);
static void GcQtexts(void);
static TimestampTz entry_reset(Oid userid, Oid dbid, uint64 queryid, bool minmaxOnly);
static char* GenerateNormalizedQuery(JumbleState* jstate, const char* query, int queryLoc, int* queryLenP);
static void FillInConstantLengths(JumbleState* jstate, const char* query, int queryLoc);
static int CompLocation(const void* a, const void* b);

/* Initialize logical-session GUCs and instrumentation independently of the
 * worker-local hooks installed by shared preload. */
static void PgssInitSession(void)
{
    /* A pool worker can initialize several independent logical sessions. */
    if (PgssSession()->initialized) {
        return;
    }
    MemoryContext oldctx = MemoryContextSwitchTo(u_sess->top_mem_cxt);
    pgss_session_usage = (PgssUsage*)palloc0(sizeof(PgssUsage));
    pgss_session_usage->fusionEnabled = PgssFusionEnabled;
    pgss_session_usage->fusionReport = pgss_fusion_report;
    u_sess->instr_cxt.pgssUsage = pgss_session_usage;
    MemoryContextSwitchTo(oldctx);

    /*
     * Define (or redefine) custom GUC variables.
     */
    /* A preloaded module's startup-only GUC must also be registered in each
     * real pool session. Limit the preload flag to this registration scope;
     * user SET commands still see the original POSTMASTER restrictions. */
    bool wasPreloading = u_sess->misc_cxt.process_shared_preload_libraries_in_progress;
    u_sess->misc_cxt.process_shared_preload_libraries_in_progress = true;
    PG_TRY();
    {
        DefineCustomIntVariable("pg_stat_statements.max",
                                "Sets the maximum number of statements tracked by pg_stat_statements.", NULL, &pgss_max,
                                PGSS_DEFAULT_MAX_STATEMENTS, PGSS_MIN_STATEMENTS, INT_MAX / PGSS_CAPACITY_GROWTH,
                                PGC_POSTMASTER, 0, NULL, PgssMaxAssign, NULL);

        DefineCustomEnumVariable("pg_stat_statements.track", "Selects which statements are tracked by pg_stat_statements.",
                                 NULL, &pgss_track, PGSS_TRACK_TOP, track_options, PGC_SUSET, 0, NULL, PgssTrackAssign,
                                 NULL);

        DefineCustomBoolVariable("pg_stat_statements.track_utility",
                                 "Selects whether utility commands are tracked by pg_stat_statements.", NULL,
                                 &pgss_track_utility, true, PGC_SUSET, 0, NULL, NULL, NULL);

        DefineCustomBoolVariable("pg_stat_statements.track_planning",
                                 "Selects whether planning duration is tracked by pg_stat_statements.", NULL,
                                 &pgss_track_planning, false, PGC_SUSET, 0, NULL, NULL, NULL);

        DefineCustomBoolVariable("pg_stat_statements.save", "Save pg_stat_statements statistics across server shutdowns.",
                                 NULL, &pgss_save, true, PGC_SIGHUP, 0, NULL, NULL, NULL);
    }
    PG_CATCH();
    {
        u_sess->misc_cxt.process_shared_preload_libraries_in_progress = wasPreloading;
        PG_RE_THROW();
    }
    PG_END_TRY();
    u_sess->misc_cxt.process_shared_preload_libraries_in_progress = wasPreloading;

    EmitWarningsOnPlaceholders("pg_stat_statements");

    /* The planner callback is session-owned; the other callbacks belong to
     * the worker and must not chain back to themselves on its next session. */
    prev_planner_hook = (planner_hook_type)u_sess->hook_cxt.pluginPlannerHook;
    u_sess->hook_cxt.pluginPlannerHook = (void *)pgss_planner;
    PgssSession()->initialized = true;
}

void _PG_init(void)
{
    /*
     * In order to create our shared memory area, we have to be loaded via
     * shared_preload_libraries.  If not, fall out without hooking into any of
     * the main system.  (We don't throw error here because it seems useful to
     * allow the pg_stat_statements functions to be created even when the
     * module isn't active.  The functions must protect themselves against
     * being called then, however.)
     */
    if (!u_sess->misc_cxt.process_shared_preload_libraries_in_progress) {
        return;
    }

    PgssInitSession();
    static THR_LOCAL bool hooksInitialized = false;
    if (hooksInitialized) {
        return;
    }
    hooksInitialized = true;

    /*
     * Install hooks.
     */
    RequestAddinShmemSpace(pgss_memsize());
    RequestAddinLWLocks(1);
    prev_shmem_startup_hook = t_thrd.storage_cxt.shmem_startup_hook;
    t_thrd.storage_cxt.shmem_startup_hook = PgssShmemStartup;
    prev_post_parse_analyze_hook = post_parse_analyze_hook;
    post_parse_analyze_hook = pgss_post_parse_analyze;
    prev_ExecutorStart = ExecutorStart_hook;
    ExecutorStart_hook = pgss_ExecutorStart;
    prev_ExecutorRun = ExecutorRun_hook;
    ExecutorRun_hook = pgss_ExecutorRun;
    prev_ExecutorFinish = ExecutorFinish_hook;
    ExecutorFinish_hook = pgss_ExecutorFinish;
    prev_ExecutorEnd = ExecutorEnd_hook;
    ExecutorEnd_hook = pgss_ExecutorEnd;
    prev_ProcessUtility = ProcessUtility_hook;
    ProcessUtility_hook = pgss_ProcessUtility;
    /* Backend threads attach after InitProcess/InitShmemAccess, at their
     * first parsed statement. Preload also runs in auxiliary threads before
     * they have a PGPROC, so attaching here would corrupt LWLock state. */
}

/*
 * shmem_startup hook: allocate or attach to shared memory,
 * then load any pre-existing statistics from file.
 * Also create and load the query-texts file, which is expected to exist
 * (even if empty) while the module is enabled.
 */
static void PgssShmemStartup(void)
{
    bool found;
    HASHCTL info;
    FILE* file = NULL;
    FILE* qfile = NULL;
    uint32 header;
    int32 num;
    int32 pgver;
    int32 i;
    int buffer_size;
    char* buffer = NULL;

    if (!IsUnderPostmaster && prev_shmem_startup_hook) {
        prev_shmem_startup_hook();
    }

    /* reset in case this is a restart within the postmaster */
    pgss = NULL;
    pgss_hash = NULL;

    /*
     * Create or attach to the shared memory state, including hash table
     */
    LWLockAcquire(AddinShmemInitLock, LW_EXCLUSIVE);

    pgss = (pgssSharedState*)ShmemInitStruct("pg_stat_statements", sizeof(pgssSharedState), &found);
    if (!found) {
        /* First time through ... */
        pgss->lock = LWLockAssign(LWTRANCHE_EXTEND);
        pgss->curMedianUsage = ASSUMED_MEDIAN_INIT;
        pgss->meanQueryLen = ASSUMED_LENGTH_INIT;
        SpinLockInit(&pgss->mutex);
        pgss->extent = 0;
        pgss->nWriters = 0;
        pgss->gcCount = 0;
        pgss->stats.dealloc = 0;
        pgss->stats.statsReset = GetCurrentTimestamp();
    }

    info.keysize = sizeof(pgssHashKey);
    info.entrysize = sizeof(pgssEntry);
    pgss_hash = ShmemInitHash("pg_stat_statements hash", pgss_max, pgss_max, &info, HASH_ELEM | HASH_BLOBS);

    LWLockRelease(AddinShmemInitLock);

    /*
     * If we're in the postmaster (or a standalone backend...), set up a shmem
     * exit hook to dump the statistics to disk.
     */
    if (!IsUnderPostmaster)
        on_shmem_exit(pgss_shmem_shutdown, (Datum)0);

    /*
     * Done if some other process already completed our initialization.
     */
    if (found) {
        return;
    }

    /*
     * Note: we don't bother with locks here, because there should be no other
     * processes running when this code is reached.
     */

    /* Unlink query text file possibly left over from crash */
    unlink(PGSS_TEXT_FILE);

    /* Allocate new query text temp file */
    qfile = AllocateFile(PGSS_TEXT_FILE, PG_BINARY_W);
    if (qfile == NULL) {
        goto write_error;
    }

    /*
     * If we were told not to load old statistics, we're done.  (Note we do
     * not try to unlink any old dump file in this case.  This seems a bit
     * questionable but it's the historical behavior.)
     */
    if (!pgss_save) {
        FreeFile(qfile);
        return;
    }

    /*
     * Attempt to load old statistics from the dump file.
     */
    file = AllocateFile(PGSS_DUMP_FILE, PG_BINARY_R);
    if (file == NULL) {
        if (errno != ENOENT) {
            goto read_error;
        }
        /* No existing persisted stats file, so we're done */
        FreeFile(qfile);
        return;
    }

    buffer_size = PGSS_QUERY_BUFFER_INITIAL_SIZE;
    buffer = (char*)palloc(buffer_size);
    if (fread(&header, sizeof(uint32), 1, file) != 1 || fread(&pgver, sizeof(uint32), 1, file) != 1 ||
        fread(&num, sizeof(int32), 1, file) != 1) {
        goto read_error;
    }

    if (header != PGSS_FILE_HEADER || pgver != PGSS_PG_MAJOR_VERSION) {
        goto data_error;
    }

    for (i = 0; i < num; i++) {
        pgssEntry temp;
        pgssEntry* entry;
        Size query_offset;

        if (fread(&temp, sizeof(pgssEntry), 1, file) != 1) {
            goto read_error;
        }

        /* Encoding is the only field we can easily sanity-check */
        if (!PG_VALID_BE_ENCODING(temp.encoding)) {
            goto data_error;
        }

        /* Resize buffer as needed */
        if (temp.queryLen >= buffer_size) {
            buffer_size = Max(buffer_size * PGSS_CAPACITY_GROWTH, temp.queryLen + 1);
            buffer = (char*)repalloc(buffer, buffer_size);
        }

        if (fread(buffer, 1, temp.queryLen + 1, file) != temp.queryLen + 1) {
            goto read_error;
        }

        /* Should have a trailing null, but let's make sure */
        buffer[temp.queryLen] = '\0';

        /* Skip loading "sticky" entries */
        if (IsSticky(temp.counters)) {
            continue;
        }

        /* Store the query text */
        query_offset = pgss->extent;
        if (fwrite(buffer, 1, temp.queryLen + 1, qfile) != temp.queryLen + 1) {
            goto write_error;
        }
        pgss->extent += temp.queryLen + 1;

        /* make the hashtable entry (discards old entries if too many) */
        entry = entry_alloc(&temp.key, query_offset, temp.queryLen, temp.encoding, false);

        /* copy in the actual stats */
        entry->counters = temp.counters;
        entry->statsSince = temp.statsSince;
        entry->minmaxStatsSince = temp.minmaxStatsSince;
    }

    /* Read global statistics for pg_stat_statements */
    if (fread(&pgss->stats, sizeof(pgssGlobalStats), 1, file) != 1) {
        goto read_error;
    }

    pfree(buffer);
    FreeFile(file);
    FreeFile(qfile);

    /*
     * Remove the persisted stats file so it's not included in
     * backups/replication standbys, etc.  A new file will be written on next
     * shutdown.
     *
     * Note: it's okay if the PGSS_TEXT_FILE is included in a basebackup,
     * because we remove that file on startup; it acts inversely to
     * PGSS_DUMP_FILE, in that it is only supposed to be around when the
     * server is running, whereas PGSS_DUMP_FILE is only supposed to be around
     * when the server is not running.  Leaving the file creates no danger of
     * a newly restored database having a spurious record of execution costs,
     * which is what we're really concerned about here.
     */
    unlink(PGSS_DUMP_FILE);

    return;

read_error:
    ereport(LOG, (errcode_for_file_access(), errmsg("could not read file \"%s\": %m", PGSS_DUMP_FILE)));
    goto fail;
data_error:
    ereport(LOG,
            (errcode(ERRCODE_INVALID_PARAMETER_VALUE), errmsg("ignoring invalid data in file \"%s\"", PGSS_DUMP_FILE)));
    goto fail;
write_error:
    ereport(LOG, (errcode_for_file_access(), errmsg("could not write file \"%s\": %m", PGSS_TEXT_FILE)));
fail:
    if (buffer)
        pfree(buffer);
    if (file)
        FreeFile(file);
    if (qfile) {
        FreeFile(qfile);
    }
    /* If possible, throw away the bogus file; ignore any error */
    unlink(PGSS_DUMP_FILE);

    /*
     * Don't unlink PGSS_TEXT_FILE here; it should always be around while the
     * server is running with pg_stat_statements enabled
     */
}

/*
 * shmem_shutdown hook: Dump statistics into file.
 *
 * Note: we don't bother with acquiring lock, because there should be no
 * other processes running when this is called.
 */
static void pgss_shmem_shutdown(int code, Datum arg)
{
    FILE* file;
    char* qbuffer = NULL;
    Size qbuffer_size = 0;
    HASH_SEQ_STATUS hash_seq;
    int32 numEntries;
    pgssEntry* entry;

    /* Don't try to dump during a crash. */
    if (code)
        return;

    /* Safety check ... shouldn't get here unless shmem is set up. */
    if (!pgss || !pgss_hash)
        return;

    /* Don't dump if told not to. */
    if (!pgss_save)
        return;

    file = AllocateFile(PGSS_DUMP_FILE ".tmp", PG_BINARY_W);
    if (file == NULL)
        goto error;

    if (fwrite(&PGSS_FILE_HEADER, sizeof(uint32), 1, file) != 1)
        goto error;
    if (fwrite(&PGSS_PG_MAJOR_VERSION, sizeof(uint32), 1, file) != 1) {
        goto error;
    }
    numEntries = hash_get_num_entries(pgss_hash);
    if (fwrite(&numEntries, sizeof(int32), 1, file) != 1) {
        goto error;
    }

    qbuffer = qtext_load_file(&qbuffer_size);
    if (qbuffer == NULL) {
        goto error;
    }

    /*
     * When serializing to disk, we store query texts immediately after their
     * entry data.  Any orphaned query texts are thereby excluded.
     */
    hash_seq_init(&hash_seq, pgss_hash);
    while ((entry = (pgssEntry*)hash_seq_search(&hash_seq)) != NULL) {
        int len = entry->queryLen;
        char* qstr = qtext_fetch(entry->queryOffset, len, qbuffer, qbuffer_size);
        if (qstr == NULL) {
            continue;
        } /* Ignore any entries with bogus texts */

        if (fwrite(entry, sizeof(pgssEntry), 1, file) != 1 || fwrite(qstr, 1, len + 1, file) != len + 1) {
            /* note: we assume hash_seq_term won't change errno */
            hash_seq_term(&hash_seq);
            goto error;
        }
    }

    /* Dump global statistics for pg_stat_statements */
    if (fwrite(&pgss->stats, sizeof(pgssGlobalStats), 1, file) != 1) {
        goto error;
    }

    free(qbuffer);
    qbuffer = NULL;

    if (FreeFile(file)) {
        file = NULL;
        goto error;
    }

    /*
     * Rename file into place, so we atomically replace any old one.
     */
    (void)rename(PGSS_DUMP_FILE ".tmp", PGSS_DUMP_FILE);

    /* Unlink query-texts file; it's not needed while shutdown */
    unlink(PGSS_TEXT_FILE);

    return;

error:
    ereport(LOG, (errcode_for_file_access(), errmsg("could not write file \"%s\": %m", PGSS_DUMP_FILE ".tmp")));
    free(qbuffer);
    if (file)
        FreeFile(file);
    unlink(PGSS_DUMP_FILE ".tmp");
    unlink(PGSS_TEXT_FILE);
}

#include "pgss_opengauss_impl.h"

/*
 * Store some statistics for a statement.
 *
 * If jstate is not NULL then we're trying to create an entry for which
 * we have no statistics as yet; we just want to record the normalized
 * query string.  total_time, rows, bufusage and walusage are ignored in this
 * case.
 *
 * If kind is PGSS_PLAN or PGSS_EXEC, its value is used as the array position
 * for the arrays in the Counters field.
 */
static void PgssUpdateTimings(Counters& counters, PgssStoreKind kind, double totalTime)
{
    if (counters.calls[kind] == 1) {
        counters.minTime[kind] = totalTime;
        counters.maxTime[kind] = totalTime;
        counters.meanTime[kind] = totalTime;
    } else {
        /*
         * Welford's method for accurately computing variance. See
         * <http://www.johndcook.com/blog/standard_deviation/>
         */
        double oldMean = counters.meanTime[kind];

        counters.meanTime[kind] += (totalTime - oldMean) / counters.calls[kind];
        counters.sumVarTime[kind] += (totalTime - oldMean) * (totalTime - counters.meanTime[kind]);

        /*
         * Calculate min and max time. min = 0 and max = 0 means that the
         * min/max statistics were reset
         */
        if (counters.minTime[kind] == 0 && counters.maxTime[kind] == 0) {
            counters.minTime[kind] = totalTime;
            counters.maxTime[kind] = totalTime;
        } else {
            if (counters.minTime[kind] > totalTime) {
                counters.minTime[kind] = totalTime;
            }
            if (counters.maxTime[kind] < totalTime) {
                counters.maxTime[kind] = totalTime;
            }
        }
    }
}

static void pgss_store(const char* query, uint64 queryId, int queryLocation, int queryLen, PgssStoreKind kind,
                       double totalTime, uint64 rows, const PgssBufferUsage* bufusage, const WalUsage* walusage,
                       const struct JitInstrumentation* jitusage, JumbleState* jstate)
{
    pgssHashKey key;
    pgssEntry* entry;
    char* normQuery = NULL;
    int encoding = GetDatabaseEncoding();

    Assert(query != NULL);

    /* Safety check... */
    if (!pgss || !pgss_hash)
        return;

    /*
     * Nothing to do if compute_query_id isn't enabled and no other module
     * computed a query identifier.
     */
    if (queryId == UINT64CONST(0)) {
        return;
    }

    /*
     * Confine our attention to the relevant part of the string, if the query
     * is a portion of a multi-statement source string, and update query
     * location and length if needed.
     */
    query = CleanQuerytext(query, &queryLocation, &queryLen);

    /* Set up key for hashtable search */

    /* clear padding */
    PgssSetMemory(&key, 0, sizeof(pgssHashKey));

    key.userid = GetUserId();
    key.dbid = u_sess->proc_cxt.MyDatabaseId;
    key.queryid = queryId;
    key.toplevel = (nesting_level == 0);

    /* Lookup the hash table entry with shared lock. */
    LWLockAcquire(pgss->lock, LW_SHARED);

    entry = (pgssEntry*)hash_search(pgss_hash, &key, HASH_FIND, NULL);
    /* Create new entry, if not present */
    if (!entry) {
        Size query_offset;
        int gcCount;
        bool stored;
        bool doGc;

        /*
         * Create a new, normalized query string if caller asked.  We don't
         * need to hold the lock while doing this work.  (Note: in any case,
         * it's possible that someone else creates a duplicate hashtable entry
         * in the interval where we don't hold the lock below.  That case is
         * handled by entry_alloc.)
         */
        if (jstate) {
            LWLockRelease(pgss->lock);
            normQuery = GenerateNormalizedQuery(jstate, query, queryLocation, &queryLen);
            LWLockAcquire(pgss->lock, LW_SHARED);
        }

        /* Append new query text to file with only shared lock held */
        stored = qtext_store(normQuery ? normQuery : query, queryLen, &query_offset, &gcCount);

        /*
         * Determine whether we need to garbage collect external query texts
         * while the shared lock is still held.  This micro-optimization
         * avoids taking the time to decide this while holding exclusive lock.
         */
        doGc = NeedGcQtexts();

        /* Need exclusive lock to make a new hashtable entry - promote */
        LWLockRelease(pgss->lock);
        LWLockAcquire(pgss->lock, LW_EXCLUSIVE);

        /*
         * A garbage collection may have occurred while we weren't holding the
         * lock.  In the unlikely event that this happens, the query text we
         * stored above will have been garbage collected, so write it again.
         * This should be infrequent enough that doing it while holding
         * exclusive lock isn't a performance problem.
         */
        if (!stored || pgss->gcCount != gcCount) {
            stored = qtext_store(normQuery ? normQuery : query, queryLen, &query_offset, NULL);
        }

        /* If we failed to write to the text file, give up */
        if (!stored) {
            goto done;
        }

        /* OK to create a new hashtable entry */
        entry = entry_alloc(&key, query_offset, queryLen, encoding, jstate != NULL);

        /* If needed, perform garbage collection while exclusive lock held */
        if (doGc) {
            GcQtexts();
        }
    }

    /* Increment the counts, except when jstate is not NULL */
    if (!jstate) {
        /*
         * Grab the spinlock while updating the counters (see comment about
         * locking rules at the head of the file)
         */
        pgssEntry* e = entry;

        Assert(kind == PGSS_PLAN || kind == PGSS_EXEC);

        SpinLockAcquire(&e->mutex);

        /* "Unstick" entry if it was previously sticky */
        if (IsSticky(e->counters)) {
            e->counters.usage = USAGE_INIT;
        }

        e->counters.calls[kind] += 1;
        e->counters.totalTime[kind] += totalTime;

        PgssUpdateTimings(e->counters, kind, totalTime);
        e->counters.rows += rows;
        e->counters.sharedBlksHit += bufusage->shared_blks_hit;
        e->counters.sharedBlksRead += bufusage->shared_blks_read;
        e->counters.sharedBlksDirtied += bufusage->shared_blks_dirtied;
        e->counters.sharedBlksWritten += bufusage->shared_blks_written;
        e->counters.localBlksHit += bufusage->local_blks_hit;
        e->counters.localBlksRead += bufusage->local_blks_read;
        e->counters.localBlksDirtied += bufusage->local_blks_dirtied;
        e->counters.localBlksWritten += bufusage->local_blks_written;
        e->counters.tempBlksRead += bufusage->temp_blks_read;
        e->counters.tempBlksWritten += bufusage->temp_blks_written;
        e->counters.sharedBlkReadTime += INSTR_TIME_GET_MILLISEC(bufusage->sharedBlkReadTime);
        e->counters.sharedBlkWriteTime += INSTR_TIME_GET_MILLISEC(bufusage->sharedBlkWriteTime);
        e->counters.localBlkReadTime += INSTR_TIME_GET_MILLISEC(bufusage->localBlkReadTime);
        e->counters.localBlkWriteTime += INSTR_TIME_GET_MILLISEC(bufusage->localBlkWriteTime);
        e->counters.tempBlkReadTime += INSTR_TIME_GET_MILLISEC(bufusage->tempBlkReadTime);
        e->counters.tempBlkWriteTime += INSTR_TIME_GET_MILLISEC(bufusage->tempBlkWriteTime);
        e->counters.usage += USAGE_EXEC(totalTime);
        e->counters.walRecords += walusage->walRecords;
        e->counters.walFpi += walusage->walFpi;
        e->counters.walBytes += walusage->walBytes;

        SpinLockRelease(&e->mutex);
    }

done:
    LWLockRelease(pgss->lock);

    /* We postpone this clean-up until we're out of the lock */
    if (normQuery) {
        pfree(normQuery);
    }
}

/*
 * Reset statement statistics corresponding to userid, dbid, and queryid.
 */
Datum pg_stat_statements_reset_1_7(PG_FUNCTION_ARGS)
{
    Oid userid;
    Oid dbid;
    uint64 queryid;

    userid = PG_GETARG_OID(0);
    dbid = PG_GETARG_OID(1);
    queryid = (uint64)PG_GETARG_INT64(PGSS_RESET_QUERYID_ARGUMENT);

    entry_reset(userid, dbid, queryid, false);

    PG_RETURN_VOID();
}

Datum pg_stat_statements_reset_1_11(PG_FUNCTION_ARGS)
{
    Oid userid;
    Oid dbid;
    uint64 queryid;
    bool minmaxOnly;

    userid = PG_GETARG_OID(0);
    dbid = PG_GETARG_OID(1);
    queryid = (uint64)PG_GETARG_INT64(PGSS_RESET_QUERYID_ARGUMENT);
    minmaxOnly = PG_GETARG_BOOL(PGSS_RESET_MINMAX_ARGUMENT);

    PG_RETURN_TIMESTAMPTZ(entry_reset(userid, dbid, queryid, minmaxOnly));
}

/*
 * Reset statement statistics.
 */
Datum pg_stat_statements_reset(PG_FUNCTION_ARGS)
{
    entry_reset(0, 0, 0, false);

    PG_RETURN_VOID();
}

/* Number of output arguments (columns) for various API versions */
#define PG_STAT_STATEMENTS_COLS_V1_0 14
#define PG_STAT_STATEMENTS_COLS_V1_1 18
#define PG_STAT_STATEMENTS_COLS_V1_2 19
#define PG_STAT_STATEMENTS_COLS_V1_3 23
#define PG_STAT_STATEMENTS_COLS_V1_8 32
#define PG_STAT_STATEMENTS_COLS_V1_9 33
#define PG_STAT_STATEMENTS_COLS_V1_10 43
#define PG_STAT_STATEMENTS_COLS_V1_11 49
#define PG_STAT_STATEMENTS_COLS 49 /* maximum of above */

/*
 * Retrieve statement statistics.
 *
 * The SQL API of this function has changed multiple times, and will likely
 * do so again in future.  To support the case where a newer version of this
 * loadable module is being used with an old SQL declaration of the function,
 * we continue to support the older API versions.  For 1.2 and later, the
 * expected API version is identified by embedding it in the C name of the
 * function.  Unfortunately we weren't bright enough to do that for 1.1.
 */
Datum pg_stat_statements_1_11(PG_FUNCTION_ARGS)
{
    bool showtext = PG_GETARG_BOOL(0);

    pg_stat_statements_internal(fcinfo, PGSS_V1_11, showtext);

    return (Datum)0;
}

Datum pg_stat_statements_1_10(PG_FUNCTION_ARGS)
{
    bool showtext = PG_GETARG_BOOL(0);

    pg_stat_statements_internal(fcinfo, PGSS_V1_10, showtext);

    return (Datum)0;
}

Datum pg_stat_statements_1_9(PG_FUNCTION_ARGS)
{
    bool showtext = PG_GETARG_BOOL(0);

    pg_stat_statements_internal(fcinfo, PGSS_V1_9, showtext);

    return (Datum)0;
}

Datum pg_stat_statements_1_8(PG_FUNCTION_ARGS)
{
    bool showtext = PG_GETARG_BOOL(0);

    pg_stat_statements_internal(fcinfo, PGSS_V1_8, showtext);

    return (Datum)0;
}

Datum pg_stat_statements_1_3(PG_FUNCTION_ARGS)
{
    bool showtext = PG_GETARG_BOOL(0);

    pg_stat_statements_internal(fcinfo, PGSS_V1_3, showtext);

    return (Datum)0;
}

Datum pg_stat_statements_1_2(PG_FUNCTION_ARGS)
{
    bool showtext = PG_GETARG_BOOL(0);

    pg_stat_statements_internal(fcinfo, PGSS_V1_2, showtext);

    return (Datum)0;
}

/*
 * Legacy entry point for pg_stat_statements() API versions 1.0 and 1.1.
 * This can be removed someday, perhaps.
 */
Datum pg_stat_statements(PG_FUNCTION_ARGS)
{
    /* If it's really API 1.1, we'll figure that out below */
    pg_stat_statements_internal(fcinfo, PGSS_V1_0, true);

    return (Datum)0;
}

/* Common code for all versions of pg_stat_statements() */
static PgssVersion PgssOutputApiVersion(int columns, PgssVersion apiVersion)
{
    switch (columns) {
        case PG_STAT_STATEMENTS_COLS_V1_0:
            if (apiVersion != PGSS_V1_0) {
                elog(ERROR, "incorrect number of output arguments");
            }
            break;
        case PG_STAT_STATEMENTS_COLS_V1_1:
            /* pg_stat_statements() should have told us 1.0 */
            if (apiVersion != PGSS_V1_0) {
                elog(ERROR, "incorrect number of output arguments");
            }
            apiVersion = PGSS_V1_1;
            break;
        case PG_STAT_STATEMENTS_COLS_V1_2:
            if (apiVersion != PGSS_V1_2) {
                elog(ERROR, "incorrect number of output arguments");
            }
            break;
        case PG_STAT_STATEMENTS_COLS_V1_3:
            if (apiVersion != PGSS_V1_3) {
                elog(ERROR, "incorrect number of output arguments");
            }
            break;
        case PG_STAT_STATEMENTS_COLS_V1_8:
            if (apiVersion != PGSS_V1_8) {
                elog(ERROR, "incorrect number of output arguments");
            }
            break;
        case PG_STAT_STATEMENTS_COLS_V1_9:
            if (apiVersion != PGSS_V1_9) {
                elog(ERROR, "incorrect number of output arguments");
            }
            break;
        case PG_STAT_STATEMENTS_COLS_V1_10:
            if (apiVersion != PGSS_V1_10) {
                elog(ERROR, "incorrect number of output arguments");
            }
            break;
        case PG_STAT_STATEMENTS_COLS_V1_11:
            if (apiVersion != PGSS_V1_11) {
                elog(ERROR, "incorrect number of output arguments");
            }
            break;
        default:
            elog(ERROR, "incorrect number of output arguments");
    }
    return apiVersion;
}

static void PgssOutputQuery(pgssEntry* entry, PgssVersion apiVersion, bool showtext, bool isAllowedRole, Oid userid,
                            char* qbuffer, Size qbufferSize, Datum* values, bool* nulls, int& i)
{
    if (isAllowedRole || entry->key.userid == userid) {
        if (apiVersion >= PGSS_V1_2) {
            values[i++] = Int64GetDatumFast((int64)entry->key.queryid);
        }

        if (showtext) {
            char* qstr = qtext_fetch(entry->queryOffset, entry->queryLen, qbuffer, qbufferSize);
            if (qstr) {
                char* enc;

                enc = pg_any_to_server(qstr, entry->queryLen, entry->encoding);

                values[i++] = CStringGetTextDatum(enc);
                if (enc != qstr) {
                    pfree(enc);
                }
            } else {
                /* Just return a null if we fail to find the text */
                nulls[i++] = true;
            }
        } else {
            /* Query text not requested */
            nulls[i++] = true;
        }
    } else {
        /* Don't show queryid */
        if (apiVersion >= PGSS_V1_2) {
            nulls[i++] = true;
        }

        /*
         * Don't show query text, but hint as to the reason for not doing
         * so if it was requested
         */
        if (showtext) {
            values[i++] = CStringGetTextDatum("<insufficient privilege>");
        } else {
            nulls[i++] = true;
        }
    }
}

static void PgssOutputTimings(const Counters& tmp, PgssVersion apiVersion, Datum* values, int& i)
{
    double stddev;
    /* Note that we rely on PGSS_PLAN being 0 and PGSS_EXEC being 1. */
    for (int kind = 0; kind < PGSS_NUMKIND; kind++) {
        if (kind == PGSS_EXEC || apiVersion >= PGSS_V1_8) {
            values[i++] = Int64GetDatumFast(tmp.calls[kind]);
            values[i++] = Float8GetDatumFast(tmp.totalTime[kind]);
        }

        if ((kind == PGSS_EXEC && apiVersion >= PGSS_V1_3) || apiVersion >= PGSS_V1_8) {
            values[i++] = Float8GetDatumFast(tmp.minTime[kind]);
            values[i++] = Float8GetDatumFast(tmp.maxTime[kind]);
            values[i++] = Float8GetDatumFast(tmp.meanTime[kind]);

            /*
             * Note we are calculating the population variance here, not
             * the sample variance, as we have data for the whole
             * population, so Bessel's correction is not used, and we
             * don't divide by tmp.calls - 1.
             */
            if (tmp.calls[kind] > 1) {
                stddev = sqrt(tmp.sumVarTime[kind] / tmp.calls[kind]);
            } else {
                stddev = 0.0;
            }
            values[i++] = Float8GetDatumFast(stddev);
        }
    }
}

static void PgssOutputBuffers(const Counters& tmp, PgssVersion apiVersion, Datum* values, int& i)
{
    values[i++] = Int64GetDatumFast(tmp.rows);
    values[i++] = Int64GetDatumFast(tmp.sharedBlksHit);
    values[i++] = Int64GetDatumFast(tmp.sharedBlksRead);
    if (apiVersion >= PGSS_V1_1) {
        values[i++] = Int64GetDatumFast(tmp.sharedBlksDirtied);
    }
    values[i++] = Int64GetDatumFast(tmp.sharedBlksWritten);
    values[i++] = Int64GetDatumFast(tmp.localBlksHit);
    values[i++] = Int64GetDatumFast(tmp.localBlksRead);
    if (apiVersion >= PGSS_V1_1) {
        values[i++] = Int64GetDatumFast(tmp.localBlksDirtied);
    }
    values[i++] = Int64GetDatumFast(tmp.localBlksWritten);
    values[i++] = Int64GetDatumFast(tmp.tempBlksRead);
    values[i++] = Int64GetDatumFast(tmp.tempBlksWritten);
    if (apiVersion >= PGSS_V1_1) {
        /* Before 1.11 these fields combine shared and local I/O. */
        values[i++] = Float8GetDatumFast(tmp.sharedBlkReadTime + (apiVersion < PGSS_V1_11 ? tmp.localBlkReadTime : 0));
        values[i++] =
            Float8GetDatumFast(tmp.sharedBlkWriteTime + (apiVersion < PGSS_V1_11 ? tmp.localBlkWriteTime : 0));
    }
    if (apiVersion >= PGSS_V1_11) {
        values[i++] = Float8GetDatumFast(tmp.localBlkReadTime);
        values[i++] = Float8GetDatumFast(tmp.localBlkWriteTime);
    }
    if (apiVersion >= PGSS_V1_10) {
        values[i++] = Float8GetDatumFast(tmp.tempBlkReadTime);
        values[i++] = Float8GetDatumFast(tmp.tempBlkWriteTime);
    }
}

static void PgssOutputAdditionalCounters(const Counters& tmp, PgssVersion apiVersion, TimestampTz statsSince,
                                         TimestampTz minmaxStatsSince, Datum* values, bool* nulls, int& i)
{
    if (apiVersion >= PGSS_V1_8) {
        char buf[256];
        Datum wal_bytes;

        values[i++] = Int64GetDatumFast(tmp.walRecords);
        values[i++] = Int64GetDatumFast(tmp.walFpi);

        int walPrintRc = snprintf_s(buf, sizeof buf, sizeof buf - 1, UINT64_FORMAT, tmp.walBytes);
        securec_check_ss(walPrintRc, "", "");

        /* Convert to numeric. */
        wal_bytes = DirectFunctionCall3(numeric_in, CStringGetDatum(buf), ObjectIdGetDatum(0), Int32GetDatum(-1));
        values[i++] = wal_bytes;
    }
    /* PostgreSQL's expression/deform JIT pipeline is not present in
     * openGauss. NULL means unsupported, not measured zero. */
    if (apiVersion >= PGSS_V1_10) {
        for (int j = 0; j < PGSS_JIT_FIELDS_BEFORE_V11; j++) {
            nulls[i++] = true;
        }
    }
    if (apiVersion >= PGSS_V1_11) {
        nulls[i++] = true;
        nulls[i++] = true;
        values[i++] = TimestampTzGetDatum(statsSince);
        values[i++] = TimestampTzGetDatum(minmaxStatsSince);
    }
}

static void PgssOutputEntry(pgssEntry* entry, ReturnSetInfo* rsinfo, PgssVersion apiVersion, bool showtext,
                            bool isAllowedRole, Oid userid, char* qbuffer, Size qbufferSize)
{
    Datum values[PG_STAT_STATEMENTS_COLS];
    bool nulls[PG_STAT_STATEMENTS_COLS];
    int i = 0;
    Counters tmp;
    TimestampTz stats_since;
    TimestampTz minmax_stats_since;

    PgssSetMemory(values, 0, sizeof(values));
    PgssSetMemory(nulls, 0, sizeof(nulls));

    values[i++] = ObjectIdGetDatum(entry->key.userid);
    values[i++] = ObjectIdGetDatum(entry->key.dbid);
    if (apiVersion >= PGSS_V1_9) {
        values[i++] = BoolGetDatum(entry->key.toplevel);
    }

    PgssOutputQuery(entry, apiVersion, showtext, isAllowedRole, userid, qbuffer, qbufferSize, values, nulls, i);

    /* copy counters to a local variable to keep locking time short */
    {
        pgssEntry* e = entry;

        SpinLockAcquire(&e->mutex);
        tmp = e->counters;
        stats_since = e->statsSince;
        minmax_stats_since = e->minmaxStatsSince;
        SpinLockRelease(&e->mutex);
    }

    /* Skip entry if unexecuted (ie, it's a pending "sticky" entry) */
    if (IsSticky(tmp)) {
        return;
    }

    PgssOutputTimings(tmp, apiVersion, values, i);

    PgssOutputBuffers(tmp, apiVersion, values, i);

    PgssOutputAdditionalCounters(tmp, apiVersion, stats_since, minmax_stats_since, values, nulls, i);

    Assert(i == rsinfo->setDesc->natts);

    tuplestore_putvalues(rsinfo->setResult, rsinfo->setDesc, values, nulls);
}

static void pg_stat_statements_internal(FunctionCallInfo fcinfo, PgssVersion apiVersion, bool showtext)
{
    ReturnSetInfo* rsinfo = (ReturnSetInfo*)fcinfo->resultinfo;
    Oid userid = GetUserId();
    bool isAllowedRole = false;
    char* qbuffer = NULL;
    Size qbuffer_size = 0;
    Size extent = 0;
    int gcCount = 0;
    HASH_SEQ_STATUS hash_seq;
    pgssEntry* entry;

    /*
     * Superusers or roles with the privileges of pg_read_all_stats members
     * are allowed
     */
    isAllowedRole = (superuser() || isMonitoradmin(userid));

    /* hash table must exist already */
    if (!pgss || !pgss_hash) {
        ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                        errmsg("pg_stat_statements must be loaded via \"shared_preload_libraries\"")));
    }

    InitMaterializedSRF(fcinfo, 0);

    /*
     * Check we have the expected number of output arguments.  Aside from
     * being a good safety check, we need a kluge here to detect API version
     * 1.1, which was wedged into the code in an ill-considered way.
     */
    apiVersion = PgssOutputApiVersion(rsinfo->setDesc->natts, apiVersion);

    /*
     * We'd like to load the query text file (if needed) while not holding any
     * lock on pgss->lock.  In the worst case we'll have to do this again
     * after we have the lock, but it's unlikely enough to make this a win
     * despite occasional duplicated work.  We need to reload if anybody
     * writes to the file (either a retail qtext_store(), or a garbage
     * collection) between this point and where we've gotten shared lock.  If
     * a qtext_store is actually in progress when we look, we might as well
     * skip the speculative load entirely.
     */
    if (showtext) {
        int nWriters;

        /* Take the mutex so we can examine variables */
        {
            pgssSharedState* s = pgss;

            SpinLockAcquire(&s->mutex);
            extent = s->extent;
            nWriters = s->nWriters;
            gcCount = s->gcCount;
            SpinLockRelease(&s->mutex);
        }

        /* No point in loading file now if there are active writers */
        if (nWriters == 0) {
            qbuffer = qtext_load_file(&qbuffer_size);
        }
    }

    /*
     * Get shared lock, load or reload the query text file if we must, and
     * iterate over the hashtable entries.
     *
     * With a large hash table, we might be holding the lock rather longer
     * than one could wish.  However, this only blocks creation of new hash
     * table entries, and the larger the hash table the less likely that is to
     * be needed.  So we can hope this is okay.  Perhaps someday we'll decide
     * we need to partition the hash table to limit the time spent holding any
     * one lock.
     */
    LWLockAcquire(pgss->lock, LW_SHARED);
    if (showtext) {
        /*
         * Here it is safe to examine extent and gc_count without taking the
         * mutex.  Note that although other processes might change
         * pgss->extent just after we look at it, the strings they then write
         * into the file cannot yet be referenced in the hashtable, so we
         * don't care whether we see them or not.
         *
         * If qtext_load_file fails, we just press on; we'll return NULL for
         * every query text.
         */
        if (qbuffer == NULL || pgss->extent != extent || pgss->gcCount != gcCount) {
            free(qbuffer);
            qbuffer = qtext_load_file(&qbuffer_size);
        }
    }

    hash_seq_init(&hash_seq, pgss_hash);
    while ((entry = (pgssEntry*)hash_seq_search(&hash_seq)) != NULL) {
        PgssOutputEntry(entry, rsinfo, apiVersion, showtext, isAllowedRole, userid, qbuffer, qbuffer_size);
    }

    LWLockRelease(pgss->lock);

    free(qbuffer);
}

/* Number of output arguments (columns) for pg_stat_statements_info */
#define PG_STAT_STATEMENTS_INFO_COLS 2

/*
 * Return statistics of pg_stat_statements.
 */
Datum pg_stat_statements_info(PG_FUNCTION_ARGS)
{
    pgssGlobalStats stats;
    TupleDesc tupdesc;
    Datum values[PG_STAT_STATEMENTS_INFO_COLS] = {0};
    bool nulls[PG_STAT_STATEMENTS_INFO_COLS] = {0};

    if (!pgss || !pgss_hash) {
        ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                        errmsg("pg_stat_statements must be loaded via \"shared_preload_libraries\"")));
    }

    /* Build a tuple descriptor for our result type */
    if (get_call_result_type(fcinfo, NULL, &tupdesc) != TYPEFUNC_COMPOSITE) {
        elog(ERROR, "return type must be a row type");
    }

    /* Read global statistics for pg_stat_statements */
    {
        pgssSharedState* s = pgss;

        SpinLockAcquire(&s->mutex);
        stats = s->stats;
        SpinLockRelease(&s->mutex);
    }

    values[0] = Int64GetDatum(stats.dealloc);
    values[1] = TimestampTzGetDatum(stats.statsReset);

    PG_RETURN_DATUM(HeapTupleGetDatum(heap_form_tuple(tupdesc, values, nulls)));
}

/*
 * Estimate shared memory space needed.
 */
static Size pgss_memsize(void)
{
    Size size;

    size = MAXALIGN(sizeof(pgssSharedState));
    size = add_size(size, hash_estimate_size(pgss_max, sizeof(pgssEntry)));

    return size;
}

/*
 * Allocate a new hashtable entry.
 * caller must hold an exclusive lock on pgss->lock
 *
 * "query" need not be null-terminated; we rely on query_len instead
 *
 * If "sticky" is true, make the new entry artificially sticky so that it will
 * probably still be there when the query finishes execution.  We do this by
 * giving it a median usage value rather than the normal value.  (Strictly
 * speaking, query strings are normalized on a best effort basis, though it
 * would be difficult to demonstrate this even under artificial conditions.)
 *
 * Note: despite needing exclusive lock, it's not an error for the target
 * entry to already exist.  This is because pgss_store releases and
 * reacquires lock after failing to find a match; so someone else could
 * have made the entry while we waited to get exclusive lock.
 */
static pgssEntry* entry_alloc(pgssHashKey* key, Size query_offset, int queryLen, int encoding, bool sticky)
{
    pgssEntry* entry;
    bool found;

    /* Make space if needed */
    while (hash_get_num_entries(pgss_hash) >= pgss_max)
        EntryDealloc();

    /* Find or create an entry with desired hash code */
    entry = (pgssEntry*)hash_search(pgss_hash, key, HASH_ENTER, &found);
    if (!found) {
        /* New entry, initialize it */

        /* reset the statistics */
        memset(&entry->counters, 0, sizeof(Counters));
        /* set the appropriate initial usage count */
        entry->counters.usage = sticky ? pgss->curMedianUsage : USAGE_INIT;
        /* re-initialize the mutex each time ... we assume no one using it */
        SpinLockInit(&entry->mutex);
        /* ... and don't forget the query text metadata */
        Assert(queryLen >= 0);
        entry->queryOffset = query_offset;
        entry->queryLen = queryLen;
        entry->encoding = encoding;
        entry->statsSince = GetCurrentTimestamp();
        entry->minmaxStatsSince = entry->statsSince;
    }

    return entry;
}

/*
 * qsort comparator for sorting into increasing usage order
 */
static int entry_cmp(const void* lhs, const void* rhs)
{
    double l_usage = (*(pgssEntry* const*)lhs)->counters.usage;
    double r_usage = (*(pgssEntry* const*)rhs)->counters.usage;

    if (l_usage < r_usage)
        return -1;
    else if (l_usage > r_usage)
        return +1;
    else
        return 0;
}

/*
 * Deallocate least used entries.
 * Caller must hold an exclusive lock on pgss->lock.
 */
static void entry_dealloc(void)
{
    HASH_SEQ_STATUS hash_seq;
    pgssEntry** entries;
    pgssEntry* entry = NULL;
    int nvictims;
    int i;

    /*
     * Sort entries by usage and deallocate USAGE_DEALLOC_PERCENT of them.
     * While we're scanning the table, apply the decay factor to the usage
     * values.
     */

    entries = (pgssEntry**)palloc(hash_get_num_entries(pgss_hash) * sizeof(pgssEntry*));

    i = 0;
    hash_seq_init(&hash_seq, pgss_hash);
    while ((entry = (pgssEntry*)hash_seq_search(&hash_seq)) != NULL) {
        entries[i++] = entry;
        /* "Sticky" entries get a different usage decay rate. */
        if (entry->counters.calls == 0)
            entry->counters.usage *= STICKY_DECREASE_FACTOR;
        else
            entry->counters.usage *= USAGE_DECREASE_FACTOR;
    }

    qsort(entries, i, sizeof(pgssEntry*), entry_cmp);

    /* Also, record the (approximate) median usage */
    if (i > 0)
        pgss->cur_median_usage = entries[i / 2]->counters.usage;

    nvictims = Max(10, i * USAGE_DEALLOC_PERCENT / 100);
    nvictims = Min(nvictims, i);

    for (i = 0; i < nvictims; i++) {
        hash_search(pgss_hash, &entries[i]->key, HASH_REMOVE, NULL);
    }

    pfree(entries);
}

/*
 * Release all entries.
 */
static void entry_reset(void)
{
    HASH_SEQ_STATUS hash_seq;
    pgssEntry* entry = NULL;

    LWLockAcquire(pgss->lock, LW_EXCLUSIVE);

    hash_seq_init(&hash_seq, pgss_hash);
    while ((entry = (pgssEntry*)hash_seq_search(&hash_seq)) != NULL) {
        hash_search(pgss_hash, &entry->key, HASH_REMOVE, NULL);
    }

    LWLockRelease(pgss->lock);
}

/*
 * AppendJumble: Append a value that is substantive in a given query to
 * the current jumble.
 */
static void AppendJumble(pgssJumbleState* jstate, const unsigned char* item, Size size)
{
    unsigned char* jumble = jstate->jumble;
    Size jumble_len = jstate->jumble_len;

    /*
     * Whenever the jumble buffer is full, we hash the current contents and
     * reset the buffer to contain just that hash value, thus relying on the
     * hash to summarize everything so far.
     */
    while (size > 0) {
        Size part_size;

        if (jumble_len >= JUMBLE_SIZE) {
            uint32 start_hash = hash_any(jumble, JUMBLE_SIZE);

            memcpy(jumble, &start_hash, sizeof(start_hash));
            jumble_len = sizeof(start_hash);
        }
        part_size = Min(size, JUMBLE_SIZE - jumble_len);
        memcpy(jumble + jumble_len, item, part_size);
        jumble_len += part_size;
        item += part_size;
        size -= part_size;
    }
    jstate->jumble_len = jumble_len;
}

/*
 * Wrappers around AppendJumble to encapsulate details of serialization
 * of individual local variable elements.
 */
#define APP_JUMB(item) AppendJumble(jstate, (const unsigned char*)&(item), sizeof(item))
#define APP_JUMB_STRING(str) AppendJumble(jstate, (const unsigned char*)(str), strlen(str) + 1)

/*
 * JumbleQuery: Selectively serialize the query tree, appending significant
 * data to the "query jumble" while ignoring nonsignificant data.
 *
 * Rule of thumb for what to include is that we should ignore anything not
 * semantically significant (such as alias names) as well as anything that can
 * be deduced from child nodes (else we'd just be double-hashing that piece
 * of information).
 */
static void JumbleQuery(pgssJumbleState* jstate, Query* query)
{
    Assert(IsA(query, Query));
    Assert(query->utilityStmt == NULL);

    APP_JUMB(query->commandType);
    /* resultRelation is usually predictable from commandType */
    JumbleExpr(jstate, (Node*)query->cteList);
    JumbleRangeTable(jstate, query->rtable);
    JumbleExpr(jstate, (Node*)query->jointree);
    JumbleExpr(jstate, (Node*)query->targetList);
    JumbleExpr(jstate, (Node*)query->returningList);
    JumbleExpr(jstate, (Node*)query->groupClause);
    JumbleExpr(jstate, (Node*)query->groupingSets);
    JumbleExpr(jstate, query->havingQual);
    JumbleExpr(jstate, (Node*)query->windowClause);
    JumbleExpr(jstate, (Node*)query->distinctClause);
    JumbleExpr(jstate, (Node*)query->sortClause);
    JumbleExpr(jstate, query->limitOffset);
    JumbleExpr(jstate, query->limitCount);
    /* we ignore rowMarks */
    JumbleExpr(jstate, query->setOperations);
}

/*
 * Jumble a range table
 */
static void JumbleRangeTable(pgssJumbleState* jstate, List* rtable)
{
    ListCell* lc = NULL;

    foreach (lc, rtable) {
        RangeTblEntry* rte = (RangeTblEntry*)lfirst(lc);

        Assert(IsA(rte, RangeTblEntry));
        APP_JUMB(rte->rtekind);
        switch (rte->rtekind) {
            case RTE_RELATION:
                APP_JUMB(rte->relid);
                break;
            case RTE_SUBQUERY:
                JumbleQuery(jstate, rte->subquery);
                break;
            case RTE_JOIN:
                APP_JUMB(rte->jointype);
                break;
            case RTE_FUNCTION:
                JumbleExpr(jstate, rte->funcexpr);
                break;
            case RTE_TABLEFUNC:
                JumbleExpr(jstate, (Node *) rte->tablefunc);
                break;
            case RTE_VALUES:
                JumbleExpr(jstate, (Node*)rte->values_lists);
                break;
            case RTE_CTE:

                /*
                 * Depending on the CTE name here isn't ideal, but it's the
                 * only info we have to identify the referenced WITH item.
                 */
                APP_JUMB_STRING(rte->ctename);
                APP_JUMB(rte->ctelevelsup);
                break;
            default:
                elog(ERROR, "unrecognized RTE kind: %d", (int)rte->rtekind);
                break;
        }
    }
}

/*
 * Jumble an expression tree
 *
 * In general this function should handle all the same node types that
 * expression_tree_walker() does, and therefore it's coded to be as parallel
 * to that function as possible.  However, since we are only invoked on
 * queries immediately post-parse-analysis, we need not handle node types
 * that only appear in planning.
 *
 * Note: the reason we don't simply use expression_tree_walker() is that the
 * point of that function is to support tree walkers that don't care about
 * most tree node types, but here we care about all types.	We should complain
 * about any unrecognized node type.
 */
static void JumbleExpr(pgssJumbleState* jstate, Node* node)
{
    ListCell* temp = NULL;

    if (node == NULL)
        return;

    /* Guard against stack overflow due to overly complex expressions */
    check_stack_depth();

    /*
     * We always emit the node's NodeTag, then any additional fields that are
     * considered significant, and then we recurse to any child nodes.
     */
    APP_JUMB(node->type);

    switch (nodeTag(node)) {
        case T_Var: {
            Var* var = (Var*)node;

            APP_JUMB(var->varno);
            APP_JUMB(var->varattno);
            APP_JUMB(var->varlevelsup);
        } break;
        case T_Const: {
            Const* c = (Const*)node;

            /* We jumble only the constant's type, not its value */
            APP_JUMB(c->consttype);
            /* Also, record its parse location for query normalization */
            RecordConstLocation(jstate, c->location);
        } break;
        case T_Param: {
            Param* p = (Param*)node;

            APP_JUMB(p->paramkind);
            APP_JUMB(p->paramid);
            APP_JUMB(p->paramtype);
        } break;
        case T_Aggref: {
            Aggref* expr = (Aggref*)node;

            APP_JUMB(expr->aggfnoid);
            JumbleExpr(jstate, (Node*)expr->args);
            JumbleExpr(jstate, (Node*)expr->aggorder);
            JumbleExpr(jstate, (Node*)expr->aggdistinct);
        } break;
        case T_GroupingFunc: {
            GroupingFunc* grpnode = (GroupingFunc*)node;
            JumbleExpr(jstate, (Node*)grpnode->refs);
        } break;
        case T_WindowFunc: {
            WindowFunc* expr = (WindowFunc*)node;

            APP_JUMB(expr->winfnoid);
            APP_JUMB(expr->winref);
            JumbleExpr(jstate, (Node*)expr->args);
        } break;
        case T_InitList: {
            foreach (temp, (List*)node) {
                APP_JUMB(lfirst_int(temp));
            }
        }
        case T_ArrayRef: {
            ArrayRef* aref = (ArrayRef*)node;

            JumbleExpr(jstate, (Node*)aref->refupperindexpr);
            JumbleExpr(jstate, (Node*)aref->reflowerindexpr);
            JumbleExpr(jstate, (Node*)aref->refexpr);
            JumbleExpr(jstate, (Node*)aref->refassgnexpr);
        } break;
        case T_FuncExpr: {
            FuncExpr* expr = (FuncExpr*)node;

            APP_JUMB(expr->funcid);
            JumbleExpr(jstate, (Node*)expr->args);
        } break;
        case T_NamedArgExpr: {
            NamedArgExpr* nae = (NamedArgExpr*)node;

            APP_JUMB(nae->argnumber);
            JumbleExpr(jstate, (Node*)nae->arg);
        } break;
        case T_OpExpr:
        case T_DistinctExpr: /* struct-equivalent to OpExpr */
        case T_NullIfExpr:   /* struct-equivalent to OpExpr */
        {
            OpExpr* expr = (OpExpr*)node;

            APP_JUMB(expr->opno);
            JumbleExpr(jstate, (Node*)expr->args);
        } break;
        case T_ScalarArrayOpExpr: {
            ScalarArrayOpExpr* expr = (ScalarArrayOpExpr*)node;

            APP_JUMB(expr->opno);
            APP_JUMB(expr->useOr);
            JumbleExpr(jstate, (Node*)expr->args);
        } break;
        case T_BoolExpr: {
            BoolExpr* expr = (BoolExpr*)node;

            APP_JUMB(expr->boolop);
            JumbleExpr(jstate, (Node*)expr->args);
        } break;
        case T_SubLink: {
            SubLink* sublink = (SubLink*)node;

            APP_JUMB(sublink->subLinkType);
            JumbleExpr(jstate, (Node*)sublink->testexpr);
            JumbleQuery(jstate, (Query*)sublink->subselect);
        } break;
        case T_FieldSelect: {
            FieldSelect* fs = (FieldSelect*)node;

            APP_JUMB(fs->fieldnum);
            JumbleExpr(jstate, (Node*)fs->arg);
        } break;
        case T_FieldStore: {
            FieldStore* fstore = (FieldStore*)node;

            JumbleExpr(jstate, (Node*)fstore->arg);
            JumbleExpr(jstate, (Node*)fstore->newvals);
        } break;
        case T_RelabelType: {
            RelabelType* rt = (RelabelType*)node;

            APP_JUMB(rt->resulttype);
            JumbleExpr(jstate, (Node*)rt->arg);
        } break;
        case T_CoerceViaIO: {
            CoerceViaIO* cio = (CoerceViaIO*)node;

            APP_JUMB(cio->resulttype);
            JumbleExpr(jstate, (Node*)cio->arg);
        } break;
        case T_ArrayCoerceExpr: {
            ArrayCoerceExpr* acexpr = (ArrayCoerceExpr*)node;

            APP_JUMB(acexpr->resulttype);
            JumbleExpr(jstate, (Node*)acexpr->arg);
        } break;
        case T_ConvertRowtypeExpr: {
            ConvertRowtypeExpr* crexpr = (ConvertRowtypeExpr*)node;

            APP_JUMB(crexpr->resulttype);
            JumbleExpr(jstate, (Node*)crexpr->arg);
        } break;
        case T_CollateExpr: {
            CollateExpr* ce = (CollateExpr*)node;

            APP_JUMB(ce->collOid);
            JumbleExpr(jstate, (Node*)ce->arg);
        } break;
        case T_CaseExpr: {
            CaseExpr* caseexpr = (CaseExpr*)node;

            JumbleExpr(jstate, (Node*)caseexpr->arg);
            foreach (temp, caseexpr->args) {
                CaseWhen* when = (CaseWhen*)lfirst(temp);

                Assert(IsA(when, CaseWhen));
                JumbleExpr(jstate, (Node*)when->expr);
                JumbleExpr(jstate, (Node*)when->result);
            }
            JumbleExpr(jstate, (Node*)caseexpr->defresult);
        } break;
        case T_CaseTestExpr: {
            CaseTestExpr* ct = (CaseTestExpr*)node;

            APP_JUMB(ct->typeId);
        } break;
        case T_ArrayExpr:
            JumbleExpr(jstate, (Node*)((ArrayExpr*)node)->elements);
            break;
        case T_RowExpr:
            JumbleExpr(jstate, (Node*)((RowExpr*)node)->args);
            break;
        case T_RowCompareExpr: {
            RowCompareExpr* rcexpr = (RowCompareExpr*)node;

            APP_JUMB(rcexpr->rctype);
            JumbleExpr(jstate, (Node*)rcexpr->largs);
            JumbleExpr(jstate, (Node*)rcexpr->rargs);
        } break;
        case T_TableFunc:
            {
                TableFunc    *tablefunc = (TableFunc *) node;

                JumbleExpr(jstate, tablefunc->docexpr);
                JumbleExpr(jstate, tablefunc->rowexpr);
                JumbleExpr(jstate, (Node *) tablefunc->colexprs);
            }
            break;
        case T_CoalesceExpr:
            JumbleExpr(jstate, (Node*)((CoalesceExpr*)node)->args);
            break;
        case T_MinMaxExpr: {
            MinMaxExpr* mmexpr = (MinMaxExpr*)node;

            APP_JUMB(mmexpr->op);
            JumbleExpr(jstate, (Node*)mmexpr->args);
        } break;
        case T_XmlExpr: {
            XmlExpr* xexpr = (XmlExpr*)node;

            APP_JUMB(xexpr->op);
            JumbleExpr(jstate, (Node*)xexpr->named_args);
            JumbleExpr(jstate, (Node*)xexpr->args);
        } break;
        case T_NullTest: {
            NullTest* nt = (NullTest*)node;

            APP_JUMB(nt->nulltesttype);
            JumbleExpr(jstate, (Node*)nt->arg);
        } break;
        case T_BooleanTest: {
            BooleanTest* bt = (BooleanTest*)node;

            APP_JUMB(bt->booltesttype);
            JumbleExpr(jstate, (Node*)bt->arg);
        } break;
        case T_CoerceToDomain: {
            CoerceToDomain* cd = (CoerceToDomain*)node;

            APP_JUMB(cd->resulttype);
            JumbleExpr(jstate, (Node*)cd->arg);
        } break;
        case T_CoerceToDomainValue: {
            CoerceToDomainValue* cdv = (CoerceToDomainValue*)node;

            APP_JUMB(cdv->typeId);
        } break;
        case T_SetToDefault: {
            SetToDefault* sd = (SetToDefault*)node;

            APP_JUMB(sd->typeId);
        } break;
        case T_CurrentOfExpr: {
            CurrentOfExpr* ce = (CurrentOfExpr*)node;

            APP_JUMB(ce->cvarno);
            if (ce->cursor_name)
                APP_JUMB_STRING(ce->cursor_name);
            APP_JUMB(ce->cursor_param);
        } break;
        case T_NextValueExpr: {
            NextValueExpr* nve = (NextValueExpr*)node;

            APP_JUMB(nve->seqid);
            APP_JUMB(nve->typeId);
        } break;
        case T_TargetEntry: {
            TargetEntry* tle = (TargetEntry*)node;

            APP_JUMB(tle->resno);
            APP_JUMB(tle->ressortgroupref);
            JumbleExpr(jstate, (Node*)tle->expr);
        } break;
        case T_RangeTblRef: {
            RangeTblRef* rtr = (RangeTblRef*)node;

            APP_JUMB(rtr->rtindex);
        } break;
        case T_JoinExpr: {
            JoinExpr* join = (JoinExpr*)node;

            APP_JUMB(join->jointype);
            APP_JUMB(join->isNatural);
            APP_JUMB(join->rtindex);
            JumbleExpr(jstate, join->larg);
            JumbleExpr(jstate, join->rarg);
            JumbleExpr(jstate, join->quals);
        } break;
        case T_FromExpr: {
            FromExpr* from = (FromExpr*)node;

            JumbleExpr(jstate, (Node*)from->fromlist);
            JumbleExpr(jstate, from->quals);
        } break;
        case T_List:
            foreach (temp, (List*)node) {
                JumbleExpr(jstate, (Node*)lfirst(temp));
            }
            break;
        case T_SortGroupClause: {
            SortGroupClause* sgc = (SortGroupClause*)node;

            APP_JUMB(sgc->tleSortGroupRef);
            APP_JUMB(sgc->eqop);
            APP_JUMB(sgc->sortop);
            APP_JUMB(sgc->nulls_first);
        } break;
        case T_GroupingSet: {
            GroupingSet* gsnode = (GroupingSet*)node;

            JumbleExpr(jstate, (Node*)gsnode->content);
        }
        case T_WindowClause: {
            WindowClause* wc = (WindowClause*)node;

            APP_JUMB(wc->winref);
            APP_JUMB(wc->frameOptions);
            JumbleExpr(jstate, (Node*)wc->partitionClause);
            JumbleExpr(jstate, (Node*)wc->orderClause);
            JumbleExpr(jstate, wc->startOffset);
            JumbleExpr(jstate, wc->endOffset);
        } break;
        case T_CommonTableExpr: {
            CommonTableExpr* cte = (CommonTableExpr*)node;

            /* we store the string name because RTE_CTE RTEs need it */
            APP_JUMB_STRING(cte->ctename);
            JumbleQuery(jstate, (Query*)cte->ctequery);
        } break;
        case T_SetOperationStmt: {
            SetOperationStmt* setop = (SetOperationStmt*)node;

            APP_JUMB(setop->op);
            APP_JUMB(setop->all);
            JumbleExpr(jstate, setop->larg);
            JumbleExpr(jstate, setop->rarg);
        } break;
        default:
            /* Only a warning, since we can stumble along anyway */
            elog(WARNING, "unrecognized node type: %d", (int)nodeTag(node));
            break;
    }
}

/*
 * Record location of constant within query string of query tree
 * that is currently being walked.
 */
static void RecordConstLocation(pgssJumbleState* jstate, int location)
{
    /* -1 indicates unknown or undefined location */
    if (location >= 0) {
        /* enlarge array if needed */
        if (jstate->clocations_count >= jstate->clocations_buf_size) {
            jstate->clocations_buf_size *= 2;
            jstate->clocations =
                (pgssLocationLen*)repalloc(jstate->clocations, jstate->clocations_buf_size * sizeof(pgssLocationLen));
        }
        jstate->clocations[jstate->clocations_count].location = location;
        /* initialize lengths to -1 to simplify fill_in_constant_lengths */
        jstate->clocations[jstate->clocations_count].length = -1;
        jstate->clocations_count++;
    }
}

/*
 * Generate a normalized version of the query string that will be used to
 * represent all similar queries.
 *
 * Note that the normalized representation may well vary depending on
 * just which "equivalent" query is used to create the hashtable entry.
 * We assume this is OK.
 *
 * *query_len_p contains the input string length, and is updated with
 * the result string length (which cannot be longer) on exit.
 *
 * Returns a palloc'd string, which is not necessarily null-terminated.
 */
static char* generate_normalized_query(pgssJumbleState* jstate, const char* query, int* query_len_p, int encoding)
{
    char* norm_query = NULL;
    int query_len = *query_len_p;
    int max_output_len;
    int i, len_to_wrt,    /* Length (in bytes) to write */
        quer_loc = 0,     /* Source query byte location */
        n_quer_loc = 0,   /* Normalized query byte location */
        last_off = 0,     /* Offset from start for previous tok */
        last_tok_len = 0; /* Length (in bytes) of that tok */

    /*
     * Get constants' lengths (core system only gives us locations).  Note
     * this also ensures the items are sorted by location.
     */
    fill_in_constant_lengths(jstate, query);

    /* Allocate result buffer, ensuring we limit result to allowed size */
    max_output_len = Min(query_len, pgss->query_size - 1);
    norm_query = (char*)palloc(max_output_len);

    for (i = 0; i < jstate->clocations_count; i++) {
        int off,     /* Offset from start for cur tok */
            tok_len; /* Length (in bytes) of that tok */

        off = jstate->clocations[i].location;
        tok_len = jstate->clocations[i].length;

        if (tok_len < 0)
            continue; /* ignore any duplicates */

        /* Copy next chunk, or as much as will fit */
        len_to_wrt = off - last_off;
        len_to_wrt -= last_tok_len;
        len_to_wrt = Min(len_to_wrt, max_output_len - n_quer_loc);

        Assert(len_to_wrt >= 0);
        memcpy(norm_query + n_quer_loc, query + quer_loc, len_to_wrt);
        n_quer_loc += len_to_wrt;

        if (n_quer_loc < max_output_len)
            norm_query[n_quer_loc++] = '?';

        quer_loc = off + tok_len;
        last_off = off;
        last_tok_len = tok_len;

        /* If we run out of space, might as well stop iterating */
        if (n_quer_loc >= max_output_len)
            break;
    }

    /*
     * We've copied up until the last ignorable constant.  Copy over the
     * remaining bytes of the original query string, or at least as much as
     * will fit.
     */
    len_to_wrt = query_len - quer_loc;
    len_to_wrt = Min(len_to_wrt, max_output_len - n_quer_loc);

    Assert(len_to_wrt >= 0);
    memcpy(norm_query + n_quer_loc, query + quer_loc, len_to_wrt);
    n_quer_loc += len_to_wrt;

    /*
     * If we ran out of space, we need to do an encoding-aware truncation,
     * just to make sure we don't have an incomplete character at the end.
     */
    if (n_quer_loc >= max_output_len)
        query_len = pg_encoding_mbcliplen(encoding, norm_query, n_quer_loc, pgss->query_size - 1);
    else
        query_len = n_quer_loc;

    *query_len_p = query_len;
    return norm_query;
}

/*
 * Given a valid SQL string and an array of constant-location records,
 * fill in the textual lengths of those constants.
 *
 * The constants may use any allowed constant syntax, such as float literals,
 * bit-strings, single-quoted strings and dollar-quoted strings.  This is
 * accomplished by using the public API for the core scanner.
 *
 * It is the caller's job to ensure that the string is a valid SQL statement
 * with constants at the indicated locations.  Since in practice the string
 * has already been parsed, and the locations that the caller provides will
 * have originated from within the authoritative parser, this should not be
 * a problem.
 *
 * Duplicate constant pointers are possible, and will have their lengths
 * marked as '-1', so that they are later ignored.	(Actually, we assume the
 * lengths were initialized as -1 to start with, and don't change them here.)
 *
 * N.B. There is an assumption that a '-' character at a Const location begins
 * a negative numeric constant.  This precludes there ever being another
 * reason for a constant to start with a '-'.
 */
static void fill_in_constant_lengths(pgssJumbleState* jstate, const char* query)
{
    pgssLocationLen* locs = NULL;
    core_yyscan_t yyscanner;
    core_yy_extra_type yyextra;
    core_YYSTYPE yylval;
    YYLTYPE yylloc;
    int last_loc = -1;
    int i;

    /*
     * Sort the records by location so that we can process them in order while
     * scanning the query text.
     */
    if (jstate->clocations_count > 1)
        qsort(jstate->clocations, jstate->clocations_count, sizeof(pgssLocationLen), comp_location);
    locs = jstate->clocations;

    /* initialize the flex scanner --- should match raw_parser() */
    yyscanner = scanner_init(query, &yyextra, &ScanKeywords, ScanKeywordTokens);

    /* Search for each constant, in sequence */
    for (i = 0; i < jstate->clocations_count; i++) {
        int loc = locs[i].location;
        int tok;

        Assert(loc >= 0);

        if (loc <= last_loc)
            continue; /* Duplicate constant, ignore */

        /* Lex tokens until we find the desired constant */
        for (;;) {
            tok = core_yylex(&yylval, &yylloc, yyscanner);

            /* We should not hit end-of-string, but if we do, behave sanely */
            if (tok == 0)
                break; /* out of inner for-loop */

            /*
             * We should find the token position exactly, but if we somehow
             * run past it, work with that.
             */
            if (yylloc >= loc) {
                if (query[loc] == '-') {
                    /*
                     * It's a negative value - this is the one and only case
                     * where we replace more than a single token.
                     *
                     * Do not compensate for the core system's special-case
                     * adjustment of location to that of the leading '-'
                     * operator in the event of a negative constant.  It is
                     * also useful for our purposes to start from the minus
                     * symbol.	In this way, queries like "select * from foo
                     * where bar = 1" and "select * from foo where bar = -2"
                     * will have identical normalized query strings.
                     */
                    tok = core_yylex(&yylval, &yylloc, yyscanner);
                    if (tok == 0)
                        break; /* out of inner for-loop */
                }

                /*
                 * We now rely on the assumption that flex has placed a zero
                 * byte after the text of the current token in scanbuf.
                 */
                locs[i].length = strlen(yyextra.scanbuf + loc);
                break; /* out of inner for-loop */
            }
        }

        /* If we hit end-of-string, give up, leaving remaining lengths -1 */
        if (tok == 0)
            break;

        last_loc = loc;
    }

    scanner_finish(yyscanner);
}

/*
 * comp_location: comparator for qsorting pgssLocationLen structs by location
 */
static int comp_location(const void* a, const void* b)
{
    int l = ((const pgssLocationLen*)a)->location;
    int r = ((const pgssLocationLen*)b)->location;

    if (l < r)
        return -1;
    else if (l > r)
        return +1;
    else
        return 0;
}
