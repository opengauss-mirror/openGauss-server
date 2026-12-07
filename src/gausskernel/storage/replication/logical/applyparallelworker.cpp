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
 * 
 * Copyright (c) 2023, PostgreSQL Global Development Group
 *
 * Parallel apply transport for openGauss logical replication.
 */
#include "postgres.h"
#include "knl/knl_variable.h"
#include "miscadmin.h"
#include "access/xact.h"
#include "libpq/pqformat.h"
#include "replication/logicalproto.h"
#include "storage/buf/buffile.h"
#include "storage/latch.h"
#include "storage/ipc.h"
#include "libpq/pqsignal.h"
#include "utils/memutils.h"
#include "utils/timestamp.h"
#include "replication/applyparallelworker.h"

static const long APPLY_QUEUE_SEND_RETRY_MS = 1000L;
static const int APPLY_QUEUE_SEND_TIMEOUT_MS = 10000;
static const int APPLY_IDLE_POOL_DIVISOR = 2;
static const int APPLY_SHUTDOWN_WARN_MS = 5000;
static const Size APPLY_QUEUE_BYTES = 16 * 1024 * 1024;
static const char *APPLY_FILE_NAME = "parallel_changes";

struct ParallelApplyMessage {
    ParallelApplyMessage *next;
    int len;
    char data[FLEXIBLE_ARRAY_MEMBER];
};

/* Session locks expose cross-worker dependencies to the deadlock detector. */
static void ParallelApplyLock(TransactionId xid, bool stream, LOCKMODE mode, bool acquire)
{
    LOCKTAG tag;
    tag.locktag_field1 = u_sess->proc_cxt.MyDatabaseId;
    tag.locktag_field2 = t_thrd.applyworker_cxt.curWorker->subid;
    tag.locktag_field3 = (uint32)(xid >> (sizeof(uint32) * BITS_PER_BYTE));
    tag.locktag_field4 = (uint32)xid;
    tag.locktag_field5 = stream ? 1 : 0;
    tag.locktag_type = LOCKTAG_LOGICAL_APPLY;
    tag.locktag_lockmethodid = DEFAULT_LOCKMETHOD;
    if (acquire)
        (void)LockAcquire(&tag, mode, true, false);
    else
        (void)LockRelease(&tag, mode, true);
}

static void ParallelApplyStreamLock(ParallelApplyWorkerInfo *info, bool acquire)
{
    if (info->streamLocked != acquire) {
        ParallelApplyLock(info->xid, true, AccessExclusiveLock, acquire);
        info->streamLocked = acquire;
    }
}

static void ParallelApplyWakeup(ParallelApplyWorkerInfo *info)
{
    LWLockAcquire(LogicalRepWorkerLock, LW_SHARED);
    if (info->worker->generation == info->generation && info->worker->proc != NULL)
        SetLatch(&info->worker->proc->procLatch);
    LWLockRelease(LogicalRepWorkerLock);
}

static bool ParallelApplyAlive(ParallelApplyWorkerInfo *info)
{
    bool alive;
    LWLockAcquire(LogicalRepWorkerLock, LW_SHARED);
    alive = info->worker->generation == info->generation &&
        info->worker->parallelShared == info->shared && info->worker->workerLaunchTime != 0;
    LWLockRelease(LogicalRepWorkerLock);
    return alive;
}

static void ParallelApplyCheck(ParallelApplyWorkerInfo *info)
{
    bool failed;
    SpinLockAcquire(&info->shared->mutex);
    failed = info->shared->failed;
    SpinLockRelease(&info->shared->mutex);
    if (failed || !ParallelApplyAlive(info))
        ereport(ERROR, (errcode(ERRCODE_CONNECTION_FAILURE),
            errmsg("parallel apply worker for transaction %lu exited unexpectedly", info->xid)));
}

static void ParallelApplyInterrupts()
{
    if (t_thrd.worker_sig_flags.got_SIGTERM)
        ereport(FATAL, (errcode(ERRCODE_ADMIN_SHUTDOWN),
            errmsg("terminating parallel apply worker due to administrator command")));
    CHECK_FOR_INTERRUPTS();
}

static void ParallelApplyPause(long timeoutMs = 10L)
{
    ParallelApplyInterrupts();
    int rc = WaitLatch(&t_thrd.proc->procLatch, WL_LATCH_SET | WL_TIMEOUT | WL_POSTMASTER_DEATH, timeoutMs);
    ResetLatch(&t_thrd.proc->procLatch);
    if (rc & WL_POSTMASTER_DEATH) {
        proc_exit(1);
    }
}

static ParallelApplyWorkerInfo *ParallelApplyFind(TransactionId xid)
{
    ListCell *cell;
    foreach (cell, t_thrd.applyworker_cxt.parallelApplyWorkers) {
        ParallelApplyWorkerInfo *info = (ParallelApplyWorkerInfo *)lfirst(cell);
        if (info->xid == xid)
            return info;
    }
    return NULL;
}

static void ParallelApplyStopWorker(ParallelApplyWorkerInfo *info, bool *warned);

/* Covers ERROR and process exit before the worker is recorded in the pool. */
static void ParallelApplyCleanupLaunch(int code, Datum arg)
{
    ParallelApplyWorkerInfo *info = (ParallelApplyWorkerInfo *)DatumGetPointer(arg);
    if (info->worker != NULL) {
        bool warned = false;
        ParallelApplyStopWorker(info, &warned);
    } else if (info->channelContext != NULL) {
        MemoryContextDelete(info->channelContext);
    }
}

static ParallelApplyWorkerInfo *ParallelApplyAllocate(TransactionId xid)
{
    ListCell *cell;
    ParallelApplyWorkerInfo *info = NULL;
    foreach (cell, t_thrd.applyworker_cxt.parallelApplyWorkers) {
        ParallelApplyWorkerInfo *candidate = (ParallelApplyWorkerInfo *)lfirst(cell);
        if (!TransactionIdIsValid(candidate->xid)) {
            ParallelApplyCheck(candidate);
            info = candidate;
            break;
        }
    }
    if (info == NULL) {
        if (list_length(t_thrd.applyworker_cxt.parallelApplyWorkers) >=
            u_sess->attr.attr_storage.max_parallel_apply_workers_per_subscription)
            return NULL;
        MemoryContext old = MemoryContextSwitchTo(t_thrd.applyworker_cxt.applyContext);
        info = (ParallelApplyWorkerInfo *)palloc0(sizeof(ParallelApplyWorkerInfo));
        PG_ENSURE_ERROR_CLEANUP(ParallelApplyCleanupLaunch, PointerGetDatum(info));
        {
            /* An empty queue can accept a single message larger than its backlog limit. */
            info->channelContext = AllocSetContextCreate(g_instance.instance_context, "ParallelApplyChannel",
                ALLOCSET_DEFAULT_SIZES, SHARED_CONTEXT, MaxAllocHugeSize);
            info->shared = (ParallelApplyShared *)MemoryContextAllocZero(info->channelContext,
                sizeof(ParallelApplyShared));
            SpinLockInit(&info->shared->mutex);
            logicalrep_worker_launch(t_thrd.applyworker_cxt.curWorker->dbid,
                t_thrd.applyworker_cxt.curWorker->subid, t_thrd.applyworker_cxt.mySubscription->name,
                t_thrd.applyworker_cxt.curWorker->userid, InvalidOid, info);
            if (info->worker != NULL) {
                t_thrd.applyworker_cxt.parallelApplyWorkers =
                    lappend(t_thrd.applyworker_cxt.parallelApplyWorkers, info);
            }
        }
        PG_END_ENSURE_ERROR_CLEANUP(ParallelApplyCleanupLaunch, PointerGetDatum(info));
        MemoryContextSwitchTo(old);
        if (info->worker == NULL) {
            MemoryContextDelete(info->channelContext);
            pfree(info);
            return NULL;
        }
        bool ready;
        do {
            ParallelApplyCheck(info);
            SpinLockAcquire(&info->shared->mutex);
            ready = info->shared->ready;
            SpinLockRelease(&info->shared->mutex);
            if (!ready) {
                ParallelApplyPause();
            }
        } while (!ready);
    }
    info->xid = xid;
    info->serialized = false;
    SpinLockAcquire(&info->shared->mutex);
    info->shared->finished = false;
    info->shared->started = false;
    info->shared->serializing = false;
    info->shared->pendingStreams = 0;
    info->shared->fileReady = false;
    info->shared->localCommitEnd = InvalidXLogRecPtr;
    SpinLockRelease(&info->shared->mutex);
    return info;
}

static bool ParallelApplyTrySend(ParallelApplyWorkerInfo *info, StringInfo message)
{
    Size size = offsetof(ParallelApplyMessage, data) + message->len;
    SpinLockAcquire(&info->shared->mutex);
    bool full = info->shared->queuedBytes != 0 && info->shared->queuedBytes + size > APPLY_QUEUE_BYTES;
    SpinLockRelease(&info->shared->mutex);
    if (full) {
        return false;
    }
    ParallelApplyMessage *item =
        (ParallelApplyMessage *)MemoryContextAllocExtended(info->channelContext, size, MCXT_ALLOC_HUGE);
    item->next = NULL;
    item->len = message->len;
    errno_t rc = memcpy_s(item->data, message->len, message->data, message->len);
    if (rc != EOK) {
        pfree(item);
        securec_check(rc, "", "");
    }
    SpinLockAcquire(&info->shared->mutex);
    if (info->shared->tail != NULL)
        info->shared->tail->next = item;
    else
        info->shared->head = item;
    info->shared->tail = item;
    info->shared->queuedBytes += size;
    SpinLockRelease(&info->shared->mutex);
    ParallelApplyWakeup(info);
    return true;
}

static void ParallelApplySend(ParallelApplyWorkerInfo *info, StringInfo message)
{
    ParallelApplyCheck(info);
    bool firstFile = !info->serialized;
    if (firstFile) {
        if (ParallelApplyTrySend(info, message)) {
            return;
        }

        /* Bound the wait by elapsed time even if the latch wakes repeatedly. */
        TimestampTz start = GetCurrentTimestamp();
        do {
            ParallelApplyPause(APPLY_QUEUE_SEND_RETRY_MS);
            ParallelApplyCheck(info);
            if (ParallelApplyTrySend(info, message)) {
                return;
            }
        } while (!TimestampDifferenceExceeds(start, GetCurrentTimestamp(), APPLY_QUEUE_SEND_TIMEOUT_MS));
        ParallelApplyStreamLock(info, true);
        SpinLockAcquire(&info->shared->mutex);
        info->shared->serializing = true;
        SpinLockRelease(&info->shared->mutex);
    }
    if (info->spillFile == NULL) {
        MemoryContext old = CurrentMemoryContext;
        info->ownsSpillTransaction = !IsTransactionState();
        if (info->ownsSpillTransaction) {
            StartTransactionCommand();
        }
        MemoryContextSwitchTo(t_thrd.applyworker_cxt.applyContext);
        if (firstFile) {
            SharedFileSetInit(&info->shared->fileset);
            info->spillFile = BufFileCreateShared(&info->shared->fileset, APPLY_FILE_NAME);
            info->serialized = true;
            ereport(DEBUG1, (errmsg("parallel apply transaction %lu switched to partial serialization", info->xid)));
        } else {
            info->spillFile = BufFileOpenSharedForWrite(&info->shared->fileset, APPLY_FILE_NAME);
            if (info->spillFile == NULL || BufFileSeekToEnd(info->spillFile) != 0)
                ereport(ERROR, (errcode_for_file_access(), errmsg("could not reopen parallel apply file: %m")));
        }
        MemoryContextSwitchTo(old);
    }
    if (BufFileWrite(info->spillFile, &message->len, sizeof(int)) != sizeof(int) ||
        BufFileWrite(info->spillFile, message->data, message->len) != (Size)message->len)
        ereport(ERROR, (errcode_for_file_access(), errmsg("could not serialize parallel apply message: %m")));

    /* Stream Stop ends the append; commit and abort arrive outside a segment. */
    if (message->data[0] == LOGICAL_REP_MSG_STREAM_STOP || t_thrd.applyworker_cxt.parallelApplyCurrent == NULL) {
        BufFileClose(info->spillFile);
        info->spillFile = NULL;
        if (info->ownsSpillTransaction) {
            CommitTransactionCommand();
            MemoryContextSwitchTo(t_thrd.applyworker_cxt.messageContext);
            info->ownsSpillTransaction = false;
        }
    }
}

static XLogRecPtr ParallelApplyWait(ParallelApplyWorkerInfo *info)
{
    if (info->serialized) {
        SpinLockAcquire(&info->shared->mutex);
        info->shared->fileReady = true;
        SpinLockRelease(&info->shared->mutex);
        ParallelApplyWakeup(info);
    }
    ParallelApplyStreamLock(info, false);
    bool finished;
    XLogRecPtr localEnd;
    do {
        ParallelApplyCheck(info);
        SpinLockAcquire(&info->shared->mutex);
        bool started = info->shared->started;
        finished = info->shared->finished;
        localEnd = info->shared->localCommitEnd;
        SpinLockRelease(&info->shared->mutex);
        if (finished) {
            continue;
        }
        if (started) {
            ParallelApplyLock(info->xid, false, AccessShareLock, true);
            ParallelApplyLock(info->xid, false, AccessShareLock, false);
        } else {
            ParallelApplyPause();
        }
    } while (!finished);

    /* Retain a small reusable pool, as in PostgreSQL parallel apply. */
    if (list_length(t_thrd.applyworker_cxt.parallelApplyWorkers) >
        u_sess->attr.attr_storage.max_parallel_apply_workers_per_subscription / APPLY_IDLE_POOL_DIVISOR) {
        bool warned = false;
        ParallelApplyStopWorker(info, &warned);
        t_thrd.applyworker_cxt.parallelApplyWorkers =
            list_delete_ptr(t_thrd.applyworker_cxt.parallelApplyWorkers, info);
        pfree(info);
    } else {
        if (info->serialized) {
            SharedFileSetDeleteAll(&info->shared->fileset);
        }
        info->xid = InvalidTransactionId;
    }
    return localEnd;
}

bool ParallelApplyDispatch(StringInfo message)
{
    if (AM_PARALLEL_APPLY_WORKER || AM_TABLESYNC_WORKER) {
        return false;
    }
    StringInfoData normalized = {message->data + message->cursor, message->len - message->cursor,
        message->len - message->cursor, 0};
    message = &normalized;
    StringInfoData input = *message;
    char action = pq_getmsgbyte(&input);
    ParallelApplyWorkerInfo *info =
        (ParallelApplyWorkerInfo *)t_thrd.applyworker_cxt.parallelApplyCurrent;
    if (info != NULL) {
        if (action == LOGICAL_REP_MSG_STREAM_STOP)
            ParallelApplyStreamLock(info, true);
        ParallelApplySend(info, message);
        if (action == LOGICAL_REP_MSG_STREAM_STOP)
            t_thrd.applyworker_cxt.parallelApplyCurrent = NULL;
        return true;
    }
    if (action == LOGICAL_REP_MSG_STREAM_START) {
        bool first;
        TransactionId xid = logicalrep_read_stream_start(&input, &first);
        info = ParallelApplyFind(xid);
        if (first && info == NULL && ParallelApplyCanStart())
            info = ParallelApplyAllocate(xid);
        if (info == NULL) {
            return false;
        }
        t_thrd.applyworker_cxt.parallelApplyCurrent = info;
        SpinLockAcquire(&info->shared->mutex);
        info->shared->pendingStreams++;
        SpinLockRelease(&info->shared->mutex);
        ParallelApplySend(info, message);
        if (!info->serialized)
            ParallelApplyStreamLock(info, false);
        return true;
    }
    if (action == LOGICAL_REP_MSG_STREAM_COMMIT) {
        LogicalRepCommitData commit;
        TransactionId xid = logicalrep_read_stream_commit(&input, &commit);
        info = ParallelApplyFind(xid);
        if (info == NULL) {
            return false;
        }
        ParallelApplySend(info, message);
        XLogRecPtr localEnd = ParallelApplyWait(info);
        ParallelApplyFinishCommit(commit.end_lsn, localEnd);
        return true;
    }
    if (action == LOGICAL_REP_MSG_STREAM_ABORT) {
        LogicalRepStreamAbortData abortData;
        logicalrep_read_stream_abort(&input, &abortData);
        info = ParallelApplyFind(abortData.xid);
        if (info == NULL) {
            return false;
        }
        if (abortData.xid != abortData.subxid) {
            /* Wake a worker waiting after Stream Stop before queuing the rollback. */
            ParallelApplyStreamLock(info, false);
            SpinLockAcquire(&info->shared->mutex);
            info->shared->pendingStreams++;
            SpinLockRelease(&info->shared->mutex);
            ParallelApplyStreamLock(info, true);
        }
        ParallelApplySend(info, message);
        if (abortData.xid == abortData.subxid)
            (void)ParallelApplyWait(info);
        return true;
    }
    return false;
}

static bool ParallelApplyTerminal(StringInfo message)
{
    StringInfoData input = *message;
    char action = pq_getmsgbyte(&input);
    if (action == LOGICAL_REP_MSG_STREAM_COMMIT) {
        return true;
    }
    if (action == LOGICAL_REP_MSG_STREAM_ABORT) {
        LogicalRepStreamAbortData data;
        logicalrep_read_stream_abort(&input, &data);
        return data.xid == data.subxid;
    }
    return false;
}

static void ParallelApplyExit(int code, Datum arg)
{
    ParallelApplyShared *shared = t_thrd.applyworker_cxt.curWorker->parallelShared;
    if (shared != NULL) {
        SpinLockAcquire(&shared->mutex);
        shared->failed = true;
        SpinLockRelease(&shared->mutex);
    }
}

void ParallelApplyMain()
{
    ParallelApplyShared *shared = t_thrd.applyworker_cxt.curWorker->parallelShared;
    on_shmem_exit(ParallelApplyExit, (Datum)0);
    t_thrd.applyworker_cxt.messageContext = AllocSetContextCreate(t_thrd.applyworker_cxt.applyContext,
        "ParallelApplyMessage", ALLOCSET_DEFAULT_SIZES);
    SpinLockAcquire(&shared->mutex);
    shared->ready = true;
    SpinLockRelease(&shared->mutex);
    BufFile *file = NULL;
    for (;;) {
        ParallelApplyInterrupts();
        MemoryContext old = MemoryContextSwitchTo(t_thrd.applyworker_cxt.messageContext);
        StringInfoData message;
        initStringInfo(&message);
        SpinLockAcquire(&shared->mutex);
        ParallelApplyMessage *item = shared->head;
        bool fileReady = shared->fileReady;
        bool stopping = shared->stopping;
        bool serializing = shared->serializing;
        if (item != NULL && !stopping) {
            shared->head = item->next;
            if (shared->head == NULL)
                shared->tail = NULL;
            shared->queuedBytes -= offsetof(ParallelApplyMessage, data) + item->len;
        }
        SpinLockRelease(&shared->mutex);
        if (stopping) {
            break;
        }
        if (item != NULL) {
            PG_TRY();
            {
                appendBinaryStringInfo(&message, item->data, item->len);
            }
            PG_CATCH();
            {
                pfree(item);
                PG_RE_THROW();
            }
            PG_END_TRY();
            pfree(item);
        } else if (fileReady) {
            if (file == NULL) {
                MemoryContext fileContext = MemoryContextSwitchTo(t_thrd.applyworker_cxt.applyContext);
                ResourceOwner owner = t_thrd.utils_cxt.CurrentResourceOwner;
                t_thrd.utils_cxt.CurrentResourceOwner = t_thrd.utils_cxt.TopTransactionResourceOwner;
                file = BufFileOpenShared(&shared->fileset, APPLY_FILE_NAME);
                t_thrd.utils_cxt.CurrentResourceOwner = owner;
                MemoryContextSwitchTo(fileContext);
            }
            if (file == NULL)
                ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED), errmsg("parallel apply file is missing")));
            int len;
            if (BufFileRead(file, &len, sizeof(len)) != sizeof(len) || len <= 0 || !AllocSizeIsValid(len))
                ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED), errmsg("invalid parallel apply record")));
            enlargeStringInfo(&message, len);
            if (BufFileRead(file, message.data, len) != (Size)len)
                ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED), errmsg("incomplete parallel apply record")));
            message.len = len;
        }
        if (message.len == 0) {
            MemoryContextSwitchTo(old);
            MemoryContextReset(t_thrd.applyworker_cxt.messageContext);
            if (serializing && !fileReady && TransactionIdIsValid(t_thrd.applyworker_cxt.streamXid)) {
                ParallelApplyLock(t_thrd.applyworker_cxt.streamXid, true, AccessShareLock, true);
                ParallelApplyLock(t_thrd.applyworker_cxt.streamXid, true, AccessShareLock, false);
            } else {
                ParallelApplyPause();
            }
            continue;
        }
        TransactionId remoteXid = t_thrd.applyworker_cxt.streamXid;
        if (message.data[0] == LOGICAL_REP_MSG_STREAM_START) {
            StringInfoData input = message;
            input.cursor = 1;
            bool first;
            remoteXid = logicalrep_read_stream_start(&input, &first);
            if (first) {
                ParallelApplyLock(remoteXid, false, AccessExclusiveLock, true);
                SpinLockAcquire(&shared->mutex);
                shared->started = true;
                SpinLockRelease(&shared->mutex);
            }
        }
        bool terminal = ParallelApplyTerminal(&message);
        bool streamStop = message.data[0] == LOGICAL_REP_MSG_STREAM_STOP ||
            (message.data[0] == LOGICAL_REP_MSG_STREAM_ABORT && !terminal);
        if (terminal && file != NULL) {
            BufFileClose(file);
            file = NULL;
        }
        ParallelApplyProcessMessage(&message);
        MemoryContextSwitchTo(old);
        MemoryContextReset(t_thrd.applyworker_cxt.messageContext);
        if (terminal) {
            SpinLockAcquire(&shared->mutex);
            shared->localCommitEnd = t_thrd.xlog_cxt.XactLastCommitEnd;
            shared->fileReady = false;
            shared->finished = true;
            SpinLockRelease(&shared->mutex);
            ParallelApplyLock(remoteXid, false, AccessExclusiveLock, false);
        } else if (streamStop) {
            SpinLockAcquire(&shared->mutex);
            shared->pendingStreams--;
            bool waitStream = shared->pendingStreams == 0 && !shared->fileReady;
            SpinLockRelease(&shared->mutex);
            if (waitStream) {
                ParallelApplyLock(remoteXid, true, AccessShareLock, true);
                ParallelApplyLock(remoteXid, true, AccessShareLock, false);
            }
        }
    }
    proc_exit(0);
}

static void ParallelApplyStopWorker(ParallelApplyWorkerInfo *info, bool *warned)
{
    ParallelApplyStreamLock(info, false);
    SpinLockAcquire(&info->shared->mutex);
    info->shared->stopping = true;
    SpinLockRelease(&info->shared->mutex);
    LWLockAcquire(LogicalRepWorkerLock, LW_EXCLUSIVE);
    ThreadId workerPid = 0;
    if (info->worker->generation == info->generation && info->worker->parallelShared == info->shared) {
        if (t_thrd.applylauncher_cxt.applyLauncherShm->startingWorker == info->worker) {
            logicalrep_cancel_starting_worker(info->worker);
        } else if (info->worker->proc != NULL) {
            workerPid = info->worker->proc->pid;
            (void)gs_signal_send(workerPid, SIGTERM);
        }
    }
    LWLockRelease(LogicalRepWorkerLock);
    /* Do not release a channel or its files while another thread can use it. */
    TimestampTz start = GetCurrentTimestamp();
    while (ParallelApplyAlive(info)) {
        if (!*warned && TimestampDifferenceExceeds(start, GetCurrentTimestamp(), APPLY_SHUTDOWN_WARN_MS)) {
            *warned = true;
            ereport(WARNING, (errmsg("still waiting for parallel apply worker %lu to exit after %d ms "
                "(subscription %u, transaction %lu)", workerPid, APPLY_SHUTDOWN_WARN_MS,
                t_thrd.applyworker_cxt.curWorker->subid, info->xid)));
        }
        pg_usleep(10000L);
    }
    if (info->serialized)
        SharedFileSetDeleteAll(&info->shared->fileset);
    MemoryContextDelete(info->channelContext);
}

void ParallelApplyShutdown()
{
    if (AM_PARALLEL_APPLY_WORKER) {
        return;
    }
    bool warned = false;
    ListCell *cell;
    foreach (cell, t_thrd.applyworker_cxt.parallelApplyWorkers) {
        ParallelApplyWorkerInfo *info = (ParallelApplyWorkerInfo *)lfirst(cell);
        ParallelApplyStopWorker(info, &warned);
        pfree(info);
    }
    list_free_ext(t_thrd.applyworker_cxt.parallelApplyWorkers);
    t_thrd.applyworker_cxt.parallelApplyCurrent = NULL;
}
