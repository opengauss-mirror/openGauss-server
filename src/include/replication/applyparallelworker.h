/*
 * Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
 *
 * Parallel application of streamed logical transactions.
 *
 * The leader owns the shared channel context until its worker has detached.
 */
#ifndef APPLY_PARALLEL_WORKER_H
#define APPLY_PARALLEL_WORKER_H

#include "lib/stringinfo.h"
#include "replication/worker_internal.h"
#include "storage/sharedfileset.h"

struct BufFile;
struct ParallelApplyMessage;
struct ParallelApplyShared {
    slock_t mutex;
    ParallelApplyMessage *head;
    ParallelApplyMessage *tail;
    Size queuedBytes;
    bool ready;
    bool finished;
    bool failed;
    bool fileReady;
    bool stopping;
    bool started;
    bool serializing;
    int pendingStreams;
    XLogRecPtr localCommitEnd;
    SharedFileSet fileset;
};

struct ParallelApplyWorkerInfo {
    MemoryContext channelContext;
    LogicalRepWorker *worker;
    uint16 generation;
    ParallelApplyShared *shared;
    TransactionId xid;
    BufFile *spillFile;
    bool ownsSpillTransaction;
    bool serialized;
    bool streamLocked;
};

extern bool ParallelApplyDispatch(StringInfo message);
extern void ParallelApplyMain();
extern void ParallelApplyShutdown();
extern void ParallelApplyProcessMessage(StringInfo message);
extern void ParallelApplyFinishCommit(XLogRecPtr remoteEnd, XLogRecPtr localEnd);
extern bool ParallelApplyCanStart();

#endif
