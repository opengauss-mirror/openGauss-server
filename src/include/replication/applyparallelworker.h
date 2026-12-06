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
