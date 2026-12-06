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

/*
 * psql - the openGauss interactive terminal
 *
 * Copyright (c) 2000-2012, PostgreSQL Global Development Group
 *
 * src/bin/psql/copy.h
 */
#ifndef COPY_H
#define COPY_H

#include "libpq/libpq-fe.h"

typedef struct CopyInArgs {
    const char* query;
    PGconn* conn;         /* connection to backend */
    pthread_t	thread;
    pthread_mutex_t *stream_mutex;
    bool	result;
} CopyInArgs;

/* handler for \copy */
bool do_copy(const char* args);

/* lower level processors for copy in/out streams */

bool handleCopyOut(PGconn* conn, FILE* copystream);
bool handleCopyIn(PGconn* conn, FILE* copystream, bool isbinary);
bool ParallelCopyIn(const CopyInArgs* copyarg, const char** errMsg);

#endif

