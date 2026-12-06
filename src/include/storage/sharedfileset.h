/*-------------------------------------------------------------------------
 *
 * sharedfileset.h
 *    Shared temporary file management.
 *
 * Copyright (c) 2026 Huawei Technologies Co., Ltd.
 * openGauss-server is licensed under Mulan PSL v2.
 * You can use this software according to the terms and conditions of the Mulan PSL v2.
 * You may obtain a copy of Mulan PSL v2 at:
 *          http://license.coscl.org.cn/MulanPSL2
 * THIS SOFTWARE IS PROVIDED ON AN "AS IS" BASIS, WITHOUT WARRANTIES OF ANY KIND,
 * EITHER EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO NON-INFRINGEMENT,
 * MERCHANTABILITY OR FIT FOR A PARTICULAR PURPOSE.
 * See the Mulan PSL v2 for more details.
 * Portions Copyright (c) 1996-2018, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 *
 * src/include/storage/sharedfilespace.h
 *
 * -------------------------------------------------------------------------
 */

#ifndef SHAREDFILESET_H
#define SHAREDFILESET_H

#include "storage/smgr/fd.h"
#include "storage/spin.h"
#include "gs_thread.h"

/*
 * A set of temporary files that can be shared by multiple backends.
 */
typedef struct SharedFileSet {
    ThreadId creator_pid;  /* PID of the creating process */
    uint32 number;      /* per-PID identifier */
    slock_t mutex;      /* mutex protecting the reference count */
    int refcnt;         /* number of attached backends */
    int ntablespaces;   /* number of tablespaces to use */
    Oid tablespaces[8]; /* OIDs of tablespaces to use. Assumes that
                         * it's rare that there more than temp
                         * tablespaces. */
} SharedFileSet;

extern void SharedFileSetInit(SharedFileSet *fileset);
extern void SharedFileSetAttach(SharedFileSet *fileset);
extern File SharedFileSetCreate(SharedFileSet *fileset, const char *name);
extern File SharedFileSetOpen(SharedFileSet *fileset, const char *name);
extern File SharedFileSetOpenForWrite(SharedFileSet *fileset, const char *name);
extern bool SharedFileSetDelete(SharedFileSet *fileset, const char *name, bool errorOnFailure);
extern void SharedFileSetDeleteAll(const SharedFileSet *fileset);

#endif
