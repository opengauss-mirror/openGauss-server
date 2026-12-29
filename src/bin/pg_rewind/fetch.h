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

/* -------------------------------------------------------------------------
 *
 * fetch.h
 *	  Fetching data from a local or remote data directory.
 *
 * This file includes the prototypes for functions used to copy files from
 * one data directory to another. The source to copy from can be a local
 * directory (copy method), or a remote openGauss server (libpq fetch
 * method).
 *
 * Copyright (c) 2013-2015, PostgreSQL Global Development Group
 *
 * -------------------------------------------------------------------------
 */
#ifndef FETCH_H
#define FETCH_H

#include "c.h"

#include "access/xlogdefs.h"
#include "libpq/libpq-fe.h"
#include "filemap.h"

#define NAMEDATALEN 64

/* save the source slot_name */
extern char source_slot_name[NAMEDATALEN];
extern PGconn* conn;

/*
 * Common interface. Calls the copy or libpq method depending on global
 * config options.
 */
extern BuildErrorCode fetchSourceFileList();
extern char* fetchFile(char* filename, size_t* filesize);
extern BuildErrorCode executeFileMap(filemap_t* map, FILE *file);
extern BuildErrorCode libpqConnect(const char* connstr);
extern bool checkDummyStandbyConnection(void);
extern void libpqDisconnect(void);
extern BuildErrorCode libpqGetParameters(void);
extern XLogRecPtr libpqGetCurrentXlogInsertLocation(void);

typedef void (*process_file_callback_t)(const char* path, file_type_t type, size_t size, const char* link_target,
    const RewindCompressInfo* rewindCompressInfo);

extern BuildErrorCode traverse_datadir(const char* datadir, process_file_callback_t callback);

extern BuildErrorCode backupFileMap(filemap_t* map);

extern bool checkDummyStandbyConnection(void);

#endif /* FETCH_H */

