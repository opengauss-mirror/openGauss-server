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
 * copydir.h
 *	  Copy a directory.
 *
 * Portions Copyright (c) 1996-2012, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 *
 * src/include/storage/copydir.h
 *
 * -------------------------------------------------------------------------
 */
#ifndef COPYDIR_H
#define COPYDIR_H

extern bool copydir(char* fromdir, char* todir, bool recurse, int elevel);
extern void copy_file(char* fromfile, char* tofile);
extern void copy_file_internal(char* fromfile, char* tofile, bool trunc_file);

extern void fsync_fname(const char* fname, bool isdir);
extern int durable_rename(const char* oldfile, const char* newfile, int elevel);
extern int durable_link_or_rename(const char* oldfile, const char* newfile, int elevel);

#endif /* COPYDIR_H */
