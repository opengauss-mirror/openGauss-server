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

/* src/backend/port/dynloader/darwin.h */
#ifndef DYNLOADER_DARWIN_H
#define DYNLOADER_DARWIN_H

#include "fmgr.h"

void* pg_dlopen(char* filename);
PGFunction pg_dlsym(void* handle, char* funcname);
void pg_dlclose(void* handle);
char* pg_dlerror(void);

#endif /* DYNLOADER_DARWIN_H */
