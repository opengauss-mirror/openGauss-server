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
 * src/port/pthread-win32.h
 */
#ifndef __PTHREAD_H
#define __PTHREAD_H
#if defined(WIN32) && !defined(_MINGW32)
typedef ULONG pthread_key_t;
typedef CRITICAL_SECTION* pthread_mutex_t;
typedef int pthread_once_t;

DWORD pthread_self(void);

void pthread_setspecific(pthread_key_t, void*);
void* pthread_getspecific(pthread_key_t);

int pthread_mutex_init(pthread_mutex_t*, void* attr);
int pthread_mutex_lock(pthread_mutex_t*);

/* blocking */
int pthread_mutex_unlock(pthread_mutex_t*);

#endif
#endif
