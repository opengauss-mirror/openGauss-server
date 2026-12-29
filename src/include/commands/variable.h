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
 * variable.h
 *		Routines for handling specialized SET variables.
 *
 * Portions Copyright (c) 1996-2012, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 *
 * src/include/commands/variable.h
 */
#ifndef VARIABLE_H
#define VARIABLE_H

#include "utils/guc.h"

extern bool check_datestyle(char** newval, void** extra, GucSource source);
extern void assign_datestyle(const char* newval, void* extra);
extern bool check_timezone(char** newval, void** extra, GucSource source);
extern void assign_timezone(const char* newval, void* extra);
extern const char* show_timezone(void);
extern bool check_log_timezone(char** newval, void** extra, GucSource source);
extern void assign_log_timezone(const char* newval, void* extra);
extern const char* show_log_timezone(void);
extern bool check_transaction_read_only(bool* newval, void** extra, GucSource source);
extern bool check_default_transaction_read_only(bool* newval, void** extra, GucSource source);
extern bool check_XactIsoLevel(char** newval, void** extra, GucSource source);
extern void assign_XactIsoLevel(const char* newval, void* extra);
extern const char* show_XactIsoLevel(void);
extern bool check_transaction_deferrable(bool* newval, void** extra, GucSource source);
extern bool check_random_seed(double* newval, void** extra, GucSource source);
extern void assign_random_seed(double newval, void* extra);
extern const char* show_random_seed(void);
extern bool check_client_encoding(char** newval, void** extra, GucSource source);
extern bool check_charset_connection(char** newval, void** extra, GucSource source);
extern const char* show_charset_connection(void);
extern const char* show_collation_connection(void);
extern bool check_collation_connection(char** newval, void** extra, GucSource source);
extern bool check_security_path(char** newval, void** extra, GucSource source);
extern void assign_client_encoding(const char* newval, void* extra);
extern void assign_charset_connection(const char* newval, void* extra);
extern void assign_collation_connection(const char* newval, void* extra);
extern bool check_mix_replication_param(bool* newval, void** extra, GucSource source);
extern bool check_session_authorization(char** newval, void** extra, GucSource source);
extern void assign_session_authorization(const char* newval, void* extra);
extern bool check_role(char** newval, void** extra, GucSource source);
extern void assign_role(const char* newval, void* extra);
extern const char* show_role(void);

#endif /* VARIABLE_H */
