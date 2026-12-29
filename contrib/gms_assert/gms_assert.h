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


#ifndef __GMS_ASSERT__
#define __GMS_ASSERT__

#include "postgres.h"

extern "C" Datum noop(PG_FUNCTION_ARGS);
extern "C" Datum enquote_literal(PG_FUNCTION_ARGS);
extern "C" Datum simple_sql_name(PG_FUNCTION_ARGS);
extern "C" Datum enquote_name(PG_FUNCTION_ARGS);
extern "C" Datum qualified_sql_name(PG_FUNCTION_ARGS);
extern "C" Datum schema_name(PG_FUNCTION_ARGS);
extern "C" Datum sql_object_name(PG_FUNCTION_ARGS);

#endif // __GMS_ASSERT__