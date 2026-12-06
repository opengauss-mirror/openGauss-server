/*-------------------------------------------------------------------------
 *
 * json.h: - prototypes of json output functions.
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
 * Copyright (c) 2018-2019, Postgres Professional
 *
 *-------------------------------------------------------------------------
 */

#ifndef PROBACKUP_JSON_H
#define PROBACKUP_JSON_H

#include "postgres_fe.h"
#include "libpq/pqexpbuffer.h"

/*
 * Json document tokens.
 */
typedef enum
{
	JT_BEGIN_ARRAY,
	JT_END_ARRAY,
	JT_BEGIN_OBJECT,
	JT_END_OBJECT
} JsonToken;

extern void json_add(PQExpBuffer buf, JsonToken type, int32 *level);
extern void json_add_key(PQExpBuffer buf, const char *name, int32 level);
extern void json_add_value(PQExpBuffer buf, const char *name, const char *value,
						   int32 level, bool escaped);

#endif   /* PROBACKUP_JSON_H */
