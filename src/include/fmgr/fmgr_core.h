/* -------------------------------------------------------------------------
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
 * Portions Copyright (c) 2002-2007, PostgreSQL Global Development Group
 *
 * fmgr_core.h
 * core definition of fmgr
 *
 * src/include/fmgr/fmgr_core.h
 *
 * -------------------------------------------------------------------------
 */

#ifndef FMGRCORE_H
#define FMGRCORE_H

#if defined(FRONTEND_PARSER)
#include "postgres_fe.h"
#else
#include "postgres.h"
#endif // FRONTEND_PARSER
#include "lib/stringinfo.h"

/* We don't want to include primnodes.h here, so make a stub reference */
typedef struct Node* fmNodePtr;
class ScalarVector;

/* Likewise, avoid including stringinfo.h here */
typedef struct StringInfoData* fmStringInfo;

struct FunctionCallInfoData;

struct Cursor_Data;

typedef Datum (*UDFArgsFuncType)(FunctionCallInfoData* fcinfo, int idx, Datum val);

/*
 * All functions that can be called directly by fmgr must have this signature.
 * (Other functions can be called by using a handler that does have this
 * signature.)
 */

typedef struct FunctionCallInfoData* FunctionCallInfo;

#ifndef FRONTEND_PARSER
typedef Datum (*PGFunction)(FunctionCallInfo fcinfo);
#endif /* !FRONTEND_PARSER */

#endif /* FMGRCORE_H */
