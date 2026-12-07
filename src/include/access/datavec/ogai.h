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
 * -------------------------------------------------------------------------
 *
 * ogai.h
 *
 * IDENTIFICATION
 *        src/include/access/datavec/ogai.h
 *
 * -------------------------------------------------------------------------
 */

#ifndef OGAI_H
#define OGAI_H

#include "postgres.h"
#include "fmgr.h"
#include "utils/builtins.h"
#include "access/datavec/vector.h"

Datum ogai_embedding(PG_FUNCTION_ARGS);
Datum ogai_generate(PG_FUNCTION_ARGS);
Datum ogai_rerank(PG_FUNCTION_ARGS);
Datum ogai_chunk(PG_FUNCTION_ARGS);
Datum load_onnx_model(PG_FUNCTION_ARGS);
Datum unload_onnx_model(PG_FUNCTION_ARGS);
Datum ogai_notify(PG_FUNCTION_ARGS);
Datum ogai_encrypt_api_key(PG_FUNCTION_ARGS);
Datum ogai_decrypt_api_key(PG_FUNCTION_ARGS);
#endif // OGAI_H
