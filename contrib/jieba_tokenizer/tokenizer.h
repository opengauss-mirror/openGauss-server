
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
 *
 * Note: Provides interface for openGauss as tokenizer by using cppjieba api.
 *
 * tokenizer.h
 *
 * IDENTIFICATION
 *
 *        contrib/jieba_tokenizer/tokenizer.h
 *
 * -------------------------------------------------------------------------
 */
#ifndef TOKENIZER_H
#define TOKENIZER_H

#include <cstdint>

const uint32_t MAX_TOKEN_LEN = 100;

#ifdef __cplusplus
extern "C" {
#endif

typedef struct EmbeddingTokenInfo {
    uint32_t key;
    float value;
    char token[MAX_TOKEN_LEN];
} EmbeddingTokenInfo;

typedef struct {
    EmbeddingTokenInfo *tokens;
    size_t size;
} EmbeddingMap;

void* GetOrCreateTokenizer(const char* dictBasePath);
bool CreateTokenizer();
void DestroyTokenizer();
bool ConvertString2Embedding(const char* srcStr, EmbeddingMap *embeddingMap, bool isKeywordExtractor,
    bool cutForSearch = false, const char* dictBasePath = nullptr);

#ifdef __cplusplus
}
#endif

#endif /* TOKENIZER_H */
