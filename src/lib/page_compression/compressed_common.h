/* -------------------------------------------------------------------------
 *
 * compressed_common.h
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
 *
 * -------------------------------------------------------------------------
 */
#ifndef OPENGAUSS_SERVER_COMPRESS_COMPRESSED_COMMON_H
#define OPENGAUSS_SERVER_COMPRESS_COMPRESSED_COMMON_H

#include "utils/atomic.h"



struct RewindCompressInfo {
    bool compressed = false;    /* compressed table or not */
    uint32 oldBlockNumber = 0;
    uint32 newBlockNumber = 0;
};

#define COPY_REWIND_COMPRESS_INFO(entry, infoPointer, oldBlock, newBlock)    \
    (entry)->rewindCompressInfo.oldBlockNumber = 0;                          \
    (entry)->rewindCompressInfo.newBlockNumber = 0;                          \
    (entry)->rewindCompressInfo.compressed = false;                          \
    if ((infoPointer) != NULL && (infoPointer)->compressed) {                \
        (entry)->rewindCompressInfo.oldBlockNumber = (oldBlock);             \
        (entry)->rewindCompressInfo.newBlockNumber = (newBlock);             \
        (entry)->rewindCompressInfo.compressed = true;                       \
    }

#endif  // OPENGAUSS_SERVER_COMPRESS_COMPRESSED_COMMON_H
