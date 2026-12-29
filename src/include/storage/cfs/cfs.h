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

//
// Created by cfs on 2/10/22.
//

#ifndef OPENGAUSS_CFS_H
#define OPENGAUSS_CFS_H

#include <sys/mman.h>

#include "utils/atomic.h"
#include "storage/buf/block.h"
#include "storage/cfs/cfs_converter.h"
#include "storage/page_compression.h"
#include "storage/smgr/relfilenode.h"
#include "datatype/timestamp.h"

#define CFS_SEGMENT_PCA_MAGIC_SZ 8
#define CFS_SEGMENT_PCA_MAGIC "seg_comp"

/* The fragment bitmap keeps the existing 1 KB allocation granularity. */
constexpr uint16 CFS_FRAGMENT_BITMAP_CHUNK_SIZE = 1024;
constexpr size_t CFS_FRAGMENT_BITMAP_MAX_CHUNK_NUMBER =
    CFS_LOGIC_BLOCKS_PER_EXTENT * (BLCKSZ / CFS_FRAGMENT_BITMAP_CHUNK_SIZE);
constexpr size_t CFS_FRAGMENT_BITMAP_LENGTH = (CFS_FRAGMENT_BITMAP_MAX_CHUNK_NUMBER >> 3) + 1;

inline bool CfsCanUseFragmentChunks(uint16 chunkSize)
{
    return chunkSize >= CFS_FRAGMENT_BITMAP_CHUNK_SIZE;
}

struct CfsExtentAddress {
    uint32 checksum;
    volatile uint8 nchunks;          /* number of chunks for this block */
    volatile uint8 allocated_chunks; /* number of allocated chunks for this block */
    /* variable-length fields, 1 based chunk no array for this block, size of the array must be 2, 4 or 8 */
    uint16 chunknos[FLEXIBLE_ARRAY_MEMBER];  // valid value from 1
};

struct CfsCompressOption {
    uint16 chunk_size;                             /* size of each chunk, must be 1/2 1/4 or 1/8 of BLCKSZ */
    uint8 algorithm;                           /* compress algorithm, 1=pglz, 2=lz4 */
};

struct CfsExtentHeader {
    pg_atomic_uint32 nblocks;                      /* number of total blocks in this segment */
    pg_atomic_uint32 allocated_chunks;             /* number of total allocated chunks in data area */
    uint16 chunk_size;                             /* size of each chunk, must be 1/2 1/4 or 1/8 of BLCKSZ */
    uint8 algorithm : 7;                           /* compress algorithm, 1=pglz, 2=lz4 */
    uint8 recycleInOrder : 1;                      /* show if pca is recycled */
    uint8 recv;                                    /* for aligin */
    uint16 n_fragment_chunks;                      /* unused chunk count */
    /* Used only by fragment reuse for relations with chunk_size >= 1 KB. */
    uint8 allocated_chunk_usages[CFS_FRAGMENT_BITMAP_LENGTH];
    CfsExtentAddress cfsExtentAddress[FLEXIBLE_ARRAY_MEMBER];
};

static_assert(offsetof(CfsExtentHeader, cfsExtentAddress) +
                  CFS_LOGIC_BLOCKS_PER_EXTENT *
                      (offsetof(CfsExtentAddress, chunknos) +
                       sizeof(uint16) * BLCKSZ / MIN_COMPRESS_CHUNK_SIZE) <=
              BLCKSZ,
    "CFS extent addresses for the minimum chunk size must fit in one PCA page");

#if BLCKSZ == 8192
static_assert(CFS_EXTENT_SIZE == 128, "CFS extent size must remain compatible with openGauss 6.0");
static_assert(CFS_LOGIC_BLOCKS_PER_EXTENT == 127,
    "CFS logical blocks per extent must remain compatible with openGauss 6.0");
static_assert(CFS_FRAGMENT_BITMAP_LENGTH == 128,
    "CFS chunk allocation bitmap size must remain compatible with openGauss 6.0");
static_assert(offsetof(CfsExtentHeader, n_fragment_chunks) == 12,
    "CFS fragment chunk count offset must remain compatible with openGauss 6.0");
static_assert(offsetof(CfsExtentHeader, allocated_chunk_usages) == 14,
    "CFS chunk allocation bitmap offset must remain compatible with openGauss 6.0");
static_assert(offsetof(CfsExtentHeader, cfsExtentAddress) == 144,
    "CFS extent address offset must remain compatible with openGauss 6.0");
#endif

struct CfsExtInfo {
    RelFileNode rnode;
    ForkNumber forknum;
    BlockNumber extentNumber;
    uint32 assistFlag;
};

inline size_t SizeOfExtentAddress(uint16 chunkSize) {
    if (chunkSize == 0) {
        return -1;
    }
    return offsetof(CfsExtentAddress, chunknos) + sizeof(uint16) * BLCKSZ / chunkSize;
}

inline off_t OffsetOfPageCompressChunk(uint16 chunkSize, int chunkNo) {
    return chunkSize * (chunkNo - 1);
}

inline size_t SizeOfExtentAddressByChunks(uint8 nChunks) {
    return offsetof(CfsExtentAddress, chunknos) + sizeof(uint16) * nChunks;
}

inline CfsExtentAddress *GetExtentAddress(CfsExtentHeader *header, uint16 blockOffset) {
    auto chunkSize = header->chunk_size;
    auto headerOffset = offsetof(CfsExtentHeader, cfsExtentAddress);
    auto sizeOfExtentAddress = SizeOfExtentAddress(chunkSize);
    return (CfsExtentAddress *) (((char *) header) + headerOffset + blockOffset * sizeOfExtentAddress);
}

#endif // OPENGAUSS_CFS_H
