/*
 * Copyright (c) 2026 Huawei Technologies Co.,Ltd.
 *
 * openGauss is licensed under Mulan PSL v2.
 * You can use this software according to the terms and conditions of the Mulan PSL v2.
 * You may obtain a copy of Mulan PSL v2 at:
 *
 *          http://license.coscl.org.cn/MulanPSL2
 *
 * THIS SOFTWARE IS PROVIDED ON AN "AS IS" BASIS, WITHOUT WARRANTIES OF ANY KIND,
 * EITHER EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO NON-INFRINGEMENT,
 * MERCHANTABILITY OR FIT FOR A PARTICULAR PURPOSE.
 */

#ifndef BM25_POSITION_BLOCK_H
#define BM25_POSITION_BLOCK_H

#include <array>
#include <cstddef>
#include <cstdint>
#include <utility>
#include <vector>

namespace bm25_position {

using std::size_t;
using std::uint8_t;
using std::uint16_t;
using std::uint32_t;
using std::uint64_t;

// The index generation identifies the heap and bucket. The key encodes only its physical root TID.
inline bool EncodeHeapRootKey(uint32_t block, uint16_t offset, uint64_t* key)
{
    if (key == nullptr || block == UINT32_MAX || offset == 0) {
        return false;
    }
    *key = (static_cast<uint64_t>(block) << 16) | offset;
    return true;
}

inline bool DecodeHeapRootKey(uint64_t key, uint32_t* block, uint16_t* offset)
{
    if (block == nullptr || offset == nullptr || (key >> 16) >= UINT32_MAX || (key & 0xffff) == 0) {
        return false;
    }
    *block = static_cast<uint32_t>(key >> 16);
    *offset = static_cast<uint16_t>(key);
    return true;
}

constexpr size_t BM25_POSITION_BLOCK_HEADER_SIZE = 56;
constexpr size_t BM25_POSITION_MAX_BLOCK_BYTES = 16 * 1024 * 1024;

struct PostingBlockBytes {
    PostingBlockBytes(const uint8_t* bytes, size_t length) : data(bytes), size(length) {}
    explicit PostingBlockBytes(const std::vector<uint8_t>& bytes) : data(bytes.data()), size(bytes.size()) {}

    const uint8_t* data;
    size_t size;
};

struct BlockPosting {
    uint64_t key;
    uint64_t documentLength;
    std::vector<uint64_t> positions;
    uint64_t frequency = 0;
};

inline uint64_t PostingFrequency(const BlockPosting& posting)
{
    return posting.frequency != 0 ? posting.frequency : posting.positions.size();
}

inline bool PostingHasExternalPositions(const BlockPosting& posting)
{
    return posting.positions.empty() && posting.frequency != 0;
}

struct PostingBlockHeader {
    uint32_t postingCount;
    uint32_t keyBytes;
    uint32_t statsBytes;
    uint32_t positionBytes;
    uint64_t firstKey;
    uint64_t lastKey;
    uint64_t maxTf;
    uint64_t minDocumentLength;
    bool externalPositions = false;
};

struct PostingBlockRowStats {
    uint64_t tf;
    uint64_t documentLength;
    uint32_t positionOffset;
    uint32_t positionBytes;
};

struct PostingBlockData {
    std::array<uint8_t, BM25_POSITION_BLOCK_HEADER_SIZE> header;
    std::vector<uint8_t> keys;
    std::vector<uint8_t> stats;
    std::vector<uint8_t> positions;
};

namespace block_detail {

constexpr uint32_t MAGIC = 0x4b423550;  // P5BK on disk
constexpr uint32_t VERSION = 1;
constexpr uint32_t EXTERNAL_POSITION_VERSION = 2;

inline bool IsHeapRootKey(uint64_t key)
{
    uint32_t block;
    uint16_t offset;
    return DecodeHeapRootKey(key, &block, &offset);
}

inline void WriteFixed(uint8_t* out, size_t size, uint64_t value)
{
    for (size_t i = 0; i < size; ++i) {
        out[i] = static_cast<uint8_t>(value);
        value >>= 8;
    }
}

inline uint64_t ReadFixed(const uint8_t* data, size_t size)
{
    uint64_t value = 0;
    for (size_t i = 0; i < size; ++i) {
        value |= static_cast<uint64_t>(data[i]) << (8 * i);
    }
    return value;
}

inline bool WriteVarint(uint64_t value, std::vector<uint8_t>* bytes, size_t limit)
{
    do {
        if (bytes->size() == limit) {
            return false;
        }
        const uint8_t low = static_cast<uint8_t>(value & 0x7f);
        value >>= 7;
        bytes->push_back(static_cast<uint8_t>(low | (value != 0 ? 0x80 : 0)));
    } while (value != 0);
    return true;
}

inline bool ReadVarint(PostingBlockBytes bytes, size_t* offset, uint64_t* out)
{
    uint64_t value = 0;
    for (unsigned shift = 0; shift <= 63 && *offset < bytes.size; shift += 7) {
        const uint8_t octet = bytes.data[(*offset)++];
        if (shift == 63 && octet > 1) {
            return false;
        }
        value |= static_cast<uint64_t>(octet & 0x7f) << shift;
        if ((octet & 0x80) == 0) {
            if (shift != 0 && octet == 0) {
                return false;
            }
            *out = value;
            return true;
        }
    }
    return false;
}

inline bool IsValidHeader(const PostingBlockHeader& h)
{
    const uint64_t bytes = static_cast<uint64_t>(h.keyBytes) + h.statsBytes + h.positionBytes;
    return bytes <= BM25_POSITION_MAX_BLOCK_BYTES - BM25_POSITION_BLOCK_HEADER_SIZE &&
        h.postingCount > 0 && h.postingCount <= h.keyBytes && h.postingCount <= h.statsBytes / 3 &&
        h.maxTf > 0 && (h.externalPositions ? h.positionBytes == 0 :
            h.postingCount <= h.positionBytes && h.maxTf <= h.positionBytes) &&
        h.minDocumentLength > 0 && IsHeapRootKey(h.firstKey) && IsHeapRootKey(h.lastKey) &&
        (h.postingCount == 1 ? h.firstKey == h.lastKey : h.firstKey < h.lastKey);
}

inline void EncodeHeader(const PostingBlockHeader& h, uint8_t* out)
{
    WriteFixed(out, 4, MAGIC);
    WriteFixed(out + 4, 4, h.externalPositions ? EXTERNAL_POSITION_VERSION : VERSION);
    WriteFixed(out + 8, 4, h.postingCount);
    WriteFixed(out + 12, 4, h.keyBytes);
    WriteFixed(out + 16, 4, h.statsBytes);
    WriteFixed(out + 20, 4, h.positionBytes);
    WriteFixed(out + 24, 8, h.firstKey);
    WriteFixed(out + 32, 8, h.lastKey);
    WriteFixed(out + 40, 8, h.maxTf);
    WriteFixed(out + 48, 8, h.minDocumentLength);
}

}  // namespace block_detail

/*
 * Version 1 stores a fixed little-endian header and three independent streams. Row keys and positions
 * are unsigned LEB128 deltas, with the first value absolute. Each stats entry stores the TF, document
 * length and byte size of the matching position slice as unsigned LEB128.
 * Version 2 retains TF/length and stores zero position bytes; an owning auxiliary index holds positions.
 * A block must use one representation throughout, so conversions cannot silently discard positions.
 */
inline bool EncodePostingBlock(const std::vector<BlockPosting>& postings, PostingBlockData* out)
{
    constexpr size_t budget = BM25_POSITION_MAX_BLOCK_BYTES - BM25_POSITION_BLOCK_HEADER_SIZE;
    if (out == nullptr || postings.empty() || postings.size() > budget / 4) {
        return false;
    }
    PostingBlockData data;
    PostingBlockHeader h = {};
    h.postingCount = static_cast<uint32_t>(postings.size());
    h.firstKey = postings.front().key;
    h.lastKey = postings.back().key;
    h.minDocumentLength = UINT64_MAX;
    h.externalPositions = PostingHasExternalPositions(postings.front());
    uint64_t prevKey = 0;
    for (const BlockPosting& p : postings) {
        const uint64_t tf = PostingFrequency(p);
        if (!block_detail::IsHeapRootKey(p.key) || p.key <= prevKey ||
            tf == 0 || tf > p.documentLength ||
            PostingHasExternalPositions(p) != h.externalPositions ||
            (!h.externalPositions && tf != p.positions.size()) ||
            !block_detail::WriteVarint(p.key - prevKey, &data.keys,
                budget - data.stats.size() - data.positions.size())) {
            return false;
        }
        prevKey = p.key;
        const size_t positionStart = data.positions.size();
        uint64_t prevPosition = 0;
        for (size_t i = 0; i < p.positions.size(); ++i) {
            const uint64_t position = p.positions[i];
            if ((i > 0 && position <= prevPosition) ||
                !block_detail::WriteVarint(position - prevPosition, &data.positions,
                    budget - data.keys.size() - data.stats.size())) {
                return false;
            }
            prevPosition = position;
        }
        const size_t statsLimit = budget - data.keys.size() - data.positions.size();
        if (!block_detail::WriteVarint(tf, &data.stats, statsLimit) ||
            !block_detail::WriteVarint(p.documentLength, &data.stats, statsLimit) ||
            !block_detail::WriteVarint(data.positions.size() - positionStart, &data.stats, statsLimit)) {
            return false;
        }
        if (h.maxTf < tf) {
            h.maxTf = tf;
        }
        if (h.minDocumentLength > p.documentLength) {
            h.minDocumentLength = p.documentLength;
        }
    }
    h.keyBytes = static_cast<uint32_t>(data.keys.size());
    h.statsBytes = static_cast<uint32_t>(data.stats.size());
    h.positionBytes = static_cast<uint32_t>(data.positions.size());
    block_detail::EncodeHeader(h, data.header.data());
    *out = std::move(data);
    return true;
}

inline bool DecodePostingBlockHeader(PostingBlockBytes bytes, PostingBlockHeader* out)
{
    if (out == nullptr || bytes.data == nullptr || bytes.size != BM25_POSITION_BLOCK_HEADER_SIZE ||
        block_detail::ReadFixed(bytes.data, 4) != block_detail::MAGIC) {
        return false;
    }
    const uint64_t version = block_detail::ReadFixed(bytes.data + 4, 4);
    if (version != block_detail::VERSION && version != block_detail::EXTERNAL_POSITION_VERSION) {
        return false;
    }
    const PostingBlockHeader h = {
        static_cast<uint32_t>(block_detail::ReadFixed(bytes.data + 8, 4)),
        static_cast<uint32_t>(block_detail::ReadFixed(bytes.data + 12, 4)),
        static_cast<uint32_t>(block_detail::ReadFixed(bytes.data + 16, 4)),
        static_cast<uint32_t>(block_detail::ReadFixed(bytes.data + 20, 4)),
        block_detail::ReadFixed(bytes.data + 24, 8),
        block_detail::ReadFixed(bytes.data + 32, 8),
        block_detail::ReadFixed(bytes.data + 40, 8),
        block_detail::ReadFixed(bytes.data + 48, 8),
        version == block_detail::EXTERNAL_POSITION_VERSION,
    };
    if (!block_detail::IsValidHeader(h)) {
        return false;
    }
    *out = h;
    return true;
}

inline bool DecodePostingBlockKeys(const PostingBlockHeader& h, PostingBlockBytes bytes,
    std::vector<uint64_t>* out)
{
    if (out == nullptr || bytes.data == nullptr || bytes.size != h.keyBytes || !block_detail::IsValidHeader(h)) {
        return false;
    }
    std::vector<uint64_t> keys;
    keys.reserve(h.postingCount);
    size_t offset = 0;
    uint64_t key = 0;
    for (uint32_t i = 0; i < h.postingCount; ++i) {
        uint64_t delta = 0;
        if (!block_detail::ReadVarint(bytes, &offset, &delta) || delta == 0 || delta > UINT64_MAX - key) {
            return false;
        }
        key += delta;
        if (!block_detail::IsHeapRootKey(key) || key > h.lastKey || (i == 0 && key != h.firstKey)) {
            return false;
        }
        keys.push_back(key);
    }
    if (key != h.lastKey || offset != bytes.size) {
        return false;
    }
    *out = std::move(keys);
    return true;
}

inline bool DecodePostingBlockStats(const PostingBlockHeader& h, PostingBlockBytes bytes,
    std::vector<PostingBlockRowStats>* out)
{
    if (out == nullptr || bytes.data == nullptr || bytes.size != h.statsBytes || !block_detail::IsValidHeader(h)) {
        return false;
    }
    std::vector<PostingBlockRowStats> stats;
    stats.reserve(h.postingCount);
    size_t offset = 0;
    uint32_t positions = 0;
    uint64_t maxTf = 0;
    uint64_t minDocumentLength = UINT64_MAX;
    for (uint32_t i = 0; i < h.postingCount; ++i) {
        PostingBlockRowStats row = {};
        uint64_t positionBytes = 0;
        if (!block_detail::ReadVarint(bytes, &offset, &row.tf) ||
            !block_detail::ReadVarint(bytes, &offset, &row.documentLength) ||
            !block_detail::ReadVarint(bytes, &offset, &positionBytes) ||
            row.tf == 0 || row.tf > row.documentLength ||
            (h.externalPositions ? positionBytes != 0 : positionBytes < row.tf) ||
            positionBytes > h.positionBytes - positions) {
            return false;
        }
        row.positionOffset = positions;
        row.positionBytes = static_cast<uint32_t>(positionBytes);
        positions += row.positionBytes;
        if (maxTf < row.tf) {
            maxTf = row.tf;
        }
        if (minDocumentLength > row.documentLength) {
            minDocumentLength = row.documentLength;
        }
        stats.push_back(row);
    }
    if (offset != bytes.size || positions != h.positionBytes ||
        maxTf != h.maxTf || minDocumentLength != h.minDocumentLength) {
        return false;
    }
    *out = std::move(stats);
    return true;
}

// This variant lets a cursor fetch only the referenced byte range on disk.
inline bool DecodePostingPositionSlice(PostingBlockBytes bytes, uint64_t tf, std::vector<uint64_t>* out)
{
    if (out == nullptr || bytes.data == nullptr || bytes.size > BM25_POSITION_MAX_BLOCK_BYTES ||
        tf == 0 || tf > bytes.size) {
        return false;
    }
    std::vector<uint64_t> positions;
    positions.reserve(static_cast<size_t>(tf));
    size_t offset = 0;
    uint64_t position = 0;
    for (uint64_t i = 0; i < tf; ++i) {
        uint64_t delta = 0;
        if (!block_detail::ReadVarint(bytes, &offset, &delta) || (i > 0 && delta == 0) ||
            delta > UINT64_MAX - position) {
            return false;
        }
        position += delta;
        positions.push_back(position);
    }
    if (offset != bytes.size) {
        return false;
    }
    *out = std::move(positions);
    return true;
}

inline bool DecodePostingPositions(PostingBlockBytes bytes, const PostingBlockRowStats& row,
    std::vector<uint64_t>* out)
{
    if (bytes.data == nullptr || row.positionOffset > bytes.size ||
        row.positionBytes > bytes.size - row.positionOffset) {
        return false;
    }
    return DecodePostingPositionSlice(PostingBlockBytes(bytes.data + row.positionOffset, row.positionBytes),
        row.tf, out);
}

/*
 * Run before publishing bounds from imported or rebuilt data. A reader that skips the payload
 * relies on the immutable directory generation and storage integrity checks, not just header syntax.
 */
inline bool ValidatePostingBlock(const PostingBlockData& data)
{
    PostingBlockHeader h;
    std::vector<uint64_t> keys;
    std::vector<PostingBlockRowStats> stats;
    if (!DecodePostingBlockHeader(PostingBlockBytes(data.header.data(), data.header.size()), &h) ||
        !DecodePostingBlockKeys(h, PostingBlockBytes(data.keys), &keys) ||
        !DecodePostingBlockStats(h, PostingBlockBytes(data.stats), &stats) ||
        data.positions.size() != h.positionBytes) {
        return false;
    }
    if (h.externalPositions) {
        return true;
    }
    for (const PostingBlockRowStats& row : stats) {
        std::vector<uint64_t> positions;
        if (!DecodePostingPositions(PostingBlockBytes(data.positions), row, &positions)) {
            return false;
        }
    }
    return true;
}

}  // namespace bm25_position

#endif  // BM25_POSITION_BLOCK_H
