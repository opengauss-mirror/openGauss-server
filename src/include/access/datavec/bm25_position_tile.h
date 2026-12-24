/*
 * Copyright (c) 2026 Huawei Technologies Co., Ltd.
 * openGauss is licensed under Mulan PSL v2.
 * http://license.coscl.org.cn/MulanPSL2
 */

#ifndef BM25_POSITION_TILE_H
#define BM25_POSITION_TILE_H

#include "access/datavec/bm25_position_directory.h"

namespace bm25_position {

constexpr uint32_t POSITION_TILE_RANGE_PAGES = 32;
constexpr size_t POSITION_TILE_COUNT = 32;
constexpr size_t POSITION_TILE_BYTES = 1024 - 16;
constexpr size_t POSITION_TILE_MAX_POSTINGS = 128;
constexpr size_t POSITION_TILE_DIRECTORY_BYTES = 8 + (4 + directory_detail::SLOTTED_REF_BYTES) * POSITION_TILE_COUNT;

struct TileRange {
    uint32_t range;
    DirectoryRef tile;
};

// In insertion order, newest first. A range can have at most one writable tile.
using TileRanges = std::vector<TileRange>;

inline uint32_t TileRangeForKey(RowKey key)
{
    uint32_t block;
    uint16_t offset;
    return DecodeHeapRootKey(key, &block, &offset) ? block / POSITION_TILE_RANGE_PAGES : UINT32_MAX;
}

namespace tile_detail {

constexpr uint32_t DIRECTORY_TAG = 0x314d3550;  // P5M1
constexpr size_t RANGE_BYTES = 4 + directory_detail::SLOTTED_REF_BYTES;

inline bool ValidRange(const TileRanges& ranges, size_t n)
{
    const TileRange& range = ranges[n];
    if (range.range > (UINT32_MAX - 1) / POSITION_TILE_RANGE_PAGES ||
        !range.tile.IsValid() || range.tile.slot == 0 || range.tile.bytes != POSITION_TILE_BYTES) {
        return false;
    }
    for (size_t i = 0; i < n; ++i) {
        const auto& earlier = ranges[i];
        if (earlier.range == range.range ||
            (earlier.tile.firstBlock == range.tile.firstBlock && earlier.tile.slot == range.tile.slot)) {
            return false;
        }
    }
    return true;
}

inline bool ReadTileHeader(PostingBlockBytes bytes, PostingBlockHeader& header)
{
    if (bytes.size != POSITION_TILE_BYTES ||
        !DecodePostingBlockHeader(PostingBlockBytes(bytes.data, BM25_POSITION_BLOCK_HEADER_SIZE), &header) ||
        header.postingCount > POSITION_TILE_MAX_POSTINGS ||
        TileRangeForKey(header.firstKey) != TileRangeForKey(header.lastKey)) {
        return false;
    }
    const uint64_t used = BM25_POSITION_BLOCK_HEADER_SIZE + static_cast<uint64_t>(header.keyBytes) +
        header.statsBytes + header.positionBytes;
    return used <= bytes.size && std::all_of(bytes.data + used, bytes.data + bytes.size,
        [](uint8_t value) { return value == 0; });
}

}  // namespace tile_detail

inline bool IsTileRangeDirectory(PostingBlockBytes bytes)
{
    return bytes.size == POSITION_TILE_DIRECTORY_BYTES && bytes.data != nullptr &&
        block_detail::ReadFixed(bytes.data, 4) == tile_detail::DIRECTORY_TAG;
}

inline bool EncodeTileRanges(const TileRanges& ranges, std::vector<uint8_t>& bytes)
{
    if (ranges.size() > POSITION_TILE_COUNT) {
        return false;
    }
    directory_detail::Writer writer;
    writer.Fixed(4, tile_detail::DIRECTORY_TAG);
    writer.Fixed(4, ranges.size());
    for (size_t i = 0; i < ranges.size(); ++i) {
        if (!tile_detail::ValidRange(ranges, i)) {
            return false;
        }
        writer.Fixed(4, ranges[i].range);
        writer.Ref(ranges[i].tile, true);
    }
    writer.Zero((POSITION_TILE_COUNT - ranges.size()) * tile_detail::RANGE_BYTES);
    return writer.Finish(bytes);
}

inline bool DecodeTileRanges(PostingBlockBytes bytes, TileRanges& out)
{
    if (!IsTileRangeDirectory(bytes)) {
        return false;
    }
    directory_detail::Reader reader(bytes);
    reader.Number();
    const uint32_t count = reader.Number();
    if (count > POSITION_TILE_COUNT) {
        return false;
    }
    TileRanges ranges(count);
    for (size_t i = 0; i < count; ++i) {
        ranges[i].range = reader.Number();
        if (!reader.Ref(ranges[i].tile, true) || !tile_detail::ValidRange(ranges, i)) {
            return false;
        }
    }
    if (!reader.Zero((POSITION_TILE_COUNT - count) * tile_detail::RANGE_BYTES) || !reader.Done()) {
        return false;
    }
    out.swap(ranges);
    return true;
}

inline bool EncodePositionTile(const std::vector<BlockPosting>& postings, std::vector<uint8_t>& out)
{
    if (postings.empty() || postings.size() > POSITION_TILE_MAX_POSTINGS ||
        TileRangeForKey(postings.front().key) != TileRangeForKey(postings.back().key)) {
        return false;
    }
    // Each position takes at least one byte. Avoid encoding an oversized input.
    size_t remaining = POSITION_TILE_BYTES - BM25_POSITION_BLOCK_HEADER_SIZE;
    for (const auto& posting : postings) {
        if (posting.positions.size() > remaining) {
            return false;
        }
        remaining -= posting.positions.size();
    }
    PostingBlockData data;
    if (!EncodePostingBlock(postings, &data)) {
        return false;
    }
    const size_t used = data.header.size() + data.keys.size() + data.stats.size() + data.positions.size();
    if (used > POSITION_TILE_BYTES) {
        return false;
    }
    out.assign(POSITION_TILE_BYTES, 0);
    auto dest = std::copy(data.header.begin(), data.header.end(), out.begin());
    dest = std::copy(data.keys.begin(), data.keys.end(), dest);
    dest = std::copy(data.stats.begin(), data.stats.end(), dest);
    std::copy(data.positions.begin(), data.positions.end(), dest);
    return true;
}

inline bool TilePostingData(PostingBlockBytes bytes, PostingBlockData& out, PostingBlockHeader& header)
{
    PostingBlockHeader decoded;
    if (!tile_detail::ReadTileHeader(bytes, decoded)) {
        return false;
    }
    const auto* keys = bytes.data + BM25_POSITION_BLOCK_HEADER_SIZE;
    const auto* stats = keys + decoded.keyBytes;
    const auto* positions = stats + decoded.statsBytes;
    PostingBlockData data;
    std::copy(bytes.data, keys, data.header.begin());
    data.keys.assign(keys, stats);
    data.stats.assign(stats, positions);
    data.positions.assign(positions, positions + decoded.positionBytes);
    out = std::move(data);
    header = decoded;
    return true;
}

inline bool DecodePositionTile(PostingBlockBytes bytes, std::vector<BlockPosting>& out)
{
    PostingBlockHeader header;
    PostingBlockData data;
    std::vector<uint64_t> keys;
    std::vector<PostingBlockRowStats> stats;
    if (!TilePostingData(bytes, data, header) || !DecodePostingBlockKeys(header, PostingBlockBytes(data.keys), &keys) ||
        !DecodePostingBlockStats(header, PostingBlockBytes(data.stats), &stats)) {
        return false;
    }
    std::vector<BlockPosting> postings;
    postings.reserve(keys.size());
    for (size_t i = 0; i < keys.size(); ++i) {
        BlockPosting posting{keys[i], stats[i].documentLength, {}};
        if (header.externalPositions) {
            posting.frequency = stats[i].tf;
        } else if (!DecodePostingPositions(PostingBlockBytes(data.positions), stats[i], &posting.positions)) {
            return false;
        }
        postings.push_back(std::move(posting));
    }
    out.swap(postings);
    return true;
}

}  // namespace bm25_position

#endif  // BM25_POSITION_TILE_H
