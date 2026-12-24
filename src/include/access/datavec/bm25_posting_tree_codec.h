/*
 * Copyright (c) 2026 Huawei Technologies Co., Ltd.
 * openGauss is licensed under Mulan PSL v2.
 * http://license.coscl.org.cn/MulanPSL2
 */
#ifndef BM25_POSTING_TREE_CODEC_H
#define BM25_POSTING_TREE_CODEC_H

#include <limits>
#include "access/datavec/bm25_position_directory.h"

namespace bm25_position {

constexpr size_t POSTING_TREE_SMALL_BYTES = 1008;
constexpr size_t POSTING_TREE_LARGE_BYTES = 7904;
constexpr size_t POSTING_TREE_DELTA_BYTES = 1008;
constexpr size_t POSTING_TREE_HEADER_BYTES = 64;
constexpr size_t POSTING_TREE_MAX_BLOCK_POSTINGS = 128;

struct PostingTreeChild {
    RowKey highKey;
    DirectoryRef node;
};

// Fences are exclusive; UINT64_MAX is the rightmost fence. A leaf contains
// immutable, nonoverlapping block descriptors and a separate bounded delta.
// Delta ranges may overlap base ranges. They are distinct cursor segments.
struct PostingTreeNode {
    uint16_t level = 0;
    uint64_t generation = 1;
    RowKey highKey = UINT64_MAX;
    DirectoryRef right;
    std::vector<BlockDirectoryEntry> blocks;
    std::vector<BlockPosting> delta;
    std::vector<PostingTreeChild> children;
};

enum class PostingTreeDeltaResult { Added, Duplicate, Full, Invalid };

namespace posting_tree_detail {
constexpr uint32_t TAG = 0x314e3550; // P5N1
constexpr uint16_t VERSION = 1;
constexpr size_t CHILD_BYTES = 8 + directory_detail::SLOTTED_REF_BYTES;
constexpr size_t CHECKSUM_OFFSET = 48;

inline bool Capacity(size_t bytes)
{
    return bytes == POSTING_TREE_SMALL_BYTES || bytes == POSTING_TREE_LARGE_BYTES;
}

inline bool NodeRef(const DirectoryRef& ref)
{
    return ref.IsValid() && !ref.Empty() && Capacity(ref.bytes);
}

inline bool Fence(RowKey key)
{
    return key == UINT64_MAX || block_detail::IsHeapRootKey(key);
}

inline uint32_t Checksum(const uint8_t* bytes, size_t used)
{
    uint32_t checksum = 2166136261u;
    for (size_t i = 0; i < used; ++i) {
        const uint8_t octet = i >= CHECKSUM_OFFSET && i < CHECKSUM_OFFSET + 4 ? 0 : bytes[i];
        checksum = (checksum ^ octet) * 16777619u;
    }
    return checksum;
}

inline bool SamePosting(const BlockPosting& a, const BlockPosting& b)
{
    return a.key == b.key && a.documentLength == b.documentLength &&
        PostingFrequency(a) == PostingFrequency(b) &&
        PostingHasExternalPositions(a) == PostingHasExternalPositions(b) && a.positions == b.positions;
}

inline bool EncodeDelta(const std::vector<BlockPosting>& rows, std::vector<uint8_t>& bytes)
{
    if (rows.empty()) {
        bytes.clear();
        return true;
    }
    // Each position needs at least one byte. Reject obviously oversized input
    // before invoking the general (16 MiB) block encoder.
    size_t minimum = BM25_POSITION_BLOCK_HEADER_SIZE;
    for (const auto& row : rows) {
        if (row.positions.size() > POSTING_TREE_DELTA_BYTES - minimum) {
            return false;
        }
        minimum += row.positions.size();
    }
    PostingBlockData data;
    if (!EncodePostingBlock(rows, &data)) {
        return false;
    }
    const size_t used = data.header.size() + data.keys.size() + data.stats.size() + data.positions.size();
    if (used > POSTING_TREE_DELTA_BYTES) {
        return false;
    }
    std::vector<uint8_t> encoded;
    encoded.reserve(used);
    encoded.insert(encoded.end(), data.header.begin(), data.header.end());
    encoded.insert(encoded.end(), data.keys.begin(), data.keys.end());
    encoded.insert(encoded.end(), data.stats.begin(), data.stats.end());
    encoded.insert(encoded.end(), data.positions.begin(), data.positions.end());
    bytes.swap(encoded);
    return true;
}

inline bool DecodeDelta(PostingBlockBytes bytes, std::vector<BlockPosting>& rows)
{
    if (bytes.size == 0) {
        rows.clear();
        return true;
    }
    PostingBlockHeader header;
    if (bytes.size < BM25_POSITION_BLOCK_HEADER_SIZE || bytes.size > POSTING_TREE_DELTA_BYTES ||
        !DecodePostingBlockHeader(PostingBlockBytes(bytes.data, BM25_POSITION_BLOCK_HEADER_SIZE), &header) ||
        BM25_POSITION_BLOCK_HEADER_SIZE + static_cast<uint64_t>(header.keyBytes) +
            header.statsBytes + header.positionBytes != bytes.size) {
        return false;
    }
    const auto* keys = bytes.data + BM25_POSITION_BLOCK_HEADER_SIZE;
    const auto* stats = keys + header.keyBytes;
    const auto* positions = stats + header.statsBytes;
    std::vector<RowKey> decodedKeys;
    std::vector<PostingBlockRowStats> decodedStats;
    if (!DecodePostingBlockKeys(header, PostingBlockBytes(keys, header.keyBytes), &decodedKeys) ||
        !DecodePostingBlockStats(header, PostingBlockBytes(stats, header.statsBytes), &decodedStats)) {
        return false;
    }
    std::vector<BlockPosting> result;
    result.reserve(decodedKeys.size());
    for (size_t i = 0; i < decodedKeys.size(); ++i) {
        BlockPosting row{decodedKeys[i], decodedStats[i].documentLength, {}};
        if (header.externalPositions) {
            row.frequency = decodedStats[i].tf;
        } else if (!DecodePostingPositions(PostingBlockBytes(positions, header.positionBytes), decodedStats[i],
            &row.positions)) {
            return false;
        }
        result.push_back(std::move(row));
    }
    rows.swap(result);
    return true;
}

inline bool Contents(const PostingTreeNode& node)
{
    if (node.generation == 0 || node.level > 32 || !Fence(node.highKey) ||
        !node.right.IsValid() || (!node.right.Empty() && !NodeRef(node.right))) {
        return false;
    }
    if (node.level != 0) {
        if (!node.blocks.empty() || !node.delta.empty() || node.children.empty()) {
            return false;
        }
        RowKey previous = 0;
        for (const auto& child : node.children) {
            if (!Fence(child.highKey) || child.highKey <= previous || child.highKey > node.highKey ||
                !NodeRef(child.node)) {
                return false;
            }
            previous = child.highKey;
        }
        return previous == node.highKey;
    }
    if (!node.children.empty()) {
        return false;
    }
    RowKey previous = 0;
    bool hasPositionMode = false;
    bool externalPositions = false;
    for (const auto& entry : node.blocks) {
        if (entry.header.firstKey <= previous || entry.header.lastKey >= node.highKey ||
            entry.header.postingCount > POSTING_TREE_MAX_BLOCK_POSTINGS ||
            (hasPositionMode && entry.header.externalPositions != externalPositions)) {
            return false;
        }
        hasPositionMode = true;
        externalPositions = entry.header.externalPositions;
        previous = entry.header.lastKey;
    }
    previous = 0;
    for (const auto& row : node.delta) {
        if (row.key <= previous || row.key >= node.highKey ||
            (hasPositionMode && PostingHasExternalPositions(row) != externalPositions)) {
            return false;
        }
        hasPositionMode = true;
        externalPositions = PostingHasExternalPositions(row);
        previous = row.key;
    }
    return true;
}
} // namespace posting_tree_detail

inline bool IsPostingTreeNode(PostingBlockBytes bytes)
{
    return bytes.data != nullptr && bytes.size >= 4 &&
        block_detail::ReadFixed(bytes.data, 4) == posting_tree_detail::TAG;
}

// Output is fixed-size so VarBlock can update the existing item. Serialization
// leaves immutable base payloads untouched; Generic WAL sees bounded byte deltas.
inline bool EncodePostingTreeNode(const PostingTreeNode& node, size_t capacity, std::vector<uint8_t>& out)
{
    using namespace posting_tree_detail;
    if (!Capacity(capacity) || !Contents(node) || node.children.size() > UINT16_MAX) {
        return false;
    }
    std::vector<uint8_t> base;
    std::vector<uint8_t> delta;
    if ((!node.blocks.empty() && !EncodeTermSegment(node.blocks, base)) || !EncodeDelta(node.delta, delta)) {
        return false;
    }
    const size_t used = POSTING_TREE_HEADER_BYTES + base.size() + delta.size() +
        node.children.size() * CHILD_BYTES;
    if (used > capacity) {
        return false;
    }
    std::vector<uint8_t> bytes(capacity, 0);
    block_detail::WriteFixed(bytes.data(), 4, TAG);
    block_detail::WriteFixed(bytes.data() + 4, 2, VERSION);
    block_detail::WriteFixed(bytes.data() + 6, 2, node.level);
    block_detail::WriteFixed(bytes.data() + 8, 8, node.generation);
    block_detail::WriteFixed(bytes.data() + 16, 8, node.highKey);
    block_detail::WriteFixed(bytes.data() + 24, 4, node.right.firstBlock);
    block_detail::WriteFixed(bytes.data() + 28, 4, node.right.bytes);
    block_detail::WriteFixed(bytes.data() + 32, 2, node.right.slot);
    block_detail::WriteFixed(bytes.data() + 36, 2, base.size());
    block_detail::WriteFixed(bytes.data() + 38, 2, delta.size());
    block_detail::WriteFixed(bytes.data() + 40, 2, node.children.size());
    block_detail::WriteFixed(bytes.data() + 42, 2, capacity);
    block_detail::WriteFixed(bytes.data() + 44, 4, used);
    auto dest = std::copy(base.begin(), base.end(), bytes.begin() + POSTING_TREE_HEADER_BYTES);
    dest = std::copy(delta.begin(), delta.end(), dest);
    size_t offset = static_cast<size_t>(dest - bytes.begin());
    for (const auto& child : node.children) {
        block_detail::WriteFixed(bytes.data() + offset, 8, child.highKey);
        block_detail::WriteFixed(bytes.data() + offset + 8, 4, child.node.firstBlock);
        block_detail::WriteFixed(bytes.data() + offset + 12, 4, child.node.bytes);
        block_detail::WriteFixed(bytes.data() + offset + 16, 2, child.node.slot);
        offset += CHILD_BYTES;
    }
    block_detail::WriteFixed(bytes.data() + CHECKSUM_OFFSET, 4, Checksum(bytes.data(), used));
    out.swap(bytes);
    return true;
}

inline bool DecodePostingTreeNode(PostingBlockBytes bytes, PostingTreeNode& out)
{
    using namespace posting_tree_detail;
    if (!IsPostingTreeNode(bytes) || !Capacity(bytes.size) ||
        block_detail::ReadFixed(bytes.data + 4, 2) != VERSION ||
        block_detail::ReadFixed(bytes.data + 42, 2) != bytes.size ||
        block_detail::ReadFixed(bytes.data + 34, 2) != 0 ||
        !std::all_of(bytes.data + 52, bytes.data + POSTING_TREE_HEADER_BYTES,
            [](uint8_t value) { return value == 0; })) {
        return false;
    }
    const size_t baseBytes = static_cast<size_t>(block_detail::ReadFixed(bytes.data + 36, 2));
    const size_t deltaBytes = static_cast<size_t>(block_detail::ReadFixed(bytes.data + 38, 2));
    const size_t children = static_cast<size_t>(block_detail::ReadFixed(bytes.data + 40, 2));
    const size_t used = static_cast<size_t>(block_detail::ReadFixed(bytes.data + 44, 4));
    if (used > bytes.size || used != POSTING_TREE_HEADER_BYTES + baseBytes + deltaBytes + children * CHILD_BYTES ||
        Checksum(bytes.data, used) != block_detail::ReadFixed(bytes.data + CHECKSUM_OFFSET, 4) ||
        !std::all_of(bytes.data + used, bytes.data + bytes.size, [](uint8_t value) { return value == 0; })) {
        return false;
    }
    PostingTreeNode node;
    node.level = static_cast<uint16_t>(block_detail::ReadFixed(bytes.data + 6, 2));
    node.generation = block_detail::ReadFixed(bytes.data + 8, 8);
    node.highKey = block_detail::ReadFixed(bytes.data + 16, 8);
    node.right.firstBlock = static_cast<uint32_t>(block_detail::ReadFixed(bytes.data + 24, 4));
    node.right.bytes = static_cast<uint32_t>(block_detail::ReadFixed(bytes.data + 28, 4));
    node.right.slot = static_cast<uint16_t>(block_detail::ReadFixed(bytes.data + 32, 2));
    const uint8_t* base = bytes.data + POSTING_TREE_HEADER_BYTES;
    if ((baseBytes != 0 && !DecodeTermSegment(PostingBlockBytes(base, baseBytes), node.blocks)) ||
        !DecodeDelta(PostingBlockBytes(base + baseBytes, deltaBytes), node.delta)) {
        return false;
    }
    size_t offset = POSTING_TREE_HEADER_BYTES + baseBytes + deltaBytes;
    node.children.reserve(children);
    for (size_t i = 0; i < children; ++i) {
        PostingTreeChild child;
        child.highKey = block_detail::ReadFixed(bytes.data + offset, 8);
        child.node.firstBlock = static_cast<uint32_t>(block_detail::ReadFixed(bytes.data + offset + 8, 4));
        child.node.bytes = static_cast<uint32_t>(block_detail::ReadFixed(bytes.data + offset + 12, 4));
        child.node.slot = static_cast<uint16_t>(block_detail::ReadFixed(bytes.data + offset + 16, 2));
        node.children.push_back(child);
        offset += CHILD_BYTES;
    }
    if (!Contents(node)) {
        return false;
    }
    out = std::move(node);
    return true;
}

inline size_t FindPostingTreeChild(const PostingTreeNode& node, RowKey key)
{
    const auto it = std::upper_bound(node.children.begin(), node.children.end(), key,
        [](RowKey value, const PostingTreeChild& child) { return value < child.highKey; });
    return static_cast<size_t>(it - node.children.begin());
}

// The backend checks base duplicates and resolves immutable payload ownership.
// A full/invalid attempt leaves the caller's node byte-for-byte unchanged.
inline PostingTreeDeltaResult AppendPostingTreeDelta(PostingTreeNode& node, const BlockPosting& row, size_t capacity)
{
    if (!posting_tree_detail::Capacity(capacity) || node.level != 0 ||
        !posting_tree_detail::Contents(node) || node.generation == UINT64_MAX ||
        !block_detail::IsHeapRootKey(row.key) || row.key >= node.highKey || PostingFrequency(row) == 0 ||
        PostingFrequency(row) > row.documentLength ||
        (!PostingHasExternalPositions(row) && PostingFrequency(row) != row.positions.size()) ||
        (!node.blocks.empty() && node.blocks.front().header.externalPositions != PostingHasExternalPositions(row)) ||
        (!node.delta.empty() && PostingHasExternalPositions(node.delta.front()) != PostingHasExternalPositions(row))) {
        return PostingTreeDeltaResult::Invalid;
    }
    const auto found = std::lower_bound(node.delta.begin(), node.delta.end(), row.key,
        [](const BlockPosting& posting, RowKey key) { return posting.key < key; });
    if (found != node.delta.end() && found->key == row.key) {
        return posting_tree_detail::SamePosting(*found, row) ?
            PostingTreeDeltaResult::Duplicate : PostingTreeDeltaResult::Invalid;
    }
    PostingTreeNode next = node;
    next.delta.insert(next.delta.begin() + (found - node.delta.begin()), row);
    ++next.generation;
    std::vector<uint8_t> encoded;
    if (!EncodePostingTreeNode(next, capacity, encoded)) {
        // Distinguish malformed records from capacity pressure.
        PostingBlockData checked;
        return EncodePostingBlock({row}, &checked) ? PostingTreeDeltaResult::Full : PostingTreeDeltaResult::Invalid;
    }
    node = std::move(next);
    return PostingTreeDeltaResult::Added;
}

} // namespace bm25_position
#endif // BM25_POSTING_TREE_CODEC_H
