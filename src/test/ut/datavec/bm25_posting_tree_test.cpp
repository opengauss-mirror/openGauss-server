#include "access/datavec/bm25_posting_tree_codec.h"
#include "access/datavec/bm25_position_tile.h"

#include <cassert>
#include <map>
#include <numeric>
#include <random>

using namespace bm25_position;

namespace {
RowKey Key(uint32_t number)
{
    RowKey key = 0;
    assert(EncodeHeapRootKey(number / 100 + 1, static_cast<uint16_t>(number % 100 + 1), &key));
    return key;
}

BlockPosting Row(uint32_t number)
{
    BlockPosting row{Key(number), 400 + number % 43, {}};
    for (uint32_t i = 0; i <= number % 7; ++i) {
        row.positions.push_back(i * 5 + number % 3);
    }
    return row;
}

void SameRows(const std::vector<BlockPosting>& a, const std::vector<BlockPosting>& b)
{
    assert(a.size() == b.size());
    for (size_t i = 0; i < a.size(); ++i) {
        assert(posting_tree_detail::SamePosting(a[i], b[i]));
    }
}

BlockDirectoryEntry Entry(uint32_t block, const std::vector<BlockPosting>& rows)
{
    PostingBlockData data;
    PostingBlockHeader header;
    assert(EncodePostingBlock(rows, &data));
    assert(ValidatePostingBlock(data));
    assert(DecodePostingBlockHeader(PostingBlockBytes(data.header.data(), data.header.size()), &header));
    return {PositionAddress(block, 1), header, BuildBlockImpacts(rows)};
}

PostingTreeNode RoundTrip(const PostingTreeNode& node, size_t capacity)
{
    std::vector<uint8_t> bytes;
    assert(EncodePostingTreeNode(node, capacity, bytes));
    assert(bytes.size() == capacity && IsPostingTreeNode(PostingBlockBytes(bytes)));
    PostingTreeNode copy;
    assert(DecodePostingTreeNode(PostingBlockBytes(bytes), copy));
    assert(copy.level == node.level && copy.generation == node.generation && copy.highKey == node.highKey);
    assert(copy.right.firstBlock == node.right.firstBlock && copy.right.bytes == node.right.bytes &&
        copy.right.slot == node.right.slot);
    assert(copy.blocks.size() == node.blocks.size() && copy.children.size() == node.children.size());
    SameRows(copy.delta, node.delta);
    for (size_t i = 0; i < node.blocks.size(); ++i) {
        assert(copy.blocks[i].block == node.blocks[i].block);
        assert(copy.blocks[i].header.firstKey == node.blocks[i].header.firstKey);
        assert(copy.blocks[i].header.lastKey == node.blocks[i].header.lastKey);
        assert(copy.blocks[i].impacts.size() == node.blocks[i].impacts.size());
        for (size_t j = 0; j < node.blocks[i].impacts.size(); ++j) {
            assert(copy.blocks[i].impacts[j].tf == node.blocks[i].impacts[j].tf);
            assert(copy.blocks[i].impacts[j].documentLength == node.blocks[i].impacts[j].documentLength);
        }
    }
    for (size_t i = 0; i < node.children.size(); ++i) {
        assert(copy.children[i].highKey == node.children[i].highKey);
        assert(copy.children[i].node.firstBlock == node.children[i].node.firstBlock);
    }
    return copy;
}

void DeltaAndBounds()
{
    PostingTreeNode node;
    RoundTrip(node, POSTING_TREE_SMALL_BYTES);
    assert(AppendPostingTreeDelta(node, Row(80), POSTING_TREE_SMALL_BYTES) == PostingTreeDeltaResult::Added);
    assert(AppendPostingTreeDelta(node, Row(3), POSTING_TREE_SMALL_BYTES) == PostingTreeDeltaResult::Added);
    assert(AppendPostingTreeDelta(node, Row(23), POSTING_TREE_SMALL_BYTES) == PostingTreeDeltaResult::Added);
    assert(node.delta.front().key == Key(3) && node.delta.back().key == Key(80));
    const auto generation = node.generation;
    assert(AppendPostingTreeDelta(node, Row(23), POSTING_TREE_SMALL_BYTES) == PostingTreeDeltaResult::Duplicate);
    auto wrong = Row(23);
    ++wrong.documentLength;
    assert(AppendPostingTreeDelta(node, wrong, POSTING_TREE_SMALL_BYTES) == PostingTreeDeltaResult::Invalid);
    assert(node.generation == generation);
    RoundTrip(node, POSTING_TREE_SMALL_BYTES);

    // A descriptor and delta can overlap ranges: readers must keep them as
    // separate segments. Encoded descriptors retain exact paired frontiers.
    node.blocks.push_back(Entry(10, {Row(0), Row(4), Row(100)}));
    RoundTrip(node, POSTING_TREE_LARGE_BYTES);
    auto bounded = node;
    bounded.highKey = Key(80);
    std::vector<uint8_t> bytes;
    assert(!EncodePostingTreeNode(bounded, POSTING_TREE_LARGE_BYTES, bytes));

    // Space failure never mutates the live node or consumes a generation.
    PostingTreeNode full;
    for (uint32_t i = 0;; ++i) {
        const auto before = RoundTrip(full, POSTING_TREE_SMALL_BYTES);
        const auto result = AppendPostingTreeDelta(full, Row(i), POSTING_TREE_SMALL_BYTES);
        if (result == PostingTreeDeltaResult::Full) {
            assert(full.generation == before.generation);
            SameRows(full.delta, before.delta);
            break;
        }
        assert(result == PostingTreeDeltaResult::Added && i < 1000);
    }
    // The bounded delta is enforced even when a large leaf has spare bytes.
    PostingTreeNode large;
    for (uint32_t i = 0;; ++i) {
        const auto result = AppendPostingTreeDelta(large, Row(i), POSTING_TREE_LARGE_BYTES);
        if (result == PostingTreeDeltaResult::Full) {
            std::vector<uint8_t> encoded;
            assert(posting_tree_detail::EncodeDelta(large.delta, encoded));
            assert(encoded.size() <= POSTING_TREE_DELTA_BYTES);
            break;
        }
        assert(result == PostingTreeDeltaResult::Added && i < 1000);
    }
    auto invalid = Row(1);
    invalid.positions = {2, 2};
    assert(AppendPostingTreeDelta(large, invalid, POSTING_TREE_LARGE_BYTES) == PostingTreeDeltaResult::Invalid);
}

void RandomLateWritesAndSplit()
{
    std::vector<uint32_t> order(320);
    std::iota(order.begin(), order.end(), 0);
    std::mt19937 random(20261126);
    std::shuffle(order.begin(), order.end(), random);
    std::map<uint32_t, PostingBlockData> payloads;
    PostingTreeNode leaf;
    uint32_t nextPayload = 100;
    const auto flush = [&]() {
        if (leaf.delta.empty()) {
            return;
        }
        // Model the backend's bounded repack: merge just this leaf's blocks,
        // never another leaf's historical postings. All positions survive.
        std::map<RowKey, BlockPosting> merged;
        for (const auto& entry : leaf.blocks) {
            const auto& data = payloads.at(PositionAddressBlock(entry.block));
            PostingBlockHeader header;
            std::vector<RowKey> keys;
            std::vector<PostingBlockRowStats> stats;
            assert(DecodePostingBlockHeader(PostingBlockBytes(data.header.data(), data.header.size()), &header));
            assert(DecodePostingBlockKeys(header, PostingBlockBytes(data.keys), &keys));
            assert(DecodePostingBlockStats(header, PostingBlockBytes(data.stats), &stats));
            for (size_t i = 0; i < keys.size(); ++i) {
                BlockPosting row{keys[i], stats[i].documentLength, {}};
                assert(DecodePostingPositions(PostingBlockBytes(data.positions), stats[i], &row.positions));
                assert(merged.emplace(row.key, row).second);
            }
        }
        for (const auto& row : leaf.delta) {
            assert(merged.emplace(row.key, row).second);
        }
        leaf.blocks.clear();
        leaf.delta.clear();
        std::vector<BlockPosting> group;
        const auto store = [&]() {
            if (group.empty()) {
                return;
            }
            PostingBlockData data;
            assert(EncodePostingBlock(group, &data));
            payloads.emplace(nextPayload, data);
            leaf.blocks.push_back(Entry(nextPayload++, group));
            group.clear();
        };
        for (const auto& item : merged) {
            group.push_back(item.second);
            if (group.size() == 64) {
                store();
            }
        }
        store();
        RoundTrip(leaf, POSTING_TREE_LARGE_BYTES);
    };
    for (const auto number : order) {
        auto result = AppendPostingTreeDelta(leaf, Row(number), POSTING_TREE_LARGE_BYTES);
        if (result == PostingTreeDeltaResult::Full) {
            flush();
            result = AppendPostingTreeDelta(leaf, Row(number), POSTING_TREE_LARGE_BYTES);
        }
        assert(result == PostingTreeDeltaResult::Added);
    }
    flush();
    assert(leaf.blocks.size() == 5);

    // Backend split preserves existing immutable payload references. Fence is
    // the first key of the new right sibling, not the left's last stored key.
    PostingTreeNode left = leaf;
    PostingTreeNode right = leaf;
    const size_t middle = leaf.blocks.size() / 2;
    const RowKey boundary = leaf.blocks[middle].header.firstKey;
    left.blocks.erase(left.blocks.begin() + middle, left.blocks.end());
    right.blocks.erase(right.blocks.begin(), right.blocks.begin() + middle);
    left.highKey = boundary;
    left.right = {41, POSTING_TREE_LARGE_BYTES, 1};
    left = RoundTrip(left, POSTING_TREE_LARGE_BYTES);
    right = RoundTrip(right, POSTING_TREE_LARGE_BYTES);
    PostingTreeNode root;
    root.level = 1;
    root.children = {{boundary, {40, POSTING_TREE_LARGE_BYTES, 1}},
        {UINT64_MAX, {41, POSTING_TREE_LARGE_BYTES, 1}}};
    root = RoundTrip(root, POSTING_TREE_LARGE_BYTES);
    assert(FindPostingTreeChild(root, boundary - 1) == 0);
    assert(FindPostingTreeChild(root, boundary) == 1);
    assert(FindPostingTreeChild(root, UINT64_MAX) == root.children.size());
    for (const auto number : order) {
        const RowKey key = Key(number);
        const auto& selected = FindPostingTreeChild(root, key) == 0 ? left : right;
        const auto block = std::lower_bound(selected.blocks.begin(), selected.blocks.end(), key,
            [](const BlockDirectoryEntry& entry, RowKey target) { return entry.header.lastKey < target; });
        assert(block != selected.blocks.end() && block->header.firstKey <= key);
        const auto& data = payloads.at(PositionAddressBlock(block->block));
        std::vector<RowKey> keys;
        std::vector<PostingBlockRowStats> stats;
        assert(DecodePostingBlockKeys(block->header, PostingBlockBytes(data.keys), &keys));
        assert(DecodePostingBlockStats(block->header, PostingBlockBytes(data.stats), &stats));
        const size_t index = std::lower_bound(keys.begin(), keys.end(), key) - keys.begin();
        assert(index < keys.size() && keys[index] == key);
        BlockPosting actual{key, stats[index].documentLength, {}};
        assert(DecodePostingPositions(PostingBlockBytes(data.positions), stats[index], &actual.positions));
        assert(posting_tree_detail::SamePosting(actual, Row(number)));
    }
    // Late insertion returns to its persistent old range without another run.
    auto delayed = Row(12);
    assert(EncodeHeapRootKey(1, 500, &delayed.key));
    assert(delayed.key < left.highKey);
    assert(AppendPostingTreeDelta(left, delayed, POSTING_TREE_LARGE_BYTES) == PostingTreeDeltaResult::Added);
    RoundTrip(left, POSTING_TREE_LARGE_BYTES);
}

void LongPositionsAndCorruption()
{
    BlockPosting longRow{Key(7), 100000, {}};
    for (size_t i = 0; i < 12000; ++i) {
        longRow.positions.push_back(i * 7);
    }
    PostingTreeNode node;
    assert(AppendPostingTreeDelta(node, longRow, POSTING_TREE_LARGE_BYTES) == PostingTreeDeltaResult::Full);
    // Oversize postings remain legal immutable descriptors, with their full
    // TF/length and bounds, rather than truncating positions to fit the leaf.
    node.blocks = {Entry(88, {longRow})};
    RoundTrip(node, POSTING_TREE_SMALL_BYTES);
    assert(AppendPostingTreeDelta(node, Row(8), POSTING_TREE_SMALL_BYTES) == PostingTreeDeltaResult::Added);
    std::vector<uint8_t> original;
    assert(EncodePostingTreeNode(node, POSTING_TREE_SMALL_BYTES, original));
    PostingTreeNode decoded;
    for (size_t offset = 0; offset < original.size(); ++offset) {
        auto damaged = original;
        damaged[offset] ^= 1;
        assert(!DecodePostingTreeNode(PostingBlockBytes(damaged), decoded));
    }
    assert(!DecodePostingTreeNode(PostingBlockBytes(original.data(), 3), decoded));
    assert(!DecodePostingTreeNode(PostingBlockBytes(original.data(), original.size() - 1), decoded));
    assert(!DecodePostingTreeNode(PostingBlockBytes(nullptr, 0), decoded));
    // A valid outer checksum cannot legitimize invalid child fences.
    PostingTreeNode parent;
    parent.level = 1;
    parent.children = {{Key(9), {20, POSTING_TREE_SMALL_BYTES, 1}},
        {UINT64_MAX, {21, POSTING_TREE_SMALL_BYTES, 1}}};
    assert(EncodePostingTreeNode(parent, POSTING_TREE_SMALL_BYTES, original));
    block_detail::WriteFixed(original.data() + POSTING_TREE_HEADER_BYTES, 8, UINT64_MAX);
    block_detail::WriteFixed(original.data() + posting_tree_detail::CHECKSUM_OFFSET, 4,
        posting_tree_detail::Checksum(original.data(),
            static_cast<size_t>(block_detail::ReadFixed(original.data() + 44, 4))));
    assert(!DecodePostingTreeNode(PostingBlockBytes(original), decoded));
    parent.children[0].highKey = UINT64_MAX;
    assert(!EncodePostingTreeNode(parent, POSTING_TREE_SMALL_BYTES, original));
}

void ExternalDeltaAndDirectory()
{
    PostingTreeNode node;
    const BlockPosting a{Key(1), 90000, {}, 12000};
    const BlockPosting b{Key(9), 50, {}, 4};
    assert(AppendPostingTreeDelta(node, b, POSTING_TREE_SMALL_BYTES) == PostingTreeDeltaResult::Added);
    assert(AppendPostingTreeDelta(node, a, POSTING_TREE_SMALL_BYTES) == PostingTreeDeltaResult::Added);
    node = RoundTrip(node, POSTING_TREE_SMALL_BYTES);
    assert(node.delta[0].frequency == 12000 && node.delta[0].positions.empty());
    assert(AppendPostingTreeDelta(node, a, POSTING_TREE_SMALL_BYTES) == PostingTreeDeltaResult::Duplicate);
    auto conflict = a;
    --conflict.frequency;
    assert(AppendPostingTreeDelta(node, conflict, POSTING_TREE_SMALL_BYTES) == PostingTreeDeltaResult::Invalid);
    assert(AppendPostingTreeDelta(node, Row(7), POSTING_TREE_SMALL_BYTES) == PostingTreeDeltaResult::Invalid);
    node.blocks = {Entry(7, {a, b})};
    node = RoundTrip(node, POSTING_TREE_LARGE_BYTES);
    assert(node.blocks[0].header.externalPositions && node.blocks[0].header.positionBytes == 0);
    assert(node.blocks[0].impacts.size() == 2);
    assert(node.blocks[0].impacts.front().tf == 4 && node.blocks[0].impacts.back().tf == 12000);
    node.delta = {Row(6)};
    std::vector<uint8_t> bytes;
    assert(!EncodePostingTreeNode(node, POSTING_TREE_LARGE_BYTES, bytes));

    // Tile conversion and directory repacks retain explicit TF without fetching positions.
    assert(EncodePositionTile({a, b}, bytes));
    std::vector<BlockPosting> tile;
    assert(DecodePositionTile(PostingBlockBytes(bytes), tile));
    SameRows(tile, {a, b});
    PostingBlockData compacted;
    assert(EncodePostingBlock(tile, &compacted) && compacted.positions.empty());
    assert(ValidatePostingBlock(compacted));
}
} // namespace

int main()
{
    DeltaAndBounds();
    RandomLateWritesAndSplit();
    LongPositionsAndCorruption();
    ExternalDeltaAndDirectory();
}
