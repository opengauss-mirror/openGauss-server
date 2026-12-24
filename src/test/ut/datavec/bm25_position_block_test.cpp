/*
 * Copyright (c) 2026 Huawei Technologies Co.,Ltd.
 * SPDX-License-Identifier: MulanPSL-2.0
 */

#include "access/datavec/bm25_position_block.h"

#include <cassert>

using namespace bm25_position;

static uint64_t RootKey(uint32_t block, uint16_t offset)
{
    uint64_t key = 0;
    const bool encoded = EncodeHeapRootKey(block, offset, &key);
    assert(encoded);
    return key;
}

static PostingBlockBytes HeaderBytes(const PostingBlockData& block)
{
    return PostingBlockBytes(block.header.data(), block.header.size());
}

static void TestWireFormatAndIndependentRead()
{
    const uint64_t row1 = RootKey(0, 3);
    const uint64_t row2 = RootKey(1, 2);
    PostingBlockData block;
    assert(EncodePostingBlock({{row1, 5, {0, 3}}, {row2, 1, {130}}}, &block));
    const std::array<uint8_t, BM25_POSITION_BLOCK_HEADER_SIZE> expected = {
        'P', '5', 'B', 'K', 1, 0, 0, 0,  // magic and version
        2, 0, 0, 0, 4, 0, 0, 0, 6, 0, 0, 0, 4, 0, 0, 0,
        3, 0, 0, 0, 0, 0, 0, 0, 2, 0, 1, 0, 0, 0, 0, 0,
        2, 0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0,
    };
    assert(block.header == expected);
    assert(block.keys == std::vector<uint8_t>({3, 0xff, 0xff, 0x03}));
    assert(block.stats == std::vector<uint8_t>({2, 5, 2, 1, 1, 2}));
    assert(block.positions == std::vector<uint8_t>({0, 3, 0x82, 1}));

    PostingBlockHeader h = {};
    std::vector<uint64_t> keys;
    std::vector<PostingBlockRowStats> stats;
    assert(DecodePostingBlockHeader(HeaderBytes(block), &h));
    assert(DecodePostingBlockKeys(h, PostingBlockBytes(block.keys), &keys));
    assert(keys == std::vector<uint64_t>({row1, row2}));
    assert(DecodePostingBlockStats(h, PostingBlockBytes(block.stats), &stats));
    assert(stats.size() == 2 && stats[0].tf == 2 && stats[0].documentLength == 5);
    assert(stats[1].positionOffset == 2 && stats[1].positionBytes == 2);
    std::vector<uint64_t> positions;
    assert(DecodePostingPositionSlice(PostingBlockBytes(block.positions.data() + stats[1].positionOffset,
        stats[1].positionBytes), stats[1].tf, &positions));
    assert(positions == std::vector<uint64_t>({130}));
    assert(ValidatePostingBlock(block));
}

static void TestLongValuesAndInvalidBuild()
{
    const uint64_t low = RootKey(0, 1);
    const uint64_t high = RootKey(UINT32_MAX - 1, UINT16_MAX);
    uint64_t ignoredKey = 0;
    assert(!EncodeHeapRootKey(UINT32_MAX, 1, &ignoredKey));
    assert(!EncodeHeapRootKey(0, 0, &ignoredKey));

    BlockPosting large = {low, 100000, {}};
    for (uint64_t i = 0; i <= UINT16_MAX; ++i) {
        large.positions.push_back(i * 3);
    }
    PostingBlockData block;
    assert(EncodePostingBlock({large, {high, UINT64_MAX, {0, UINT64_MAX}}}, &block));
    assert(ValidatePostingBlock(block));

    PostingBlockHeader h;
    std::vector<PostingBlockRowStats> stats;
    std::vector<uint64_t> positions;
    assert(DecodePostingBlockHeader(HeaderBytes(block), &h));
    assert(h.maxTf == 65536 && h.minDocumentLength == 100000);
    assert(DecodePostingBlockStats(h, PostingBlockBytes(block.stats), &stats));
    assert(DecodePostingPositions(PostingBlockBytes(block.positions), stats[0], &positions));
    assert(positions == large.positions);
    assert(DecodePostingPositions(PostingBlockBytes(block.positions), stats[1], &positions));
    assert(positions == std::vector<uint64_t>({0, UINT64_MAX}));

    assert(!EncodePostingBlock({{high, 1, {0}}, {low, 1, {0}}}, &block));
    assert(!EncodePostingBlock({{low, 1, {0}}, {low, 1, {0}}}, &block));
    assert(!EncodePostingBlock({{low, 1, {0, 2}}}, &block));
    assert(!EncodePostingBlock({{low, 2, {2, 2}}}, &block));
    assert(!EncodePostingBlock({{low, 2, {}}}, &block));
    assert(ValidatePostingBlock(block));
}

static void TestCorruption()
{
    PostingBlockData original;
    assert(EncodePostingBlock({{RootKey(0, 1), 4, {0, 1}}, {RootKey(0, 2), 4, {128}}}, &original));

    PostingBlockData bad = original;
    bad.header[4] = 2;
    assert(!ValidatePostingBlock(bad));
    bad = original;
    bad.header[40] = 1;  // Understates maxTf, which would make pruning unsound.
    assert(!ValidatePostingBlock(bad));
    bad = original;
    bad.header[48] = 5;  // Overstates minDocumentLength.
    assert(!ValidatePostingBlock(bad));
    bad = original;
    bad.keys[1] = 0;  // Duplicate row key.
    assert(!ValidatePostingBlock(bad));
    bad = original;
    bad.stats[2] = 3;  // Offsets no longer describe the position stream.
    assert(!ValidatePostingBlock(bad));
    bad = original;
    bad.positions[1] = 0;  // Duplicate position.
    assert(!ValidatePostingBlock(bad));
    bad = original;
    bad.positions.pop_back();
    assert(!ValidatePostingBlock(bad));

    std::vector<uint64_t> out = {999};
    const uint8_t overlong[] = {0x80, 0x00};
    const uint8_t overflow[] = {0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x02};
    const uint8_t deltaOverflow[] = {0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x01, 0x01};
    assert(!DecodePostingPositionSlice(PostingBlockBytes(overlong, sizeof(overlong)), 1, &out));
    assert(!DecodePostingPositionSlice(PostingBlockBytes(overflow, sizeof(overflow)), 1, &out));
    assert(!DecodePostingPositionSlice(PostingBlockBytes(deltaOverflow, sizeof(deltaOverflow)), 2, &out));
    assert(out == std::vector<uint64_t>({999}));
}

static void TestExternalPositionFormat()
{
    const auto first = RootKey(0, 1);
    const auto last = RootKey(9, 3);
    PostingBlockData block;
    assert(EncodePostingBlock({{first, 200000, {}, 120000}, {last, 7, {}, 3}}, &block));
    assert(block.header[4] == 2 && block.positions.empty());
    assert(ValidatePostingBlock(block));
    PostingBlockHeader header{};
    std::vector<PostingBlockRowStats> stats;
    assert(DecodePostingBlockHeader(HeaderBytes(block), &header) && header.externalPositions);
    assert(header.positionBytes == 0 && header.maxTf == 120000 && header.minDocumentLength == 7);
    assert(DecodePostingBlockStats(header, PostingBlockBytes(block.stats), &stats));
    assert(stats[0].tf == 120000 && stats[1].tf == 3);
    assert(stats[0].positionBytes == 0 && stats[1].positionOffset == 0 && stats[1].positionBytes == 0);

    auto bad = block;
    bad.header[4] = 1; // Inline V1 cannot claim a missing position stream.
    assert(!ValidatePostingBlock(bad));
    bad = block;
    bad.header[20] = 1; // External V2 cannot contain position payloads.
    bad.positions.push_back(0);
    assert(!ValidatePostingBlock(bad));
    bad = block;
    bad.stats.back() = 1; // Every external row must have a zero-length slice.
    assert(!ValidatePostingBlock(bad));
    assert(!EncodePostingBlock({{first, 2, {}, 3}}, &block));
    assert(!EncodePostingBlock({{first, 3, {1}, 2}}, &block));
    assert(!EncodePostingBlock({{first, 3, {}, 2}, {last, 3, {1}}}, &block));
    assert(!EncodePostingBlock({{first, 3, {1}}, {last, 3, {}, 2}}, &block));
    assert(ValidatePostingBlock(block)); // Failed builds preserve the valid previous output.
}

int main()
{
    TestWireFormatAndIndependentRead();
    TestLongValuesAndInvalidBuild();
    TestCorruption();
    TestExternalPositionFormat();
    return 0;
}
