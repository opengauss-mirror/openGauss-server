#include "access/datavec/bm25_position_directory.h"

#include <cassert>

using namespace bm25_position;

int main()
{
    const std::string term("elastic");
    const size_t bucket = TermBucketNumber(term);
    TermDirectory root{};
    root.analyzerVersion = 91;
    root.buckets[bucket] = {42, 256};
    std::vector<uint8_t> bytes;
    assert(EncodeTermDirectory(root, bytes));
    assert(block_detail::ReadFixed(bytes.data(), 4) == directory_detail::ROOT_TAG);
    assert(bytes.size() == 12 + 8 * POSITION_DIRECTORY_BUCKETS);
    TermDirectory copy{};
    assert(DecodeTermDirectory(PostingBlockBytes(bytes), copy));
    assert(copy.analyzerVersion == 91);
    assert(copy.buckets[bucket].firstBlock == 42 && copy.buckets[bucket].bytes == 256);
    bytes.push_back(0);
    assert(!DecodeTermDirectory(PostingBlockBytes(bytes), copy));
    assert(copy.analyzerVersion == 91);

    const TermBucket terms{{term, {{60, 400}, {50, 200}}}};
    assert(EncodeTermBucket(bucket, terms, bytes));
    assert(block_detail::ReadFixed(bytes.data(), 4) == directory_detail::BUCKET_TAG);
    TermBucket termCopy;
    assert(DecodeTermBucket(bucket, PostingBlockBytes(bytes), termCopy));
    assert(termCopy.at(term).size() == 2 && termCopy.at(term)[0].firstBlock == 60);
    assert(!DecodeTermBucket((bucket + 1) % POSITION_DIRECTORY_BUCKETS, PostingBlockBytes(bytes), termCopy));
    bytes.pop_back();
    assert(!DecodeTermBucket(bucket, PostingBlockBytes(bytes), termCopy));

    // Expensive older segments remain untouched when two small adjacent
    // segments can be merged. Small non-adjacent segments must not be moved.
    const std::vector<DirectoryRef> segments = {
        {90, 60}, {80, 1200}, {70, 60}, {60, 112}, {50, 800}, {40, 5200},
    };
    assert(PickPositionCompactionPair(segments) == 2);

    PostingBlockData block;
    PostingBlockHeader header{};
    assert(EncodePostingBlock({{3, 4, {0, 2}}}, &block));
    assert(DecodePostingBlockHeader(PostingBlockBytes(block.header.data(), block.header.size()), &header));
    assert(EncodeTermSegment({{55, header}}, bytes));
    assert(block_detail::ReadFixed(bytes.data(), 4) == directory_detail::SEGMENT_TAG);
    assert(!EncodeTermSegment({{55, header}, {57, header}}, bytes));
    std::vector<BlockDirectoryEntry> entries;
    assert(DecodeTermSegment(PostingBlockBytes(bytes), entries));
    assert(entries.size() == 1 && entries[0].block == 55 && entries[0].header.maxTf == 2);
    bytes.pop_back();
    assert(!DecodeTermSegment(PostingBlockBytes(bytes), entries));
    assert(entries.size() == 1);

    // Compaction may move complete blocks without touching any postings when
    // both segments have disjoint key ranges, even if those ranges interleave.
    PostingBlockHeader early = header;
    early.firstKey = 1;
    early.lastKey = 1;
    PostingBlockHeader late = header;
    late.firstKey = 4;
    late.lastKey = 4;
    std::vector<BlockDirectoryEntry> merged;
    assert(MergeDisjointTermDirectories({{77, early}, {78, late}}, entries, merged));
    assert(merged.size() == 3 && merged[0].block == 77 && merged[1].block == 55 && merged[2].block == 78);
    assert(EncodeTermSegment(merged, bytes));
    early.firstKey = early.lastKey = header.firstKey;
    assert(!MergeDisjointTermDirectories({{77, early}}, entries, merged));
    assert(merged.empty());

    const size_t otherBucket = (bucket + 1) % POSITION_DIRECTORY_BUCKETS;
    root.buckets[otherBucket] = {42, 512, 6};
    assert(EncodeTermDirectory(root, bytes));
    assert(block_detail::ReadFixed(bytes.data(), 4) == directory_detail::ROOT_SLOT_TAG);
    assert(DecodeTermDirectory(PostingBlockBytes(bytes), copy));
    assert(copy.buckets[bucket].firstBlock == 42 && copy.buckets[bucket].bytes == 256 &&
        copy.buckets[bucket].slot == 0);
    assert(copy.buckets[otherBucket].firstBlock == 42 && copy.buckets[otherBucket].bytes == 512 &&
        copy.buckets[otherBucket].slot == 6);
    const size_t emptyBucket = (bucket + 2) % POSITION_DIRECTORY_BUCKETS;
    const size_t refSize = directory_detail::REF_BYTES + directory_detail::SLOT_BYTES;
    bytes[12 + emptyBucket * refSize + directory_detail::REF_BYTES] = 1;
    assert(!DecodeTermDirectory(PostingBlockBytes(bytes), copy));
    root.buckets[otherBucket] = {UINT32_MAX, 0, 6};
    assert(!EncodeTermDirectory(root, bytes));

    // Stable roots carry only the page address; they must not silently drop inline bucket refs.
    root.bucketHeadBlock = 128;
    assert(!EncodeTermDirectory(root, bytes));
    root.buckets.fill(DirectoryRef());
    assert(EncodeTermDirectory(root, bytes));
    assert(bytes.size() == 16 && block_detail::ReadFixed(bytes.data(), 4) == directory_detail::ROOT_HEAD_TAG);
    assert(DecodeTermDirectory(PostingBlockBytes(bytes), copy));
    assert(copy.HasStableBucketHeads() && copy.analyzerVersion == 91 && copy.bucketHeadBlock == 128);
    assert(!copy.HasDiskHashBuckets());
    assert(copy.buckets[bucket].Empty());
    assert(!DecodeTermDirectory(PostingBlockBytes(bytes.data(), bytes.size() - 1), copy));
    for (auto invalid : {0u, UINT32_MAX}) {
        block_detail::WriteFixed(bytes.data() + 12, 4, invalid);
        assert(!DecodeTermDirectory(PostingBlockBytes(bytes), copy));
    }
    assert(copy.bucketHeadBlock == 128);

    root.diskHashBuckets = true;
    assert(EncodeTermDirectory(root, bytes));
    assert(bytes.size() == 16 && block_detail::ReadFixed(bytes.data(), 4) == directory_detail::ROOT_DISK_HASH_TAG);
    assert(DecodeTermDirectory(PostingBlockBytes(bytes), copy));
    assert(copy.HasDiskHashBuckets() && copy.HasStableBucketHeads() && copy.bucketHeadBlock == 128);
    root.bucketHeadBlock = UINT32_MAX;
    assert(!EncodeTermDirectory(root, bytes));
    block_detail::WriteFixed(bytes.data() + 12, 4, 0);
    assert(!DecodeTermDirectory(PostingBlockBytes(bytes), copy));
    assert(copy.HasDiskHashBuckets() && copy.bucketHeadBlock == 128);

    const TermBucket mixed{{term, {{80, 400, 7}, {50, 200}, {80, 250, 9}}}};
    assert(EncodeTermBucket(bucket, mixed, bytes));
    assert(block_detail::ReadFixed(bytes.data(), 4) == directory_detail::BUCKET_SLOT_TAG);
    assert(DecodeTermBucket(bucket, PostingBlockBytes(bytes), termCopy));
    const auto& refs = termCopy.at(term);
    assert(refs.size() == 3 && refs[0].firstBlock == 80 && refs[0].slot == 7);
    assert(refs[1].firstBlock == 50 && refs[1].slot == 0);
    assert(refs[2].firstBlock == 80 && refs[2].slot == 9);
    bytes.pop_back();
    assert(!DecodeTermBucket(bucket, PostingBlockBytes(bytes), termCopy));

    // A slot remains exactly the same size whether it is empty, sparse or full.
    std::vector<DirectoryRef> tiers(8);
    tiers[0] = {80, 400, 7};
    tiers[7] = {50, 200};
    assert(EncodeTermSlot(tiers, bytes));
    assert(bytes.size() == POSITION_TERM_SLOT_BYTES);
    std::vector<DirectoryRef> tiersCopy;
    assert(DecodeTermSlot(PostingBlockBytes(bytes), tiersCopy));
    assert(tiersCopy.size() == POSITION_TIER_COUNT && tiersCopy[0].firstBlock == 80 && tiersCopy[0].slot == 7);
    assert(tiersCopy[1].Empty() && tiersCopy[7].firstBlock == 50 && tiersCopy[7].slot == 0 && tiersCopy.back().Empty());
    bytes.push_back(0);
    assert(!DecodeTermSlot(PostingBlockBytes(bytes), tiersCopy));
    bytes.pop_back();
    bytes[4 + directory_detail::SLOTTED_REF_BYTES + directory_detail::REF_BYTES] = 1;
    assert(!DecodeTermSlot(PostingBlockBytes(bytes), tiersCopy));
    assert(tiersCopy[1].Empty());
    tiers.resize(POSITION_TIER_COUNT + 1);
    assert(!EncodeTermSlot(tiers, bytes));
    assert(EncodeTermSlot({}, bytes) && bytes.size() == POSITION_TERM_SLOT_BYTES);

    const TermSlotBucket termSlots{{term, {80, static_cast<uint32_t>(POSITION_TERM_SLOT_BYTES), 11}}};
    assert(EncodeTermSlotBucket(bucket, termSlots, bytes));
    assert(IsTermSlotBucket(PostingBlockBytes(bytes)));
    assert(!DecodeTermBucket(bucket, PostingBlockBytes(bytes), termCopy));
    TermSlotBucket slotCopy;
    assert(DecodeTermSlotBucket(bucket, PostingBlockBytes(bytes), slotCopy));
    assert(slotCopy.at(term).firstBlock == 80 && slotCopy.at(term).slot == 11 &&
        slotCopy.at(term).bytes == POSITION_TERM_SLOT_BYTES);
    assert(!DecodeTermSlotBucket((bucket + 1) % POSITION_DIRECTORY_BUCKETS, PostingBlockBytes(bytes), slotCopy));
    bytes[bytes.size() - 2] = 0;
    assert(!DecodeTermSlotBucket(bucket, PostingBlockBytes(bytes), slotCopy));
    bytes.pop_back();
    assert(!DecodeTermSlotBucket(bucket, PostingBlockBytes(bytes), slotCopy));
    assert(EncodeTermBucket(bucket, terms, bytes));
    assert(!IsTermSlotBucket(PostingBlockBytes(bytes)));
    assert(!DecodeTermSlotBucket(bucket, PostingBlockBytes(bytes), slotCopy));

    early.firstKey = early.lastKey = 1;
    const uint64_t firstAddress = PositionAddress(55, 4);
    const uint64_t lastAddress = PositionAddress(55, 9);
    assert(EncodeTermSegment({{firstAddress, early}, {50, header}, {lastAddress, late}}, bytes));
    assert(block_detail::ReadFixed(bytes.data(), 4) == directory_detail::SEGMENT_SLOT_TAG);
    assert(DecodeTermSegment(PostingBlockBytes(bytes), entries));
    assert(entries.size() == 3 && entries[0].block == firstAddress && entries[1].block == 50 &&
        entries[2].block == lastAddress);
    assert(PositionAddressBlock(entries[0].block) == 55 && PositionAddressSlot(entries[0].block) == 4);
    bytes.pop_back();
    assert(!DecodeTermSegment(PostingBlockBytes(bytes), entries));
    assert(!EncodeTermSegment({{firstAddress | (uint64_t{1} << 48), header}}, bytes));

    const DirectoryRef previous{70, POSITION_APPEND_CHUNK_BYTES, 7};
    AppendDirectory anchor{{60, 8 + directory_detail::BLOCK_ENTRY_BYTES}, previous, 2, 66, late.lastKey};
    assert(EncodeAppendDirectory(anchor, bytes) && bytes.size() == POSITION_APPEND_DIRECTORY_BYTES);
    assert(IsAppendDirectory(PostingBlockBytes(bytes)));
    assert(!DecodeTermSegment(PostingBlockBytes(bytes), entries));
    AppendDirectory anchorCopy;
    assert(DecodeAppendDirectory(PostingBlockBytes(bytes), anchorCopy));
    assert(anchorCopy.tail.slot == 7 && anchorCopy.base.firstBlock == 60 && anchorCopy.base.slot == 0);
    assert(anchorCopy.tailEntries == 2 && anchorCopy.totalEntries == 66 && anchorCopy.lastKey == late.lastKey);
    bytes.pop_back();
    assert(!DecodeAppendDirectory(PostingBlockBytes(bytes), anchorCopy));
    anchor.tail.slot = 0;
    assert(!EncodeAppendDirectory(anchor, bytes));
    anchor.tail = previous;
    anchor.totalEntries = 1;
    assert(!EncodeAppendDirectory(anchor, bytes));
    anchor.totalEntries = 2;
    anchor.base = {};
    assert(EncodeAppendDirectory(anchor, bytes));
    bytes[32] = 0;  // The low two bytes of the heap root key may not both be zero.
    assert(!DecodeAppendDirectory(PostingBlockBytes(bytes), anchorCopy));

    AppendDirectoryChunk chunk{previous, {{firstAddress, early}, {50, header}, {lastAddress, late}}};
    assert(EncodeAppendDirectoryChunk(chunk, bytes) && bytes.size() == POSITION_APPEND_CHUNK_BYTES);
    assert(!IsAppendDirectory(PostingBlockBytes(bytes)));
    AppendDirectoryChunk chunkCopy;
    assert(DecodeAppendDirectoryChunk(PostingBlockBytes(bytes), chunkCopy));
    assert(chunkCopy.previous.slot == 7 && chunkCopy.entries.size() == 3);
    assert(chunkCopy.entries[0].block == firstAddress && chunkCopy.entries[1].block == 50 &&
        chunkCopy.entries[2].block == lastAddress && chunkCopy.entries[2].header.lastKey == late.lastKey);
    bytes.back() = 1;
    assert(!DecodeAppendDirectoryChunk(PostingBlockBytes(bytes), chunkCopy));
    bytes.pop_back();
    assert(!DecodeAppendDirectoryChunk(PostingBlockBytes(bytes), chunkCopy));
    std::swap(chunk.entries[0], chunk.entries[1]);
    assert(!EncodeAppendDirectoryChunk(chunk, bytes));
    std::swap(chunk.entries[0], chunk.entries[1]);
    chunk.previous.slot = 0;
    assert(!EncodeAppendDirectoryChunk(chunk, bytes));
    chunk.previous = {};
    chunk.entries.clear();
    assert(!EncodeAppendDirectoryChunk(chunk, bytes));
    for (size_t i = 1; i <= POSITION_APPEND_CHUNK_ENTRIES; ++i) {
        early.firstKey = early.lastKey = i;
        chunk.entries.push_back({PositionAddress(55, static_cast<uint16_t>(i)), early});
    }
    assert(EncodeAppendDirectoryChunk(chunk, bytes));
    assert(DecodeAppendDirectoryChunk(PostingBlockBytes(bytes), chunkCopy));
    assert(chunkCopy.previous.Empty() && chunkCopy.entries.size() == POSITION_APPEND_CHUNK_ENTRIES);
    chunk.entries.push_back({lastAddress, late});
    assert(!EncodeAppendDirectoryChunk(chunk, bytes));
}
