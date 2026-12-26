/*
 * Copyright (c) 2026 Huawei Technologies Co., Ltd.
 * openGauss is licensed under Mulan PSL v2.
 * http://license.coscl.org.cn/MulanPSL2
 */

#ifndef BM25_POSITION_DIRECTORY_H
#define BM25_POSITION_DIRECTORY_H

#include <algorithm>
#include <array>
#include <map>
#include <string>
#include "access/datavec/bm25_position_scan.h"

namespace bm25_position {

constexpr size_t POSITION_DIRECTORY_BUCKETS = 256;
constexpr size_t POSITION_DIRECTORY_MAX_SEGMENTS = 32;
constexpr size_t POSITION_TIER_COUNT = POSITION_DIRECTORY_MAX_SEGMENTS;
constexpr size_t POSITION_DIRECTORY_MAX_BYTES = 64 * 1024 * 1024;
constexpr size_t POSITION_DIRECTORY_MAX_TERM_BYTES = 64 * 1024;

// A zero slot addresses a legacy extent. Nonzero slots address page items.
inline uint64_t PositionAddress(uint32_t block, uint16_t slot)
{
    return (static_cast<uint64_t>(slot) << 32) | block;
}

inline uint32_t PositionAddressBlock(uint64_t address)
{
    return static_cast<uint32_t>(address);
}

inline uint16_t PositionAddressSlot(uint64_t address)
{
    return static_cast<uint16_t>(address >> 32);
}

struct DirectoryRef {
    uint32_t firstBlock = UINT32_MAX;
    uint32_t bytes = 0;
    uint16_t slot = 0;

    bool Empty() const
    {
        return bytes == 0;
    }

    bool IsValid() const
    {
        return Empty() ? firstBlock == UINT32_MAX && slot == 0 :
            firstBlock > 0 && firstBlock < UINT32_MAX && bytes <= POSITION_DIRECTORY_MAX_BYTES;
    }
};

struct TermDirectory {
    uint64_t analyzerVersion = 0;
    uint32_t bucketHeadBlock = UINT32_MAX;
    bool diskHashBuckets = false;
    std::array<DirectoryRef, POSITION_DIRECTORY_BUCKETS> buckets;

    bool HasStableBucketHeads() const
    {
        return bucketHeadBlock != UINT32_MAX;
    }

    bool HasDiskHashBuckets() const
    {
        return diskHashBuckets;
    }
};

// Newest segments first; a repeated key is only one logical posting.
using TermBucket = std::map<std::string, std::vector<DirectoryRef>>;

using TermSlotBucket = std::map<std::string, DirectoryRef>;

struct AppendDirectory {
    DirectoryRef base;
    DirectoryRef tail;
    uint32_t tailEntries = 0;
    uint32_t totalEntries = 0;
    RowKey lastKey = 0;
};

struct AppendDirectoryChunk {
    DirectoryRef previous;
    std::vector<BlockDirectoryEntry> entries;
};

// Adjacent segments may be replaced in place without changing which copy of
// an overlapping key wins. Use the directory bytes as a proxy for block count.
inline size_t PickPositionCompactionPair(const std::vector<DirectoryRef>& segments)
{
    if (segments.size() < 2) {
        return segments.size();
    }
    size_t best = 0;
    uint64_t bestBytes = static_cast<uint64_t>(segments[0].bytes) + segments[1].bytes;
    for (size_t i = 1; i + 1 < segments.size(); ++i) {
        const uint64_t bytes = static_cast<uint64_t>(segments[i].bytes) + segments[i + 1].bytes;
        if (bytes < bestBytes) {
            best = i;
            bestBytes = bytes;
        }
    }
    return best;
}

// Disjoint block ranges can share their immutable posting extents across
// generations. Overlapping ranges still need the normal newest-wins merge.
inline bool MergeDisjointTermDirectories(const std::vector<BlockDirectoryEntry>& newer,
    const std::vector<BlockDirectoryEntry>& older, std::vector<BlockDirectoryEntry>& result)
{
    result.clear();
    result.reserve(newer.size() + older.size());
    size_t a = 0;
    size_t b = 0;
    while (a < newer.size() || b < older.size()) {
        const bool takeNewer = b == older.size() ||
            (a < newer.size() && newer[a].header.firstKey < older[b].header.firstKey);
        const auto& next = takeNewer ? newer[a++] : older[b++];
        if (!result.empty() && result.back().header.lastKey >= next.header.firstKey) {
            result.clear();
            return false;
        }
        result.push_back(next);
    }
    return true;
}

inline uint32_t PositionTermHash(const std::string& term)
{
    uint32_t hash = 2166136261u;
    for (unsigned char octet : term) {
        hash = (hash ^ octet) * 16777619u;
    }
    return hash ^ (hash >> 16);
}

inline size_t TermBucketNumber(const std::string& term)
{
    return PositionTermHash(term) % POSITION_DIRECTORY_BUCKETS;
}

namespace directory_detail {

constexpr uint32_t ROOT_TAG = 0x31523550; // P5R1
constexpr uint32_t BUCKET_TAG = 0x31543550; // P5T1
constexpr uint32_t SEGMENT_TAG = 0x31533550; // P5S1
constexpr uint32_t ROOT_SLOT_TAG = 0x32523550; // P5R2
constexpr uint32_t ROOT_HEAD_TAG = 0x33523550; // P5R3
constexpr uint32_t ROOT_DISK_HASH_TAG = 0x34523550; // P5R4
constexpr uint32_t BUCKET_SLOT_TAG = 0x32543550; // P5T2
constexpr uint32_t SEGMENT_SLOT_TAG = 0x32533550; // P5S2
constexpr uint32_t SEGMENT_IMPACTS_TAG = 0x33533550; // P5S3
constexpr uint32_t TERM_SLOT_BUCKET_TAG = 0x33543550; // P5T3
constexpr uint32_t TERM_SLOT_TAG = 0x31573550; // P5W1
constexpr uint32_t APPEND_DIRECTORY_TAG = 0x31413550; // P5A1
constexpr uint32_t APPEND_CHUNK_TAG = 0x314c3550; // P5L1
constexpr size_t REF_BYTES = 8;
constexpr size_t SLOT_BYTES = 2;
constexpr size_t SLOTTED_REF_BYTES = REF_BYTES + SLOT_BYTES;
constexpr size_t BLOCK_ENTRY_BYTES = 52;
constexpr size_t SLOTTED_BLOCK_ENTRY_BYTES = BLOCK_ENTRY_BYTES + SLOT_BYTES;

class Writer {
public:
    void Fixed(size_t size, uint64_t value)
    {
        if (Reserve(size)) {
            block_detail::WriteFixed(data_.data() + data_.size() - size, size, value);
        }
    }

    void Varint(uint64_t value)
    {
        if (valid_) {
            valid_ = block_detail::WriteVarint(value, &data_, POSITION_DIRECTORY_MAX_BYTES);
        }
    }

    void Term(const std::string& value)
    {
        Fixed(4, value.size());
        if (Reserve(value.size())) {
            std::copy(value.begin(), value.end(), data_.end() - value.size());
        }
    }

    void Ref(const DirectoryRef& ref, bool withSlot)
    {
        Fixed(4, ref.firstBlock);
        Fixed(4, ref.bytes);
        if (withSlot) {
            Fixed(SLOT_BYTES, ref.slot);
        }
    }

    void Zero(size_t size)
    {
        Reserve(size);  // New uint8_t elements are value-initialized.
    }

    bool Finish(std::vector<uint8_t>& result)
    {
        if (valid_) {
            result.swap(data_);
        }
        return valid_;
    }

private:
    bool Reserve(size_t size)
    {
        if (!valid_ || size > POSITION_DIRECTORY_MAX_BYTES - data_.size()) {
            valid_ = false;
            return false;
        }
        data_.resize(data_.size() + size);
        return true;
    }

    std::vector<uint8_t> data_;
    bool valid_ = true;
};

class Reader {
public:
    explicit Reader(PostingBlockBytes data)
        : data_(data), valid_(data.data != nullptr && data.size <= POSITION_DIRECTORY_MAX_BYTES)
    {}

    uint64_t Fixed(size_t size)
    {
        const uint8_t* p = Take(size);
        return p == nullptr ? 0 : block_detail::ReadFixed(p, size);
    }

    bool Varint(uint64_t& value)
    {
        valid_ = valid_ && block_detail::ReadVarint(data_, &position_, &value);
        return valid_;
    }

    uint32_t Number()
    {
        return static_cast<uint32_t>(Fixed(4));
    }

    bool Ref(DirectoryRef& ref, bool withSlot)
    {
        ref.firstBlock = Number();
        ref.bytes = Number();
        ref.slot = withSlot ? static_cast<uint16_t>(Fixed(SLOT_BYTES)) : 0;
        return valid_ && ref.IsValid();
    }

    bool Term(std::string& value)
    {
        const size_t size = Number();
        if (size == 0 || size > POSITION_DIRECTORY_MAX_TERM_BYTES) {
            return false;
        }
        const uint8_t* p = Take(size);
        if (p == nullptr) {
            return false;
        }
        value.assign(reinterpret_cast<const char*>(p), size);
        return value.find('\0') == std::string::npos;
    }

    size_t Remaining() const
    {
        return valid_ ? data_.size - position_ : 0;
    }

    bool Done() const
    {
        return valid_ && Remaining() == 0;
    }

    bool Zero(size_t size)
    {
        const uint8_t* p = Take(size);
        return p != nullptr && std::all_of(p, p + size, [](uint8_t value) { return value == 0; });
    }

private:
    const uint8_t* Take(size_t size)
    {
        if (!valid_ || size > Remaining()) {
            valid_ = false;
            return nullptr;
        }
        const uint8_t* p = data_.data + position_;
        position_ += size;
        return p;
    }

    PostingBlockBytes data_;
    size_t position_ = 0;
    bool valid_;
};

inline bool ValidBlockEntry(const BlockDirectoryEntry& entry)
{
    const uint32_t block = PositionAddressBlock(entry.block);
    return (entry.block >> 32) <= UINT16_MAX && block > 0 && block < UINT32_MAX &&
        block_detail::IsValidHeader(entry.header);
}

inline bool WriteBlockEntry(Writer& w, const BlockDirectoryEntry& entry, bool withSlot, RowKey& last)
{
    const auto& h = entry.header;
    if (!ValidBlockEntry(entry) || h.firstKey <= last) {
        return false;
    }
    last = h.lastKey;
    w.Fixed(4, PositionAddressBlock(entry.block));
    if (withSlot) {
        w.Fixed(SLOT_BYTES, PositionAddressSlot(entry.block));
    }
    w.Fixed(4, static_cast<uint32_t>(h.postingCount) |
        (h.accountingEncoding ? POSTING_ACCOUNTING_OWNER_MASK : 0));
    w.Fixed(4, h.keyBytes);
    w.Fixed(4, h.statsBytes);
    w.Fixed(4, h.positionBytes);
    w.Fixed(8, h.firstKey);
    w.Fixed(8, h.lastKey);
    w.Fixed(8, h.maxTf);
    w.Fixed(8, h.minDocumentLength);
    return true;
}

inline bool ReadBlockEntry(Reader& r, BlockDirectoryEntry& entry, bool withSlot, RowKey& last)
{
    const uint32_t block = r.Number();
    const uint16_t slot = withSlot ? static_cast<uint16_t>(r.Fixed(SLOT_BYTES)) : 0;
    entry.block = PositionAddress(block, slot);
    auto& h = entry.header;
    const uint32_t countAndEncoding = r.Number();
    h.postingCount = countAndEncoding & ~POSTING_ACCOUNTING_OWNER_MASK;
    h.accountingEncoding = (countAndEncoding & POSTING_ACCOUNTING_OWNER_MASK) != 0;
    h.keyBytes = r.Number();
    h.statsBytes = r.Number();
    h.positionBytes = r.Number();
    h.firstKey = r.Fixed(8);
    h.lastKey = r.Fixed(8);
    h.maxTf = r.Fixed(8);
    h.minDocumentLength = r.Fixed(8);
    if (!ValidBlockEntry(entry) || h.firstKey <= last) {
        return false;
    }
    last = h.lastKey;
    return true;
}

inline bool ValidBlockImpacts(const BlockDirectoryEntry& entry)
{
    const auto& impacts = entry.impacts;
    if (impacts.empty()) {
        return true;
    }
    if (impacts.size() > MAX_BLOCK_IMPACTS || impacts.size() > entry.header.postingCount ||
        impacts.front().documentLength != entry.header.minDocumentLength ||
        impacts.back().tf != entry.header.maxTf) {
        return false;
    }
    TermFrequency previous{};
    for (const auto& pair : impacts) {
        if (pair.tf <= previous.tf || pair.documentLength <= previous.documentLength ||
            pair.tf > pair.documentLength) {
            return false;
        }
        previous = pair;
    }
    return true;
}

inline bool WriteBlockImpacts(Writer& w, const BlockDirectoryEntry& entry)
{
    if (!ValidBlockImpacts(entry)) {
        return false;
    }
    w.Fixed(1, entry.impacts.size());
    TermFrequency previous{};
    for (const auto& pair : entry.impacts) {
        w.Varint(pair.tf - previous.tf);
        w.Varint(pair.documentLength - previous.documentLength);
        previous = pair;
    }
    return true;
}

inline bool ReadBlockImpacts(Reader& r, BlockDirectoryEntry& entry)
{
    const auto count = r.Fixed(1);
    if (count > MAX_BLOCK_IMPACTS || count > entry.header.postingCount || count > r.Remaining() / 2) {
        return false;
    }
    entry.impacts.reserve(count);
    TermFrequency previous{};
    for (size_t i = 0; i < count; ++i) {
        TermFrequency delta{};
        if (!r.Varint(delta.tf) || !r.Varint(delta.documentLength) ||
            delta.tf > UINT64_MAX - previous.tf || delta.documentLength > UINT64_MAX - previous.documentLength) {
            return false;
        }
        previous.tf += delta.tf;
        previous.documentLength += delta.documentLength;
        entry.impacts.push_back(previous);
    }
    return ValidBlockImpacts(entry);
}

} // namespace directory_detail

constexpr size_t POSITION_TERM_SLOT_BYTES = sizeof(uint32_t) + POSITION_TIER_COUNT *
    directory_detail::SLOTTED_REF_BYTES;
constexpr size_t POSITION_APPEND_DIRECTORY_BYTES = 4 + 2 * directory_detail::SLOTTED_REF_BYTES + 4 + 4 + 8;
constexpr size_t POSITION_APPEND_CHUNK_ENTRIES = 64;
constexpr size_t POSITION_APPEND_CHUNK_BYTES = 4 + directory_detail::SLOTTED_REF_BYTES + 4 +
    POSITION_APPEND_CHUNK_ENTRIES * directory_detail::SLOTTED_BLOCK_ENTRY_BYTES;

namespace directory_detail {

inline bool IsAppendChunkRef(const DirectoryRef& ref)
{
    return ref.IsValid() && ref.slot != 0 && ref.bytes == POSITION_APPEND_CHUNK_BYTES;
}

inline bool ValidAppendDirectory(const AppendDirectory& anchor)
{
    if (!anchor.base.IsValid() || !IsAppendChunkRef(anchor.tail) || anchor.tailEntries == 0 ||
        anchor.tailEntries > POSITION_APPEND_CHUNK_ENTRIES || anchor.totalEntries < anchor.tailEntries ||
        anchor.totalEntries > (POSITION_DIRECTORY_MAX_BYTES - 8) / SLOTTED_BLOCK_ENTRY_BYTES ||
        !block_detail::IsHeapRootKey(anchor.lastKey)) {
        return false;
    }
    if (anchor.base.Empty()) {
        return true;
    }
    // The immutable prefix can use variable-length impacts (P5S3). Its
    // format and size are checked when the referenced segment is decoded.
    return anchor.base.bytes >= 8 + BLOCK_ENTRY_BYTES &&
        (anchor.base.firstBlock != anchor.tail.firstBlock || anchor.base.slot != anchor.tail.slot);
}

} // namespace directory_detail

inline bool IsAppendDirectory(PostingBlockBytes source)
{
    directory_detail::Reader r(source);
    return r.Number() == directory_detail::APPEND_DIRECTORY_TAG;
}

inline bool EncodeAppendDirectory(const AppendDirectory& anchor, std::vector<uint8_t>& result)
{
    if (!directory_detail::ValidAppendDirectory(anchor)) {
        return false;
    }
    directory_detail::Writer w;
    w.Fixed(4, directory_detail::APPEND_DIRECTORY_TAG);
    w.Ref(anchor.base, true);
    w.Ref(anchor.tail, true);
    w.Fixed(4, anchor.tailEntries);
    w.Fixed(4, anchor.totalEntries);
    w.Fixed(8, anchor.lastKey);
    return w.Finish(result);
}

inline bool DecodeAppendDirectory(PostingBlockBytes source, AppendDirectory& result)
{
    if (source.size != POSITION_APPEND_DIRECTORY_BYTES) {
        return false;
    }
    directory_detail::Reader r(source);
    AppendDirectory anchor;
    if (r.Number() != directory_detail::APPEND_DIRECTORY_TAG || !r.Ref(anchor.base, true) ||
        !r.Ref(anchor.tail, true)) {
        return false;
    }
    anchor.tailEntries = r.Number();
    anchor.totalEntries = r.Number();
    anchor.lastKey = r.Fixed(8);
    if (!r.Done() || !directory_detail::ValidAppendDirectory(anchor)) {
        return false;
    }
    result = anchor;
    return true;
}

inline bool EncodeAppendDirectoryChunk(const AppendDirectoryChunk& chunk, std::vector<uint8_t>& result)
{
    const size_t count = chunk.entries.size();
    if ((!chunk.previous.Empty() ? !directory_detail::IsAppendChunkRef(chunk.previous) : !chunk.previous.IsValid()) ||
        count == 0 || count > POSITION_APPEND_CHUNK_ENTRIES) {
        return false;
    }
    directory_detail::Writer w;
    w.Fixed(4, directory_detail::APPEND_CHUNK_TAG);
    w.Ref(chunk.previous, true);
    w.Fixed(4, count);
    RowKey last = 0;
    for (const auto& entry : chunk.entries) {
        if (!directory_detail::WriteBlockEntry(w, entry, true, last)) {
            return false;
        }
    }
    w.Zero((POSITION_APPEND_CHUNK_ENTRIES - count) * directory_detail::SLOTTED_BLOCK_ENTRY_BYTES);
    return w.Finish(result);
}

inline bool DecodeAppendDirectoryChunk(PostingBlockBytes source, AppendDirectoryChunk& result)
{
    if (source.size != POSITION_APPEND_CHUNK_BYTES) {
        return false;
    }
    directory_detail::Reader r(source);
    AppendDirectoryChunk chunk;
    if (r.Number() != directory_detail::APPEND_CHUNK_TAG || !r.Ref(chunk.previous, true) ||
        (!chunk.previous.Empty() && !directory_detail::IsAppendChunkRef(chunk.previous))) {
        return false;
    }
    const auto count = r.Number();
    if (count == 0 || count > POSITION_APPEND_CHUNK_ENTRIES) {
        return false;
    }
    chunk.entries.resize(count);
    RowKey last = 0;
    for (auto& entry : chunk.entries) {
        if (!directory_detail::ReadBlockEntry(r, entry, true, last)) {
            return false;
        }
    }
    if (!r.Zero((POSITION_APPEND_CHUNK_ENTRIES - count) * directory_detail::SLOTTED_BLOCK_ENTRY_BYTES) || !r.Done()) {
        return false;
    }
    result = std::move(chunk);
    return true;
}

// Keep every tier at a fixed offset so a term record can be updated in place.
inline bool EncodeTermSlot(const std::vector<DirectoryRef>& tiers, std::vector<uint8_t>& result)
{
    if (tiers.size() > POSITION_TIER_COUNT) {
        return false;
    }
    directory_detail::Writer w;
    w.Fixed(sizeof(uint32_t), directory_detail::TERM_SLOT_TAG);
    for (size_t tier = 0; tier < POSITION_TIER_COUNT; ++tier) {
        const DirectoryRef ref = tier < tiers.size() ? tiers[tier] : DirectoryRef();
        if (!ref.IsValid()) {
            return false;
        }
        w.Ref(ref, true);
    }
    return w.Finish(result);
}

inline bool DecodeTermSlot(PostingBlockBytes source, std::vector<DirectoryRef>& tiers)
{
    if (source.size != POSITION_TERM_SLOT_BYTES) {
        return false;
    }
    directory_detail::Reader r(source);
    if (r.Number() != directory_detail::TERM_SLOT_TAG) {
        return false;
    }
    std::vector<DirectoryRef> decoded(POSITION_TIER_COUNT);
    for (auto& ref : decoded) {
        if (!r.Ref(ref, true)) {
            return false;
        }
    }
    if (!r.Done()) {
        return false;
    }
    tiers.swap(decoded);
    return true;
}

inline bool IsTermSlotBucket(PostingBlockBytes source)
{
    directory_detail::Reader r(source);
    return r.Number() == directory_detail::TERM_SLOT_BUCKET_TAG;
}

inline bool EncodeTermSlotBucket(size_t bucketNumber, const TermSlotBucket& bucket, std::vector<uint8_t>& result)
{
    if (bucketNumber >= POSITION_DIRECTORY_BUCKETS || bucket.size() > UINT32_MAX) {
        return false;
    }
    directory_detail::Writer w;
    w.Fixed(4, directory_detail::TERM_SLOT_BUCKET_TAG);
    w.Fixed(4, bucketNumber);
    w.Fixed(4, bucket.size());
    for (const auto& term : bucket) {
        const DirectoryRef& ref = term.second;
        if (term.first.empty() || term.first.size() > POSITION_DIRECTORY_MAX_TERM_BYTES ||
            term.first.find('\0') != std::string::npos || TermBucketNumber(term.first) != bucketNumber ||
            !ref.IsValid() || ref.slot == 0 || ref.bytes != POSITION_TERM_SLOT_BYTES) {
            return false;
        }
        w.Term(term.first);
        w.Ref(ref, true);
    }
    return w.Finish(result);
}

inline bool DecodeTermSlotBucket(size_t bucketNumber, PostingBlockBytes source, TermSlotBucket& result)
{
    directory_detail::Reader r(source);
    if (bucketNumber >= POSITION_DIRECTORY_BUCKETS || r.Number() != directory_detail::TERM_SLOT_BUCKET_TAG ||
        r.Number() != bucketNumber) {
        return false;
    }
    const auto count = r.Number();
    // At least the term length, one term byte and a reference.
    if (count > r.Remaining() / (5 + directory_detail::SLOTTED_REF_BYTES)) {
        return false;
    }
    TermSlotBucket bucket;
    for (uint32_t i = 0; i < count; ++i) {
        std::string term;
        DirectoryRef ref;
        if (!r.Term(term) || TermBucketNumber(term) != bucketNumber ||
            (!bucket.empty() && bucket.rbegin()->first >= term) || !r.Ref(ref, true) ||
            ref.slot == 0 || ref.bytes != POSITION_TERM_SLOT_BYTES) {
            return false;
        }
        bucket.emplace_hint(bucket.end(), std::move(term), ref);
    }
    if (!r.Done()) {
        return false;
    }
    result.swap(bucket);
    return true;
}

inline bool EncodeTermDirectory(const TermDirectory& dir, std::vector<uint8_t>& result)
{
    if (dir.analyzerVersion == 0 || dir.analyzerVersion > INT64_MAX ||
        (dir.HasDiskHashBuckets() && !dir.HasStableBucketHeads())) {
        return false;
    }
    directory_detail::Writer w;
    if (dir.HasStableBucketHeads()) {
        if (dir.bucketHeadBlock == 0 || std::any_of(dir.buckets.begin(), dir.buckets.end(),
            [](const DirectoryRef& ref) { return !ref.IsValid() || !ref.Empty(); })) {
            return false;
        }
        w.Fixed(4, dir.HasDiskHashBuckets() ? directory_detail::ROOT_DISK_HASH_TAG : directory_detail::ROOT_HEAD_TAG);
        w.Fixed(8, dir.analyzerVersion);
        w.Fixed(4, dir.bucketHeadBlock);
        return w.Finish(result);
    }
    const bool withSlot = std::any_of(dir.buckets.begin(), dir.buckets.end(),
        [](const DirectoryRef& ref) { return ref.slot != 0; });
    w.Fixed(4, withSlot ? directory_detail::ROOT_SLOT_TAG : directory_detail::ROOT_TAG);
    w.Fixed(8, dir.analyzerVersion);
    for (const auto& ref : dir.buckets) {
        if (!ref.IsValid()) {
            return false;
        }
        w.Ref(ref, withSlot);
    }
    return w.Finish(result);
}

inline bool DecodeTermDirectory(PostingBlockBytes source, TermDirectory& result)
{
    directory_detail::Reader r(source);
    TermDirectory dir{};
    const uint32_t tag = r.Number();
    const bool withSlot = tag == directory_detail::ROOT_SLOT_TAG;
    dir.diskHashBuckets = tag == directory_detail::ROOT_DISK_HASH_TAG;
    const bool withHeads = dir.HasDiskHashBuckets() || tag == directory_detail::ROOT_HEAD_TAG;
    if (!withHeads && !withSlot && tag != directory_detail::ROOT_TAG) {
        return false;
    }
    dir.analyzerVersion = r.Fixed(8);
    if (dir.analyzerVersion == 0 || dir.analyzerVersion > INT64_MAX) {
        return false;
    }
    if (withHeads) {
        dir.bucketHeadBlock = r.Number();
        if (dir.bucketHeadBlock == 0 || !dir.HasStableBucketHeads()) {
            return false;
        }
    } else {
        for (auto& ref : dir.buckets) {
            if (!r.Ref(ref, withSlot)) {
                return false;
            }
        }
    }
    if (!r.Done()) {
        return false;
    }
    result = dir;
    return true;
}

inline bool EncodeTermBucket(size_t bucketNumber, const TermBucket& bucket, std::vector<uint8_t>& result)
{
    if (bucketNumber >= POSITION_DIRECTORY_BUCKETS || bucket.size() > UINT32_MAX) {
        return false;
    }
    bool withSlot = false;
    for (const auto& term : bucket) {
        if (std::any_of(term.second.begin(), term.second.end(),
            [](const DirectoryRef& ref) { return ref.slot != 0; })) {
            withSlot = true;
            break;
        }
    }
    directory_detail::Writer w;
    w.Fixed(4, withSlot ? directory_detail::BUCKET_SLOT_TAG : directory_detail::BUCKET_TAG);
    w.Fixed(4, bucketNumber);
    w.Fixed(4, bucket.size());
    for (const auto& it : bucket) {
        if (it.first.empty() || it.first.size() > POSITION_DIRECTORY_MAX_TERM_BYTES ||
            it.first.find('\0') != std::string::npos || TermBucketNumber(it.first) != bucketNumber ||
            it.second.empty() || it.second.size() > POSITION_DIRECTORY_MAX_SEGMENTS) {
            return false;
        }
        w.Term(it.first);
        w.Fixed(4, it.second.size());
        for (const auto& segment : it.second) {
            if (!segment.IsValid() || segment.Empty()) {
                return false;
            }
            w.Ref(segment, withSlot);
        }
    }
    return w.Finish(result);
}

inline bool DecodeTermBucket(size_t bucketNumber, PostingBlockBytes source, TermBucket& result)
{
    directory_detail::Reader r(source);
    const uint32_t tag = r.Number();
    const bool withSlot = tag == directory_detail::BUCKET_SLOT_TAG;
    if (bucketNumber >= POSITION_DIRECTORY_BUCKETS || (!withSlot && tag != directory_detail::BUCKET_TAG) ||
        r.Number() != bucketNumber) {
        return false;
    }
    const auto count = r.Number();
    const size_t refBytes = withSlot ? directory_detail::SLOTTED_REF_BYTES : directory_detail::REF_BYTES;
    // At least the length, one term byte, segment count and a reference.
    if (count > r.Remaining() / (9 + refBytes)) {
        return false;
    }
    TermBucket bucket;
    for (uint32_t i = 0; i < count; ++i) {
        std::string term;
        if (!r.Term(term) || TermBucketNumber(term) != bucketNumber ||
            (!bucket.empty() && bucket.rbegin()->first >= term)) {
            return false;
        }
        const auto segments = r.Number();
        if (segments == 0 || segments > POSITION_DIRECTORY_MAX_SEGMENTS || segments > r.Remaining() / refBytes) {
            return false;
        }
        std::vector<DirectoryRef> refs(segments);
        for (auto& ref : refs) {
            if (!r.Ref(ref, withSlot) || ref.Empty()) {
                return false;
            }
        }
        bucket.emplace_hint(bucket.end(), std::move(term), std::move(refs));
    }
    if (!r.Done()) {
        return false;
    }
    result.swap(bucket);
    return true;
}

inline bool EncodeTermSegment(const std::vector<BlockDirectoryEntry>& blocks, std::vector<uint8_t>& result)
{
    if (blocks.empty() || blocks.size() > UINT32_MAX) {
        return false;
    }
    const bool withSlot = std::any_of(blocks.begin(), blocks.end(),
        [](const BlockDirectoryEntry& entry) { return PositionAddressSlot(entry.block) != 0; });
    const auto encode = [&](directory_detail::Writer& w, bool withImpacts) {
        w.Fixed(4, withImpacts ? directory_detail::SEGMENT_IMPACTS_TAG :
            withSlot ? directory_detail::SEGMENT_SLOT_TAG : directory_detail::SEGMENT_TAG);
        w.Fixed(4, blocks.size());
        RowKey last = 0;
        for (const auto& entry : blocks) {
            if (!directory_detail::WriteBlockEntry(w, entry, withSlot || withImpacts, last) ||
                (withImpacts && !directory_detail::WriteBlockImpacts(w, entry))) {
                return false;
            }
        }
        return true;
    };
    if (std::any_of(blocks.begin(), blocks.end(),
        [](const BlockDirectoryEntry& entry) { return !entry.impacts.empty(); })) {
        directory_detail::Writer w;
        if (!encode(w, true)) {
            return false;
        }
        if (w.Finish(result)) {
            return true;
        }
        // A segment that fits the old format can still publish a safe bound.
    }
    directory_detail::Writer w;
    return encode(w, false) && w.Finish(result);
}

inline bool DecodeTermSegment(PostingBlockBytes source, std::vector<BlockDirectoryEntry>& result)
{
    directory_detail::Reader r(source);
    const uint32_t tag = r.Number();
    const bool withImpacts = tag == directory_detail::SEGMENT_IMPACTS_TAG;
    const bool withSlot = withImpacts || tag == directory_detail::SEGMENT_SLOT_TAG;
    if (!withSlot && tag != directory_detail::SEGMENT_TAG) {
        return false;
    }
    const auto count = r.Number();
    const size_t fixedBytes = withSlot ? directory_detail::SLOTTED_BLOCK_ENTRY_BYTES : directory_detail::BLOCK_ENTRY_BYTES;
    const size_t minEntryBytes = fixedBytes + withImpacts;
    if (count == 0 || count > r.Remaining() / minEntryBytes || (!withImpacts && r.Remaining() != count * fixedBytes)) {
        return false;
    }
    std::vector<BlockDirectoryEntry> blocks;
    blocks.reserve(count);
    RowKey last = 0;
    for (uint32_t i = 0; i < count; ++i) {
        BlockDirectoryEntry entry{};
        if (!directory_detail::ReadBlockEntry(r, entry, withSlot, last) ||
            (withImpacts && !directory_detail::ReadBlockImpacts(r, entry))) {
            return false;
        }
        blocks.push_back(std::move(entry));
    }
    if (!r.Done()) {
        return false;
    }
    result.swap(blocks);
    return true;
}

} // namespace bm25_position

#endif
