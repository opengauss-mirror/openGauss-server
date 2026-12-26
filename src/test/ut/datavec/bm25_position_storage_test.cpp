/*
 * Copyright (c) 2026 Huawei Technologies Co., Ltd.
 * SPDX-License-Identifier: MulanPSL-2.0
 *
 * Standalone fixture for the storage layer's buffer and WAL ordering contract.
 * It runs the actual storage functions against an in-memory buffer manager
 * and cannot validate the openGauss WAL implementation or recovery process.
 */

#include <algorithm>
#include <array>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <memory>
#include <stdexcept>
#include <vector>

// Replace the backend dependencies in this standalone translation unit.
#define POSTGRES_H
#define GENERIC_XLOG_H
#define INDEXFSM_H_
#define MISCADMIN_H
#define BUFMGR_H
#define BUFPAGE_H
#define BUF_H
#define FREESPACE_H_
#define BM25_H
#define LMGR_H
#define REL_H
#define TABLESPACE_H
#define SRC_INCLUDE_KNL_VARIABLE_H_
#define MEMUTILS_H
#define BM25_POSITION_OWNER_H

using Size = size_t;
using uint8 = uint8_t;
using uint16 = uint16_t;
using uint32 = uint32_t;
using uint64 = uint64_t;
using int32 = int32_t;
using ForkNumber = int;
using Buffer = size_t;
using Page = char*;
using Item = char*;
#define AssertMacro(x) assert(x)
#define PointerIsValid(x) ((x) != nullptr)
#include "storage/item/itemptr.h"

constexpr Buffer InvalidBuffer = 0;
constexpr BlockNumber P_NEW = InvalidBlockNumber;
constexpr Size BLCKSZ = 8192;
constexpr Size SizeOfPageHeaderData = 24;
constexpr Size MaxFSMRequestSize = BLCKSZ - SizeOfPageHeaderData;
constexpr int MAIN_FORKNUM = 0;
constexpr int BUFFER_LOCK_SHARE = 1;
constexpr int BUFFER_LOCK_EXCLUSIVE = 2;
constexpr int ExclusiveLock = 2;
constexpr int AccessExclusiveLock = 3;
constexpr int RBM_NORMAL = 0;
constexpr int GENERIC_XLOG_FULL_IMAGE = 1;
constexpr int MAX_GENERIC_XLOG_PAGES = 4;

struct TestPage {
    uint16_t pd_lower;
    uint16_t pd_upper;
    uint16_t pd_special;
    uint16_t size;
};

using PageHeaderData = TestPage;
using PageHeader = PageHeaderData*;
using PageBytes = std::array<char, BLCKSZ>;

struct RelFileNode {
    uint32 spcNode;
    uint32 dbNode;
    uint32 relNode;
    int16_t bucketNode;
};

using TestMemoryContext = std::unique_ptr<void, decltype(&std::free)>;

static const struct {
    struct {
        uint32 MyProcPid;
    } proc_cxt;
} t_thrd = {{0}};

struct TestRelation {
    RelFileNode rd_node;
    void* rd_amcache = nullptr;
    TestMemoryContext rd_indexcxt{nullptr, &std::free};
    bool extensionLock;
    std::vector<PageBytes> pages;
    std::vector<BlockNumber> wal;
    std::vector<BlockNumber> reads;
    bool reuseEnabled;
    bool reclaimLock;
    std::vector<Size> byteFreeSpaceMap;
    std::vector<bool> walUnderExtensionLock;
    std::vector<BlockNumber> dirtied;
    std::vector<BlockNumber> refreshedFreeSpace;
    bool conditionalBufferLock = true;
    uint64 checkedSpace;
};

using Relation = TestRelation*;
static Relation activeRelation;

#define MAXALIGN(x) (((x) + 7) & ~Size(7))
#define Min(x, y) std::min<Size>(x, y)
#define Max(x, y) std::max<Size>(x, y)
#define Assert(x) assert(x)
#define lengthof(x) (sizeof(x) / sizeof((x)[0]))
#define RelationGetRelationName(index) ((void)(index), "fixture")
#define RelationIsPermanent(index) ((void)(index), true)
#define RelationUsesLocalBuffers(index) ((void)(index), false)
#define RelationisEncryptEnable(index) ((void)(index), false)
#define STORAGE_SPACE_OPERATION(index, bytes) ((index)->checkedSpace += (bytes))
#define BMR_REL(index) (index)
#define UINT64CONST(x) static_cast<uint64>(x)
#define CHECK_FOR_INTERRUPTS() static_cast<void>(0)
#define ereport(level, msg) throw std::runtime_error(msg)
#define elog(level, ...) throw std::runtime_error(errmsg(__VA_ARGS__))
#define errcode(x) ((void)0)
#define securec_check(rc, s1, s2) assert((rc) == 0)
#define palloc(size) std::malloc(size)
#define palloc0(size) std::calloc(1, size)
#define pfree(mem) std::free(mem)

using errno_t = int;

static bool RelFileNodeEquals(const RelFileNode& a, const RelFileNode& b)
{
    return a.spcNode == b.spcNode && a.dbNode == b.dbNode && a.relNode == b.relNode &&
        a.bucketNode == b.bucketNode;
}

static void* MemoryContextAllocZero(TestMemoryContext& context, Size size)
{
    assert(context == nullptr);
    context.reset(std::calloc(1, size));
    if (context == nullptr) {
        throw std::bad_alloc();
    }
    return context.get();
}

template <typename... Args>
static const char* errmsg(const char* format, Args&&...)
{
    return format;
}

static errno_t CopyChecked(void* dest, Size capacity, const void* source, Size bytes)
{
    assert(bytes <= capacity);
    std::memcpy(dest, source, bytes);
    return 0;
}

#define memcpy_s CopyChecked

static inline Size GetPageHeaderSize(Page page)
{
    return (static_cast<void>(page), SizeOfPageHeaderData);
}

static inline char* PageGetContents(Page page)
{
    return page + SizeOfPageHeaderData;
}

static inline bool PageIsNew(Page page)
{
    return reinterpret_cast<PageHeader>(page)->pd_upper == 0;
}

static inline Size PageGetPageSize(Page page)
{
    return reinterpret_cast<PageHeader>(page)->size;
}

static void PageInit(Page page, Size size, Size special)
{
    std::memset(page, 0, size);
    auto header = reinterpret_cast<PageHeader>(page);
    header->pd_lower = SizeOfPageHeaderData;
    header->size = static_cast<uint16_t>(size);
    header->pd_upper = header->pd_special = static_cast<uint16_t>(size - MAXALIGN(special));
}

static Size PageGetSpecialSize(Page page)
{
    const auto header = reinterpret_cast<PageHeader>(page);
    return header->size - header->pd_special;
}

static char* PageGetSpecialPointer(Page page)
{
    return page + reinterpret_cast<PageHeader>(page)->pd_special;
}

static Size PageGetFreeSpace(Page page)
{
    const auto header = reinterpret_cast<PageHeader>(page);
    const int available = header->pd_upper - header->pd_lower - static_cast<int>(sizeof(ItemIdData));
    return available > 0 ? static_cast<Size>(available) : 0;
}

static OffsetNumber PageGetMaxOffsetNumber(Page page)
{
    const auto header = reinterpret_cast<PageHeader>(page);
    return header->pd_lower <= SizeOfPageHeaderData ? InvalidOffsetNumber :
        static_cast<OffsetNumber>((header->pd_lower - SizeOfPageHeaderData) / sizeof(ItemIdData));
}

static ItemId PageGetItemId(Page page, OffsetNumber offset)
{
    return reinterpret_cast<ItemId>(PageGetContents(page)) + offset - FirstOffsetNumber;
}

static Item PageGetItem(Page page, ItemId id)
{
    return page + ItemIdGetOffset(id);
}

static OffsetNumber PageAddItem(Page page, Item item, Size size, OffsetNumber offset, bool, bool)
{
    const OffsetNumber next = OffsetNumberNext(PageGetMaxOffsetNumber(page));
    if (offset == InvalidOffsetNumber) {
        offset = next;
    }
    assert(offset >= FirstOffsetNumber && offset <= next);
    if (PageGetFreeSpace(page) < MAXALIGN(size)) {
        return InvalidOffsetNumber;
    }
    auto header = reinterpret_cast<PageHeader>(page);
    header->pd_upper -= static_cast<uint16_t>(MAXALIGN(size));
    header->pd_lower += sizeof(ItemIdData);
    ItemId id = PageGetItemId(page, offset);
    if (offset < next) {
        std::memmove(id + 1, id, (next - offset) * sizeof(ItemIdData));
    }
    ItemIdSetNormal(id, header->pd_upper, static_cast<uint16_t>(size));
    std::memcpy(PageGetItem(page, id), item, size);
    return offset;
}

static void PageIndexTupleDelete(Page page, OffsetNumber offset)
{
    auto header = reinterpret_cast<PageHeader>(page);
    const auto maxoff = PageGetMaxOffsetNumber(page);
    assert(offset >= FirstOffsetNumber && offset <= maxoff);
    ItemId deleted = PageGetItemId(page, offset);
    const Size begin = ItemIdGetOffset(deleted);
    const Size aligned = MAXALIGN(ItemIdGetLength(deleted));
    std::memmove(page + header->pd_upper + aligned, page + header->pd_upper, begin - header->pd_upper);
    for (OffsetNumber i = FirstOffsetNumber; i <= maxoff; ++i) {
        ItemId id = PageGetItemId(page, i);
        if (ItemIdGetOffset(id) < begin) {
            id->lp_off += aligned;
        }
    }
    std::memmove(deleted, deleted + 1, (maxoff - offset) * sizeof(ItemIdData));
    header->pd_lower -= sizeof(ItemIdData);
    header->pd_upper += static_cast<uint16_t>(aligned);
}

static void PageIndexMultiDelete(Page, OffsetNumber*, int)
{
    assert(false);
}

bool ItemPointerEquals(ItemPointer first, ItemPointer second)
{
    return ItemPointerGetBlockNumber(first) == ItemPointerGetBlockNumber(second) &&
        ItemPointerGetOffsetNumber(first) == ItemPointerGetOffsetNumber(second);
}

static void RecordPageWithFreeSpace(Relation relation, BlockNumber block, Size space)
{
    if (relation->byteFreeSpaceMap.size() <= block) {
        relation->byteFreeSpaceMap.resize(static_cast<Size>(block) + 1);
    }
    relation->byteFreeSpaceMap[block] = space;
}

static Size GetRecordedFreeSpace(Relation relation, BlockNumber block)
{
    return block < relation->byteFreeSpaceMap.size() ? relation->byteFreeSpaceMap[block] : 0;
}

static BlockNumber GetPageWithFreeSpace(Relation relation, Size need)
{
    for (Size end = relation->byteFreeSpaceMap.size(); end > 0; --end) {
        if (relation->byteFreeSpaceMap[end - 1] >= need) {
            return static_cast<BlockNumber>(end - 1);
        }
    }
    return InvalidBlockNumber;
}

static BlockNumber RecordAndGetPageWithFreeSpace(Relation relation, BlockNumber block, Size available, Size need)
{
    RecordPageWithFreeSpace(relation, block, available);
    return GetPageWithFreeSpace(relation, need);
}

static void UpdateFreeSpaceMap(Relation relation, BlockNumber start, BlockNumber end, Size space, bool search)
{
    assert(start == end && search);
    // This is an ancestor update. The block's leaf value must already exist.
    assert(start < relation->byteFreeSpaceMap.size() && GetRecordedFreeSpace(relation, start) == space);
    relation->refreshedFreeSpace.push_back(start);
}

static void LockRelationForExtension(Relation index, int)
{
    assert(!index->extensionLock);
    index->extensionLock = true;
}

static void UnlockRelationForExtension(Relation index, int)
{
    assert(index->extensionLock);
    index->extensionLock = false;
}

static BlockNumber RelationGetNumberOfBlocks(Relation relation)
{
    return static_cast<BlockNumber>(relation->pages.size());
}

static BlockNumber RelationGetNumberOfBlocksInFork(Relation relation, ForkNumber)
{
    return RelationGetNumberOfBlocks(relation);
}

#define RelationGetRelid(index) ((index)->rd_node.relNode)
static bool CheckLockRelationOid(uint32 rel, int mode)
{
    assert(mode == AccessExclusiveLock && RelationGetRelid(activeRelation) == rel);
    return activeRelation->reclaimLock;
}

BlockNumber GetFreeIndexPage(Relation relation)
{
    const BlockNumber block = GetPageWithFreeSpace(relation, BLCKSZ / 2);
    if (block != InvalidBlockNumber) {
        RecordPageWithFreeSpace(relation, block, 0);
    }
    return block;
}

void RecordFreeIndexPage(Relation relation, BlockNumber block)
{
    RecordPageWithFreeSpace(relation, block, BLCKSZ - 1);
}

void RecordUsedIndexPage(Relation relation, BlockNumber block)
{
    RecordPageWithFreeSpace(relation, block, 0);
}

void IndexFreeSpaceMapVacuum(Relation)
{}

namespace bm25_position {
// The fixture models ERROR with C++ exceptions, so ordinary RAII is sufficient.
template <typename T>
class BackendScopedOwner {
public:
    T& Get() { return value_; }

private:
    T value_{};
};

bool PositionPageReuseEnabled(Relation relation)
{
    return relation->reuseEnabled;
}
} // namespace bm25_position

static Buffer ReadBufferExtended(Relation index, int, BlockNumber block, int, void*)
{
    activeRelation = index;
    if (block == P_NEW) {
        assert(index->extensionLock);
        STORAGE_SPACE_OPERATION(index, BLCKSZ);
        block = RelationGetNumberOfBlocks(index);
        index->pages.push_back({});
    }
    index->reads.push_back(block);
    return block < index->pages.size() ? block + 1 : 0;
}

static bool BufferIsValid(Buffer buffer)
{
    return buffer != 0;
}

static void LockBuffer(Buffer, int)
{}

static bool ConditionalLockBuffer(Buffer)
{
    return activeRelation->conditionalBufferLock;
}

static void ReleaseBuffer(Buffer)
{}

static void UnlockReleaseBuffer(Buffer)
{}

static BlockNumber BufferGetBlockNumber(Buffer buffer)
{
    return static_cast<BlockNumber>(buffer - 1);
}

static Page BufferGetPage(Buffer buffer)
{
    return activeRelation->pages[BufferGetBlockNumber(buffer)].data();
}

static Size BufferGetPageSize(Buffer)
{
    return BLCKSZ;
}

static void MarkBufferDirty(Buffer buffer)
{
    activeRelation->dirtied.push_back(BufferGetBlockNumber(buffer));
}

static Buffer BM25NewBuffer(Relation relation, ForkNumber fork)
{
    LockRelationForExtension(relation, ExclusiveLock);
    const Buffer buffer = ReadBufferExtended(relation, fork, P_NEW, RBM_NORMAL, nullptr);
    LockBuffer(buffer, BUFFER_LOCK_EXCLUSIVE);
    UnlockRelationForExtension(relation, ExclusiveLock);
    return buffer;
}

struct GenericXLogState {
    Relation relation;
    std::vector<std::pair<BlockNumber, PageBytes>> pages;
};

static GenericXLogState* GenericXLogStart(Relation index)
{
    auto* state = new GenericXLogState{index, {}};
    state->pages.reserve(MAX_GENERIC_XLOG_PAGES);
    return state;
}

static Page GenericXLogRegisterBuffer(GenericXLogState* state, Buffer buffer, int)
{
    const BlockNumber block = BufferGetBlockNumber(buffer);
    for (auto& page : state->pages) {
        if (page.first == block) {
            return page.second.data();
        }
    }
    assert(state->pages.size() < MAX_GENERIC_XLOG_PAGES);
    state->pages.emplace_back(block, state->relation->pages[block]);
    return state->pages.back().second.data();
}

static void GenericXLogFinish(GenericXLogState* state)
{
    for (auto& page : state->pages) {
        state->relation->wal.push_back(page.first);
        state->relation->walUnderExtensionLock.push_back(state->relation->extensionLock);
        state->relation->pages[page.first] = page.second;
    }
    delete state;
}

static void GenericXLogAbort(GenericXLogState* state)
{
    delete state;
}

static void BM25GetPage(Relation index, Page* page, Buffer buffer, GenericXLogState** state, bool building)
{
    *state = building ? nullptr : GenericXLogStart(index);
    *page = building ? BufferGetPage(buffer) : GenericXLogRegisterBuffer(*state, buffer, GENERIC_XLOG_FULL_IMAGE);
}

static void BM25CommitBuf(Buffer buffer, GenericXLogState** state, bool building)
{
    if (building) {
        MarkBufferDirty(buffer);
    } else {
        GenericXLogFinish(*state);
    }
    UnlockReleaseBuffer(buffer);
}

// Token-page traversal and append are covered by the database integration tests.
using BM25TokenPageVisitor = bool (*)(Buffer, Page, void*);
using BM25TokenPageAlloc = Buffer (*)(Relation, ForkNumber);
constexpr uint16 BM25_POSITION_TOKEN_PAGE_ID = 0xFF86;

static Buffer BM25FindTokenPage(Relation, ForkNumber, BlockNumber, int, BM25TokenPageVisitor, void*, bool*, uint64*,
    uint16)
{
    std::abort();
}

static ItemPointerData BM25AppendTokenItem(Relation, ForkNumber, Buffer, Item, Size, bool, BM25TokenPageAlloc, uint16)
{
    std::abort();
}

#include "../../../gausskernel/storage/access/datavec/varblock.cpp"
#include "../../../gausskernel/storage/access/datavec/bm25_position_storage.cpp"

using namespace bm25_position;

static void TestRootPublication()
{
    TestRelation index = {};
    index.rd_node.relNode = 10;
    assert(!IsPositionStorage(&index));
    InitPositionStorage(&index);
    assert(IsPositionStorage(&index));
    const StorageRoot empty = ReadPositionRoot(&index);
    assert(empty.generation == 0 && empty.directory.byteSize == 0);
    std::vector<uint8_t> directory;
    ReadPositionDirectory(&index, empty, directory);
    assert(directory.empty());

    const std::vector<uint8_t> one(2 * BLCKSZ + 3, 71);
    const std::vector<uint8_t> two(3 * BLCKSZ + 7, 102);
    const StorageExtent first = WritePositionDirectory(&index, one);
    const StorageExtent next = WritePositionDirectory(&index, two);
    assert(ReadPositionRoot(&index).generation == 0);
    StorageRoot root1;
    assert(TryPublishPositionRoot(&index, empty, first, &root1));
    assert(index.wal.back() == POSITION_STORAGE_META_BLOCK);
    const Size beforeStale = index.wal.size();
    assert(!TryPublishPositionRoot(&index, empty, next));
    assert(index.wal.size() == beforeStale);
    assert(ReadPositionRoot(&index).directory.firstBlock == first.firstBlock);

    StorageRoot root2;
    assert(TryPublishPositionRoot(&index, root1, next, &root2));
    assert(root2.generation == 2);
    ReadPositionDirectory(&index, root1, directory);
    assert(directory == one);
    ReadPositionDirectory(&index, root2, directory);
    assert(directory == two);
}

static void TestSelectiveReads()
{
    TestRelation index = {};
    index.rd_node.relNode = 10;
    InitPositionStorage(&index);
    BlockPosting row = {1, 40000, {}};
    for (uint64_t position = 0; position < row.documentLength; ++position) {
        row.positions.push_back(position);
    }
    PostingBlockData posting;
    assert(EncodePostingBlock({row}, &posting));
    BlockDirectoryEntry entry;
    WritePositionPostingBlock(&index, posting, entry);
    assert(entry.header.maxTf == row.documentLength);

    RelationPostingSource source(&index);
    std::vector<uint8_t> bytes;
    assert(source.ReadBytes(entry.block, PostingStream::Keys, 0, posting.keys.size(), bytes));
    assert(bytes == posting.keys);
    assert(source.ReadBytes(entry.block, PostingStream::Stats, 0, posting.stats.size(), bytes));
    assert(bytes == posting.stats);
    index.reads.clear();
    const Size offset = posting.positions.size() - 123;
    assert(source.ReadBytes(entry.block, PostingStream::Positions, offset, 123, bytes));
    assert(bytes == std::vector<uint8_t>(posting.positions.begin() + offset, posting.positions.end()));
    assert(index.reads.size() == 1 && index.reads.front() > entry.block);
    assert(!source.ReadBytes(entry.block, PostingStream::Positions, offset, 124, bytes));

    RelationPostingSource cached(&index, nullptr, nullptr, true);
    const Size streamStart = BM25_POSITION_BLOCK_HEADER_SIZE + posting.keys.size() + posting.stats.size();
    const Size boundary = PAYLOAD_BYTES - streamStart;
    assert(boundary > 2 && boundary + 3 < posting.positions.size());
    index.reads.clear();
    assert(cached.ReadBytes(entry.block, PostingStream::Positions, boundary - 2, 5, bytes));
    assert(bytes == std::vector<uint8_t>(posting.positions.begin() + boundary - 2,
        posting.positions.begin() + boundary + 3));
    assert(index.reads.size() == 3);  // Header plus the two payload pages.
    index.reads.clear();
    assert(cached.ReadBytes(entry.block, PostingStream::Positions, boundary + 2, 1, bytes));
    assert(bytes.size() == 1 && bytes[0] == posting.positions[boundary + 2] && index.reads.empty());
    assert(cached.ReadBytes(entry.block, PostingStream::Positions, boundary - 1, 1, bytes));
    assert(bytes.size() == 1 && bytes[0] == posting.positions[boundary - 1] && index.reads.size() == 1);
}

static void TestPackedPositionObjects()
{
    TestRelation index = {};
    index.rd_node.relNode = 10;
    InitPositionStorage(&index);
    const StorageRoot root = ReadPositionRoot(&index);

    const std::vector<uint8_t> left(50, 0x12), right(50, 0x34), replacement(50, 0x56);
    const StorageExtent first = WritePositionDirectory(&index, left);
    const StorageExtent second = WritePositionDirectory(&index, right);
    assert(first.firstBlock == second.firstBlock && first.firstSlot != 0 && second.firstSlot != 0 &&
        first.firstSlot != second.firstSlot);
    assert(RelationGetNumberOfBlocks(&index) == 2 && index.wal.back() == first.firstBlock);
    assert(ReadPositionRoot(&index).generation == root.generation);

    const auto originalWalSize = index.wal.size();
    assert(!ReplacePositionDirectorySlot(&index, first, std::vector<uint8_t>(51, 0)));
    assert(index.wal.size() == originalWalSize);
    assert(ReplacePositionDirectorySlot(&index, first, replacement));
    assert(index.wal.size() == originalWalSize + 1 && index.wal.back() == first.firstBlock);
    std::vector<uint8_t> bytes;
    ScanCounters counters = {};
    ReadPositionDirectory(&index, StorageRoot{0, first, index.rd_node}, bytes, &counters);
    assert(bytes == replacement && counters.directoryPageAccesses == 1);
    ReadPositionDirectory(&index, StorageRoot{0, second, index.rd_node}, bytes, &counters);
    assert(bytes == right && counters.directoryPageAccesses == 2);

    PostingBlockData one, two;
    assert(EncodePostingBlock({BlockPosting{22, 30, {1, 12, 13}}}, &one));
    assert(EncodePostingBlock({BlockPosting{5, 21, {3, 10}}}, &two));
    BlockDirectoryEntry firstPosting, secondPosting;
    WritePositionPostingBlock(&index, one, firstPosting);
    WritePositionPostingBlock(&index, two, secondPosting);
    assert(PositionAddressBlock(firstPosting.block) == first.firstBlock);
    assert(PositionAddressBlock(secondPosting.block) == first.firstBlock);
    assert(PositionAddressSlot(firstPosting.block) != PositionAddressSlot(secondPosting.block));
    assert(RelationGetNumberOfBlocks(&index) == 2);

    RelationPostingSource source(&index, &counters);
    assert(source.ReadBytes(firstPosting.block, PostingStream::Positions, 0, one.positions.size(), bytes));
    assert(bytes == one.positions);
    assert(source.ReadBytes(secondPosting.block, PostingStream::Stats, 0, two.stats.size(), bytes));
    assert(bytes == two.stats);
    assert(source.ReadBytes(secondPosting.block, PostingStream::Keys, 0, two.keys.size(), bytes));
    assert(bytes == two.keys);
    assert(source.ReadBytes(firstPosting.block, PostingStream::Positions, 1, 1, bytes));
    assert(bytes == std::vector<uint8_t>{one.positions[1]});
    assert(!source.ReadBytes(firstPosting.block, PostingStream::Positions, one.positions.size(), 1, bytes));

    PositionPageMap live = {};
    assert(InitPositionPageMap(&index, live));
    MarkPositionDirectoryExtent(&index, live, first);
    MarkPositionPostingExtent(&index, live, firstPosting);
    MarkPositionPostingExtent(&index, live, secondPosting);
    index.reuseEnabled = true;
    index.reclaimLock = true;
    assert(SweepPositionPages(&index, live) == 0);
    pfree(live.live);
}

static void TestVarBlockBlob()
{
    TestRelation index = {};
    index.rd_node.relNode = 10;
    const std::vector<uint8_t> left{20, 21, 22}, right{40, 41, 42};
    const ItemPointerData ordinary = VarBlockAllocFirstChunk(&index, MAIN_FORKNUM, 0, false);
    const ItemPointerData single = VarBlockWriteImmutable(&index, MAIN_FORKNUM, left.data(), left.size(), 300);
    const ItemPointerData other = VarBlockWriteImmutable(&index, MAIN_FORKNUM, right.data(), right.size());
    assert(ItemPointerGetBlockNumber(&ordinary) != ItemPointerGetBlockNumber(&single));
    assert(ItemPointerGetBlockNumber(&single) == ItemPointerGetBlockNumber(&other));
    assert(ItemPointerGetOffsetNumber(&single) != ItemPointerGetOffsetNumber(&other));

    std::vector<uint8_t> read(2);
    uint64 visits = 0;
    assert(VarBlockReadImmutable(&index, MAIN_FORKNUM, &single, 1, read.size(), read.data(), &visits));
    assert((read == std::vector<uint8_t>{21, 22}) && visits == 1);
    ItemPointerData missing;
    ItemPointerSet(&missing, ItemPointerGetBlockNumber(&single), 100);
    assert(!VarBlockReadImmutable(&index, MAIN_FORKNUM, &missing, 0, read.size(), read.data()));
    assert(!VarBlockReadImmutable(&index, MAIN_FORKNUM, &ordinary, 0, read.size(), read.data()));

    const std::vector<uint8_t> larger(300, 0x7f);
    assert(VarBlockReplaceBlob(&index, MAIN_FORKNUM, &single, larger.data(), left.size(), larger.size()));
    assert(!VarBlockReplaceBlob(&index, MAIN_FORKNUM, &single, right.data(), left.size(), right.size()));
    const std::vector<uint8_t> tooLarge(512, 0x3f);
    assert(!VarBlockReplaceBlob(&index, MAIN_FORKNUM, &single, tooLarge.data(), larger.size(), tooLarge.size()));
    read.resize(larger.size());
    assert(VarBlockReadImmutable(&index, MAIN_FORKNUM, &single, 0, read.size(), read.data()) && read == larger);
    read.resize(right.size());
    assert(VarBlockReadImmutable(&index, MAIN_FORKNUM, &other, 0, read.size(), read.data()) && read == right);

    constexpr Size boundary = VAR_BLOCK_LEVEL4_SIZE - sizeof(VarBlockChunkHeader);
    std::vector<uint8_t> linked(boundary + 9);
    for (Size i = 0; i < linked.size(); ++i) {
        linked[i] = static_cast<uint8_t>(i % 251);
    }
    const auto before = index.wal.size();
    const ItemPointerData chain = VarBlockWriteImmutable(&index, MAIN_FORKNUM, linked.data(), linked.size());
    assert(index.wal.size() == before + 2 && index.wal.back() == ItemPointerGetBlockNumber(&chain));
    read.resize(7);
    visits = 0;
    assert(VarBlockReadImmutable(&index, MAIN_FORKNUM, &chain, boundary - 3, read.size(), read.data(), &visits));
    assert(visits == 2 && std::equal(read.begin(), read.end(), linked.begin() + boundary - 3));
    assert(!VarBlockReplaceBlob(&index, MAIN_FORKNUM, &chain, left.data(), boundary, left.size()));

    const auto beforeRelease = index.wal.size();
    const auto beforeRefresh = index.refreshedFreeSpace.size();
    assert(!VarBlockFreeImmutable(&index, MAIN_FORKNUM, &chain, boundary));
    assert(index.wal.size() == beforeRelease);
    assert(VarBlockFreeImmutable(&index, MAIN_FORKNUM, &chain, linked.size()));
    assert(index.wal.size() == beforeRelease + 2 && index.refreshedFreeSpace.size() == beforeRefresh + 2);
    assert(!VarBlockReadImmutable(&index, MAIN_FORKNUM, &chain, 0, read.size(), read.data()));
    read.resize(right.size());
    assert(VarBlockReadImmutable(&index, MAIN_FORKNUM, &other, 0, read.size(), read.data()) && read == right);
}

static void TestCompactPositionPostings()
{
    TestRelation index = {};
    index.rd_node.relNode = 10;
    InitPositionStorage(&index);

    BlockPosting row = {1, 1200, {}};
    for (uint64_t position = 0; position < row.documentLength; ++position) {
        row.positions.push_back(position);
    }
    PostingBlockData posting;
    assert(EncodePostingBlock({row}, &posting));
    std::vector<uint8_t> payload(posting.header.begin(), posting.header.end());
    for (const auto* stream : {&posting.keys, &posting.stats, &posting.positions}) {
        payload.insert(payload.end(), stream->begin(), stream->end());
    }
    const ItemPointerData legacy = VarBlockWriteImmutable(&index, MAIN_FORKNUM, payload.data(), payload.size());
    const BlockNumber block = ItemPointerGetBlockNumber(&legacy);
    BlockDirectoryEntry first, second;
    WritePositionPostingBlock(&index, posting, first);
    WritePositionPostingBlock(&index, posting, second);
    assert(RelationGetNumberOfBlocks(&index) == 2);
    assert(PositionAddressBlock(first.block) == block && PositionAddressBlock(second.block) == block);
    assert(PositionAddressSlot(first.block) != PositionAddressSlot(second.block));

    Page page = index.pages[block].data();
    assert(ItemIdGetLength(PageGetItemId(page, ItemPointerGetOffsetNumber(&legacy))) == VAR_BLOCK_LEVEL3_SIZE);
    assert(ItemIdGetLength(PageGetItemId(page, PositionAddressSlot(first.block))) ==
        MAXALIGN(sizeof(VarBlockChunkHeader) + payload.size()));

    ItemPointerData compact;
    ItemPointerSet(&compact, block, PositionAddressSlot(first.block));
    assert(!VarBlockReplaceBlob(&index, MAIN_FORKNUM, &compact, payload.data(), payload.size(), payload.size()));
    std::vector<uint8_t> read(payload.size());
    assert(VarBlockReadImmutable(&index, MAIN_FORKNUM, &legacy, 0, read.size(), read.data()) && read == payload);
    RelationPostingSource source(&index);
    assert(source.ReadBytes(second.block, PostingStream::Positions, 0, posting.positions.size(), read));
    assert(read == posting.positions);
}

static void TestSweepAndReuse()
{
    TestRelation index = {};
    index.rd_node.relNode = 10;
    InitPositionStorage(&index);
    const std::vector<uint8_t> directory(2 * BLCKSZ + 3, 71);
    const StorageExtent liveDirectory = WritePositionDirectory(&index, directory);
    const auto postingFirst = RelationGetNumberOfBlocks(&index);
    assert(postingFirst > liveDirectory.firstBlock + 1);

    BlockPosting row = {1, 24000, {}};
    for (uint64_t position = 0; position < row.documentLength; ++position) {
        row.positions.push_back(position);
    }
    PostingBlockData posting;
    assert(EncodePostingBlock({row}, &posting));
    BlockDirectoryEntry livePosting;
    WritePositionPostingBlock(&index, posting, livePosting);
    assert(livePosting.block == postingFirst);
    const auto firstUnreachable = RelationGetNumberOfBlocks(&index);
    assert(firstUnreachable > postingFirst + 1);

    StorageRoot liveRoot;
    assert(TryPublishPositionRoot(&index, ReadPositionRoot(&index), liveDirectory, &liveRoot));
    const auto livePages = index.pages;
    const StorageExtent unpublished = WritePositionDirectory(&index, directory);
    assert(unpublished.firstBlock == firstUnreachable);

    // A stale FSM hint cannot recycle an occupied continuation of a posting.
    index.reuseEnabled = true;
    RecordFreeIndexPage(&index, postingFirst + 1);
    const auto beforeStale = RelationGetNumberOfBlocks(&index);
    const std::vector<uint8_t> small(64, 12);
    assert(WritePositionDirectory(&index, small, nullptr, false).firstBlock == beforeStale);
    assert(std::equal(livePages.begin(), livePages.end(), index.pages.begin()));

    PositionPageMap map = {};
    assert(InitPositionPageMap(&index, map));
    MarkPositionDirectoryExtent(&index, map, liveRoot.directory);
    MarkPositionPostingExtent(&index, map, livePosting);
    const BlockNumber beforeSweep = RelationGetNumberOfBlocks(&index);
    assert(SweepPositionPages(&index, map) == 0);
    index.reclaimLock = true;
    assert(SweepPositionPages(&index, map) == beforeSweep - firstUnreachable);
    index.reclaimLock = false;
    pfree(map.live);
    assert(std::equal(livePages.begin(), livePages.end(), index.pages.begin()));

    const StorageExtent reused = WritePositionDirectory(&index, small, nullptr, false);
    assert(reused.firstBlock >= firstUnreachable && reused.firstBlock < beforeSweep);
    assert(RelationGetNumberOfBlocks(&index) == beforeSweep);
    std::vector<uint8_t> output;
    ReadPositionDirectory(&index, StorageRoot{0, reused, index.rd_node}, output);
    assert(output == small);

    assert(GetPageWithFreeSpace(&index, BLCKSZ / 2) != InvalidBlockNumber);
    size_t beforeReuseWal = index.wal.size();
    BlockNumber beforeReuse = RelationGetNumberOfBlocks(&index);
    StorageExtent reusedExtent = WritePositionDirectory(&index, directory);
    if (reusedExtent.firstBlock == beforeReuse) {
        // A cold cursor can start past the free extent. The next pass wraps
        // to block 1 and must find the whole run without extending again.
        beforeReuseWal = index.wal.size();
        beforeReuse = RelationGetNumberOfBlocks(&index);
        reusedExtent = WritePositionDirectory(&index, directory);
    }
    assert(reusedExtent.firstBlock == firstUnreachable);
    assert(RelationGetNumberOfBlocks(&index) == beforeReuse);
    assert(GetPageWithFreeSpace(&index, BLCKSZ / 2) == InvalidBlockNumber);
    for (BlockNumber block = firstUnreachable; block < reused.firstBlock; ++block) {
        assert(index.wal.at(beforeReuseWal + block - firstUnreachable) == block);
    }
    ReadPositionDirectory(&index, StorageRoot{0, reusedExtent, index.rd_node}, output);
    assert(output == directory);
    ReadPositionDirectory(&index, liveRoot, output);
    assert(output == directory);
    RelationPostingSource source(&index);
    assert(source.ReadBytes(livePosting.block, PostingStream::Positions, 0, posting.positions.size(), output));
    assert(output == posting.positions);
}

static void TestWriteBudget()
{
    TestRelation index = {};
    index.rd_node.relNode = 10;
    InitPositionStorage(&index);
    PositionIOBudget budget(2);
    const std::vector<uint8_t> small(64, 19);
    WritePositionDirectory(&index, small, &budget);
    const auto before = index.pages.size();
    const auto walBefore = index.wal.size();
    const size_t biggerThanPage = BLCKSZ;
    try {
        WritePositionDirectory(&index, std::vector<uint8_t>(biggerThanPage, 7), &budget);
        assert(false);
    } catch (const PositionIOBudgetExceeded&) {
        assert(index.pages.size() == before && index.wal.size() == walBefore && !index.extensionLock);
    }
}

static void TestExtentAllocationAndPublication()
{
    TestRelation index = {};
    InitPositionStorage(&index);
    const StorageRoot empty = ReadPositionRoot(&index);
    const std::vector<uint8_t> directory(2 * PAYLOAD_BYTES + 1, 0x51);
    const auto extent = WritePositionDirectory(&index, directory);
    assert(extent.firstBlock == 1 && extent.firstSlot == 0);
    assert(index.pages.size() == 4 && index.checkedSpace == 4 * BLCKSZ);
    assert((index.wal == std::vector<BlockNumber>{0, 1, 2, 3}));
    assert((index.walUnderExtensionLock == std::vector<bool>{true, false, false, false}));
    assert(!index.extensionLock);
    StorageRoot published;
    assert(TryPublishPositionRoot(&index, empty, extent, &published));
    assert((index.wal == std::vector<BlockNumber>{0, 1, 2, 3, 0}));
    std::vector<uint8_t> read;
    ReadPositionDirectory(&index, published, read);
    assert(read == directory);

    // Requests above 7.0's reservation limit retain the extension lock
    // through the intermediate WAL records.
    const std::vector<uint8_t> largeDirectory(MAX_GENERIC_XLOG_PAGES * PAYLOAD_BYTES + 1, 0x52);
    const auto fallback = WritePositionDirectory(&index, largeDirectory);
    assert(fallback.firstBlock == 4 && index.pages.size() == 9 && index.checkedSpace == 9 * BLCKSZ);
    assert(!index.extensionLock);
    assert((index.wal == std::vector<BlockNumber>{0, 1, 2, 3, 0, 4, 5, 6, 7, 8}));
    assert((index.walUnderExtensionLock == std::vector<bool>{
        true, false, false, false, false, true, true, true, true, false}));
    ReadPositionDirectory(&index, StorageRoot{0, fallback, index.rd_node}, read);
    assert(read == largeDirectory);
}

static void TestBuildStorageSkipsOnlineWal()
{
    TestRelation index = {};
    InitPositionStorage(&index);
    const std::vector<uint8_t> directory(61, 0x7e);
    const auto packed = WritePositionDirectory(&index, directory, nullptr, true, true);
    assert(packed.firstSlot != 0);
    PostingBlockData posting;
    assert(EncodePostingBlock({BlockPosting{22, 30, {1, 12, 13}}}, &posting));
    BlockDirectoryEntry entry;
    WritePositionPostingBlock(&index, posting, entry, nullptr, true);
    // The first blob initialized a fresh page; the second reused its free slot.
    assert(PositionAddressBlock(entry.block) == packed.firstBlock);
    assert(PositionAddressSlot(entry.block) != packed.firstSlot);
    assert((index.dirtied == std::vector<BlockNumber>{packed.firstBlock, packed.firstBlock}));
    const std::vector<uint8_t> largeDirectory(2 * PAYLOAD_BYTES + 1, 0x53);
    const auto extent = WritePositionDirectory(&index, largeDirectory, nullptr, true, true);
    assert(extent.firstSlot == 0 && index.dirtied.size() == 5);
    assert(index.wal == std::vector<BlockNumber>{POSITION_STORAGE_META_BLOCK});

    std::vector<uint8_t> read;
    ReadPositionDirectory(&index, StorageRoot{0, packed, index.rd_node}, read);
    assert(read == directory);
    ReadPositionDirectory(&index, StorageRoot{0, extent, index.rd_node}, read);
    assert(read == largeDirectory);
    RelationPostingSource source(&index);
    assert(source.ReadBytes(entry.block, PostingStream::Positions, 0, posting.positions.size(), read));
    assert(read == posting.positions);
}

static void TestRetiredBlobRelease()
{
    TestRelation index = {};
    InitPositionStorage(&index);
    const std::vector<uint8_t> retired(6500, 0x42);
    const std::vector<uint8_t> kept(1000, 0x17);
    const auto dead = VarBlockWriteCompact(&index, MAIN_FORKNUM, retired.data(), retired.size());
    const auto live = VarBlockWriteImmutable(&index, MAIN_FORKNUM, kept.data(), kept.size());
    const BlockNumber block = ItemPointerGetBlockNumber(&dead);
    assert(block == ItemPointerGetBlockNumber(&live));
    const auto pageCount = index.pages.size();
    const auto oldPage = index.pages[block];
    const auto oldWal = index.wal.size();

    assert(!VarBlockFreeImmutable(&index, MAIN_FORKNUM, &dead, retired.size() - 1));
    index.conditionalBufferLock = false;
    assert(!VarBlockFreeImmutable(&index, MAIN_FORKNUM, &dead, retired.size()));
    index.conditionalBufferLock = true;
    assert(index.pages[block] == oldPage && index.wal.size() == oldWal);

    const StorageExtent extent{block, static_cast<uint32_t>(retired.size()), ItemPointerGetOffsetNumber(&dead)};
    EnqueuePositionRetired(&index, {extent});
    std::vector<StorageExtent> pending;
    PopPositionRetired(&index, 1, pending);
    assert(pending.size() == 1 && pending[0].firstSlot == extent.firstSlot);
    const auto beforeRefresh = index.refreshedFreeSpace.size();
    assert(VarBlockFreeImmutable(&index, MAIN_FORKNUM, &dead, pending[0].byteSize));
    assert(index.refreshedFreeSpace.size() == beforeRefresh + 1 && index.refreshedFreeSpace.back() == block);
    assert(index.wal.size() == oldWal + 3 && index.wal[oldWal] == POSITION_STORAGE_META_BLOCK &&
        index.wal[oldWal + 1] == POSITION_STORAGE_META_BLOCK && index.wal[oldWal + 2] == block);
    std::vector<uint8_t> read(kept.size());
    assert(!VarBlockReadImmutable(&index, MAIN_FORKNUM, &dead, 0, read.size(), read.data()));
    assert(VarBlockReadImmutable(&index, MAIN_FORKNUM, &live, 0, read.size(), read.data()) && read == kept);
    assert(!VarBlockFreeImmutable(&index, MAIN_FORKNUM, &dead, retired.size()));

    const std::vector<uint8_t> newBlob(retired.size(), 0x56);
    const auto replacement = VarBlockWriteCompact(&index, MAIN_FORKNUM, newBlob.data(), newBlob.size());
    assert(ItemPointerGetBlockNumber(&replacement) == block && index.pages.size() == pageCount);
    assert(ItemPointerGetOffsetNumber(&replacement) == extent.firstSlot);
    assert(VarBlockReadImmutable(&index, MAIN_FORKNUM, &live, 0, read.size(), read.data()) && read == kept);
    read.resize(newBlob.size());
    assert(VarBlockReadImmutable(&index, MAIN_FORKNUM, &replacement, 0, read.size(), read.data()) && read == newBlob);
}

static void TestDirectoryCompareReplace()
{
    TestRelation index = {};
    InitPositionStorage(&index);
    const std::vector<uint8_t> initial(1008, 0x31);
    const StorageExtent extent = WritePositionDirectory(&index, initial);
    const StorageRoot view{0, extent, index.rd_node};
    const auto initialWal = index.wal.size();
    std::vector<uint8_t> first = initial;
    first[99] = 0x42;
    assert(CompareReplacePositionDirectorySlot(&index, extent, initial, first));
    assert(index.wal.size() == initialWal + 1);
    std::vector<uint8_t> read;
    ReadPositionDirectory(&index, view, read);
    assert(read == first);

    // A second writer must not overwrite the successful update with its
    // stale snapshot. A failed comparison neither modifies data nor emits WAL.
    std::vector<uint8_t> second = initial;
    second[125] = 0x53;
    assert(!CompareReplacePositionDirectorySlot(&index, extent, initial, second));
    assert(index.wal.size() == initialWal + 1);
    ReadPositionDirectory(&index, view, read);
    assert(read == first);
    second = first;
    second[125] = 0x53;
    assert(CompareReplacePositionDirectorySlot(&index, extent, read, second));
    assert(index.wal.size() == initialWal + 2);
    assert(!CompareReplacePositionDirectorySlot(&index, extent, std::vector<uint8_t>(1), second));
    assert(!CompareReplacePositionDirectorySlot(&index, extent, second, std::vector<uint8_t>(1)));
    ReadPositionDirectory(&index, view, read);
    assert(read == second && index.wal.size() == initialWal + 2);
}

static void TestRetiredQueueWrap()
{
    TestRelation index = {};
    InitPositionStorage(&index);
    const StorageRoot oldRoot = ReadPositionRoot(&index);
    assert(oldRoot.retiredCount == 0);
    const StorageExtent directory = WritePositionDirectory(&index, std::vector<uint8_t>{1, 2}, nullptr, false);

    std::vector<StorageExtent> initial;
    initial.emplace_back(4, 100);  // An unpacked extent is not a queue candidate.
    for (BlockNumber n = 10; n < 510; ++n) {
        initial.emplace_back(n, 100, 1);
    }
    initial.emplace_back(10, 100, 1);
    EnqueuePositionRetired(&index, initial);
    assert(IsPositionStorage(&index));
    assert(ReadPositionRoot(&index).retiredCount == 500);
    StorageRoot published;
    assert(TryPublishPositionRoot(&index, oldRoot, directory, &published) && published.retiredCount == 500);

    std::vector<StorageExtent> popped;
    PopPositionRetired(&index, 490, popped);
    assert(popped.size() == 490 && popped.front().firstBlock == 10 && popped.back().firstBlock == 499);
    std::vector<StorageExtent> overflow;
    for (BlockNumber n = 510; n < 1120; ++n) {
        overflow.emplace_back(n, 100, 1);
    }
    EnqueuePositionRetired(&index, overflow);
    assert(ReadPositionRoot(&index).retiredCount == 512);
    PopPositionRetired(&index, 512, popped);
    assert(popped.size() == 512);
    for (size_t i = 0; i < popped.size(); ++i) {
        assert(popped[i].firstBlock == 500 + i);
    }
    const auto root = ReadPositionRoot(&index);
    assert(root.retiredCount == 0 && root.generation == published.generation);
    PopPositionRetired(&index, 10, popped);
    assert(popped.empty());
}

int main()
{
    TestRootPublication();
    TestSelectiveReads();
    TestPackedPositionObjects();
    TestVarBlockBlob();
    TestCompactPositionPostings();
    TestSweepAndReuse();
    TestWriteBudget();
    TestExtentAllocationAndPublication();
    TestBuildStorageSkipsOnlineWal();
    TestRetiredBlobRelease();
    TestDirectoryCompareReplace();
    TestRetiredQueueWrap();
    return 0;
}
