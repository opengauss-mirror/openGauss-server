/*
 * Copyright (c) 2026 Huawei Technologies Co., Ltd.
 * openGauss is licensed under Mulan PSL v2.
 * http://license.coscl.org.cn/MulanPSL2
 */

#include "postgres.h"

#include <exception>

#include "access/datavec/bm25.h"
#include "access/datavec/bm25_position_storage.h"
#include "access/datavec/bm25_position_owner.h"
#include "access/datavec/varblock.h"
#include "access/generic_xlog.h"
#include "commands/tablespace.h"
#include "knl/knl_variable.h"
#include "miscadmin.h"
#include "storage/buf/bufmgr.h"
#include "storage/buf/bufpage.h"
#include "storage/indexfsm.h"
#include "storage/freespace.h"
#include "storage/lmgr.h"
#include "utils/memutils.h"

namespace bm25_position {
namespace {

// Both metadata and extent prefixes use fixed-size little-endian fields.
constexpr uint32_t STORAGE_MAGIC = 0x53353242;  // B25S
constexpr uint32_t STORAGE_VERSION = 1;
enum class PageKind : uint32_t { Meta = 1, Directory = 2, Posting = 3, Free = 4, BucketHeads = 5 };
constexpr Size FREE_BYTES = 12;
constexpr Size PREFIX_BYTES = 24;
constexpr Size META_BYTES = 28;
constexpr uint32_t RETIRED_CAPACITY = 512;
constexpr Size RETIRED_COUNT_OFFSET = META_BYTES;
constexpr Size RETIRED_HEAD_OFFSET = RETIRED_COUNT_OFFSET + sizeof(uint32_t);
constexpr Size RETIRED_ENTRIES_OFFSET = RETIRED_HEAD_OFFSET + sizeof(uint32_t);
constexpr Size RETIRED_REF_BYTES = directory_detail::SLOTTED_REF_BYTES;
constexpr Size RETIRED_META_BYTES = MAXALIGN(RETIRED_ENTRIES_OFFSET + RETIRED_CAPACITY * RETIRED_REF_BYTES);
static_assert(MAXALIGN(SizeOfPageHeaderData) + RETIRED_META_BYTES <= BLCKSZ, "retired queue must fit on metapage");
// Append the corpus extension after the unchanged retirement ring. Legacy
// metapages remain readable, and a directory publication preserves its layout.
constexpr uint32_t CORPUS_MAGIC = 0x43533242;  // B2SC
constexpr uint32_t CORPUS_VERSION = 1;
constexpr uint64_t CORPUS_MAX_GENERATION = static_cast<uint64_t>(INT64_MAX);
constexpr Size CORPUS_OFFSET = RETIRED_META_BYTES;
constexpr Size CORPUS_DOCUMENTS_OFFSET = CORPUS_OFFSET + 8;
constexpr Size CORPUS_TERMS_OFFSET = CORPUS_DOCUMENTS_OFFSET + sizeof(uint64_t);
constexpr Size CORPUS_GENERATION_OFFSET = CORPUS_TERMS_OFFSET + sizeof(uint64_t);
constexpr Size CORPUS_META_BYTES = CORPUS_GENERATION_OFFSET + sizeof(uint64_t);
static_assert(MAXALIGN(SizeOfPageHeaderData) + CORPUS_META_BYTES <= BLCKSZ,
    "corpus counts and retirement queue must fit on metapage");
constexpr Size BUCKET_HEAD_PREFIX_BYTES = 12;
constexpr Size BUCKET_HEAD_REF_BYTES = directory_detail::SLOTTED_REF_BYTES;
constexpr Size BUCKET_HEAD_BYTES = BUCKET_HEAD_PREFIX_BYTES + POSITION_DIRECTORY_BUCKETS * BUCKET_HEAD_REF_BYTES;
static_assert(MAXALIGN(SizeOfPageHeaderData) + BUCKET_HEAD_BYTES <= BLCKSZ, "bucket heads must fit on one page");
constexpr Size PAYLOAD_BYTES = BLCKSZ - MAXALIGN(SizeOfPageHeaderData) - PREFIX_BYTES;
constexpr Size MAX_POSTING_BYTES = BM25_POSITION_MAX_BLOCK_BYTES;
constexpr Size MAX_REACHABILITY_MAP_BYTES = 32 * 1024 * 1024;
constexpr Size MAX_PACKED_BYTES = VAR_BLOCK_LEVEL4_SIZE - sizeof(VarBlockChunkHeader);
constexpr uint32 MAX_POSITION_EXTENSION_PINS = 64;
// A long key can use an ordinary directory extent without bloating token pages.
constexpr Size POSITION_TOKEN_INLINE_BYTES = 1024;
constexpr Size POSITION_TOKEN_HEADER_BYTES = 14;

struct PositionBucketLinks {
    BlockNumber head = InvalidBlockNumber;
    BlockNumber tail = InvalidBlockNumber;
};

struct BytePart {
    const uint8_t* data;
    Size size;
};

static void WriteHeaderField(uint8_t* data, Size offset, uint32_t value)
{
    block_detail::WriteFixed(data + offset, sizeof(uint32_t), value);
}

static uint32_t ReadHeaderField(const uint8_t* data, Size offset)
{
    return static_cast<uint32_t>(block_detail::ReadFixed(data + offset, sizeof(uint32_t)));
}

static void SetHeader(Page page, PageKind kind, Size contentSize)
{
    uint8_t* content = reinterpret_cast<uint8_t*>(PageGetContents(page));
    WriteHeaderField(content, 0, STORAGE_MAGIC);
    WriteHeaderField(content, 4, STORAGE_VERSION);
    WriteHeaderField(content, 8, static_cast<uint32_t>(kind));
    Assert(MAXALIGN(SizeOfPageHeaderData) + contentSize <= BLCKSZ);
    reinterpret_cast<PageHeader>(page)->pd_lower =
        static_cast<uint16_t>(MAXALIGN(SizeOfPageHeaderData) + contentSize);
}

static bool ValidatePageHeader(Page page, PageKind kind, Size contentSize)
{
    const PageHeader header = reinterpret_cast<PageHeader>(page);
    if (PageIsNew(page) || PageGetPageSize(page) != BLCKSZ || header->pd_upper != BLCKSZ ||
        header->pd_special != BLCKSZ ||
        header->pd_lower != MAXALIGN(SizeOfPageHeaderData) + contentSize ||
        GetPageHeaderSize(page) != SizeOfPageHeaderData) {
        return false;
    }
    const uint8_t* content = reinterpret_cast<const uint8_t*>(PageGetContents(page));
    return ReadHeaderField(content, 0) == STORAGE_MAGIC &&
        ReadHeaderField(content, 4) == STORAGE_VERSION &&
        ReadHeaderField(content, 8) == static_cast<uint32_t>(kind);
}

static void InvalidStorage(Relation index, BlockNumber block)
{
    ereport(ERROR, (errcode(ERRCODE_INDEX_CORRUPTED),
        errmsg("invalid BM25 position data on block %u of index \"%s\"", block, RelationGetRelationName(index))));
}

static void CheckPermanentStorage(Relation index)
{
    if (!RelationIsPermanent(index) || RelationUsesLocalBuffers(index)) {
        ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
            errmsg("BM25 position storage requires a permanent index")));
    }
}

static bool IsValidExtent(const StorageExtent& extent, Size maximum)
{
    if (extent.firstBlock == POSITION_STORAGE_META_BLOCK || extent.firstBlock == InvalidBlockNumber ||
        extent.byteSize == 0 || extent.byteSize > maximum) {
        return false;
    }
    return extent.firstSlot != 0 ? extent.byteSize <= MAX_PACKED_BYTES :
        static_cast<uint64_t>(extent.firstBlock) + (extent.byteSize - 1) / PAYLOAD_BYTES <= MaxBlockNumber;
}

static bool IsEmptyDirectory(const StorageExtent& extent)
{
    return extent.firstBlock == InvalidBlockNumber && extent.byteSize == 0 && extent.firstSlot == 0;
}

static bool IsValidRetiredExtent(const StorageExtent& extent)
{
    return extent.firstSlot > 0 && extent.firstSlot <= MaxOffsetNumber && IsValidExtent(extent, MAX_PACKED_BYTES);
}

static bool HasCorpusMeta(Page page)
{
    return ValidatePageHeader(page, PageKind::Meta, CORPUS_META_BYTES);
}

static bool HasRetiredMeta(Page page)
{
    return ValidatePageHeader(page, PageKind::Meta, RETIRED_META_BYTES) || HasCorpusMeta(page);
}

static bool ValidCorpusCounts(uint64_t documents, uint64_t totalTerms)
{
    return totalTerms >= documents && (documents != 0 || totalTerms == 0);
}

static bool DecodeCorpusMeta(Page page, PositionCorpusStats& result)
{
    if (!HasCorpusMeta(page)) {
        return false;
    }
    const auto* content = reinterpret_cast<const uint8_t*>(PageGetContents(page));
    if (ReadHeaderField(content, CORPUS_OFFSET) != CORPUS_MAGIC ||
        ReadHeaderField(content, CORPUS_OFFSET + 4) != CORPUS_VERSION) {
        return false;
    }
    PositionCorpusStats decoded;
    decoded.documents = block_detail::ReadFixed(content + CORPUS_DOCUMENTS_OFFSET, sizeof(uint64_t));
    decoded.totalTerms = block_detail::ReadFixed(content + CORPUS_TERMS_OFFSET, sizeof(uint64_t));
    decoded.generation = block_detail::ReadFixed(content + CORPUS_GENERATION_OFFSET, sizeof(uint64_t));
    if (decoded.generation == 0 || decoded.generation > CORPUS_MAX_GENERATION ||
        !ValidCorpusCounts(decoded.documents, decoded.totalTerms)) {
        return false;
    }
    decoded.available = true;
    result = decoded;
    return true;
}

static void SetCorpusMeta(Page page, uint64_t documents, uint64_t totalTerms, uint64_t generation)
{
    auto* content = reinterpret_cast<uint8_t*>(PageGetContents(page));
    if (!HasRetiredMeta(page)) {
        // A newly initialized root has no retirement ring. Its initial extension
        // starts an empty ring; extended roots retain all 512 entries verbatim.
        std::fill(content + META_BYTES, content + RETIRED_META_BYTES, 0);
    }
    SetHeader(page, PageKind::Meta, CORPUS_META_BYTES);
    WriteHeaderField(content, CORPUS_OFFSET, CORPUS_MAGIC);
    WriteHeaderField(content, CORPUS_OFFSET + 4, CORPUS_VERSION);
    block_detail::WriteFixed(content + CORPUS_DOCUMENTS_OFFSET, sizeof(uint64_t), documents);
    block_detail::WriteFixed(content + CORPUS_TERMS_OFFSET, sizeof(uint64_t), totalTerms);
    block_detail::WriteFixed(content + CORPUS_GENERATION_OFFSET, sizeof(uint64_t), generation);
}

static bool AddCorpusDelta(uint64_t current, int64_t delta, uint64_t& result)
{
    if (delta >= 0) {
        const auto amount = static_cast<uint64_t>(delta);
        if (amount > UINT64_MAX - current) {
            return false;
        }
        result = current + amount;
    } else {
        // Negating INT64_MIN would overflow before its conversion to uint64.
        const auto amount = static_cast<uint64_t>(-(delta + 1)) + 1;
        if (amount > current) {
            return false;
        }
        result = current - amount;
    }
    return true;
}

static Size RetiredEntryOffset(uint32_t head, uint32_t ordinal)
{
    return RETIRED_ENTRIES_OFFSET + ((head + ordinal) % RETIRED_CAPACITY) * RETIRED_REF_BYTES;
}

static StorageExtent ReadRetiredEntry(const uint8_t* content, uint32_t head, uint32_t ordinal)
{
    const uint8_t* entry = content + RetiredEntryOffset(head, ordinal);
    return StorageExtent(ReadHeaderField(entry, 0), ReadHeaderField(entry, 4),
        static_cast<uint16_t>(block_detail::ReadFixed(entry + 8, sizeof(uint16_t))));
}

static void SetMeta(Page page, uint64_t generation, const StorageExtent& extent)
{
    const Size bytes = HasCorpusMeta(page) ? CORPUS_META_BYTES : HasRetiredMeta(page) ? RETIRED_META_BYTES : META_BYTES;
    SetHeader(page, PageKind::Meta, bytes);
    uint8_t* content = reinterpret_cast<uint8_t*>(PageGetContents(page));
    WriteHeaderField(content, 12, extent.firstBlock);
    WriteHeaderField(content, 16, extent.byteSize);
    block_detail::WriteFixed(content + 20, sizeof(uint64_t), generation);
}

static bool DecodeMeta(Page page, StorageRoot& result)
{
    const bool hasRetired = HasRetiredMeta(page);
    if (!hasRetired && !ValidatePageHeader(page, PageKind::Meta, META_BYTES)) {
        return false;
    }
    const uint8_t* content = reinterpret_cast<const uint8_t*>(PageGetContents(page));
    result.retiredCount = hasRetired ? ReadHeaderField(content, RETIRED_COUNT_OFFSET) : 0;
    if (result.retiredCount > RETIRED_CAPACITY ||
        (hasRetired && ReadHeaderField(content, RETIRED_HEAD_OFFSET) >= RETIRED_CAPACITY)) {
        return false;
    }
    PositionCorpusStats stats;
    if (HasCorpusMeta(page) && !DecodeCorpusMeta(page, stats)) {
        return false;
    }
    result.directory = StorageExtent(ReadHeaderField(content, 12), ReadHeaderField(content, 16));
    result.generation = block_detail::ReadFixed(content + 20, sizeof(uint64_t));
    return IsEmptyDirectory(result.directory) ||
        (result.generation != 0 && IsValidExtent(result.directory, POSITION_STORAGE_MAX_DIRECTORY_BYTES));
}

static Buffer ReadPositionBuffer(Relation index, BlockNumber block, int lockMode)
{
    Buffer buffer = ReadBufferExtended(index, MAIN_FORKNUM, block, RBM_NORMAL, nullptr);
    if (!BufferIsValid(buffer)) {
        InvalidStorage(index, block);
    }
    LockBuffer(buffer, lockMode);
    return buffer;
}

static uint8_t* BucketHeadEntry(Page page, size_t number)
{
    return reinterpret_cast<uint8_t*>(PageGetContents(page)) + BUCKET_HEAD_PREFIX_BYTES +
        number * BUCKET_HEAD_REF_BYTES;
}

static void SetBucketHeadEntry(Page page, size_t number, const DirectoryRef& ref)
{
    uint8_t* entry = BucketHeadEntry(page, number);
    WriteHeaderField(entry, 0, ref.firstBlock);
    WriteHeaderField(entry, 4, ref.bytes);
    block_detail::WriteFixed(entry + 8, sizeof(uint16_t), ref.slot);
}

static bool IsValidBucketHead(const DirectoryRef& ref, BlockNumber headsBlock)
{
    return ref.IsValid() && ref.firstBlock != headsBlock && (ref.Empty() ||
        IsValidExtent(StorageExtent(ref.firstBlock, ref.bytes, ref.slot), POSITION_STORAGE_MAX_DIRECTORY_BYTES));
}

static bool IsValidBucketLinks(const DirectoryRef& ref, BlockNumber headsBlock)
{
    if (ref.slot != 0) {
        return false;
    }
    if (ref.firstBlock == InvalidBlockNumber) {
        return ref.bytes == InvalidBlockNumber;
    }
    return ref.firstBlock != POSITION_STORAGE_META_BLOCK && ref.firstBlock != headsBlock &&
        ref.bytes != POSITION_STORAGE_META_BLOCK && ref.bytes != InvalidBlockNumber && ref.bytes != headsBlock;
}

static bool IsValidBucketHead(const TermDirectory& directory, const DirectoryRef& ref, BlockNumber headsBlock)
{
    return directory.HasDiskHashBuckets() ? IsValidBucketLinks(ref, headsBlock) : IsValidBucketHead(ref, headsBlock);
}

static bool ValidateExtentPage(Page page, PageKind kind, const StorageExtent& extent, Size offset, Size chunkSize)
{
    if (!ValidatePageHeader(page, kind, PREFIX_BYTES + chunkSize)) {
        return false;
    }
    const uint8_t* content = reinterpret_cast<const uint8_t*>(PageGetContents(page));
    return ReadHeaderField(content, 12) == extent.firstBlock && ReadHeaderField(content, 16) == extent.byteSize &&
        ReadHeaderField(content, 20) == offset;
}

static Size ExtentChunkSize(const StorageExtent& extent, Size offset)
{
    return Min(PAYLOAD_BYTES, extent.byteSize - offset);
}

enum class FreePageProbe { Free, Other, Busy };

// Never wait for a candidate latch under the extension lock. A token append
// may already hold its old tail latch while requesting that same lock.
static FreePageProbe ProbePositionFreePage(Relation index, BlockNumber block, PositionIOBudget* budget)
{
    CHECK_FOR_INTERRUPTS();
    if (budget != nullptr) {
        budget->Charge(1);
    }
    Buffer buffer = ReadBufferExtended(index, MAIN_FORKNUM, block, RBM_NORMAL, nullptr);
    if (!BufferIsValid(buffer)) {
        InvalidStorage(index, block);
    }
    if (!ConditionalLockBuffer(buffer)) {
        ReleaseBuffer(buffer);
        return FreePageProbe::Busy;
    }
    const Page page = BufferGetPage(buffer);
    const bool free = ValidatePageHeader(page, PageKind::Free, FREE_BYTES);
    if (!free) {
        // Correct a stale whole-page hint without losing packed blob capacity.
        // Do not rebuild the upper map here: that also resets its scan hints.
        RecordPageWithFreeSpace(index, block, VarBlockImmutableFreeSpace(page));
    }
    UnlockReleaseBuffer(buffer);
    return free ? FreePageProbe::Free : FreePageProbe::Other;
}

// One palloc'd POD in rd_indexcxt, as required by the rd_amcache contract.
// Losing this backend-local hint on invalidation/reconnect affects only reuse
// efficiency; no allocation or object reference depends on it.
struct PositionReuseCursor {
    uint32_t magic;
    RelFileNode node;
    BlockNumber nextBlock;
    BlockNumber scanEnd;
};

static PositionReuseCursor* GetPositionReuseCursor(Relation index, BlockNumber end, BlockNumber pages)
{
    constexpr uint32_t magic = 0x42524631; // BRF1
    PositionReuseCursor* cursor = static_cast<PositionReuseCursor*>(index->rd_amcache);
    if (cursor == nullptr) {
        cursor = static_cast<PositionReuseCursor*>(
            MemoryContextAllocZero(index->rd_indexcxt, sizeof(PositionReuseCursor)));
        cursor->magic = magic;
        // Zero is not a valid allocator page, so force first-use seeding.
        cursor->nextBlock = InvalidBlockNumber;
        index->rd_amcache = cursor;
    } else if (cursor->magic != magic) {
        // A future BM25 cache user must not be mistaken for this optional hint.
        return nullptr;
    }
    if (cursor->nextBlock == InvalidBlockNumber || !RelFileNodeEquals(cursor->node, index->rd_node)) {
        cursor->node = index->rd_node;
        cursor->scanEnd = end;
        uint64_t seed = static_cast<uint64_t>(t_thrd.proc_cxt.MyProcPid);
        seed ^= static_cast<uint64_t>(index->rd_node.relNode) * UINT64CONST(0x9e3779b97f4a7c15);
        seed ^= static_cast<uint64_t>(index->rd_node.dbNode) << 32;
        seed ^= static_cast<uint64_t>(index->rd_node.spcNode) * UINT64CONST(0xbf58476d1ce4e5b9);
        seed ^= static_cast<uint16_t>(index->rd_node.bucketNode);
        seed ^= seed >> 30;
        seed *= UINT64CONST(0xbf58476d1ce4e5b9);
        seed ^= seed >> 27;
        cursor->nextBlock = 1 + static_cast<BlockNumber>(seed % (end - pages));
    } else if (cursor->nextBlock == POSITION_STORAGE_META_BLOCK || cursor->scanEnd <= 1 ||
        cursor->scanEnd > end || cursor->nextBlock >= cursor->scanEnd) {
        // Zero means the preceding fixed-range pass finished. Refresh the
        // horizon only at this boundary, so concurrent extension cannot keep
        // moving the end away from a scanner that must return to low blocks.
        cursor->scanEnd = end;
        cursor->nextBlock = 1;
    } else if (pages > cursor->scanEnd - 1) {
        // A larger request may not fit within an old short scan horizon.
        cursor->scanEnd = end;
        if (cursor->nextBlock > end - pages) {
            cursor->nextBlock = 1;
        }
    }
    return cursor;
}

// Finish at a fixed horizon rather than joining the physical tail to block 1.
// The next call starts a new pass and refreshes the horizon. Wide arithmetic
// also handles indexes close to the BlockNumber limit safely.
static void AdvancePositionReuseCursor(PositionReuseCursor* cursor, uint64_t steps)
{
    const uint64_t next = static_cast<uint64_t>(cursor->nextBlock) + steps;
    cursor->nextBlock = next >= cursor->scanEnd ? POSITION_STORAGE_META_BLOCK : static_cast<BlockNumber>(next);
}

static void SavePositionReuseCursor(Relation index, const PositionReuseCursor& value)
{
    // An open index's rd_amcache can be freed by relcache reload. Fetch its
    // current pointer only in this non-interruptible, catalog-free fragment;
    // never retain that pointer across buffer I/O or CHECK_FOR_INTERRUPTS.
    PositionReuseCursor* current = static_cast<PositionReuseCursor*>(index->rd_amcache);
    if (current != nullptr && current->magic == value.magic &&
        RelFileNodeEquals(current->node, value.node) && RelFileNodeEquals(index->rd_node, value.node)) {
        current->nextBlock = value.nextBlock;
        current->scanEnd = value.scanEnd;
    }
}

// Called under the extension lock, which serializes whole-page allocation.
// The caller's recycle guard excludes sweep through probe and initialization.
static BlockNumber TryFindFreeExtent(Relation index, BlockNumber pages, PositionIOBudget* budget)
{
    const BlockNumber end = RelationGetNumberOfBlocks(index);
    if (pages == 0 || end <= 1 || pages > end - 1) {
        return InvalidBlockNumber;
    }
    if (pages == 1) {
        // The index FSM helper asks for only half a page. This shared FSM also
        // contains partial blobs, so request the highest category instead.
        // Eight attempts bound stale/busy hint work, not extent-search progress.
        for (size_t attempt = 0; attempt < 8; ++attempt) {
            const BlockNumber block = GetPageWithFreeSpace(index, MaxFSMRequestSize);
            if (block == InvalidBlockNumber) {
                break;
            }
            RecordUsedIndexPage(index, block);
            if (block != POSITION_STORAGE_META_BLOCK && block < end &&
                ProbePositionFreePage(index, block, budget) == FreePageProbe::Free) {
                return block;
            }
            // A busy candidate's unverified hint remains consumed. A later
            // sweep can republish it if it was genuinely Free; never restore
            // an unverified whole-page hint over another allocator's result.
        }
        return InvalidBlockNumber;
    }

    // Fresh online imports normally have no reusable whole-page pool. Avoid
    // 128 leaf-hint reads for every extent in that case. This getter consumes
    // no free-space value; the physical cursor below still determines progress.
    if (GetPageWithFreeSpace(index, MaxFSMRequestSize) == InvalidBlockNumber) {
        return InvalidBlockNumber;
    }
    PositionReuseCursor local;
    {
        const PositionReuseCursor* cached = GetPositionReuseCursor(index, end, pages);
        if (cached == nullptr) {
            return InvalidBlockNumber;
        }
        local = *cached;
    }
    PositionReuseCursor* cursor = &local;
    constexpr uint32_t maxHintPositions = 128;
    const uint64_t dataLimit = Max(static_cast<uint64_t>(maxHintPositions), static_cast<uint64_t>(pages));
    uint64_t dataReads = 0;
    const BlockNumber lastStart = local.scanEnd - pages;
    for (uint32_t hints = 0; hints < maxHintPositions && cursor->nextBlock != POSITION_STORAGE_META_BLOCK;) {
        CHECK_FOR_INTERRUPTS();
        const BlockNumber block = cursor->nextBlock;
        if (block > lastStart) {
            // Do not join a fixed scan horizon to the beginning of the file.
            cursor->nextBlock = POSITION_STORAGE_META_BLOCK;
            SavePositionReuseCursor(index, local);
            break;
        }
        ++hints;
        if (GetRecordedFreeSpace(index, block) < MaxFSMRequestSize) {
            AdvancePositionReuseCursor(cursor, 1);
            SavePositionReuseCursor(index, local);
            continue;
        }
        if (dataLimit - dataReads < pages) {
            // Keep this candidate's START for a fresh full validation on the
            // next call. Resuming inside it could miss an exactly-sized run.
            return InvalidBlockNumber;
        }
        BlockNumber matched = 0;
        for (; matched < pages; ++matched) {
            ++dataReads;
            if (ProbePositionFreePage(index, block + matched, budget) != FreePageProbe::Free) {
                break;
            }
        }
        if (matched == pages) {
            AdvancePositionReuseCursor(cursor, pages);
            SavePositionReuseCursor(index, local);
            return block;
        }
        // Every start in this short prefix crosses its first non-Free page.
        // For a busy page the skip is conservative for this pass only; a new
        // pass will reconsider it. Correct Free hints were never consumed.
        const uint64_t skipped = static_cast<uint64_t>(matched) + 1;
        AdvancePositionReuseCursor(cursor, skipped);
        SavePositionReuseCursor(index, local);
    }
    return InvalidBlockNumber;
}

// Reserve exactly one extent. These new pages are not discoverable via the
// FSM or a term directory until the caller finishes initializing them.
static bool ReservePositionExtent(Relation index, uint32 pages, Buffer* buffers)
{
    if (pages < 2 || pages > MAX_POSITION_EXTENSION_PINS || RelationisEncryptEnable(index)) {
        return false;
    }
    if (pages > MAX_GENERIC_XLOG_PAGES) {
        return false;
    }
    /* The 7.0 buffer manager has no multi-page reservation API. Hold the
     * extension lock while allocating P_NEW pages so the returned range is
     * contiguous, then leave the pages pinned for WriteExtent to latch.
     * ReadBufferExtended accounts for the space allocated by each P_NEW. */
    LockRelationForExtension(index, ExclusiveLock);
    BlockNumber first = InvalidBlockNumber;
    uint32 reserved = 0;
    for (; reserved < pages; ++reserved) {
        buffers[reserved] = ReadBufferExtended(index, MAIN_FORKNUM, P_NEW, RBM_NORMAL, nullptr);
        const BlockNumber block = BufferGetBlockNumber(buffers[reserved]);
        if (reserved == 0) {
            first = block;
        } else if (block != first + reserved) {
            for (uint32 i = 0; i <= reserved; ++i) {
                ReleaseBuffer(buffers[i]);
            }
            UnlockRelationForExtension(index, ExclusiveLock);
            return false;
        }
    }
    UnlockRelationForExtension(index, ExclusiveLock);
    return true;
}

// The contiguous address range permits a position read without chasing preceding pages.
static StorageExtent WriteExtent(Relation index, PageKind kind, const BytePart* parts, Size count, Size total,
    PositionIOBudget* budget, bool building)
{
    CheckPermanentStorage(index);
    Assert(total > 0 && total <= POSITION_STORAGE_MAX_DIRECTORY_BYTES && count > 0);
    StorageExtent extent;
    extent.byteSize = static_cast<uint32_t>(total);
    Size part = 0;
    Size partOffset = 0;
    const BlockNumber pageCount = static_cast<BlockNumber>(1 + (total - 1) / PAYLOAD_BYTES);
    if (budget != nullptr) {
        budget->Charge(pageCount);
    }
    // A build writes a private, newly allocated relfilenode. It has no retired
    // graph to reuse, and can keep its batched contiguous extension path.
    const bool canReuse = !building && PositionPageReuseEnabled(index);
    Buffer reserved[MAX_POSITION_EXTENSION_PINS];
    const bool batched = !building && !canReuse && ReservePositionExtent(index, pageCount, reserved);
    bool extensionLocked = !batched;
    if (extensionLocked) {
        LockRelationForExtension(index, ExclusiveLock);
    }
    const BlockNumber firstFree = canReuse ? TryFindFreeExtent(index, pageCount, budget) : InvalidBlockNumber;
    const bool reused = firstFree != InvalidBlockNumber;
    for (Size offset = 0; offset < total; offset += PAYLOAD_BYTES) {
        CHECK_FOR_INTERRUPTS();
        const BlockNumber pageIndex = static_cast<BlockNumber>(offset / PAYLOAD_BYTES);
        Buffer buffer;
        if (batched) {
            buffer = reserved[pageIndex];
            LockBuffer(buffer, BUFFER_LOCK_EXCLUSIVE);
        } else {
            const BlockNumber target = reused ? firstFree + pageIndex : P_NEW;
            buffer = ReadPositionBuffer(index, target, BUFFER_LOCK_EXCLUSIVE);
            if (!reused && pageIndex == pageCount - 1) {
                // The rest of this extent is already reserved, even when a
                // batch could not fit in the backend's pin budget.
                UnlockRelationForExtension(index, ExclusiveLock);
                extensionLocked = false;
            }
        }
        BlockNumber block = BufferGetBlockNumber(buffer);
        if (offset == 0) {
            extent.firstBlock = block;
        }
        const bool available = reused ? ValidatePageHeader(BufferGetPage(buffer), PageKind::Free, FREE_BYTES) :
            PageIsNew(BufferGetPage(buffer));
        if (block == POSITION_STORAGE_META_BLOCK || block != extent.firstBlock + pageIndex || !available) {
            UnlockReleaseBuffer(buffer);
            InvalidStorage(index, block);
        }
        GenericXLogState* state = nullptr;
        Page page;
        BM25GetPage(index, &page, buffer, &state, building);
        PageInit(page, BLCKSZ, 0);
        const Size chunkSize = ExtentChunkSize(extent, offset);
        SetHeader(page, kind, PREFIX_BYTES + chunkSize);
        uint8_t* content = reinterpret_cast<uint8_t*>(PageGetContents(page));
        WriteHeaderField(content, 12, extent.firstBlock);
        WriteHeaderField(content, 16, extent.byteSize);
        WriteHeaderField(content, 20, static_cast<uint32_t>(offset));
        for (Size written = 0; written < chunkSize;) {
            while (part < count && partOffset == parts[part].size) {
                ++part;
                partOffset = 0;
            }
            Assert(part < count);
            const Size copied = Min(chunkSize - written, parts[part].size - partOffset);
            errno_t rc = memcpy_s(content + PREFIX_BYTES + written, chunkSize - written,
                parts[part].data + partOffset, copied);
            securec_check(rc, "", "");
            written += copied;
            partOffset += copied;
        }
        BM25CommitBuf(buffer, &state, building);
        if (reused) {
            RecordUsedIndexPage(index, block);
        }
    }
    if (extensionLocked) {
        UnlockRelationForExtension(index, ExclusiveLock);
    }
    return extent;
}

static bool ReusablePositionPage(Page page)
{
    return ValidatePageHeader(page, PageKind::Free, FREE_BYTES);
}

// Return a pinned, exclusively latched page. A logged Free marker, never an
// FSM hint alone, authorizes reinitialization by the token/blob allocator.
static Buffer AllocatePositionPage(Relation index, ForkNumber fork)
{
    Assert(fork == MAIN_FORKNUM);
    LockRelationForExtension(index, ExclusiveLock);
    const BlockNumber free = PositionPageReuseEnabled(index) ? TryFindFreeExtent(index, 1, nullptr) : InvalidBlockNumber;
    Buffer buffer = ReadPositionBuffer(index, free == InvalidBlockNumber ? P_NEW : free, BUFFER_LOCK_EXCLUSIVE);
    const bool valid = free == InvalidBlockNumber ? PageIsNew(BufferGetPage(buffer)) :
        ReusablePositionPage(BufferGetPage(buffer));
    UnlockRelationForExtension(index, ExclusiveLock);
    if (!valid) {
        const BlockNumber block = BufferGetBlockNumber(buffer);
        UnlockReleaseBuffer(buffer);
        InvalidStorage(index, block);
    }
    return buffer;
}

static const VarBlockBlobAllocator POSITION_BLOB_ALLOCATOR = {AllocatePositionPage, ReusablePositionPage};

static ItemPointerData ExtentItem(const StorageExtent& extent)
{
    ItemPointerData item;
    ItemPointerSet(&item, extent.firstBlock, extent.firstSlot);
    return item;
}

static StorageExtent WritePacked(Relation index, PageKind kind, const void* data, Size size, PositionIOBudget* budget,
    bool building)
{
    if (budget != nullptr) {
        budget->Charge(1);
    }
    const auto *allocator = !building && PositionPageReuseEnabled(index) ? &POSITION_BLOB_ALLOCATOR : nullptr;
    ItemPointerData item = kind == PageKind::Posting ?
        VarBlockWriteCompactWithAllocator(index, MAIN_FORKNUM, data, size, building, allocator) :
        VarBlockWriteImmutableWithAllocator(index, MAIN_FORKNUM, data, size, 0, building, allocator);
    return StorageExtent(ItemPointerGetBlockNumber(&item), static_cast<uint32_t>(size),
        ItemPointerGetOffsetNumber(&item));
}

static void ReadPacked(Relation index, const StorageExtent& extent, Size offset, Size size,
    uint8_t* out, uint64_t* accesses)
{
    ItemPointerData item = ExtentItem(extent);
    uint64 visits = 0;
    if (!VarBlockReadImmutable(index, MAIN_FORKNUM, &item, offset, size, out,
        accesses == nullptr ? nullptr : &visits)) {
        InvalidStorage(index, extent.firstBlock);
    }
    if (accesses != nullptr) {
        *accesses += visits;
    }
}

static void ReadExtentSlice(Relation index, PageKind kind, const StorageExtent& extent,
    Size offset, Size bytes, uint8_t* out, uint64_t* accesses = nullptr)
{
    Assert(offset <= extent.byteSize && bytes <= extent.byteSize - offset);
    if (extent.firstSlot != 0) {
        ReadPacked(index, extent, offset, bytes, out, accesses);
        return;
    }
    while (bytes != 0) {
        CHECK_FOR_INTERRUPTS();
        const Size pageIndex = offset / PAYLOAD_BYTES;
        const Size pageOffset = pageIndex * PAYLOAD_BYTES;
        BlockNumber block = extent.firstBlock + static_cast<BlockNumber>(pageIndex);
        Buffer buffer = ReadPositionBuffer(index, block, BUFFER_LOCK_SHARE);
        if (accesses != nullptr) {
            ++*accesses;
        }
        Page page = BufferGetPage(buffer);
        const Size chunkSize = ExtentChunkSize(extent, pageOffset);
        if (!ValidateExtentPage(page, kind, extent, pageOffset, chunkSize)) {
            UnlockReleaseBuffer(buffer);
            InvalidStorage(index, block);
        }
        const Size inPage = offset - pageOffset;
        const Size copied = Min(bytes, chunkSize - inPage);
        const uint8_t* content = reinterpret_cast<const uint8_t*>(PageGetContents(page));
        errno_t rc = memcpy_s(out, bytes, content + PREFIX_BYTES + inPage, copied);
        securec_check(rc, "", "");
        UnlockReleaseBuffer(buffer);
        offset += copied;
        bytes -= copied;
        out += copied;
    }
}

static void ReadExtentBytes(Relation index, PageKind kind, const StorageExtent& extent,
    Size offset, Size count, std::vector<uint8_t>& bytes, uint64_t* accesses, PositionIOBudget* budget)
{
    if (count == 0) {
        bytes.clear();
        return;
    }
    if (budget != nullptr) {
        budget->Charge(extent.firstSlot != 0 ? 1 :
            (offset + count - 1) / PAYLOAD_BYTES - offset / PAYLOAD_BYTES + 1);
    }
    // Backend errors can longjmp; transient payload storage is in the caller's memory context.
    uint8_t* snapshot = static_cast<uint8_t*>(palloc(count));
    ReadExtentSlice(index, kind, extent, offset, count, snapshot, accesses);
    bytes.assign(snapshot, snapshot + count);
    pfree(snapshot);
}

static void LoadPostingHeader(Relation index, BlockNumber block, StorageExtent& extent, PostingBlockHeader& header,
    uint64_t* accesses = nullptr)
{
    Buffer buffer = ReadPositionBuffer(index, block, BUFFER_LOCK_SHARE);
    if (accesses != nullptr) {
        ++*accesses;
    }
    Page page = BufferGetPage(buffer);
    const uint8_t* content = reinterpret_cast<const uint8_t*>(PageGetContents(page));
    if (GetPageHeaderSize(page) != SizeOfPageHeaderData) {
        UnlockReleaseBuffer(buffer);
        InvalidStorage(index, block);
    }
    const StorageExtent actual(block, ReadHeaderField(content, 16));
    if (!IsValidExtent(actual, MAX_POSTING_BYTES) || actual.byteSize < BM25_POSITION_BLOCK_HEADER_SIZE ||
        !ValidateExtentPage(page, PageKind::Posting, actual, 0, ExtentChunkSize(actual, 0)) ||
        !DecodePostingBlockHeader(PostingBlockBytes(content + PREFIX_BYTES, BM25_POSITION_BLOCK_HEADER_SIZE),
            &header) ||
        BM25_POSITION_BLOCK_HEADER_SIZE + header.keyBytes + header.statsBytes + header.positionBytes !=
            actual.byteSize) {
        UnlockReleaseBuffer(buffer);
        InvalidStorage(index, block);
    }
    UnlockReleaseBuffer(buffer);
    extent = actual;
}

static BlockNumber CheckedPostingBlock(Relation index, uint64_t block)
{
    const BlockNumber first = PositionAddressBlock(block);
    if (first == POSITION_STORAGE_META_BLOCK || first > MaxBlockNumber || (block >> 48) != 0) {
        InvalidStorage(index, InvalidBlockNumber);
    }
    return first;
}

static void ReadPostingHeader(Relation index, uint64_t address, StorageExtent& extent,
    PostingBlockHeader& header, uint64_t* accesses)
{
    const BlockNumber first = CheckedPostingBlock(index, address);
    const uint16_t slot = PositionAddressSlot(address);
    if (slot == 0) {
        LoadPostingHeader(index, first, extent, header, accesses);
        return;
    }
    uint8_t bytes[BM25_POSITION_BLOCK_HEADER_SIZE];
    extent = StorageExtent(first, sizeof(bytes), slot);
    ReadPacked(index, extent, 0, sizeof(bytes), bytes, accesses);
    if (!DecodePostingBlockHeader(PostingBlockBytes(bytes, sizeof(bytes)), &header) ||
        sizeof(bytes) + static_cast<uint64_t>(header.keyBytes) + header.statsBytes + header.positionBytes >
            MAX_PACKED_BYTES) {
        InvalidStorage(index, first);
    }
    extent.byteSize = sizeof(bytes) + header.keyBytes + header.statsBytes + header.positionBytes;
}

static bool IsMarked(const PositionPageMap& pages, BlockNumber block)
{
    return (pages.live[block / 8] & (1u << (block % 8))) != 0;
}

struct PackedMarkState {
    Relation index;
    PositionPageMap *pages;
};

static void MarkPackedChunk(const ItemPointerData *item, void *arg)
{
    auto& state = *static_cast<PackedMarkState *>(arg);
    auto& pages = *state.pages;
    const BlockNumber block = ItemPointerGetBlockNumber(item);
    if (block == POSITION_STORAGE_META_BLOCK || block >= pages.blockCount ||
        (IsMarked(pages, block) && pages.slots.find(block) == pages.slots.end())) {
        InvalidStorage(state.index, block);
    }
    auto& slots = pages.slots[block];
    const OffsetNumber offset = ItemPointerGetOffsetNumber(item);
    if (std::find(slots.begin(), slots.end(), offset) == slots.end()) {
        slots.push_back(offset);
    }
    pages.live[block / 8] |= static_cast<uint8_t>(1u << (block % 8));
}

static void MarkExtent(Relation index, PositionPageMap& pages, PageKind kind, const StorageExtent& extent)
{
    const Size maximum = kind == PageKind::Posting ? MAX_POSTING_BYTES : POSITION_STORAGE_MAX_DIRECTORY_BYTES;
    if (!IsValidExtent(extent, maximum) ||
        static_cast<uint64_t>(extent.firstBlock) +
            (extent.firstSlot != 0 ? 0 : (extent.byteSize - 1) / PAYLOAD_BYTES) >= pages.blockCount) {
        InvalidStorage(index, extent.firstBlock);
    }
    if (extent.firstSlot != 0) {
        const ItemPointerData item = ExtentItem(extent);
        PackedMarkState state{index, &pages};
        if (!VarBlockVisitImmutable(index, MAIN_FORKNUM, &item, extent.byteSize, MarkPackedChunk, &state)) {
            InvalidStorage(index, extent.firstBlock);
        }
        return;
    }
    for (Size offset = 0; offset < extent.byteSize; offset += PAYLOAD_BYTES) {
        CHECK_FOR_INTERRUPTS();
        const BlockNumber block = extent.firstBlock + static_cast<BlockNumber>(offset / PAYLOAD_BYTES);
        if (pages.slots.find(block) != pages.slots.end()) {
            InvalidStorage(index, block);
        }
        Buffer buffer = ReadPositionBuffer(index, block, BUFFER_LOCK_SHARE);
        const bool valid = ValidateExtentPage(BufferGetPage(buffer), kind, extent, offset,
            ExtentChunkSize(extent, offset));
        UnlockReleaseBuffer(buffer);
        if (!valid) {
            InvalidStorage(index, block);
        }
        pages.live[block / 8] |= static_cast<uint8_t>(1u << (block % 8));
    }
}

}  // namespace

void PositionIOBudget::Charge(uint64_t pages)
{
    if (pages > remaining_) {
        throw PositionIOBudgetExceeded{};
    }
    remaining_ -= pages;
}

void InitPositionStorage(Relation index)
{
    CheckPermanentStorage(index);
    LockRelationForExtension(index, ExclusiveLock);
    if (RelationGetNumberOfBlocks(index) != 0) {
        UnlockRelationForExtension(index, ExclusiveLock);
        elog(ERROR, "BM25 position storage must be initialized on an empty relation");
    }
    Buffer buffer = ReadPositionBuffer(index, P_NEW, BUFFER_LOCK_EXCLUSIVE);
    if (BufferGetBlockNumber(buffer) != POSITION_STORAGE_META_BLOCK || !PageIsNew(BufferGetPage(buffer))) {
        UnlockReleaseBuffer(buffer);
        UnlockRelationForExtension(index, ExclusiveLock);
        InvalidStorage(index, POSITION_STORAGE_META_BLOCK);
    }
    GenericXLogState* state = GenericXLogStart(index);
    Page page = GenericXLogRegisterBuffer(state, buffer, GENERIC_XLOG_FULL_IMAGE);
    PageInit(page, BLCKSZ, 0);
    SetMeta(page, 0, StorageExtent());
    SetCorpusMeta(page, 0, 0, 1);
    GenericXLogFinish(state);
    UnlockReleaseBuffer(buffer);
    UnlockRelationForExtension(index, ExclusiveLock);
}

void InitPositionBucketHeads(Relation index, TermDirectory& directory)
{
    CheckPermanentStorage(index);
    Assert(!directory.HasStableBucketHeads());
    LockRelationForExtension(index, ExclusiveLock);
    Buffer buffer = ReadPositionBuffer(index, P_NEW, BUFFER_LOCK_EXCLUSIVE);
    const BlockNumber block = BufferGetBlockNumber(buffer);
    bool valid = block != POSITION_STORAGE_META_BLOCK && PageIsNew(BufferGetPage(buffer)) &&
        std::all_of(directory.buckets.begin(), directory.buckets.end(),
            [block, &directory](const DirectoryRef& ref) {
                return directory.HasDiskHashBuckets() ? ref.IsValid() && ref.Empty() : IsValidBucketHead(ref, block);
            });
    if (!valid) {
        UnlockReleaseBuffer(buffer);
        UnlockRelationForExtension(index, ExclusiveLock);
        InvalidStorage(index, block);
    }
    GenericXLogState* state = GenericXLogStart(index);
    Page page = GenericXLogRegisterBuffer(state, buffer, GENERIC_XLOG_FULL_IMAGE);
    PageInit(page, BLCKSZ, 0);
    SetHeader(page, PageKind::BucketHeads, BUCKET_HEAD_BYTES);
    for (size_t n = 0; n < directory.buckets.size(); ++n) {
        SetBucketHeadEntry(page, n, directory.HasDiskHashBuckets() ?
            DirectoryRef{InvalidBlockNumber, InvalidBlockNumber, 0} : directory.buckets[n]);
    }
    GenericXLogFinish(state);
    UnlockReleaseBuffer(buffer);
    UnlockRelationForExtension(index, ExclusiveLock);
    directory.bucketHeadBlock = block;
    directory.buckets.fill(DirectoryRef());
}

void InitPositionDiskHashBucketHeads(Relation index, TermDirectory& directory)
{
    directory.diskHashBuckets = true;
    InitPositionBucketHeads(index, directory);
}

static DirectoryRef ReadBucketHeadEntry(Relation index, const TermDirectory& directory, size_t number,
    ScanCounters* counters)
{
    Assert(directory.HasStableBucketHeads() && number < POSITION_DIRECTORY_BUCKETS);
    const BlockNumber block = directory.bucketHeadBlock;
    Buffer buffer = ReadPositionBuffer(index, block, BUFFER_LOCK_SHARE);
    Page page = BufferGetPage(buffer);
    DirectoryRef ref;
    bool valid = ValidatePageHeader(page, PageKind::BucketHeads, BUCKET_HEAD_BYTES);
    if (valid) {
        const uint8_t* entry = BucketHeadEntry(page, number);
        ref.firstBlock = ReadHeaderField(entry, 0);
        ref.bytes = ReadHeaderField(entry, 4);
        ref.slot = static_cast<uint16_t>(block_detail::ReadFixed(entry + 8, sizeof(uint16_t)));
        valid = IsValidBucketHead(directory, ref, block);
    }
    UnlockReleaseBuffer(buffer);
    if (!valid) {
        InvalidStorage(index, block);
    }
    if (counters != nullptr) {
        ++counters->directoryPageAccesses;
    }
    return ref;
}

static void WriteBucketHeadEntry(Relation index, const TermDirectory& directory, size_t number, const DirectoryRef& ref,
    bool building = false)
{
    Assert(directory.HasStableBucketHeads() && number < POSITION_DIRECTORY_BUCKETS);
    const BlockNumber block = directory.bucketHeadBlock;
    if (!IsValidBucketHead(directory, ref, block)) {
        InvalidStorage(index, block);
    }
    Buffer buffer = ReadPositionBuffer(index, block, BUFFER_LOCK_EXCLUSIVE);
    if (!ValidatePageHeader(BufferGetPage(buffer), PageKind::BucketHeads, BUCKET_HEAD_BYTES)) {
        UnlockReleaseBuffer(buffer);
        InvalidStorage(index, block);
    }
    // Online writes log the new directory first; a private build logs the final pages together.
    GenericXLogState* state = building ? nullptr : GenericXLogStart(index);
    Page page = building ? BufferGetPage(buffer) : GenericXLogRegisterBuffer(state, buffer, 0);
    SetBucketHeadEntry(page, number, ref);
    BM25CommitBuf(buffer, &state, building);
}

DirectoryRef ReadPositionBucketHead(Relation index, const TermDirectory& directory, size_t number,
    ScanCounters* counters)
{
    Assert(!directory.HasDiskHashBuckets());
    return ReadBucketHeadEntry(index, directory, number, counters);
}

void WritePositionBucketHead(Relation index, const TermDirectory& directory, size_t number, const DirectoryRef& ref)
{
    Assert(!directory.HasDiskHashBuckets());
    WriteBucketHeadEntry(index, directory, number, ref);
}

namespace {

static PositionBucketLinks ReadPositionBucketLinks(Relation index, const StorageRoot& root,
    const TermDirectory& directory, size_t number, ScanCounters* counters)
{
    Assert(directory.HasDiskHashBuckets());
    if (!RelFileNodeEquals(index->rd_node, root.relFileNode)) {
        InvalidStorage(index, POSITION_STORAGE_META_BLOCK);
    }
    const DirectoryRef ref = ReadBucketHeadEntry(index, directory, number, counters);
    return {ref.firstBlock, ref.bytes};
}

static bool ValidPositionTermSlot(const DirectoryRef& ref)
{
    return ref.slot != 0 && ref.bytes == POSITION_TERM_SLOT_BYTES &&
        IsValidExtent(StorageExtent(ref.firstBlock, ref.bytes, ref.slot), POSITION_STORAGE_MAX_DIRECTORY_BYTES);
}

struct PositionLookupTarget {
    uint32_t hash;
    size_t index;
    const std::string* term;
};

struct PositionTokenScan {
    Relation index;
    size_t bucket;
    const PositionLookupTarget* targets;
    const PositionLookupTarget* end;
    DirectoryRef* results;
    size_t remaining;
    TermSlotBucket* all;
    ScanCounters* counters;
    std::vector<uint8_t> overflow;
    std::exception_ptr exception;
    bool corrupt = false;
    PositionPageMap* pages = nullptr;
};

static bool ScanPositionTokenItems(Page page, PositionTokenScan& scan)
{
    const auto header = reinterpret_cast<const PageHeaderData*>(page);
    const OffsetNumber maxOffset = PageGetMaxOffsetNumber(page);
    for (OffsetNumber off = FirstOffsetNumber; off <= maxOffset; ++off) {
        const ItemId item = PageGetItemId(page, off);
        const Size itemSize = ItemIdGetLength(item);
        const Size itemOffset = ItemIdGetOffset(item);
        if (!ItemIdIsNormal(item) || itemOffset < header->pd_upper || itemOffset > header->pd_special ||
            itemSize > header->pd_special - itemOffset || itemSize < POSITION_TOKEN_HEADER_BYTES) {
            scan.corrupt = true;
            return true;
        }
        const uint8_t* bytes = reinterpret_cast<const uint8_t*>(PageGetItem(page, item));
        const uint32_t hash = ReadHeaderField(bytes, 0);
        const Size keySize = ReadHeaderField(bytes, 4);
        const bool inlineKey = keySize <= POSITION_TOKEN_INLINE_BYTES;
        const Size storedSize = inlineKey ? keySize : directory_detail::SLOTTED_REF_BYTES;
        if (hash % POSITION_DIRECTORY_BUCKETS != scan.bucket || keySize == 0 ||
            keySize > POSITION_DIRECTORY_MAX_TERM_BYTES || itemSize != POSITION_TOKEN_HEADER_BYTES + storedSize) {
            scan.corrupt = true;
            return true;
        }

        const PositionLookupTarget* target = nullptr;
        if (scan.all == nullptr) {
            target = std::lower_bound(scan.targets, scan.end, hash,
                [](const PositionLookupTarget& key, uint32_t value) { return key.hash < value; });
            if (target == scan.end || target->hash != hash) {
                continue;
            }
        }

        const DirectoryRef slot{ReadHeaderField(bytes, 8), static_cast<uint32_t>(POSITION_TERM_SLOT_BYTES),
            static_cast<uint16_t>(block_detail::ReadFixed(bytes + 12, sizeof(uint16_t)))};
        if (!ValidPositionTermSlot(slot)) {
            scan.corrupt = true;
            return true;
        }
        const uint8_t* key = bytes + POSITION_TOKEN_HEADER_BYTES;
        if (!inlineKey) {
            const StorageExtent extent(ReadHeaderField(key, 0), ReadHeaderField(key, 4),
                static_cast<uint16_t>(block_detail::ReadFixed(key + 8, sizeof(uint16_t))));
            if (extent.byteSize != keySize || !IsValidExtent(extent, POSITION_DIRECTORY_MAX_TERM_BYTES)) {
                scan.corrupt = true;
                return true;
            }
            if (scan.pages != nullptr) {
                MarkExtent(scan.index, *scan.pages, PageKind::Directory, extent);
            }
            if (scan.counters != nullptr) {
                ReserveScanMemory(scan.counters, scan.counters->directoryScratchBytes, 2 * extent.byteSize);
            }
            ReadExtentBytes(scan.index, PageKind::Directory, extent, 0, extent.byteSize, scan.overflow,
                scan.counters == nullptr ? nullptr : &scan.counters->directoryPageAccesses, nullptr);
            key = scan.overflow.data();
        }

        if (scan.all != nullptr) {
            ChargeScanMemory(scan.counters, 2 * static_cast<uint64_t>(keySize) +
                sizeof(TermSlotBucket::value_type) + 8 * sizeof(void*));
            std::string term(reinterpret_cast<const char*>(key), keySize);
            if (term.find('\0') != std::string::npos || PositionTermHash(term) != hash ||
                !scan.all->emplace(std::move(term), slot).second) {
                scan.corrupt = true;
                return true;
            }
            continue;
        }
        for (; target != scan.end && target->hash == hash; ++target) {
            const std::string& term = *target->term;
            if (scan.results[target->index].Empty() && term.size() == keySize && memcmp(term.data(), key, keySize) == 0) {
                scan.results[target->index] = slot;
                if (--scan.remaining == 0) {
                    return true;
                }
            }
        }
    }
    return false;
}

static bool VisitPositionTokenPage(Buffer buffer, Page page, void* arg)
{
    auto& scan = *static_cast<PositionTokenScan*>(arg);
    try {
        if (scan.pages != nullptr) {
            auto& pages = *scan.pages;
            const BlockNumber block = BufferGetBlockNumber(buffer);
            if (block == POSITION_STORAGE_META_BLOCK || block >= pages.blockCount || IsMarked(pages, block)) {
                InvalidStorage(scan.index, block);
            }
            pages.live[block / 8] |= static_cast<uint8_t>(1u << (block % 8));
        }
        return ScanPositionTokenItems(page, scan);
    } catch (...) {
        // The shared visitor returns the still locked page to our caller.
        scan.exception = std::current_exception();
        return true;
    }
}

static void ScanPositionTokenBucket(BlockNumber head, PositionTokenScan& scan)
{
    if (head == InvalidBlockNumber) {
        return;
    }
    bool found = false;
    uint64 visits = 0;
    Buffer buffer = BM25FindTokenPage(scan.index, MAIN_FORKNUM, head, BUFFER_LOCK_SHARE, VisitPositionTokenPage,
        &scan, &found, scan.counters == nullptr ? nullptr : &visits,
        BM25_POSITION_TOKEN_PAGE_ID);
    const BlockNumber last = BufferGetBlockNumber(buffer);
    UnlockReleaseBuffer(buffer);
    if (scan.counters != nullptr) {
        scan.counters->directoryPageAccesses += visits;
    }
    if (scan.exception) {
        std::rethrow_exception(scan.exception);
    }
    if (scan.corrupt) {
        InvalidStorage(scan.index, last);
    }
}

static Buffer AllocatePositionTokenPage(Relation index, ForkNumber fork)
{
    return AllocatePositionPage(index, fork);
}

static Size EncodePositionTokenItem(Relation index, size_t bucket, const std::string& term, const DirectoryRef& ref,
    uint8_t* bytes, bool building)
{
    const uint32_t hash = PositionTermHash(term);
    const Size keySize = term.size();
    if (keySize == 0 || keySize > POSITION_DIRECTORY_MAX_TERM_BYTES || hash % POSITION_DIRECTORY_BUCKETS != bucket ||
        term.find('\0') != std::string::npos || !ValidPositionTermSlot(ref)) {
        ereport(ERROR, (errcode(ERRCODE_INDEX_CORRUPTED), errmsg("invalid term in BM25 position token bucket")));
    }
    WriteHeaderField(bytes, 0, hash);
    WriteHeaderField(bytes, 4, keySize);
    WriteHeaderField(bytes, 8, ref.firstBlock);
    block_detail::WriteFixed(bytes + 12, sizeof(uint16_t), ref.slot);
    if (keySize <= POSITION_TOKEN_INLINE_BYTES) {
        std::copy(term.begin(), term.end(), bytes + POSITION_TOKEN_HEADER_BYTES);
        return POSITION_TOKEN_HEADER_BYTES + keySize;
    }
    BackendScopedOwner<std::vector<uint8_t>> owner;
    owner.Get().assign(term.begin(), term.end());
    const StorageExtent extent = WritePositionDirectory(index, owner.Get(), nullptr, true, building);
    uint8_t* key = bytes + POSITION_TOKEN_HEADER_BYTES;
    WriteHeaderField(key, 0, extent.firstBlock);
    WriteHeaderField(key, 4, extent.byteSize);
    block_detail::WriteFixed(key + 8, sizeof(uint16_t), extent.firstSlot);
    return POSITION_TOKEN_HEADER_BYTES + directory_detail::SLOTTED_REF_BYTES;
}

static PositionBucketLinks AppendPositionTokenItems(Relation index, size_t bucket, PositionBucketLinks links,
    const TermSlotBucket& terms, bool building)
{
    bool tailKnown = false;
    uint8_t bytes[POSITION_TOKEN_HEADER_BYTES + POSITION_TOKEN_INLINE_BYTES];
    for (const auto& term : terms) {
        CHECK_FOR_INTERRUPTS();
        const Size size = EncodePositionTokenItem(index, bucket, term.first, term.second, bytes, building);
        Buffer buffer = InvalidBuffer;
        if (links.tail != InvalidBlockNumber) {
            if (tailKnown) {
                buffer = ReadPositionBuffer(index, links.tail, BUFFER_LOCK_EXCLUSIVE);
            } else {
                // A failed or interrupted writer may have logged the next link
                // without publishing its tail hint yet. Follow the remaining links.
                bool found = false;
                buffer = BM25FindTokenPage(index, MAIN_FORKNUM, links.tail, BUFFER_LOCK_EXCLUSIVE, nullptr,
                    nullptr, &found, nullptr, BM25_POSITION_TOKEN_PAGE_ID);
            }
        }
        const ItemPointerData item = BM25AppendTokenItem(index, MAIN_FORKNUM, buffer, reinterpret_cast<Item>(bytes),
            size, building, AllocatePositionTokenPage, BM25_POSITION_TOKEN_PAGE_ID);
        links.tail = ItemPointerGetBlockNumber(&item);
        if (links.head == InvalidBlockNumber) {
            links.head = links.tail;
        }
        tailKnown = true;
    }
    return links;
}

}  // namespace

DirectoryRef LookupPositionBucketTerm(Relation index, const StorageRoot& root, const TermDirectory& directory,
    size_t bucket, const std::string& term, ScanCounters* counters)
{
    const BlockNumber head = ReadPositionBucketLinks(index, root, directory, bucket, counters).head;
    const PositionLookupTarget target{PositionTermHash(term), 0, &term};
    DirectoryRef ref;
    BackendScopedOwner<PositionTokenScan> owner;
    auto& scan = owner.Get();
    scan = {index, bucket, &target, &target + 1, &ref, 1, nullptr, counters, {}, {}};
    ScanPositionTokenBucket(head, scan);
    return ref;
}

void LookupPositionBucketTerms(Relation index, const StorageRoot& root, const TermDirectory& directory,
    size_t bucket, const std::vector<const std::string*>& terms, std::vector<DirectoryRef>& refs, ScanCounters* counters)
{
    refs.assign(terms.size(), DirectoryRef());
    if (terms.empty()) {
        return;
    }
    const BlockNumber head = ReadPositionBucketLinks(index, root, directory, bucket, counters).head;
    if (head == InvalidBlockNumber) {
        return;
    }
    struct Scratch { std::vector<PositionLookupTarget> targets; PositionTokenScan scan; };
    BackendScopedOwner<Scratch> owner;
    auto& targets = owner.Get().targets;
    auto& scan = owner.Get().scan;
    ChargeScanMemory(counters, 2 * static_cast<uint64_t>(terms.size()) * sizeof(PositionLookupTarget));
    targets.reserve(terms.size());
    for (size_t i = 0; i < terms.size(); ++i) {
        targets.push_back({PositionTermHash(*terms[i]), i, terms[i]});
    }
    std::sort(targets.begin(), targets.end(), [](const PositionLookupTarget& a, const PositionLookupTarget& b) {
        return a.hash < b.hash;
    });
    scan = {index, bucket, targets.data(), targets.data() + targets.size(), refs.data(), terms.size(),
        nullptr, counters, {}, {}};
    ScanPositionTokenBucket(head, scan);
}

void ReadPositionDiskHashBucket(Relation index, const StorageRoot& root, const TermDirectory& directory,
    size_t bucket, TermSlotBucket& terms, ScanCounters* counters)
{
    const BlockNumber head = ReadPositionBucketLinks(index, root, directory, bucket, counters).head;
    terms.clear();
    BackendScopedOwner<PositionTokenScan> owner;
    auto& scan = owner.Get();
    scan = {index, bucket, nullptr, nullptr, nullptr, 0, &terms, counters, {}, {}};
    ScanPositionTokenBucket(head, scan);
}

void MarkPositionDiskHashBucket(Relation index, const StorageRoot& root, const TermDirectory& directory,
    size_t bucket, TermSlotBucket& terms, PositionPageMap& pages)
{
    const BlockNumber head = ReadPositionBucketLinks(index, root, directory, bucket, nullptr).head;
    terms.clear();
    BackendScopedOwner<PositionTokenScan> owner;
    auto& scan = owner.Get();
    scan = {index, bucket, nullptr, nullptr, nullptr, 0, &terms, nullptr, {}, {}};
    scan.pages = &pages;
    ScanPositionTokenBucket(head, scan);
}

void AppendPositionBucketTerms(Relation index, const StorageRoot& root, const TermDirectory& directory,
    size_t bucket, const TermSlotBucket& terms, bool building)
{
    if (terms.empty()) {
        return;
    }
    const PositionBucketLinks old = ReadPositionBucketLinks(index, root, directory, bucket, nullptr);
    const PositionBucketLinks links = AppendPositionTokenItems(index, bucket, old, terms, building);
    if (old.head != links.head || old.tail != links.tail) {
        WriteBucketHeadEntry(index, directory, bucket, DirectoryRef{links.head, links.tail, 0}, building);
    }
}

void RewritePositionDiskHashBucket(Relation index, const StorageRoot& root, const TermDirectory& directory,
    size_t bucket, const TermSlotBucket& terms)
{
    Assert(directory.HasDiskHashBuckets());
    if (!RelFileNodeEquals(index->rd_node, root.relFileNode)) {
        InvalidStorage(index, POSITION_STORAGE_META_BLOCK);
    }
    // Keep the old chain reachable to readers that already fetched its head.
    const PositionBucketLinks links = AppendPositionTokenItems(index, bucket, PositionBucketLinks(), terms, false);
    WriteBucketHeadEntry(index, directory, bucket, DirectoryRef{links.head, links.tail, 0});
}

bool IsPositionStorage(Relation index)
{
    if (RelationGetNumberOfBlocks(index) == 0) {
        return false;
    }
    Buffer buffer = ReadPositionBuffer(index, POSITION_STORAGE_META_BLOCK, BUFFER_LOCK_SHARE);
    const Page page = BufferGetPage(buffer);
    const bool result = ValidatePageHeader(page, PageKind::Meta, META_BYTES) || HasRetiredMeta(page);
    UnlockReleaseBuffer(buffer);
    return result;
}

StorageRoot ReadPositionRoot(Relation index, ScanCounters* counters)
{
    Buffer buffer = ReadPositionBuffer(index, POSITION_STORAGE_META_BLOCK, BUFFER_LOCK_SHARE);
    if (counters != nullptr) {
        ++counters->directoryPageAccesses;
    }
    StorageRoot root = {};
    root.relFileNode = index->rd_node;
    const bool valid = DecodeMeta(BufferGetPage(buffer), root);
    UnlockReleaseBuffer(buffer);
    if (!valid) {
        InvalidStorage(index, POSITION_STORAGE_META_BLOCK);
    }
    return root;
}

bool ReadPositionCorpusStats(Relation index, PositionCorpusStats* output)
{
    Assert(output != nullptr);
    *output = PositionCorpusStats();
    Buffer buffer = ReadPositionBuffer(index, POSITION_STORAGE_META_BLOCK, BUFFER_LOCK_SHARE);
    const Page page = BufferGetPage(buffer);
    StorageRoot root = {};
    if (!DecodeMeta(page, root)) {
        UnlockReleaseBuffer(buffer);
        InvalidStorage(index, POSITION_STORAGE_META_BLOCK);
    }
    const bool available = HasCorpusMeta(page);
    PositionCorpusStats stats;
    const bool valid = !available || DecodeCorpusMeta(page, stats);
    UnlockReleaseBuffer(buffer);
    if (!valid) {
        InvalidStorage(index, POSITION_STORAGE_META_BLOCK);
    }
    *output = stats;
    return available;
}

bool AdjustPositionCorpusStats(Relation index, int64_t documentDelta, int64_t termDelta, bool building)
{
    CheckPermanentStorage(index);
    Buffer buffer = ReadPositionBuffer(index, POSITION_STORAGE_META_BLOCK, BUFFER_LOCK_EXCLUSIVE);
    Page page = BufferGetPage(buffer);
    StorageRoot root = {};
    if (!DecodeMeta(page, root)) {
        UnlockReleaseBuffer(buffer);
        InvalidStorage(index, POSITION_STORAGE_META_BLOCK);
    }
    if (!HasCorpusMeta(page)) {
        UnlockReleaseBuffer(buffer);
        return false;
    }
    PositionCorpusStats stats;
    if (!DecodeCorpusMeta(page, stats)) {
        UnlockReleaseBuffer(buffer);
        InvalidStorage(index, POSITION_STORAGE_META_BLOCK);
    }
    if (documentDelta == 0 && termDelta == 0) {
        UnlockReleaseBuffer(buffer);
        return true;
    }
    uint64_t documents = 0;
    uint64_t totalTerms = 0;
    if (!AddCorpusDelta(stats.documents, documentDelta, documents) ||
        !AddCorpusDelta(stats.totalTerms, termDelta, totalTerms) ||
        !ValidCorpusCounts(documents, totalTerms) || stats.generation == CORPUS_MAX_GENERATION) {
        UnlockReleaseBuffer(buffer);
        ereport(ERROR, (errcode(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
            errmsg("BM25 position corpus count or generation is out of range")));
    }
    GenericXLogState* state = building ? nullptr : GenericXLogStart(index);
    page = building ? page : GenericXLogRegisterBuffer(state, buffer, 0);
    SetCorpusMeta(page, documents, totalTerms, stats.generation + 1);
    BM25CommitBuf(buffer, &state, building);
    return true;
}

bool SetPositionCorpusStats(Relation index, uint64_t documents, uint64_t totalTerms, bool building)
{
    CheckPermanentStorage(index);
    if (!ValidCorpusCounts(documents, totalTerms)) {
        ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE), errmsg("invalid BM25 position corpus totals")));
    }
    Buffer buffer = ReadPositionBuffer(index, POSITION_STORAGE_META_BLOCK, BUFFER_LOCK_EXCLUSIVE);
    Page page = BufferGetPage(buffer);
    StorageRoot root = {};
    if (!DecodeMeta(page, root)) {
        UnlockReleaseBuffer(buffer);
        InvalidStorage(index, POSITION_STORAGE_META_BLOCK);
    }
    const bool available = HasCorpusMeta(page);
    if (!available) {
        UnlockReleaseBuffer(buffer);
        return false;
    }
    PositionCorpusStats stats;
    if (available && !DecodeCorpusMeta(page, stats)) {
        UnlockReleaseBuffer(buffer);
        InvalidStorage(index, POSITION_STORAGE_META_BLOCK);
    }
    if (available && stats.documents == documents && stats.totalTerms == totalTerms) {
        UnlockReleaseBuffer(buffer);
        return true;
    }
    if (stats.generation == CORPUS_MAX_GENERATION) {
        UnlockReleaseBuffer(buffer);
        ereport(ERROR, (errcode(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
            errmsg("BM25 position corpus statistics generation is out of range")));
    }
    GenericXLogState* state = building ? nullptr : GenericXLogStart(index);
    page = building ? page : GenericXLogRegisterBuffer(state, buffer, 0);
    SetCorpusMeta(page, documents, totalTerms, stats.generation + 1);
    BM25CommitBuf(buffer, &state, building);
    return true;
}

void EnqueuePositionRetired(Relation index, const std::vector<StorageExtent>& candidates)
{
    if (candidates.empty()) {
        return;
    }
    Buffer buffer = ReadPositionBuffer(index, POSITION_STORAGE_META_BLOCK, BUFFER_LOCK_EXCLUSIVE);
    Page page = BufferGetPage(buffer);
    StorageRoot root = {};
    if (!DecodeMeta(page, root)) {
        UnlockReleaseBuffer(buffer);
        InvalidStorage(index, POSITION_STORAGE_META_BLOCK);
    }

    const bool hasRetired = HasRetiredMeta(page);
    auto* content = reinterpret_cast<uint8_t*>(PageGetContents(page));
    const uint32_t head = hasRetired ? ReadHeaderField(content, RETIRED_HEAD_OFFSET) : 0;
    uint32_t count = root.retiredCount;
    GenericXLogState* state = nullptr;
    for (const auto& extent : candidates) {
        if (count == RETIRED_CAPACITY) {
            break;
        }
        if (!IsValidRetiredExtent(extent)) {
            continue;
        }
        bool duplicate = false;
        for (uint32_t n = 0; n < count; ++n) {
            const StorageExtent queued = ReadRetiredEntry(content, head, n);
            if (queued.firstBlock == extent.firstBlock && queued.firstSlot == extent.firstSlot) {
                duplicate = true;
                break;
            }
        }
        if (duplicate) {
            continue;
        }
        if (state == nullptr) {
            state = GenericXLogStart(index);
            page = GenericXLogRegisterBuffer(state, buffer, hasRetired ? 0 : GENERIC_XLOG_FULL_IMAGE);
            content = reinterpret_cast<uint8_t*>(PageGetContents(page));
            if (!hasRetired) {
                // Extend legacy metapages lazily on their first recorded retirement.
                std::fill(content + META_BYTES, content + RETIRED_META_BYTES, 0);
                SetHeader(page, PageKind::Meta, RETIRED_META_BYTES);
            }
        }
        uint8_t* entry = content + RetiredEntryOffset(head, count++);
        WriteHeaderField(entry, 0, extent.firstBlock);
        WriteHeaderField(entry, 4, extent.byteSize);
        block_detail::WriteFixed(entry + 8, sizeof(uint16_t), extent.firstSlot);
    }
    if (state != nullptr) {
        WriteHeaderField(content, RETIRED_COUNT_OFFSET, count);
        GenericXLogFinish(state);
    }
    UnlockReleaseBuffer(buffer);
}

void PopPositionRetired(Relation index, size_t limit, std::vector<StorageExtent>& out)
{
    out.clear();
    limit = Min(limit, static_cast<size_t>(RETIRED_CAPACITY));
    if (limit == 0) {
        return;
    }
    out.reserve(limit);

    Buffer buffer = ReadPositionBuffer(index, POSITION_STORAGE_META_BLOCK, BUFFER_LOCK_EXCLUSIVE);
    Page page = BufferGetPage(buffer);
    StorageRoot root = {};
    if (!DecodeMeta(page, root)) {
        UnlockReleaseBuffer(buffer);
        InvalidStorage(index, POSITION_STORAGE_META_BLOCK);
    }
    const uint32_t count = Min(static_cast<uint32_t>(limit), root.retiredCount);
    if (count == 0) {
        UnlockReleaseBuffer(buffer);
        return;
    }

    const auto* oldContent = reinterpret_cast<const uint8_t*>(PageGetContents(page));
    const uint32_t head = ReadHeaderField(oldContent, RETIRED_HEAD_OFFSET);
    for (uint32_t n = 0; n < count; ++n) {
        const StorageExtent extent = ReadRetiredEntry(oldContent, head, n);
        if (!IsValidRetiredExtent(extent)) {
            UnlockReleaseBuffer(buffer);
            InvalidStorage(index, POSITION_STORAGE_META_BLOCK);
        }
        out.push_back(extent);
    }

    GenericXLogState* state = GenericXLogStart(index);
    page = GenericXLogRegisterBuffer(state, buffer, 0);
    auto* content = reinterpret_cast<uint8_t*>(PageGetContents(page));
    const uint32_t remaining = root.retiredCount - count;
    WriteHeaderField(content, RETIRED_COUNT_OFFSET, remaining);
    WriteHeaderField(content, RETIRED_HEAD_OFFSET, remaining == 0 ? 0 : (head + count) % RETIRED_CAPACITY);
    GenericXLogFinish(state);
    UnlockReleaseBuffer(buffer);
}

void ClearPositionRetired(Relation index)
{
    Assert(CheckLockRelationOid(RelationGetRelid(index), AccessExclusiveLock));
    Buffer buffer = ReadPositionBuffer(index, POSITION_STORAGE_META_BLOCK, BUFFER_LOCK_EXCLUSIVE);
    Page page = BufferGetPage(buffer);
    StorageRoot root = {};
    if (!DecodeMeta(page, root)) {
        UnlockReleaseBuffer(buffer);
        InvalidStorage(index, POSITION_STORAGE_META_BLOCK);
    }
    if (root.retiredCount != 0) {
        GenericXLogState* state = GenericXLogStart(index);
        page = GenericXLogRegisterBuffer(state, buffer, 0);
        auto* content = reinterpret_cast<uint8_t*>(PageGetContents(page));
        WriteHeaderField(content, RETIRED_COUNT_OFFSET, 0);
        WriteHeaderField(content, RETIRED_HEAD_OFFSET, 0);
        GenericXLogFinish(state);
    }
    UnlockReleaseBuffer(buffer);
}

StorageExtent WritePositionDirectory(Relation index, const std::vector<uint8_t>& bytes,
    PositionIOBudget* budget, bool pack, bool building)
{
    if (bytes.empty()) {
        return StorageExtent();
    }
    if (bytes.size() > POSITION_STORAGE_MAX_DIRECTORY_BYTES) {
        ereport(ERROR, (errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
            errmsg("BM25 position directory exceeds its maximum extent size")));
    }
    if (pack && bytes.size() <= MAX_PACKED_BYTES) {
        return WritePacked(index, PageKind::Directory, bytes.data(), bytes.size(), budget, building);
    }
    const BytePart part = {bytes.data(), bytes.size()};
    return WriteExtent(index, PageKind::Directory, &part, 1, bytes.size(), budget, building);
}

bool ReplacePositionDirectorySlot(Relation index, const StorageExtent& extent, const std::vector<uint8_t>& bytes)
{
    if (extent.firstSlot == 0 || bytes.size() != extent.byteSize) {
        return false;
    }
    ItemPointerData item = ExtentItem(extent);
    return VarBlockReplaceBlob(index, MAIN_FORKNUM, &item, bytes.data(), extent.byteSize, bytes.size());
}

bool CompareReplacePositionDirectorySlot(Relation index, const StorageExtent& extent,
    const std::vector<uint8_t>& expected, const std::vector<uint8_t>& replacement)
{
    if (extent.firstSlot == 0 || expected.size() != extent.byteSize || replacement.size() != extent.byteSize) {
        return false;
    }
    ItemPointerData item = ExtentItem(extent);
    return VarBlockCompareReplaceBlob(index, MAIN_FORKNUM, &item, expected.data(), replacement.data(), extent.byteSize);
}

void ReadPositionDirectory(Relation index, const StorageRoot& root, std::vector<uint8_t>& bytes,
    ScanCounters* counters, PositionIOBudget* budget)
{
    if (!RelFileNodeEquals(index->rd_node, root.relFileNode) ||
        (!IsEmptyDirectory(root.directory) && !IsValidExtent(root.directory, POSITION_STORAGE_MAX_DIRECTORY_BYTES))) {
        InvalidStorage(index, POSITION_STORAGE_META_BLOCK);
    }
    if (counters != nullptr) {
        ReserveScanMemory(counters, counters->directoryScratchBytes, 2 * static_cast<uint64_t>(root.directory.byteSize));
    }
    ReadExtentBytes(index, PageKind::Directory, root.directory, 0, root.directory.byteSize, bytes,
        counters == nullptr ? nullptr : &counters->directoryPageAccesses, budget);
}

bool TryPublishPositionRoot(Relation index, const StorageRoot& expected, const StorageExtent& replacement,
    StorageRoot* published)
{
    CheckPermanentStorage(index);
    if (!RelFileNodeEquals(index->rd_node, expected.relFileNode)) {
        return false;
    }
    if (!IsEmptyDirectory(replacement)) {
        if (replacement.firstSlot != 0 || !IsValidExtent(replacement, POSITION_STORAGE_MAX_DIRECTORY_BYTES)) {
            InvalidStorage(index, replacement.firstBlock);
        }
        // Only reference directory extents that were already written and logged.
        uint8_t first;
        ReadExtentSlice(index, PageKind::Directory, replacement, 0, sizeof(first), &first);
    }
    Buffer buffer = ReadPositionBuffer(index, POSITION_STORAGE_META_BLOCK, BUFFER_LOCK_EXCLUSIVE);
    StorageRoot current = {};
    current.relFileNode = index->rd_node;
    if (!DecodeMeta(BufferGetPage(buffer), current) || current.generation == UINT64_MAX) {
        UnlockReleaseBuffer(buffer);
        InvalidStorage(index, POSITION_STORAGE_META_BLOCK);
    }
    if (current.generation != expected.generation || current.directory.firstBlock != expected.directory.firstBlock ||
        current.directory.byteSize != expected.directory.byteSize) {
        UnlockReleaseBuffer(buffer);
        return false;
    }
    GenericXLogState* state = GenericXLogStart(index);
    Page page = GenericXLogRegisterBuffer(state, buffer, 0);
    ++current.generation;
    current.directory = replacement;
    SetMeta(page, current.generation, current.directory);
    GenericXLogFinish(state);
    UnlockReleaseBuffer(buffer);
    if (published != nullptr) {
        *published = current;
    }
    return true;
}

void WritePositionPostingBlock(Relation index, const PostingBlockData& data, BlockDirectoryEntry& entry,
    PositionIOBudget* budget, bool building)
{
    PostingBlockHeader header = {};
    if (!ValidatePostingBlock(data) ||
        !DecodePostingBlockHeader(PostingBlockBytes(data.header.data(), data.header.size()), &header)) {
        elog(ERROR, "cannot store an invalid BM25 position posting block");
    }
    const BytePart parts[] = {
        {data.header.data(), data.header.size()},
        {data.keys.data(), data.keys.size()},
        {data.stats.data(), data.stats.size()},
        {data.positions.data(), data.positions.size()},
    };
    const Size size = data.header.size() + data.keys.size() + data.stats.size() + data.positions.size();
    StorageExtent extent;
    if (size <= MAX_PACKED_BYTES) {
        uint8_t* packed = static_cast<uint8_t*>(palloc(size));
        Size offset = 0;
        for (const BytePart& part : parts) {
            errno_t rc = memcpy_s(packed + offset, size - offset, part.data, part.size);
            securec_check(rc, "", "");
            offset += part.size;
        }
        extent = WritePacked(index, PageKind::Posting, packed, size, budget, building);
        pfree(packed);
    } else {
        extent = WriteExtent(index, PageKind::Posting, parts, lengthof(parts), size, budget, building);
    }
    entry.block = PositionAddress(extent.firstBlock, extent.firstSlot);
    entry.header = header;
}

void ReadPositionPostingHeader(Relation index, uint64_t block, PostingBlockHeader& header)
{
    StorageExtent extent;
    ReadPostingHeader(index, block, extent, header, nullptr);
}

bool InitPositionPageMap(Relation index, PositionPageMap& pages)
{
    const BlockNumber blocks = RelationGetNumberOfBlocks(index);
    const uint64_t bytes = (static_cast<uint64_t>(blocks) + 7) / 8;
    if (bytes == 0 || bytes > MAX_REACHABILITY_MAP_BYTES) {
        return false;
    }
    pages.blockCount = blocks;
    pages.live = static_cast<uint8_t*>(palloc0(static_cast<Size>(bytes)));
    pages.live[0] = 1;  // The metapage is never available for reuse.
    return true;
}

void MarkPositionBucketHeads(Relation index, PositionPageMap& pages, const TermDirectory& directory)
{
    if (!directory.HasStableBucketHeads()) {
        return;
    }
    const BlockNumber block = directory.bucketHeadBlock;
    if (block == POSITION_STORAGE_META_BLOCK || block >= pages.blockCount || IsMarked(pages, block)) {
        InvalidStorage(index, block);
    }
    Buffer buffer = ReadPositionBuffer(index, block, BUFFER_LOCK_SHARE);
    const bool valid = ValidatePageHeader(BufferGetPage(buffer), PageKind::BucketHeads, BUCKET_HEAD_BYTES);
    UnlockReleaseBuffer(buffer);
    if (!valid) {
        InvalidStorage(index, block);
    }
    pages.live[block / 8] |= static_cast<uint8_t>(1u << (block % 8));
}

void MarkPositionDirectoryExtent(Relation index, PositionPageMap& pages, const StorageExtent& extent)
{
    if (!IsEmptyDirectory(extent)) {
        MarkExtent(index, pages, PageKind::Directory, extent);
    }
}

void MarkPositionPostingExtent(Relation index, PositionPageMap& pages, const BlockDirectoryEntry& entry)
{
    const BlockNumber first = CheckedPostingBlock(index, entry.block);
    if (first >= pages.blockCount) {
        InvalidStorage(index, first);
    }
    StorageExtent extent;
    PostingBlockHeader header;
    ReadPostingHeader(index, entry.block, extent, header, nullptr);
    const auto& dir = entry.header;
    if (header.postingCount != dir.postingCount || header.accountingEncoding != dir.accountingEncoding ||
        header.keyBytes != dir.keyBytes ||
        header.statsBytes != dir.statsBytes || header.positionBytes != dir.positionBytes ||
        header.firstKey != dir.firstKey || header.lastKey != dir.lastKey || header.maxTf != dir.maxTf ||
        header.minDocumentLength != dir.minDocumentLength) {
        InvalidStorage(index, first);
    }
    MarkExtent(index, pages, PageKind::Posting, extent);
}

BlockNumber SweepPositionPages(Relation index, const PositionPageMap& pages)
{
    if (!PositionPageReuseEnabled(index) || pages.live == nullptr ||
        !CheckLockRelationOid(RelationGetRelid(index), AccessExclusiveLock) ||
        pages.blockCount != RelationGetNumberOfBlocks(index)) {
        return 0;
    }
    BlockNumber freePages = 0;
    for (BlockNumber block = 1; block < pages.blockCount; ++block) {
        CHECK_FOR_INTERRUPTS();
        if (IsMarked(pages, block)) {
            const auto packed = pages.slots.find(block);
            if (packed != pages.slots.end() &&
                !VarBlockSweepImmutablePage(index, MAIN_FORKNUM, block, packed->second.data(), packed->second.size())) {
                InvalidStorage(index, block);
            }
            continue;
        }
        Buffer buffer = ReadPositionBuffer(index, block, BUFFER_LOCK_EXCLUSIVE);
        if (!ValidatePageHeader(BufferGetPage(buffer), PageKind::Free, FREE_BYTES)) {
            auto* state = GenericXLogStart(index);
            Page page = GenericXLogRegisterBuffer(state, buffer, GENERIC_XLOG_FULL_IMAGE);
            PageInit(page, BLCKSZ, 0);
            SetHeader(page, PageKind::Free, FREE_BYTES);
            GenericXLogFinish(state);
        }
        UnlockReleaseBuffer(buffer);
        // The FSM is only a hint, and the free marker has already been logged.
        RecordFreeIndexPage(index, block);
        ++freePages;
    }
    IndexFreeSpaceMapVacuum(index);
    return freePages;
}

RelationPostingSource::RelationPostingSource(Relation index, ScanCounters* counters, PositionIOBudget* budget,
    bool cachePositions, const PositionTileSnapshots* tiles)
    : index_(index), relFileNode_(index->rd_node), counters_(counters), budget_(budget),
      tiles_(tiles), cachePositions_(cachePositions && budget == nullptr)
{}

void RelationPostingSource::ReadCachedPositions(Size offset, Size size, std::vector<uint8_t>& bytes,
    uint64_t* accesses)
{
    bytes.resize(size);
    if (size != 0 && !positionPage_) {
        positionPage_.reset(new uint8_t[PAYLOAD_BYTES]);
    }
    Size written = 0;
    while (written < size) {
        const Size pageIndex = offset / PAYLOAD_BYTES;
        const Size pageOffset = pageIndex * PAYLOAD_BYTES;
        const Size chunk = ExtentChunkSize(extent_, pageOffset);
        const BlockNumber block = extent_.firstBlock + static_cast<BlockNumber>(pageIndex);
        if (cachedPositionPage_ != block) {
            ReadExtentSlice(index_, PageKind::Posting, extent_, pageOffset, chunk, positionPage_.get(), accesses);
            cachedPositionPage_ = block;
        }
        const Size inPage = offset - pageOffset;
        const Size copied = Min(size - written, chunk - inPage);
        errno_t rc = memcpy_s(bytes.data() + written, size - written, positionPage_.get() + inPage, copied);
        securec_check(rc, "", "");
        offset += copied;
        written += copied;
    }
}

bool RelationPostingSource::ReadBytes(uint64_t block, PostingStream stream, Size offset, Size size,
    std::vector<uint8_t>& bytes)
{
    if (!RelFileNodeEquals(index_->rd_node, relFileNode_)) {
        return false;
    }
    if (tiles_ != nullptr && !tiles_->empty()) {
        const auto tile = tiles_->find(block);
        if (tile != tiles_->end()) {
            // Keys, scores and positions must come from the same copied tile as the directory header.
            const std::vector<uint8_t>* contents;
            switch (stream) {
                case PostingStream::Keys:
                    contents = &tile->second.keys;
                    break;
                case PostingStream::Stats:
                    contents = &tile->second.stats;
                    break;
                case PostingStream::Positions:
                    contents = &tile->second.positions;
                    break;
                default:
                    return false;
            }
            if (offset > contents->size() || size > contents->size() - offset) {
                return false;
            }
            const auto start = contents->begin() + offset;
            bytes.assign(start, start + size);
            return true;
        }
    }
    auto* accesses = counters_ == nullptr ? nullptr : &counters_->postingPageAccesses;
    if (headerBlock_ != block) {
        if (budget_ != nullptr) {
            budget_->Charge(1);
        }
        ReadPostingHeader(index_, block, extent_, header_, accesses);
        if (extent_.firstSlot != 0) {
            ReadExtentBytes(index_, PageKind::Posting, extent_, 0, extent_.byteSize, packedPosting_, accesses, budget_);
        } else {
            packedPosting_.clear();
        }
        headerBlock_ = block;
        cachedPositionPage_ = InvalidBlockNumber;
    }
    Size streamStart = BM25_POSITION_BLOCK_HEADER_SIZE;
    Size streamSize = 0;
    switch (stream) {
        case PostingStream::Keys:
            streamSize = header_.keyBytes;
            break;
        case PostingStream::Stats:
            streamStart += header_.keyBytes;
            streamSize = header_.statsBytes;
            break;
        case PostingStream::Positions:
            streamStart += header_.keyBytes + header_.statsBytes;
            streamSize = header_.positionBytes;
            break;
        default:
            return false;
    }
    if (offset > streamSize || size > streamSize - offset) {
        return false;
    }
    if (!packedPosting_.empty()) {
        const auto start = packedPosting_.begin() + streamStart + offset;
        bytes.assign(start, start + size);
    } else if (stream == PostingStream::Positions && cachePositions_) {
        ReadCachedPositions(streamStart + offset, size, bytes, accesses);
    } else {
        ReadExtentBytes(index_, PageKind::Posting, extent_, streamStart + offset, size, bytes, accesses, budget_);
    }
    return true;
}

}  // namespace bm25_position
