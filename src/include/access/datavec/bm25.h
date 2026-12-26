/*
* Copyright (c) 2025 Huawei Technologies Co.,Ltd.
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
 * See the Mulan PSL v2 for more details.
 * -------------------------------------------------------------------------
 *
 * bm25_vec_inverted_index.h
 *
 * IDENTIFICATION
 *        src/include/access/datavec/bm25_vec_inverted_index.h
 *
 * -------------------------------------------------------------------------
 */

#ifndef BM25_H
#define BM25_H

#include "postgres.h"
#include "storage/buf/bufpage.h"
#include "access/genam.h"
#include "access/itup.h"
#include "access/generic_xlog.h"
#include "lib/pairingheap.h"
#include "nodes/execnodes.h"
#include "access/generic_xlog.h"
#include "catalog/pg_operator.h"
#include "port.h" /* for random() */
#include "access/datavec/vecindex.h"

#define BM25_VERSION 1
#define BM25_VERSION_VARBLOCK_POSTING 2
#define BM25_MAGIC_NUMBER 0x14FF1A8

/*
 * Raw BM25DocumentItem / BM25DocForwardItem arrays on index pages: indexes built before
 * BM25_VERSION_VARBLOCK_POSTING used sizeof(PageHeaderData); newer indexes use the aligned
 * page header end (see bufpage.h PageGetContents). Must match on-disk layout for indexVersion.
 */
static inline Size BM25PageDocumentAreaOffset(uint32 indexVersion)
{
    if (indexVersion >= BM25_VERSION_VARBLOCK_POSTING) {
        return (Size)MAXALIGN(SizeOfPageHeaderData);
    }
    return sizeof(PageHeaderData);
}
#define BM25_PAGE_ID 0xFF85
#define BM25_POSITION_TOKEN_PAGE_ID 0xFF86

#define BM25PageGetOpaque(page) ((BM25PageOpaque)PageGetSpecialPointer(page))
#define BM25PageGetMeta(page) ((BM25MetaPageData *)PageGetContents(page))
#define BM25PageGetDocMeta(page) ((BM25DocumentMetaPageData *)PageGetContents(page))
#define BM25PageGetDocForwardMeta(page) ((BM25DocForwardMetaPageData *)PageGetContents(page))

/* Preserved page numbers */
#define BM25_METAPAGE_BLKNO 0
#define BM25_LOCK_BLKNO 1
#define BM25_INVALID_DOC_ID 0xFFFFFFFF
#define BM25_PAGE_DATASIZE 8000
#define BM25_DOCUMENT_ITEM_SIZE (MAXALIGN(sizeof(BM25DocumentItem)))
#define BM25_DOCUMENT_MAX_COUNT_IN_PAGE (BM25_PAGE_DATASIZE / BM25_DOCUMENT_ITEM_SIZE)
#define BM25_DOCUMENT_FORWARD_ITEM_SIZE (MAXALIGN(sizeof(BM25DocForwardItem)))
#define BM25_DOC_FORWARD_MAX_COUNT_IN_PAGE (BM25_PAGE_DATASIZE / BM25_DOCUMENT_FORWARD_ITEM_SIZE)
#define BM25_MAX_TOKEN_LEN 100
#define BM25_BUCKET_PAGE_ITEM_SIZE 2
#define BM25_POSTING_ITEM_ALIGNED_SIZE MAXALIGN(sizeof(BM25TokenPostingItem))

typedef struct BM25ScanData {
    uint32 docId;
    float score;
    ItemPointerData heapCtid;
    bool hasDocHash;
    uint32 docHash;
    uint32 nextScore;
} BM25ScanData;

typedef struct BM25TokenData {
    uint32 hashValue;
    uint32 tokenId;
    uint32 tokenFreq;
    char tokenValue[BM25_MAX_TOKEN_LEN];
} BM25TokenData;

typedef struct BM25TokenizedDocData {
    BM25TokenData* tokenDatas;
    uint32 tokenCount;
    uint32 docLength;
} BM25TokenizedDocData;

struct BM25LocalScanState;

typedef struct BM25ScanOpaqueData {
    uint32 cursor;
    BM25ScanData* candDocs;
    uint32 candNums;
    uint32 expectedCandNums;
    uint32 expandedTimes;
    unsigned char* docIdMask;
    uint32 docIdMaskSize;
    uint32 scanMaxDocId;
    HTAB* globalDfMap;
    MemoryContext scanMcxt;
    uint64 globalDocumentCount;
    uint64 globalTokenCount;
    struct BM25ScanDocScoreHashTable *scores;
    struct BM25LocalScanState *localState;
} BM25ScanOpaqueData;

typedef BM25ScanOpaqueData *BM25ScanOpaque;

/* BM25 index options */
typedef struct Bm25Options {
    int32 vl_len_;   /* varlena header */
    char *dictPath;  /* base directory for custom Jieba dictionary */
    bool positions;
    int64 analyzerVersion;  /* explicit analyzer on position index creation; 0 inherits the binding */
} Bm25Options;

static inline bool Bm25HasPositions(Relation index)
{
    return index != NULL && index->rd_options != NULL &&
        reinterpret_cast<const Bm25Options*>(index->rd_options)->positions;
}

static inline int64 Bm25GetRequestedAnalyzerVersion(Relation index)
{
    return index == NULL || index->rd_options == NULL ? 0 :
        reinterpret_cast<const Bm25Options*>(index->rd_options)->analyzerVersion;
}

/* Persisted value selecting the environment-local default tokenizer dictionary. */
extern const char* const DEFAULT_TOKENIZER_CACHE_KEY;

/* Returned paths are owned by the current memory context. */
char* Bm25GetDefaultDictBasePath(void);
char* Bm25ValidateDictPath(const char* dictPath);

static inline char* Bm25OptionsGetDictPath(void* basePtr)
{
    if (basePtr == NULL)
        return NULL;
    Bm25Options* opts = (Bm25Options*)basePtr;
    if (opts->dictPath == NULL)
        return NULL;
    return (char*)basePtr + *(int*)(&opts->dictPath);
}

/* Get dict_path from index reloptions; returns NULL if not set (use default) */
static inline const char* Bm25GetDictPath(Relation index)
{
    if (index == NULL || index->rd_options == NULL)
        return NULL;
    return Bm25OptionsGetDictPath(index->rd_options);
}

typedef struct BM25EntryPages {
    BlockNumber lockPage;
    BlockNumber documentMetaPage;
    BlockNumber docForwardPage;
    BlockNumber hashBucketsPage;
    BlockNumber docmentFreePage;
    BlockNumber docmentFreeInsertPage;

    uint32 maxHashBucketCount;
} BM25EntryPages;

typedef struct BM25MetaPageData {
    uint32 magicNumber;
    uint32 version;
    BM25EntryPages entryPageList;

    /* statics */
    uint32 documentCount;
    uint64 tokenCount;
    uint32 nextDocId;
    uint32 nextTokenId;
    bool lastBacthInsertFailed;
} BM25MetaPageData;

typedef BM25MetaPageData *BM25MetaPage;

typedef struct BM25PageOpaqueData {
    BlockNumber nextblkno;
    uint16 unused;
    uint16 page_id; /* for identification of BM25 indexes */
} BM25PageOpaqueData;

typedef BM25PageOpaqueData *BM25PageOpaque;

typedef struct BM25DocumentMetaPageData {
    BlockNumber startDocPage;
    BlockNumber lastDocPage;
    uint32 docCapacity;

    BlockNumber docBlknoTable;
    BlockNumber docBlknoInsertPage;
} BM25DocumentMetaPageData;

typedef BM25DocumentMetaPageData *BM25DocMetaPage;

typedef struct BM25DocForwardMetaPageData {
    BlockNumber startPage;
    BlockNumber lastPage;
    uint64 size;
    uint64 capacity;

    BlockNumber docForwardBlknoTable;
    BlockNumber docForwardBlknoInsertPage;
} BM25DocForwardMetaPageData;

typedef BM25DocForwardMetaPageData *BM25DocForwardMetaPage;

typedef struct BM25DocForwardItem {
    uint32 tokenId;
    uint32 tokenHash;
    uint32 docId;
} BM25DocForwardItem;

typedef struct BM25DocumentItem {
    IndexTupleData ctid;
    uint32 docId;
    uint32 docLength;
    bool isActived;
    /* Former padding. Only valid on an active V2 item tagged by its writer. */
    uint32 docHash;
    uint64 tokenStartIdx;
    uint64 tokenEndIdx;
} BM25DocumentItem;

#define BM25_DOC_HASH_VALID INDEX_AM_RESERVED_BIT

/* Do not derive these on-disk expectations from the struct they guard. */
static constexpr Size BM25_DISK_DOC_SIZE = 40;
static constexpr Size BM25_DISK_DOC_HASH_OFFSET = 20;
static constexpr Size BM25_DISK_TOKEN_START_OFFSET = 24;
static constexpr Size BM25_DISK_TOKEN_END_OFFSET = 32;
static constexpr Size BM25_DISK_DOCS_PER_PAGE = 200;

static_assert(sizeof(BM25DocumentItem) == BM25_DISK_DOC_SIZE &&
    offsetof(BM25DocumentItem, docHash) == BM25_DISK_DOC_HASH_OFFSET &&
    offsetof(BM25DocumentItem, tokenStartIdx) == BM25_DISK_TOKEN_START_OFFSET &&
    offsetof(BM25DocumentItem, tokenEndIdx) == BM25_DISK_TOKEN_END_OFFSET &&
    BM25_DOCUMENT_MAX_COUNT_IN_PAGE == BM25_DISK_DOCS_PER_PAGE, "BM25 document page layout changed");

/* Active V2 slots use the AM bit for the CRC. On inactive slots it denotes
 * ownership only after the page has been converted to the WAL array layout.
 * A valid TID means inserting; an invalid TID means approved for retirement. */
static inline bool BM25ArrayHasWalLayout(Page page)
{
    return ((PageHeader)page)->pd_upper == BM25PageDocumentAreaOffset(BM25_VERSION_VARBLOCK_POSTING);
}

static inline bool BM25DocPending(const BM25DocumentItem *doc)
{
    return !doc->isActived && (doc->ctid.t_info & INDEX_AM_RESERVED_BIT) != 0;
}

static inline bool BM25DocRetiring(const BM25DocumentItem *doc)
{
    return BM25DocPending(doc) && !ItemPointerIsValid(&doc->ctid.t_tid);
}

static inline BM25DocumentItem *BM25DocSlot(Page page, uint32 docId)
{
    return (BM25DocumentItem *)((char *)page + BM25PageDocumentAreaOffset(BM25_VERSION_VARBLOCK_POSTING) +
        (docId % BM25_DOCUMENT_MAX_COUNT_IN_PAGE) * BM25_DOCUMENT_ITEM_SIZE);
}

struct BM25DocumentReservation {
    uint32 docId;
    BlockNumber block;
    uint64 start;
    uint64 end;
    bool reused;
};

struct BM25DeleteTarget {
    uint32 docId;
    bool allowMissing;
};

Page BM25RegisterArray(GenericXLogState *state, Buffer buf, bool documentPage = false);
BM25DocumentReservation BM25ReserveDocument(Relation index, const BM25EntryPages &pages, ItemPointer ctid,
    uint32 tokenCount);
float BM25BeginPostings(Relation index, const BM25DocumentReservation &slot, uint32 length);
void BM25ActivateDocument(Relation index, const BM25DocumentReservation &slot, uint32 docHash);

typedef struct BM25FreeDocumentItem {
    uint32 docId;
    uint32 tokenCapacity;
} BM25FreeDocumentItem;

/* 2 BlockNumber in each BM25HashBucketItem (8-byte alignment) */
typedef struct BM25HashBucketItem {
    BlockNumber bucketBlkno[BM25_BUCKET_PAGE_ITEM_SIZE];
} BM25HashBucketItem;

typedef BM25HashBucketItem *BM25HashBucketPage;

typedef struct BM25TokenMetaItem {
    uint32 tokenId;
    uint32 hashValue;
    uint32 docCount;
    BlockNumber postingBlkno;
    BlockNumber lastInsertBlkno;
    float maxScore;
    char token[BM25_MAX_TOKEN_LEN];
    /* VarBlock posting chain (version >= BM25_VERSION_VARBLOCK_POSTING) */
    ItemPointerData postingChainHead;
    ItemPointerData postingChainTail;
} BM25TokenMetaItem;

typedef BM25TokenMetaItem *BM25TokenMetaPage;

typedef struct BM25TokenPostingItem {
    uint32 docId;
    uint16 docLength;
    uint16 freq;
} BM25TokenPostingItem;

typedef BM25TokenPostingItem *BM25TokenPostingPage;

typedef struct BM25PageLocationInfo {
    BlockNumber blkno;
    OffsetNumber offno;
} BM25PageLocationInfo;

typedef struct BM25Shared {
    /* Immutable state */
    Oid heaprelid;
    Oid indexrelid;

    /* Mutex for mutable state */
    slock_t mutex;

    /* Mutable state */
    int nparticipantsdone;
    double reltuples;

    BM25EntryPages bm25EntryPages;

    ParallelHeapScanDescData heapdesc;
} BM25Shared;

typedef struct BM25Leader {
    int nparticipanttuplesorts;
    BM25Shared *bm25shared;
} BM25Leader;

typedef struct BM25ReorderShared {
    BM25PageLocationInfo *startPageLocation;
    uint32 batchCount;
    uint32 curThreadId;
    Oid heaprelid;
    Oid indexrelid;
} BM25ReorderShared;

typedef struct BM25BuildState {
    /* Info */
    Relation heap;
    Relation index;
    IndexInfo *indexInfo;
    ForkNumber forkNum;

    BM25EntryPages bm25EntryPages;

    /* Statistics */
    double indtuples;
    double reltuples;

    /* Support functions */
    FmgrInfo *procinfo;
    Oid collation;

    /* Memory */
    MemoryContext tmpCtx;

    BM25Leader *bm25leader;
} BM25BuildState;

struct BM25ScanCursor {
public:
	BM25ScanCursor() {}
    BM25ScanCursor(Relation indexRel, const BlockNumber postingBlock, float tokenMaxScore, float idfVal,
        unsigned char* docIdMask, uint32 scanMaxDocId)
        : tokenPostingBlock(postingBlock),
          qTokenMaxScore(tokenMaxScore),
          qTokenIDFVal(idfVal),
          curBlkno(postingBlock),
          curOffset(InvalidOffsetNumber),
          curDocId(BM25_INVALID_DOC_ID),
          tokenFreqInDoc(0.0f),
          curDocLength(0.0f),
          index(indexRel),
          docIdfilter(docIdMask),
          maxDocId(scanMaxDocId),
          buf(InvalidBuffer),
          page(NULL),
          useVarBlock(false),
          postingChainHead(),
          curPayloadOffset(0)
    {
        ItemPointerSetInvalid(&postingChainHead);
        ItemPointerSetInvalid(&curChunkCtid);
        Next(true);
    }
    BM25ScanCursor(Relation indexRel, const ItemPointerData *postingChainHeadArg, float tokenMaxScore, float idfVal,
        unsigned char* docIdMask, uint32 scanMaxDocId)
        : tokenPostingBlock(InvalidBlockNumber),
          qTokenMaxScore(tokenMaxScore),
          qTokenIDFVal(idfVal),
          curBlkno(InvalidBlockNumber),
          curOffset(InvalidOffsetNumber),
          curDocId(BM25_INVALID_DOC_ID),
          tokenFreqInDoc(0.0f),
          curDocLength(0.0f),
          index(indexRel),
          docIdfilter(docIdMask),
          maxDocId(scanMaxDocId),
          buf(InvalidBuffer),
          page(NULL),
          useVarBlock(true),
          postingChainHead(),
          curPayloadOffset(0)
    {
        if (postingChainHeadArg != NULL && ItemPointerIsValid(postingChainHeadArg)) {
            postingChainHead = *postingChainHeadArg;
            curChunkCtid = *postingChainHeadArg;
        } else {
            ItemPointerSetInvalid(&curChunkCtid);
            useVarBlock = false;
        }
        Next(true);
    }

    void Next(bool isInit = false);
    void Seek(uint32 docId);
    void Close();

    BlockNumber tokenPostingBlock; /* first block number of inverted list (version 1) */
    float qTokenMaxScore;
    float qTokenIDFVal;

    /* update when iterator */
    BlockNumber curBlkno;
    OffsetNumber curOffset;
    uint32 curDocId;
    float tokenFreqInDoc; /* number of the token in cur doc */
    float curDocLength; /* number of the token in cur doc */
    Relation index;
    unsigned char* docIdfilter;
    uint32 maxDocId;
    Buffer buf;
    Page page;

    /* VarBlock posting chain (version >= BM25_VERSION_VARBLOCK_POSTING) */
    bool useVarBlock;
    ItemPointerData postingChainHead;
    ItemPointerData curChunkCtid;
    uint32 curPayloadOffset;
    /* The chunk and its upper bound are valid only while buf is pinned and share-locked. */
    const struct VarBlockChunkHeader *chunk = nullptr;
    uint32 chunkLastDocId = 0;
};  // struct BM25ScanCursor

struct BM25Scorer : public BaseObject {
public:
    float m_k1;
    float m_b;
    float m_avgdl;

    float GetDocBM25Score(float tf, float docLen)
    {
        return tf * (m_k1 + 1) / (tf + m_k1 * (1 - m_b + m_b * (docLen / m_avgdl)));
    }

    BM25Scorer(float k1, float b, float avgdl)
        : m_k1(k1), m_b(b), m_avgdl(avgdl)
    {}
};  // struct BM25Scorer

/* Methods */
extern void LogNewpageRange(Relation rel, ForkNumber forknum, BlockNumber startblk, BlockNumber endblk, bool page_std);
extern int PlanCreateIndexWorkers(Relation heapRelation, IndexInfo *indexInfo);
Buffer BM25NewBuffer(Relation index, ForkNumber forkNum);
void BM25InitPage(Buffer buf, Page page);
void BM25InitRegisterPage(Relation index, Buffer *buf, Page *page, GenericXLogState **state);
void BM25GetPage(Relation index, Page *page, Buffer buf, GenericXLogState **state, bool building);
void BM25CommitBuf(Buffer buf, GenericXLogState **state, bool building, bool releaseBuf = true);
void BM25GetMetaPageInfo(Relation index, BM25MetaPage metap);
void BM25AppendPage(Relation index, Buffer *buf, Page *page, ForkNumber forkNum, GenericXLogState **state,
    bool building);

using BM25TokenPageVisitor = bool (*)(Buffer, Page, void *);
using BM25TokenPageAlloc = Buffer (*)(Relation, ForkNumber);

// Return the matching page or the last page, still pinned and locked. The visitor
// may inspect each page under the latch but must not retain its item addresses.
Buffer BM25FindTokenPage(Relation index, ForkNumber forkNum, BlockNumber head, int lockMode,
    BM25TokenPageVisitor visit, void *arg, bool *found, uint64 *pageVisits = nullptr, uint16 pageId = BM25_PAGE_ID);

// Consume the pinned, exclusively latched tail, or start an unpublished chain
// when no tail exists. The allocator must return a fresh, exclusively latched page.
ItemPointerData BM25AppendTokenItem(Relation index, ForkNumber forkNum, Buffer tail, Item data, Size size,
    bool building, BM25TokenPageAlloc allocate = BM25NewBuffer, uint16 pageId = BM25_PAGE_ID);
void BM25GetMetaPageInfo(Relation index, BM25MetaPage metap);
/* Online VarBlock writers never unlink a chunk or move postings to an existing neighbour. */
void BM25InsertPosting(Relation index, const BM25PageLocationInfo &location, const BM25TokenPostingItem &item,
    float score);
void BM25DeletePostings(Relation index, const BM25PageLocationInfo &location, ItemPointerData head,
    const BM25DeleteTarget *docIds, size_t count);
void BM25RetireDocuments(Relation index, const BM25EntryPages &pages, const BM25DocumentItem *docs, size_t count);
/* Allocation order does not imply publication order. Only the legacy page format uses this hint. */
uint32 BM25AllocateDocId(Relation index, bool building, uint32 docTokenCount, bool *docIdIsMonotonicNew);
uint32 BM25AllocateTokenId(Relation index, bool building);
void BM25IncreaseDocAndTokenCount(Relation index, uint32 tokenCount, float &avgdl, bool building);
void RecordDocBlkno2DocBlknoTable(Relation index, BM25DocMetaPage docMetaPage,
    BlockNumber newDocBlkno, bool building, ForkNumber forkNum);
BlockNumber SeekBlocknoForDoc(Relation index, uint32 docId, BlockNumber docBlknoTable);
bool FindTokenMeta(BM25TokenData &tokenData, BM25PageLocationInfo &tokenMetaLocation, Buffer buf, Page page);
BM25TokenizedDocData BM25DocumentTokenize(const char* doc, const char* dictPath = nullptr, bool cutForSearch = false);
void RecordDocForwardBlkno2DocForwardBlknoTable(Relation index, BM25DocForwardMetaPage metaForwardPage,
    BlockNumber newDocForwardBlkno, bool building, ForkNumber forkNum);
BlockNumber SeekBlocknoForForwardToken(Relation index, uint64 forwardIdx, BlockNumber docForwardBlknoTable);
void BM25BatchInsertRecord(Relation index);
void BM25BatchInsertAbort();
void BM25BatchInsertResetRecord();

Datum bm25build(PG_FUNCTION_ARGS);
Datum bm25buildempty(PG_FUNCTION_ARGS);
Datum bm25insert(PG_FUNCTION_ARGS);
Datum bm25beginscan(PG_FUNCTION_ARGS);
Datum bm25rescan(PG_FUNCTION_ARGS);
Datum bm25gettuple(PG_FUNCTION_ARGS);
Datum bm25endscan(PG_FUNCTION_ARGS);
Datum bm25bulkdelete(PG_FUNCTION_ARGS);
Datum bm25vacuumcleanup(PG_FUNCTION_ARGS);
Datum bm25costestimate(PG_FUNCTION_ARGS);
Datum bm25options(PG_FUNCTION_ARGS);
Datum bm25_scores_textarr(PG_FUNCTION_ARGS);
Datum bm25_scores_text(PG_FUNCTION_ARGS);
Datum bm25_shard_stat(PG_FUNCTION_ARGS);
Datum bm25_table_stat(PG_FUNCTION_ARGS);
Datum bm25_table_stat_2(PG_FUNCTION_ARGS);
Datum bm25_table_stat_3(PG_FUNCTION_ARGS);

extern IndexBuildResult* bm25build_internal(Relation heap, Relation index, IndexInfo *indexInfo);
extern void bm25rescan_internal(IndexScanDesc scan, ScanKey keys, int nkeys, ScanKey orderbys, int norderbys);
extern void bm25buildempty_internal(Relation index);
extern bool bm25insert_internal(Relation index, Datum *values, ItemPointer heapCtid);
extern IndexScanDesc bm25beginscan_internal(Relation rel, int nkeys, int norderbys);
extern bool bm25gettuple_internal(IndexScanDesc scan, ScanDirection dir);
extern void bm25endscan_internal(IndexScanDesc scan);
extern IndexBulkDeleteResult *bm25vacuumcleanup_internal(IndexVacuumInfo *info, IndexBulkDeleteResult *stats);
extern IndexBulkDeleteResult *bm25bulkdelete_internal(IndexVacuumInfo *info, IndexBulkDeleteResult *stats,
    IndexBulkDeleteCallback callback, void *callbackState);

#endif // BM25_H
