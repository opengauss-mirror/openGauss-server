/*
 * Copyright (c) 2026 Huawei Technologies Co., Ltd.
 * openGauss-server is licensed under Mulan PSL v2.
 * You can use this software according to the terms and conditions of the Mulan PSL v2.
 * You may obtain a copy of Mulan PSL v2 at:
 *          http://license.coscl.org.cn/MulanPSL2
 * THIS SOFTWARE IS PROVIDED ON AN "AS IS" BASIS, WITHOUT WARRANTIES OF ANY KIND,
 * EITHER EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO NON-INFRINGEMENT,
 * MERCHANTABILITY OR FIT FOR A PARTICULAR PURPOSE.
 * See the Mulan PSL v2 for more details.
 *
 * -------------------------------------------------------------------------
 *
 * bm25scan.cpp
 *
 * IDENTIFICATION
 *        src/gausskernel/storage/access/datavec/bm25scan.cpp
 *
 * -------------------------------------------------------------------------
 */

#include "postgres.h"
#include <algorithm>
#include <array>
#include <cmath>
#include <limits>
#include <memory>
#include <new>
#include <vector>
#include "utils/array.h"
#include "utils/builtins.h"
#include "utils/hsearch.h"
#include "access/xlog.h"
#include "access/sdir.h"
#include "zlib.h"
#include "access/relscan.h"
#include "access/genam.h"
#include "access/heapam.h"
#include "catalog/index.h"
#include "catalog/pg_partition_fn.h"
#include "access/tableam.h"
#include "db4ai/bayesnet.h"
#include "access/datavec/bm25heap.h"
#include "access/datavec/bm25.h"
#include "access/datavec/varblock.h"
#include "storage/buf/bufmgr.h"
#include "storage/buf/bufpage.h"
#include "nodes/plannodes.h"
#include "nodes/primnodes.h"
#include "executor/exec/execdesc.h"
#include "executor/spi.h"
#include "utils/guc.h"
#include "utils/partcache.h"
#include "access/datavec/bm25_plain_topk.h"
#include "access/datavec/bm25_position_heap_cursor.h"
#include "access/datavec/bm25_position_topk.h"
#include "catalog/pg_am.h"
#include "catalog/heap.h"
#include "catalog/pg_type.h"
#include "executor/executor.h"
#include "executor/instrument.h"
#include "portability/instr_time.h"
#include "utils/memutils.h"
#include "utils/snapmgr.h"
#include "utils/sortsupport.h"

const uint32 DEFAULT_EXPAND_TIME = 8;
const float BM25_DEFAULT_OFFSET = 0.5f;

/* Skip the global-avgdl rescore when local and global avgdl differ by less than this ratio. */
const float BM25_GLOBAL_AVGDL_SKIP_RATIO = 0.01f;
#define BM25_GLOBAL_DF_INITIAL_SIZE 32
#define BM25_STAT_PREFIX_LENGTH 2
#define BM25_TOKEN_STAT_PREFIX_LENGTH 3

/* docId mask bitmap: one bit per document, packed byte-wise */
#define BM25_DOCID_MASK_BITS_PER_BYTE 8u

/* Distributed global IDF: parsed scan-local view of bm25_global_stat. */
typedef struct GlobalDfEntry {
    char term[BM25_MAX_TOKEN_LEN];
    uint32 df;
} GlobalDfEntry;

/*
 * The bm25_global_stat wire format uses ';', ',' and ':' as separators. Terms containing
 * a separator cannot be represented without escaping, so omit them from the statistics
 * payload and let scans fall back to their local df.
 */
static inline bool Bm25TermIsDfEncodable(const char *term)
{
    if (term == NULL || term[0] == '\0' || strlen(term) >= BM25_MAX_TOKEN_LEN) {
        return false;
    }
    for (const unsigned char *cursor = (const unsigned char *)term; *cursor != '\0'; ++cursor) {
        if (*cursor == ';' || *cursor == ',' || *cursor == ':' ||
            *cursor == ' ' || (*cursor >= '\t' && *cursor <= '\r')) {
            return false;
        }
    }
    return true;
}

static void DestroyGlobalDfMap(HTAB *globalDfMap)
{
    if (globalDfMap != NULL) {
        hash_destroy(globalDfMap);
    }
}

static bool ParseBm25GlobalUint64(const char *value, uint64 *parsed)
{
    if (value == NULL || value[0] == '\0') {
        return false;
    }
    for (const char *cursor = value; *cursor != '\0'; ++cursor) {
        if (*cursor < '0' || *cursor > '9') {
            return false;
        }
    }
    errno = 0;
    char *end = NULL;
    unsigned long long number = strtoull(value, &end, 10);
    if (errno == ERANGE || end == value || *end != '\0') {
        return false;
    }
    *parsed = (uint64)number;
    return true;
}

static HTAB *BuildGlobalDfMap(MemoryContext scanMcxt, uint64 *globalDocumentCount,
    uint64 *globalTokenCount)
{
    const char *raw = u_sess->attr.attr_sql.bm25GlobalStat;
    if (raw == NULL || raw[0] == '\0') {
        return NULL;
    }

    *globalDocumentCount = 0;
    *globalTokenCount = 0;
    char *buffer = pstrdup(raw);
    char *firstSemi = strchr(buffer, ';');
    char *secondSemi = firstSemi == NULL ? NULL : strchr(firstSemi + 1, ';');
    if (firstSemi == NULL || secondSemi == NULL || firstSemi == buffer ||
        secondSemi == firstSemi + 1 || secondSemi[1] == '\0' ||
        strchr(secondSemi + 1, ';') != NULL || secondSemi[1] == ',' ||
        strstr(secondSemi + 1, ",,") != NULL || raw[strlen(raw) - 1] == ',') {
        pfree(buffer);
        return NULL;
    }
    *firstSemi = '\0';
    *secondSemi = '\0';
    uint64 documentCount = 0;
    uint64 tokenCount = 0;
    if (strncmp(buffer, "N=", BM25_STAT_PREFIX_LENGTH) != 0 ||
        strncmp(firstSemi + 1, "T=", BM25_STAT_PREFIX_LENGTH) != 0 ||
        !ParseBm25GlobalUint64(buffer + BM25_STAT_PREFIX_LENGTH, &documentCount) ||
        !ParseBm25GlobalUint64(firstSemi + BM25_TOKEN_STAT_PREFIX_LENGTH, &tokenCount) ||
        documentCount == 0 || documentCount > UINT_MAX || tokenCount < documentCount) {
        pfree(buffer);
        return NULL;
    }

    HASHCTL ctl;
    errno_t rc = memset_s(&ctl, sizeof(ctl), 0, sizeof(ctl));
    securec_check(rc, "\0", "\0");
    ctl.keysize = BM25_MAX_TOKEN_LEN;
    ctl.entrysize = sizeof(GlobalDfEntry);
    ctl.hcxt = scanMcxt;
    HTAB *globalDfMap =
        hash_create("BM25 Global DF", BM25_GLOBAL_DF_INITIAL_SIZE, &ctl, HASH_ELEM | HASH_CONTEXT);

    char *saveptr = NULL;
    char *pair = strtok_r(secondSemi + 1, ",", &saveptr);
    while (pair != NULL) {
        char *colon = strchr(pair, ':');
        if (colon == NULL || colon == pair || strchr(colon + 1, ':') != NULL) {
            DestroyGlobalDfMap(globalDfMap);
            pfree(buffer);
            return NULL;
        }
        *colon = '\0';
        uint64 df = 0;
        if (!Bm25TermIsDfEncodable(pair) || !ParseBm25GlobalUint64(colon + 1, &df) ||
            df == 0 || df > documentCount || df > UINT_MAX) {
            DestroyGlobalDfMap(globalDfMap);
            pfree(buffer);
            return NULL;
        }
        char key[BM25_MAX_TOKEN_LEN] = {0};
        rc = strncpy_s(key, BM25_MAX_TOKEN_LEN, pair, BM25_MAX_TOKEN_LEN - 1);
        securec_check(rc, "\0", "\0");
        bool found = false;
        GlobalDfEntry *entry = (GlobalDfEntry *)hash_search(globalDfMap, key, HASH_ENTER, &found);
        if (entry == NULL || found) {
            DestroyGlobalDfMap(globalDfMap);
            pfree(buffer);
            return NULL;
        }
        entry->df = (uint32)df;
        pair = strtok_r(NULL, ",", &saveptr);
    }
    *globalDocumentCount = documentCount;
    *globalTokenCount = tokenCount;
    pfree(buffer);
    return globalDfMap;
}

static uint32 LookupGlobalDf(HTAB *globalDfMap, const char *token)
{
    if (globalDfMap == NULL) {
        return 0;
    }
    char key[BM25_MAX_TOKEN_LEN] = {0};
    errno_t rc = strncpy_s(key, BM25_MAX_TOKEN_LEN, token, BM25_MAX_TOKEN_LEN - 1);
    securec_check(rc, "\0", "\0");
    bool found = false;
    GlobalDfEntry *entry = (GlobalDfEntry *)hash_search(globalDfMap, key, HASH_FIND, &found);
    return found ? entry->df : 0;
}

static inline bool Bm25GlobalStatsEnabled(BM25ScanOpaque so)
{
    return u_sess->attr.attr_sql.enable_bm25_global_idf &&
        so->globalDfMap != NULL && so->globalDocumentCount > 0;
}

typedef struct BM25QueryToken {
    BlockNumber tokenPostingBlock;
    float qTokenMaxScore;
    float qTokenIDFVal;
    ItemPointerData postingChainHead;
    bool useVarBlock;
    ItemPointerData tokenMetaCtid;
} BM25QueryToken;

typedef struct BM25QueryTokensInfo {
    BM25QueryToken *queryTokens;
    uint32 size;
} BM25QueryTokensInfo;

/* Keep LOCAL expansion batches on the same scoring scale during concurrent DML. */
struct BM25LocalScanState {
    BM25MetaPageData meta;
    BM25QueryTokensInfo tokens;
    bool initialized;
};

static void FindBucketsLocation(Page page, BM25TokenizedDocData &tokenizedQuery, BlockNumber *bucketsLocation,
    uint32 maxHashBucketCount, uint32 &bucketFoundCount)
{
    for (size_t tokenIdx = 0; tokenIdx < tokenizedQuery.tokenCount; tokenIdx++) {
        uint32 bucketIdx = tokenizedQuery.tokenDatas[tokenIdx].hashValue %
            (maxHashBucketCount * BM25_BUCKET_PAGE_ITEM_SIZE);
        BM25HashBucketPage bucketInfo =
            (BM25HashBucketPage)PageGetItem(page, PageGetItemId(page, (bucketIdx / BM25_BUCKET_PAGE_ITEM_SIZE) + 1));
        if (bucketsLocation[tokenIdx] == InvalidBlockNumber &&
            bucketInfo->bucketBlkno[bucketIdx % BM25_BUCKET_PAGE_ITEM_SIZE] != InvalidBlockNumber) {
            bucketsLocation[tokenIdx] = bucketInfo->bucketBlkno[bucketIdx % BM25_BUCKET_PAGE_ITEM_SIZE];
            bucketFoundCount++;
        }
    }
    return;
}

static void FindTokenInfo(BM25MetaPageData &meta, Page page, BlockNumber metaBlock,
    BM25TokenizedDocData &tokenizedQuery, BM25QueryToken *queryTokens, size_t tokenIdx,
    uint32 &tokenFoundCount, BM25ScanOpaque so)
{
    OffsetNumber maxoffno = PageGetMaxOffsetNumber(page);
    for (OffsetNumber offnoTokenMeta = FirstOffsetNumber; offnoTokenMeta <= maxoffno; offnoTokenMeta++) {
        BM25TokenMetaPage tokenMeta = (BM25TokenMetaPage)PageGetItem(page, PageGetItemId(page, offnoTokenMeta));
        if ((tokenMeta->hashValue == tokenizedQuery.tokenDatas[tokenIdx].hashValue) &&
            (strncmp(tokenMeta->token, tokenizedQuery.tokenDatas[tokenIdx].tokenValue, BM25_MAX_TOKEN_LEN - 1) == 0)) {
            /*
             * Distributed global IDF: use global N/df for this term when its global df is provided
             * (self-consistent); otherwise fall back to local N/df to avoid mixing scales.
             */
            float docN = (float)meta.documentCount;
            float docFreq = (float)tokenMeta->docCount;
            if (so->localState != NULL) {
                /* Term metadata may have advanced since the scan's metapage read. */
                docFreq = Min(docFreq, docN);
            }
            if (Bm25GlobalStatsEnabled(so)) {
                uint32 globalDf = LookupGlobalDf(so->globalDfMap, tokenMeta->token);
                if (globalDf >= 1 && globalDf <= so->globalDocumentCount) {
                    docN = (float)so->globalDocumentCount;
                    docFreq = (float)globalDf;
                }
            }
            queryTokens[tokenIdx].qTokenIDFVal = tokenizedQuery.tokenDatas[tokenIdx].tokenFreq *
                std::log(1 + (docN - docFreq + BM25_DEFAULT_OFFSET) / (docFreq + BM25_DEFAULT_OFFSET));
            queryTokens[tokenIdx].qTokenMaxScore = tokenMeta->maxScore;
            ItemPointerSet(&queryTokens[tokenIdx].tokenMetaCtid, metaBlock, offnoTokenMeta);
            if (meta.version >= BM25_VERSION_VARBLOCK_POSTING && ItemPointerIsValid(&tokenMeta->postingChainHead)) {
                queryTokens[tokenIdx].postingChainHead = tokenMeta->postingChainHead;
                queryTokens[tokenIdx].useVarBlock = true;
                queryTokens[tokenIdx].tokenPostingBlock = InvalidBlockNumber;
            } else {
                queryTokens[tokenIdx].tokenPostingBlock = tokenMeta->postingBlkno;
                queryTokens[tokenIdx].useVarBlock = false;
                ItemPointerSetInvalid(&queryTokens[tokenIdx].postingChainHead);
            }
            tokenFoundCount++;
            if (tokenFoundCount >= tokenizedQuery.tokenCount)
                return;
        }
    }
    return;
}

static BM25QueryToken *ScanIndexForTokenInfo(Relation index, const char *sentence, uint32 &tokenCount,
    uint32 &tokenFoundCount, BM25ScanOpaque so, bool cutForSearch = false)
{
    BM25TokenizedDocData tokenizedQuery = BM25DocumentTokenize(sentence, Bm25GetDictPath(index), cutForSearch);
    if (tokenizedQuery.tokenCount == 0) {
        tokenCount = 0;
        tokenFoundCount = 0;
        return nullptr;
    }
    tokenCount = tokenizedQuery.tokenCount;
    BM25QueryToken *queryTokens = (BM25QueryToken*)palloc0(sizeof(BM25QueryToken) * tokenizedQuery.tokenCount);
    BlockNumber *bucketsLocation = (BlockNumber*)palloc0(sizeof(BlockNumber) * tokenizedQuery.tokenCount);
    for (size_t tokenIdx = 0; tokenIdx < tokenizedQuery.tokenCount; tokenIdx++) {
        queryTokens[tokenIdx].tokenPostingBlock = InvalidBlockNumber;
        ItemPointerSetInvalid(&queryTokens[tokenIdx].postingChainHead);
        queryTokens[tokenIdx].useVarBlock = false;
        bucketsLocation[tokenIdx] = InvalidBlockNumber;
    }

   /* scan index for queryToken info */
    uint32 bucketFoundCount = 0;
    BM25MetaPageData meta;
    if (so->localState != NULL) {
        meta = so->localState->meta;
    } else {
        BM25GetMetaPageInfo(index, &meta);
    }
    BlockNumber hashBucketsBlkno = meta.entryPageList.hashBucketsPage;
    Buffer cHashBucketsbuf;
    Page cHashBucketspage;

    if (bucketFoundCount < tokenizedQuery.tokenCount && BlockNumberIsValid(hashBucketsBlkno)) {
        cHashBucketsbuf = ReadBuffer(index, hashBucketsBlkno);
        LockBuffer(cHashBucketsbuf, BUFFER_LOCK_SHARE);
        cHashBucketspage = BufferGetPage(cHashBucketsbuf);
        FindBucketsLocation(cHashBucketspage, tokenizedQuery, bucketsLocation, meta.entryPageList.maxHashBucketCount,
            bucketFoundCount);
        UnlockReleaseBuffer(cHashBucketsbuf);
    }

    tokenFoundCount = 0;
    for (size_t tokenIdx = 0; tokenIdx < tokenizedQuery.tokenCount; tokenIdx++) {
        if (!BlockNumberIsValid(bucketsLocation[tokenIdx])) {
            continue;
        }
        Buffer cTokenMetasbuf;
        Page cTokenMetaspage;
        BlockNumber nextTokenMetasBlkno = bucketsLocation[tokenIdx];
        while (tokenFoundCount < tokenizedQuery.tokenCount && BlockNumberIsValid(nextTokenMetasBlkno)) {
            cTokenMetasbuf = ReadBuffer(index, nextTokenMetasBlkno);
            LockBuffer(cTokenMetasbuf, BUFFER_LOCK_SHARE);
            cTokenMetaspage = BufferGetPage(cTokenMetasbuf);
            FindTokenInfo(meta, cTokenMetaspage, nextTokenMetasBlkno, tokenizedQuery,
                queryTokens, tokenIdx, tokenFoundCount, so);
            nextTokenMetasBlkno = BM25PageGetOpaque(cTokenMetaspage)->nextblkno;
            UnlockReleaseBuffer(cTokenMetasbuf);
        }
    }
    pfree(bucketsLocation);
    if (tokenizedQuery.tokenDatas != nullptr) {
        pfree(tokenizedQuery.tokenDatas);
    }
    if (tokenFoundCount == 0) {
        pfree(queryTokens);
        return nullptr;
    }
    return queryTokens;
}

static BM25QueryTokensInfo GetQueryTokens(Relation index, const char* sentence, BM25ScanOpaque so)
{
    uint32 tokenCount = 0;
    uint32 tokenFoundCount = 0;
    BM25QueryToken *queryTokens = ScanIndexForTokenInfo(index, sentence, tokenCount, tokenFoundCount, so);
    if (queryTokens == nullptr) {
        /* no token found, try to use cutForSearch to get tokens */
        queryTokens = ScanIndexForTokenInfo(index, sentence, tokenCount, tokenFoundCount, so, true);
    }
    if (queryTokens == nullptr) {
        BM25QueryTokensInfo tokensInfo{0};
        tokensInfo.queryTokens = nullptr;
        tokensInfo.size = 0;
        return tokensInfo;
    }

    BM25QueryToken *resQueryTokens = (BM25QueryToken*)palloc0(sizeof(BM25QueryToken) * tokenFoundCount);
    uint32 tokenFillIdx = 0;
    for (size_t tokenIdx = 0; tokenIdx < tokenCount; tokenIdx++) {
        bool hasPosting = BlockNumberIsValid(queryTokens[tokenIdx].tokenPostingBlock) ||
            (queryTokens[tokenIdx].useVarBlock && ItemPointerIsValid(&queryTokens[tokenIdx].postingChainHead));
        if (!hasPosting) {
            continue;
        }
        resQueryTokens[tokenFillIdx] = queryTokens[tokenIdx];
        tokenFillIdx++;
        if (tokenFillIdx >= tokenFoundCount) {
            break;
        }
    }
    pfree(queryTokens);
    BM25QueryTokensInfo tokensInfo{0};
    tokensInfo.queryTokens = resQueryTokens;
    /* Only tokens with real postings are filled into resQueryTokens. */
    tokensInfo.size = tokenFillIdx;
    return tokensInfo;
}

static void RefreshLocalPostingLocations(Relation index, BM25LocalScanState* state)
{
    /* VACUUM may replace posting chains between batches. Token metadata stays put. */
    for (uint32 i = 0; i < state->tokens.size; i++) {
        BM25QueryToken* token = &state->tokens.queryTokens[i];
        Buffer buf = ReadBuffer(index, ItemPointerGetBlockNumber(&token->tokenMetaCtid));
        LockBuffer(buf, BUFFER_LOCK_SHARE);
        Page page = BufferGetPage(buf);
        BM25TokenMetaPage meta = (BM25TokenMetaPage)PageGetItem(page,
            PageGetItemId(page, ItemPointerGetOffsetNumber(&token->tokenMetaCtid)));
        token->useVarBlock = state->meta.version >= BM25_VERSION_VARBLOCK_POSTING &&
            ItemPointerIsValid(&meta->postingChainHead);
        token->postingChainHead = meta->postingChainHead;
        token->tokenPostingBlock = token->useVarBlock ? InvalidBlockNumber : meta->postingBlkno;
        UnlockReleaseBuffer(buf);
    }
}

struct BM25ScanScoreHashEntry {
    bool isOccupied;
    uint32 hash;
    char* scoreKey;
    float score;

    void SetValues(uint32 hashVal, char* doc, float docScore)
    {
        isOccupied = true;
        hash = hashVal;
        scoreKey = doc;
        score = docScore;
    }
};

struct BM25ScanDocScoreHashTable : public BaseObject {
    static constexpr uint32 INIT_TABLE_CAPACITY = 16;
    static constexpr uint32 INIT_TABLE_SHIFT = 4;
    static constexpr uint8_t MAX_TABLE_SHIFT = 63;
public:
    BM25ScanDocScoreHashTable(uint32 maxDocCount, const char* query)
    {
        size_t capacity = INIT_TABLE_CAPACITY;
        uint8_t shift = INIT_TABLE_SHIFT;
        while (shift < MAX_TABLE_SHIFT && capacity < maxDocCount) {
            capacity <<= 1;
            shift++;
        }
        capacity <<= 1;
        scoreArray = (BM25ScanScoreHashEntry*)palloc0(sizeof(BM25ScanScoreHashEntry) * capacity);
        scoreHashCapacity = capacity;
        queryString = pg_strdup(query);
    }

    uint32 GetDocHash(const char* doc)
    {
        uint32_t crc = crc32(0, Z_NULL, 0);
        crc = crc32(crc, reinterpret_cast<const Bytef*>(doc), strlen(doc));
        return crc;
    }

    uint32 GetHashBucketIdxByHash(uint32 hash)
    {
        return (uint32)(hash % scoreHashCapacity);
    }

    void AddScore(float score, char *doc)
    {
        uint32 hash = GetDocHash(doc);
        uint32 bucketIdx = GetHashBucketIdxByHash(hash);
        while (bucketIdx < scoreHashCapacity) {
            BM25ScanScoreHashEntry* entry = &scoreArray[bucketIdx];
            if (!entry->isOccupied) {
                entry->SetValues(hash, doc, score);
                break;
            }
            bucketIdx = (bucketIdx + 1) % scoreHashCapacity;
        }
    }

    float SearchScoreForDoc(char *doc, bool *findDoc)
    {
        uint32 hash = GetDocHash(doc);
        uint32 bucketIdx = GetHashBucketIdxByHash(hash);

        while (bucketIdx < scoreHashCapacity) {
            BM25ScanScoreHashEntry* entry = &scoreArray[bucketIdx];
            if (entry->isOccupied) {
                if (entry->hash == hash && strcmp(entry->scoreKey, doc) == 0) {
                    *findDoc = true;
                    return entry->score;
                }
            } else {
                *findDoc = false;
                return 0.0;
            }
            bucketIdx = (bucketIdx + 1) % scoreHashCapacity;
        }
        return 0.0;
    }

    bool CheckQuery(const char *inputQuery)
    {
        if (inputQuery != nullptr && strcmp(inputQuery, queryString) == 0) {
            return true;
        }
        return false;
    }

    void Destroy()
    {
        pfree_ext(scoreArray);
    }

private:
    BM25ScanScoreHashEntry* scoreArray;
    char* queryString;
    size_t scoreHashCapacity;
};

static inline bool BM25IsDocFiltered(const BM25ScanCursor* cursor, uint32 docId)
{
    return docId >= cursor->maxDocId || (cursor->docIdfilter &&
        ((cursor->docIdfilter[docId / BM25_DOCID_MASK_BITS_PER_BYTE] >>
            (docId % BM25_DOCID_MASK_BITS_PER_BYTE)) & 1u));
}

static bool BM25NextFromVarBlock(BM25ScanCursor *cursor)
{
    while (ItemPointerIsValid(&cursor->curChunkCtid)) {
        if (!BufferIsValid(cursor->buf)) {
            cursor->buf = ReadBufferExtended(cursor->index, MAIN_FORKNUM,
                ItemPointerGetBlockNumber(&cursor->curChunkCtid), RBM_NORMAL, NULL);
            LockBuffer(cursor->buf, BUFFER_LOCK_SHARE);
            cursor->page = BufferGetPage(cursor->buf);
        }
        ItemId id = PageGetItemId(cursor->page, ItemPointerGetOffsetNumber(&cursor->curChunkCtid));
        VarBlockChunkHeader *hdr = (VarBlockChunkHeader *)PageGetItem(cursor->page, id);
        char *payload = (char *)hdr + sizeof(VarBlockChunkHeader);
        uint32 len = hdr->payload_len;
        while (cursor->curPayloadOffset + BM25_POSTING_ITEM_ALIGNED_SIZE <= len) {
            BM25TokenPostingItem *item = (BM25TokenPostingItem *)(payload + cursor->curPayloadOffset);
            uint32 docId = item->docId;
            cursor->curPayloadOffset += BM25_POSTING_ITEM_ALIGNED_SIZE;
            if (BM25IsDocFiltered(cursor, docId)) {
                continue;
            }
            cursor->curDocId = item->docId;
            cursor->tokenFreqInDoc = (float)item->freq;
            cursor->curDocLength = (float)item->docLength;
            return true;
        }
        cursor->curChunkCtid = hdr->next_ctid;
        cursor->curPayloadOffset = 0;
        UnlockReleaseBuffer(cursor->buf);
        cursor->buf = InvalidBuffer;
        cursor->page = NULL;
    }
    return false;
}

static bool BM25SeekInVarBlock(BM25ScanCursor *cursor, uint32 docId)
{
    /*
     * VarBlock postings are stored in a sorted chain.
     * In DAAT(MaxScore), Seek requests usually move forward (non-decreasing docId).
     * Avoid resetting to head on every Seek; only reset on backward seek.
     */
    if (cursor->curDocId == BM25_INVALID_DOC_ID) {
        return false;
    }

    if (docId < cursor->curDocId) {
        cursor->curChunkCtid = cursor->postingChainHead;
        cursor->curPayloadOffset = 0;
        if (BufferIsValid(cursor->buf)) {
            UnlockReleaseBuffer(cursor->buf);
            cursor->buf = InvalidBuffer;
            cursor->page = NULL;
        }
    }

    while (ItemPointerIsValid(&cursor->curChunkCtid)) {
        if (!BufferIsValid(cursor->buf)) {
            cursor->buf = ReadBufferExtended(cursor->index, MAIN_FORKNUM,
                ItemPointerGetBlockNumber(&cursor->curChunkCtid), RBM_NORMAL, NULL);
            LockBuffer(cursor->buf, BUFFER_LOCK_SHARE);
            cursor->page = BufferGetPage(cursor->buf);
        }
        ItemId id = PageGetItemId(cursor->page, ItemPointerGetOffsetNumber(&cursor->curChunkCtid));
        VarBlockChunkHeader *hdr = (VarBlockChunkHeader *)PageGetItem(cursor->page, id);
        char *payload = (char *)hdr + sizeof(VarBlockChunkHeader);
        uint32 len = hdr->payload_len;
        for (; cursor->curPayloadOffset + BM25_POSTING_ITEM_ALIGNED_SIZE <= len;
            cursor->curPayloadOffset += BM25_POSTING_ITEM_ALIGNED_SIZE) {
            BM25TokenPostingItem *item = (BM25TokenPostingItem *)(payload + cursor->curPayloadOffset);
            if (item->docId < docId || BM25IsDocFiltered(cursor, item->docId)) {
                continue;
            }
            cursor->curDocId = item->docId;
            cursor->tokenFreqInDoc = (float)item->freq;
            cursor->curDocLength = (float)item->docLength;
            cursor->curPayloadOffset += BM25_POSTING_ITEM_ALIGNED_SIZE;
            return true;
        }
        cursor->curChunkCtid = hdr->next_ctid;
        cursor->curPayloadOffset = 0;
        UnlockReleaseBuffer(cursor->buf);
        cursor->buf = InvalidBuffer;
        cursor->page = NULL;
    }
    return false;
}

static bool BM25SeekInPostingPages(BM25ScanCursor *cursor, uint32 docId)
{
    while (BlockNumberIsValid(cursor->curBlkno)) {
        OffsetNumber maxoffno = PageGetMaxOffsetNumber(cursor->page);
        for (OffsetNumber offno = cursor->curOffset; offno <= maxoffno; offno = OffsetNumberNext(offno)) {
            BM25TokenPostingPage postingItem =
                (BM25TokenPostingPage)PageGetItem(cursor->page, PageGetItemId(cursor->page, offno));
            uint32 hitDocId = postingItem->docId;
            if (hitDocId < docId || BM25IsDocFiltered(cursor, hitDocId)) {
                continue;
            }
            cursor->curDocId = hitDocId;
            cursor->tokenFreqInDoc = postingItem->freq;
            cursor->curDocLength = postingItem->docLength;
            cursor->curOffset = offno;
            return true;
        }
        cursor->curBlkno = BM25PageGetOpaque(cursor->page)->nextblkno;
        UnlockReleaseBuffer(cursor->buf);
        cursor->buf = InvalidBuffer;
        if (BlockNumberIsValid(cursor->curBlkno)) {
            cursor->buf = ReadBuffer(cursor->index, cursor->curBlkno);
            LockBuffer(cursor->buf, BUFFER_LOCK_SHARE);
            cursor->page = BufferGetPage(cursor->buf);
            cursor->curOffset = FirstOffsetNumber;
        }
    }
    return false;
}

static void BM25NextFromPostingPages(BM25ScanCursor *cursor, bool isInit)
{
    BM25TokenPostingPage postingItem;
    bool found = false;

    if (!BlockNumberIsValid(cursor->curBlkno)) {
        cursor->curDocId = BM25_INVALID_DOC_ID;
        return;
    }

    if (isInit) {
        cursor->buf = ReadBuffer(cursor->index, cursor->curBlkno);
        LockBuffer(cursor->buf, BUFFER_LOCK_SHARE);
        cursor->page = BufferGetPage(cursor->buf);
    }

    while (BlockNumberIsValid(cursor->curBlkno)) {
        OffsetNumber maxoffno = PageGetMaxOffsetNumber(cursor->page);
        OffsetNumber nextoffno = OffsetNumberIsValid(cursor->curOffset) ?
            OffsetNumberNext(cursor->curOffset) : FirstOffsetNumber;
        while (OffsetNumberIsValid(nextoffno) && nextoffno <= maxoffno) {
            postingItem = (BM25TokenPostingPage)PageGetItem(cursor->page, PageGetItemId(cursor->page, nextoffno));
            uint32 docId = postingItem->docId;
            if (BM25IsDocFiltered(cursor, docId)) {
                nextoffno = OffsetNumberNext(nextoffno);
                continue;
            }
            cursor->curDocId = postingItem->docId;
            cursor->tokenFreqInDoc = postingItem->freq;
            cursor->curDocLength = postingItem->docLength;
            cursor->curOffset = nextoffno;
            found = true;
            break;
        }
        if (found) {
            break;
        }
        cursor->curBlkno = BM25PageGetOpaque(cursor->page)->nextblkno;
        cursor->curOffset = InvalidOffsetNumber;
        UnlockReleaseBuffer(cursor->buf);
        cursor->buf = InvalidBuffer;
        if (BlockNumberIsValid(cursor->curBlkno)) {
            cursor->buf = ReadBuffer(cursor->index, cursor->curBlkno);
            LockBuffer(cursor->buf, BUFFER_LOCK_SHARE);
            cursor->page = BufferGetPage(cursor->buf);
        }
    }

    if (!BlockNumberIsValid(cursor->curBlkno)) {
        cursor->curDocId = BM25_INVALID_DOC_ID;
    }
}

void BM25ScanCursor::Next(bool isInit)
{
    if (useVarBlock) {
        if (!BM25NextFromVarBlock(this)) {
            curDocId = BM25_INVALID_DOC_ID;
        }
        return;
    }

    BM25NextFromPostingPages(this, isInit);
}

void BM25ScanCursor::Seek(uint32 docId)
{
    if (curDocId != BM25_INVALID_DOC_ID && docId <= curDocId) {
        return;
    }

    Assert(docId != BM25_INVALID_DOC_ID);

    if (useVarBlock) {
        if (!BM25SeekInVarBlock(this, docId)) {
            curDocId = BM25_INVALID_DOC_ID;
        }
        return;
    }

    if (!BM25SeekInPostingPages(this, docId)) {
        curDocId = BM25_INVALID_DOC_ID;
    }
}

void BM25ScanCursor::Close()
{
    if (BufferIsValid(buf)) {
        UnlockReleaseBuffer(buf);
    }
    docIdfilter = nullptr;
}

static Vector<BM25ScanCursor> MakeBM25ScanCursors(Relation index, BM25QueryToken* queryTokens, uint32 querySize,
    unsigned char* docIdMask, uint32 maxDocId)
{
    Vector<BM25ScanCursor> cursors;
    float maxScoreRatio = u_sess->attr.attr_sql.max_score_ratio;
    for (uint32 i = 0; i < querySize; ++i) {
        float maxScore = queryTokens[i].qTokenMaxScore * queryTokens[i].qTokenIDFVal * maxScoreRatio;
        if (RelationIsPartition(index)) {
            /*
             * LOCAL top-K merging requires a descending stream, including
             * across candidate expansions. Stored maxima may become stale
             * after DML or changes to k1/b. The normalized term score cannot
             * exceed k1 + 1; allow a rounding margin and apply the bound after
             * max_score_ratio so ratios below one cannot invalidate it.
             */
            float safeMaxScore = (u_sess->attr.attr_sql.bm25_k1 + 1.0f) * 1.00001f;
            maxScore = Max(maxScore, safeMaxScore * queryTokens[i].qTokenIDFVal);
        }
        if (queryTokens[i].useVarBlock && ItemPointerIsValid(&queryTokens[i].postingChainHead)) {
            cursors.push_back(BM25ScanCursor(index, &queryTokens[i].postingChainHead,
                maxScore,
                queryTokens[i].qTokenIDFVal, docIdMask, maxDocId));
        } else {
            cursors.push_back(BM25ScanCursor(index, queryTokens[i].tokenPostingBlock,
                maxScore,
                queryTokens[i].qTokenIDFVal, docIdMask, maxDocId));
        }
    }
    return cursors;
}

static void CloseCursors(Vector<BM25ScanCursor> &cursors)
{
    for (uint32 i = 0; i < cursors.size(); ++i) {
        cursors[i].Close();
    }
    cursors.clear();
}

static void SearchTaat(Relation index, BM25QueryTokensInfo &queryTokenInfo, MaxMinHeap& heap,
    uint32 maxDocId, BM25Scorer& scorer, unsigned char* docIdMask)
{
    BM25QueryToken *queryTokens = queryTokenInfo.queryTokens;
    uint32 querySize = queryTokenInfo.size;
    Vector<BM25ScanCursor> cursors = MakeBM25ScanCursors(index, queryTokens, querySize, docIdMask, maxDocId);
    Vector<float> scores(maxDocId);
    for (size_t i = 0; i < querySize; ++i) {
        BM25ScanCursor* cursor = &cursors[i];
        while (cursor->curDocId < maxDocId) {
            scores[cursor->curDocId] += cursor->qTokenIDFVal *
                scorer.GetDocBM25Score(cursor->tokenFreqInDoc, cursor->curDocLength);
            cursor->Next();
        }
        cursor->Close();
    }
    for (size_t i = 0; i < maxDocId; ++i) {
        if (scores[i] != 0) {
            heap.push(i, scores[i]);
        }
    }
    scores.clear();
}

static FORCE_INLINE int CompareQueryTokenFunc(const void *left, const void *right)
{
    BM25QueryToken* leftToken = (BM25QueryToken*)left;
    BM25QueryToken* rightToken = (BM25QueryToken*)right;
    return rightToken->qTokenIDFVal * rightToken->qTokenMaxScore - leftToken->qTokenIDFVal * leftToken->qTokenMaxScore;
}

static void SearchDaatMaxscore(Relation index, BM25QueryTokensInfo &queryTokenInfo, MaxMinHeap& heap,
    uint32 maxDocId, BM25Scorer& scorer, unsigned char* docIdMask)
{
    BM25QueryToken *queryTokens = queryTokenInfo.queryTokens;
    uint32 querySize = queryTokenInfo.size;
    qsort(queryTokens, (size_t)querySize, sizeof(BM25QueryToken), CompareQueryTokenFunc);

    Vector<BM25ScanCursor> cursors = MakeBM25ScanCursors(index, queryTokens, querySize, docIdMask, maxDocId);

    float threshold = heap.full() ? heap.top().val : 0;

    Vector<float> upperBounds(cursors.size());
    float boundSum = 0.0;
    for (size_t i = cursors.size() - 1; i + 1 > 0; --i) {
        boundSum += cursors[i].qTokenMaxScore;
        upperBounds[i] = boundSum;
    }

    uint32 nextCandDodId = maxDocId;
    for (size_t i = 0; i < cursors.size(); ++i) {
        if (cursors[i].curDocId < nextCandDodId) {
            nextCandDodId = cursors[i].curDocId;
        }
    }

    size_t firstNeIdx = cursors.size();
    while (firstNeIdx != 0 && upperBounds[firstNeIdx - 1] <= threshold) {
        --firstNeIdx;
        if (firstNeIdx == 0) {
            CloseCursors(cursors);
            return;
        }
    }

    float currCandScore = 0.0f;
    uint32 currCandDocId = 0;

    while (currCandDocId < maxDocId) {
        bool foundCand = false;
        while (!foundCand) {
            // start find from next_vec_id
            if (nextCandDodId >= maxDocId) {
                CloseCursors(cursors);
                return;
            }
            // get current candidate vector
            currCandDocId = nextCandDodId;
            currCandScore = 0.0f;
            // update next_cand_vec_id
            nextCandDodId = maxDocId;

            for (size_t i = 0; i < firstNeIdx; ++i) {
                if (cursors[i].curDocId == currCandDocId) {
                    currCandScore += cursors[i].qTokenIDFVal *
                        scorer.GetDocBM25Score(cursors[i].tokenFreqInDoc, cursors[i].curDocLength);
                    cursors[i].Next();
                }
                if (cursors[i].curDocId < nextCandDodId) {
                    nextCandDodId = cursors[i].curDocId;
                }
            }

            foundCand = true;
            for (size_t i = firstNeIdx; i < cursors.size(); ++i) {
                if (currCandScore + upperBounds[i] <= threshold) {
                    foundCand = false;
                    break;
                }
                cursors[i].Seek(currCandDocId);
                if (cursors[i].curDocId == currCandDocId) {
                    currCandScore += cursors[i].qTokenIDFVal *
                        scorer.GetDocBM25Score(cursors[i].tokenFreqInDoc, cursors[i].curDocLength);
                }
            }
        }

        if (currCandScore > threshold) {
            heap.push(currCandDocId, currCandScore);
            threshold = heap.full() ? heap.top().val : 0;
            while (firstNeIdx != 0 && upperBounds[firstNeIdx - 1] <= threshold) {
                --firstNeIdx;
                if (firstNeIdx == 0) {
                    CloseCursors(cursors);
                    return;
                }
            }
        }
    }
    CloseCursors(cursors);
}

static FORCE_INLINE int CompareBM25ScanDataByDocId(const void *left, const void *right)
{
    BM25ScanData* leftRes = (BM25ScanData*)left;
    BM25ScanData* rightRes = (BM25ScanData*)right;
    uint32 a = leftRes->docId;
    uint32 b = rightRes->docId;
    return (a < b) ? -1 : (a > b) ? 1 : 0;
}

static FORCE_INLINE int CompareBM25ScanDataByScore(const void *left, const void *right)
{
    BM25ScanData* leftRes = (BM25ScanData*)left;
    BM25ScanData* rightRes = (BM25ScanData*)right;
    return rightRes->score - leftRes->score > 0 ? 1 : -1;
}

static void DocIdsGetHeapCtids(Relation index, BM25EntryPages &entryPages, BM25ScanOpaque so, uint32 indexVersion)
{
    Buffer buf;
    Page page;
    uint32 curBlkno;
    uint32 curdDocId;
    const Size docAreaOff = BM25PageDocumentAreaOffset(indexVersion);
    qsort(so->candDocs, (size_t)so->candNums, sizeof(BM25ScanData), CompareBM25ScanDataByDocId);

    /* doc meta page */
    buf = ReadBuffer(index, entryPages.documentMetaPage);
    LockBuffer(buf, BUFFER_LOCK_SHARE);
    BM25DocMetaPage docMetaPage = BM25PageGetDocMeta(BufferGetPage(buf));
    curBlkno = docMetaPage->docBlknoTable;
    UnlockReleaseBuffer(buf);

    for (uint32 i = 0; i < so->candNums; ++i) {
        curdDocId = so->candDocs[i].docId;
        if (curdDocId == BM25_INVALID_DOC_ID) {
            continue;
        }

        BlockNumber docBlkno = SeekBlocknoForDoc(index, curdDocId, curBlkno);
        uint16 offset = curdDocId % BM25_DOCUMENT_MAX_COUNT_IN_PAGE;
        Assert(BlockNumberIsValid(docBlkno));
        buf = ReadBuffer(index, docBlkno);
        LockBuffer(buf, BUFFER_LOCK_SHARE);
        page = BufferGetPage(buf);

        BM25DocumentItem *docItem =
            (BM25DocumentItem*)((char *)page + docAreaOff + offset * BM25_DOCUMENT_ITEM_SIZE);
        if (!docItem->isActived) {
            so->candDocs[i].docId = BM25_INVALID_DOC_ID;
            UnlockReleaseBuffer(buf);
            continue;
        }
        so->candDocs[i].heapCtid = docItem->ctid.t_tid;
        UnlockReleaseBuffer(buf);
    }
    qsort(so->candDocs, (size_t)so->candNums, sizeof(BM25ScanData), CompareBM25ScanDataByScore);
}

/*
 * Distributed global avgdl (rescore mode): candidates are retrieved and pruned under the
 * local avgdl, so the build-time maxScore upper bounds stay valid. Only the returned
 * candidates are then rescored with the global avgdl, making the final scores comparable
 * across shards when the CN merges per-shard topK results.
 */
static void RescoreCandidatesWithGlobalAvgdl(Relation index, BM25QueryTokensInfo &queryTokenInfo,
    BM25ScanOpaque so, float globalAvgdl)
{
    if (so->candNums == 0 || queryTokenInfo.size == 0) {
        return;
    }
    BM25Scorer scorer = BM25Scorer(u_sess->attr.attr_sql.bm25_k1, u_sess->attr.attr_sql.bm25_b, globalAvgdl);
    /* ascend by docId so each posting list is walked forward exactly once */
    qsort(so->candDocs, (size_t)so->candNums, sizeof(BM25ScanData), CompareBM25ScanDataByDocId);
    for (uint32 i = 0; i < so->candNums; ++i) {
        so->candDocs[i].score = 0.0f;
    }
    /* fresh cursors without the docId mask: candidates are already masked as returned */
    Vector<BM25ScanCursor> cursors = MakeBM25ScanCursors(index, queryTokenInfo.queryTokens,
        queryTokenInfo.size, nullptr, BM25_INVALID_DOC_ID);
    for (uint32 t = 0; t < cursors.size(); ++t) {
        BM25ScanCursor *cursor = &cursors[t];
        for (uint32 i = 0; i < so->candNums; ++i) {
            uint32 docId = so->candDocs[i].docId;
            if (docId == BM25_INVALID_DOC_ID) {
                continue;
            }
            cursor->Seek(docId);
            if (cursor->curDocId == docId) {
                so->candDocs[i].score += cursor->qTokenIDFVal *
                    scorer.GetDocBM25Score(cursor->tokenFreqInDoc, cursor->curDocLength);
            }
        }
    }
    CloseCursors(cursors);
}

static void BM25IndexScan(Relation index, BM25QueryTokensInfo &queryTokenInfo, uint32 docNums,
    float avgdl, BM25ScanOpaque so)
{
    if (queryTokenInfo.size == 0) {
        return;
    }
    BM25Scorer scorer = BM25Scorer(u_sess->attr.attr_sql.bm25_k1, u_sess->attr.attr_sql.bm25_b, avgdl);

    size_t capacity = so->expectedCandNums == 0 ? docNums : so->expectedCandNums;
    MaxMinHeap heap;
    heap.InitHeap(capacity);
    if (so->expectedCandNums == 0) {
        SearchTaat(index, queryTokenInfo, heap, docNums, scorer, so->docIdMask);
    } else {
        SearchDaatMaxscore(index, queryTokenInfo, heap, docNums, scorer, so->docIdMask);
    }

    uint32 docId;
    int64 size = heap.size();
    so->candDocs = (BM25ScanData*)palloc0(sizeof(BM25ScanData) * size);
    for (int64 i = size - 1; i >= 0; --i) {
        docId = heap.top().id;
        so->candDocs[i].docId = docId;
        so->candDocs[i].score = heap.top().val;
        so->candNums++;
        so->docIdMask[docId / BM25_DOCID_MASK_BITS_PER_BYTE] |= 1u << (docId % BM25_DOCID_MASK_BITS_PER_BYTE);
        heap.pop();
    }
}

static void AddScanTupleScore(Relation index, Relation heapRel, HeapTuple heapTuple, float score)
{
    Datum values[INDEX_MAX_KEYS];
    bool isnull[INDEX_MAX_KEYS];
    EState* estate = CreateExecutorState();
    ExprContext* econtext = GetPerTupleExprContext(estate);
    TupleTableSlot* slot = MakeSingleTupleTableSlot(RelationGetDescr(heapRel));
    econtext->ecxt_scantuple = slot;
    IndexInfo* indexInfo = BuildIndexInfo(index);
    List* predicate = NIL;

    if (estate->es_is_flt_frame) {
        predicate = (List*)ExecPrepareQualByFlatten(indexInfo->ii_Predicate, estate);
    } else {
        predicate = (List*)ExecPrepareExpr((Expr *)indexInfo->ii_Predicate, estate);
    }

    (void)ExecStoreTuple(heapTuple, slot, InvalidBuffer, false);
    if (predicate == NIL || ExecQual(predicate, econtext)) {
        FormIndexDatum(indexInfo, slot, estate, values, isnull);
        char* scoreKey = text_to_cstring(DatumGetVarCharPP(values[0]));
        if (scoreKey != NULL) {
            u_sess->bm25_ctx.scoreHashTable->AddScore(score, scoreKey);
        }
    }
    ExecDropSingleTupleTableSlot(slot);
    FreeExecutorState(estate);
    pfree(indexInfo);
}

static void ConstructScanScoreKeys(Relation index, Relation heapRel, BM25ScanOpaque so, const char* queryString)
{
    /*
     * The executor already opened the heap relation that belongs to this
     * scan.  A local partition index is recorded in pg_partition rather than
     * pg_index, so looking it up with IndexGetRelation(index) fails for the
     * child index.  Reuse the relation supplied by index_beginscan instead.
     */
    if (!RelationIsValid(heapRel)) {
        ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
            errmsg("BM25 scan has no heap relation")));
    }

    IndexScanDesc scan = RelationGetIndexScan(index, 0, 0);
    scan->heapRelation = heapRel;
    scan->xs_snapshot = GetActiveSnapshot();
    scan->xs_heapfetch = tableam_scan_index_fetch_begin(heapRel);
    u_sess->bm25_ctx.scoreHashTable = New(CurrentMemoryContext) BM25ScanDocScoreHashTable(so->candNums, queryString);
    for (uint32 i = 0; i < so->candNums; ++i) {
        if (so->candDocs[i].docId == BM25_INVALID_DOC_ID) {
            continue;
        }

        scan->xs_ctup.t_self = so->candDocs[i].heapCtid;
        HeapTuple heapTuple = (HeapTuple)IndexFetchTuple(scan);
        if (heapTuple == NULL) {
            continue;
        }

        AddScanTupleScore(index, heapRel, heapTuple, so->candDocs[i].score);
    }

    if (scan->xs_heapfetch) {
        tableam_scan_index_fetch_end(scan->xs_heapfetch);
    }
    if (BufferIsValid(scan->xs_cbuf)) {
        ReleaseBuffer(scan->xs_cbuf);
        scan->xs_cbuf = InvalidBuffer;
    }
    IndexScanEnd(scan);
}

IndexScanDesc bm25beginscan_internal(Relation index, int nkeys, int norderbys)
{
    IndexScanDesc scan;
    BM25ScanOpaque so;
    BM25MetaPageData bm25MetaData;

    scan = RelationGetIndexScan(index, nkeys, norderbys);
    BM25GetMetaPageInfo(index, &bm25MetaData);
    if (bm25MetaData.lastBacthInsertFailed) {
        elog(ERROR, "Last batch insert document failed, scanned score maybe affected, "
            "please reindex or recreate bm25 index [%s].", index->rd_rel->relname);
    }

    so = (BM25ScanOpaque)palloc(sizeof(BM25ScanOpaqueData));
    so->cursor = 0;
    so->candDocs = nullptr;
    so->candNums = 0;
    so->expectedCandNums = u_sess->attr.attr_sql.enable_bm25_taat ? 0 : u_sess->attr.attr_sql.bm25_topk;
    so->expandedTimes = 0;
    so->docIdMaskSize = bm25MetaData.nextDocId / 8 + 1;
    so->docIdMask = (unsigned char*)palloc0(sizeof(unsigned char) * (so->docIdMaskSize));
    so->globalDfMap = NULL;
    so->scanMcxt = CurrentMemoryContext;
    so->globalDocumentCount = 0;
    so->globalTokenCount = 0;
    so->localState = NULL;
    if (RelationIsPartition(index)) {
        so->localState = (BM25LocalScanState*)palloc0(sizeof(BM25LocalScanState));
        so->localState->meta = bm25MetaData;
    }

    scan->opaque = so;
    return scan;
}

void bm25rescan_internal(IndexScanDesc scan, ScanKey keys, int nkeys, ScanKey orderbys, int norderbys)
{
    BM25ScanOpaque so = (BM25ScanOpaque)scan->opaque;
    so->cursor = 0;

    if (so->localState != NULL) {
        pfree_ext(so->localState->tokens.queryTokens);
        so->localState->tokens.size = 0;
        so->localState->initialized = false;
        BM25GetMetaPageInfo(scan->indexRelation, &so->localState->meta);
        pfree_ext(so->candDocs);
        so->candNums = 0;
        so->expectedCandNums = u_sess->attr.attr_sql.enable_bm25_taat ? 0 : u_sess->attr.attr_sql.bm25_topk;
        so->expandedTimes = 0;
        pfree_ext(so->docIdMask);
        so->docIdMaskSize = so->localState->meta.nextDocId / BM25_DOCID_MASK_BITS_PER_BYTE + 1;
        MemoryContext oldContext = MemoryContextSwitchTo(so->scanMcxt);
        so->docIdMask = (unsigned char*)palloc0(so->docIdMaskSize);
        MemoryContextSwitchTo(oldContext);
        if (u_sess->bm25_ctx.scoreHashTable != NULL) {
            DELETE_EX(u_sess->bm25_ctx.scoreHashTable);
        }
    }

    if (keys && scan->numberOfKeys > 0) {
        errno_t rc = memmove_s(scan->keyData, scan->numberOfKeys * sizeof(ScanKeyData),
            keys, scan->numberOfKeys * sizeof(ScanKeyData));
        securec_check(rc, "\0", "\0");
    }

    if (orderbys && scan->numberOfOrderBys > 0) {
        errno_t rc = memmove_s(scan->orderByData, scan->numberOfOrderBys * sizeof(ScanKeyData),
            orderbys, scan->numberOfOrderBys * sizeof(ScanKeyData));
        securec_check(rc, "\0", "\0");
    }
}

static bool CheckIfNeedExpandSearch(BM25ScanOpaque so)
{
    // new scan
    if (so->cursor == 0) {
        return true;
    }

    // taat scan
    if (so->expectedCandNums == 0) {
        return false;
    }

    // no more cands
    if (so->candNums < so->expectedCandNums) {
        return false;
    }

    if (so->cursor == so->candNums && so->expandedTimes < DEFAULT_EXPAND_TIME) {
        so->cursor = 0;
        so->expectedCandNums *= 2;
        so->candNums = 0;
        pfree_ext(so->candDocs);
        so->expandedTimes++;
        DELETE_EX(u_sess->bm25_ctx.scoreHashTable);
        return true;
    }

    if (so->cursor == so->candNums && so->expandedTimes >= DEFAULT_EXPAND_TIME) {
        so->cursor = 0;
        so->expectedCandNums = 0;
        so->candNums = 0;
        pfree_ext(so->candDocs);
        DELETE_EX(u_sess->bm25_ctx.scoreHashTable);
        return true;
    }

    return false;
}

bool bm25gettuple_internal(IndexScanDesc scan, ScanDirection dir)
{
    /*
     * Index can be used to scan backward, but Postgres doesn't support
     * backward scan on operators
     */
    Assert(ScanDirectionIsForward(dir));

    BM25ScanOpaque so = (BM25ScanOpaque)scan->opaque;
    BM25MetaPageData meta;
    if (so->localState != NULL) {
        meta = so->localState->meta;
    } else {
        BM25GetMetaPageInfo(scan->indexRelation, &meta);
    }
    if (meta.documentCount == 0) {
        return false;
    }

    bool needSearch = CheckIfNeedExpandSearch(so);
    if (needSearch) {
        ArrayType *arr = NULL;
        if (scan->orderByData != NULL && !(scan->orderByData[0].sk_flags & SK_ISNULL)) {
            arr = DatumGetArrayTypeP(scan->orderByData[0].sk_argument);
        } else if (scan->keyData != NULL && !(scan->keyData[0].sk_flags & SK_ISNULL)) {
            arr = DatumGetArrayTypeP(scan->keyData[0].sk_argument);
        }
        if (arr == NULL) {
            ereport(ERROR, (errmsg("Query is null, can not find any document.")));
        }
        char* queryString = TextDatumGetCString(PointerGetDatum(arr));
        /* Build global term->df map before tokenization (FindTokenInfo reads it for global IDF). */
        if (u_sess->attr.attr_sql.enable_bm25_global_idf && so->globalDfMap == NULL) {
            so->globalDfMap = BuildGlobalDfMap(so->scanMcxt, &so->globalDocumentCount,
                &so->globalTokenCount);
        }
        BM25QueryTokensInfo queryTokenInfo;
        if (so->localState != NULL && so->localState->initialized) {
            RefreshLocalPostingLocations(scan->indexRelation, so->localState);
            queryTokenInfo = so->localState->tokens;
        } else {
            MemoryContext oldContext = MemoryContextSwitchTo(so->scanMcxt);
            queryTokenInfo = GetQueryTokens(scan->indexRelation, queryString, so);
            if (so->localState != NULL) {
                so->localState->tokens = queryTokenInfo;
                so->localState->initialized = true;
            }
            MemoryContextSwitchTo(oldContext);
        }
        if (queryTokenInfo.size == 0) {
            return false;
        }

        /*
         * Global avgdl (rescore mode): retrieval and pruning always run under the local
         * avgdl so build-time maxScore bounds stay valid; only the returned candidates get
         * rescored with the global avgdl. Skip the rescore when the two avgdls are close
         * enough that scores are already comparable. TAAT scans have no pruning bounds,
         * so they can simply score with the global avgdl directly.
         */
        float localAvgdl = (meta.tokenCount * 1.0) / meta.documentCount;
        float globalAvgdl = 0.0f;
        bool useGlobalAvgdl = Bm25GlobalStatsEnabled(so) && so->globalTokenCount > 0;
        if (useGlobalAvgdl) {
            globalAvgdl = (double)so->globalTokenCount / (double)so->globalDocumentCount;
            if (fabs(globalAvgdl / localAvgdl - 1.0) < BM25_GLOBAL_AVGDL_SKIP_RATIO) {
                useGlobalAvgdl = false;
            }
        }
        bool isTaat = (so->expectedCandNums == 0);
        float scanAvgdl = (useGlobalAvgdl && isTaat) ? globalAvgdl : localAvgdl;
        BM25IndexScan(scan->indexRelation, queryTokenInfo, meta.nextDocId, scanAvgdl, so);
        if (useGlobalAvgdl && !isTaat) {
            RescoreCandidatesWithGlobalAvgdl(scan->indexRelation, queryTokenInfo, so, globalAvgdl);
        }
        DocIdsGetHeapCtids(scan->indexRelation, meta.entryPageList, so, meta.version);
        ConstructScanScoreKeys(scan->indexRelation, scan->heapRelation, so, queryString);
        if (so->localState == NULL && queryTokenInfo.queryTokens != nullptr) {
            pfree(queryTokenInfo.queryTokens);
            queryTokenInfo.queryTokens = nullptr;
        }
    }

    bool found = false;
    while (so->cursor < so->candNums && so->candDocs[so->cursor].docId == BM25_INVALID_DOC_ID) {
        so->cursor++;
    }
    if (so->cursor < so->candNums) {
        scan->xs_ctup.t_self = so->candDocs[so->cursor].heapCtid;
        scan->xs_recheck = false;
        so->cursor++;
        found = true;
    }
    return found;
}

void bm25endscan_internal(IndexScanDesc scan)
{
    BM25ScanOpaque so = (BM25ScanOpaque)scan->opaque;
    /* beginscan can reject a failed append before opaque state is installed.
     * Executor error cleanup still ends that scan; preserve the original
     * diagnostic instead of dereferencing an uninitialized scan state.
     */
    if (so == NULL) {
        return;
    }
    if (so->localState != NULL) {
        pfree_ext(so->localState->tokens.queryTokens);
        pfree_ext(so->localState);
    }
    pfree_ext(so->docIdMask);
    pfree_ext(so->candDocs);
    DestroyGlobalDfMap(so->globalDfMap);
    so->globalDfMap = NULL;
    pfree_ext(so);
    if (u_sess->bm25_ctx.scoreHashTable != NULL) {
        DELETE_EX(u_sess->bm25_ctx.scoreHashTable);
    }
    scan->opaque = NULL;
}

static bool ExpressionContainVar(Node* node, void* context)
{
    (void)context;
    if (node == NULL) {
        return false;
    } else if (IsA(node, Var)) {
        return true;
    }

    return expression_tree_walker(node, (bool (*)())ExpressionContainVar, context);
}

static bool DocIsInLeftKey(List* args)
{
    Node* node = (Node*)linitial(args);
    return ExpressionContainVar(node, NULL);
}

static void GetQueryAndDoc(PG_FUNCTION_ARGS, char* &query, char* &doc)
{
    bool* fnExtra = nullptr;
    bool docInLeft = false;
    List* args = NULL;
    Node* expr = NULL;

    if (fcinfo->flinfo->fn_extra) {
        docInLeft = *(bool*)fcinfo->flinfo->fn_extra;
    } else {
        expr = (Node*)fcinfo->flinfo->fn_expr;
        if (expr && IsA(expr, OpExpr)) {
            args = ((OpExpr*)expr)->args;
        } else if (expr && IsA(expr, FuncExpr)) {
            args = ((FuncExpr*)expr)->args;
        }

        if (args == NULL) {
            ereport(ERROR, (errmsg(
                "Unexpected Node type, \"%s\".", expr ? nodeTagToString(nodeTag(expr)) : "UnknownTag")));
        }

        if (DocIsInLeftKey(args)) {
            docInLeft = true;
        }
        MemoryContext oldcontext = MemoryContextSwitchTo(fcinfo->flinfo->fn_mcxt);
        fnExtra = (bool*)palloc0(sizeof(bool));
        *fnExtra = docInLeft;
        fcinfo->flinfo->fn_extra = fnExtra;
        MemoryContextSwitchTo(oldcontext);
    }

    if (docInLeft) {
        doc = text_to_cstring(DatumGetVarCharPP(PG_GETARG_DATUM(0)));
        query = text_to_cstring(DatumGetVarCharPP(PG_GETARG_DATUM(1)));
    } else {
        query = text_to_cstring(DatumGetVarCharPP(PG_GETARG_DATUM(0)));
        doc = text_to_cstring(DatumGetVarCharPP(PG_GETARG_DATUM(1)));
    }
}

/* <&> BM25 ordering operator OID (see pg_operator.data) */
#define BM25_ORDER_BY_OP_OID 6208

/*
 * Collect THIS shard's local BM25 stats for a query: documentCount (N), tokenCount (T),
 * and per query-term df, appended to dfList in GUC format "term:df,term:df,...".
 */
static void CollectLocalBm25Stats(Relation index, const char *query, uint32 *ndocs,
    uint64 *ntokens, StringInfo dfList)
{
    BM25MetaPageData meta;
    BM25GetMetaPageInfo(index, &meta);
    *ndocs = meta.documentCount;
    *ntokens = meta.tokenCount;

    BM25TokenizedDocData tq = BM25DocumentTokenize(query, Bm25GetDictPath(index), true);
    if (tq.tokenCount == 0) {
        return;
    }
    BlockNumber *buckets = (BlockNumber *)palloc0(sizeof(BlockNumber) * tq.tokenCount);
    for (uint32 i = 0; i < tq.tokenCount; i++) {
        buckets[i] = InvalidBlockNumber;
    }
    uint32 bucketFound = 0;
    BlockNumber hbBlk = meta.entryPageList.hashBucketsPage;
    if (BlockNumberIsValid(hbBlk)) {
        Buffer hbBuf = ReadBuffer(index, hbBlk);
        LockBuffer(hbBuf, BUFFER_LOCK_SHARE);
        FindBucketsLocation(BufferGetPage(hbBuf), tq, buckets,
            meta.entryPageList.maxHashBucketCount, bucketFound);
        UnlockReleaseBuffer(hbBuf);
    }
    for (uint32 i = 0; i < tq.tokenCount; i++) {
        if (!Bm25TermIsDfEncodable(tq.tokenDatas[i].tokenValue)) {
            continue;
        }
        bool dup = false;
        for (uint32 j = 0; j < i; j++) {
            if (strncmp(tq.tokenDatas[i].tokenValue, tq.tokenDatas[j].tokenValue,
                BM25_MAX_TOKEN_LEN - 1) == 0) {
                dup = true;
                break;
            }
        }
        if (dup) {
            continue;
        }
        uint32 df = 0;
        BlockNumber nb = buckets[i];
        while (BlockNumberIsValid(nb)) {
            Buffer tbuf = ReadBuffer(index, nb);
            LockBuffer(tbuf, BUFFER_LOCK_SHARE);
            Page tpage = BufferGetPage(tbuf);
            OffsetNumber maxoff = PageGetMaxOffsetNumber(tpage);
            for (OffsetNumber off = FirstOffsetNumber; off <= maxoff; off++) {
                BM25TokenMetaPage tm = (BM25TokenMetaPage)PageGetItem(tpage, PageGetItemId(tpage, off));
                if (tm->hashValue == tq.tokenDatas[i].hashValue &&
                    strncmp(tm->token, tq.tokenDatas[i].tokenValue, BM25_MAX_TOKEN_LEN - 1) == 0) {
                    df = tm->docCount;
                    break;
                }
            }
            nb = BM25PageGetOpaque(tpage)->nextblkno;
            UnlockReleaseBuffer(tbuf);
            if (df > 0) {
                break;
            }
        }
        appendStringInfo(dfList, "%s%s:%u", (dfList->len > 0 ? "," : ""), tq.tokenDatas[i].tokenValue, df);
    }
    pfree(buckets);
    if (tq.tokenDatas != NULL) {
        pfree(tq.tokenDatas);
    }
}

/*
 * bm25_shard_stat(index regclass, query text) -> text
 *
 * Returns THIS shard's local BM25 statistics, encoded as "N=<N>;T=<T>;<term:df,...>".
 * A CN aggregates this across all DNs (sum N, sum T, sum df per term) to obtain global
 * stats. On a single node it returns the full (=global) statistics directly.
 */
Datum bm25_shard_stat(PG_FUNCTION_ARGS)
{
    Oid indexOid = PG_GETARG_OID(0);
    char *query = text_to_cstring(PG_GETARG_TEXT_PP(1));
    Relation index = index_open(indexOid, AccessShareLock);

    uint32 ndocs = 0;
    uint64 ntokens = 0;
    StringInfoData df;
    initStringInfo(&df);
    CollectLocalBm25Stats(index, query, &ndocs, &ntokens, &df);

    index_close(index, AccessShareLock);
    pfree(query);

    StringInfoData buf;
    initStringInfo(&buf);
    appendStringInfo(&buf, "N=%u;T=%lu;%s", ndocs, (unsigned long)ntokens, df.data);
    PG_RETURN_TEXT_P(cstring_to_text(buf.data));
}

/*
 * bm25_table_stat(table_pattern text, query text [, column_name text
 *                 [, schema_name text]]) -> text
 *
 * Optimized collection: tokenizes the query ONCE, then iterates over all BM25
 * physical indexes whose base table matches the given regex pattern on this DN.
 * LOCAL partition indexes are expanded to their physical index partitions. If
 * column_name is omitted, each matched table must have exactly one BM25 index;
 * if it is supplied, each table must have exactly one BM25 index on that column.
 * Aggregates N / T / per-term df internally and returns "N=<N>;T=<T>;<term:df,...>".
 */
typedef struct BM25TableStatContext {
    const char *query;
    BM25TokenizedDocData tokenizedQuery;
    bool tokenized;
    uint64 totalN;
    uint64 totalT;
    uint32 *dfAccum;
    uint32 tokenCount;
    bool *wanted;
} BM25TableStatContext;

static void InitializeBm25TableStatQuery(Relation index, BM25TableStatContext *context)
{
    if (context->tokenized) {
        return;
    }
    context->tokenizedQuery = BM25DocumentTokenize(context->query, Bm25GetDictPath(index), true);
    context->tokenized = true;
    if (context->tokenizedQuery.tokenCount == 0) {
        return;
    }

    context->tokenCount = context->tokenizedQuery.tokenCount;
    context->dfAccum = (uint32 *)palloc0(context->tokenCount * sizeof(uint32));
    context->wanted = (bool *)palloc0(context->tokenCount * sizeof(bool));
    for (uint32 i = 0; i < context->tokenCount; i++) {
        if (!Bm25TermIsDfEncodable(context->tokenizedQuery.tokenDatas[i].tokenValue)) {
            continue;
        }
        bool dup = false;
        for (uint32 j = 0; j < i; j++) {
            if (strncmp(context->tokenizedQuery.tokenDatas[i].tokenValue,
                context->tokenizedQuery.tokenDatas[j].tokenValue, BM25_MAX_TOKEN_LEN - 1) == 0) {
                dup = true;
                break;
            }
        }
        context->wanted[i] = !dup;
    }
}

static uint32 ReadBm25TokenDocumentCount(Relation index, const BM25TokenData *token, BlockNumber block)
{
    uint32 df = 0;
    while (BlockNumberIsValid(block)) {
        Buffer tbuf = ReadBuffer(index, block);
        LockBuffer(tbuf, BUFFER_LOCK_SHARE);
        Page tpage = BufferGetPage(tbuf);
        OffsetNumber maxoff = PageGetMaxOffsetNumber(tpage);
        for (OffsetNumber off = FirstOffsetNumber; off <= maxoff; off++) {
            BM25TokenMetaPage tm = (BM25TokenMetaPage)PageGetItem(tpage, PageGetItemId(tpage, off));
            if (tm->hashValue == token->hashValue &&
                strncmp(tm->token, token->tokenValue, BM25_MAX_TOKEN_LEN - 1) == 0) {
                df = tm->docCount;
                break;
            }
        }
        block = BM25PageGetOpaque(tpage)->nextblkno;
        UnlockReleaseBuffer(tbuf);
        if (df > 0) {
            break;
        }
    }
    return df;
}

static void CollectBm25TableStatFromPhysicalIndex(Relation index, BM25TableStatContext *context)
{
    BM25MetaPageData meta;
    BM25GetMetaPageInfo(index, &meta);
    context->totalN += meta.documentCount;
    context->totalT += meta.tokenCount;

    InitializeBm25TableStatQuery(index, context);
    if (context->tokenCount == 0) {
        return;
    }

    BlockNumber *buckets = (BlockNumber *)palloc0(sizeof(BlockNumber) * context->tokenCount);
    for (uint32 i = 0; i < context->tokenCount; i++) {
        buckets[i] = InvalidBlockNumber;
    }
    uint32 bucketFound = 0;
    BlockNumber hbBlk = meta.entryPageList.hashBucketsPage;
    if (BlockNumberIsValid(hbBlk)) {
        Buffer hbBuf = ReadBuffer(index, hbBlk);
        LockBuffer(hbBuf, BUFFER_LOCK_SHARE);
        FindBucketsLocation(BufferGetPage(hbBuf), context->tokenizedQuery, buckets,
            meta.entryPageList.maxHashBucketCount, bucketFound);
        UnlockReleaseBuffer(hbBuf);
    }
    for (uint32 i = 0; i < context->tokenCount; i++) {
        if (!context->wanted[i]) {
            continue;
        }
        context->dfAccum[i] += ReadBm25TokenDocumentCount(index, &context->tokenizedQuery.tokenDatas[i], buckets[i]);
    }
    pfree(buckets);
}

static void CollectBm25TableStatFromIndex(Relation index, BM25TableStatContext *context)
{
    if (!RelationIsPartitioned(index) || RelationIsGlobalIndex(index)) {
        CollectBm25TableStatFromPhysicalIndex(index, context);
        return;
    }

    List *partOids = indexGetPartitionOidList(index);
    ListCell *cell = NULL;
    foreach (cell, partOids) {
        Oid partOid = lfirst_oid(cell);
        Partition part = partitionOpen(index, partOid, AccessShareLock);
        if (part == NULL || !part->pd_part->indisusable) {
            if (part != NULL) {
                partitionClose(index, part, AccessShareLock);
            }
            continue;
        }

        Relation partIndex = partitionGetRelation(index, part);
        if (PartitionHasSubpartition(part)) {
            CollectBm25TableStatFromIndex(partIndex, context);
        } else {
            CollectBm25TableStatFromPhysicalIndex(partIndex, context);
        }
        releaseDummyRelation(&partIndex);
        partitionClose(index, part, AccessShareLock);
    }
    list_free_ext(partOids);
}

static Datum bm25_table_stat_internal(FunctionCallInfo fcinfo)
{
    char *tablePattern = text_to_cstring(PG_GETARG_TEXT_PP(0));
    char *query = text_to_cstring(PG_GETARG_TEXT_PP(1));
    char *columnName = (PG_NARGS() > 2 && !PG_ARGISNULL(2))
        ? text_to_cstring(PG_GETARG_TEXT_PP(2))
        : NULL;
    char *schemaName = (PG_NARGS() > 3 && !PG_ARGISNULL(3))
        ? text_to_cstring(PG_GETARG_TEXT_PP(3))
        : NULL;

    StringInfoData sql;
    initStringInfo(&sql);
    appendStringInfo(&sql,
        "SELECT i.indexrelid, i.indrelid, t.relname "
        "FROM pg_index i "
        "JOIN pg_class c ON i.indexrelid = c.oid "
        "JOIN pg_am a ON c.relam = a.oid "
        "JOIN pg_class t ON i.indrelid = t.oid "
        "JOIN pg_namespace n ON t.relnamespace = n.oid "
        "JOIN pg_attribute attr ON attr.attrelid = t.oid AND attr.attnum = i.indkey[0] "
        "WHERE a.amname = 'bm25' AND t.relname ~ $1 "
        "AND i.indisvalid AND i.indisready AND i.indnatts = 1 "
        "AND NOT attr.attisdropped AND ($2 IS NULL OR attr.attname = $2) "
        "AND ($3 IS NULL OR n.nspname = $3) "
        "ORDER BY i.indrelid, i.indexrelid");

    Oid argTypes[3] = {TEXTOID, TEXTOID, TEXTOID};
    Datum argValues[3] = {PG_GETARG_DATUM(0), (Datum)0, (Datum)0};
    char nulls[4] = {' ', columnName == NULL ? 'n' : ' ',
                     schemaName == NULL ? 'n' : ' ', '\0'};
    if (columnName != NULL) {
        argValues[1] = CStringGetTextDatum(columnName);
    }
    if (schemaName != NULL) {
        argValues[2] = CStringGetTextDatum(schemaName);
    }

    MemoryContext callerContext = CurrentMemoryContext;
    int spiResult = SPI_connect();
    if (spiResult != SPI_OK_CONNECT) {
        ereport(ERROR, (errmsg("could not connect to SPI for BM25 statistics")));
    }
    int ret = SPI_execute_with_args(sql.data, 3, argTypes, argValues, nulls, true, 0, NULL);
    if (ret != SPI_OK_SELECT || SPI_processed == 0) {
        SPI_finish();
        pfree(tablePattern);
        pfree(query);
        pfree_ext(columnName);
        pfree_ext(schemaName);
        pfree(sql.data);
        PG_RETURN_TEXT_P(cstring_to_text("N=0;T=0;"));
    }

    int indexCount = (int)SPI_processed;
    Oid *indexOids = (Oid *)MemoryContextAlloc(callerContext, indexCount * sizeof(Oid));
    Oid previousTableOid = InvalidOid;
    for (int i = 0; i < indexCount; i++) {
        bool indexIsNull = false;
        bool tableIsNull = false;
        Datum indexDatum = SPI_getbinval(SPI_tuptable->vals[i], SPI_tuptable->tupdesc, 1, &indexIsNull);
        indexOids[i] = indexIsNull ? InvalidOid : DatumGetObjectId(indexDatum);
        Datum tableDatum = SPI_getbinval(SPI_tuptable->vals[i], SPI_tuptable->tupdesc, 2, &tableIsNull);
        Oid tableOid = tableIsNull ? InvalidOid : DatumGetObjectId(tableDatum);
        if (OidIsValid(tableOid) && tableOid == previousTableOid) {
            char *spiTableName = SPI_getvalue(SPI_tuptable->vals[i], SPI_tuptable->tupdesc, 3);
            char *tableName = MemoryContextStrdup(callerContext, spiTableName);
            SPI_finish();
            pfree(indexOids);
            pfree(tablePattern);
            pfree(query);
            pfree(sql.data);
            if (columnName == NULL) {
                ereport(ERROR,
                    (errcode(ERRCODE_AMBIGUOUS_PARAMETER),
                        errmsg("multiple BM25 indexes found on table \"%s\"; specify column_name", tableName)));
            } else {
                ereport(ERROR,
                    (errcode(ERRCODE_AMBIGUOUS_PARAMETER),
                        errmsg("multiple BM25 indexes found for column \"%s\" on table \"%s\"",
                            columnName, tableName)));
            }
        }
        previousTableOid = tableOid;
    }
    SPI_finish();
    pfree(sql.data);

    BM25TableStatContext context = {query, {NULL, 0, 0}, false, 0, 0, NULL, 0, NULL};

    for (int idx = 0; idx < indexCount; idx++) {
        if (!OidIsValid(indexOids[idx])) {
            continue;
        }
        Relation index = index_open(indexOids[idx], AccessShareLock);
        CollectBm25TableStatFromIndex(index, &context);
        index_close(index, AccessShareLock);
    }

    StringInfoData result;
    initStringInfo(&result);
    appendStringInfo(&result, "N=%lu;T=%lu;", (unsigned long)context.totalN, (unsigned long)context.totalT);
    if (context.tokenCount > 0 && context.dfAccum != NULL) {
        bool first = true;
        for (uint32 i = 0; i < context.tokenCount; i++) {
            if (!context.wanted[i]) {
                continue;
            }
            appendStringInfo(&result, "%s%s:%u", (first ? "" : ","),
                             context.tokenizedQuery.tokenDatas[i].tokenValue, context.dfAccum[i]);
            first = false;
        }
    }

    if (context.tokenizedQuery.tokenDatas != NULL) {
        pfree(context.tokenizedQuery.tokenDatas);
    }
    if (context.dfAccum != NULL) {
        pfree(context.dfAccum);
    }
    if (context.wanted != NULL) {
        pfree(context.wanted);
    }
    pfree(indexOids);
    pfree(tablePattern);
    pfree(query);
    pfree_ext(columnName);
    pfree_ext(schemaName);

    PG_RETURN_TEXT_P(cstring_to_text(result.data));
}

Datum bm25_table_stat(PG_FUNCTION_ARGS)
{
    return bm25_table_stat_internal(fcinfo);
}

Datum bm25_table_stat_2(PG_FUNCTION_ARGS)
{
    return bm25_table_stat_internal(fcinfo);
}

Datum bm25_table_stat_3(PG_FUNCTION_ARGS)
{
    return bm25_table_stat_internal(fcinfo);
}

Datum bm25_scores_textarr(PG_FUNCTION_ARGS)
{
    ereport(ERROR, (errmsg("Textarr not support for BM25 index currently.")));
    PG_RETURN_NULL();
}

Datum bm25_scores_text(PG_FUNCTION_ARGS)
{
    if (u_sess->bm25_ctx.scoreHashTable == NULL) {
        ereport(ERROR, (errmsg("No BM25 index is used to the scan, please check the plan.")));
    }

    bool findDoc = false;
    char* doc = nullptr;
    char* query = nullptr;

    GetQueryAndDoc(fcinfo, query, doc);
    if (!u_sess->bm25_ctx.scoreHashTable->CheckQuery(query)) {
        pfree_ext(query);
        pfree_ext(doc);
        DELETE_EX(u_sess->bm25_ctx.scoreHashTable);
        ereport(ERROR, (errmsg("Incorrect query string, please check the statement.")));
    }

    float score = u_sess->bm25_ctx.scoreHashTable->SearchScoreForDoc(doc, &findDoc);

    if (!findDoc) {
        pfree_ext(query);
        pfree_ext(doc);
        DELETE_EX(u_sess->bm25_ctx.scoreHashTable);
        ereport(ERROR, (errmsg("No result not found in bm25scan hash table.")));
    }
    pfree_ext(query);
    pfree_ext(doc);
    PG_RETURN_FLOAT8(score);
}

namespace {
using bm25_position::RankedRow;
using bm25_position::RowKey;
using bm25_position::ScanCounters;
using bm25_position::SecondaryKey;
using bm25_position::TopKOptions;

struct PlainLikeTerm {
    std::vector<BM25TokenPostingItem> postings;
    std::size_t next = 0;
    float idf = 0.0f;
};

// C++ allocations belong to this context callback. Native page locks, pins and
// relation references are released explicitly before ResourceOwner cleanup.
struct PlainLikeAttempt {
    MemoryContextCallback callback;
    Relation index = nullptr;
    IndexScanDesc fetch = nullptr;
    BM25ScanCursor nativeCursor;
    bool nativeActive = false;
    BM25LocalScanState local{};
    BM25ScanOpaqueData opaque{};
    std::vector<PlainLikeTerm> terms;
    std::vector<double> suffixUpper;
    std::vector<RankedRow> ranked;
    std::array<BM25DocumentItem, BM25_DOCUMENT_MAX_COUNT_IN_PAGE> documents;
    std::uint32_t cachedDocumentPage = UINT32_MAX;
    BlockNumber documentBlockTable = InvalidBlockNumber;
    std::uint64_t usedBytes = sizeof(PlainLikeAttempt);
    std::uint64_t budgetBytes = 0;
    SortSupportData scoreSort{};
    SortSupportData secondarySort{};
    Oid secondaryType = InvalidOid;
};

void PlainLikeDestroy(std::shared_ptr<void> opaque)
{
    static_cast<PlainLikeAttempt*>(opaque.get())->~PlainLikeAttempt();
}

void PlainLikeCloseNative(PlainLikeAttempt& attempt)
{
    if (!attempt.nativeActive) {
        return;
    }
    // BM25ScanCursor::Close does not invalidate buf. Invalidate our ownership
    // before releasing it so PG_CATCH and normal cleanup cannot release twice.
    const Buffer buffer = attempt.nativeCursor.buf;
    attempt.nativeCursor.buf = InvalidBuffer;
    attempt.nativeCursor.page = nullptr;
    attempt.nativeCursor.docIdfilter = nullptr;
    attempt.nativeActive = false;
    if (BufferIsValid(buffer)) {
        UnlockReleaseBuffer(buffer);
    }
}

void PlainLikeRelease(PlainLikeAttempt& attempt)
{
    PlainLikeCloseNative(attempt);
    if (attempt.fetch != nullptr) {
        Bm25PositionReleaseFetchBuffer(attempt.fetch);
        attempt.fetch = nullptr;
    }
    if (attempt.index != nullptr) {
        Relation index = attempt.index;
        attempt.index = nullptr;
        relation_close(index, ShareLock);
    }
}

template<class T>
void PlainLikeReserve(PlainLikeAttempt& attempt, std::vector<T>& values, std::size_t capacity)
{
    if (capacity <= values.capacity()) {
        return;
    }
    const std::uint64_t available = attempt.budgetBytes > attempt.usedBytes ?
        attempt.budgetBytes - attempt.usedBytes : 0;
    if (capacity > values.max_size() || capacity - values.capacity() > available / sizeof(T)) {
        ereport(ERROR, (errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
            errmsg("ordinary BM25 strict LIKE query exceeds work_mem while copying native postings"),
            errhint("Increase work_mem for this experimental query; no partial TopK result was returned.")));
    }
    const auto previous = values.capacity();
    values.reserve(capacity);
    attempt.usedBytes += (values.capacity() - previous) * sizeof(T);
    if (attempt.usedBytes > attempt.budgetBytes) {
        ereport(ERROR, (errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
            errmsg("ordinary BM25 strict LIKE query exceeds work_mem")));
    }
}

std::uint64_t PlainLikeSharedReads()
{
    const auto* usage = u_sess->instr_cxt.pg_buffer_usage;
    return usage == nullptr ? 0 : usage->shared_blks_read;
}

std::uint64_t PlainLikeSharedAccesses()
{
    const auto* usage = u_sess->instr_cxt.pg_buffer_usage;
    return usage == nullptr ? 0 : usage->shared_blks_read + usage->shared_blks_hit;
}

Datum PlainLikeSecondaryDatum(std::int64_t value, Oid type)
{
    return type == INT2OID ? Int16GetDatum(static_cast<int16>(value)) :
        type == INT4OID ? Int32GetDatum(static_cast<int32>(value)) : Int64GetDatum(value);
}

struct PlainLikeBetter {
    PlainLikeAttempt& attempt;
    bool operator()(const RankedRow& lhs, const RankedRow& rhs) const
    {
        const int primary = ApplySortComparator(Float8GetDatum(lhs.score), lhs.scoreIsNull,
            Float8GetDatum(rhs.score), rhs.scoreIsNull, &attempt.scoreSort);
        return primary != 0 ? primary < 0 : ApplySortComparator(
            PlainLikeSecondaryDatum(lhs.secondary.value, attempt.secondaryType), lhs.secondary.isNull,
            PlainLikeSecondaryDatum(rhs.secondary.value, attempt.secondaryType), rhs.secondary.isNull,
            &attempt.secondarySort) < 0;
    }
};

void PlainLikeOffer(PlainLikeAttempt& attempt, const RankedRow& row, const TopKOptions& options,
    ScanCounters& counters)
{
    auto& heap = attempt.ranked;
    const PlainLikeBetter better{attempt};
    // A valid native index has one active document per root. Preserve SQL row
    // uniqueness even if a stale duplicate document survived older maintenance.
    for (auto& previous : heap) {
        if (previous.row == row.row) {
            if (better(row, previous)) {
                previous = row;
                std::make_heap(heap.begin(), heap.end(), better);
            }
            return;
        }
    }
    if (heap.size() == options.k) {
        if (!better(row, heap.front())) {
            return;
        }
        std::pop_heap(heap.begin(), heap.end(), better);
        heap.pop_back();
    }
    heap.push_back(row);
    std::push_heap(heap.begin(), heap.end(), better);
    if (!counters.hasThreshold && heap.size() == options.k) {
        counters.hasThreshold = true;
        counters.firstThresholdRow = row.row;
        counters.firstThresholdScore = heap.front().score;
    }
}

bool PlainLikeAdmit(ExtensiblePlanState* state, PlainLikeAttempt& attempt, RowKey root,
    SecondaryKey& secondary, ScanCounters& counters, Bm25PositionScanDiagnostic& diagnostic)
{
    CHECK_FOR_INTERRUPTS();
    auto* ps = &state->ss.ps;
    auto* econtext = ps->ps_ExprContext;
    auto* slot = state->ss.ss_ScanTupleSlot;
    ++counters.heapFetches;
    const auto reads = PlainLikeSharedReads();
    const bool visible = Bm25FetchPositionHeapTuple(state->ss.ss_currentRelation, ps->state->es_snapshot,
        root, slot, attempt.fetch, true);
    counters.heapPageReads += PlainLikeSharedReads() - reads;
    if (!visible) {
        return false;
    }
    econtext->ecxt_scantuple = slot;
    ++diagnostic.qualChecks;
    const bool qualified = ExecQual(ps->qual, econtext);
    if (qualified) {
        bool isNull = false;
        const auto* plan = (const ExtensiblePlan*)ps->plan;
        const AttrNumber attribute = intVal(list_nth(plan->extensible_private, BM25_PLAN_SECONDARY_ATTNO));
        const Datum value = tableam_tslot_getattr(slot, attribute, &isNull);
        secondary.isNull = isNull;
        secondary.value = isNull ? 0 : attempt.secondaryType == INT2OID ? DatumGetInt16(value) :
            attempt.secondaryType == INT4OID ? DatumGetInt32(value) : DatumGetInt64(value);
    } else {
        ++diagnostic.qualRejected;
    }
    ExecClearTuple(slot);
    econtext->ecxt_scantuple = nullptr;
    ResetExprContext(econtext);
    return qualified;
}

bool PlainLikeDocumentRoot(PlainLikeAttempt& attempt, std::uint32_t document, RowKey& root,
    ScanCounters& counters)
{
    const auto pageIndex = document / BM25_DOCUMENT_MAX_COUNT_IN_PAGE;
    if (pageIndex != attempt.cachedDocumentPage) {
        const auto reads = PlainLikeSharedReads();
        const auto accesses = PlainLikeSharedAccesses();
        const BlockNumber block = SeekBlocknoForDoc(attempt.index, document, attempt.documentBlockTable);
        const Buffer buffer = ReadBuffer(attempt.index, block);
        LockBuffer(buffer, BUFFER_LOCK_SHARE);
        const char* data = (const char*)BufferGetPage(buffer) +
            BM25PageDocumentAreaOffset(attempt.local.meta.version);
        // Fixed-size values only: no tuple pointers or locks survive this copy.
        for (std::size_t i = 0; i < attempt.documents.size(); ++i) {
            attempt.documents[i] = *(const BM25DocumentItem*)(data + i * BM25_DOCUMENT_ITEM_SIZE);
        }
        UnlockReleaseBuffer(buffer);
        attempt.cachedDocumentPage = pageIndex;
        counters.directoryPageReads += PlainLikeSharedReads() - reads;
        counters.directoryPageAccesses += PlainLikeSharedAccesses() - accesses;
    }
    const auto& item = attempt.documents[document % BM25_DOCUMENT_MAX_COUNT_IN_PAGE];
    if (!item.isActived || item.docId != document) {
        return false;
    }
    if (!bm25_position::EncodeHeapRootKey(ItemPointerGetBlockNumber(&item.ctid.t_tid),
        ItemPointerGetOffsetNumber(&item.ctid.t_tid), &root)) {
        ereport(ERROR, (errcode(ERRCODE_INDEX_CORRUPTED),
            errmsg("ordinary BM25 document has an invalid heap root TID")));
    }
    return true;
}

void PlainLikeCopyPostings(PlainLikeAttempt& attempt, const BM25QueryTokensInfo& query,
    ScanCounters& counters, Bm25PositionScanDiagnostic& diagnostic)
{
    PlainLikeReserve(attempt, attempt.terms, query.size);
    PlainLikeReserve(attempt, attempt.suffixUpper, static_cast<std::size_t>(query.size) + 1);
    for (std::uint32_t t = 0; t < query.size; ++t) {
        CHECK_FOR_INTERRUPTS();
        const auto& source = query.queryTokens[t];
        if (!std::isfinite(source.qTokenIDFVal) || source.qTokenIDFVal < 0) {
            ereport(ERROR, (errcode(ERRCODE_INDEX_CORRUPTED), errmsg("invalid ordinary BM25 term IDF")));
        }
        attempt.terms.emplace_back();
        auto& term = attempt.terms.back();
        term.idf = source.qTokenIDFVal;
        const auto reads = PlainLikeSharedReads();
        const auto accesses = PlainLikeSharedAccesses();
        // Publish cleanup ownership before the constructor first reads a page.
        attempt.nativeCursor.buf = InvalidBuffer;
        attempt.nativeActive = true;
        if (source.useVarBlock) {
            new (&attempt.nativeCursor) BM25ScanCursor(attempt.index, &source.postingChainHead,
                0.0f, source.qTokenIDFVal, nullptr, attempt.local.meta.nextDocId);
        } else {
            new (&attempt.nativeCursor) BM25ScanCursor(attempt.index, source.tokenPostingBlock,
                0.0f, source.qTokenIDFVal, nullptr, attempt.local.meta.nextDocId);
        }
        while (attempt.nativeCursor.curDocId != BM25_INVALID_DOC_ID) {
            CHECK_FOR_INTERRUPTS();
            const auto& cursor = attempt.nativeCursor;
            if (!term.postings.empty() && cursor.curDocId <= term.postings.back().docId) {
                ereport(ERROR, (errcode(ERRCODE_INDEX_CORRUPTED),
                    errmsg("ordinary BM25 posting document IDs are not strictly increasing")));
            }
            if (term.postings.size() == term.postings.capacity()) {
                const auto previous = term.postings.capacity();
                const auto grown = previous == 0 ? 128 : previous + Max(previous / 2, static_cast<std::size_t>(1));
                PlainLikeReserve(attempt, term.postings, grown);
            }
            term.postings.push_back(BM25TokenPostingItem{cursor.curDocId,
                static_cast<std::uint16_t>(cursor.curDocLength), static_cast<std::uint16_t>(cursor.tokenFreqInDoc)});
            ++diagnostic.plainPostingCount;
            ++counters.keyDecodes;
            ++counters.tfDecodes;
            attempt.nativeCursor.Next();
        }
        PlainLikeCloseNative(attempt);
        counters.postingPageReads += PlainLikeSharedReads() - reads;
        counters.postingPageAccesses += PlainLikeSharedAccesses() - accesses;
    }
    attempt.suffixUpper.assign(attempt.terms.size() + 1, 0.0);
    const double normalizedUpper = (static_cast<float>(u_sess->attr.attr_sql.bm25_k1) + 1.0f) * 1.00001;
    for (std::size_t i = attempt.terms.size(); i != 0; --i) {
        // The bound does not depend on build-time avgdl, observed maxScore or
        // max_score_ratio. Outward rounding also covers native float arithmetic.
        attempt.suffixUpper[i - 1] = std::nextafter(attempt.suffixUpper[i] +
            normalizedUpper * attempt.terms[i - 1].idf, std::numeric_limits<double>::infinity());
    }
}

// Kept independent of heap access so the native float score and every pruning
// decision can be checked against an exhaustive scorer on the same postings.
float PlainLikeCandidateScore(const std::vector<PlainLikeTerm>& terms, const std::vector<double>& suffixUpper,
    std::uint32_t document, BM25Scorer& scorer, bool precheck, double threshold,
    double roundingFactor, bool& pruned)
{
    float score = 0.0f;
    pruned = false;
    for (std::size_t t = 0; t < terms.size(); ++t) {
        const auto& term = terms[t];
        if (term.next < term.postings.size() && term.postings[term.next].docId == document) {
            const auto& posting = term.postings[term.next];
            score += term.idf * scorer.GetDocBM25Score(posting.freq, posting.docLength);
        }
        if (precheck && t + 1 < terms.size() &&
            (static_cast<double>(score) + suffixUpper[t + 1]) * roundingFactor < threshold) {
            pruned = true;
            break;
        }
    }
    return score;
}

bool PlainLikeRun(ExtensiblePlanState* state, PlainLikeAttempt& attempt, MemoryContext work,
    const TopKOptions& options, ScanCounters& counters, Bm25PositionScanDiagnostic& diagnostic,
    const char** fallbackReason)
{
    const auto* plan = (const ExtensiblePlan*)state->ss.ps.plan;
    auto* indexes = (List*)linitial(plan->extensible_private);
    const auto* score = (const OpExpr*)lsecond(plan->extensible_exprs);
    if (list_length(indexes) != 1 || score == nullptr || !IsA(score, OpExpr) ||
        score->opno != 6208 || list_length(score->args) != 2 ||
        !IsA(linitial(score->args), Var) || state->ss.ps.qual == NIL) {
        *fallbackReason = "unsupported ordinary BM25 strict LIKE expression";
        return false;
    }
    Relation heap = state->ss.ss_currentRelation;
    Snapshot snapshot = state->ss.ps.state->es_snapshot;
    if (heap == nullptr || snapshot == nullptr || !IsMVCCSnapshot(snapshot) || snapshot->regd_count == 0 ||
        snapshot->takenDuringRecovery ||
        !RelationIsRelation(heap) || !RelationIsPermanent(heap) || !RelationIsAstoreFormat(heap) ||
        !RelationIsRowFormat(heap) || RelationIsPartitioned(heap) || RelationIsPartition(heap) ||
        RelationIsBucket(heap) || RelationIsSegmentTable(heap) || RELATION_OWN_BUCKET(heap)) {
        *fallbackReason = "unsupported ordinary BM25 strict LIKE heap or snapshot";
        return false;
    }
    // Ordinary docId slots and posting chains have no MVCC generation. Freeze
    // RowExclusive DML/VACUUM on this index until copying, mapping and ranking
    // finish. This conservative experimental guard can block concurrent writes.
    attempt.index = try_relation_open(linitial_oid(indexes), ShareLock);
    Relation index = attempt.index;
    if (index == nullptr || index->rd_rel->relkind != RELKIND_INDEX ||
        index->rd_rel->relam != BM25_AM_OID || Bm25HasPositions(index) || index->rd_index == nullptr ||
        index->rd_index->indrelid != RelationGetRelid(heap) || !IndexIsValid(index->rd_index) ||
        !GetIndexVisibleStateByTuple(index->rd_indextuple) ||
        !GetIndexEnableStateByTuple(index->rd_indextuple) || index->rd_index->indcheckxmin ||
        !RelationIsPermanent(index) || RelationIsPartitioned(index) || RelationIsPartition(index) ||
        RelationIsBucket(index) || RelationIsSegmentTable(index) || RELATION_OWN_BUCKET(index) ||
        index->rd_index->indnatts != 1 || IndexRelationGetNumberOfKeyAttributes(index) != 1 ||
        index->rd_index->indkey.values[0] != ((const Var*)linitial(score->args))->varattno ||
        RelationGetIndexPredicate(index) != NIL || RelationGetIndexExpressions(index) != NIL) {
        *fallbackReason = "ordinary non-position BM25 index unavailable";
        return false;
    }
    bool queryNull = false;
    auto* ps = &state->ss.ps;
    ExprState* queryExpr = ExecInitExprByRecursion((Expr*)lsecond(score->args), ps);
    const Datum queryDatum = ExecEvalExprSwitchContext(queryExpr, ps->ps_ExprContext, &queryNull);
    if (queryNull) {
        *fallbackReason = "NULL ordinary BM25 ordering query";
        return false;
    }
    char* queryText = TextDatumGetCString(queryDatum);
    ResetExprContext(ps->ps_ExprContext);
    instr_time initStart;
    INSTR_TIME_SET_CURRENT(initStart);
    const auto reads = PlainLikeSharedReads();
    const auto accesses = PlainLikeSharedAccesses();
    BM25GetMetaPageInfo(index, &attempt.local.meta);
    if (attempt.local.meta.magicNumber != BM25_MAGIC_NUMBER ||
        (attempt.local.meta.version != BM25_VERSION &&
            attempt.local.meta.version != BM25_VERSION_VARBLOCK_POSTING) ||
        attempt.local.meta.documentCount > attempt.local.meta.nextDocId ||
        attempt.local.meta.tokenCount < attempt.local.meta.documentCount) {
        ereport(ERROR, (errcode(ERRCODE_INDEX_CORRUPTED), errmsg("invalid ordinary BM25 metadata or version")));
    }
    if (attempt.local.meta.lastBacthInsertFailed) {
        ereport(ERROR, (errmsg("Last batch insert document failed, please reindex ordinary BM25 index [%s].",
            RelationGetRelationName(index))));
    }
    attempt.opaque.scanMcxt = work;
    attempt.opaque.localState = &attempt.local;
    if (u_sess->attr.attr_sql.enable_bm25_global_idf) {
        attempt.opaque.globalDfMap = BuildGlobalDfMap(work, &attempt.opaque.globalDocumentCount,
            &attempt.opaque.globalTokenCount);
    }
    BM25QueryTokensInfo query{};
    if (attempt.local.meta.documentCount != 0) {
        query = GetQueryTokens(index, queryText, &attempt.opaque);
    }
    const std::uint64_t queryBytes = static_cast<std::uint64_t>(query.size) * sizeof(BM25QueryToken);
    if (attempt.usedBytes > attempt.budgetBytes || queryBytes > attempt.budgetBytes - attempt.usedBytes) {
        ereport(ERROR, (errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
            errmsg("ordinary BM25 strict LIKE query metadata exceeds work_mem")));
    }
    attempt.usedBytes += queryBytes;
    const Buffer metaBuffer = ReadBuffer(index, attempt.local.meta.entryPageList.documentMetaPage);
    LockBuffer(metaBuffer, BUFFER_LOCK_SHARE);
    attempt.documentBlockTable = BM25PageGetDocMeta(BufferGetPage(metaBuffer))->docBlknoTable;
    UnlockReleaseBuffer(metaBuffer);
    counters.directoryPageReads += PlainLikeSharedReads() - reads;
    counters.directoryPageAccesses += PlainLikeSharedAccesses() - accesses;
    PlainLikeCopyPostings(attempt, query, counters, diagnostic);
    pfree_ext(query.queryTokens);
    pfree(queryText);
    const auto* sort = (const Sort*)linitial(plan->extensible_plans);
    attempt.secondaryType = intVal(list_nth(plan->extensible_private, BM25_PLAN_SECONDARY_TYPE));
    attempt.scoreSort.ssup_cxt = attempt.secondarySort.ssup_cxt = work;
    attempt.scoreSort.ssup_collation = sort->collations[0];
    attempt.secondarySort.ssup_collation = sort->collations[1];
    attempt.scoreSort.ssup_nulls_first = options.scoreNullsFirst;
    attempt.secondarySort.ssup_nulls_first = options.secondaryNullsFirst;
    PrepareSortSupportFromOrderingOp(sort->sortOperators[0], &attempt.scoreSort);
    PrepareSortSupportFromOrderingOp(sort->sortOperators[1], &attempt.secondarySort);
    PlainLikeReserve(attempt, attempt.ranked, options.k);
    attempt.fetch = Bm25PositionCreateFetch(work);
    diagnostic.plainIndexOid = RelationGetRelid(index);
    instr_time initEnd;
    INSTR_TIME_SET_CURRENT(initEnd);
    INSTR_TIME_SUBTRACT(initEnd, initStart);
    diagnostic.plainInitMilliseconds = INSTR_TIME_GET_MILLISEC(initEnd);

    float avgdl = attempt.local.meta.documentCount == 0 ? 1.0f :
        (attempt.local.meta.tokenCount * 1.0) / attempt.local.meta.documentCount;
    if (Bm25GlobalStatsEnabled(&attempt.opaque) && attempt.opaque.globalTokenCount > 0) {
        const float globalAvgdl = (double)attempt.opaque.globalTokenCount / attempt.opaque.globalDocumentCount;
        if (fabs(globalAvgdl / avgdl - 1.0) >= BM25_GLOBAL_AVGDL_SKIP_RATIO) {
            avgdl = globalAvgdl;
        }
    }
    if (!(avgdl > 0) || !std::isfinite(avgdl)) {
        ereport(ERROR, (errcode(ERRCODE_INDEX_CORRUPTED), errmsg("invalid ordinary BM25 average document length")));
    }
    const double k1 = u_sess->attr.attr_sql.bm25_k1;
    const double b = u_sess->attr.attr_sql.bm25_b;
    if (!std::isfinite(k1) || !std::isfinite(b) || k1 < 0 || k1 > 3 || b < 0 || b > 1) {
        ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE), errmsg("invalid ordinary BM25 scoring parameters")));
    }
    BM25Scorer scorer(k1, b, avgdl);
    const double roundingBudget = attempt.terms.size() * std::numeric_limits<float>::epsilon();
    const double roundingFactor = roundingBudget < 0.5 ? 1.0 / (1.0 - roundingBudget) :
        std::numeric_limits<double>::infinity();
    for (;;) {
        CHECK_FOR_INTERRUPTS();
        std::uint32_t document = BM25_INVALID_DOC_ID;
        for (const auto& term : attempt.terms) {
            if (term.next < term.postings.size()) {
                document = Min(document, term.postings[term.next].docId);
            }
        }
        if (document == BM25_INVALID_DOC_ID) {
            break;
        }
        ++counters.candidates;
        const bool precheck = attempt.ranked.size() == options.k;
        if (precheck) {
            ++counters.scorePrechecks;
        }
        bool pruned = false;
        const float scoreValue = PlainLikeCandidateScore(attempt.terms, attempt.suffixUpper, document,
            scorer, precheck, precheck ? attempt.ranked.front().score : 0.0, roundingFactor, pruned);
        for (auto& term : attempt.terms) {
            if (term.next < term.postings.size() && term.postings[term.next].docId == document) {
                ++term.next;
            }
        }
        if (!std::isfinite(scoreValue)) {
            ereport(ERROR, (errcode(ERRCODE_INDEX_CORRUPTED), errmsg("nonfinite ordinary BM25 document score")));
        }
        // Strict < preserves candidates tied on score for the SQL secondary key.
        if (pruned || (precheck && scoreValue < attempt.ranked.front().score)) {
            ++counters.scorePruned;
            continue;
        }
        if (scoreValue <= 0.0f) {
            continue;
        }
        RankedRow row{0, static_cast<double>(scoreValue), false, {0, false}};
        if (!PlainLikeDocumentRoot(attempt, document, row.row, counters) ||
            !PlainLikeAdmit(state, attempt, row.row, row.secondary, counters, diagnostic)) {
            ++counters.filtered;
            continue;
        }
        ++counters.scored;
        PlainLikeOffer(attempt, row, options, counters);
    }
    // A positive K-row heap dominates every zero-score row. Otherwise enumerate
    // heap roots, including documents omitted from the ordinary index entirely.
    if (attempt.ranked.size() < options.k) {
        diagnostic.plainZeroFill = true;
        bm25_position::HeapRootKeyCursor roots(heap, counters, diagnostic.heapRootPages);
        for (RowKey target = 0;;) {
            CHECK_FOR_INTERRUPTS();
            RowKey root = 0;
            const auto before = PlainLikeSharedReads();
            const auto step = roots.Seek(target, root);
            counters.heapPageReads += PlainLikeSharedReads() - before;
            if (step == bm25_position::ScanStep::End) {
                break;
            }
            if (step != bm25_position::ScanStep::Found) {
                ereport(ERROR, (errcode(ERRCODE_INDEX_CORRUPTED), errmsg("invalid strict LIKE heap root cursor")));
            }
            ++counters.candidates;
            const bool positive = std::any_of(attempt.ranked.begin(), attempt.ranked.end(),
                [root](const RankedRow& row) { return row.row == root && row.score > 0.0; });
            if (!positive) {
                RankedRow row{root, 0.0, false, {0, false}};
                if (PlainLikeAdmit(state, attempt, root, row.secondary, counters, diagnostic)) {
                    PlainLikeOffer(attempt, row, options, counters);
                } else {
                    ++counters.filtered;
                }
            }
            if (root == std::numeric_limits<RowKey>::max()) {
                break;
            }
            target = root + 1;
        }
    }
    std::sort_heap(attempt.ranked.begin(), attempt.ranked.end(), PlainLikeBetter{attempt});
    return true;
}
} // namespace

bool Bm25ReadPlainLikeTopK(ExtensiblePlanState* state, MemoryContext attemptContext,
    const bm25_position::TopKOptions& options, std::vector<bm25_position::RankedRow>& rows,
    bm25_position::ScanCounters& counters, Bm25PositionScanDiagnostic& diagnostic,
    const char** fallbackReason)
{
    if (options.k == 0) {
        rows.clear();
        return true;
    }
    MemoryContext work = AllocSetContextCreate(attemptContext, "BM25 Ordinary Strict LIKE",
        ALLOCSET_DEFAULT_SIZES);
    MemoryContext previous = MemoryContextSwitchTo(work);
    auto* attempt = new (palloc(sizeof(PlainLikeAttempt))) PlainLikeAttempt{};
    attempt->callback.func = PlainLikeDestroy;
    attempt->callback.arg = std::shared_ptr<void>(std::shared_ptr<void>(), attempt);
    MemoryContextRegisterResetCallback(work, &attempt->callback);
    attempt->budgetBytes = static_cast<std::uint64_t>(u_sess->attr.attr_memory.work_mem) * 1024;
    bool ok = false;
    PG_TRY();
    {
        try {
            ok = PlainLikeRun(state, *attempt, work, options, counters, diagnostic, fallbackReason);
        } catch (const std::bad_alloc&) {
            ereport(ERROR, (errcode(ERRCODE_OUT_OF_MEMORY),
                errmsg("out of memory copying ordinary BM25 postings for strict LIKE")));
        }
        PlainLikeRelease(*attempt);
    }
    PG_CATCH();
    {
        ExecClearTuple(state->ss.ss_ScanTupleSlot);
        state->ss.ps.ps_ExprContext->ecxt_scantuple = nullptr;
        PlainLikeRelease(*attempt);
        MemoryContextSwitchTo(previous);
        PG_RE_THROW();
    }
    PG_END_TRY();
    if (ok) {
        rows.swap(attempt->ranked);
        *fallbackReason = nullptr;
    }
    ExecClearTuple(state->ss.ss_ScanTupleSlot);
    state->ss.ps.ps_ExprContext->ecxt_scantuple = nullptr;
    ResetExprContext(state->ss.ps.ps_ExprContext);
    MemoryContextSwitchTo(previous);
    MemoryContextDelete(work);
    return ok;
}
