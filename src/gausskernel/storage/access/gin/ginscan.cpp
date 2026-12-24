/* -------------------------------------------------------------------------
 *
 * ginscan.cpp
 *	  routines to manage scans of inverted index relations
 *
 *
 * Portions Copyright (c) 2020 Huawei Technologies Co.,Ltd.
 * Portions Copyright (c) 1996-2014, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 *
 * IDENTIFICATION
 *    src/gausskernel/storage/access/gin/ginscan.cpp
 *
 * -------------------------------------------------------------------------
 */
#include "postgres.h"
#include "knl/knl_variable.h"

#include "access/gin_private.h"
#include "access/relscan.h"
#include "access/xloginsert.h"
#include "pgstat.h"
#include "utils/memutils.h"
#include "utils/rel.h"
#include "utils/rel_gs.h"

static const int INIT_ENTRY_NUM = 32;
static const int ENTRY_INC_PROP = 2;

static const int GIN_SCN_KEY_IDX = 1;
static const int GIN_SCN_NOR_IDX = 2;

Datum ginbeginscan(PG_FUNCTION_ARGS)
{
    Relation rel = (Relation)PG_GETARG_POINTER(0);
    int nkeys = PG_GETARG_INT32(GIN_SCN_KEY_IDX);
    int norderbys = PG_GETARG_INT32(GIN_SCN_NOR_IDX);

    if (rel == NULL)
        ereport(ERROR,
                (errcode(ERRCODE_INVALID_PARAMETER_VALUE), errmsg("Invalid arguments for function ginbeginscan")));

    IndexScanDesc scan;
    GinScanOpaque so;

    /* no order by operators allowed */
    if (norderbys != 0) {
        ereport(ERROR,
                (errcode(ERRCODE_INVALID_PARAMETER_VALUE), errmsg("unexpected order by operator: %d", norderbys)));
    }

    scan = RelationGetIndexScan(rel, nkeys, norderbys);

    /* allocate private workspace */
    so = (GinScanOpaque)palloc(sizeof(GinScanOpaqueData));
    so->keys = NULL;
    so->nkeys = 0;
    so->tempCtx = AllocSetContextCreate(CurrentMemoryContext, "Gin scan temporary context", ALLOCSET_DEFAULT_MINSIZE,
                                        ALLOCSET_DEFAULT_INITSIZE, ALLOCSET_DEFAULT_MAXSIZE);
    so->keyCtx = AllocSetContextCreate(CurrentMemoryContext, "Gin scan key context", ALLOCSET_DEFAULT_MINSIZE,
                                       ALLOCSET_DEFAULT_INITSIZE, ALLOCSET_DEFAULT_MAXSIZE);
    initGinState(&so->ginstate, scan->indexRelation);

    scan->opaque = so;

    PG_RETURN_POINTER(scan);
}

/*
 * Create a new GinScanEntry, unless an equivalent one already exists,
 * in which case just return it
 */
static GinScanEntry ginFillScanEntry(GinScanOpaque so, OffsetNumber attnum, StrategyNumber strategy, int32 searchMode,
                                     Datum queryKey, GinNullCategory queryCategory, bool isPartialMatch,
                                     Pointer extra_data)
{
    GinState *ginstate = &so->ginstate;
    GinScanEntry scanEntry;
    uint32 i;

    /*
     * Look for an existing equivalent entry.
     *
     * Entries with non-null extra_data are never considered identical, since
     * we can't know exactly what the opclass might be doing with that.
     */
    if (extra_data == NULL) {
        for (i = 0; i < so->totalentries; i++) {
            GinScanEntry prevEntry = so->entries[i];

            if (prevEntry->extra_data == NULL && prevEntry->isPartialMatch == isPartialMatch &&
                prevEntry->strategy == strategy && prevEntry->searchMode == searchMode && prevEntry->attnum == attnum &&
                ginCompareEntries(ginstate, attnum, prevEntry->queryKey, prevEntry->queryCategory, queryKey,
                                  queryCategory) == 0) {
                /* Successful match */
                return prevEntry;
            }
        }
    }

    /* Nope, create a new entry */
    scanEntry = (GinScanEntry)palloc(sizeof(GinScanEntryData));
    scanEntry->queryKey = queryKey;
    scanEntry->queryCategory = queryCategory;
    scanEntry->isPartialMatch = isPartialMatch;
    scanEntry->extra_data = extra_data;
    scanEntry->strategy = strategy;
    scanEntry->searchMode = searchMode;
    scanEntry->attnum = attnum;

    scanEntry->buffer = InvalidBuffer;
    ItemPointerSetMin(&scanEntry->curItem);
    scanEntry->matchBitmap = NULL;
    scanEntry->matchIterator = NULL;
    scanEntry->matchResult = NULL;
    scanEntry->list = NULL;
    scanEntry->nlist = 0;
    scanEntry->offset = InvalidOffsetNumber;
    scanEntry->isFinished = false;
    scanEntry->reduceResult = false;
    scanEntry->matchList = NULL;
    scanEntry->matchNum = 0;

    /* Add it to so's array */
    if (so->totalentries >= so->allocentries) {
        so->allocentries *= ENTRY_INC_PROP;
        so->entries = (GinScanEntry *)repalloc(so->entries, so->allocentries * sizeof(GinScanEntry));
    }
    so->entries[so->totalentries++] = scanEntry;

    return scanEntry;
}

/* Append at most one hidden entry; ginFillScanKey reserves a spare slot. */
static void ginScanKeyAddHiddenEntry(GinScanOpaque so, GinScanKey key, GinNullCategory queryCategory)
{
    uint32 i = key->nentries++;

    key->scanEntry[i] = ginFillScanEntry(so, key->attnum, InvalidStrategy, key->searchMode,
                                        (Datum)0, queryCategory, false, NULL);
}

/*
 * Initialize the next GinScanKey using the output from the extractQueryFn
 */
static void ginFillScanKey(GinScanOpaque so, OffsetNumber attnum, StrategyNumber strategy, int32 searchMode,
                           Datum query, uint32 nQueryValues, Datum *queryValues, GinNullCategory *queryCategories,
                           const bool *partial_matches, Pointer *extra_data)
{
    GinScanKey key = &(so->keys[so->nkeys++]);
    GinState *ginstate = &so->ginstate;
    uint32 i;

    key->nentries = nQueryValues;
    key->nuserentries = nQueryValues;

    /* Reserve room even when an ALL key can omit its hidden entry. */
    key->scanEntry = (GinScanEntry *)palloc(sizeof(GinScanEntry) * (nQueryValues + 1));
    key->entryRes = (GinTernaryValue *)palloc0(sizeof(GinTernaryValue) * (nQueryValues + 1));

    key->query = query;
    key->queryValues = queryValues;
    key->queryCategories = queryCategories;
    key->extra_data = extra_data;
    key->strategy = strategy;
    key->searchMode = searchMode;
    key->attnum = attnum;
    key->excludeOnly = (searchMode == GIN_SEARCH_MODE_ALL);

    ItemPointerSetMin(&key->curItem);
    key->curItemMatches = false;
    key->recheckCurItem = false;
    key->isFinished = false;
    key->nrequired = 0;
    key->nadditional = 0;
    key->requiredEntries = NULL;
    key->additionalEntries = NULL;

    ginInitConsistentFunction(ginstate, key);

    for (i = 0; i < nQueryValues; i++) {
        Datum queryKey;
        GinNullCategory queryCategory;
        bool isPartialMatch = false;
        Pointer this_extra;

        queryKey = queryValues[i];
        queryCategory = queryCategories[i];
        isPartialMatch = (ginstate->canPartialMatch[attnum - 1] && partial_matches) ? partial_matches[i] : false;
        this_extra = (extra_data) ? extra_data[i] : NULL;

        key->scanEntry[i] = ginFillScanEntry(so, attnum, strategy, searchMode, queryKey, queryCategory, isPartialMatch,
                                             this_extra);
    }

    /* ALL keys receive a hidden entry later only if their column needs one. */
    if (searchMode == GIN_SEARCH_MODE_INCLUDE_EMPTY)
        ginScanKeyAddHiddenEntry(so, key, GIN_CAT_EMPTY_ITEM);
    else if (searchMode == GIN_SEARCH_MODE_EVERYTHING)
        ginScanKeyAddHiddenEntry(so, key, GIN_CAT_EMPTY_QUERY);
}

/*
 * Release current scan keys, if any.
 */
void ginFreeScanKeys(GinScanOpaque so)
{
    uint32 i;

    if (so->keys == NULL)
        return;

    for (i = 0; i < so->totalentries; i++) {
        GinScanEntry entry = so->entries[i];

        if (entry->buffer != InvalidBuffer)
            ReleaseBuffer(entry->buffer);
        if (entry->list) {
            pfree(entry->list);
            entry->list = NULL;
        }
        if (entry->matchIterator)
            tbm_end_iterate(entry->matchIterator);
        if (entry->matchBitmap)
            tbm_free(entry->matchBitmap);
        if (entry->matchList) {
            pfree(entry->matchList);
            entry->matchList = NULL;
        }
    }

    MemoryContextResetAndDeleteChildren(so->keyCtx);
    so->keys = NULL;
    so->nkeys = 0;
    so->entries = NULL;
    so->totalentries = 0;
}

void ginNewScanKey(IndexScanDesc scan)
{
    ScanKey scankey = scan->keyData;
    GinScanOpaque so = (GinScanOpaque)scan->opaque;
    int i;
    int numExcludeOnly;
    bool hasNullQuery = false;
    bool attrHasNormalScan[INDEX_MAX_KEYS] = {false};
    MemoryContext oldCtx;

    /*
     * Allocate all the scan key information in the key context. (If
     * extractQuery leaks anything there, it won't be reset until the end of
     * scan or rescan, but that's OK.)
     */
    oldCtx = MemoryContextSwitchTo(so->keyCtx);

    /* if no scan keys provided, allocate extra EVERYTHING GinScanKey */
    so->keys = (GinScanKey)palloc(Max(scan->numberOfKeys, 1) * sizeof(GinScanKeyData));
    so->nkeys = 0;

    /* initialize expansible array of GinScanEntry pointers */
    so->totalentries = 0;
    so->allocentries = INIT_ENTRY_NUM;
    so->entries = (GinScanEntry *)palloc0(so->allocentries * sizeof(GinScanEntry));
    so->isVoidRes = false;

    for (i = 0; i < scan->numberOfKeys; i++) {
        ScanKey skey = &scankey[i];
        Datum *queryValues = NULL;
        int32 nQueryValues = 0;
        bool *partial_matches = NULL;
        Pointer *extra_data = NULL;
        bool *nullFlags = NULL;
        int32 searchMode = GIN_SEARCH_MODE_DEFAULT;

        /*
         * We assume that GIN-indexable operators are strict, so a null query
         * argument means an unsatisfiable query.
         */
        if (skey->sk_flags & SK_ISNULL) {
            so->isVoidRes = true;
            break;
        }

        /* OK to call the extractQueryFn */
        queryValues = (Datum *)DatumGetPointer(
            FunctionCall7Coll(&so->ginstate.extractQueryFn[skey->sk_attno - 1],
                              so->ginstate.supportCollation[skey->sk_attno - 1], skey->sk_argument,
                              PointerGetDatum(&nQueryValues), UInt16GetDatum(skey->sk_strategy),
                              PointerGetDatum(&partial_matches), PointerGetDatum(&extra_data),
                              PointerGetDatum(&nullFlags), PointerGetDatum(&searchMode)));

        /*
         * If bogus searchMode is returned, treat as GIN_SEARCH_MODE_ALL; note
         * in particular we don't allow extractQueryFn to select
         * GIN_SEARCH_MODE_EVERYTHING.
         */
        if (searchMode < GIN_SEARCH_MODE_DEFAULT || searchMode > GIN_SEARCH_MODE_ALL)
            searchMode = GIN_SEARCH_MODE_ALL;

        /* Non-default modes require the index to have placeholders */
        if (searchMode != GIN_SEARCH_MODE_DEFAULT)
            hasNullQuery = true;

        /*
         * In default mode, no keys means an unsatisfiable query.
         */
        if (queryValues == NULL || nQueryValues <= 0) {
            if (searchMode == GIN_SEARCH_MODE_DEFAULT) {
                so->isVoidRes = true;
                break;
            }
            nQueryValues = 0; /* ensure sane value */
        }

        /*
         * If the extractQueryFn didn't create a nullFlags array, create one,
         * assuming that everything's non-null.  Otherwise, run through the
         * array and make sure each value is exactly 0 or 1; this ensures
         * binary compatibility with the GinNullCategory representation. While
         * at it, detect whether any null keys are present.
         */
        if (nullFlags == NULL && nQueryValues > 0)
            nullFlags = (bool *)palloc0(nQueryValues * sizeof(bool));
        else {
            int32 j;

            for (j = 0; j < nQueryValues; j++) {
                if (nullFlags[j]) {
                    nullFlags[j] = true; /* not any other nonzero value */
                    hasNullQuery = true;
                }
            }
        }
        /* now we can use the nullFlags as category codes */
        ginFillScanKey(so, skey->sk_attno, skey->sk_strategy, searchMode, skey->sk_argument, nQueryValues, queryValues,
                       (GinNullCategory *)nullFlags, partial_matches, extra_data);

        if (searchMode != GIN_SEARCH_MODE_ALL)
            attrHasNormalScan[skey->sk_attno - 1] = true;
    }

    /* Each index column needs one key that can enumerate its matching rows. */
    numExcludeOnly = 0;
    for (i = 0; i < (int)so->nkeys; i++) {
        GinScanKey key = &so->keys[i];

        if (key->searchMode != GIN_SEARCH_MODE_ALL)
            continue;
        if (!attrHasNormalScan[key->attnum - 1]) {
            key->excludeOnly = false;
            ginScanKeyAddHiddenEntry(so, key, GIN_CAT_EMPTY_QUERY);
            attrHasNormalScan[key->attnum - 1] = true;
        } else
            numExcludeOnly++;
    }

    /* Candidate-producing normal keys must precede exclusion-only keys. */
    if (numExcludeOnly > 0) {
        GinScanKey tmpkeys;
        int iNormalKey = 0;
        int iExcludeOnly = so->nkeys - numExcludeOnly;
        errno_t rc;

        Assert(numExcludeOnly < (int)so->nkeys);
        tmpkeys = (GinScanKey)palloc(so->nkeys * sizeof(GinScanKeyData));
        for (i = 0; i < (int)so->nkeys; i++) {
            GinScanKey key = &so->keys[i];
            int destination = key->excludeOnly ? iExcludeOnly++ : iNormalKey++;

            rc = memcpy_s(tmpkeys + destination, sizeof(GinScanKeyData), key, sizeof(GinScanKeyData));
            securec_check(rc, "", "");
        }
        Assert(iNormalKey == (int)so->nkeys - numExcludeOnly);
        Assert(iExcludeOnly == (int)so->nkeys);
        rc = memcpy_s(so->keys, so->nkeys * sizeof(GinScanKeyData), tmpkeys,
                      so->nkeys * sizeof(GinScanKeyData));
        securec_check(rc, "", "");
        pfree(tmpkeys);
    }

    /*
     * If there are no regular scan keys, generate an EVERYTHING scankey to
     * drive a full-index scan.
     */
    if (so->nkeys == 0 && !so->isVoidRes) {
        hasNullQuery = true;
        ginFillScanKey(so, FirstOffsetNumber, InvalidStrategy, GIN_SEARCH_MODE_EVERYTHING, (Datum)0, 0, NULL, NULL,
                       NULL, NULL);
    }

    /*
     * If the index is version 0, it may be missing null and placeholder
     * entries, which would render searches for nulls and full-index scans
     * unreliable.  Throw an error if so.
     */
    if (hasNullQuery && !so->isVoidRes) {
        GinStatsData ginStats;

        ginGetStats(scan->indexRelation, &ginStats);
        if (ginStats.ginVersion < 1)
            ereport(ERROR,
                    (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
                     errmsg("old GIN indexes do not support whole-index scans nor searches for nulls"),
                     errhint("To fix this, do REINDEX INDEX \"%s\".", RelationGetRelationName(scan->indexRelation))));
    }

    MemoryContextSwitchTo(oldCtx);
    pgstat_count_index_scan(scan->indexRelation);
}

Datum ginrescan(PG_FUNCTION_ARGS)
{
    IndexScanDesc scan = (IndexScanDesc)PG_GETARG_POINTER(0);
    ScanKey scankey = (ScanKey)PG_GETARG_POINTER(1);
    if (scan == NULL || scankey == NULL)
        ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE), errmsg("Invalid arguments for function ginrescan")));

    errno_t ret = EOK;
    /* remaining arguments are ignored */
    GinScanOpaque so = (GinScanOpaque)scan->opaque;

    ginFreeScanKeys(so);
    if (scankey && scan->numberOfKeys > 0) {
        ret = memmove_s(scan->keyData, scan->numberOfKeys * sizeof(ScanKeyData), scankey,
                        scan->numberOfKeys * sizeof(ScanKeyData));
        securec_check(ret, "", "");
    }
    PG_RETURN_VOID();
}

Datum ginendscan(PG_FUNCTION_ARGS)
{
    IndexScanDesc scan = (IndexScanDesc)PG_GETARG_POINTER(0);
    if (scan == NULL)
        ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE), errmsg("Invalid arguments for function ginendscan")));

    GinScanOpaque so = (GinScanOpaque)scan->opaque;
    ginFreeScanKeys(so);
    MemoryContextDelete(so->tempCtx);
    MemoryContextDelete(so->keyCtx);
    pfree(so);
    so = NULL;
    PG_RETURN_VOID();
}

Datum ginmarkpos(PG_FUNCTION_ARGS)
{
    ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED), errmsg("GIN does not support mark/restore")));
    PG_RETURN_VOID();
}

Datum ginrestrpos(PG_FUNCTION_ARGS)
{
    ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED), errmsg("GIN does not support mark/restore")));
    PG_RETURN_VOID();
}
