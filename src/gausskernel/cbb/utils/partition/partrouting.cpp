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
 * Portions Copyright (c) 2021, openGauss Contributors
 *
 * -------------------------------------------------------------------------
 * File Name	: partrouting.cpp
 * Target		: data partition
 * Brief		:
 * Description	:
 * History	:
 *
 * IDENTIFICATION
 *	  src/gausskernel/cbb/utils/partition/partrouting.cpp
 *
 * -------------------------------------------------------------------------
 */
#include "postgres.h"
#include "knl/knl_variable.h"

#include "access/heapam.h"
#include "access/tableam.h"
#include "catalog/pg_partition.h"
#include "catalog/pg_partition_fn.h"
#include "catalog/pg_type.h"
#include "datatype/timestamp.h"
#include "executor/executor.h"
#include "nodes/value.h"
#include "nodes/makefuncs.h"
#include "nodes/nodeFuncs.h"
#include "utils/catcache.h"
#include "utils/syscache.h"
#include "utils/array.h"
#include "utils/numeric.h"
#include "utils/numeric_gs.h"
#include "utils/datetime.h"
#include "utils/int8.h"
#include "utils/lsyscache.h"
#include "utils/partcache.h"
#include "utils/partitionmap.h"
#include "utils/partitionmap_gs.h"
#include "utils/partitionkey.h"
#include "utils/date.h"
#include "utils/resowner.h"
#include "utils/rel.h"
#include "utils/rel_gs.h"
#include "fmgr.h"
#include "utils/memutils.h"
#include "utils/datum.h"
#include "utils/knl_relcache.h"

#define PARTITION_CACHED_FIND_THRESHOLD 16

/*****************************************************************************
 *
 *	   partition routing entry point
 *
 * To support tuple to partitionRel mapping mechanism
 *****************************************************************************/
/*
 * @@GaussDB@@
 * Target		: data partition
 * Brief		: get special table partition for a tuple
 *			: create a partition if necessary
 * Description	:
 * Notes		:
 */
Oid heapTupleGetPartitionOid(Relation rel, void *tuple, int *partitionno, bool isDDL, bool canIgnore, bool partExprKeyIsNull)
{
    Oid partitionOid = InvalidOid;

    /* get routing result */
    partitionRoutingForTuple(rel, tuple, u_sess->catalog_cxt.route, canIgnore, partExprKeyIsNull);

    /* if the partition exists, return partition's oid */
    if (u_sess->catalog_cxt.route->fileExist) {
        Assert(OidIsValid(u_sess->catalog_cxt.route->partitionId));
        partitionOid = u_sess->catalog_cxt.route->partitionId;
        if (PointerIsValid(partitionno)) {
            *partitionno = GetPartitionnoFromSequence(rel->partMap, u_sess->catalog_cxt.route->partSeq);
        }
        return partitionOid;
    }

    /*
     * feedback for non-existing table partition.
     *   If the routing result indicates a range partition, give error report
     */
    int level = canIgnore ? WARNING : ERROR;
    switch (u_sess->catalog_cxt.route->partArea) {
        /*
         * If it is a range partition, give error report
         */
        case PART_AREA_INTERVAL: {
            return AddNewIntervalPartition(rel, tuple, partitionno, isDDL);
        } break;
        case PART_AREA_RANGE:
        case PART_AREA_LIST:
        case PART_AREA_HASH: {
            ereport(
                level,
                (errcode(ERRCODE_NO_DATA_FOUND), errmsg("inserted partition key does not map to any table partition")));
        } break;
        /* never happen; just to be self-contained */
        default: {
            ereport(
                level,
                (errcode(ERRCODE_NO_DATA_FOUND), errmsg("Inserted partition key does not map to any table partition"),
                 errdetail("Unrecognized PartitionArea %d", u_sess->catalog_cxt.route->partArea)));
        } break;
    }

    return partitionOid;
}

Oid heapTupleGetSubPartitionOid(Relation rel, void *tuple, EState* estate, TupleTableSlot* slot, bool canIgnore)
{
    Oid partitionId = InvalidOid;
    Oid subPartitionId = InvalidOid;
    int partitionno = INVALID_PARTITION_NO;
    Partition part = NULL;
    Relation partRel = NULL;
    /* get partititon oid for the record */
    partitionId = getPartitionIdFromTuple(rel, tuple, estate, slot, NULL, false, canIgnore);
    if (canIgnore && !OidIsValid(partitionId)) {
        return InvalidOid;
    }
    part = PartitionOpenWithPartitionno(rel, partitionId, partitionno, RowExclusiveLock);
    partRel = partitionGetRelation(rel, part);
    /* get subpartititon oid for the record */
    subPartitionId = getPartitionIdFromTuple(partRel, tuple, estate, slot, NULL, false, canIgnore);

    /* Release the parent even when IGNORE could not find a matching subpartition. */
    releaseDummyRelation(&partRel);
    partitionClose(rel, part, RowExclusiveLock);

    return subPartitionId;
}

void partitionRoutingForTuple(Relation rel, void *tuple, PartitionIdentifier *partIdentfier, bool canIgnore,
                              bool partExprKeyIsNull)
{
    TupleDesc tuple_desc = NULL;
    int2vector *partkey_column = NULL;
    int partkey_column_n = 0;
    static THR_LOCAL Const consts[MAX_PARTKEY_NUMS];
    static THR_LOCAL Const *values[MAX_PARTKEY_NUMS];
    bool isnull = false;
    bool is_ustore = RelationIsUstoreFormat(rel);
    Datum column_raw;
    int i = 0;
    partkey_column = GetPartitionKey((rel)->partMap);
    partkey_column_n = partkey_column->dim1;
    tuple_desc = (rel)->rd_att;
    for (i = 0; i < partkey_column_n; i++) {
        isnull = false;
        if (partExprKeyIsNull) {
            column_raw = (is_ustore)
                             ? UHeapFastGetAttr((UHeapTuple)(tuple), partkey_column->values[i], tuple_desc, &isnull)
                             : fastgetattr((HeapTuple)(tuple), partkey_column->values[i], tuple_desc, &isnull);
            values[i] = transformDatum2Const((rel)->rd_att, partkey_column->values[i], column_raw, isnull, &consts[i]);
        } else {
            values[i] = transformDatum2ConstForPartKeyExpr((rel)->partMap, (PartKeyExprResult*)tuple, &consts[i]);
        }
    }
    if (PartitionMapIsInterval((rel)->partMap) && values[0]->constisnull) {
        if (canIgnore) { /* treat type as PART_TYPE_RANGE because PART_TYPE_INTERVAL will create a new partition. \ this
                          * will be handled by caller and directly return */
            (partIdentfier)->partArea = PART_AREA_RANGE;
            (partIdentfier)->fileExist = false;
            (partIdentfier)->partitionId = InvalidOid;
            return;
        }
        ereport(ERROR, (errcode(ERRCODE_INTERNAL_ERROR), errmsg("inserted partition key does not map to any partition"),
                        errdetail("inserted partition key cannot be NULL for interval-partitioned table")));
    }
    partitionRoutingForValue(rel, values, partkey_column_n, true, false, partIdentfier, true);
}

static Oid getListPartitionOidForTuple(PartitionMap *map, Const **keyValue, int valueLen, int32 *partSeq)
{
    ListPartitionMap *listMap = (ListPartitionMap *)map;
    Oid oid = InvalidOid;

    if (listMap->lastFoundCount >= PARTITION_CACHED_FIND_THRESHOLD) {
        incre_partmap_refcount(map);
        ListElementHashEntry *last = listMap->lastFoundEntry;
        PartitionKey key = {valueLen, keyValue};
        if (ListPartKeyCompare(&key, &last->key.partKey) == 0) {
            *partSeq = last->partSeq;
            oid = last->partRelOid;
        }
        decre_partmap_refcount(map);
        if (OidIsValid(oid)) {
            return oid;
        }
    }

    ListElementHashEntry *entry = NULL;
    oid = getListPartitionOid(map, keyValue, valueLen, partSeq, &entry);
    if (entry != NULL) {
        listMap->lastFoundCount = (entry == listMap->lastFoundEntry) ? listMap->lastFoundCount + 1 : 1;
        listMap->lastFoundEntry = entry;
    }
    return oid;
}

static Oid getRangePartitionOidForTuple(PartitionMap *map, Const **keyValue, int valueLen, int32 *partSeq)
{
    RangePartitionMap *rangeMap = (RangePartitionMap *)map;
    const int lastSeq = rangeMap->lastFoundPartSeq;
    const int lastCount = rangeMap->lastFoundCount;
    Oid oid = InvalidOid;

    if (lastCount >= PARTITION_CACHED_FIND_THRESHOLD) {
        incre_partmap_refcount(map);
        const bool hit = isPartKeyValuesInPartition(rangeMap, keyValue, valueLen, lastSeq);
        if (hit) {
            *partSeq = lastSeq;
            oid = rangeMap->rangeElements[lastSeq].partitionOid;
        }
        decre_partmap_refcount(map);
        if (hit) {
            return oid;
        }
    }

    oid = getRangePartitionOid(map, keyValue, partSeq, true);
    if (*partSeq >= 0) {
        rangeMap->lastFoundCount = (*partSeq == lastSeq) ? lastCount + 1 : 1;
        rangeMap->lastFoundPartSeq = *partSeq;
    }
    return oid;
}

void partitionRoutingForValue(Relation rel, Const **keyValue, int valueLen, bool topClosed, bool missIsOk,
                              PartitionIdentifier *result, bool forTuple)
{
    PartitionMap *map = rel->partMap;
    switch (map->type) {
        case PART_TYPE_LIST:
            result->partArea = PART_AREA_LIST;
            if (forTuple) {
                result->partitionId = getListPartitionOidForTuple(map, keyValue, valueLen, &result->partSeq);
            } else {
                result->partitionId = getListPartitionOid(map, keyValue, valueLen, &result->partSeq);
            }
            break;
        case PART_TYPE_RANGE:
        case PART_TYPE_INTERVAL: {
            const bool isRange = PartitionMapIsRange(map);
            Assert(isRange || valueLen == 1);
            result->partArea = isRange ? PART_AREA_RANGE : PART_AREA_INTERVAL;
            if (isRange && forTuple) {
                result->partitionId = getRangePartitionOidForTuple(map, keyValue, valueLen, &result->partSeq);
                break;
            }

            result->partitionId = getRangePartitionOid(map, keyValue, &result->partSeq, topClosed);
            RangePartitionMap *rangeMap = (RangePartitionMap *)map;
            if (result->partSeq >= 0 && rangeMap->rangeElements[result->partSeq].isInterval &&
                !ValueSatisfyLowBoudary(keyValue, &rangeMap->rangeElements[result->partSeq], rangeMap->intervalValue,
                                        topClosed)) {
                result->partSeq = -1;
                result->partitionId = InvalidOid;
            }
            break;
        }
        case PART_TYPE_HASH:
            result->partArea = PART_AREA_HASH;
            result->partitionId = getHashPartitionOid(map, keyValue, &result->partSeq);
            break;
        default:
            ereport(ERROR, (errcode(ERRCODE_INTERNAL_ERROR), errmsg("Unsupported partition strategy:%d", map->type)));
    }
    result->fileExist = (result->partSeq >= 0);
}

/*
 * @@GaussDB@@
 * Brief		:
 * Description	:give the tuple, return oid of the corresponding partition
 * Notes		:
 */
Oid getRangePartitionOid(PartitionMap *partitionmap, Const** partKeyValue, int32* partSeq, bool topClosed)
{
    RangeElement* rangeElementIterator = NULL;
    RangePartitionMap* rangePartMap = NULL;
    Oid result = InvalidOid;
    int keyNums;
    int hit = -1;
    int min_part_id = 0;
    int max_part_id = 0;
    int local_part_id = 0;
    int compare = 0;
    Const** boundary = NULL;

    Assert(PointerIsValid(partitionmap));
    Assert(PointerIsValid(partKeyValue));

    incre_partmap_refcount(partitionmap);
    rangePartMap = (RangePartitionMap*)(partitionmap);

    keyNums = rangePartMap->base.partitionKey->dim1;
    max_part_id = rangePartMap->rangeElementsNum - 1;
    boundary = rangePartMap->rangeElements[max_part_id].boundary;
    partitionKeyCompareForRouting(partKeyValue, boundary, (uint32)keyNums, compare);

    if (compare == 0) {
        if (topClosed) {
            hit = -1;
        } else {
            hit = max_part_id;
        }
    } else if (compare > 0) {
        hit = -1;
    } else {
        /* semi-seek */
        while (max_part_id > min_part_id) {
            local_part_id = (uint32)(max_part_id + min_part_id) >> 1;
            rangeElementIterator = &(rangePartMap->rangeElements[local_part_id]);

            boundary = rangeElementIterator->boundary;
            partitionKeyCompareForRouting(partKeyValue, boundary, (uint32)keyNums, compare);

            if (compare == 0) {
                hit = local_part_id;

                if (topClosed) {
                    hit += 1;
                }
                break;
            } else if (compare > 0) {
                min_part_id = local_part_id + 1;
            } else {
                max_part_id = local_part_id;
            }
        }
        /* get it */
        if (max_part_id == min_part_id) {
            hit = max_part_id;
        }
    }

    if (PointerIsValid(partSeq)) {
        *partSeq = hit;
    }

    if (hit >= 0) {
        result = rangePartMap->rangeElements[hit].partitionOid;
    }

    decre_partmap_refcount(partitionmap);
    return result;
}

Oid getListPartitionOid(PartitionMap *partMap, Const **partKeyValue, int partKeyCount, int32 *partSeq,
                        ListElementHashEntry **matchedEntry)
{
    Assert(PointerIsValid(partMap));
    Assert(PointerIsValid(partKeyValue));

    ListPartitionMap* listMap = (ListPartitionMap *)partMap;
    Oid result = InvalidOid;

    incre_partmap_refcount(partMap);

    PartEntryKey key;
    key.parentRelOid = listMap->base.relOid;
    key.partKey.values = partKeyValue;
    key.partKey.count = partKeyCount;
    bool found = false;
    PartElementHashEntry *entry = (PartElementHashEntry *)hash_search(listMap->ht, &key, HASH_FIND, &found);

    if (found) {
        /* found targe value from the hash bucket list */
        while (entry != NULL) {
            if (ListPartKeyCompare(&key.partKey, &entry->key.partKey) == 0) {
                break;
            }

            entry = entry->next;
        }

        /* found the target partition othewise set the value */
        if (entry != NULL) {
            *partSeq = entry->partSeq;
            result = entry->partRelOid;
        } else {
            *partSeq = listMap->defaultPartSeqNo;
            result = listMap->defaultPartRelOid;
        }
    } else {
        /* target partition is not found case check if we have default partition */
        *partSeq = listMap->defaultPartSeqNo;
        result = listMap->defaultPartRelOid;
    }

    if (matchedEntry != NULL) {
        *matchedEntry = entry;
    }
    decre_partmap_refcount(partMap);
    return result;
}

/* the 2nd parameter must be partition boundary */
void partitionKeyCompareForRouting(Const **partkey_value, Const **partkey_bound, uint32 partKeyColumnNum, int &compare)
{
    uint32 i = 0;
    Const *kv = NULL;
    Const *bv = NULL;
    for (; i < partKeyColumnNum; i++) {
        kv = *((partkey_value) + i);
        bv = *(partkey_bound + i);
        if (kv == NULL || bv == NULL) {
            if (kv == NULL && bv == NULL) {
                ereport(ERROR, (errcode(ERRCODE_DATATYPE_MISMATCH), errmsg("NULL can not be compared with NULL")));
            } else if (kv == NULL) {
                compare = -1;
            } else {
                compare = 1;
            }
            break;
        }
        if (constIsMaxValue(kv) || constIsMaxValue(bv)) {
            if (constIsMaxValue(kv) && constIsMaxValue(bv)) {
                compare = 0;
                continue;
            } else if (constIsMaxValue(kv)) {
                compare = 1;
            } else {
                compare = -1;
            }
            break;
        }
        if (kv->constisnull || bv->constisnull) {
            if (kv->constisnull && bv->constisnull) {
                ereport(ERROR, (errcode(ERRCODE_UNEXPECTED_NULL_VALUE),
                                errmsg("null value can not be compared with null value.")));
            } else if (kv->constisnull) {
                compare = CheckPluginNullsPolicy() ? -1 : 1;
            } else {
                compare = CheckPluginNullsPolicy() ? 1 : -1;
            }
            break;
        }
        constCompare(kv, bv, bv->constcollid, compare);
        if ((compare) != 0) {
            break;
        }
    }
}

Oid getHashPartitionOid(PartitionMap* partMap, Const** partKeyValue, int32* partSeq)
{
    HashPartitionMap* hashPartMap = NULL;
    Oid result = InvalidOid;
    int keyNums = 0;
    int hit = -1;
    bool hasNull = false;

    Assert(PointerIsValid(partMap));
    Assert(PointerIsValid(partKeyValue));

    incre_partmap_refcount(partMap);
    hashPartMap = (HashPartitionMap*)(partMap);

    keyNums = hashPartMap->base.partitionKey->dim1;

    int i = 0;
    uint32 hash_value = 0;
    while (i < keyNums) {
        if (partKeyValue[i]->constisnull) {
            if (DB_IS_CMPT(A_FORMAT)) {
                hasNull = true;
                break;
            }
            if (PointerIsValid(partSeq)) {
                *partSeq = hit;
            }
            decre_partmap_refcount(partMap);
            return result;
        }
        hash_value = hashValueCombination(hash_value, partKeyValue[i]->consttype, partKeyValue[i]->constvalue,
                                          false, LOCATOR_TYPE_HASH, partKeyValue[i]->constcollid);
        i++;
    }

    if (hasNull && DB_IS_CMPT(A_FORMAT)) {
        /* If null exists for hash partition, force route to first partition */
        hit = 0;
    } else {
        hit = hash_value % (uint32)(hashPartMap->hashElementsNum);
        hit = hashPartMap->hashElementsNum - hit - 1;
    }

    if (PointerIsValid(partSeq)) {
        *partSeq = hit;
    }

    result = hashPartMap->hashElements[hit].partitionOid;

    decre_partmap_refcount(partMap);
    return result;
}
