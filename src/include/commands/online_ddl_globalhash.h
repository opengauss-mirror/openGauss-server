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
 * -------------------------------------------------------------------------
 *
 * online_ddl_globalhash.h
 *
 * IDENTIFICATION
 *        src/include/commands/online_ddl_globalhash.h
 *
 * -------------------------------------------------------------------------
 */
#ifndef ONLINE_DDL_GLOBALHASH_H
#define ONLINE_DDL_GLOBALHASH_H

#include "postgres.h"

#include "commands/online_ddl_append.h"
#include "commands/online_ddl_util.h"
#include "nodes/relation.h"
#include "storage/lock/lock.h"
#include "utils/relcache.h"

const int ONLINE_DDL_GLOBAL_ID_INITIAL = 1;  // 1 ~ UINT64_MAX - 1

enum OnlineDDLStatus {
    ONLINE_DDL_STATUS_NONE = 0,
    ONLINE_DDL_START,
    ONLINE_DDL_STATUS_PREPARE,
    ONLINE_DDL_STATUS_REWRITE_CATALOG,
    ONLINE_DDL_STATUS_BASELINE_COPY,
    ONLINE_DDL_STATUS_CATCHUP,
    ONLINE_DDL_COMMITTING,
    ONLINE_DDL_END
};

struct PartitionAppendEntry {
    Oid partOid; /* hash key */
    ItemPointerData endCtid;
};

class OnlineDDLRelOperators : public BaseObject {
private:
    Oid relId;
    RelFileNode relfilenode;     /* relfilenode */
    OnlineDDLStatus status;      /* status of online ddl */
    OnlineDDLType onlineDDLType; /* online ddl type */

    /* ddl delta log table */
    TransactionId startXid;
    uint64 sessionId;
    StringInfo tempSchemaName; /* temp schema name for online ddl */

    StringInfo deltaRelname; /* delta log relation name */
    Relation deltaRelation;  /* delta log relation */
    Oid deltaRelid;          /* delta log relation relid */

    Oid deltaRelnamespace; /* delta log relation namespace */

    Relation ctidMapRelation; /* ctid map relation */

    /* baseline data copy */
    Snapshot baselineSnapshot;

    /* appender */
    OnlineDDLAppender* appender; /* appender */

    /* append mode info */
    bool appendMode; /* append mode */
    /* ctid when online ddl start */
    ItemPointerData endCtidInternal; /* end ctid for append mode */
    BlockNumber targetBlockNumber;   /* target block number for append mode */

    bool isForPartition; /* whether is for partitioned table */
    /* partition append mode info */
    HTAB* partitionAppendMap; /* Oid -> ItemPointerData */
    /* current partition oid in append mode */
    Oid currentPartitionOid;

    PartRelInfo partRelInfo;

    MemoryContext context; /* memory context for this object */
    TimestampTz startTime;

public:
    OnlineDDLRelOperators(MemoryContext context, Relation relation, bool appendMode, OnlineDDLType onlineDDLType);
    ~OnlineDDLRelOperators();
    bool recordTupleInsert(Relation relation, ItemPointer tid);
    bool recordTupleDelete(Relation relation, ItemPointer tid);
    bool recordTupleDelete(Relation relation, ItemPointer tid, Oid partOid);
    bool recordTupleEmpty();
    bool recordTupleMultiInsert(Relation relation, Tuple* tuples, int ntuples);
    bool recordTupleUpdate(Relation relation, ItemPointer oldTid, ItemPointer newTid);
    void openDeltaRelation(LOCKMODE lockmode);
    void closeDeltaRelation(LOCKMODE lockmode);
    void initCtidMapRelation();
    void closeCtidMapRelation(LOCKMODE lockmode);
    bool insertCtidMap(ItemPointer oldTid, Oid relId, ItemPointer newTid);

    /* append mode */
    bool enableTargetRelationAppendMode(ItemPointerData endCtid);
    bool enableTargetRelationAppendMode(Oid partOid, ItemPointerData endCtid);
    bool clearTargetRelationAppendMode();
    void createPartitionAppendMap();
    void destroyPartitionAppendMap();
    ItemPointerData getEndCtidForPartition(Oid partOid);

    /* catch up data */
    void OnlineDDLAppendIncrementalData(Relation oldRelation, Relation newRelation, AlteredTableInfo* alterTableInfo,
                                        OnlineDDLScenario scenario);
    void OnlineDDLAppendIncrementalData(Relation oldRelation, Relation newRelation, TransactionId OldestXmin,
                                        TransactionId FreezeXid, OnlineDDLScenario scenario);
    void OnlineDDLAppendIncrementalData(List* oldOidList, List* newOidList, AlteredTableInfo* alterTableInfo,
                                        OnlineDDLScenario scenario);
    void OnlineDDLAppendIncrementalData(List* oldPartRelList, List* newOidList, TransactionId oldestXmin,
                                        TransactionId freezeXid, OnlineDDLScenario scenario);
    void OnlineDDLAppendIncrementalData(List* oldOidList, Relation newRelation, AlteredTableInfo* alterTableInfo,
                                        OnlineDDLScenario scenario);

    Oid getRelId() const
    {
        return relId;
    }

    OnlineDDLType getOnlineDDLType() const
    {
        return onlineDDLType;
    }

    /* ddl delta log table */
    void setStartXid(TransactionId xid)
    {
        startXid = xid;
    }

    uint64 getSessionId()
    {
        return sessionId;
    }

    void setSessionId(uint64 id)
    {
        sessionId = id;
    }

    TransactionId getStartXid()
    {
        return startXid;
    }

    void setStatus(OnlineDDLStatus status)
    {
        this->status = status;
    }

    OnlineDDLStatus getStatus() const
    {
        return status;
    }

    void setStringInfoTempSchemaName(char* schemaName)
    {
        if (tempSchemaName == NULL) {
            MemoryContext oldContext = MemoryContextSwitchTo(context);
            tempSchemaName = makeStringInfo();
            MemoryContextSwitchTo(oldContext);
        }
        resetStringInfo(tempSchemaName);
        appendStringInfo(tempSchemaName, "%s", schemaName);
    }

    void setStringInfoTempSchemaName(StringInfo schemaName)
    {
        if (tempSchemaName == NULL) {
            MemoryContext oldContext = MemoryContextSwitchTo(context);
            tempSchemaName = makeStringInfo();
            MemoryContextSwitchTo(oldContext);
        }
        resetStringInfo(tempSchemaName);
        appendBinaryStringInfo(tempSchemaName, schemaName->data, schemaName->len);
    }

    StringInfo getStringInfoTempSchemaName()
    {
        return tempSchemaName;
    }

    StringInfo getStringInfoDeltaRelname()
    {
        return deltaRelname;
    }
    void setStringInfoDeltaRelname(char* relname)
    {
        if (deltaRelname == NULL) {
            MemoryContext oldContext = MemoryContextSwitchTo(context);
            deltaRelname = makeStringInfo();
            MemoryContextSwitchTo(oldContext);
        }
        resetStringInfo(deltaRelname);
        appendStringInfo(deltaRelname, "%s", relname);
    }

    Oid getDeltaRelid()
    {
        return deltaRelid;
    }

    void setDeltaRelid(Oid relid)
    {
        deltaRelid = relid;
    }

    bool getAppendMode() const
    {
        return this->appendMode;
    }

    ItemPointerData getEndCtidInternal()
    {
        return endCtidInternal;
    }

    BlockNumber getTargetBlockNumber()
    {
        return targetBlockNumber;
    }

    void setTargetBlockNumber(BlockNumber blockNumber)
    {
        targetBlockNumber = blockNumber;
    }

    Relation getDeltaRelation()
    {
        return deltaRelation;
    }

    Relation getCtidMapRelation()
    {
        return ctidMapRelation;
    }

    Snapshot getBaselineSnapshot()
    {
        return baselineSnapshot;
    }

    void setBaselineSnapshot(Snapshot snapshot)
    {
        baselineSnapshot = snapshot;
    }

    HTAB* getPartitionAppendMap()
    {
        return partitionAppendMap;
    }

    void setPartitionAppendMap(HTAB* map)
    {
        partitionAppendMap = map;
    }

    Oid getCurrentPartitionOid()
    {
        return currentPartitionOid;
    }

    void setCurrentPartitionOid(Oid partOid)
    {
        currentPartitionOid = partOid;
    }
    bool getIsForPartition()
    {
        return isForPartition;
    }
    void setIsForPartition(bool isForPart)
    {
        isForPartition = isForPart;
    }

    PartRelInfo getPartRelInfo()
    {
        return partRelInfo;
    }

    /* Used when vacuum/cluster single partition */
    void setPartRelInfo(Oid relId, Oid subParentId, Oid partOid, bool isSubPartition)
    {
        partRelInfo.relId = relId;
        partRelInfo.subParentId = subParentId;
        partRelInfo.partOid = partOid;
        partRelInfo.isSubPartition = isSubPartition;
    }

    TimestampTz getStartTime()
    {
        return startTime;
    }
};

/*
 * DDLGlobalHashEntry is a hash entry for ddl global hash table.
 */
struct DDLGlobalHashEntry {
    DDLGlobalHashKey hashKey; /* relfilenode */
    Oid relId;
    OnlineDDLRelOperators* operators; /* global info for online ddl */
};
inline DDLGlobalHashKey GetDDLGlobalHashKey(RelFileNode relfilenode, Oid relId)
{
    DDLGlobalHashKey hashKey;
    hashKey.spcNode = relfilenode.spcNode;
    hashKey.dbNode = relfilenode.dbNode;
    hashKey.relId = relId;
    return hashKey;
}

inline OnlineDDLRelOperators* RelationGetOnlineDDLOperators(Relation relation)
{
    return (OnlineDDLRelOperators*)(relation->rd_online_ddl_operators);
}

inline bool OnlineDDLIsVacuumOrClusterMode(OnlineDDLRelOperators* operators)
{
    return (operators->getOnlineDDLType() == ONLINE_DDL_VACUUM || operators->getOnlineDDLType() == ONLINE_DDL_CLUSTER);
}

inline bool OnlineDDLIsClusterNormalTable(OnlineDDLRelOperators* operators)
{
    return (operators->getOnlineDDLType() == ONLINE_DDL_CLUSTER && !operators->getIsForPartition());
}

inline bool OnlineDDLisClusterSinglePartition(OnlineDDLRelOperators* operators)
{
    return (operators->getOnlineDDLType() == ONLINE_DDL_CLUSTER && operators->getIsForPartition() &&
            operators->getCurrentPartitionOid() != InvalidOid);
}

inline bool OnlineDDLIsClusterAllPartition(OnlineDDLRelOperators* operators)
{
    return (operators->getOnlineDDLType() == ONLINE_DDL_CLUSTER && operators->getIsForPartition() &&
            operators->getCurrentPartitionOid() == InvalidOid);
}

extern void initDDLGlobalHash(MemoryContext memctx);
extern DDLGlobalHashEntry* onlineDDLInitHashEntry(Relation relation, bool appendMode, OnlineDDLType onlineDDLType);
extern void OnlineDDLRegisterGlobalHashEntry(DDLGlobalHashKey hashKey, OnlineDDLRelOperators* operators);
extern void OnlineDDLRegisterGlobalHashEntry(DDLGlobalHashEntry* entry);
extern bool CheckOnlineDDLStatusRunning(DDLGlobalHashKey hashKey, TransactionId xid);
extern bool OnlineDDLReleaseHashEntry(DDLGlobalHashKey hashKey, TransactionId xid);

extern DDLGlobalHashEntry* OnlineDDLGetHashEntry(DDLGlobalHashKey hashKey);

extern void OnlineDDLRelationSetup(Relation relation);
extern void OnlineDDLRelationSetup(Relation relation, Relation parentRelation, Partition partition);

#endif /* ONLINE_DDL_H */
