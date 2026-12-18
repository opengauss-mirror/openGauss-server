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
 * segstore.cpp
 *
 * IDENTIFICATION
 *     src/gausskernel/storage/smgr/segstore.cpp
 *
 *-------------------------------------------------------------------------
 */

#include "postgres.h"

#include "access/xloginsert.h"
#include "access/xlogproc.h"
#include "access/visibilitymap.h"
#include "catalog/pg_tablespace.h"
#include "catalog/storage_xlog.h"
#include "miscadmin.h"
#include "pgstat.h"
#include "portability/instr_time.h"
#include "postmaster/aiocompleter.h"
#include "storage/buf/buf_group_ref.h"
#include "storage/buf/bufmgr.h"
#include "storage/procarray.h"
#include "storage/smgr/segment.h"
#include "storage/smgr/smgr.h"
#include "storage/freespace.h"
#include "storage/lmgr.h"
#include "utils/resowner.h"
#include "vectorsonic/vsonichash.h"
#include "storage/procarray.h"
#include "ddes/dms/ss_transaction.h"
#include "ddes/dms/ss_dms_bufmgr.h"
#include "replication/ss_disaster_cluster.h"
#include "storage/cfs/cfs_md.h"
/*
 * This code manages relations that reside on segment-page storage. It implements functions used for smgr.cpp.
 *
 * Relation forks
 * ==============
 * In magnetic disk storage (md.c), each fork is an individual physical file, storing different metadata of the same
 * relation. The file name is comprised by relation's relfilenode and fork number. For example, the Free Space fork
 * of a relation with relfilenode 16384 has the file name 16384_fsm. Thus, one relation has one SMgrRelation object.
 * Different forks share the same relflienode (i.e., the same prefix of file name), and their file handlers are
 * stored in an array named md_fd.
 *
 * In segment-page storage, the relfilenode of a relation is its main fork's segment head block number. And each fork
 * has an individual segment, routed by its segment head block number. To support adding new forks in the future, we
 * store forks' segment head location in main fork's segment head (see definition of SegmentHead). To be compatible
 * with previous systems, one relation also has one SMgrRelation object in segment-page storage. Each fork's
 * segment head is cached in the array named "seg_space". When the first time a backend worker accessing a non-main
 * fork, it would find this fork's segment head number in the main fork's segment head, and store it in the
 * SMgrRelation, so that it can skip searching next time.
 *
 * SMgrRelation is cached in local hashtable to reduce frequent open/close costs. The hash key contains relfilenode.
 * Different backends have different SMgrRelation objects. In previous magnetic disk storage, it does not have to
 * synchronize among backends. Because given the same relfilenode + forknumber, they can have the same physical
 * file name. The file system will synchronize for them.
 *
 * But in segment-page storage, relfilenode is the block number of the main fork's segment head. Given a relfilenode +
 * forknumber (forknumber != MAIN_FORKNUM), we do not know this fork's location. We have to search it first, and
 * then store it in SMgrRelation.seg_desc. If the relationship between a main fork and a non-main fork changes,
 * the local SMgrRelation should be invalidated. See scenarios as below:
 *
 * Case 1:  Given a relation with main fork's segment head being X, FSM fork's segment head being Y. The bgwriter thread
 *          wants to flush one buffer, so generating a SMgrRelation 'reln':
 *              reln->smgr_rnode.relfilenode = X, and reln->seg_desc[FSM_FORKNUM].head_blocknum = Y.
 *
 *          Later, another backend thread, drops the relation, and then generates another relation with main fork's
 *          segment head being X (the dropped segment can be reused), FSM fork's segment head being Z. It is possible
 *          because we allocate different forks' segments independently. Now, the bgwriter wants to flush a new dirty
 *          buffer, it would use the existing SMgrRelation object 'reln' (bgwriter does not AcceptInvalidationMessages
 *          so SMgrRelation objects are never invalidated), and write the data to segment Y, which should be written
 *          to segment Z actually.
 *
 * Case 2:  Given a relation with main fork's segment head being X, FSM fork's segment head being Y. Another backend
 *          calls "space shrink" and moves the FSM fork to segment Z. But local SMgrRelation object still points to
 *          segment Y.
 *
 * Thus, we need an synchronization mechanism, to find whether the head_blocknum cached in SMgrRelation is consistent.
 * If not, it should invalidate current cache, and re-search from the main fork's segment head.
 *
 * The solution is that we add a global timeline. When a SMgrRelation is created, it records current timeline. When
 * we 'unlink' a fork's segment, we add the timeline by one. Each time before we using a segment head to do any read
 * or write, we check whether the timeline recorded in the current SMgrRelation object is equal to the global timeline.
 * Not equal means the risk of inconsistence, and we should update the SMgrRelation cache. The solution seem to be too
 * aggressive to invalidate all SMgrRelation objects. But 'unlink' is not frequent in real system.
 */

BlockNumber SegCfsLogicToPhysicMapping(SMgrRelation reln, ForkNumber forknum,
                                       BlockNumber logic_blkno, BlockNumber extent_start,
                                       uint32 offset);

void SegUpdatePca(SMgrRelation reln, ForkNumber forknum, BlockNumber blocknum, SegmentHead *seg_head);

static void seg_update_timeline()
{
    pg_atomic_add_fetch_u32(&g_instance.segment_cxt.segment_drop_timeline, 1);
    if (ENABLE_DMS && SS_PRIMARY_MODE) {
        SSUpdateSegDropTimeline(pg_atomic_read_u32(&g_instance.segment_cxt.segment_drop_timeline));
    }
}

static uint32 seg_get_drop_timeline()
{
    uint32 expected = 0;
    pg_atomic_compare_exchange_u32(&g_instance.segment_cxt.segment_drop_timeline, &expected, 0);
    return expected;
}

struct SegmentHeadLockPartitionTag {
    Oid spcNode;
    Oid dbNode;
    BlockNumber head;
};

void LockSegmentHeadPartition(Oid spcNode, Oid dbNode, BlockNumber head, LWLockMode mode)
{
    SegmentHeadLockPartitionTag tag = {.spcNode = spcNode, .dbNode = dbNode, head = head};
    uint32 hashcode = hashquickany(0xFFFFFFFF, (unsigned char *)&tag, sizeof(tag));
    LWLock *lock = SegmentHeadPartitionLock(hashcode);
    LWLockAcquire(lock, mode);
}

void UnlockSegmentHeadPartition(Oid spcNode, Oid dbNode, BlockNumber head)
{
    SegmentHeadLockPartitionTag tag = {.spcNode = spcNode, .dbNode = dbNode, head = head};
    uint32 hashcode = hashquickany(0xFFFFFFFF, (unsigned char *)&tag, sizeof(tag));
    LWLock *lock = SegmentHeadPartitionLock(hashcode);
    LWLockRelease(lock);
}

#define ReadSegmentBuffer(spc, blockno)                                                                                \
    ReadBufferFast((spc), EXTENT_GROUP_RNODE((spc), SEGMENT_HEAD_EXTENT_SIZE, 0), MAIN_FORKNUM, (blockno), RBM_NORMAL)

#define ReadLevel0Buffer(spc, blockno)                                                                                 \
    ReadBufferFast((spc), EXTENT_GROUP_RNODE((spc), LEVEL0_PAGE_EXTENT_SIZE, 0), MAIN_FORKNUM, (blockno), RBM_NORMAL)

#define ReadSegmentBuffer_RBM_ZERO(spc, blockno)                                                                       \
    ReadBufferFast((spc), EXTENT_GROUP_RNODE((spc), SEGMENT_HEAD_EXTENT_SIZE, 0), MAIN_FORKNUM, (blockno), RBM_ZERO)

#define ReadLevel0Buffer_RBM_ZERO(spc, blockno)                                                                        \
    ReadBufferFast((spc), EXTENT_GROUP_RNODE((spc), LEVEL0_PAGE_EXTENT_SIZE, 0), MAIN_FORKNUM, (blockno), RBM_ZERO)

/*
 * Only enable failover rollback for the analyzed normal segment head paths.
 * Level0 and maintenance paths keep their original error/retry behavior.
 */
static inline bool SSSegMetaPageReadCancelPending()
{
    return SSPageReadCancelPending(SS_PAGE_READ_CANCEL_SEG_META);
}

static inline bool SSNeedHandleInvalidSegMetaPageRead(Buffer buffer)
{
    return BufferIsInvalid(buffer) &&
        (SSSegMetaPageReadCancelPending() || SSNeedRetryPageReadInPrimaryRestart());
}

static inline bool SSEnableSegMetaPageReadCancel()
{
    bool old = t_thrd.dms_cxt.enable_page_read_cancel;
    if (SSPageReadCancelAllowed()) {
        t_thrd.dms_cxt.enable_page_read_cancel = true;
    }
    return old;
}

static inline void SSRestoreSegMetaPageReadCancel(bool old)
{
    t_thrd.dms_cxt.enable_page_read_cancel = old;
}

static void SSReportSegPageReadCancel(const char *funcName, const RelFileNode &rnode, ForkNumber forknum)
{
    SSPageReadCancelPoint cancelPoint = t_thrd.dms_cxt.page_read_cancel_point;
    SSClearPageReadCancel();
    ereport(ERROR,
        (errmodule(MOD_DMS),
            errmsg("[SS failover] backend thread exits during failover while reading segment metadata page, "
                "blocking point: %s",
                SSPageReadCancelPointName(cancelPoint)),
            errdetail("function: %s, rnode: <%u/%u/%u/%d>, forknum: %d", funcName,
                rnode.spcNode, rnode.dbNode, rnode.relNode, rnode.bucketNode, forknum)));
}

/*
 * Calculate extent id & offset according to logic page id
 * input: logic_id
 * output: extent_id, offset, extent_size
 */
inline static void SegLogicPageIdToExtentId(BlockNumber logic_id, uint32 *extent_id, uint32 *offset,
                                            ExtentSize *extent_size)
{
    if (logic_id < EXT_SIZE_8_TOTAL_PAGES) {
        *extent_size = EXT_SIZE_8;
        *extent_id = logic_id / EXT_SIZE_8;
        *offset = logic_id % EXT_SIZE_8;
    } else if (logic_id < EXT_SIZE_128_TOTAL_PAGES) {
        *extent_size = EXT_SIZE_128;
        logic_id -= EXT_SIZE_8_TOTAL_PAGES;
        *extent_id = EXT_SIZE_8_BOUNDARY + logic_id / EXT_SIZE_128;
        *offset = logic_id % EXT_SIZE_128;
    } else if (logic_id < EXT_SIZE_1024_TOTAL_PAGES) {
        *extent_size = EXT_SIZE_1024;
        logic_id -= EXT_SIZE_128_TOTAL_PAGES;
        *extent_id = EXT_SIZE_128_BOUNDARY + logic_id / EXT_SIZE_1024;
        *offset = logic_id % EXT_SIZE_1024;
    } else {
        *extent_size = EXT_SIZE_8192;
        logic_id -= EXT_SIZE_1024_TOTAL_PAGES;
        *extent_id = EXT_SIZE_1024_BOUNDARY + logic_id / EXT_SIZE_8192;
        *offset = logic_id % EXT_SIZE_8192;
    }
}
/** get segment id and offset by logic block id, this interface should be called in compress segment
storage only.
 @param[in]     logic_id      The logic block id in relation.
 @param[in/out] extent_id     Segement extent id which this block belongs to.
 @param[in/out] offset        Offset in this segment extent.
 @param[in/out] extent_size   Extent size of this segment extent. */
inline static void SegGetExtentIdByLogicBlknoInCfs(BlockNumber logic_blkno, uint32 *extent_id,
                                                   uint32 *offset, ExtentSize *extent_size)
{
    if (logic_blkno < CFS_EXT_SIZE_8_TOTAL_PAGES) {
        *extent_size = EXT_SIZE_8;
        *extent_id = logic_blkno / EXT_SIZE_8;
        *offset = logic_blkno % EXT_SIZE_8;
    } else if (logic_blkno < CFS_EXT_SIZE_128_TOTAL_PAGES) {
        *extent_size = EXT_SIZE_128;
        logic_blkno -= CFS_EXT_SIZE_8_TOTAL_PAGES;
        *extent_id = EXT_SIZE_8_BOUNDARY + logic_blkno / CFS_EXT_SIZE_128;
        *offset = logic_blkno % CFS_EXT_SIZE_128;
    } else if (logic_blkno < CFS_EXT_SIZE_1024_TOTAL_PAGES) {
        *extent_size = EXT_SIZE_1024;
        logic_blkno -= CFS_EXT_SIZE_128_TOTAL_PAGES;
        *extent_id = EXT_SIZE_128_BOUNDARY + logic_blkno / CFS_EXT_SIZE_1024;
        *offset = logic_blkno % CFS_EXT_SIZE_1024;
    } else {
        *extent_size = EXT_SIZE_8192;
        logic_blkno -= CFS_EXT_SIZE_1024_TOTAL_PAGES;
        *extent_id = EXT_SIZE_1024_BOUNDARY + logic_blkno / CFS_EXT_SIZE_8192;
        *offset = logic_blkno % CFS_EXT_SIZE_8192;
    }
    return;
}

/** convert physical block number to logic block number.
 @param[in]     physical_blkno     physical block number.
 @return  the logic block number. */
BlockNumber SegPhysicalToLogicBlkno(BlockNumber physical_blkno)
{
    BlockNumber logic_blkno = InvalidBlockNumber;
    BlockNumber offset_in_cfs_extent = InvalidBlockNumber;
    uint32 extent_no = 0;
    if (physical_blkno < CFS_EXT_SIZE_8_TOTAL_PAGES) {
        logic_blkno = physical_blkno;
    } else {
        physical_blkno -= CFS_EXT_SIZE_8_TOTAL_PAGES;
        extent_no = physical_blkno / CFS_EXTENT_SIZE;
        offset_in_cfs_extent = physical_blkno % CFS_EXTENT_SIZE;
        logic_blkno =
            CFS_EXT_SIZE_8_TOTAL_PAGES + extent_no * CFS_LOGIC_BLOCKS_PER_EXTENT +
            offset_in_cfs_extent;
    }
    Assert(logic_blkno != InvalidBlockNumber);
    return logic_blkno;
}

RelFileNode EXTENT_GROUP_RNODE(SegSpace *spc, ExtentSize extentSize, uint2 opt)
{
    return {.spcNode = spc->spcNode,
            .dbNode = spc->dbNode,
            .relNode = EXTENT_SIZE_TO_TYPE(extentSize),
            .bucketNode = SegmentBktId,
            .opt = opt
    };
}

void seg_head_update_xlog(Buffer head_buffer, SegmentHead *seg_head, int level0_slot,
                          int level1_slot)
{
    XLogDataUpdateSegmentHead xlog_data;
    errno_t rc = memset_s(&xlog_data, sizeof(xlog_data), 0, sizeof(xlog_data));
    securec_check(rc, "\0", "\0");

    xlog_data.level0_slot = level0_slot;
    xlog_data.level1_slot = level1_slot;
    if (level0_slot >= 0) {
        xlog_data.level0_value = seg_head->level0_slots[level0_slot];
    } else {
        xlog_data.level0_value = InvalidBlockNumber;
    }

    if (level1_slot >= 0) {
        xlog_data.level1_value = seg_head->level1_slots[level1_slot];
    } else {
        xlog_data.level1_value = InvalidBlockNumber;
    }

    // just copy nblocks, total_blocks and nextents
    xlog_data.nblocks = seg_head->nblocks;
    xlog_data.total_blocks = seg_head->total_blocks;
    xlog_data.nextents = seg_head->nextents;

    // We do not want XLogAtomicOp release or unlock buffer for us.
    XLogAtomicOpRegisterBuffer(head_buffer, REGBUF_KEEP_DATA, SPCXLOG_UPDATE_SEGHEAD, XLOG_COMMIT_KEEP_BUFFER_STATE);
    XLogAtomicOpRegisterBufData((char *)&xlog_data, sizeof(xlog_data));
}

void seg_init_new_level0_page(SegSpace *spc, uint32_t new_extent_id, Buffer seg_head_buffer,
                              BlockNumber new_level0_page, BlockNumber first_extent)
{
    SegmentHead *seg_head = (SegmentHead *)PageGetContents(BufferGetPage(seg_head_buffer));

    Buffer new_level0_buffer = ReadLevel0Buffer_RBM_ZERO(spc, new_level0_page);
    LockBuffer(new_level0_buffer, BUFFER_LOCK_EXCLUSIVE);
    Page level0_page = BufferGetPage(new_level0_buffer);

    SegPageInit(level0_page, BLCKSZ);
    PageHeader header = (PageHeader)level0_page;
    header->pd_lower += sizeof(BMTLevel0Page);

    BMTLevel0Page *bmt_level0_page = (BMTLevel0Page *)PageGetContents(level0_page);
    bmt_level0_page->slots[0] = first_extent;
    bmt_level0_page->magic = BMTLEVEL0_MAGIC;

    uint32 level1_slot = ExtentIdToLevel1Slot(new_extent_id);
    seg_head->level1_slots[level1_slot] = new_level0_page;

    // XLog issue
    {
        // new level0 page, we do not use level0 page buffer anymore, release it.
        XLogAtomicOpRegisterBuffer(new_level0_buffer, REGBUF_WILL_INIT | REGBUF_KEEP_DATA, SPCXLOG_NEW_LEVEL0_PAGE,
                                   XLOG_COMMIT_UNLOCK_RELEASE_BUFFER);
        XLogAtomicOpRegisterBufData((char *)&first_extent, sizeof(BlockNumber));

        // segment head, only modify level1_slot.
        seg_head_update_xlog(seg_head_buffer, seg_head, -1, level1_slot);
    }
}

void seg_record_new_extent_on_level0_page(SegSpace *spc, Buffer seg_head_buffer, uint32 new_extent_id,
                                          BlockNumber new_extent_first_pageno)
{
    SegmentHead *seg_head = (SegmentHead *)PageGetContents(BufferGetPage(seg_head_buffer));

    uint32 level1_slot = ExtentIdToLevel1Slot(new_extent_id);
    BlockNumber level0_pageno = seg_head->level1_slots[level1_slot];
    uint32 level0_offset = ExtentIdToLevel0PageOffset(new_extent_id);

    Buffer level0_buffer = ReadLevel0Buffer(spc, level0_pageno);
    BMTLevel0Page *bmt_level0_page = (BMTLevel0Page *)PageGetContents(BufferGetPage(level0_buffer));
    LockBuffer(level0_buffer, BUFFER_LOCK_EXCLUSIVE);

    bmt_level0_page->slots[level0_offset] = new_extent_first_pageno;

    // XLogIssue
    {
        // level0 page, we do not use level0 page buffer anymore, release it.
        XLogDataSetLevel0Page xlog_data;
        xlog_data.slot = level0_offset;
        xlog_data.extent = new_extent_first_pageno;
        XLogAtomicOpRegisterBuffer(level0_buffer, REGBUF_KEEP_DATA, SPCXLOG_LEVEL0_PAGE_ADD_EXTENT,
                                   XLOG_COMMIT_UNLOCK_RELEASE_BUFFER);
        XLogAtomicOpRegisterBufData((char *)&xlog_data, sizeof(XLogDataSetLevel0Page));
    }
}

/* internal function */

/*
 * Add one extent for a given segment.
 *
 * This function is an atomic operation, i.e., extent allocation and segment head metadata update are orgainized
 * into one xlog. Thus, extents won't be leaked even if crash happens during the function execution.
 *
 * Note: segment head buffer is locked before invoking the function, and is unlocked before return.
 */
void seg_extend_segment(SegSpace *spc, ForkNumber forknum, Buffer seg_head_buffer, BlockNumber seg_head_blocknum)
{
    SegmentHead *seg_head = (SegmentHead *)PageGetContents(BufferGetPage(seg_head_buffer));
    uint32 extent_size = ExtentSizeByCount(seg_head->nextents);

    ExtentInversePointer iptr = {.flag = SPC_INVRSPTR_ASSEMBLE_FLAG(DATA_EXTENT, seg_head->nextents),
                                 .owner = seg_head_blocknum};

    XLogAtomicOpStart();
    BlockNumber new_extent = spc_alloc_extent(spc, extent_size, forknum, InvalidBlockNumber, iptr);

    START_CRIT_SECTION();

    uint32 new_extent_id = seg_head->nextents;
    seg_head->nextents++;
    seg_head->total_blocks += extent_size;

    if (new_extent_id < BMT_HEADER_LEVEL0_SLOTS) {
        seg_head->level0_slots[new_extent_id] = new_extent;

        // XLog issue, only update segment head, level0 slot is modified.
        seg_head_update_xlog(seg_head_buffer, seg_head, new_extent_id, -1);
    } else {
        if (RequireNewLevel0Page(new_extent_id)) {
            BlockNumber level0_page =
                spc_alloc_extent(spc, SEGMENT_HEAD_EXTENT_SIZE, MAIN_FORKNUM, InvalidBlockNumber, iptr);
            seg_init_new_level0_page(spc, new_extent_id, seg_head_buffer, level0_page, new_extent);
        } else {
            seg_record_new_extent_on_level0_page(spc, seg_head_buffer, new_extent_id, new_extent);
            /* segment head, does not modify any level0 or level1 slot; only modify "nextents" and "total_blocks" */
            seg_head_update_xlog(seg_head_buffer, seg_head, -1, -1);
        }
    }
    SEGMENTTEST(SEG_STORE_EXTEND_EXTENT, (errmsg("SEG_STORE_EXTEND_EXTENT %s: segment extend an extent!\n",
        g_instance.attr.attr_common.PGXCNodeName)));
    XLogAtomicOpCommit();

    END_CRIT_SECTION();
}

BlockNumber seg_extent_location(SegSpace *spc, SegmentHead *seg_head, int extent_id)
{
    if (extent_id < BMT_HEADER_LEVEL0_SLOTS) {
        return seg_head->level0_slots[extent_id];
    } else {
        BlockNumber level0_page_id = ExtentIdToLevel0PageNumber(seg_head, extent_id);
        Buffer buffer = ReadLevel0Buffer(spc, level0_page_id);
        LockBuffer(buffer, BUFFER_LOCK_SHARE);
        BMTLevel0Page *level0_page = (BMTLevel0Page *)PageGetContents(BufferGetPage(buffer));

        extent_id -= BMT_HEADER_LEVEL0_SLOTS;
        BlockNumber start = level0_page->slots[extent_id % BMT_LEVEL0_SLOTS];

        SegUnlockReleaseBuffer(buffer);

        return start;
    }
}

SegPageLocation seg_logic_to_physic_mapping(SMgrRelation reln, SegmentHead *seg_head,
                                            ForkNumber forknum, BlockNumber logic_id)
{
    uint32 extent_id;
    uint32 offset;
    ExtentSize extent_size;
    BlockNumber blocknum;

    /* Recovery thread should use physical location to read data directly. */
    if (SS_DISASTER_MAIN_STANDBY_NODE) {
        ereport(DEBUG1, (errmsg("can segment address translation when role is SS_DISASTER_MAIN_STANDBY_NODE")));
    }

    /* only pages belong to extent_size larger than EXT_SIZE_8 will be compressed.  */
    if (IS_COMPRESSED_MAINFORK(reln, forknum) && logic_id >= CFS_EXT_SIZE_8_TOTAL_PAGES) {
        SegGetExtentIdByLogicBlknoInCfs(logic_id, &extent_id, &offset, &extent_size);
    } else {
        SegLogicPageIdToExtentId(logic_id, &extent_id, &offset, &extent_size);
    }

    BlockNumber extent_start = seg_extent_location(reln->seg_space, seg_head, extent_id);
    blocknum = SegCfsLogicToPhysicMapping(reln, forknum, logic_id, extent_start, offset);
    ereport(DEBUG2, (errmsg("[sgement compress]Convert logic id to physical blocknum, "
                            "logic_id: %d, physical_id:%d", logic_id, blocknum)));
    return {
        .extent_size = extent_size,
        .extent_id = extent_id,
        .blocknum = blocknum,
    };
}

/*
 * Segment Head Basic Function
 *
 * seg_alloc_segment:
 *      allocate an extent and use its first block as the segment head.
 * open_segment:
 *      open a segment means setting some values in the SMgrRelationData so that we can use next time.
 *      Currently, we only record the block number of the segment head.
 * read_head_buffer:
 *      load the segment head into buffer
 */
static Buffer read_head_buffer(SMgrRelation reln, ForkNumber forknum, bool create);
static bool open_segment(SMgrRelation reln, ForkNumber forknum, bool create);

/* Normal Table Segment Head API */
static BlockNumber normal_alloc_segment(Oid tablespace_id, Oid database_id, BlockNumber preassigned_block,
                                        ExtentInversePointer iptr, bool is_heap_seg_head=false);

void eg_init_segment_head_buffer_content(Buffer seg_head_buffer, BlockNumber seg_head_blocknum, XLogRecPtr lsn)
{
    SegPageInit(BufferGetPage(seg_head_buffer), BLCKSZ);

    SegmentHead *seg_head = (SegmentHead *)PageGetContents(BufferGetPage(seg_head_buffer));
    seg_head->magic = SEGMENT_HEAD_MAGIC;
    seg_head->lsn = lsn;
    seg_head->nextents = 0;
    seg_head->nblocks = 0;
    seg_head->total_blocks = 0;
    seg_head->bucketid = InvalidBktId;
    seg_head->nslots = BMT_TOTAL_SLOTS;
    seg_head->level0_slots[0] = seg_head_blocknum;

    /* set segment head of other forks as invalid; they will be created later if users require. */
    for (int i = MAIN_FORKNUM + 1; i <= SEGMENT_MAX_FORKNUM; i++) {
        seg_head->fork_head[i] = InvalidBlockNumber;
    }
    seg_head->fork_head[MAIN_FORKNUM] = seg_head_blocknum;
    ((PageHeader)BufferGetPage(seg_head_buffer))->pd_lower += sizeof(SegmentHead);
}

void eg_init_segment_head(SegSpace *spc, BlockNumber seg_head_blocknum, bool is_heap_seg_head)
{
    /* load the segment head into buffer and initialize it */
    Buffer buffer = ReadBufferFast(spc, EXTENT_GROUP_RNODE(spc, SEGMENT_HEAD_EXTENT_SIZE, 0), MAIN_FORKNUM,
                                   seg_head_blocknum, RBM_ZERO_AND_LOCK);
    XLogRecPtr lsn = GetXLogInsertRecPtr();
    eg_init_segment_head_buffer_content(buffer, seg_head_blocknum, lsn);

    XLogAtomicOpRegisterBuffer(buffer, REGBUF_WILL_INIT, SPCXLOG_INIT_SEGHEAD, XLOG_COMMIT_UNLOCK_RELEASE_BUFFER);
    XLogAtomicOpRegisterBufData((char *)&lsn, sizeof(XLogRecPtr));

    /* As sizeof(bool) is undefined, we translate it to an unsigned char variable. */
    unsigned char is_heap_head_v = is_heap_seg_head ? 1 : 0;
    XLogAtomicOpRegisterBufData((char *)&is_heap_head_v, sizeof(is_heap_head_v));
}

/*
 * Allocate a segment and return the block number of the segment head.
 *
 * We use spcNode and dbNode to find the segment space, thus must make sure that these two variables are set
 * correctly before invoking this function. Other variables are ignored.
 * Segment head will be initialized, and related buffer will be released before this function returns.
 *
 * normal_alloc_segment is not an atomic operation itself, it may be one step of an atomic operation.
 * For example, creating a non-main fork segment, needs to (1) allocate a normal segment, and then (2) link
 * it to the main-fork head.
 */
static BlockNumber normal_alloc_segment(Oid tablespace_id, Oid database_id, BlockNumber preassigned_block,
                                        ExtentInversePointer iptr, bool is_heap_seg_head)
{
    /* Open the segment space, and allocate a 8-block extent*/
    SegSpace *spc = spc_open(tablespace_id, database_id, true);
    SegmentCheck(spc);

    BlockNumber seg_head_blocknum =
        spc_alloc_extent(spc, SEGMENT_HEAD_EXTENT_SIZE, MAIN_FORKNUM, preassigned_block, iptr);
    eg_init_segment_head(spc, seg_head_blocknum, is_heap_seg_head);

    return seg_head_blocknum;
}

static bool normal_open_segment(SMgrRelation reln, int forknum, bool create)
{
    BlockNumber fork_head_blocknum = InvalidBlockNumber;
    Buffer main_buffer;
    SegmentHead *main_head;
    bool old = false;

    if (forknum == MAIN_FORKNUM) {
        /* For the main fork, the variable relfilenode is the segment head block number */
        fork_head_blocknum = reln->smgr_rnode.node.relNode;
        goto CREATE_DESC;
    }

    /* Ensure the main fork is opened */
    open_segment(reln, MAIN_FORKNUM, false);
    if (ENABLE_DMS) {
        old = SSEnableSegMetaPageReadCancel();
    }
    main_buffer = ReadSegmentBuffer(reln->seg_space, reln->seg_desc[MAIN_FORKNUM]->head_blocknum);
    if (ENABLE_DMS) {
        SSRestoreSegMetaPageReadCancel(old);
    }
    if (BufferIsInvalid(main_buffer)) {
        /* Main-fork head read failed; return false so the caller rolls back its own state. */
        if (SSSegMetaPageReadCancelPending()) {
            return false;
        }
        SegmentCheck(BufferIsValid(main_buffer));
    }
    main_head = (SegmentHead *)PageGetContents(BufferGetBlock(main_buffer));
    if (unlikely(!IsNormalSegmentHead(main_head))) {
        ereport(PANIC, (errmodule(MOD_SEGMENT_PAGE), errmsg("Segment head magic value 0x%lx is invalid,"
            "head lsn 0x%lx(maybe wrong). Rnode [%u, %u, %u, %d], head blocknum %u.",
            main_head->magic, main_head->lsn, reln->smgr_rnode.node.spcNode, reln->smgr_rnode.node.dbNode,
            reln->smgr_rnode.node.relNode, reln->smgr_rnode.node.bucketNode,
            reln->seg_desc[MAIN_FORKNUM]->head_blocknum)));
    }

    if (ENABLE_DMS) {
        old = SSEnableSegMetaPageReadCancel();
        LockBuffer(main_buffer, BUFFER_LOCK_SHARE);
        SSRestoreSegMetaPageReadCancel(old);
        if (SSSegMetaPageReadCancelPending()) {
            /* Main-fork head lock failed; release this head buffer and return to open_segment. */
            SegReleaseBuffer(main_buffer);
            return false;
        }
    }
    /*
     * For non-main fork, the segment head is stored in the main fork segment head.
     * The block number being invalid means that the segment has not been created yet.
     */
    fork_head_blocknum = main_head->fork_head[forknum];

    if (fork_head_blocknum == InvalidBlockNumber) {
        if (create) {
            if (ENABLE_DMS) {
                LockBuffer(main_buffer, BUFFER_LOCK_UNLOCK);
            }
            LockBuffer(main_buffer, BUFFER_LOCK_EXCLUSIVE);

            /*
             * Someone else may allocate a segment head for this fork before we get the exclusive lock.
             * Thus we must check it again.
             */
            fork_head_blocknum = main_head->fork_head[forknum];
            if (fork_head_blocknum == InvalidBlockNumber) {
                /*
                 * An atomic operation: segment allocation and linking the head to main segment
                 */
                ExtentInversePointer iptr = {.flag = SPC_INVRSPTR_ASSEMBLE_FLAG(FORK_HEAD, forknum),
                                             .owner = reln->smgr_rnode.node.relNode};
                XLogAtomicOpStart();
                BlockNumber new_head_blocknum = normal_alloc_segment(
                    reln->smgr_rnode.node.spcNode, reln->smgr_rnode.node.dbNode, InvalidBlockNumber, iptr);

                XLogAtomicOpRegisterBuffer(main_buffer, REGBUF_KEEP_DATA, SPCXLOG_SEGHEAD_ADD_FORK_SEGMENT,
                                           XLOG_COMMIT_KEEP_BUFFER_STATE);
                XLogAtomicOpRegisterBufData((char *)&forknum, sizeof(int));
                XLogAtomicOpRegisterBufData((char *)&new_head_blocknum, sizeof(BlockNumber));

                main_head->fork_head[forknum] = new_head_blocknum;
                fork_head_blocknum = new_head_blocknum;

                XLogAtomicOpCommit();
                SEGMENTTEST(FREE_EXTENT_ADD_FSM_FORK, (errmsg("FREE_EXTENT_ADD_FSM_FORK %s: add fsm fork, free extent success!\n",
                    g_instance.attr.attr_common.PGXCNodeName)));

                ereport(DEBUG5,
                        (errmodule(MOD_SEGMENT_PAGE), errmsg("Add fork %d for segment %u, fork head is %u", forknum,
                                                             reln->smgr_rnode.node.relNode, fork_head_blocknum)));
            }
            SegUnlockReleaseBuffer(main_buffer);
        } else {
            if (ENABLE_DMS) {
                LockBuffer(main_buffer, BUFFER_LOCK_UNLOCK);
            }
            SegReleaseBuffer(main_buffer);
            return false;
        }
    } else {
        if (ENABLE_DMS) {
            LockBuffer(main_buffer, BUFFER_LOCK_UNLOCK);
        }
        SegReleaseBuffer(main_buffer);
    }

CREATE_DESC:
    /*
     * Initialize the segment descriptor in SMgrRelationData.
     */
    SegmentDesc *fork_desc =
        (SegmentDesc *)MemoryContextAlloc(LocalSmgrStorageMemoryCxt(false), sizeof(SegmentDesc));
    fork_desc->head_blocknum = fork_head_blocknum;
    fork_desc->timeline = seg_get_drop_timeline();
    SegmentCheck(fork_head_blocknum >= DF_MAP_GROUP_SIZE);
    reln->seg_desc[forknum] = fork_desc;

    return true;
}

static void free_last_extent_slot(SegSpace* spc, Buffer head_buffer, SegmentHead* head, uint32 last_ext_id)
{
    if (RequireNewLevel0Page(last_ext_id)) {
        // free last level0page, the level0 page belongs to the MAIN_FORK.
        uint32 level1_slot = ExtentIdToLevel1Slot(last_ext_id);
        BlockNumber extent = head->level1_slots[level1_slot];
        spc_free_extent(spc, SEGMENT_HEAD_EXTENT_SIZE, MAIN_FORKNUM, extent);
        head->level1_slots[level1_slot] = InvalidBlockNumber;

        seg_head_update_xlog(head_buffer, head, -1, level1_slot);
    } else {
        /* modify level0_slot value and updates nextents and total_blocks */
        head->level0_slots[last_ext_id] = InvalidBlockNumber;
        seg_head_update_xlog(head_buffer, head, last_ext_id, -1);
    }
}

/*
 * This function is the smallest atomic unit during remove a segment.
 * It frees the last extent in the segment, and sets meta data in the segment head.
 * All these steps are packed in one XLog.
 *
 * head_buffer is locked outside the function.
 */
static void free_last_extent(SegSpace *spc, ForkNumber forknum, Buffer head_buffer)
{
    SegmentHead *head = (SegmentHead *)(PageGetContents(BufferGetPage(head_buffer)));
    SegmentCheck(head->nextents > 0);

    /*
     * We do not care content on Level0 Page. Because once we update "nextents" in
     * SegmentHead, these extents managed by the level0 page are safely freed.
     */
    int last_ext_id = head->nextents - 1;
    BlockNumber ext_blk = seg_extent_location(spc, head, last_ext_id);
    ExtentSize ext_size = ExtentSizeByCount(last_ext_id);
    BlockNumber logic_start = ExtentIdToLogicBlockNum(last_ext_id);

    XLogAtomicOpStart();
    spc_free_extent(spc, ext_size, forknum, ext_blk);

    /* We modify the content in the buffer at first, so do not allow any ERROR happens until end */
    START_CRIT_SECTION();
    head->nextents--;
    head->total_blocks -= ext_size;
    head->nblocks = logic_start;

    ereport(DEBUG1, (errmodule(MOD_SEGMENT_PAGE), errmsg("[FREE_EXTENT] free extent %u <%u/%u>, extent size %u, "
                                                         "SegmentHead info: nblocks %u, total_blocks %u, nextents %u",
                                                         last_ext_id, spc->spcNode, spc->dbNode, ext_size,
                                                         head->nblocks, head->total_blocks, head->nextents)));

    free_last_extent_slot(spc, head_buffer, head, last_ext_id);

    END_CRIT_SECTION();

    SEGMENTTEST(FREE_EXTENT_DROP_EXTENTS, (errmsg("FREE_EXTENT_DROP_EXTENTS %s: "
        "drop some extents,remain extents can drop !\n", g_instance.attr.attr_common.PGXCNodeName)));
    XLogAtomicOpCommit();

     /* If all extents is freed, flush segment header to disk */
    if (head->total_blocks == 0) {
        SegmentCheck(head->nextents == 0);
        FlushOneSegmentBuffer(head_buffer);
    }
}

static void free_segment_extents(SegSpace *spc, ForkNumber forknum, Buffer head_buffer)
{
    SegmentHead *head = (SegmentHead *)(PageGetContents(BufferGetPage(head_buffer)));
    while (head->nextents > 0) {
        free_last_extent(spc, forknum, head_buffer);
    }
}

/*
 * Free a non-main fork one extent at a time so recovery can resume from its
 * segment head. Free the head and clear the main fork's fork_head entry in
 * one atomic WAL operation. The caller holds exclusive locks on both buffers.
 */
static void free_one_segment(SegSpace *spc, ForkNumber forknum, Buffer segment_buffer, BlockNumber head_blocknum,
                             Buffer owner_buffer, off_t offset)
{
    /* Free all extents in the segment except the segment head block*/
    free_segment_extents(spc, forknum, segment_buffer);

    /* Free the segment head block, and set owner's pointer as InvalidBlockNumber */
    XLogAtomicOpStart();
    spc_free_extent(spc, SEGMENT_HEAD_EXTENT_SIZE, MAIN_FORKNUM, head_blocknum);

    /* Remove it from the owner buffer */
    BlockNumber *owner_pointer = (BlockNumber *)((char *)PageGetContents(BufferGetPage(owner_buffer)) + offset);
    *owner_pointer = InvalidBlockNumber;

    /* Owner buffer is unlocked and unpinned by caller */
    XLogAtomicOpRegisterBuffer(owner_buffer, REGBUF_KEEP_DATA, SPCXLOG_UNLINK_SEGHEAD_PTR,
                               XLOG_COMMIT_KEEP_BUFFER_STATE);
    XLogAtomicOpRegisterBufData((char *)&offset, sizeof(offset));
    XLogAtomicOpCommit();
}

static void normal_unlink_segment(SegSpace *spc, const RelFileNode &rnode, Buffer main_head_buffer)
{
    SegmentHead *main_head = (SegmentHead *)PageGetContents(BufferGetBlock(main_head_buffer));
    SegmentCheck(IsNormalSegmentHead(main_head));

    LockBuffer(main_head_buffer, BUFFER_LOCK_EXCLUSIVE);

    /* we must recycle main fork in the end */
    for (int i = SEGMENT_MAX_FORKNUM; i > MAIN_FORKNUM; i--) {
        BlockNumber fork_head = main_head->fork_head[i];
        if (BlockNumberIsValid(fork_head)) {
            Buffer buffer = ReadSegmentBuffer(spc, fork_head);
            LockBuffer(buffer, BUFFER_LOCK_EXCLUSIVE);

            off_t offset = offsetof(SegmentHead, fork_head) + sizeof(BlockNumber) * i;

            free_one_segment(spc, i, buffer, fork_head, main_head_buffer, offset);
            SegUnlockReleaseBuffer(buffer);
        }
    }

    /* free extents under main fork */
    free_segment_extents(spc, MAIN_FORKNUM, main_head_buffer);

    XLogAtomicOpStart();
    spc_free_extent(spc, SEGMENT_HEAD_EXTENT_SIZE, MAIN_FORKNUM, rnode.relNode);
    XLogAtomicOpCommit();

    LockBuffer(main_head_buffer, BUFFER_LOCK_UNLOCK);
}

SegPageLocation seg_get_physical_location(RelFileNode rnode, ForkNumber forknum, BlockNumber blocknum,
                                          bool check_standby)
{
    SMgrRelation reln;

    if (check_standby && RecoveryInProgress()) {
        ereport(PANIC, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE), errmsg("recovery is in progress"),
                        errhint("cannot get segment address translation during recovery")));
    }

    reln = smgropen(rnode, InvalidBackendId);
    Buffer buffer = read_head_buffer(reln, forknum, false);
    if (BufferIsInvalid(buffer) && SSSegMetaPageReadCancelPending()) {
        /* Head read failed at this stack bottom; no head buffer is held, so report ERROR here. */
        SSReportSegPageReadCancel("seg_get_physical_location", rnode, forknum);
    }
    SegmentCheck(BufferIsValid(buffer));
    volatile BufferDesc *buf = GetBufferDescriptor(buffer - 1);
    bool locked = LWLockHeldByMe(buf->content_lock);
    if (!(ENABLE_DMS && locked)) {
        bool old = SSEnableSegMetaPageReadCancel();
        LockBuffer(buffer, BUFFER_LOCK_SHARE);
        SSRestoreSegMetaPageReadCancel(old);
        if (SSSegMetaPageReadCancelPending()) {
            /* Head lock failed; release the head buffer before reporting at this stack bottom. */
            SegReleaseBuffer(buffer);
            SSReportSegPageReadCancel("seg_get_physical_location", rnode, forknum);
        }
    }
    SegmentHead *head = (SegmentHead *)PageGetContents(BufferGetBlock(buffer));

    SegPageLocation loc = seg_logic_to_physic_mapping(reln, head, forknum, blocknum);
    if (!(ENABLE_DMS && locked)) {
        LockBuffer(buffer, BUFFER_LOCK_UNLOCK);
    }

    SegReleaseBuffer(buffer);
    return loc;
}

/* Allocate a segment in one atomic WAL operation. */
BlockNumber seg_alloc_segment(Oid tablespace_id, Oid database_id, BlockNumber preassigned_block)
{
    BlockNumber result;
    LockTableSpace(tablespace_id, database_id, ShareLock);
    (void)GetCurrentTransactionId();
    ExtentInversePointer iptr = {.flag = SPC_INVRSPTR_ASSEMBLE_FLAG(SEGMENT_HEAD, 0), .owner = InvalidBlockNumber};
    XLogAtomicOpStart();
    result = normal_alloc_segment(tablespace_id, database_id, preassigned_block, iptr, true);
    SEGMENTTEST(FREE_EXTENT_CREATE_SEGMENT_UNCOMMIT, (errmsg("FREE_EXTENT_CREATE_SEGMENT_UNCOMMIT %s: alloc segment success, "
        "transation uncommit can drop segment!\n", g_instance.attr.attr_common.PGXCNodeName)));
    XLogAtomicOpCommit();
    UnlockTableSpace(tablespace_id, database_id, ShareLock);
    return result;
}

/*
 * Open a segment for the given forknum
 *
 * args:
 *  - create: whether create a new segment if it does not exist.
 *
 * If the segment exists or it is created successfully, return true; otherwise return false.
 */
static bool open_segment(SMgrRelation reln, ForkNumber forknum, bool create)
{
    if (!IsNormalForknum(forknum)) {
        SegmentCheck(!create);
        return false;
    }

    if (reln->seg_desc[forknum]) {
        if (forknum != MAIN_FORKNUM && (!CurrentThreadIsWorker() || SS_STANDBY_MODE) &&
            reln->seg_desc[forknum]->timeline != seg_get_drop_timeline()) {
            /*
             * It's possible that the current smgr cache is invalid. We should close it and reopen.
             * Worker threads can skip this step, because SMgrRelation objects are invalidated by messages.
             */
            pfree(reln->seg_desc[forknum]);
            reln->seg_desc[forknum] = NULL;
        } else {
            return true;
        }
    }

    ASSERT_NORMAL_FORK(forknum);
    SMgrOpenSpace(reln);
    SegmentCheck(reln->seg_space != NULL);
    return normal_open_segment(reln, forknum, create);
}

/*
 * Read segment head buffer
 *
 * Return InvalidBuffer if the segment does not exist, and create flag is false
 */
static Buffer read_head_buffer(SMgrRelation reln, ForkNumber forknum, bool create)
{
    ASSERT_NORMAL_FORK(forknum);

    bool exist = open_segment(reln, forknum, create);
    if (!exist) {
        return InvalidBuffer;
    }
    SegmentCheck(reln->seg_desc[forknum] != NULL);
    bool old = SSEnableSegMetaPageReadCancel();
    Buffer buffer = ReadSegmentBuffer(reln->seg_space, reln->seg_desc[forknum]->head_blocknum);
    SSRestoreSegMetaPageReadCancel(old);

    if (SSNeedHandleInvalidSegMetaPageRead(buffer)) {
        /* Propagate metadata read cancel to the caller that owns the segment-head context. */
        return buffer;
    }

#ifdef USE_ASSERT_CHECKING
    SegmentHead *head = (SegmentHead *)PageGetContents(BufferGetPage(buffer));
    SegmentCheck(IsNormalSegmentHead(head));
#endif

    return buffer;
}

static Buffer read_head_buffer_redo(SMgrRelation reln, ForkNumber forknum)
{
    ASSERT_NORMAL_FORK(forknum);

    bool exist = open_segment(reln, forknum, false);
    if (!exist) {
        return InvalidBuffer;
    }
    SegmentCheck(reln->seg_desc[forknum] != NULL);
    Buffer buffer = ReadSegmentBuffer(reln->seg_space, reln->seg_desc[forknum]->head_blocknum);

    return buffer;
}


static void seg_unlink_segment(const RelFileNode &rnode)
{
    seg_update_timeline();

    SegSpace *spc = spc_open(rnode.spcNode, rnode.dbNode, false);
    SegmentCheck(spc != NULL);

    if (rnode.bucketNode != SegmentBktId) {
        return;
    }

    Buffer buffer = ReadSegmentBuffer(spc, rnode.relNode);
    SegmentHead *head = (SegmentHead *)PageGetContents(BufferGetBlock(buffer));
    if (head->magic == SEGMENT_HEAD_MAGIC) {
        SEGMENTTEST(FREE_SEGMENT_DROP_SEGMENT, (errmsg("FREE_SEGMENT_DROP_SEGMENT %s: "
            "drop segment tb success!\n", g_instance.attr.attr_common.PGXCNodeName)));
        normal_unlink_segment(spc, rnode, buffer);
    } else {
        SegmentCheck(false);
    }
    SegReleaseBuffer(buffer);
}

static inline void LOG_SMGR_API(RelFileNodeBackend smgr_rnode, ForkNumber forknum, BlockNumber blocknum,
                                const char *func_name, int elevel = DEBUG2)
{
    RelFileNode rnode = smgr_rnode.node;
    ereport(DEBUG2, (errmodule(MOD_SEGMENT_PAGE),
                     errmsg("Segment-page smgr api: %s is invoked, SMgrRelation: <%u, %u, %u, %u> %d %u", func_name,
                            rnode.spcNode, rnode.dbNode, rnode.relNode, rnode.bucketNode, forknum, blocknum)));
}

/*
 * API functions for smgr
 */
void seg_init()
{
    // do nothing
}

void seg_shutdown()
{
    // do nothing
}

void seg_close(SMgrRelation reln, ForkNumber forknum, BlockNumber blockNum)
{
    SegmentCheck(blockNum == InvalidBlockNumber);
    LOG_SMGR_API(reln->smgr_rnode, forknum, InvalidBlockNumber, "seg_close");

    if (reln->seg_desc && reln->seg_desc[forknum] != NULL) {
        /* release memory */
        pfree(reln->seg_desc[forknum]);
        reln->seg_desc[forknum] = NULL;
    }
}

void seg_create(SMgrRelation reln, ForkNumber forknum, bool isRedo)
{
    LOG_SMGR_API(reln->smgr_rnode, forknum, InvalidBlockNumber, "seg_create");
    bool res = open_segment(reln, forknum, true);
    SegmentCheck(res == true);
    (void)res; // keep compiler silent
}

bool seg_exists(SMgrRelation reln, ForkNumber forknum, BlockNumber blockNum)
{
    LOG_SMGR_API(reln->smgr_rnode, forknum, InvalidBlockNumber, "seg_exists");
    return open_segment(reln, forknum, false);
}

void seg_unlink(const RelFileNodeBackend &rnode, ForkNumber forknum, bool isRedo, BlockNumber blockNum)
{
    if (isRedo) {
        return;
    }
    LOG_SMGR_API(rnode, forknum, InvalidBlockNumber, "seg_unlink", LOG);
    SegmentCheck(forknum == InvalidForkNumber);
    seg_unlink_segment(rnode.node);
}

struct ExtendStat {
  private:
    instr_time start_time;
    instr_time end_time;
    Oid _spc;
    Oid _db;
    Oid _file;

  public:
    void set_file(Oid spc, Oid db, Oid file)
    {
        _spc = spc;
        _db = db;
        _file = file;
    }

    void start()
    {
        (void)INSTR_TIME_SET_CURRENT(start_time);
    }

    void end()
    {
        (void)INSTR_TIME_SET_CURRENT(end_time);
        INSTR_TIME_SUBTRACT(end_time, start_time);
        PgStat_Counter time_diff = (PgStat_Counter)INSTR_TIME_GET_MICROSEC(end_time);

        PgStat_MsgFile msg;
        errno_t rc = memset_s(&msg, sizeof(msg), 0, sizeof(msg));
        securec_check(rc, "", "");

        msg.dbid = _db;
        msg.spcid = _spc;
        msg.fn = _file;
        msg.rw = 'w';
        msg.cnt = 1;
        msg.blks = 1;
        msg.tim = time_diff;
        msg.lsttim = time_diff;
        msg.mintim = time_diff;
        msg.maxtim = time_diff;
        reportFileStat(&msg);

        uint64 extend_cost_us = u_sess->attr.attr_common.track_io_timing ? (uint64)time_diff : 0;
        if (PgstatThreadIoEnabled()) {
            pgstat_track_thread_io_extend(IO_OBJECT_RELATION, t_thrd.cur_thread_io_context, BLCKSZ, extend_cost_us);
        }
    }
};

/*
 * Allocate extents to a segment until there are enough space to hold logic block number "blocknum"
 */
void seg_extend_internal(SMgrRelation reln, ForkNumber forknum, BlockNumber blocknum)
{
    Buffer buffer = read_head_buffer(reln, forknum, true);
    SegmentCheck(BufferIsValid(buffer));
    SegmentHead *head = (SegmentHead *)PageGetContents(BufferGetBlock(buffer));
    SegmentCheck(IsNormalSegmentHead(head));

    /*
     * We do not need to lock segment head buffer here, because there is always only-one
     * thread calling smgrextend due to LockRelationForExtension
     */
    bool compress = IS_COMPRESSED_MAINFORK(reln, forknum);
    uint32 total_blocks = compress ? SegPhysicalToLogicBlkno(head->total_blocks) : head->total_blocks;
    while (total_blocks <= blocknum) {
        LockBuffer(buffer, BUFFER_LOCK_EXCLUSIVE);
        total_blocks = compress ? SegPhysicalToLogicBlkno(head->total_blocks) : head->total_blocks;
        if (total_blocks <= blocknum) {
            seg_extend_segment(reln->seg_space, forknum, buffer, reln->seg_desc[forknum]->head_blocknum);
        }
        total_blocks = compress ? SegPhysicalToLogicBlkno(head->total_blocks) : head->total_blocks;
        LockBuffer(buffer, BUFFER_LOCK_UNLOCK);
    }
    if (compress) {
        SegUpdatePca(reln, forknum, blocknum, head);
    }

    SegReleaseBuffer(buffer);
}

void seg_extend(SMgrRelation reln, ForkNumber forknum, BlockNumber blocknum, char *buffer, bool skipFsync)
{
    LOG_SMGR_API(reln->smgr_rnode, forknum, blocknum, "seg_extend");

    Buffer buf = BlockGetBuffer(buffer);
    /* All segment pages are extended through buffer, to set LSN correctly and use double-write */
    SegmentCheck(BufferIsValid(buf));

#ifdef USE_ASSERT_CHECKING
    bool all_zeroes = true;
    size_t *pagebytes = (size_t *)buffer;
    for (int i = 0; i < (int)(BLCKSZ / sizeof(size_t)); i++) {
        if (pagebytes[i] != 0) {
            all_zeroes = false;
            break;
        }
    }
    SegmentCheck(all_zeroes);
    SegmentCheck(skipFsync == false);
#endif

    BufferDesc *buf_desc = BufferGetBufferDescriptor(buf);
    SegmentCheck(!LWLockHeldByMe(buf_desc->content_lock));
    LockBuffer(buf, BUFFER_LOCK_EXCLUSIVE);

    ExtendStat ext_stat;
    RelFileNode rnode = reln->smgr_rnode.node;
    // we use "0 - relfilenode" as file node to represent extend events.
    ext_stat.set_file(rnode.spcNode, rnode.dbNode, 0 - rnode.relNode);
    ext_stat.start();

    /* Extend enough space */
    seg_extend_internal(reln, forknum, blocknum);

    Buffer seg_buffer = read_head_buffer(reln, forknum, true);
    SegmentCheck(BufferIsValid(seg_buffer));
    SegmentHead *seg_head = (SegmentHead *)PageGetContents(BufferGetBlock(seg_buffer));
    SegmentCheck(IsNormalSegmentHead(seg_head));

    LockSegmentHeadPartition(reln->seg_space->spcNode, reln->seg_space->dbNode, reln->seg_desc[forknum]->head_blocknum,
                             LW_SHARED);

    SegPageLocation loc = seg_logic_to_physic_mapping(reln, seg_head, forknum, blocknum);

#ifdef USE_ASSERT_CHECKING
    if (ENABLE_DSS) {
        RelFileNode relNode = {
            .spcNode = rnode.spcNode,
            .dbNode = rnode.dbNode,
            .relNode = EXTENT_SIZE_TO_TYPE(loc.extent_size),
            .bucketNode = rnode.bucketNode,
            .opt = rnode.opt
        };
        seg_physical_write(reln->seg_space, relNode, forknum, loc.blocknum, buffer, false);
    }
#endif

    LockBuffer(seg_buffer, BUFFER_LOCK_EXCLUSIVE);

    ereport(DEBUG5,
            (errmodule(MOD_SEGMENT_PAGE),
             errmsg("seg_extend relfilenode %u, relnode: %u, segment %u extend, old nblocks %u, "
                    "total_blocks %u, target %u", rnode.relNode, EXTENT_SIZE_TO_TYPE(loc.extent_size),
                    reln->seg_desc[forknum]->head_blocknum, seg_head->nblocks,
                    seg_head->total_blocks, blocknum)));

    /* Add physical location for XLog */
    buf_desc->extra->seg_fileno = (uint8)EXTENT_SIZE_TO_TYPE(loc.extent_size);
    buf_desc->extra->seg_blockno = loc.blocknum;

    if (seg_head->nblocks <= blocknum) {
        XLogDataSegmentExtend xlog_data;
        xlog_data.old_nblocks = seg_head->nblocks;
        xlog_data.new_nblocks = blocknum + 1;
        xlog_data.ext_size = loc.extent_size;
        xlog_data.blocknum = loc.blocknum;
        xlog_data.main_fork_head = reln->smgr_rnode.node.relNode;
        xlog_data.reset_zero = skipFsync ? 0 : 1;
        xlog_data.forknum = forknum;

        /* XLog issue */
        START_CRIT_SECTION();
        seg_head->nblocks = blocknum + 1;
        SegMarkBufferDirty(seg_buffer);
        MarkBufferDirty(buf);

        XLogBeginInsert();
        XLogRegisterBuffer(XLOG_SEG_SEGMENT_EXTEND_HEAD_BLOCK_ID, seg_buffer, REGBUF_KEEP_DATA);
        XLogRegisterBufData(XLOG_SEG_SEGMENT_EXTEND_HEAD_BLOCK_ID, (char *)&xlog_data, sizeof(xlog_data));
        XLogRegisterBuffer(XLOG_SEG_SEGMENT_EXTEND_DATA_BLOCK_ID, buf, REGBUF_WILL_INIT);
        XLogRecPtr xlog_rec = XLogInsert(RM_SEGPAGE_ID, XLOG_SEG_SEGMENT_EXTEND, SegmentBktId);
        END_CRIT_SECTION();

        PageSetLSN(BufferGetPage(seg_buffer), xlog_rec);
        PageSetLSN(buffer, xlog_rec);
    }

    SegUnlockReleaseBuffer(seg_buffer);
    LockBuffer(buf, BUFFER_LOCK_UNLOCK);
    UnlockSegmentHeadPartition(reln->seg_space->spcNode, reln->seg_space->dbNode,
                               reln->seg_desc[forknum]->head_blocknum);

    ext_stat.end();
}

void seg_prefetch(SMgrRelation reln, ForkNumber forknum, BlockNumber blocknum)
{
    LOG_SMGR_API(reln->smgr_rnode, forknum, blocknum, "seg_prefetch");
    /* Not support prefetch yet, just return */
}

SMGR_READ_STATUS seg_read(SMgrRelation reln, ForkNumber forknum, BlockNumber blocknum, char *buffer)
{
    LOG_SMGR_API(reln->smgr_rnode, forknum, blocknum, "seg_read");

    if (ENABLE_DMS && SSSegRead(reln, forknum, buffer)) {
        return SMGR_RD_OK;
    }

    Buffer seg_buffer = read_head_buffer(reln, forknum, false);
    if (ENABLE_DMS) {
        if (SSNeedHandleInvalidSegMetaPageRead(seg_buffer)) {
            /* Head read failed before locking; return retry to ReadBuffer_common. */
            return SMGR_RD_RETRY;
        }
        bool old = SSEnableSegMetaPageReadCancel();
        LockBuffer(seg_buffer, BUFFER_LOCK_SHARE);
        SSRestoreSegMetaPageReadCancel(old);
        if (t_thrd.dms_cxt.page_need_retry) {
            /* Head lock/read requested retry; release this head buffer before returning upward. */
            t_thrd.dms_cxt.page_need_retry = false;
            SegReleaseBuffer(seg_buffer);
            return SMGR_RD_RETRY;
        }
    }
    SegmentCheck(BufferIsValid(seg_buffer));
    SegmentHead *seg_head = (SegmentHead *)PageGetContents(BufferGetBlock(seg_buffer));
    SegmentCheck(IsNormalSegmentHead(seg_head));

    if (seg_head->nblocks <= blocknum) {
        if (ENABLE_DMS) {
            LockBuffer(seg_buffer, BUFFER_LOCK_UNLOCK);
        }
        SegReleaseBuffer(seg_buffer);
        ereport(ERROR, (errmodule(MOD_SEGMENT_PAGE), errcode(ERRCODE_DATA_CORRUPTED),
                        errmsg("seg_read blocknum exceeds segment size"),
                        errdetail("segment %s, head: %u, read block %u, but nblocks is %u",
                                  relpathperm(reln->smgr_rnode.node, forknum), reln->seg_desc[forknum]->head_blocknum,
                                  blocknum, seg_head->nblocks)));
    }

    if (ENABLE_DMS) {
        LockBuffer(seg_buffer, BUFFER_LOCK_UNLOCK);
    }

    LockSegmentHeadPartition(reln->seg_space->spcNode, reln->seg_space->dbNode, reln->seg_desc[forknum]->head_blocknum,
                             LW_SHARED);

    SegPageLocation loc = seg_logic_to_physic_mapping(reln, seg_head, forknum, blocknum);
    SegmentCheck(loc.blocknum != InvalidBlockNumber);

    SegSpace *spc = reln->seg_space;
    spc_read_block(spc, EXTENT_GROUP_RNODE(spc, loc.extent_size, reln->smgr_rnode.node.opt),
                   forknum, buffer, loc.blocknum);

    UnlockSegmentHeadPartition(reln->seg_space->spcNode, reln->seg_space->dbNode,
                               reln->seg_desc[forknum]->head_blocknum);

    /* extent_size == 1 means segment metadata, which should not be used as heap data */
    SegmentCheck(loc.extent_size != 1);

    /* Set physical location in buffer descriptor, which is used for XLog */
    Buffer buf = BlockGetBuffer(buffer);
    if (BufferIsValid(buf)) {
        BufferDesc *buf_desc = BufferGetBufferDescriptor(buf);
        buf_desc->extra->seg_fileno = (uint8)EXTENT_SIZE_TO_TYPE(loc.extent_size);
        buf_desc->extra->seg_blockno = loc.blocknum;
    }

    SegReleaseBuffer(seg_buffer);

    if (PageIsVerified((Page)buffer, loc.blocknum)) {
        return SMGR_RD_OK;
    } else {
        return SMGR_RD_CRC_ERROR;
    }
}

void seg_write(SMgrRelation reln, ForkNumber forknum, BlockNumber blocknum, const char *buffer, bool skipFsync)
{
    LOG_SMGR_API(reln->smgr_rnode, forknum, blocknum, "seg_write");

    Buffer seg_buffer = read_head_buffer(reln, forknum, true);
    SegmentCheck(BufferIsValid(seg_buffer));
    SegmentHead *seg_head = (SegmentHead *)PageGetContents(BufferGetBlock(seg_buffer));
    SegmentCheck(IsNormalSegmentHead(seg_head));

    if (seg_head->nblocks <= blocknum) {
        SegReleaseBuffer(seg_buffer);
        ereport(ERROR, (errmodule(MOD_SEGMENT_PAGE), errcode(ERRCODE_DATA_CORRUPTED),
                        errmsg("seg_write blocknum exceeds segment size"),
                        errdetail("segment %s, head: %u, read block %u, but nblocks is %u",
                                  relpathperm(reln->smgr_rnode.node, forknum), reln->seg_desc[forknum]->head_blocknum,
                                  blocknum, seg_head->nblocks)));
    }

    LockSegmentHeadPartition(reln->seg_space->spcNode, reln->seg_space->dbNode, reln->seg_desc[forknum]->head_blocknum,
                             LW_SHARED);

    SegPageLocation loc = seg_logic_to_physic_mapping(reln, seg_head, forknum, blocknum);
    SegmentCheck(loc.blocknum != InvalidBlockNumber);

    UnlockSegmentHeadPartition(reln->seg_space->spcNode, reln->seg_space->dbNode,
                               reln->seg_desc[forknum]->head_blocknum);

    // TODO: remove PageSetChecksumInplace invocation outside SMGR.
    PageSetChecksumInplace((Page)buffer, loc.blocknum);
    SegSpace *spc = reln->seg_space;
    spc_write_block(spc, EXTENT_GROUP_RNODE(spc, loc.extent_size, reln->smgr_rnode.node.opt),
                    forknum, buffer, loc.blocknum);

    SegReleaseBuffer(seg_buffer);
}

void seg_writeback(SMgrRelation reln, ForkNumber forknum, BlockNumber blocknum, BlockNumber nblocks,
                   RelFileNode rNode)
{
    LOG_SMGR_API(reln->smgr_rnode, forknum, InvalidBlockNumber, "seg_writeback");

    if (IsSegmentPhysicalRelNode(rNode)) {
        SMgrOpenSpace(reln);
        if (reln->seg_space == NULL) {
            ereport(ERROR, (errmodule(MOD_SEGMENT_PAGE), errcode(ERRCODE_DATA_CORRUPTED),
                    errmsg("when write back, segment space [%u, %u] doesn't exist.", reln->smgr_rnode.node.spcNode,
                           reln->smgr_rnode.node.dbNode)));
            return;
        }
        ThreadIoTimer timer;
        spc_writeback(reln->seg_space, rNode, forknum, blocknum, nblocks);
        if (PgstatThreadIoEnabled()) {
            pgstat_track_thread_io_writeback(IO_OBJECT_RELATION, t_thrd.cur_thread_io_context,
                (uint64)nblocks, timer.elapsed_us());
        }
    } else {
        /*
         * Logical writes are continues in each extent.
         * XXX: Continues extents can be merged to reduece system call.
         */
        Buffer seg_buffer = read_head_buffer(reln, forknum, true);
        SegmentCheck(BufferIsValid(seg_buffer));
        SegmentHead *seg_head = (SegmentHead *)PageGetContents(BufferGetBlock(seg_buffer));
        SegmentCheck(IsNormalSegmentHead(seg_head));
        SegmentCheck(blocknum + nblocks < seg_head->nblocks);

        /* Get the start extent id */
        SegPageLocation loc1 = seg_logic_to_physic_mapping(reln, seg_head, forknum, blocknum);
        SegmentCheck(loc1.blocknum != InvalidBlockNumber);
        uint32 curr_ext_id = loc1.extent_id;

        while (nblocks > 0) {
            BlockNumber nflush = nblocks;

            BlockNumber curr_ext_start = seg_extent_location(reln->seg_space, seg_head, curr_ext_id);
            BlockNumber ext_size = ExtentSizeByCount(curr_ext_id);

            if (nblocks > ext_size) {
                nflush = ext_size;
            }

            ThreadIoTimer timer;
            spc_writeback(reln->seg_space,
                          EXTENT_GROUP_RNODE(reln->seg_space, loc1.extent_size, rNode.opt),
                          forknum, curr_ext_start, nflush);
            if (PgstatThreadIoEnabled()) {
                pgstat_track_thread_io_writeback(IO_OBJECT_RELATION, t_thrd.cur_thread_io_context,
                    (uint64)nflush, timer.elapsed_us());
            }
            nblocks -= nflush;

            if (nblocks > 0) {
                curr_ext_id++;
            }
        }
        SegReleaseBuffer(seg_buffer);
    }
}

BlockNumber seg_nblocks(SMgrRelation reln, ForkNumber forknum)
{
    LOG_SMGR_API(reln->smgr_rnode, forknum, InvalidBlockNumber, "seg_nblocks");

    ASSERT_NORMAL_FORK(forknum);

    bool seg_exist = open_segment(reln, forknum, false);
    if (!seg_exist) {
        if (SSSegMetaPageReadCancelPending()) {
            /* open_segment unwound a head read; seg_nblocks is the safe ERROR boundary. */
            SSReportSegPageReadCancel("seg_nblocks", reln->smgr_rnode.node, forknum);
        }
        return 0;
    }

    Buffer seg_buffer = read_head_buffer(reln, forknum, false);
    if (BufferIsInvalid(seg_buffer) && SSSegMetaPageReadCancelPending()) {
        /* Head read failed at this stack bottom; no head buffer is held, so report ERROR here. */
        SSReportSegPageReadCancel("seg_nblocks", reln->smgr_rnode.node, forknum);
    }
    SegmentCheck(BufferIsValid(seg_buffer));
    SegmentHead *seg_head = (SegmentHead *)PageGetContents(BufferGetBlock(seg_buffer));
    SegmentCheck(IsNormalSegmentHead(seg_head));

    bool old = SSEnableSegMetaPageReadCancel();
    LockBuffer(seg_buffer, BUFFER_LOCK_SHARE);
    SSRestoreSegMetaPageReadCancel(old);
    if (SSSegMetaPageReadCancelPending()) {
        /* Head lock failed; release the head buffer before reporting at this stack bottom. */
        SegReleaseBuffer(seg_buffer);
        SSReportSegPageReadCancel("seg_nblocks", reln->smgr_rnode.node, forknum);
    }
    BlockNumber nblocks = seg_head->nblocks;
    SegUnlockReleaseBuffer(seg_buffer);

    return nblocks;
}

void seg_truncate(SMgrRelation reln, ForkNumber forknum, BlockNumber nblocks)
{
    SegmentCheck(0);
}

XLogRecPtr seg_get_headlsn(SegSpace *spc, BlockNumber blockNum)
{
    Buffer buffer = ReadSegmentBuffer(spc, blockNum);
    LockBuffer(buffer, BUFFER_LOCK_SHARE);
    SegmentHead *head = (SegmentHead *)PageGetContents(BufferGetPage(buffer));
    XLogRecPtr lsn = InvalidXLogRecPtr;

    if (PageIsSegmentVersion(BufferGetPage(buffer)) && IsNormalSegmentHead(head)) {
        lsn = head->lsn;
        SegmentCheck(XLogRecPtrIsValid(lsn));
    }

    SegUnlockReleaseBuffer(buffer);
    return lsn;
}

void seg_immedsync(SMgrRelation reln, ForkNumber forknum)
{
}

void seg_pre_ckpt(void)
{
}

void seg_sync(void)
{
}

void seg_post_ckpt(void)
{
}

void seg_async_read(SMgrRelation reln, ForkNumber forknum, AioDispatchDesc_t **dList, int32 dn)
{
}

void seg_async_write(SMgrRelation reln, ForkNumber forknum, AioDispatchDesc_t **dList, int32 dn)
{
}

BlockNumber seg_fork_totalblocks(SMgrRelation reln, ForkNumber forknum)
{
    bool seg_exist = open_segment(reln, forknum, false);

    if (!seg_exist) {
        return 0;
    }

    Buffer seg_buffer = read_head_buffer(reln, forknum, false);
    SegmentCheck(BufferIsValid(seg_buffer));
    SegmentHead *seg_head = (SegmentHead *)PageGetContents(BufferGetBlock(seg_buffer));

    LockBuffer(seg_buffer, BUFFER_LOCK_SHARE);
    BlockNumber nblocks = seg_head->nblocks;
    SegUnlockReleaseBuffer(seg_buffer);

    return nblocks;
}

BlockNumber seg_totalblocks(SMgrRelation reln, ForkNumber forknum)
{
    LOG_SMGR_API(reln->smgr_rnode, forknum, InvalidBlockNumber, "seg_totalblocks");

    if (forknum > SEGMENT_MAX_FORKNUM) {
        return 0;
    }
    ASSERT_NORMAL_FORK(forknum);

    return seg_fork_totalblocks(reln, forknum);
}

bool seg_fork_exists(SegSpace *spc, SMgrRelation reln, ForkNumber forknum, const XLogPhyBlock *pblk,
    XLogPhyBlock *fsm_pblk)
{
    ASSERT_NORMAL_FORK(forknum);

    RelFileNode rnode = reln->smgr_rnode.node;
    BlockNumber lastblock = spc_size(spc, pblk->relNode, forknum);

    if (pblk->block >= lastblock && fsm_pblk == NULL) {
        return false;
    }

    /* Check the data file that the head block belongs to */
    if (rnode.relNode >= spc_size(spc, SEGMENT_HEAD_EXTENT_TYPE, MAIN_FORKNUM)) {
        return false;
    }

    /* check if  main relation is still here */
    XLogRecPtr seglsn = seg_get_headlsn(spc, rnode.relNode);

    if (XLogRecPtrIsInvalid(seglsn) || XLByteLE(pblk->lsn, seglsn)) {
        /* segment header is reused */
        return false;
    }

    /* Check whether the requested fork still exists. */
    Buffer seg_buffer = read_head_buffer_redo(reln, forknum);
    if (!BufferIsValid(seg_buffer)) {
        return false;
    }

    SegmentHead *seg_head = (SegmentHead *)PageGetContents(BufferGetBlock(seg_buffer));
    LockBuffer(seg_buffer, BUFFER_LOCK_SHARE);
    if (!PageIsSegmentVersion(BufferGetBlock(seg_buffer)) || seg_head->magic != SEGMENT_HEAD_MAGIC) {
        /* segment header reused */
        SegUnlockReleaseBuffer(seg_buffer);
        return false;
    }

    bool ret = false;
    /* segment is exists check if it is resued*/
    SegmentCheck(XLogRecPtrIsValid(seg_head->lsn));
    if (XLByteLT(seg_head->lsn, pblk->lsn)) {
        ret = (seg_head->total_blocks != 0);
    }

    if (ret && fsm_pblk != NULL) {
        SegPageLocation loc =
            seg_logic_to_physic_mapping(reln, seg_head, forknum, fsm_pblk->block);
        fsm_pblk->relNode = (uint8)EXTENT_SIZE_TO_TYPE(loc.extent_size);
        fsm_pblk->block = loc.blocknum;
        fsm_pblk->lsn = seg_head->lsn;
    }

    SegUnlockReleaseBuffer(seg_buffer);
    return ret;
}

/* APIs for others */

void seg_preextend(RelFileNode &rNode, ForkNumber forkNum, BlockNumber blkno)
{
    SMgrRelation reln = smgropen(rNode, InvalidBackendId);
    seg_extend_internal(reln, forkNum, blkno);
}

void seg_physical_read(SegSpace *spc, RelFileNode &rNode, ForkNumber forknum, BlockNumber blocknum, char *buffer)
{
    SegmentCheck(IsSegmentPhysicalRelNode(rNode));
    SegmentCheck(spc != NULL);
    spc_read_block(spc, rNode, forknum, buffer, blocknum);
}

void seg_physical_write(SegSpace *spc, RelFileNode &rNode, ForkNumber forknum, BlockNumber blocknum, const char *buffer,
                        bool skipFsync)
{
    SegmentCheck(IsSegmentPhysicalRelNode(rNode));
    SegmentCheck(spc != NULL);

    spc_write_block(spc, rNode, forknum, buffer, blocknum);
}

int32 seg_physical_aio_prep_pwrite(SegSpace *spc, RelFileNode &rNode, ForkNumber forknum, BlockNumber blocknum,
    const char *buffer, void *iocb_ptr, void *tempAioExtra)
{
    SegmentCheck(IsSegmentPhysicalRelNode(rNode));
    SegmentCheck(spc != NULL);

    return spc_aio_prep_pwrite(spc, rNode, forknum, blocknum, buffer, iocb_ptr, tempAioExtra);
}

static bool check_meta_data(BlockNumber extent, uint32 extent_size, uint32* offset_block)
{
    if (extent < DF_MAP_HEAD_PAGE + 1 || extent_size == EXTENT_1) {
        return true;
    }
    extent -= DF_MAP_HEAD_PAGE + 1;
    BlockNumber group_total_blocks = DF_MAP_GROUP_SIZE + IPBLOCK_GROUP_SIZE + DF_MAP_GROUP_EXTENTS * extent_size;
    BlockNumber group_offset = extent % group_total_blocks;

    if (group_offset < DF_MAP_GROUP_SIZE + IPBLOCK_GROUP_SIZE) {
        return true;
    }
    *offset_block = (group_offset - DF_MAP_GROUP_SIZE - IPBLOCK_GROUP_SIZE) % extent_size;
    return false;
}

bool repair_check_physical_type(uint32 spcNode, uint32 dbNode, int32 forkNum, uint32 *relNode, uint32 *blockNum)
{
    uint32 offset_blocks;
    if (!check_meta_data(*blockNum, EXTENT_TYPE_TO_SIZE(*relNode), &offset_blocks)) {
        SegSpace *spc = spc_open(spcNode, dbNode, false);
        SegExtentGroup *seg = &spc->extent_group[EXTENT_TYPE_TO_GROUPID(*relNode)][forkNum];
        ExtentInversePointer iptr = RepairGetInversePointer(seg, *blockNum);
        if (!InversePointerIsValid(iptr)) {
            ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
            (errmsg("Blocknum %u is Invalid. \n", *blockNum))));
        }
        RelFileNode logic_node = get_segment_logic_rnode(spc, iptr.owner, seg->forknum);
        uint32 extent_id = SPC_INVRSPTR_GET_SPECIAL_DATA(iptr);
        *blockNum = ExtentIdToLogicBlockNum(extent_id) + offset_blocks;
        *relNode = logic_node.relNode;
        return true;
    }
    return false;
}

/*
 * to get direct read info
 */
BlockNumber seg_direct_read_get_range(BlockNumber logic_id)
{
    uint32 extent_id;
    uint32 offset;
    ExtentSize extent_size;

    SegLogicPageIdToExtentId(logic_id, &extent_id, &offset, &extent_size);
    return extent_size - offset;
}

/*
 * IMPORTANT:
 * pages during (blocknum) to (blocknum + blocknums) should be in one extent
 * pages should be checked by PageIsVerified in future works
 */
void seg_direct_read(SMgrRelation reln, ForkNumber forknum, BlockNumber blocknum, BlockNumber *blocknums, char *buffer,
                     BlockNumber *locBlock)
{
    LOG_SMGR_API(reln->smgr_rnode, forknum, blocknum, "seg_direct_read");

    Buffer seg_buffer = read_head_buffer(reln, forknum, false);
    if (ENABLE_DMS) {
        LockBuffer(seg_buffer, BUFFER_LOCK_SHARE);
    }
    SegmentCheck(BufferIsValid(seg_buffer));
    SegmentHead *seg_head = (SegmentHead *)PageGetContents(BufferGetBlock(seg_buffer));
    SegmentCheck(IsNormalSegmentHead(seg_head));

    if (seg_head->nblocks < blocknum + (*blocknums)) {
        if (ENABLE_DMS) {
            LockBuffer(seg_buffer, BUFFER_LOCK_UNLOCK);
        }
        SegReleaseBuffer(seg_buffer);
        ereport(ERROR, (errmodule(MOD_SEGMENT_PAGE), errcode(ERRCODE_DATA_CORRUPTED),
                        errmsg("seg_direct_read blocknum exceeds segment size"),
                        errdetail("segment %s, head: %u, read block %u, read nums %u, but nblocks is %u",
                                  relpathperm(reln->smgr_rnode.node, forknum), reln->seg_desc[forknum]->head_blocknum,
                                  blocknum, *blocknums, seg_head->nblocks)));
    }

    if (ENABLE_DMS) {
        LockBuffer(seg_buffer, BUFFER_LOCK_UNLOCK);
    }

    LockSegmentHeadPartition(reln->seg_space->spcNode, reln->seg_space->dbNode, reln->seg_desc[forknum]->head_blocknum,
                             LW_SHARED);

    SegPageLocation loc = seg_logic_to_physic_mapping(reln, seg_head, forknum, blocknum);
    SegmentCheck(loc.blocknum != InvalidBlockNumber);

    SegSpace *spc = reln->seg_space;
    int egid =
        EXTENT_TYPE_TO_GROUPID(EXTENT_GROUP_RNODE(spc, loc.extent_size,
                                                  reln->smgr_rnode.node.opt).relNode);
    SegExtentGroup *seg = &spc->extent_group[egid][forknum];
    *locBlock = loc.blocknum;
    df_direct_pread_block(seg->segfile, buffer, loc.blocknum, blocknums);

    UnlockSegmentHeadPartition(reln->seg_space->spcNode, reln->seg_space->dbNode,
                               reln->seg_desc[forknum]->head_blocknum);

    /* extent_size == 1 means segment metadata, which should not be used as heap data */
    SegmentCheck(loc.extent_size != 1);

    SegReleaseBuffer(seg_buffer);
}

/** Usually we can get extent start block number and block offset by seg_extent_location,  but if its a compressed
 segement extent, we need to do a conversion to get the accurate physical block number which scope will include pca.
 @param[in]     reln       SMgrRelation.
 @param[in]     fork_num   Fork number.
 @param[in]     logic_blkno   Logical block number in segement extent.
 @param[in]     extent_start   Extent start page.
 @param[in]     offset   Offset in this segement extent.
 @return  the physical block number in compressed segment. */
BlockNumber SegCfsLogicToPhysicMapping(SMgrRelation reln, ForkNumber forknum,
                                       BlockNumber logic_blkno, BlockNumber extent_start,
                                       uint32 offset)
{
    BlockNumber physical_blkno = InvalidBlockNumber;
    /* page of uncompressed relation or logical block number in "1" segment extent  */
    if (!IS_COMPRESSED_MAINFORK(reln, forknum) || logic_blkno < CFS_EXT_SIZE_8_TOTAL_PAGES) {
        physical_blkno = extent_start + offset;
        return physical_blkno;
    }
    /** calculate accurate physical position of the page, the physical_blkno is a global physical postion,
     which has taken int accout pca page */
    uint32 cfs_group_count = offset / CFS_LOGIC_BLOCKS_PER_EXTENT;
    uint32 offset_in_cfs = offset % CFS_LOGIC_BLOCKS_PER_EXTENT;
    physical_blkno = extent_start + cfs_group_count * CFS_EXTENT_SIZE + offset_in_cfs;
    return physical_blkno;
}

/** Although segement page use head->nblocks to represent block usage quantity, we have to update
 pca page, otherwise we will get a wrong page count from pca.
 @param[in]     reln        SmgrRelation.
 @param[in]     forknum     Fork number, should always be MAIN_FORKNUM.
 @param[in]     blocknum    Physical blocknum.
 @param[in]     seg_head    Segment header of this relation. */
void SegUpdatePca(SMgrRelation reln, ForkNumber forknum, BlockNumber blocknum, SegmentHead *seg_head)
{
    Assert(forknum == MAIN_FORKNUM);
    SegPageLocation loc = seg_logic_to_physic_mapping(reln, seg_head, forknum, blocknum);
    RelFileNode relNode =
        EXTENT_GROUP_RNODE(reln->seg_space, loc.extent_size, reln->smgr_rnode.node.opt);
    if (!SegCompressAllowed(relNode, forknum, loc.blocknum, loc.extent_size)) {
        return;
    }
    int egid = EXTENT_TYPE_TO_GROUPID(relNode.relNode);
    SegExtentGroup *seg = &reln->seg_space->extent_group[egid][forknum];
    int fd = df_get_fd(seg->segfile, loc.blocknum);
    RelFileNode fake_node = EXTENT_GROUP_RNODE(reln->seg_space, (ExtentSize)seg->extent_size,
                                               reln->smgr_rnode.node.opt);
    ExtentLocation location =
        g_location_convert[SEG_STORAGE](reln, fake_node, fd, loc.extent_size, forknum,
                                        loc.blocknum);
    CfsExtendForSeg(fake_node, fd, seg->extent_size, forknum, loc.blocknum, nullptr, location);
    return;
}

/*
 * Same as HeapPageCheckForUsedLinePointer but for Segment-Page shrink.
 */
static bool seg_page_in_use(Page page)
{
    if (PageIsNew(page) || PageIsEmpty(page)) {
        return false;
    }

    OffsetNumber maxoff = PageGetMaxOffsetNumber((char*)page);
    for (OffsetNumber offnum = FirstOffsetNumber; offnum <= maxoff; offnum = OffsetNumberNext(offnum)) {
        ItemId itemid = PageGetItemId(page, offnum);
        if (ItemIdIsUsed(itemid)) {
            return true;
        }
    }

    return false;
}

/**
 * @brief Checks whether an extent in a segment-page table is eligible for shrinking.
 *
 * This function examines a specified extent within a segment-page storage system to determine
 * whether it can be safely reclaimed. The check is based on whether the pages in the extent
 * are fully unused and fall within the shrinkable range (`seg_nblocks`). The function helps
 * ensure that only empty extents at the segment's tail are selected for reclamation.
 *
 * @param[in] rel The relation (table) being evaluated for shrinking.
 * @param[in] seg_nblocks The current number of blocks in the segment, used to determine shrink limits.
 * @param[in] seg The segment extent group containing metadata about allocated extents.
 * @param[in] ext_start The starting block number of the extent being checked.
 *
 * @return true If the extent is eligible for shrinking.
 * @return false If the extent contains active tuples or cannot be safely reclaimed.
 */
static bool seg_extent_in_use(Relation rel, uint32 seg_nblocks, SegExtentGroup* seg, BlockNumber ext_start)
{
    Buffer ext_buffer;
    BlockNumber ext_blk;
    for (int i = 0; i < seg->extent_size; i++) {
        ext_blk = ext_start + i;
        if (ext_blk >= seg_nblocks) {
            break;
        }
        ext_buffer = ReadBufferExtended(rel, seg->forknum, ext_blk, RBM_NORMAL, NULL);  // logic block id
        LockBuffer(ext_buffer, BUFFER_LOCK_EXCLUSIVE);
        bool has_tup = seg_page_in_use(BufferGetPage(ext_buffer));
        UnlockReleaseBuffer(ext_buffer);
        if (has_tup) {
            return true;
        }
    }
    return false;
}

/**
 * @brief Releases Free Space Map (FSM) entries for a specified extent in a segment-page table.
 *
 * This function removes the FSM (Free Space Map) records associated with an extent that
 * is being shrunk. By clearing these records, it ensures that the extent is no longer
 * considered available for tuple insertion. This step is necessary to prevent incorrect
 * page allocations after space reclamation.
 *
 * If get_space is false, the function directly clears the FSM range with zero free space
 *
 * @param[in] rel The relation (table) for which FSM entries need to be cleared.
 * @param[in] seg_nblocks The total number of blocks in the segment, used for boundary checks.
 * @param[in] seg The segment extent group, which contains metadata about allocated extents.
 * @param[in] start_blk The starting block number of the extent whose FSM entries will be freed.
 * @param[in] get_space Whether to collect free space from the blocks.
 */
static void seg_shrink_free_fsm(Relation rel, uint32 seg_nblocks, SegExtentGroup* seg, BlockNumber start_blk,
                                bool get_space)
{
    BlockNumber ext_blk;
    BlockNumber end_blk = start_blk + seg->extent_size - 1;
    Buffer vmbuffer = InvalidBuffer;
    Size fs;

    for (int i = 0; i < seg->extent_size; i++) {
        fs = 0;
        ext_blk = start_blk + i;
        if (ext_blk >= seg_nblocks) {
            end_blk = seg_nblocks - 1;
            break;
        }

        if (get_space) {
            Buffer ext_buffer = ReadBufferExtended(rel, seg->forknum, ext_blk, RBM_NORMAL, NULL);
            SegmentCheck(BufferIsValid(ext_buffer));
            LockBuffer(ext_buffer, BUFFER_LOCK_EXCLUSIVE);
            BufferDesc* buf_desc = BufferGetBufferDescriptor(ext_buffer);
            uint64 buf_state = LockBufHdr(buf_desc);
            bool need_flush = buf_state & BM_DIRTY;
            UnlockBufHdr(buf_desc, buf_state);
            if (need_flush) {
                ereport(PANIC, (errmsg("Dirty buffer detected after extent relocation: block %u", ext_blk)));
            }

            Page page = BufferGetPage(ext_buffer);
            fs = PageGetHeapFreeSpace(page);
            UnlockReleaseBuffer(ext_buffer);
        }

        RecordPageWithFreeSpace(rel, ext_blk, fs);
        visibilitymap_pin(rel, ext_blk, &vmbuffer);
        if (BufferIsValid(vmbuffer)) {
            visibilitymap_clear(rel, ext_blk, vmbuffer);
            ReleaseBuffer(vmbuffer);
            vmbuffer = InvalidBuffer;
        }
    }

    if (!get_space) {
        UpdateFreeSpaceMap(rel, start_blk, end_blk, 0, false);
    }
}

/**
 * @brief Finds a free extent before a given extent ID for reuse.
 *
 * This function scans forward from extent ID 1 up to last_ext to locate
 * an extent with the same extent size that is currently free (i.e., not in use).
 *
 * @param[in] rel The relation being scanned.
 * @param[in] spc Segment space structure containing extent group metadata.
 * @param[in] last_ext The last (target) extent ID to scan up to (exclusive).
 * @param[in] nblocks Total number of blocks in the segment.
 * @param[in] forknum Fork number (e.g., MAIN_FORKNUM).
 * @return uint32 ID of a free extent found. Returns last_ext if none found.
 */
static uint32 seg_find_free_extent_forward(Relation rel, SegSpace* spc, uint32 last_ext, uint32 nblocks,
                                           ForkNumber forknum)
{
    ExtentSize last_ext_size = ExtentSizeByCount(last_ext);
    ExtentSize ext_size;
    int egid;
    SegExtentGroup* seg;
    BlockNumber ext_start;

    for (uint32 ext_id = 1; ext_id <= last_ext; ext_id++) {
        ext_size = ExtentSizeByCount(ext_id);
        if (ext_size != last_ext_size) {
            continue;
        }

        egid = EXTENT_SIZE_TO_GROUPID(ext_size);
        seg = &spc->extent_group[egid][forknum];
        SegmentCheck(eg_df_exists(seg));
        ext_start = ExtentIdToLogicBlockNum(ext_id);
        SegmentCheck(seg->extent_size == ext_size);
        if (!seg_extent_in_use(rel, nblocks, seg, ext_start)) {
            return ext_id;
        }
    }

    return last_ext;
}

/**
 * @brief Evicts buffers belonging to a given extent from shared buffer pool.
 *
 * This function attempts to retrieve and invalidate each buffer of the given extent.
 * It performs the following:
 * - Checks whether the buffer is dirty and panics if so.
 * - Checks the reference count to avoid evicting pinned buffers.
 * - Invalidates the buffer if safe.
 *
 * @param[in] rnode RelFileNode identifying the relation.
 * @param[in] logic_start Starting block number of the extent.
 * @param[in] extent_size Number of blocks in the extent.
 * @param[in] nblocks Total number of blocks in the relation.
 * @param[in] forknum Fork number (e.g., MAIN_FORKNUM).
 */
static void spc_evict_extent_buffers(RelFileNode rnode, uint32 logic_start, uint32 extent_size, uint32 nblocks,
                                     int forknum)
{
    for (uint32 blkno = logic_start; blkno < logic_start + extent_size; blkno++) {
        if (blkno >= nblocks) {
            return;
        }

        Buffer buf = try_get_moved_pagebuf(&rnode, forknum, blkno);
        if (!BufferIsValid(buf)) {
            continue;
        }

        LockBuffer(buf, BUFFER_LOCK_EXCLUSIVE);
        BufferDesc* buf_desc = BufferGetBufferDescriptor(buf);
        uint64 buf_state = LockBufHdr(buf_desc);
        bool need_flush = buf_state & BM_DIRTY;
        UnlockBufHdr(buf_desc, buf_state);

        if (need_flush) {
            FlushOneBufferIncludeDW(buf_desc);
            ereport(DEBUG1, (errmodule(MOD_SEGMENT_PAGE),
                             errmsg("[EVICT_BUFFER] buffer is dirty, need flush, blockno %u, tag blocknum %u, "
                                    "seg_blockno %u extent_size:%u",
                                    blkno, buf_desc->tag.blockNum, buf_desc->extra->seg_blockno, extent_size)));
        }

        LockBuffer(buf, BUFFER_LOCK_UNLOCK);
        UnpinBuffer(buf_desc, true);
        buf_state = LockBufHdr(buf_desc);
        if (IsBufferRefCountGreaterThanZero(buf_state, buf_desc->buf_id)) {
            UnlockBufHdr(buf_desc, buf_state);
            ereport(WARNING, (errmodule(MOD_SEGMENT_PAGE),
                              errmsg("[MOVE_EXTENT] block %u has reference count, skip evict buffer", blkno)));
            continue;
        }

        if (RelFileNodeEquals(buf_desc->tag.rnode, rnode) && (buf_desc->tag.forkNum == forknum) &&
            (buf_desc->tag.blockNum == blkno) && (buf_state & BM_VALID)) {
            InvalidateBuffer(buf_desc);
        } else {
            UnlockBufHdr(buf_desc, buf_state);
        }
    }
}

/**
 * @brief Replaces a given extent with a previously freed one during shrink operations.
 *
 * This function performs a safe in-place replacement of a tail extent by copying
 * its data to a free extent location and updating all relevant metadata, logs, and
 * memory structures. It includes:
 * - Copying extent data using copy_extent.
 * - Releasing the old extent via spc_free_extent.
 * - Evicting copied page buffers from memory.
 * - Updating the segment head metadata and logging.
 *
 * @param[in] rel Relation whose extent is to be replaced.
 * @param[in] spc Segment space the relation belongs to.
 * @param[in] last_ext Extent ID to be replaced.
 * @param[in] forknum Fork number of the segment.
 * @param[in] copy_ext Free extent ID to be used as the replacement target.
 */
void seg_extent_replace(Relation rel, SegSpace* spc, uint32 last_ext, ForkNumber forknum, uint32 copy_ext)
{
    ExtentSize ext_size = ExtentSizeByCount(last_ext);
    BlockNumber last_ext_start = ExtentIdToLogicBlockNum(last_ext);
    SegExtentGroup* seg = &spc->extent_group[EXTENT_SIZE_TO_GROUPID(ext_size)][forknum];

    SMgrRelation reln = rel->rd_smgr;
    bool seg_exist = open_segment(reln, forknum, false);
    if (!seg_exist || (reln->seg_space == NULL) || (reln->seg_space != spc)) {
        ereport(ERROR, (errmodule(MOD_SEGMENT_PAGE),
                        errmsg("segment space is unexpected space[%u, %u].", spc->spcNode, spc->dbNode)));
        return;
    }
    LockSegmentHeadPartition(spc->spcNode, spc->dbNode, reln->seg_desc[forknum]->head_blocknum, LW_EXCLUSIVE);

    Buffer main_head_buffer = ReadSegmentBuffer(spc, rel->rd_node.relNode);
    SegmentHead* main_head = (SegmentHead*)PageGetContents(BufferGetPage(main_head_buffer));
    SegmentCheck(IsNormalSegmentHead(main_head));
    LockBuffer(main_head_buffer, BUFFER_LOCK_EXCLUSIVE);
    SegmentCheck(main_head->nextents - 1 == last_ext);

    BlockNumber last_ext_blk = seg_extent_location(spc, main_head, last_ext);
    BlockNumber copy_ext_blk = seg_extent_location(spc, main_head, copy_ext);
    BlockNumber copy_ext_start = ExtentIdToLogicBlockNum(copy_ext);

    XLogAtomicOpStart();

    spc_evict_extent_buffers(rel->rd_node, copy_ext_start, ext_size, main_head->nblocks, forknum);

    copy_extent(seg, rel->rd_node, last_ext_start, main_head->nblocks, last_ext_blk,
                copy_ext_blk, copy_ext_start, forknum);

    spc_evict_extent_buffers(rel->rd_node, last_ext_start, ext_size, main_head->nblocks, forknum);

    spc_free_extent(spc, ext_size, forknum, last_ext_blk);

    START_CRIT_SECTION();
    main_head->nextents--;
    main_head->total_blocks -= ext_size;
    main_head->nblocks = last_ext_start;

    free_last_extent_slot(spc, main_head_buffer, main_head, last_ext);

    END_CRIT_SECTION();

    XLogAtomicOpCommit();
    SegUnlockReleaseBuffer(main_head_buffer);
    UnlockSegmentHeadPartition(spc->spcNode, spc->dbNode, reln->seg_desc[forknum]->head_blocknum);
}

/**
 * @brief Reclaims unused extents in a segment-page table and releases them back to the storage system.
 *
 * This function attempts to shrink a relation by iterating over its tail extents
 * in reverse and checking whether they are eligible for recycling. Recyclable
 * extents are either:
 * - Freed directly if they are empty.
 * - Replaced by earlier free extents if still in use but shrinkable.
 *
 * All changes are logged and VM/FSM metadata are updated accordingly.
 *
 * @param[in] rel The relation to be shrunk, represented as a Relation object.
 * @param[in] spc The segment space descriptor, which manages storage allocation for the segment.
 * @param[in] nextents Total number of extents in the relation.
 * @param[in] nblocks Total number of blocks in the relation.
 * @param[out] replace_exts Output pointer to store the count of moved (replaced) extents.
 * @return uint32 Total number of extents reclaimed or replaced.
 */
static uint32 seg_shrink_recycle_extents(Relation rel, SegSpace* spc, uint32 nextents, uint32 nblocks,
                                         uint32* replace_exts)
{
    ExtentSize ext_size;
    int egid;
    SegExtentGroup* seg;
    BlockNumber ext_start;
    uint32 shrink_cnt = 0;
    uint32 replace_cnt = 0;
    ForkNumber forknum = MAIN_FORKNUM;

    for (uint32 last_ext = nextents - 1; last_ext > 0; last_ext--) {
        ext_size = ExtentSizeByCount(last_ext);
        egid = EXTENT_SIZE_TO_GROUPID(ext_size);
        seg = &spc->extent_group[egid][forknum];
        // empty segment
        if (!eg_df_exists(seg)) {
            break;
        }
        ext_start = ExtentIdToLogicBlockNum(last_ext);
        SegmentCheck(seg->extent_size == ext_size);
        if (seg_extent_in_use(rel, nblocks, seg, ext_start)) {
            uint32 free_ext = seg_find_free_extent_forward(rel, spc, last_ext, nblocks, forknum);
            if (free_ext != last_ext) {
                replace_cnt++;
                seg_extent_replace(rel, spc, last_ext, forknum, free_ext);
                seg_shrink_free_fsm(rel, nblocks, seg, ext_start, false);
                seg_shrink_free_fsm(rel, nblocks, seg, ExtentIdToLogicBlockNum(free_ext), true);
                ereport(DEBUG1, (errmodule(MOD_SEGMENT_PAGE),
                                 errmsg("[SEG_SHRINK] relation \"%s\" <%u/%u/%u> replaced extent %u to free extent %u, "
                                        "replace count %u.",
                                        RelationGetRelationName(rel), rel->rd_node.spcNode, rel->rd_node.dbNode,
                                        rel->rd_node.relNode, last_ext, free_ext, replace_cnt)));
                continue;
            }
            break;
        }

        Buffer main_head_buffer = ReadSegmentBuffer(spc, rel->rd_node.relNode);
        LockBuffer(main_head_buffer, BUFFER_LOCK_EXCLUSIVE);
        free_last_extent(spc, forknum, main_head_buffer);
        SegUnlockReleaseBuffer(main_head_buffer);
        seg_shrink_free_fsm(rel, nblocks, seg, ext_start, false);
        shrink_cnt++;
    }

    ereport(LOG, (errmodule(MOD_SEGMENT_PAGE),
                  errmsg("[SEG_SHRINK] relation \"%s\" <%u/%u/%u> recycled %u extents, replaced %u active extents, "
                         "total processed: %u extents.",
                         RelationGetRelationName(rel), rel->rd_node.spcNode, rel->rd_node.dbNode, rel->rd_node.relNode,
                         shrink_cnt, replace_cnt, nextents)));

    if (replace_exts != NULL) {
        *replace_exts = replace_cnt;
    }

    return (shrink_cnt + replace_cnt);
}

/**
 * @brief Shrinks the segment-page relation by reclaiming unused extents.
 *
 * This function performs space reclamation for segment-page storage tables.
 * It scans the relation's tail extents, identifies unallocated or empty extents,
 * and releases them back to the storage system. Additionally, it updates the
 * FSM and VM info to ensure that future allocations do not reuse the freed
 * extents incorrectly.
 *
 * @param[in] rel The relation to be shrunk, represented as a Relation object.
 * @param[out] replace_exts Output pointer to store the count of moved (replaced) extents.
 * @return uint32 The number of extents successfully reclaimed.
 *                Returns 0 if no space was eligible for shrinking.
 */
uint32 seg_shrink_relation_space(Relation rel, uint32* replace_exts)
{
    SegSpace* spc = spc_open(rel->rd_node.spcNode, rel->rd_node.dbNode, false);
    if (spc == NULL) {
        ereport(LOG, (errmsg("Segment is not initialized in current database")));
        return 0;
    }
    Buffer main_head_buffer = ReadSegmentBuffer(spc, rel->rd_node.relNode);
    SegmentHead* main_head = (SegmentHead*)PageGetContents(BufferGetPage(main_head_buffer));
    SegmentCheck(IsNormalSegmentHead(main_head));

    LockBuffer(main_head_buffer, BUFFER_LOCK_EXCLUSIVE);
    uint32 nextents = main_head->nextents;
    uint32 nblocks = main_head->nblocks;
    SegUnlockReleaseBuffer(main_head_buffer);

    uint32 res = seg_shrink_recycle_extents(rel, spc, nextents, nblocks, replace_exts);
    return res;
}
