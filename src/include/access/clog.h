/*
 * clog.h
 *
 * openGauss transaction-commit-log manager
 *
 * Copyright (c) 2026 Huawei Technologies Co., Ltd.
 * openGauss-server is licensed under Mulan PSL v2.
 * You can use this software according to the terms and conditions of the Mulan PSL v2.
 * You may obtain a copy of Mulan PSL v2 at:
 *          http://license.coscl.org.cn/MulanPSL2
 * THIS SOFTWARE IS PROVIDED ON AN "AS IS" BASIS, WITHOUT WARRANTIES OF ANY KIND,
 * EITHER EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO NON-INFRINGEMENT,
 * MERCHANTABILITY OR FIT FOR A PARTICULAR PURPOSE.
 * See the Mulan PSL v2 for more details.
 * Portions Copyright (c) 1996-2012, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 *
 * src/include/access/clog.h
 */
#ifndef CLOG_H
#define CLOG_H

#include "access/xlogreader.h"
#include "access/ubmem_buf.h"
#include "lib/stringinfo.h"
#include <atomic>

/*
 * Defines for CLOG page sizes.  A page is the same BLCKSZ as is used
 * everywhere else in openGauss.
 *
 * Note: because TransactionIds are 32 bits and wrap around at 0xFFFFFFFF,
 * CLOG page numbering also wraps around at 0xFFFFFFFF/CLOG_XACTS_PER_PAGE,
 * and CLOG segment numbering at
 * 0xFFFFFFFF/CLOG_XACTS_PER_PAGE/SLRU_PAGES_PER_SEGMENT.  We need take no
 * explicit notice of that fact in this module, except when comparing segment
 * and page numbers in TruncateCLOG (see CLOGPagePrecedes).
 */

/* We need two bits per xact, so four xacts fit in a byte */
#define CLOG_BITS_PER_XACT 2
#define CLOG_XACTS_PER_BYTE 4
#define CLOG_XACTS_PER_PAGE (BLCKSZ * CLOG_XACTS_PER_BYTE)
#define CLOG_XACT_BITMASK ((1 << CLOG_BITS_PER_XACT) - 1)

#define TransactionIdToPage(xid) ((xid) / (TransactionId)CLOG_XACTS_PER_PAGE)
#define TransactionIdToPgIndex(xid) ((xid) % (TransactionId)CLOG_XACTS_PER_PAGE)
#define TransactionIdToByte(xid) (TransactionIdToPgIndex(xid) / CLOG_XACTS_PER_BYTE)
#define TransactionIdToBIndex(xid) ((xid) % (TransactionId)CLOG_XACTS_PER_BYTE)
#define PAGE_TO_TRANSACTION_ID(pageno) ((pageno) * (TransactionId)CLOG_XACTS_PER_PAGE)

#define CLogPageNoToStartXactId(pageno) ((pageno > 0)?((pageno -1) * CLOG_XACTS_PER_PAGE): 0)
/* CLog lwlock partition*/
#define CBufHashPartition(hashcode) \
    ((hashcode) % NUM_CLOG_PARTITIONS)

/*
 * Possible transaction statuses --- note that all-zeroes is the initial
 * state.
 *
 */
typedef int CLogXidStatus;

#define CLOG_XID_STATUS_IN_PROGRESS 0x00
#define CLOG_XID_STATUS_COMMITTED 0x01
#define CLOG_XID_STATUS_ABORTED 0x02

#define CLOGDIR (g_instance.datadir_cxt.clogDir)

/*
 * A "subcommitted" transaction is a committed subtransaction whose parent
 * hasn't committed or aborted yet.
 */
#define CLOG_XID_STATUS_SUB_COMMITTED 0x03

extern void CLogSetTreeStatus(
    TransactionId xid, int nsubxids, TransactionId* subxids, CLogXidStatus status, XLogRecPtr lsn);
extern CLogXidStatus CLogGetStatus(TransactionId xid, XLogRecPtr* lsn);
extern Size CLOGShmemBuffers(void);
extern Size CLOGShmemSize(void);
extern void CLOGShmemInit(void);
extern void BootStrapCLOG(void);
extern void StartupCLOG(void);
extern void TrimCLOG(void);
extern void ShutdownCLOG(void);
extern void CheckPointCLOG(void);
extern void ExtendCLOG(TransactionId newestXact, bool allowXlog = true);
extern void TruncateCLOG(TransactionId oldestXact);
extern bool IsCLogTruncate(XLogReaderState* record);

/* XLOG stuff */
#define CLOG_ZEROPAGE 0x00
#define CLOG_TRUNCATE 0x10

extern void clog_redo(XLogReaderState* record);
extern void clog_desc(StringInfo buf, XLogReaderState* record);
extern const char *clog_type_name(uint8 subtype);

#ifdef USE_ASSERT_CHECKING

typedef enum {
    FIT_CLOG_EXTEND_PAGE = 0,
    FIT_CLOG_READ_PAGE,
    FIT_LWLOCK_DEADLOCK,
    FIT_SEGSPC,
    FIT_SEGSTORE,
    FIT_MAX_TYPE
} FIT_type;

#endif /* FAULT_INJECTION_TEST */

#include "fmgr.h"
extern Datum gs_fault_inject(PG_FUNCTION_ARGS);
extern void SSCLOGShmemClear(void);

/* USE_UB_TXN_CACHE - BEGIN */

#define UB_CLOG_CACHE_SIZE (1ULL << 32)          // 2^32 个槽位
#define UB_CLOG_STATUS_BITS 2
#define UB_CLOG_TIMELINE_BITS 14
#define UB_CLOG_MAX_TIMELINE ((1ULL << UB_CLOG_TIMELINE_BITS) - 1)  // 16383

static inline uint64 UBCLogCalSlotIndex(TransactionId xid)
{
    return (uint64)(xid % UB_CLOG_CACHE_SIZE);
}

static inline uint64 UBCLogExpectedTimeline(TransactionId xid)
{
    return (uint64)(xid / UB_CLOG_CACHE_SIZE);
}

typedef std::atomic<uint16> UBCLogBufferSlot;

typedef struct {
    UBCLogBufferSlot slots[UB_CLOG_CACHE_SIZE];
} UBCLogBuffer;

static inline uint8 UBCLogSlotGetStatus(uint16 slot)
{
    return (uint8)(slot & 0x03);
}
static inline uint16 UBCLogSlotGetTimeline(uint16 slot)
{
    return (uint16)(slot >> UB_CLOG_STATUS_BITS);
}
static inline uint16 UBCLogSlotMake(CLogXidStatus status, uint16 timeline)
{
    return (uint16)((timeline << UB_CLOG_STATUS_BITS) | (status & 0x03));
}
static inline bool UBCLogStatusIsDefinitive(CLogXidStatus status)
{
    return status == CLOG_XID_STATUS_COMMITTED || status == CLOG_XID_STATUS_ABORTED;
}
static inline bool UBCLogIsValidXid(TransactionId xid)
{
    return UBCLogExpectedTimeline(xid) <= UB_CLOG_MAX_TIMELINE;
}

extern void UBCLogBufferInit(UBCLogBuffer *buf);
extern void UBCLogBufferSetSlot(UBCLogBuffer *buf, TransactionId xid, CLogXidStatus status);
extern bool UBCLogBufferWarmupRange(TransactionId startXid, TransactionId endXid, UBTxnCacheWarmupStats *stats);
extern size_t UBCLogBufferSize(void);
extern void UBCLogShmemInit(void);
extern bool UBGetTxnStatusFromPrimary(TransactionId xid, CLogXidStatus *status);

/* USE_UB_TXN_CACHE - END */

#endif /* CLOG_H */

#ifdef ENABLE_UT
extern void set_status_by_pages(int nsubxids, TransactionId* subxids, CLogXidStatus status, XLogRecPtr lsn);

extern void CLogSetPageStatus(TransactionId xid, int nsubxids, TransactionId* subxids, CLogXidStatus status,
    XLogRecPtr lsn, int64 pageno, bool all_xact_same_page);
extern int FIT_lw_deadlock(int n_edges);
#endif
