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
 */
/* -------------------------------------------------------------------------
 *
 * printtup.cpp
 *	  Routines to print out tuples to the destination (both frontend
 *	  clients and standalone backends are supported here).
 *
 *
 * Portions Copyright (c) 1996-2012, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 * Portions Copyright (c) 2021, openGauss Contributors
 *
 * IDENTIFICATION
 *	  src/gausskernel/storage/access/common/printtup.cpp
 *
 * -------------------------------------------------------------------------
 */
#include "postgres.h"
#include "knl/knl_variable.h"

#include <cstring>

#include "access/printtup.h"
#include "access/transam.h"
#include "access/tableam.h"
#include "libpq/libpq.h"
#include "libpq/pqformat.h"
#include "pgstat.h"
#include "tcop/pquery.h"
#include "utils/builtins.h"
#include "utils/float.h"
#include "utils/lsyscache.h"
#include "utils/numeric.h"
#include "mb/pg_wchar.h"
#include "miscadmin.h"
#ifdef PGXC
#include "pgxc/pgxc.h"
#include "fmgr.h"
#endif
#include "distributelayer/streamProducer.h"
#include "executor/exec/execStream.h"
#include "access/heapam.h"
#include "catalog/pg_proc.h"
#include "access/datavec/vector.h"

static void printtup_startup(DestReceiver *self, int operation, TupleDesc typeinfo);
static void printtup_20(TupleTableSlot *slot, DestReceiver *self);
static void printtup_internal_20(TupleTableSlot *slot, DestReceiver *self);
static void printtup_shutdown(DestReceiver *self);
static void printtup_destroy(DestReceiver *self);

static void SendRowDescriptionCols_2(StringInfo buf, TupleDesc typeinfo, List *targetlist, int16 *formats);
static void SendRowDescriptionCols_3(StringInfo buf, TupleDesc typeinfo, List *targetlist, int16 *formats);
typedef struct PgRowDescCacheBuf {
    bool valid;
    int natts;
    TupleDesc typeinfo;
    List* targetlist;
    int num_formats;
    int16* formats_copy;
    uint8 msgtype;
    uint32 frontend_proto_major;
    StringInfoData buf;
} PgRowDescCacheBuf;

static void FreeRowDescriptionCache(PgRowDescCacheBuf *cache);
static bool RowDescriptionFormatsEqual(const PgRowDescCacheBuf *cache, TupleDesc typeinfo, int16 *formats);
static bool RowDescriptionCacheMatch(const PgRowDescCacheBuf *cache, TupleDesc typeinfo, List *targetlist,
    int16 *formats);
static void StoreRowDescriptionCache(CachedPlanSource *psrc, TupleDesc typeinfo, List *targetlist, int16 *formats,
    StringInfo buf);
static List* ResolveRowDescTargetList(CachedPlanSource *psrc, Portal portal);
static void writeString(StringInfo buf, const char *name, bool isWrite);
#ifndef ENABLE_MULTIPLE_NODES
static bool checkNeedUpperAndToUpper(char *dest, const char *source);
#endif

/* for stream send function */
static void printBroadCastTuple(TupleTableSlot *tuple, DestReceiver *self);
static void printLocalBroadCastTuple(TupleTableSlot *tuple, DestReceiver *self);
static void printRedistributeTuple(TupleTableSlot *tuple, DestReceiver *self);
static void printLocalRedistributeTuple(TupleTableSlot *tuple, DestReceiver *self);
static void printLocalRoundRobinTuple(TupleTableSlot *tuple, DestReceiver *self);
static void printHybridTuple(TupleTableSlot *tuple, DestReceiver *self);
static void printStreamShutdown(DestReceiver *self);
static void printStreamStartup(DestReceiver *self, int operation, TupleDesc typeinfo);
static void printBroadCastBatchCompress(VectorBatch *batch, DestReceiver *self);
static void printLocalBroadCastBatch(VectorBatch *batch, DestReceiver *self);
static void printRedistributeBatch(VectorBatch *batch, DestReceiver *self);
static void printLocalRedistributeBatch(VectorBatch *batch, DestReceiver *self);
static void printLocalRoundRobinBatch(VectorBatch *batch, DestReceiver *self);
#ifdef USE_SPQ
static void printRoundRobinTuple(TupleTableSlot *tuple, DestReceiver *self);
static void printRoundRobinBatch(VectorBatch *batch, DestReceiver *self);
static void printDMLTuple(TupleTableSlot *tuple, DestReceiver *self);
#endif
static void printHybridBatch(VectorBatch *batch, DestReceiver *self);
static void finalizeLocalStream(DestReceiver *self);

inline void AddCheckInfo(StringInfo buf);
inline MemoryContext changeToTmpContext(DestReceiver *self);

static inline bool get_fast_text_output_info(Oid atttypid, Oid* typoutput, bool* typisvarlena, bool* need_finfo)
{
    *need_finfo = false;
    switch (atttypid) {
        case INT1OID:
            *typoutput = F_INT1OUT;
            *typisvarlena = false;
            return true;
        case INT2OID:
            *typoutput = F_INT2OUT;
            *typisvarlena = false;
            return true;
        case INT4OID:
            *typoutput = F_INT4OUT;
            *typisvarlena = false;
            return true;
        case INT8OID:
            *typoutput = F_INT8OUT;
            *typisvarlena = false;
            return true;
        case FLOAT4OID:
            *typoutput = F_FLOAT4OUT;
            *typisvarlena = false;
            return true;
        case FLOAT8OID:
            *typoutput = F_FLOAT8OUT;
            *typisvarlena = false;
            return true;
        case BPCHAROID:
            *typoutput = F_BPCHAROUT;
            *typisvarlena = true;
            *need_finfo = u_sess->attr.attr_sql.dolphin;
            return true;
        case VARCHAROID:
        case NVARCHAR2OID:
            *typoutput = F_VARCHAROUT;
            *typisvarlena = true;
            return true;
        case NUMERICOID:
            *typoutput = F_NUMERIC_OUT;
            *typisvarlena = true;
            return true;
        case DATEOID:
            *typoutput = F_DATE_OUT;
            *typisvarlena = false;
            *need_finfo = u_sess->attr.attr_sql.dolphin;
            return true;
        case VECTOROID:
            *typoutput = F_VECTOR_OUT;
            *typisvarlena = true;
            return true;
        case TIMESTAMPOID:
            *typoutput = F_TIMESTAMP_OUT;
            *typisvarlena = false;
            return true;
        case TIMESTAMPTZOID:
            *typoutput = F_TIMESTAMPTZ_OUT;
            *typisvarlena = false;
            return true;
        default:
            return false;
    }
}

/* ----------------------------------------------------------------
 *		printtup / debugtup support
 * ----------------------------------------------------------------
 */
/* ----------------
 *		Private state for a printtup destination object
 *
 * NOTE: finfo is the lookup info for either typoutput or typsend, whichever
 * we are using for this column.
 * ----------------
 */
/*
 * @Description: Create destReciever for stream comm.
 *
 * @param[IN] dest: stream type.
 * @return DestReceiver
 */
DestReceiver *createStreamDestReceiver(CommandDest dest)
{
    streamReceiver *self = (streamReceiver *)palloc0(sizeof(streamReceiver));

    /* Assign data send function based on the stream type. */
    switch (dest) {
        case DestTupleBroadCast:
            self->pub.receiveSlot = printBroadCastTuple;
            break;

        case DestTupleLocalBroadCast:
            self->pub.receiveSlot = printLocalBroadCastTuple;
            break;

        case DestTupleRedistribute:
            self->pub.receiveSlot = printRedistributeTuple;
            break;

        case DestTupleLocalRedistribute:
            self->pub.receiveSlot = printLocalRedistributeTuple;
            break;

        case DestTupleLocalRoundRobin:
            self->pub.receiveSlot = printLocalRoundRobinTuple;
            break;

        case DestTupleHybrid:
            self->pub.receiveSlot = printHybridTuple;
            break;
#ifdef USE_SPQ
        case DestTupleDML:
            self->pub.receiveSlot = printDMLTuple;
            break;
        case DestTupleRoundRobin:
            self->pub.receiveSlot = printRoundRobinTuple;
            break;
        case DestBatchRoundRobin:
            self->pub.sendBatch = printRoundRobinBatch;
            break;
#endif
        case DestBatchBroadCast:
            self->pub.sendBatch = printBroadCastBatchCompress;
            break;

        case DestBatchLocalBroadCast:
            self->pub.sendBatch = printLocalBroadCastBatch;
            break;

        case DestBatchRedistribute:
            self->pub.sendBatch = printRedistributeBatch;
            break;

        case DestBatchLocalRedistribute:
            self->pub.sendBatch = printLocalRedistributeBatch;
            break;

        case DestBatchLocalRoundRobin:
            self->pub.sendBatch = printLocalRoundRobinBatch;
            break;

        case DestBatchHybrid:
            self->pub.sendBatch = printHybridBatch;
            break;

        default:
            Assert(false);
            break;
    }

    self->pub.rStartup = printStreamStartup;
    self->pub.rShutdown = printStreamShutdown;
    self->pub.rDestroy = printtup_destroy;
    self->pub.finalizeLocalStream = NULL;
    self->pub.mydest = dest;
    self->pub.tmpContext = NULL;

    return (DestReceiver *)self;
}

/*
 * @Description: Flush data in the buffer
 *
 * @param[IN] dest: dest receiver.
 * @return void
 */
static void printStreamShutdown(DestReceiver *self)
{
    streamReceiver *rec = (streamReceiver *)self;
    rec->arg->flushStream();
}

/*
 * @Description: Send a tuple by broadcast
 *
 * @param[IN] tuple: tuple to send.
 * @param[IN] dest: dest receiver.
 * @return void
 */
static void printBroadCastTuple(TupleTableSlot *tuple, DestReceiver *self)
{
    streamReceiver *rec = (streamReceiver *)self;
    rec->arg->broadCastStream(tuple, self);
}

/*
 * @Description: Send a tuple by local broadcast
 *
 * @param[IN] tuple: tuple to send.
 * @param[IN] dest: dest receiver.
 * @return void
 */
static void printLocalBroadCastTuple(TupleTableSlot *tuple, DestReceiver *self)
{
    streamReceiver *rec = (streamReceiver *)self;
    rec->arg->localBroadCastStream(tuple);
}

/*
 * @Description: Send a tuple by redistribute
 *
 * @param[IN] tuple: tuple to send.
 * @param[IN] dest: dest receiver.
 * @return void
 */
static void printRedistributeTuple(TupleTableSlot *tuple, DestReceiver *self)
{
    streamReceiver *rec = (streamReceiver *)self;
    rec->arg->redistributeStream(tuple, self);
}

/*
 * @Description: Send a tuple by local redistribute
 *
 * @param[IN] tuple: tuple to send.
 * @param[IN] dest: dest receiver.
 * @return void
 */
static void printLocalRedistributeTuple(TupleTableSlot *tuple, DestReceiver *self)
{
    streamReceiver *rec = (streamReceiver *)self;
    rec->arg->localRedistributeStream(tuple);
}

/*
 * @Description: Send a tuple by local roundrobin
 *
 * @param[IN] tuple: tuple to send.
 * @param[IN] dest: dest receiver.
 * @return void
 */
static void printLocalRoundRobinTuple(TupleTableSlot *tuple, DestReceiver *self)
{
    streamReceiver *rec = (streamReceiver *)self;
    rec->arg->localRoundRobinStream(tuple);
}

#ifdef USE_SPQ
/*
 * @Description: Send a tuple by roundrobin
 *
 * @param[IN] tuple: tuple to send.
 * @param[IN] dest: dest receiver.
 * @return void
 */
static void printRoundRobinTuple(TupleTableSlot *tuple, DestReceiver *self)
{
    streamReceiver *rec = (streamReceiver *)self;
    rec->arg->roundRobinStream(tuple, self);
}

/*
 * @Description: Send a tuple to write node
 *
 * @param[IN] tuple: tuple to send.
 * @param[IN] dest: dest receiver.
 * @return void
 */
static void printDMLTuple(TupleTableSlot *tuple, DestReceiver *self)
{
    streamReceiver *rec = (streamReceiver *)self;
    rec->arg->dmlStream(tuple, self);
}
#endif
/*
 * @Description: Send a tuple in hybrid ways, some data with special values
 *               shoule be sent in special way.
 *
 * @param[IN] tuple: tuple to send.
 * @param[IN] dest: dest receiver.
 * @return void
 */
static void printHybridTuple(TupleTableSlot *tuple, DestReceiver *self)
{
    streamReceiver *rec = (streamReceiver *)self;
    rec->arg->hybridStream(tuple, self);
}

/*
 * @Description: Send a batch by local broadcast
 *
 * @param[IN] batch: batch to send.
 * @param[IN] dest: dest receiver.
 * @return void
 */
static void printLocalBroadCastBatch(VectorBatch *batch, DestReceiver *self)
{
    streamReceiver *rec = (streamReceiver *)self;
    rec->arg->localBroadCastStream(batch);
}

/*
 * @Description: Send a batch by broadcast with compressed
 *
 * @param[IN] batch: batch to send.
 * @param[IN] dest: dest receiver.
 * @return void
 */
static void printBroadCastBatchCompress(VectorBatch *batch, DestReceiver *self)
{
    streamReceiver *rec = (streamReceiver *)self;
    rec->arg->broadCastStreamCompress(batch);
}

/*
 * @Description: Send a batch by redistribute
 *
 * @param[IN] batch: batch to send.
 * @param[IN] dest: dest receiver.
 * @return void
 */
static void printRedistributeBatch(VectorBatch *batch, DestReceiver *self)
{
    streamReceiver *rec = (streamReceiver *)self;
    rec->arg->redistributeStream(batch);
}

/*
 * @Description: Send a batch by local redistribute
 *
 * @param[IN] batch: batch to send.
 * @param[IN] dest: dest receiver.
 * @return void
 */
static void printLocalRedistributeBatch(VectorBatch *batch, DestReceiver *self)
{
    streamReceiver *rec = (streamReceiver *)self;
    rec->arg->localRedistributeStream(batch);
}

/*
 * @Description: Send a batch by local roundrobin
 *
 * @param[IN] batch: batch to send.
 * @param[IN] dest: dest receiver.
 * @return void
 */
static void printLocalRoundRobinBatch(VectorBatch *batch, DestReceiver *self)
{
    streamReceiver *rec = (streamReceiver *)self;
    rec->arg->localRoundRobinStream(batch);
}

/*
 * @Description: Send a batch by roundrobin
 *
 * @param[IN] batch: batch to send.
 * @param[IN] dest: dest receiver.
 * @return void
 */
#ifdef USE_SPQ
static void printRoundRobinBatch(VectorBatch *batch, DestReceiver *self)
{
    streamReceiver *rec = (streamReceiver *)self;
    rec->arg->roundRobinStream(batch);
}
#endif
/*
 * @Description: Send a batch in hybrid ways, some data with special values
 *               shoule be sent in special way.
 *
 * @param[IN] batch: batch to send.
 * @param[IN] dest: dest receiver.
 * @return void
 */
static void printHybridBatch(VectorBatch *batch, DestReceiver *self)
{
    streamReceiver *rec = (streamReceiver *)self;
    rec->arg->hybridStream(batch, self);
}

/*
 * @Description: Send a final signal to consumer for local stream
 *
 * @param[IN] dest: dest receiver.
 * @return void
 */
static void finalizeLocalStream(DestReceiver *self)
{
    streamReceiver *rec = (streamReceiver *)self;
    rec->arg->finalizeLocalStream();
}

static void printStreamStartup(DestReceiver *self, int operation, TupleDesc typeinfo)
{
    int i, res;
    int ndirection;

    streamReceiver *streamRec = (streamReceiver *)self;
    StreamProducer *arg = streamRec->arg;
    Portal portal = streamRec->portal;
    CachedPlanSource *psrc = ResolveRowDescPlanSource(portal);
    List *targetlist = ResolveRowDescTargetList(psrc, portal);

    /* create buffer to be used for all messages */
    initStringInfo(&streamRec->buf);

    ndirection = arg->getConnNum();
    StreamTransport **transport = arg->getTransport();
    /* Prepare a DataBatch message */
    for (i = 0; i < ndirection; i++) {
        if (arg->netSwitchDest(i)) {
            /*
             * If we are supposed to emit row descriptions, then send the tuple
             * descriptor of the tuples.
             */
            if (streamRec->sendDescrip)
                SendRowDescriptionMessage(&streamRec->buf,
                    typeinfo,
                    targetlist,
                    portal->formats,
                    psrc);
            res = pq_flush();
            if (res == EOF) {
                transport[i]->release();
            }
            arg->netStatusSave(i);
        }
    }
}

void SetStreamReceiverParams(DestReceiver *self, StreamProducer *arg, Portal portal)
{
    streamReceiver *myState = (streamReceiver *)self;

    Assert(myState->pub.mydest >= DestTupleBroadCast);

    myState->arg = arg;
    myState->portal = portal;
    myState->attrinfo = NULL;
    myState->nattrs = 0;
    myState->myinfo = NULL;
    myState->sendDescrip = false;

    if (STREAM_IS_LOCAL_NODE(arg->getParallelDesc().distriType))
        myState->pub.finalizeLocalStream = finalizeLocalStream;
}

/* ----------------
 *		Initialize: create a DestReceiver for printtup
 * ----------------
 */
DestReceiver *printtup_create_DR(CommandDest dest)
{
    DR_printtup *self = (DR_printtup *)palloc0(sizeof(DR_printtup));

    if (StreamTopConsumerAmI())
        self->pub.receiveSlot = printtupStream;
    else
        self->pub.receiveSlot = printtup; /* might get changed later */

    self->pub.sendBatch = printBatch;
    self->pub.rStartup = printtup_startup;
    self->pub.rShutdown = printtup_shutdown;
    self->pub.rDestroy = printtup_destroy;
    self->pub.sendRowDesc = SendRowDescriptionMessage;
    self->pub.finalizeLocalStream = NULL;
    self->pub.mydest = dest;
    self->pub.tmpContext = NULL;

    /*
     * Send T message automatically if DestRemote, but not if
     * DestRemoteExecute
     */
    self->sendDescrip = (dest == DestRemote);

    self->attrinfo = NULL;
    self->nattrs = 0;
    self->myinfo = NULL;
    self->formats = NULL;

    return (DestReceiver *)self;
}

/*
 * Set parameters for a DestRemote (or DestRemoteExecute) receiver
 */
void SetRemoteDestReceiverParams(DestReceiver *self, Portal portal)
{
    DR_printtup *myState = (DR_printtup *)self;

    Assert(myState->pub.mydest == DestRemote || myState->pub.mydest == DestRemoteExecute);

    myState->portal = portal;

    if (PG_PROTOCOL_MAJOR(FrontendProtocol) < 3) {
        /*
         * In protocol 2.0 the Bind message does not exist, so there is no way
         * for the columns to have different print formats; it's sufficient to
         * look at the first one.
         */
        if (portal->formats && portal->formats[0] != 0)
            myState->pub.receiveSlot = printtup_internal_20;
        else
            myState->pub.receiveSlot = printtup_20;
    } else if (IsConnFromApp() && !IS_SPQ_RUNNING &&
        myState->pub.receiveSlot == printtupStream && portal->tupDesc != NULL && portal->formats != NULL) {
        /*
         * Protocol 3 introduced Bind result formats; printtupStream is text-only.
         * Select printtup once per receiver to honor mixed formats and re-encode
         * text DataRows for binary output. It also rejects invalid format codes.
         * Keep internal connections and SPQ unchanged.
         */
        for (int i = 0; i < portal->tupDesc->natts; i++) {
            if (portal->formats[i] != 0) {
                myState->pub.receiveSlot = printtup;
                break;
            }
        }
    }
}

#ifdef USE_SPQ
void assembleSpqStreamMessage(TupleTableSlot *slot, DestReceiver *self, StringInfo buf)
{
    TupleDesc typeinfo = slot->tts_tupleDescriptor;
    MinimalTuple tuple;

    StreamTimeSerilizeStart(t_thrd.pgxc_cxt.GlobalNetInstr);

    Assert(buf->len == 0);
    /*
     * Prepare a DataRow message
     */
    buf->cursor = 'D';
    if (slot->tts_mintuple) {
        tuple = slot->tts_mintuple;
    } else {
        /* Make sure the tuple is fully deconstructed */
        tableam_tslot_getallattrs(slot);

        MemoryContext old_context = changeToTmpContext(self);

        tuple = heap_form_minimal_tuple(typeinfo, slot->tts_values, slot->tts_isnull, nullptr);

        (void)MemoryContextSwitchTo(old_context);
    }
    pq_sendbytes(buf, (char*)tuple, tuple->t_len);

    StreamTimeSerilizeEnd(t_thrd.pgxc_cxt.GlobalNetInstr);
}
void spq_printtupRemoteTuple(TupleTableSlot *slot, DestReceiver *self)
{
    TupleDesc typeinfo = slot->tts_tupleDescriptor;
    DR_printtup *myState = (DR_printtup *)self;
    StringInfo buf = &myState->buf;
    MinimalTuple tuple;

    StreamTimeSerilizeStart(t_thrd.pgxc_cxt.GlobalNetInstr);

    MemoryContext old_context = changeToTmpContext(self);
    /*
         * Prepare a DataRow message
     */
    pq_beginmessage_reuse(buf, 'D');
    if (slot->tts_mintuple) {
        tuple = slot->tts_mintuple;
    } else {
        /* Make sure the tuple is fully deconstructed */
        tableam_tslot_getallattrs(slot);
        tuple = heap_form_minimal_tuple(typeinfo, slot->tts_values, slot->tts_isnull, nullptr);
    }
    pq_sendbytes(buf, (char*)tuple, tuple->t_len);

    (void)MemoryContextSwitchTo(old_context);
    StreamTimeSerilizeEnd(t_thrd.pgxc_cxt.GlobalNetInstr);

    AddCheckInfo(buf);
    pq_endmessage_reuse(buf);
}

void SetRemoteDestTupleReceiverParams(DestReceiver *self)
{
    DR_printtup *myState = (DR_printtup *)self;
    Assert(myState->pub.mydest == DestRemote);
    Assert(myState->pub.receiveSlot == printtupStream);

    myState->pub.receiveSlot = spq_printtupRemoteTuple;
}
#endif

static void printtup_startup(DestReceiver *self, int operation, TupleDesc typeinfo)
{
    DR_printtup *myState = (DR_printtup *)self;
    Portal portal = myState->portal;
    CachedPlanSource *psrc = ResolveRowDescPlanSource(portal);

    /* create buffer to be used for all messages */
    initStringInfo(&myState->buf);

    if (PG_PROTOCOL_MAJOR(FrontendProtocol) < 3) {
        /*
         * Send portal name to frontend (obsolete cruft, gone in proto 3.0)
         *
         * If portal name not specified, use "blank" portal.
         */
        const char *portalName = portal->name;

        if (portalName == nullptr || portalName[0] == '\0') {
            portalName = "blank";
        }

        pq_puttextmessage('P', portalName);
    }

    /*
     * If we are supposed to emit row descriptions, then send the tuple
     * descriptor of the tuples.
     */
    if (myState->sendDescrip)
        SendRowDescriptionMessage(&myState->buf,
            typeinfo,
            ResolveRowDescTargetList(psrc, portal),
            portal->formats,
            psrc);

    /* ----------------
     * We could set up the derived attr info at this time, but we postpone it
     * until the first call of printtup, for 2 reasons:
     * 1. We don't waste time (compared to the old way) if there are no
     *	  tuples at all to output.
     * 2. Checking in printtup allows us to handle the case that the tuples
     *	  change type midway through (although this probably can't happen in
     *	  the current executor).
     * ----------------
     */
}

/*
 * SendRowDescriptionMessage --- send a RowDescription message to the frontend
 *
 * Notes: the TupleDesc has typically been manufactured by ExecTypeFromTL()
 * or some similar function; it does not contain a full set of fields.
 * The targetlist will be NIL when executing a utility function that does
 * not have a plan.  If the targetlist isn't NIL then it is a Query node's
 * targetlist; it is up to us to ignore resjunk columns in it.	The formats[]
 * array pointer might be NULL (if we are doing Describe on a prepared stmt);
 * send zeroes for the format codes in that case.
 */
void SendRowDescriptionMessage(StringInfo buf, TupleDesc typeinfo, List *targetlist, int16 *formats,
    CachedPlanSource *psrc)
{
    int natts = typeinfo->natts;
    int proto = PG_PROTOCOL_MAJOR(FrontendProtocol);
    PgRowDescCacheBuf *cache = NULL;

    if (psrc != NULL && psrc->describe_buf_context != NULL) {
        cache = (PgRowDescCacheBuf *)psrc->row_desc_bufs[ROW_DESC_CACHE_PROTOCOL_A];
    }

    if (RowDescriptionCacheMatch(cache, typeinfo, targetlist, formats)) {
        pgstat_report_rowdesc_cache_hit(ROW_DESC_CACHE_PROTOCOL_A);
        (void)pq_putmessage(cache->msgtype, cache->buf.data, cache->buf.len);
        return;
    }

    /* tuple descriptor message type */
    pq_beginmessage_reuse(buf, 'T');
    /* # of attrs in tuples */
    pq_sendint16(buf, natts);

    if (proto >= 3) {
        SendRowDescriptionCols_3(buf, typeinfo, targetlist, formats);
    } else {
        SendRowDescriptionCols_2(buf, typeinfo, targetlist, formats);
    }

    if (psrc != NULL && psrc->describe_buf_context != NULL) {
        StoreRowDescriptionCache(psrc, typeinfo, targetlist, formats, buf);
    }

    pq_endmessage_reuse(buf);
}

static bool RowDescriptionFormatsEqual(const PgRowDescCacheBuf *cache, TupleDesc typeinfo, int16 *formats)
{
    int format_count = (formats == NULL) ? 0 : typeinfo->natts;

    if (cache->num_formats != format_count) {
        return false;
    }

    if (format_count == 0) {
        return true;
    }

    return memcmp(cache->formats_copy, formats, sizeof(int16) * format_count) == 0;
}

static bool RowDescriptionCacheMatch(const PgRowDescCacheBuf *cache, TupleDesc typeinfo, List *targetlist,
    int16 *formats)
{
    if (cache == NULL || !cache->valid || cache->buf.data == NULL) {
        return false;
    }

    if (cache->typeinfo != typeinfo || cache->targetlist != targetlist || cache->natts != typeinfo->natts ||
        cache->frontend_proto_major != PG_PROTOCOL_MAJOR(FrontendProtocol)) {
        return false;
    }

    return RowDescriptionFormatsEqual(cache, typeinfo, formats);
}

static void FreeRowDescriptionCache(PgRowDescCacheBuf *cache)
{
    if (cache == NULL) {
        return;
    }

    pfree_ext(cache->buf.data);
    pfree_ext(cache->formats_copy);
    pfree(cache);
}

static void StoreRowDescriptionCache(CachedPlanSource *psrc, TupleDesc typeinfo, List *targetlist, int16 *formats,
    StringInfo buf)
{
    PgRowDescCacheBuf *cache = NULL;
    MemoryContext old_context = NULL;
    int format_count = (formats == NULL) ? 0 : typeinfo->natts;

    FreeRowDescriptionCache((PgRowDescCacheBuf *)psrc->row_desc_bufs[ROW_DESC_CACHE_PROTOCOL_A]);
    psrc->row_desc_bufs[ROW_DESC_CACHE_PROTOCOL_A] = NULL;

    old_context = MemoryContextSwitchTo(psrc->describe_buf_context);
    cache = (PgRowDescCacheBuf *)palloc0(sizeof(PgRowDescCacheBuf));
    initStringInfo(&cache->buf);
    appendBinaryStringInfoNT(&cache->buf, buf->data, buf->len);
    cache->valid = true;
    cache->typeinfo = typeinfo;
    cache->targetlist = targetlist;
    cache->natts = typeinfo->natts;
    cache->num_formats = format_count;
    cache->msgtype = buf->cursor;
    cache->frontend_proto_major = PG_PROTOCOL_MAJOR(FrontendProtocol);
    if (format_count > 0) {
        cache->formats_copy = (int16 *)palloc(sizeof(int16) * format_count);
        errno_t rc = memcpy_s(
            cache->formats_copy, sizeof(int16) * format_count, formats, sizeof(int16) * format_count);
        securec_check(rc, "\0", "\0");
    }
    psrc->row_desc_bufs[ROW_DESC_CACHE_PROTOCOL_A] = cache;
    MemoryContextSwitchTo(old_context);

    pgstat_report_rowdesc_cache_store(ROW_DESC_CACHE_PROTOCOL_A);
}

static List* ResolveRowDescTargetList(CachedPlanSource *psrc, Portal portal)
{
    if (psrc != NULL) {
        return CachedPlanGetTargetList(psrc);
    }

    return portal == NULL ? NIL : FetchPortalTargetList(portal);
}

/*
 * Send description for each column when using v3+ protocol
 */
static void SendRowDescriptionCols_3(StringInfo buf, TupleDesc typeinfo, List *targetlist, int16 *formats)
{
    FormData_pg_attribute *attrs = typeinfo->attrs;
    int natts = typeinfo->natts;
    int i;
    ListCell *tlist_item = list_head(targetlist);
    int typenameLen = 0;

    /*
     * Preallocate memory for the entire message to be sent. That allows to
     * use the significantly faster inline pqformat.h functions and to avoid
     * reallocations.
     *
     * Have to overestimate the size of the column-names, to account for
     * character set overhead.
     */
    if (IsConnFromCoord())
        typenameLen = (2 * NAMEDATALEN + 1) * MAX_CONVERSION_GROWTH;

    enlargeStringInfo(buf, (NAMEDATALEN * MAX_CONVERSION_GROWTH /* attname */
                            + sizeof(Oid)                       /* resorigtbl */
                            + sizeof(AttrNumber)                /* resorigcol */
                            + sizeof(Oid)                       /* atttypid */
                            + sizeof(int16)                     /* attlen */
                            + sizeof(int32)                     /* attypmod */
                            + typenameLen                       /* typename */
                            + sizeof(int16)                     /* format */
                            ) * natts);

    for (i = 0; i < natts; ++i) {
        Oid atttypid = attrs[i].atttypid;
        int32 atttypmod = attrs[i].atttypmod;
        if (IsClientLogicType(atttypid) && atttypmod == -1) {
            elog(DEBUG1, "client logic without original type is sent to client");
        }

        writeString(buf, NameStr(attrs[i].attname), true);

#ifdef PGXC
        /*
         * for analyze global stats, because DN will send sample rows to CN,
         * if we encounter droped columns, we should send it to CN. but atttypid of dropped column
         * is invalid in pg_attribute, it will generate error, so we should do special process for the reason.
         */
        if (IsConnFromCoord() && attrs[i].attisdropped)
            atttypid = UNKNOWNOID;
#endif

        /* column ID info appears in protocol 3.0 and up */
        /* Do we have a non-resjunk tlist item? */
        while (tlist_item &&
#ifdef STREAMPLAN
               !StreamTopConsumerAmI() && !StreamThreadAmI() &&
#endif
               ((TargetEntry *)lfirst(tlist_item))->resjunk)
            tlist_item = lnext(tlist_item);
        if (tlist_item != NULL) {
            TargetEntry *tle = (TargetEntry *)lfirst(tlist_item);

            pq_writeint32(buf, tle->resorigtbl);
            pq_writeint16(buf, tle->resorigcol);
            tlist_item = lnext(tlist_item);
        } else {
            /* No info available, so send zeroes */
            pq_writeint32(buf, 0);
            pq_writeint16(buf, 0);
        }

        /* If column is a domain, send the base type and typmod instead */
        atttypid = getBaseTypeAndTypmod(atttypid, &atttypmod);
        pq_writeint32(buf, atttypid);
        pq_writeint16(buf, attrs[i].attlen);
        /* typmod appears in protocol 2.0 and up */
        pq_writeint32(buf, atttypmod);

        /*
         * Send the type name from a openGauss backend node.
         * This preserves from OID inconsistencies as architecture is shared nothing.
         */
        /* Description: unified cn/dn cn/client  tupledesc data format under normal type. */
        if ((IsConnFromCoord() || IS_SPQ_EXECUTOR) && atttypid >= FirstBootstrapObjectId) {
            char *typenameVar;
            typenameVar = get_typename_with_namespace(atttypid);
            pq_writestring(buf, typenameVar);
        }

        /* format info appears in protocol 3.0 and up */
        if (formats != NULL)
            pq_writeint16(buf, formats[i]);
        else
            pq_writeint16(buf, 0);
    }
}

/*
 * Send description for each column when using v2 protocol
 */
static void SendRowDescriptionCols_2(StringInfo buf, TupleDesc typeinfo, List *targetlist, int16 *formats)
{
    FormData_pg_attribute *attrs = typeinfo->attrs;
    int natts = typeinfo->natts;
    int i;

    for (i = 0; i < natts; ++i) {
        Oid atttypid = attrs[i].atttypid;
        int32 atttypmod = attrs[i].atttypmod;

        writeString(buf, NameStr(attrs[i].attname), false);

#ifdef PGXC
        /*
         * for analyze global stats, because DN will send sample rows to CN,
         * if we encounter droped columns, we should send it to CN. but atttypid of dropped column
         * is invalid in pg_attribute, it will generate error, so we should do special process for the reason.
         */
        if (IsConnFromCoord() && attrs[i].attisdropped)
            atttypid = UNKNOWNOID;
#endif

        /* If column is a domain, send the base type and typmod instead */
        atttypid = getBaseTypeAndTypmod(atttypid, &atttypmod);
        pq_sendint32(buf, atttypid);
        pq_sendint16(buf, attrs[i].attlen);
        /* typmod appears in protocol 2.0 and up */
        pq_sendint32(buf, atttypmod);

        /*
         * Send the type name from a openGauss backend node.
         * This preserves from OID inconsistencies as architecture is shared nothing.
         */
        /* Description: unified cn/dn cn/client  tupledesc data format under normal type. */
        if ((IsConnFromCoord() || IS_SPQ_EXECUTOR) && atttypid >= FirstBootstrapObjectId) {
            char *typenameVar = "";
            typenameVar = get_typename_with_namespace(atttypid);
            pq_sendstring(buf, typenameVar);
        }
    }
}

/*
 * Using pq_writestring in SendRowDescriptionCols_3 and pq_sendstring in SendRowDescriptionCols_2.
 */
static void writeString(StringInfo buf, const char *name, bool isWrite)
{
    char *res = (char *)name;

#ifndef ENABLE_MULTIPLE_NODES
    /*
     * Uppercasing attribute name only works in ORA compatibility mode and centralized environment.
     * If the letters is all lowercase, return the result after converting to uppercase.
     */
    char objectNameUppercase[NAMEDATALEN] = {'\0'};
    if (u_sess->attr.attr_sql.sql_compatibility == A_FORMAT && u_sess->attr.attr_sql.uppercase_attribute_name &&
        checkNeedUpperAndToUpper(objectNameUppercase, name)) {
        res = objectNameUppercase;
    }
#endif

    if (likely(isWrite)) {
        pq_writestring(buf, res);
    } else {
        pq_sendstring(buf, res);
    }
}

#ifndef ENABLE_MULTIPLE_NODES
/*
 * Check whether the letters is all lowercase. If yes, then needUpper is true.
 * Use dest to save the result after converting to uppercase.
 */
static bool checkNeedUpperAndToUpper(char *dest, const char *source)
{
    size_t i = 0;
    bool needUpper = true;
    while (*source != '\0') {
        int mblen = pg_mblen(source);
        /*
         * If mblen == 1, then need to further determine whether this single-byte character is an uppercase letter.
         * Otherwise, copy directly from source to dest.
         */
        if (mblen == 1) {
            /* this single-byte character is an uppercase letter, do not need upper. */
            if (unlikely(isupper(*source))) {
                needUpper = false;
                break;
            }
            dest[i++] = toupper(*source++);
        } else {
            for (int j = 0; j < mblen; j++) {
                dest[i++] = *source++;
            }
        }
    }
    dest[i] = '\0';
    return needUpper;
}
#endif

/*
 * Get the lookup info that printtup() needs
 */
static void printtup_prepare_info(DR_printtup *myState, TupleDesc typeinfo, int numAttrs)
{
    int16 *formats = myState->portal != NULL ? myState->portal->formats : myState->formats;
    int i;

    /* get rid of any old data */
    if (myState->myinfo != NULL) {
        pfree(myState->myinfo);
    }
    myState->myinfo = NULL;

    myState->attrinfo = typeinfo;
    myState->nattrs = numAttrs;
    myState->has_binary_format = false;
    if (numAttrs <= 0) {
        return;
    }

    if (myState->portal != NULL && myState->portal->tupDesc != NULL) {
#ifdef USE_ASSERT_CHECKING
        Assert(numAttrs <= myState->portal->tupDesc->natts);
#else
        if (numAttrs > myState->portal->tupDesc->natts) {
            ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
                    errmsg("num attrs from DN is %d, mismatch num attrs %d in portal", numAttrs, myState->portal->tupDesc->natts)));
        }
#endif
    }

    myState->myinfo = (PrinttupAttrInfo *)palloc0(numAttrs * sizeof(PrinttupAttrInfo));

    for (i = 0; i < numAttrs; i++) {
        PrinttupAttrInfo *thisState = myState->myinfo + i;
        int16 format = (formats ? formats[i] : 0);

        /*
         * for analyze global stats, because DN will send sample rows to CN,
         * if we encounter droped columns, we should send it to CN. but atttypid of dropped column
         * is invalid in pg_attribute, it will generate error, so we should do special process for the reason.
         */
        if (typeinfo->attrs[i].attisdropped) {
            typeinfo->attrs[i].atttypid = UNKNOWNOID;
        }

        /* cache per-column constants once, to avoid re-reading TupleDesc in the per-row hot loop */
        thisState->attisdropped = typeinfo->attrs[i].attisdropped;
        thisState->is_anyarray = (typeinfo->attrs[i].atttypid == ANYARRAYOID);
        if (format != 0) {
            myState->has_binary_format = true;
        }

        thisState->format = format;
        if (format == 0) {
            bool need_finfo = false;

            if (!get_fast_text_output_info(typeinfo->attrs[i].atttypid, &thisState->typoutput,
                &thisState->typisvarlena, &need_finfo)) {
                getTypeOutputInfo(typeinfo->attrs[i].atttypid, &thisState->typoutput, &thisState->typisvarlena);
                need_finfo = true;
            }
            /*
             * Protocol 2 text output always uses OutputFunctionCall().
             */
            if (need_finfo || myState->pub.receiveSlot == printtup_20) {
                fmgr_info(thisState->typoutput, &thisState->finfo);
            }
            thisState->encoding = get_valid_charset_by_collation(typeinfo->attrs[i].attcollation);
            construct_conversion_fmgr_info(
                thisState->encoding, u_sess->mb_cxt.ClientEncoding->encoding, (void*)&thisState->convert_finfo);
        } else if (format == 1) {
            getTypeBinaryOutputInfo(typeinfo->attrs[i].atttypid, &thisState->typsend, &thisState->typisvarlena);
            fmgr_info(thisState->typsend, &thisState->finfo);
            thisState->encoding = PG_INVALID_ENCODING; // just initialize, should not be used
            thisState->convert_finfo.fn_oid = InvalidOid;
        } else {
            ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE), errmsg("unsupported format code: %d", format)));
        }
    }
}

/*
 * Get the lookup info that printtup() needs
 * this function mainly to tackle junk field
 */
static void printtup_prepare_info_for_stream(DR_printtup *myState, TupleDesc typeinfo, int numAttrs)
{
    int i;

    /* get rid of any old data */
    if (myState->myinfo != NULL) {
        pfree(myState->myinfo);
    }
    myState->myinfo = NULL;

    myState->attrinfo = typeinfo;
    myState->nattrs = numAttrs;
    if (numAttrs <= 0) {
        return;
    }

    myState->myinfo = (PrinttupAttrInfo *)palloc0(numAttrs * sizeof(PrinttupAttrInfo));

    /* let's say for stream thread only support format = 0; */
    for (i = 0; i < numAttrs; i++) {
        PrinttupAttrInfo *thisState = myState->myinfo + i;
        thisState->format = 0;
        getTypeOutputInfo(typeinfo->attrs[i].atttypid, &thisState->typoutput, &thisState->typisvarlena);
        fmgr_info(thisState->typoutput, &thisState->finfo);
        thisState->encoding = get_valid_charset_by_collation(typeinfo->attrs[i].attcollation);
        construct_conversion_fmgr_info(
            thisState->encoding, u_sess->mb_cxt.ClientEncoding->encoding, (void*)&thisState->convert_finfo);
    }
}

inline MemoryContext changeToTmpContext(DestReceiver *self)
{
    MemoryContext old_context = CurrentMemoryContext;
    if (self->tmpContext != NULL) {
        old_context = MemoryContextSwitchTo(self->tmpContext);
    }
    return old_context;
}

void assembleStreamMessage(TupleTableSlot *slot, DestReceiver *self, StringInfo buf)
{
#ifdef USE_SPQ
    if (IS_SPQ_RUNNING) {
        return assembleSpqStreamMessage(slot, self, buf);
    }
#endif
    TupleDesc typeinfo = slot->tts_tupleDescriptor;
    DR_printtup *myState = (DR_printtup *)self;
    int natts = typeinfo->natts;
    int i;

    StreamTimeSerilizeStart(t_thrd.pgxc_cxt.GlobalNetInstr);
    if (slot->tts_dataRow) {
        Assert(buf->len == 0);

        /*
         * Prepare a DataRow message
         */
        buf->cursor = 'D';
        pq_sendbytes(buf, slot->tts_dataRow, slot->tts_dataLen);
    } else {
        /* Set or update my derived attribute info, if needed */
        if (myState->attrinfo != typeinfo || myState->nattrs != natts)
            printtup_prepare_info_for_stream(myState, typeinfo, natts);

        /* Make sure the tuple is fully deconstructed */
        tableam_tslot_getallattrs(slot);

        MemoryContext old_context = changeToTmpContext(self);

        /* Prepare a DataRow message */
        Assert(buf->len == 0);
        buf->cursor = 'D';
        pq_sendint16(buf, natts);

        /*
         * send the attributes of this tuple
         */
        for (i = 0; i < natts; ++i) {
            PrinttupAttrInfo *thisState = myState->myinfo + i;
            Datum origattr = slot->tts_values[i];
            Datum attr = static_cast<uintptr_t>(0);

            if (slot->tts_isnull[i]) {
                pq_sendint32(buf, (uint32)-1);
                continue;
            }

            /*
             * If we have a toasted datum, forcibly detoast it here to avoid
             * memory leakage inside the type's output routine.
             */
            if (thisState->typisvarlena)
                attr = PointerGetDatum(PG_DETOAST_DATUM(origattr));
            else
                attr = origattr;

            if (thisState->format == 0) {
                /* Text output */
                char* outputstr = nullptr;

                outputstr = OutputFunctionCall(&thisState->finfo, attr);
                pq_sendcountedtext(buf, outputstr, strlen(outputstr), false);
                pfree(outputstr);
            } else {
                /* Binary output */
                bytea *outputbytes = NULL;

                outputbytes = SendFunctionCall(&thisState->finfo, attr);
                pq_sendint32(buf, VARSIZE(outputbytes) - VARHDRSZ);
                pq_sendbytes(buf, VARDATA(outputbytes), VARSIZE(outputbytes) - VARHDRSZ);
                pfree(outputbytes);
            }

            /* Clean up detoasted copy, if any */
            if (DatumGetPointer(attr) != DatumGetPointer(origattr))
                pfree(DatumGetPointer(attr));
        }

        (void)MemoryContextSwitchTo(old_context);
    }

    StreamTimeSerilizeEnd(t_thrd.pgxc_cxt.GlobalNetInstr);
}

/* ----------------
 *		printtup for stream--- print a stream tuple in protocol 3.0
 * ----------------
 */
void printtupStream(TupleTableSlot *slot, DestReceiver *self)
{
    TupleDesc typeinfo = slot->tts_tupleDescriptor;
    DR_printtup *myState = (DR_printtup *)self;
    StringInfo buf = &myState->buf;
    int natts = typeinfo->natts;
    int i;

    StreamTimeSerilizeStart(t_thrd.pgxc_cxt.GlobalNetInstr);

#ifdef PGXC
    /*
     * If we are having DataRow-based tuple we do not have to encode attribute
     * values, just send over the DataRow message as we received it from the
     * Datanode
     */
    if (slot->tts_dataRow) {
        pq_beginmessage_reuse(buf, 'D');
        appendBinaryStringInfo(buf, slot->tts_dataRow, slot->tts_dataLen);
        AddCheckInfo(buf);
        pq_endmessage_reuse(buf);
        StreamTimeSerilizeEnd(t_thrd.pgxc_cxt.GlobalNetInstr);
        return;
    }
#endif
    /* Set or update my derived attribute info, if needed */
    if (myState->attrinfo != typeinfo || myState->nattrs != natts)
        printtup_prepare_info_for_stream(myState, typeinfo, natts);

    /* Make sure the tuple is fully deconstructed */
    tableam_tslot_getallattrs(slot);

    MemoryContext old_context = changeToTmpContext(self);
    /*
     * Prepare a DataRow message
     */
    pq_beginmessage_reuse(buf, 'D');

    pq_sendint16(buf, natts);

    /*
     * send the attributes of this tuple
     */
    for (i = 0; i < natts; ++i) {
        PrinttupAttrInfo *thisState = myState->myinfo + i;
        Datum origattr = slot->tts_values[i];
        Datum attr = static_cast<uintptr_t>(0);

        if (slot->tts_isnull[i]) {
            pq_sendint32(buf, (uint32)-1);
            continue;
        }

        /*
         * If we have a toasted datum, forcibly detoast it here to avoid
         * memory leakage inside the type's output routine.
         */
        if (thisState->typisvarlena)
            attr = PointerGetDatum(PG_DETOAST_DATUM(origattr));
        else
            attr = origattr;

        if (thisState->format == 0) {
            /* Text output */
            char* outputstr = nullptr;
#ifndef ENABLE_MULTIPLE_NODES
            t_thrd.xact_cxt.callPrint = true;
#endif
            outputstr = OutputFunctionCall(&thisState->finfo, attr);
            pq_sendcountedtext(buf, outputstr, strlen(outputstr), false);
            pfree(outputstr);
#ifndef ENABLE_MULTIPLE_NODES
            t_thrd.xact_cxt.callPrint = false;
#endif
        } else {
            /* Binary output */
            bytea* outputbytes = NULL;

            outputbytes = SendFunctionCall(&thisState->finfo, attr);
            pq_sendint32(buf, VARSIZE(outputbytes) - VARHDRSZ);
            pq_sendbytes(buf, VARDATA(outputbytes), VARSIZE(outputbytes) - VARHDRSZ);
            pfree(outputbytes);
        }

        /* Clean up detoasted copy, if any */
        if (DatumGetPointer(attr) != DatumGetPointer(origattr))
            pfree(DatumGetPointer(attr));
    }

    (void)MemoryContextSwitchTo(old_context);
    StreamTimeSerilizeEnd(t_thrd.pgxc_cxt.GlobalNetInstr);

    AddCheckInfo(buf);
    pq_endmessage_reuse(buf);
}

/* ----------------
 *		printtup --- print a tuple in protocol 3.0
 * ----------------
 */
void printBatch(VectorBatch *batch, DestReceiver *self)
{
    DR_printtup *myState = (DR_printtup *)self;
    StringInfo buf = &myState->buf;
    pq_beginmessage_reuse(buf, 'B');
    batch->SerializeWithLZ4Compress(buf);
    AddCheckInfo(buf);
    pq_endmessage_reuse(buf);
}

static inline bool check_need_free_varchar_output(
    const char* str, const knl_u_utils_guc_cold_context* guc_cold)
{
    return ((char*)str == guc_cold->varcharoutput_buffer);
}
static inline bool check_need_free_numeric_output(
    const char* str, const knl_u_utils_guc_cold_context* guc_cold)
{
    return ((char*)str == guc_cold->numericoutput_buffer);
}

// print a tuple in protocol 3.0
void printtup(TupleTableSlot *slot, DestReceiver *self)
{
    TupleDesc typeinfo = slot->tts_tupleDescriptor;
    DR_printtup *myState = (DR_printtup *)self;
    knl_u_utils_guc_cold_context* guc_cold = u_sess->utils_cxt.guc_cold;
    StringInfo buf = &myState->buf;
    int natts = typeinfo->natts;
    int i;
    bool need_free = false;
    /* just as we define in backend/commands/analyze.cpp */
#define WIDTH_THRESHOLD 1024

    if (unlikely(guc_cold == NULL)) {
        guc_cold = knl_u_utils_guc_cold_ensure(&u_sess->utils_cxt);
    }

    /* Set or update my derived attribute info, if needed */
    if (myState->attrinfo != typeinfo || myState->nattrs != natts)
        printtup_prepare_info(myState, typeinfo, natts);

#ifdef PGXC

    /*
     * The datanodes would have sent all attributes in TEXT form. But
     * if the client has asked for any attribute to be sent in a binary format,
     * then we must decode the datarow and send every attribute in the format
     * that the client has asked for. Otherwise its ok to just forward the
     * datarow as it is.
     *
     * The format codes are per-result-set constants and have already been folded
     * into myState->has_binary_format by printtup_prepare_info, so there is no
     * need to scan all attributes again on every row.
     */
    if (slot->tts_dataRow != NULL && (pg_get_client_encoding() == GetDatabaseEncoding()) &&
        !myState->has_binary_format) {
        pq_beginmessage_reuse(buf, 'D');
        appendBinaryStringInfo(buf, slot->tts_dataRow, slot->tts_dataLen);
        AddCheckInfo(buf);
        pq_endmessage_reuse(buf);
        return;
    }
#endif

    /* Make sure the tuple is fully deconstructed */
    tableam_tslot_getallattrs(slot);

    MemoryContext old_context = changeToTmpContext(self);
    /*
     * Prepare a DataRow message
     */
    pq_beginmessage_reuse(buf, 'D');

    pq_sendint16(buf, natts);

    /*
     * send the attributes of this tuple
     */
    for (i = 0; i < natts; ++i) {
        PrinttupAttrInfo *thisState = myState->myinfo + i;
        Datum attr = slot->tts_values[i];

        /*
         * skip null value attribute,
         * we need to skip the droped columns for analyze global stats.
         */
        if (slot->tts_isnull[i] || thisState->attisdropped) {
            pq_sendint32(buf, (uint32)-1);
            continue;
        }

        if (thisState->is_anyarray && slot->tts_dataRow != NULL) {
            /*
             * For ANYARRAY type, the not null DataRow-based tuple indicates the value in
             * attr had been converted to CSTRING type previously by using anyarray_out.
             * just send over the DataRow message as we received it.
             */
            pq_sendcountedtext_printtup(buf, (char *)attr, strlen((char *)attr), thisState->encoding, (void*)&thisState->convert_finfo);
        } else {
            if (thisState->format == 0) {
                /* Text output */
                char* outputstr = nullptr;
#ifndef ENABLE_MULTIPLE_NODES
                t_thrd.xact_cxt.callPrint = true;
#endif
                need_free = false;
                switch (thisState->typoutput) {
                    case F_INT1OUT: {
                        outputstr = guc_cold->int4output_buffer;
                        pg_ctoa(DatumGetUInt8(attr), outputstr);
#ifndef ENABLE_MULTIPLE_NODES
                        t_thrd.xact_cxt.callPrint = false;
#endif
                        pq_sendcountedtext_printtup(buf, outputstr, std::strlen(outputstr), thisState->encoding,
                                                    (void *)&thisState->convert_finfo);
                        continue;
                    }
                    case F_INT2OUT: {
                        outputstr = guc_cold->int4output_buffer;
                        pg_itoa(DatumGetInt16(attr), outputstr);
#ifndef ENABLE_MULTIPLE_NODES
                        t_thrd.xact_cxt.callPrint = false;
#endif
                        pq_sendcountedtext_printtup(buf, outputstr, std::strlen(outputstr), thisState->encoding,
                                                    (void *)&thisState->convert_finfo);
                        continue;
                    }
                    case F_INT4OUT: {
                        outputstr = guc_cold->int4output_buffer;
                        int length = 0;
                        pg_ltoa(DatumGetInt32(attr), outputstr, &length);
#ifndef ENABLE_MULTIPLE_NODES
                        t_thrd.xact_cxt.callPrint = false;
#endif
                        pq_sendcountedtext_printtup(buf, outputstr, length, thisState->encoding,
                                                    (void *)&thisState->convert_finfo);
                        continue;
                    }
                    case F_INT8OUT: {
                        outputstr = guc_cold->int8output_buffer;
                        int length = 0;
                        pg_lltoa(DatumGetInt64(attr), outputstr, &length);
#ifndef ENABLE_MULTIPLE_NODES
                        t_thrd.xact_cxt.callPrint = false;
#endif
                        pq_sendcountedtext_printtup(buf, outputstr, length, thisState->encoding,
                                                    (void*)&thisState->convert_finfo);
                        continue;
                    }
                    case F_FLOAT4OUT: {
                        outputstr = guc_cold->float4output_buffer;
                        pg_ftoa<MAXFLOATWIDTH>(DatumGetFloat4(attr), outputstr);
                        pq_sendcountedtext_printtup(buf, outputstr, std::strlen(outputstr), thisState->encoding,
                                                    (void*)&thisState->convert_finfo);
                        continue;
                    }
                    case F_FLOAT8OUT: {
                        outputstr = guc_cold->float8output_buffer;
                        pg_dtoa<MAXDOUBLEWIDTH>(DatumGetFloat8(attr), outputstr);
                        pq_sendcountedtext_printtup(buf, outputstr, std::strlen(outputstr), thisState->encoding,
                                                    (void *)&thisState->convert_finfo);
                        continue;
                    }
                    case F_BPCHAROUT: 
                        /* support dolphin customizing bpcharout */
                        if (u_sess->attr.attr_sql.dolphin) {
                            outputstr = OutputFunctionCall(&thisState->finfo, attr);
                            need_free = true;
                            break;
                        }
                    case F_VARCHAROUT: 
                        outputstr = output_text_to_cstring((text*)DatumGetPointer(attr));
                        need_free = !check_need_free_varchar_output(outputstr, guc_cold);
                        break;
                    case F_NUMERIC_OUT: 
                        outputstr = output_numeric_out(DatumGetNumeric(attr), true);
                        need_free = !check_need_free_numeric_output(outputstr, guc_cold);
                        break;
                    case F_DATE_OUT:
                        /* support dolphin customizing dateout */
                        if (u_sess->attr.attr_sql.dolphin) {
                            outputstr = OutputFunctionCall(&thisState->finfo, attr);
                            need_free = true;
                        } else {
                            outputstr = output_date_out(DatumGetDateADT(attr));
                        }
                        break;
                    case F_VECTOR_OUT:
                        outputstr = guc_cold->vectoroutput_buffer;
                        PrintOutVector(outputstr, attr);
                        break; 
                    case F_TIMESTAMP_OUT: {
                        outputstr = guc_cold->timestamp_output_buffer;
                        Timestamp ts = DatumGetTimestamp(attr);

                        timestamp_out(ts, outputstr);
                        break;
                    }
                    case F_TIMESTAMPTZ_OUT:
                        outputstr = DatumGetCString(DirectFunctionCall1(timestamptz_out, attr));
                        need_free = true;
                        break;
                    default:
                        outputstr = OutputFunctionCall(&thisState->finfo, attr);
                        need_free = true;
                        break;
                }
#ifdef ENABLE_MULTIPLE_NODES
                if (thisState->typisvarlena && self->forAnalyzeSampleTuple &&
                    (typeinfo->attrs[i].atttypid == BYTEAOID || typeinfo->attrs[i].atttypid == CHAROID ||
                     typeinfo->attrs[i].atttypid == TEXTOID || typeinfo->attrs[i].atttypid == BLOBOID ||
                     typeinfo->attrs[i].atttypid == CLOBOID || typeinfo->attrs[i].atttypid == RAWOID ||
                     typeinfo->attrs[i].atttypid == BPCHAROID || typeinfo->attrs[i].atttypid == VARCHAROID ||
                     typeinfo->attrs[i].atttypid == NVARCHAR2OID) &&
                    strlen(outputstr) > WIDTH_THRESHOLD * 2) {
                    /*
                     * in compute_scalar_stats, we just skip detoast value if value size is
                     * bigger than WIDTH_THRESHOLD to avoid consuming too much memory
                     * during analysis, so we just send as WIDTH_THRESHOLD + 4 to cn so that
                     * it can use as little memory as we can to satisfy the threshold
                     */
                    const int length = WIDTH_THRESHOLD + 4;
                    text *txt = NULL;
                    Datum str;
                    text *result = NULL;

                    txt = cstring_to_text(outputstr);
                    if (need_free) {
                        pfree(outputstr);
                    }
                    need_free = true;

                    str = DirectFunctionCall3(substrb_with_lenth, PointerGetDatum(txt), Int32GetDatum(0),
                                              Int32GetDatum(length));
                    result = DatumGetTextP(str);
                    if (result != txt)
                        pfree(txt);

                    outputstr = TextDatumGetCString(str);
                    pfree(result);
                }
#endif
#ifndef ENABLE_MULTIPLE_NODES
                t_thrd.xact_cxt.callPrint = false;
#endif
                pq_sendcountedtext_printtup(buf, outputstr, strlen(outputstr), thisState->encoding, (void*)&thisState->convert_finfo);
                if (need_free) {
                    pfree(outputstr);
                }
            } else {
                /* Binary output */
                bytea *outputbytes = NULL;

                outputbytes = SendFunctionCall(&thisState->finfo, attr);
                pq_sendint32(buf, VARSIZE(outputbytes) - VARHDRSZ);
                pq_sendbytes(buf, VARDATA(outputbytes), VARSIZE(outputbytes) - VARHDRSZ);
                pfree(outputbytes);
            }
        }
    }

    (void)MemoryContextSwitchTo(old_context);

    AddCheckInfo(buf);
    pq_endmessage_reuse(buf);
}

/* ----------------
 *		printtup_20 --- print a tuple in protocol 2.0
 * ----------------
 */
static void printtup_20(TupleTableSlot *slot, DestReceiver *self)
{
    TupleDesc typeinfo = slot->tts_tupleDescriptor;
    DR_printtup *myState = (DR_printtup *)self;
    StringInfo buf = &myState->buf;
    int natts = typeinfo->natts;
    int i, j;
    uint k;

    /* Set or update my derived attribute info, if needed */
    if (myState->attrinfo != typeinfo || myState->nattrs != natts)
        printtup_prepare_info(myState, typeinfo, natts);

    /* Make sure the tuple is fully deconstructed */
    tableam_tslot_getallattrs(slot);

    MemoryContext old_context = changeToTmpContext(self);

    /*
     * tell the frontend to expect new tuple data (in ASCII style)
     */
    pq_beginmessage_reuse(buf, 'D');

    /*
     * send a bitmap of which attributes are not null
     */
    j = 0;
    k = 1U << 7;
    for (i = 0; i < natts; ++i) {
        if (!slot->tts_isnull[i])
            j |= k; /* set bit if not null */
        k >>= 1;
        if (k == 0) { /* end of byte? */
            pq_sendint8(buf, j);
            j = 0;
            k = 1U << 7;
        }
    }
    if (k != (1U << 7)) /* flush last partial byte */
        pq_sendint8(buf, j);

    /*
     * send the attributes of this tuple
     */
    for (i = 0; i < natts; ++i) {
        PrinttupAttrInfo *thisState = myState->myinfo + i;
        Datum origattr = slot->tts_values[i];
        Datum attr = static_cast<uintptr_t>(0);
        char* outputstr = nullptr;

        if (slot->tts_isnull[i])
            continue;

        Assert(thisState->format == 0);

        /*
         * If we have a toasted datum, forcibly detoast it here to avoid
         * memory leakage inside the type's output routine.
         */
        if (thisState->typisvarlena)
            attr = PointerGetDatum(PG_DETOAST_DATUM(origattr));
        else
            attr = origattr;

        outputstr = OutputFunctionCall(&thisState->finfo, attr);
        pq_sendcountedtext(buf, outputstr, strlen(outputstr), true);
        pfree(outputstr);

        /* Clean up detoasted copy, if any */
        if (DatumGetPointer(attr) != DatumGetPointer(origattr))
            pfree(DatumGetPointer(attr));
    }

    (void)MemoryContextSwitchTo(old_context);
    pq_endmessage_reuse(buf);
}

/* ----------------
 *		printtup_shutdown
 * ----------------
 */
static void printtup_shutdown(DestReceiver *self)
{
    DR_printtup *myState = (DR_printtup *)self;

    if (myState->myinfo != NULL)
        pfree(myState->myinfo);
    myState->myinfo = NULL;

    myState->attrinfo = NULL;
}

/* ----------------
 *		printtup_destroy
 * ----------------
 */
static void printtup_destroy(DestReceiver *self)
{
    pfree(self);
}

/* ----------------
 *		printatt
 * ----------------
 */
static void printatt(unsigned attributeId, Form_pg_attribute attributeP, const char *value)
{
    printf("\t%2u: %s%s%s%s\t(typeid = %u, len = %d, typmod = %d, byval = %c)\n", attributeId,
           NameStr(attributeP->attname), value != NULL ? " = \"" : "", value != NULL ? value : "",
           value != NULL ? "\"" : "", (unsigned int)(attributeP->atttypid), attributeP->attlen, attributeP->atttypmod,
           attributeP->attbyval ? 't' : 'f');
}

/* ----------------
 *		debugStartup - prepare to print tuples for an interactive backend
 * ----------------
 */
void debugStartup(DestReceiver *self, int operation, TupleDesc typeinfo)
{
    int natts = typeinfo->natts;
    FormData_pg_attribute *attinfo = typeinfo->attrs;
    int i;

    /*
     * show the return type of the tuples
     */
    for (i = 0; i < natts; ++i)
        printatt((unsigned)i + 1, &attinfo[i], NULL);
    printf("\t----\n");
}

/* ----------------
 *		debugtup - print one tuple for an interactive backend
 * ----------------
 */
void debugtup(TupleTableSlot *slot, DestReceiver *self)
{
    TupleDesc typeinfo = slot->tts_tupleDescriptor;
    int natts = typeinfo->natts;
    int i;
    Datum attr = 0;
    char* value = nullptr;
    bool isnull = false;
    Oid typoutput;
    bool typisvarlena = false;

    for (i = 0; i < natts; ++i) {
        attr = tableam_tslot_getattr(slot, i + 1, &isnull);
        if (isnull) {
            continue;
        }
        getTypeOutputInfo(typeinfo->attrs[i].atttypid, &typoutput, &typisvarlena);

        value = OidOutputFunctionCall(typoutput, attr);

        printatt((unsigned)i + 1, &typeinfo->attrs[i], value);
        if (value != nullptr) {
            pfree(value);
        }
    }
    printf("\t----\n");
}

/* ----------------
 *		printtup_internal_20 --- print a binary tuple in protocol 2.0
 *
 * We use a different message type, i.e. 'B' instead of 'D' to
 * indicate a tuple in internal (binary) form.
 *
 * This is largely same as printtup_20, except we use binary formatting.
 * ----------------
 */
static void printtup_internal_20(TupleTableSlot *slot, DestReceiver *self)
{
    TupleDesc typeinfo = slot->tts_tupleDescriptor;
    DR_printtup *myState = (DR_printtup *)self;
    StringInfo buf = &myState->buf;
    int natts = typeinfo->natts;
    int i, j;
    uint k;

    /* Set or update my derived attribute info, if needed */
    if (myState->attrinfo != typeinfo || myState->nattrs != natts)
        printtup_prepare_info(myState, typeinfo, natts);

    /* Make sure the tuple is fully deconstructed */
    tableam_tslot_getallattrs(slot);

    /*
     * tell the frontend to expect new tuple data (in binary style)
     */
    pq_beginmessage_reuse(buf, 'B');

    /*
     * send a bitmap of which attributes are not null
     */
    j = 0;
    k = 1U << 7;
    for (i = 0; i < natts; ++i) {
        if (!slot->tts_isnull[i])
            j |= k; /* set bit if not null */
        k >>= 1;
        if (k == 0) { /* end of byte? */
            pq_sendint8(buf, j);
            j = 0;
            k = 1U << 7;
        }
    }
    if (k != (1U << 7)) /* flush last partial byte */
        pq_sendint8(buf, j);

    /*
     * send the attributes of this tuple
     */
    for (i = 0; i < natts; ++i) {
        PrinttupAttrInfo *thisState = myState->myinfo + i;
        Datum attr = slot->tts_values[i];
        bytea *outputbytes = NULL;

        if (slot->tts_isnull[i])
            continue;

        Assert(thisState->format == 1);

        outputbytes = SendFunctionCall(&thisState->finfo, attr);
        pq_sendint32(buf, VARSIZE(outputbytes) - VARHDRSZ);
        pq_sendbytes(buf, VARDATA(outputbytes), VARSIZE(outputbytes) - VARHDRSZ);
        pfree(outputbytes);
    }

    pq_endmessage_reuse(buf);
}

/*
 * @Description:
 *    Assemble stream batch message based on choosed compress method.
 *
 * @param[IN] batch: batch to be send through stream.
 * @param[OUT] buf: store the message of batch.
 * @return void
 *
 */
void assembleStreamBatchMessage(BatchCompressType ctype, VectorBatch *batch, StringInfo buf)
{
    buf->cursor = 'B';
    switch (ctype) {
        case BCT_NOCOMP:
            batch->SerializeWithoutCompress(buf);
            break;
        case BCT_LZ4:
            batch->SerializeWithLZ4Compress(buf);
            break;
        default:
            ereport(ERROR, (errcode(ERRCODE_DATATYPE_MISMATCH), errmsg("unrecognized batch compress type")));
    }
}

inline void AddCheckInfo(StringInfo buf)
{
    StringInfoData buf_check;
    bool is_check_added = false;

    /* add check info  for datanode and coordinator */
    if (IS_SPQ_EXECUTOR || IsConnFromCoord()) {
#ifdef USE_ASSERT_CHECKING
        initStringInfo(&buf_check);
        AddCheckMessage(&buf_check, buf, false);
        is_check_added = true;
#else
        if (anls_opt_is_on(ANLS_STREAM_DATA_CHECK)) {
            initStringInfo(&buf_check);
            AddCheckMessage(&buf_check, buf, false);
            is_check_added = true;
        }
#endif

        if (unlikely(is_check_added)) {
            pfree(buf->data);
            buf->len = buf_check.len;
            buf->maxlen = buf_check.maxlen;
            buf->data = buf_check.data;
        }
    }
}
