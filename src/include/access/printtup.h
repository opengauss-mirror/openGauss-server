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
 * printtup.h
 *
 *
 *
 * Portions Copyright (c) 1996-2012, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 *
 * src/include/access/printtup.h
 *
 * -------------------------------------------------------------------------
 */
#ifndef PRINTTUP_H
#define PRINTTUP_H

#include "utils/portal.h"
#include "utils/plancache.h"
#include "distributelayer/streamProducer.h"

extern DestReceiver* printtup_create_DR(CommandDest dest);
extern DestReceiver* createStreamDestReceiver(CommandDest dest);
extern void SetStreamReceiverParams(DestReceiver* self, StreamProducer* arg, Portal portal);
extern void SetRemoteDestReceiverParams(DestReceiver* self, Portal portal);

extern void SendRowDescriptionMessage(StringInfo buf, TupleDesc typeinfo, List* targetlist, int16* formats,
    CachedPlanSource* psrc = NULL);

extern void debugStartup(DestReceiver* self, int operation, TupleDesc typeinfo);
extern void debugtup(TupleTableSlot* slot, DestReceiver* self);

/* XXX these are really in executor/spi.c */
extern void spi_dest_startup(DestReceiver* self, int operation, TupleDesc typeinfo);
extern void spi_printtup(TupleTableSlot* slot, DestReceiver* self);

extern void printBatch(VectorBatch* batch, DestReceiver* self);
extern void printtup(TupleTableSlot* slot, DestReceiver* self);
extern void printbatchStream(VectorBatch* batch, DestReceiver* self);
extern void printtupStream(TupleTableSlot* slot, DestReceiver* self);
extern void assembleStreamMessage(TupleTableSlot* slot, DestReceiver* self, StringInfo buf);
extern void assembleStreamBatchMessage(BatchCompressType ctype, VectorBatch* batch, StringInfo buf);

typedef struct {       /* Per-attribute information */
    Oid typoutput;     /* Oid for the type's text output fn */
    Oid typsend;       /* Oid for the type's binary output fn */
    bool typisvarlena; /* is it varlena (ie possibly toastable)? */
    bool attisdropped; /* cached from TupleDesc: dropped attribute (per-column constant, hot-loop use) */
    bool is_anyarray;  /* cached from TupleDesc: attribute type is ANYARRAY (per-column constant, hot-loop use) */
    int16 format;      /* format code for this column */
    FmgrInfo finfo;    /* Precomputed call info for output fn */
    int encoding;      /* The character set of the text type attribute, valid when different from server_encoding */
    FmgrInfo convert_finfo;    /* Precomputed call info for encoding conversion fn */
} PrinttupAttrInfo;

typedef struct {
    DestReceiver pub;   /* publicly-known function pointers */
    StringInfoData buf; /* output buffer */
    Portal portal;      /* the Portal we are printing from */
    bool sendDescrip;   /* send RowDescription at startup? */
    TupleDesc attrinfo; /* The attr info we are set up for */
    int nattrs;
    PrinttupAttrInfo* myinfo; /* Cached info about each attr */
    int16* formats;     /* format code for each column */
#ifndef ENABLE_MULTIPLE_NODES
    List* target_list; /* output target list item */
#endif
    bool has_binary_format; /* any column in binary format? (per-result-set constant, hot-loop use) */
} DR_printtup;

typedef struct {
    DestReceiver pub;   /* publicly-known function pointers */
    StringInfoData buf; /* output buffer */
    Portal portal;      /* the Portal we are printing from */
    bool sendDescrip;   /* send RowDescription at startup? */
    TupleDesc attrinfo; /* The attr info we are set up for */
    int nattrs;
    PrinttupAttrInfo* myinfo; /* Cached info about each attr */
    StreamProducer* arg;
} streamReceiver;

#endif /* PRINTTUP_H */
