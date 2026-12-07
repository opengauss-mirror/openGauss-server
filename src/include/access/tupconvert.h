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
 * tupconvert.h
 *	  Tuple conversion support.
 *
 *
 * Portions Copyright (c) 1996-2012, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 *
 * src/include/access/tupconvert.h
 *
 * -------------------------------------------------------------------------
 */
#ifndef TUPCONVERT_H
#define TUPCONVERT_H

#include "access/htup.h"

typedef struct TupleConversionMap {
    TupleDesc indesc;    /* tupdesc for source rowtype */
    TupleDesc outdesc;   /* tupdesc for result rowtype */
    AttrNumber* attrMap; /* indexes of input fields, or 0 for null */
    Datum* invalues;     /* workspace for deconstructing source */
    bool* inisnull;
    Datum* outvalues; /* workspace for constructing result */
    bool* outisnull;
} TupleConversionMap;

extern TupleConversionMap* convert_tuples_by_position(TupleDesc indesc, TupleDesc outdesc, const char* msg,
    const Oid func_id = InvalidOid);

extern TupleConversionMap* convert_tuples_by_name(TupleDesc indesc, TupleDesc outdesc, const char* msg);

extern HeapTuple do_convert_tuple(HeapTuple tuple, TupleConversionMap* map);

extern void free_conversion_map(TupleConversionMap* map);

#endif /* TUPCONVERT_H */
