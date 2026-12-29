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
#ifndef OPENGAUSS_RACK_MEM_TUPLE_DESC_H
#define OPENGAUSS_RACK_MEM_TUPLE_DESC_H

#include "postgres.h"
#include "access/tupdesc.h"

struct TupleDescEntry {
    const char* attributeName;
    Oid oidTypeId;
    int32 typmod = -1;
    int attdim = 0;
};

/**
 * common function for construct tuple desc of function
 * @param tupleDescEntries columns details
 * @param size columns size
 * @return tuple desc
 */
TupleDesc construct_tuple_desc(TupleDescEntry* entries, int size);

#endif