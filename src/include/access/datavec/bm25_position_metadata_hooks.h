/*
 * Copyright (c) Huawei Technologies Co., Ltd.
 * openGauss is licensed under Mulan PSL v2.
 * http://license.coscl.org.cn/MulanPSL2
 */
#ifndef BM25_POSITION_METADATA_HOOKS_H
#define BM25_POSITION_METADATA_HOOKS_H

#include "access/attnum.h"

namespace bm25_position {

// Caller holds AccessExclusiveLock; InvalidAttrNumber removes the entire relation.
void RemoveColumnCatalogEntries(Oid heap, AttrNumber attribute);

// Caller holds the index drop locks, after all physical scans have stopped.
void RemoveIndexCatalogEntry(Oid index);

} // namespace bm25_position

#endif
