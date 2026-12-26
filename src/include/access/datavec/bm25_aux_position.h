/*
 * Copyright (c) Huawei Technologies Co., Ltd.
 * openGauss is licensed under Mulan PSL v2.
 */
#ifndef BM25_AUX_POSITION_H
#define BM25_AUX_POSITION_H

#include "postgres.h"
#include "access/datavec/bm25_position_document.h"
#include "access/datavec/bm25_position_scan.h"
#include "utils/rel.h"

struct BTSpool;

namespace bm25_position {

// Native btree: (heap_root_key, binary_term_prefix, part_no) INCLUDE (payload).
// part_no packs the document-local sorted term ordinal and chunk number. The
// bounded prefix is completed by a payload suffix for words over 256 bytes.
// Every tuple retains the real heap root TID for heap MVCC and native VACUUM.
void WriteAuxPositionDocument(Relation heap, Relation auxiliary, ItemPointer tid, const AnalyzedText& document);
// Build workers emit a complete document into shared tuplesort; only the leader
// constructs native btree pages through the existing bulk loader.
void EncodeAuxPositionDocument(const AnalyzedText& document, std::vector<uint8_t>& bytes);
uint64_t SpoolAuxPositionDocument(BTSpool* spool, ItemPointer tid, PostingBlockBytes bytes);

class AuxPositionReader {
public:
    explicit AuxPositionReader(Relation auxiliary, ScanCounters* counters = nullptr)
        : auxiliary_(auxiliary), counters_(counters) {}
    ScanStep Read(RowKey key, const std::string& term, uint64_t documentLength, std::vector<uint64_t>& positions);

private:
    bool Load(RowKey key, const std::string& term, uint64_t documentLength);
    Relation auxiliary_;
    ScanCounters* counters_;
    RowKey key_ = 0;
    std::string term_;
    uint64_t documentLength_ = 0;
    std::vector<uint64_t> positions_;
};

} // namespace bm25_position
#endif
