/*
 * Copyright (c) Huawei Technologies Co., Ltd.
 * openGauss is licensed under Mulan PSL v2.
 */
#include "postgres.h"

#include <algorithm>
#include <cstring>
#include <memory>
#include <new>

#include "access/datavec/bm25_aux_position.h"
#include "access/genam.h"
#include "access/nbtree.h"
#include "catalog/pg_type.h"
#include "miscadmin.h"
#include "utils/builtins.h"
#include "utils/fmgroids.h"
#include "utils/snapmgr.h"

namespace bm25_position {
namespace {
// A bounded binary key plus this payload stays below nbtree's tuple size limit.
constexpr size_t CHUNK_BYTES = 1800;
constexpr size_t MAX_TERM_KEY_BYTES = 256;
constexpr size_t MAX_TERM_BYTES = 64 * 1024;
constexpr size_t MAX_DOCUMENT_BYTES = 64 * 1024 * 1024;
constexpr uint32_t DOCUMENT_MAGIC = 0x32445042; // BPD2, shared build wire format
constexpr uint32_t TERM_MAGIC = 0x32545042; // BPT2, one term's stored payload
constexpr size_t TERM_HEADER_BYTES = 8; // magic and complete payload byte size

struct TermRecord {
    PostingBlockBytes bytes{nullptr, 0};
    const uint8_t* key = nullptr;
    size_t keyBytes = 0;
    const uint8_t* suffix = nullptr;
    size_t suffixBytes = 0;
    uint64_t documentLength = 0;
    uint64_t frequency = 0;
    size_t positionOffset = 0;
};

struct ReadScratch {
    std::vector<uint8_t> bytes;
    std::vector<uint64_t> positions;
    std::string previousSuffix;
    bool havePreviousTerm = false;
    bool found = false;
};

void Corruption(Relation auxiliary)
{
    ereport(ERROR, (errcode(ERRCODE_INDEX_CORRUPTED),
        errmsg("invalid BM25 term positions in auxiliary index \"%s\"",
            RelationGetRelationName(auxiliary))));
}

void InvalidBuildDocument()
{
    ereport(ERROR, (errcode(ERRCODE_INDEX_CORRUPTED), errmsg("invalid BM25 auxiliary build document")));
}

bool PartNumber(uint64_t ordinal, uint64_t chunk, int64* out)
{
    if (ordinal > static_cast<uint64_t>(INT32_MAX) || chunk > UINT32_MAX) {
        return false;
    }
    const uint64_t part = (ordinal << 32) | chunk;
    if (part > static_cast<uint64_t>(INT64_MAX)) {
        return false;
    }
    *out = static_cast<int64>(part);
    return true;
}

bool AppendBytes(const uint8_t* data, size_t size, std::vector<uint8_t>& bytes)
{
    if (size > MAX_DOCUMENT_BYTES - bytes.size()) {
        return false;
    }
    bytes.insert(bytes.end(), data, data + size);
    return true;
}

bool EncodeDocument(const AnalyzedText& document, std::vector<uint8_t>& bytes)
{
    if (document.length == 0 || document.terms.empty() || document.terms.size() > document.length ||
        document.terms.size() - 1 > static_cast<uint64_t>(INT32_MAX)) {
        return false;
    }
    bytes.resize(4);
    block_detail::WriteFixed(bytes.data(), 4, DOCUMENT_MAGIC);
    if (!block_detail::WriteVarint(document.length, &bytes, MAX_DOCUMENT_BYTES) ||
        !block_detail::WriteVarint(document.terms.size(), &bytes, MAX_DOCUMENT_BYTES)) {
        return false;
    }
    const std::string* previous = nullptr;
    for (const auto& term : document.terms) {
        if (term.text.empty() || term.text.size() > MAX_TERM_BYTES || term.positions.empty() ||
            term.positions.size() > document.length || (previous != nullptr && term.text <= *previous)) {
            return false;
        }
        const size_t keyBytes = std::min(MAX_TERM_KEY_BYTES, term.text.size());
        const auto* word = reinterpret_cast<const uint8_t*>(term.text.data());
        if (!block_detail::WriteVarint(keyBytes, &bytes, MAX_DOCUMENT_BYTES) ||
            !AppendBytes(word, keyBytes, bytes) || TERM_HEADER_BYTES > MAX_DOCUMENT_BYTES - bytes.size()) {
            return false;
        }
        const size_t start = bytes.size();
        bytes.resize(start + TERM_HEADER_BYTES);
        block_detail::WriteFixed(bytes.data() + start, 4, TERM_MAGIC);
        // Short words are already complete in term_key. Only long words need a suffix.
        if (!block_detail::WriteVarint(document.length, &bytes, MAX_DOCUMENT_BYTES) ||
            !block_detail::WriteVarint(term.text.size(), &bytes, MAX_DOCUMENT_BYTES) ||
            !AppendBytes(word + keyBytes, term.text.size() - keyBytes, bytes) ||
            !block_detail::WriteVarint(term.positions.size(), &bytes, MAX_DOCUMENT_BYTES)) {
            return false;
        }
        uint64_t previousPosition = 0;
        for (size_t i = 0; i < term.positions.size(); ++i) {
            const uint64_t position = term.positions[i];
            if ((i != 0 && position <= previousPosition) ||
                !block_detail::WriteVarint(position - previousPosition, &bytes, MAX_DOCUMENT_BYTES)) {
                return false;
            }
            previousPosition = position;
        }
        block_detail::WriteFixed(bytes.data() + start + 4, 4, bytes.size() - start);
        previous = &term.text;
    }
    return true;
}

bool ReadTermHeader(PostingBlockBytes bytes, const uint8_t* key, size_t keyBytes, TermRecord* out)
{
    if (bytes.data == nullptr || key == nullptr || keyBytes == 0 || keyBytes > MAX_TERM_KEY_BYTES ||
        bytes.size < TERM_HEADER_BYTES + 4 || bytes.size > MAX_DOCUMENT_BYTES ||
        block_detail::ReadFixed(bytes.data, 4) != TERM_MAGIC ||
        block_detail::ReadFixed(bytes.data + 4, 4) != bytes.size) {
        return false;
    }
    TermRecord term;
    term.bytes = bytes;
    term.key = key;
    term.keyBytes = keyBytes;
    size_t offset = TERM_HEADER_BYTES;
    uint64_t wordBytes;
    if (!block_detail::ReadVarint(bytes, &offset, &term.documentLength) || term.documentLength == 0 ||
        !block_detail::ReadVarint(bytes, &offset, &wordBytes) || wordBytes == 0 || wordBytes > MAX_TERM_BYTES ||
        keyBytes != std::min(MAX_TERM_KEY_BYTES, static_cast<size_t>(wordBytes))) {
        return false;
    }
    term.suffixBytes = static_cast<size_t>(wordBytes) - keyBytes;
    if (term.suffixBytes > bytes.size - offset) {
        return false;
    }
    term.suffix = bytes.data + offset;
    offset += term.suffixBytes;
    if (!block_detail::ReadVarint(bytes, &offset, &term.frequency) || term.frequency == 0 ||
        term.frequency > term.documentLength || term.frequency > bytes.size - offset) {
        return false;
    }
    term.positionOffset = offset;
    *out = term;
    return true;
}

int CompareBytes(const uint8_t* left, size_t leftBytes, const uint8_t* right, size_t rightBytes)
{
    const size_t common = std::min(leftBytes, rightBytes);
    const int order = common == 0 ? 0 : std::memcmp(left, right, common);
    if (order != 0) {
        return order;
    }
    return leftBytes == rightBytes ? 0 : (leftBytes < rightBytes ? -1 : 1);
}

int CompareTerms(const TermRecord& left, const TermRecord& right)
{
    const int order = CompareBytes(left.key, left.keyBytes, right.key, right.keyBytes);
    return order != 0 ? order : CompareBytes(left.suffix, left.suffixBytes, right.suffix, right.suffixBytes);
}

bool DecodePositions(const TermRecord& term, std::vector<uint64_t>& positions)
{
    positions.clear();
    positions.reserve(static_cast<size_t>(term.frequency));
    size_t offset = term.positionOffset;
    uint64_t position = 0;
    for (uint64_t i = 0; i < term.frequency; ++i) {
        uint64_t delta;
        if (!block_detail::ReadVarint(term.bytes, &offset, &delta) || (i != 0 && delta == 0) ||
            delta > UINT64_MAX - position) {
            return false;
        }
        position += delta;
        positions.push_back(position);
    }
    return offset == term.bytes.size;
}

// Online insertion and the build leader consume identical final term payloads.
// The wire format carries term_key once, followed by the length-delimited payload.
uint64_t StoreDocument(BTSpool* spool, Relation heap, Relation auxiliary, ItemPointer tid, PostingBlockBytes bytes)
{
    uint64_t key;
    if (!EncodeHeapRootKey(ItemPointerGetBlockNumber(tid), ItemPointerGetOffsetNumber(tid), &key) ||
        bytes.data == nullptr || bytes.size < 6 || bytes.size > MAX_DOCUMENT_BYTES ||
        block_detail::ReadFixed(bytes.data, 4) != DOCUMENT_MAGIC) {
        InvalidBuildDocument();
    }
    size_t offset = 4;
    uint64_t documentLength, count;
    if (!block_detail::ReadVarint(bytes, &offset, &documentLength) || documentLength == 0 ||
        !block_detail::ReadVarint(bytes, &offset, &count) || count == 0 || count > documentLength ||
        count - 1 > static_cast<uint64_t>(INT32_MAX) || count > (bytes.size - offset) / (TERM_HEADER_BYTES + 6)) {
        InvalidBuildDocument();
    }
    bytea* termKey = static_cast<bytea*>(palloc(VARHDRSZ + MAX_TERM_KEY_BYTES));
    bytea* payload = static_cast<bytea*>(palloc(VARHDRSZ + CHUNK_BYTES));
    Datum values[4] = {Int64GetDatum(static_cast<int64>(key)), PointerGetDatum(termKey), 0, PointerGetDatum(payload)};
    const bool nulls[4] = {false, false, false, false};
    uint64_t chunks = 0;
    TermRecord previous;
    for (uint64_t ordinal = 0; ordinal < count; ++ordinal) {
        uint64_t keyBytes;
        if (!block_detail::ReadVarint(bytes, &offset, &keyBytes) || keyBytes == 0 ||
            keyBytes > MAX_TERM_KEY_BYTES || keyBytes > bytes.size - offset) {
            InvalidBuildDocument();
        }
        const uint8_t* word = bytes.data + offset;
        offset += static_cast<size_t>(keyBytes);
        if (TERM_HEADER_BYTES > bytes.size - offset) {
            InvalidBuildDocument();
        }
        const uint64_t termBytes = block_detail::ReadFixed(bytes.data + offset + 4, 4);
        if (termBytes > bytes.size - offset) {
            InvalidBuildDocument();
        }
        TermRecord term;
        if (!ReadTermHeader(PostingBlockBytes(bytes.data + offset, static_cast<size_t>(termBytes)), word,
                static_cast<size_t>(keyBytes), &term) || term.documentLength != documentLength ||
            (ordinal != 0 && CompareTerms(previous, term) >= 0)) {
            InvalidBuildDocument();
        }
        SET_VARSIZE(termKey, VARHDRSZ + keyBytes);
        errno_t rc = memcpy_s(VARDATA(termKey), MAX_TERM_KEY_BYTES, word, static_cast<size_t>(keyBytes));
        securec_check(rc, "", "");
        uint64_t number = 0;
        for (size_t start = 0; start < term.bytes.size; start += CHUNK_BYTES, ++number, ++chunks) {
            CHECK_FOR_INTERRUPTS();
            int64 part;
            if (!PartNumber(ordinal, number, &part)) {
                InvalidBuildDocument();
            }
            const size_t size = std::min(CHUNK_BYTES, term.bytes.size - start);
            SET_VARSIZE(payload, VARHDRSZ + size);
            rc = memcpy_s(VARDATA(payload), CHUNK_BYTES, term.bytes.data + start, size);
            securec_check(rc, "", "");
            values[2] = Int64GetDatum(part);
            if (spool != nullptr) {
                _bt_spool(spool, tid, values, nulls);
            } else {
                btinsert_internal(auxiliary, values, nulls, tid, heap, UNIQUE_CHECK_NO);
            }
        }
        previous = term;
        offset += static_cast<size_t>(termBytes);
    }
    if (offset != bytes.size) {
        InvalidBuildDocument();
    }
    pfree(payload);
    pfree(termKey);
    return chunks;
}

void FinishReadTerm(ReadScratch& scratch, Relation auxiliary, const uint8_t* key, size_t keyBytes,
    const std::string& word, uint64_t documentLength)
{
    TermRecord term;
    if (!ReadTermHeader(PostingBlockBytes(scratch.bytes), key, keyBytes, &term) ||
        term.documentLength != documentLength ||
        (scratch.havePreviousTerm && CompareBytes(
            reinterpret_cast<const uint8_t*>(scratch.previousSuffix.data()), scratch.previousSuffix.size(),
            term.suffix, term.suffixBytes) >= 0)) {
        Corruption(auxiliary);
    }
    scratch.previousSuffix.assign(reinterpret_cast<const char*>(term.suffix), term.suffixBytes);
    scratch.havePreviousTerm = true;
    if (word.size() == term.keyBytes + term.suffixBytes &&
        (term.suffixBytes == 0 || std::memcmp(word.data() + keyBytes, term.suffix, term.suffixBytes) == 0)) {
        if (scratch.found || !DecodePositions(term, scratch.positions)) {
            Corruption(auxiliary);
        }
        scratch.found = true;
    }
}
} // namespace

void EncodeAuxPositionDocument(const AnalyzedText& document, std::vector<uint8_t>& bytes)
{
    try {
        if (EncodeDocument(document, bytes)) {
            return;
        }
    } catch (const std::bad_alloc&) {
        std::vector<uint8_t>().swap(bytes);
        ereport(ERROR, (errcode(ERRCODE_OUT_OF_MEMORY), errmsg("out of memory encoding BM25 positions")));
    }
    std::vector<uint8_t>().swap(bytes);
    ereport(ERROR, (errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
        errmsg("BM25 position document exceeds auxiliary storage limits")));
}

uint64_t SpoolAuxPositionDocument(BTSpool* spool, ItemPointer tid, PostingBlockBytes bytes)
{
    return StoreDocument(spool, nullptr, nullptr, tid, bytes);
}

static void WriteDocument(Relation heap, Relation auxiliary, ItemPointer tid, const AnalyzedText& document)
{
    // The pointer remains unchanged across PG_TRY; PostgreSQL errors use longjmp.
    std::unique_ptr<std::vector<uint8_t>> bytes(new std::vector<uint8_t>);
    if (!EncodeDocument(document, *bytes)) {
        bytes.reset();
        ereport(ERROR, (errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
            errmsg("BM25 position document exceeds auxiliary storage limits")));
    }
    PG_TRY();
    {
        StoreDocument(nullptr, heap, auxiliary, tid, PostingBlockBytes(*bytes));
    }
    PG_CATCH();
    {
        bytes.reset();
        PG_RE_THROW();
    }
    PG_END_TRY();
}

void WriteAuxPositionDocument(Relation heap, Relation auxiliary, ItemPointer tid, const AnalyzedText& document)
{
    try {
        WriteDocument(heap, auxiliary, tid, document);
    } catch (const std::bad_alloc&) {
        ereport(ERROR, (errcode(ERRCODE_OUT_OF_MEMORY), errmsg("out of memory storing BM25 positions")));
    }
}

bool AuxPositionReader::Load(RowKey key, const std::string& word, uint64_t documentLength)
{
    key_ = 0;
    if (!block_detail::IsHeapRootKey(key) || word.empty() || word.size() > MAX_TERM_BYTES || documentLength == 0) {
        Corruption(auxiliary_);
    }
    const size_t keyBytes = std::min(MAX_TERM_KEY_BYTES, word.size());
    const auto* wordKey = reinterpret_cast<const uint8_t*>(word.data());
    // All mutable C++ allocations live behind this stable pointer across PG_TRY.
    std::unique_ptr<ReadScratch> scratch(new ReadScratch);
    IndexScanDesc volatile scan = nullptr;
    PG_TRY();
    {
        try {
            bytea* termKey = static_cast<bytea*>(palloc(VARHDRSZ + keyBytes));
            SET_VARSIZE(termKey, VARHDRSZ + keyBytes);
            const errno_t rc = memcpy_s(VARDATA(termKey), keyBytes, wordKey, keyBytes);
            securec_check(rc, "", "");
            ScanKeyData scanKeys[2];
            ScanKeyInit(&scanKeys[0], 1, BTEqualStrategyNumber, F_INT8EQ,
                Int64GetDatum(static_cast<int64>(key)));
            ScanKeyInit(&scanKeys[1], 2, BTEqualStrategyNumber, F_BYTEAEQ, PointerGetDatum(termKey));
            // Heap MVCC admission is done by the BM25 executor before position checks.
            scan = index_beginscan_bitmap(auxiliary_, SnapshotAny, 2);
            scan->xs_want_itup = true;
            index_rescan(scan, scanKeys, 2, nullptr, 0);
            uint64_t ordinal = 0;
            uint64_t nextChunk = 0;
            bool haveGroup = false;
            while (index_getnext_tid(scan, ForwardScanDirection) != nullptr) {
                CHECK_FOR_INTERRUPTS();
                bool isnull;
                IndexTuple tuple = scan->xs_itup;
                if (tuple == nullptr) {
                    Corruption(auxiliary_);
                }
                const Datum storedKey = index_getattr(tuple, 1, scan->xs_itupdesc, &isnull);
                if (isnull || static_cast<RowKey>(DatumGetInt64(storedKey)) != key) {
                    Corruption(auxiliary_);
                }
                uint64_t tupleKey;
                if (!EncodeHeapRootKey(ItemPointerGetBlockNumber(&tuple->t_tid),
                        ItemPointerGetOffsetNumber(&tuple->t_tid), &tupleKey) || tupleKey != key) {
                    Corruption(auxiliary_);
                }
                const Datum storedTermKey = index_getattr(tuple, 2, scan->xs_itupdesc, &isnull);
                if (isnull) {
                    Corruption(auxiliary_);
                }
                const auto* storedWord = DatumGetByteaPP(storedTermKey);
                if (VARSIZE_ANY_EXHDR(storedWord) != keyBytes ||
                    std::memcmp(VARDATA_ANY(storedWord), wordKey, keyBytes) != 0) {
                    Corruption(auxiliary_);
                }
                if (PointerGetDatum(storedWord) != storedTermKey) {
                    pfree(const_cast<bytea*>(storedWord));
                }
                const Datum partDatum = index_getattr(tuple, 3, scan->xs_itupdesc, &isnull);
                if (isnull || DatumGetInt64(partDatum) < 0) {
                    Corruption(auxiliary_);
                }
                const uint64_t part = static_cast<uint64_t>(DatumGetInt64(partDatum));
                const uint64_t nextOrdinal = part >> 32;
                const uint64_t chunk = part & UINT32_MAX;
                if (!haveGroup || nextOrdinal != ordinal) {
                    if (haveGroup) {
                        FinishReadTerm(*scratch, auxiliary_, wordKey, keyBytes, word, documentLength);
                    }
                    if ((haveGroup && nextOrdinal <= ordinal) || nextOrdinal > static_cast<uint64_t>(INT32_MAX) ||
                        chunk != 0) {
                        Corruption(auxiliary_);
                    }
                    scratch->bytes.clear();
                    ordinal = nextOrdinal;
                    nextChunk = 0;
                    haveGroup = true;
                }
                if (chunk != nextChunk++) {
                    Corruption(auxiliary_);
                }
                const Datum payload = index_getattr(tuple, 4, scan->xs_itupdesc, &isnull);
                if (isnull) {
                    Corruption(auxiliary_);
                }
                const auto* data = DatumGetByteaPP(payload);
                const size_t size = VARSIZE_ANY_EXHDR(data);
                if (size == 0 || size > CHUNK_BYTES || size > MAX_DOCUMENT_BYTES - scratch->bytes.size()) {
                    Corruption(auxiliary_);
                }
                const auto* content = reinterpret_cast<const uint8_t*>(VARDATA_ANY(data));
                scratch->bytes.insert(scratch->bytes.end(), content, content + size);
                if (PointerGetDatum(data) != payload) {
                    pfree(const_cast<bytea*>(data));
                }
            }
            if (haveGroup) {
                FinishReadTerm(*scratch, auxiliary_, wordKey, keyBytes, word, documentLength);
            }
            index_endscan(scan);
            scan = nullptr;
            pfree(termKey);
        } catch (const std::bad_alloc&) {
            ereport(ERROR, (errcode(ERRCODE_OUT_OF_MEMORY), errmsg("out of memory reading BM25 positions")));
        }
    }
    PG_CATCH();
    {
        if (scan != nullptr) {
            index_endscan(scan);
        }
        scratch.reset();
        PG_RE_THROW();
    }
    PG_END_TRY();
    if (!scratch->found) {
        return false;
    }
    term_ = word;
    positions_.swap(scratch->positions);
    documentLength_ = documentLength;
    key_ = key;
    if (counters_ != nullptr) {
        counters_->positionDecodes += positions_.size();
    }
    return true;
}

ScanStep AuxPositionReader::Read(RowKey key, const std::string& term, uint64_t documentLength,
    std::vector<uint64_t>& positions)
{
    try {
        if ((key != key_ || term != term_) && !Load(key, term, documentLength)) {
            return ScanStep::End;
        }
        if (documentLength_ != documentLength) {
            Corruption(auxiliary_);
        }
        positions = positions_;
        return ScanStep::Found;
    } catch (const std::bad_alloc&) {
        ereport(ERROR, (errcode(ERRCODE_OUT_OF_MEMORY), errmsg("out of memory reading BM25 positions")));
    }
    return ScanStep::End;
}
} // namespace bm25_position
