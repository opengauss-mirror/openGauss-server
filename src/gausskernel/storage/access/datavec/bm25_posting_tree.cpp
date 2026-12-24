/*
 * Copyright (c) 2026 Huawei Technologies Co., Ltd.
 * openGauss is licensed under Mulan PSL v2.
 * http://license.coscl.org.cn/MulanPSL2
 */
#include "postgres.h"

#include <set>

#include "access/datavec/bm25_posting_tree.h"
#include "miscadmin.h"
#include "storage/lmgr.h"

namespace bm25_position {
namespace {

constexpr size_t TARGET_POSTING_BYTES = 6000;
constexpr size_t MAX_TREE_WALK = 1024 * 1024;

static void InvalidTree(Relation index)
{
    ereport(ERROR, (errcode(ERRCODE_INDEX_CORRUPTED),
        errmsg("invalid BM25 posting tree in index \"%s\"", RelationGetRelationName(index))));
}

static void TreeLimit()
{
    ereport(ERROR, (errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
        errmsg("BM25 posting tree record or node exceeds its supported size")));
}

static StorageExtent Extent(const DirectoryRef& ref)
{
    return StorageExtent(ref.firstBlock, ref.bytes, ref.slot);
}

static DirectoryRef Ref(const StorageExtent& extent)
{
    return DirectoryRef{extent.firstBlock, extent.byteSize, extent.firstSlot};
}

static bool SameRef(const DirectoryRef& a, const DirectoryRef& b)
{
    return a.firstBlock == b.firstBlock && a.slot == b.slot && a.bytes == b.bytes;
}

static ItemPointerData RootTuple(const DirectoryRef& root)
{
    ItemPointerData tuple;
    ItemPointerSet(&tuple, root.firstBlock, root.slot);
    return tuple;
}

static bool Large(const DirectoryRef& root)
{
    return root.bytes == POSTING_TREE_LARGE_BYTES;
}

struct TreeIO {
    Relation index;
    const StorageRoot& storage;
    PositionIOBudget* budget;
    bool building;
    PostingTreeWriteStats* stats;
    ScanCounters* counters;

    void Read(const DirectoryRef& ref, PostingTreeNode& node, std::vector<uint8_t>* saved = nullptr)
    {
        CHECK_FOR_INTERRUPTS();
        if (!posting_tree_detail::NodeRef(ref) || ref.slot == 0) {
            InvalidTree(index);
        }
        StorageRoot local = storage;
        local.directory = Extent(ref);
        std::vector<uint8_t> bytes;
        ReadPositionDirectory(index, local, bytes, counters, budget);
        if (!DecodePostingTreeNode(PostingBlockBytes(bytes), node)) {
            InvalidTree(index);
        }
        if (stats != nullptr) {
            ++stats->nodeReads;
        }
        if (saved != nullptr) {
            saved->swap(bytes);
        }
    }

    DirectoryRef Create(const PostingTreeNode& node, size_t capacity)
    {
        std::vector<uint8_t> bytes;
        if (!EncodePostingTreeNode(node, capacity, bytes)) {
            TreeLimit();
        }
        const DirectoryRef result = Ref(WritePositionDirectory(index, bytes, budget, true, building));
        if (result.slot == 0) {
            InvalidTree(index);
        }
        if (stats != nullptr) {
            ++stats->nodesCreated;
            ++stats->nodeWrites;
        }
        return result;
    }

    void Store(const DirectoryRef& ref, const PostingTreeNode& node)
    {
        std::vector<uint8_t> bytes;
        if (!EncodePostingTreeNode(node, ref.bytes, bytes)) {
            TreeLimit();
        }
        if (!ReplacePositionDirectorySlot(index, Extent(ref), bytes)) {
            InvalidTree(index);
        }
        if (stats != nullptr) {
            ++stats->nodeWrites;
        }
    }
};

static uint64_t PayloadBytes(const PostingBlockHeader& header)
{
    return BM25_POSITION_BLOCK_HEADER_SIZE + static_cast<uint64_t>(header.keyBytes) +
        header.statsBytes + header.positionBytes;
}

static void RetireBlock(const BlockDirectoryEntry& entry, std::vector<StorageExtent>* retired)
{
    // Unpacked extents are recovered by the existing reachability sweep.
    const uint16_t slot = PositionAddressSlot(entry.block);
    if (retired != nullptr && slot != 0) {
        retired->emplace_back(PositionAddressBlock(entry.block), static_cast<uint32_t>(PayloadBytes(entry.header)), slot);
    }
}

static void ReadRows(TreeIO& io, const BlockDirectoryEntry& entry, std::vector<BlockPosting>& rows)
{
    RelationPostingSource source(io.index, io.counters, io.budget);
    std::vector<BlockDirectoryEntry> directory{entry};
    BlockCursor cursor(source, directory, io.counters);
    for (RowKey target = 0, key = 0;; target = key + 1) {
        const ScanStep step = cursor.Seek(target, key);
        if (step == ScanStep::End) {
            break;
        }
        if (step != ScanStep::Found || key == UINT64_MAX) {
            InvalidTree(io.index);
        }
        BlockPosting row;
        if (cursor.ReadStoredPosting(key, row) != ScanStep::Found) {
            InvalidTree(io.index);
        }
        rows.push_back(std::move(row));
    }
}

static bool ExistingPosting(TreeIO& io, const PostingTreeNode& node, const BlockPosting& posting)
{
    const auto delta = std::lower_bound(node.delta.begin(), node.delta.end(), posting.key,
        [](const BlockPosting& row, RowKey key) { return row.key < key; });
    if (delta != node.delta.end() && delta->key == posting.key) {
        if (!posting_tree_detail::SamePosting(*delta, posting)) {
            InvalidTree(io.index);
        }
        return true;
    }
    const auto block = std::lower_bound(node.blocks.begin(), node.blocks.end(), posting.key,
        [](const BlockDirectoryEntry& entry, RowKey key) { return entry.header.lastKey < key; });
    if (block == node.blocks.end() || block->header.firstKey > posting.key) {
        return false;
    }
    RelationPostingSource source(io.index, io.counters, io.budget);
    std::vector<BlockDirectoryEntry> directory{*block};
    BlockCursor cursor(source, directory, io.counters);
    RowKey key;
    const ScanStep step = cursor.Seek(posting.key, key);
    if (step == ScanStep::End || (step == ScanStep::Found && key != posting.key)) {
        return false;
    }
    BlockPosting stored;
    if (step != ScanStep::Found || cursor.ReadStoredPosting(key, stored) != ScanStep::Found ||
        !posting_tree_detail::SamePosting(stored, posting)) {
        InvalidTree(io.index);
    }
    return true;
}

static void WriteOneBlock(TreeIO& io, const std::vector<BlockPosting>& rows,
    std::vector<BlockDirectoryEntry>& blocks)
{
    PostingBlockData data;
    if (!EncodePostingBlock(rows, &data)) {
        TreeLimit();
    }
    BlockDirectoryEntry entry;
    WritePositionPostingBlock(io.index, data, entry, io.budget, io.building);
    entry.impacts = BuildBlockImpacts(rows);
    blocks.push_back(std::move(entry));
    if (io.stats != nullptr) {
        ++io.stats->postingBlocksWritten;
    }
}

static void WriteRows(TreeIO& io, const std::vector<BlockPosting>& rows,
    std::vector<BlockDirectoryEntry>& blocks)
{
    std::vector<BlockPosting> pending;
    PostingBlockData encoded;
    for (const auto& row : rows) {
        CHECK_FOR_INTERRUPTS();
        if (pending.size() == POSTING_TREE_MAX_BLOCK_POSTINGS) {
            WriteOneBlock(io, pending, blocks);
            pending.clear();
        }
        pending.push_back(row);
        const bool valid = EncodePostingBlock(pending, &encoded);
        const size_t bytes = valid ? encoded.header.size() + encoded.keys.size() + encoded.stats.size() +
            encoded.positions.size() : TARGET_POSTING_BYTES + 1;
        if ((!valid || bytes > TARGET_POSTING_BYTES) && pending.size() > 1) {
            pending.pop_back();
            WriteOneBlock(io, pending, blocks);
            pending.assign(1, row);
        } else if (!valid) {
            TreeLimit();
        }
    }
    if (!pending.empty()) {
        WriteOneBlock(io, pending, blocks);
    }
}

static void MergeRows(Relation index, std::vector<BlockPosting>& rows)
{
    std::sort(rows.begin(), rows.end(), [](const BlockPosting& a, const BlockPosting& b) { return a.key < b.key; });
    size_t write = 0;
    for (size_t read = 0; read < rows.size(); ++read) {
        if (write != 0 && rows[write - 1].key == rows[read].key) {
            if (!posting_tree_detail::SamePosting(rows[write - 1], rows[read])) {
                InvalidTree(index);
            }
            continue;
        }
        if (write != read) {
            rows[write] = std::move(rows[read]);
        }
        ++write;
    }
    rows.resize(write);
}

// Flush only this leaf's delta. Unaffected base extents retain their identity.
// Also fill an underfull last block on monotone append, avoiding a new tiny
// immutable block for every delta flush at the right edge.
static void Consolidate(TreeIO& io, PostingTreeNode& node, const BlockPosting* added,
    std::vector<StorageExtent>* retired)
{
    std::vector<BlockPosting> delta = node.delta;
    if (added != nullptr) {
        delta.push_back(*added);
    }
    MergeRows(io.index, delta);
    std::vector<BlockDirectoryEntry> result;
    size_t next = 0;
    for (size_t n = 0; n < node.blocks.size(); ++n) {
        const auto& block = node.blocks[n];
        size_t end = next;
        while (end < delta.size() && delta[end].key < block.header.firstKey) {
            ++end;
        }
        if (end != next) {
            WriteRows(io, std::vector<BlockPosting>(delta.begin() + next, delta.begin() + end), result);
            next = end;
        }
        while (end < delta.size() && delta[end].key <= block.header.lastKey) {
            ++end;
        }
        if (n + 1 == node.blocks.size() && block.header.postingCount < POSTING_TREE_MAX_BLOCK_POSTINGS &&
            end == next && next < delta.size() && delta[next].key > block.header.lastKey) {
            end = delta.size();
        }
        if (end == next) {
            result.push_back(block);
            continue;
        }
        std::vector<BlockPosting> rows;
        ReadRows(io, block, rows);
        if (io.stats != nullptr) {
            io.stats->postingsRewritten += rows.size();
            io.stats->postingBytesRewritten += PayloadBytes(block.header);
        }
        rows.insert(rows.end(), delta.begin() + next, delta.begin() + end);
        MergeRows(io.index, rows);
        WriteRows(io, rows, result);
        RetireBlock(block, retired);
        next = end;
    }
    if (next != delta.size()) {
        WriteRows(io, std::vector<BlockPosting>(delta.begin() + next, delta.end()), result);
    }
    node.blocks.swap(result);
    node.delta.clear();
    ++node.generation;
    if (io.stats != nullptr) {
        ++io.stats->leafRepacks;
    }
}

static bool Fits(const PostingTreeNode& node, size_t capacity)
{
    std::vector<uint8_t> bytes;
    return EncodePostingTreeNode(node, capacity, bytes);
}

static void Split(TreeIO& io, const DirectoryRef& ref, PostingTreeNode& node, bool root)
{
    if (!node.delta.empty() || (node.level == 0 ? node.blocks.size() : node.children.size()) < 2 ||
        ref.bytes != POSTING_TREE_LARGE_BYTES || node.level >= 32) {
        TreeLimit();
    }
    const size_t count = node.level == 0 ? node.blocks.size() : node.children.size();
    PostingTreeNode left;
    PostingTreeNode right;
    bool fit = false;
    // Try the center first, then all alternatives. Descriptors carry a
    // variable number of impacts, so count alone is not a capacity proof.
    for (size_t attempt = 0; attempt < count; ++attempt) {
        const size_t middle = attempt == 0 ? count / 2 : attempt;
        if (middle == 0 || middle >= count) {
            continue;
        }
        left = node;
        right = node;
        if (node.level == 0) {
            left.blocks.assign(node.blocks.begin(), node.blocks.begin() + middle);
            right.blocks.assign(node.blocks.begin() + middle, node.blocks.end());
            left.highKey = right.blocks.front().header.firstKey;
        } else {
            left.children.assign(node.children.begin(), node.children.begin() + middle);
            right.children.assign(node.children.begin() + middle, node.children.end());
            left.highKey = left.children.back().highKey;
        }
        if (Fits(left, ref.bytes) && Fits(right, ref.bytes)) {
            fit = true;
            break;
        }
    }
    if (!fit) {
        TreeLimit();
    }
    // Right is durable before the left advertises its fence/rightlink.
    right.generation = 1;
    const DirectoryRef rightRef = io.Create(right, ref.bytes);
    left.right = rightRef;
    ++left.generation;
    if (root) {
        left.generation = 1;
        const DirectoryRef leftRef = io.Create(left, ref.bytes);
        PostingTreeNode parent;
        parent.level = node.level + 1;
        parent.generation = node.generation + 1;
        parent.highKey = node.highKey;
        parent.children = {{left.highKey, leftRef}, {right.highKey, rightRef}};
        io.Store(ref, parent);
    } else {
        io.Store(ref, left);
    }
    if (io.stats != nullptr) {
        if (node.level == 0) {
            ++io.stats->leafSplits;
        } else {
            ++io.stats->internalSplits;
        }
    }
}

// Reconcile the selected child's former interval after a split. This also
// repairs a parent left behind by a crash between sibling publication and
// parent installation. Untouched parent entries are not rewritten.
static bool RefreshChild(TreeIO& io, PostingTreeNode& parent, size_t selected)
{
    const PostingTreeChild original = parent.children[selected];
    DirectoryRef ref = original.node;
    std::vector<PostingTreeChild> replacements;
    RowKey previous = selected == 0 ? 0 : parent.children[selected - 1].highKey;
    for (size_t walk = 0;; ++walk) {
        if (walk == MAX_TREE_WALK) {
            InvalidTree(io.index);
        }
        PostingTreeNode child;
        io.Read(ref, child);
        if (child.level + 1 != parent.level || child.highKey <= previous || child.highKey > original.highKey) {
            InvalidTree(io.index);
        }
        replacements.push_back({child.highKey, ref});
        if (child.highKey == original.highKey) {
            break;
        }
        previous = child.highKey;
        if (child.right.Empty()) {
            InvalidTree(io.index);
        }
        ref = child.right;
    }
    if (replacements.size() == 1 && SameRef(replacements[0].node, original.node)) {
        return false;
    }
    parent.children.erase(parent.children.begin() + selected);
    parent.children.insert(parent.children.begin() + selected, replacements.begin(), replacements.end());
    ++parent.generation;
    return true;
}

static void InsertStructural(TreeIO& io, DirectoryRef ref, const BlockPosting& posting,
    std::vector<StorageExtent>* retired, bool root, unsigned depth = 0)
{
    if (depth > 32) {
        InvalidTree(io.index);
    }
    PostingTreeNode node;
    io.Read(ref, node);
    for (size_t walk = 0; posting.key >= node.highKey; ++walk) {
        if (root || node.right.Empty() || walk == MAX_TREE_WALK) {
            InvalidTree(io.index);
        }
        ref = node.right;
        io.Read(ref, node);
    }
    if (node.level == 0) {
        if (ExistingPosting(io, node, posting)) {
            return;
        }
        const auto appended = AppendPostingTreeDelta(node, posting, ref.bytes);
        if (appended == PostingTreeDeltaResult::Invalid) {
            InvalidTree(io.index);
        }
        if (appended == PostingTreeDeltaResult::Added) {
            io.Store(ref, node);
            if (io.stats != nullptr) {
                ++io.stats->deltaAppends;
            }
            return;
        }
        Consolidate(io, node, &posting, retired);
    } else {
        const size_t child = FindPostingTreeChild(node, posting.key);
        if (child == node.children.size()) {
            InvalidTree(io.index);
        }
        InsertStructural(io, node.children[child].node, posting, retired, false, depth + 1);
        if (!RefreshChild(io, node, child)) {
            return;
        }
    }
    if (Fits(node, ref.bytes)) {
        io.Store(ref, node);
    } else {
        Split(io, ref, node, root);
    }
}

static DirectoryRef FindLeaf(TreeIO& io, DirectoryRef ref, RowKey key, PostingTreeNode& node,
    std::vector<uint8_t>* saved = nullptr)
{
    for (size_t walk = 0; walk < MAX_TREE_WALK; ++walk) {
        io.Read(ref, node, saved);
        if (key >= node.highKey) {
            if (node.right.Empty()) {
                InvalidTree(io.index);
            }
            ref = node.right;
        } else if (node.level == 0) {
            return ref;
        } else {
            const size_t child = FindPostingTreeChild(node, key);
            if (child == node.children.size()) {
                InvalidTree(io.index);
            }
            ref = node.children[child].node;
        }
    }
    InvalidTree(io.index);
    return DirectoryRef();
}

} // namespace

bool IsPostingTreeRef(Relation index, const StorageRoot& storage, const DirectoryRef& ref, ScanCounters* counters)
{
    if (ref.Empty() || ref.slot == 0 || !posting_tree_detail::Capacity(ref.bytes)) {
        return false;
    }
    StorageRoot local = storage;
    local.directory = Extent(ref);
    std::vector<uint8_t> bytes;
    ReadPositionDirectory(index, local, bytes, counters);
    return IsPostingTreeNode(PostingBlockBytes(bytes));
}

DirectoryRef InsertPostingTree(Relation index, const StorageRoot& storage, const DirectoryRef& root,
    const BlockPosting& posting, std::vector<StorageExtent>* retired, PositionIOBudget* budget,
    bool building, PostingTreeWriteStats* stats)
{
    TreeIO io{index, storage, budget, building, stats, nullptr};
    if (root.Empty()) {
        PostingTreeNode node;
        const auto result = AppendPostingTreeDelta(node, posting, POSTING_TREE_SMALL_BYTES);
        if (result == PostingTreeDeltaResult::Added) {
            if (stats != nullptr) {
                ++stats->deltaAppends;
            }
            return io.Create(node, POSTING_TREE_SMALL_BYTES);
        }
        if (result == PostingTreeDeltaResult::Invalid) {
            InvalidTree(index);
        }
        Consolidate(io, node, &posting, retired);
        return io.Create(node, POSTING_TREE_LARGE_BYTES);
    }
    if (!Large(root)) {
        // The caller's bucket lock serializes small append and promotion.
        PostingTreeNode node;
        io.Read(root, node);
        if (node.level != 0 || !node.right.Empty()) {
            InvalidTree(index);
        }
        if (ExistingPosting(io, node, posting)) {
            return root;
        }
        const auto result = AppendPostingTreeDelta(node, posting, root.bytes);
        if (result == PostingTreeDeltaResult::Added) {
            io.Store(root, node);
            if (stats != nullptr) {
                ++stats->deltaAppends;
            }
            return root;
        }
        if (result == PostingTreeDeltaResult::Invalid) {
            InvalidTree(index);
        }
        Consolidate(io, node, &posting, retired);
        const DirectoryRef replacement = io.Create(node, POSTING_TREE_LARGE_BYTES);
        if (retired != nullptr) {
            retired->push_back(Extent(root));
        }
        if (stats != nullptr) {
            ++stats->rootPromotions;
        }
        return replacement;
    }

    ItemPointerData tuple = RootTuple(root);
    LockTuple(index, &tuple, ShareLock);
    for (;;) {
        CHECK_FOR_INTERRUPTS();
        PostingTreeNode node;
        std::vector<uint8_t> before;
        const DirectoryRef leaf = FindLeaf(io, root, posting.key, node, &before);
        if (ExistingPosting(io, node, posting)) {
            UnlockTuple(index, &tuple, ShareLock);
            return root;
        }
        const auto result = AppendPostingTreeDelta(node, posting, leaf.bytes);
        if (result == PostingTreeDeltaResult::Invalid) {
            InvalidTree(index);
        }
        if (result != PostingTreeDeltaResult::Added) {
            break;
        }
        std::vector<uint8_t> after;
        if (!EncodePostingTreeNode(node, leaf.bytes, after)) {
            TreeLimit();
        }
        if (CompareReplacePositionDirectorySlot(index, Extent(leaf), before, after)) {
            if (stats != nullptr) {
                ++stats->deltaAppends;
                ++stats->nodeWrites;
            }
            UnlockTuple(index, &tuple, ShareLock);
            return root;
        }
        if (stats != nullptr) {
            ++stats->deltaConflicts;
        }
    }
    // Never upgrade a held shared lock: competing writers would deadlock.
    UnlockTuple(index, &tuple, ShareLock);
    LockTuple(index, &tuple, ExclusiveLock);
    InsertStructural(io, root, posting, retired, true);
    UnlockTuple(index, &tuple, ExclusiveLock);
    return root;
}

DirectoryRef BuildPostingTree(Relation index, const std::vector<BlockDirectoryEntry>& blocks, bool building,
    PositionIOBudget* budget, PostingTreeWriteStats* stats)
{
    if (blocks.empty()) {
        return DirectoryRef();
    }
    const StorageRoot storage = ReadPositionRoot(index);
    TreeIO io{index, storage, budget, building, stats, nullptr};
    std::vector<PostingTreeNode> nodes(1);
    for (const auto& block : blocks) {
        if (block.header.postingCount > POSTING_TREE_MAX_BLOCK_POSTINGS ||
            (!nodes.back().blocks.empty() && nodes.back().blocks.back().header.lastKey >= block.header.firstKey)) {
            InvalidTree(index);
        }
        nodes.back().blocks.push_back(block);
        std::vector<uint8_t> encoded;
        const bool fits = EncodePostingTreeNode(nodes.back(), POSTING_TREE_LARGE_BYTES, encoded);
        const size_t used = fits ? static_cast<size_t>(block_detail::ReadFixed(encoded.data() + 44, 4)) :
            POSTING_TREE_LARGE_BYTES;
        if ((!fits || used > POSTING_TREE_LARGE_BYTES - POSTING_TREE_DELTA_BYTES) &&
            nodes.back().blocks.size() > 1) {
            nodes.back().blocks.pop_back();
            nodes.back().highKey = block.header.firstKey;
            nodes.emplace_back();
            nodes.back().blocks.push_back(block);
        }
    }
    if (nodes.size() == 1 && Fits(nodes.front(), POSTING_TREE_SMALL_BYTES)) {
        return io.Create(nodes.front(), POSTING_TREE_SMALL_BYTES);
    }
    for (;;) {
        std::vector<PostingTreeChild> children(nodes.size());
        DirectoryRef right;
        for (size_t n = nodes.size(); n-- > 0;) {
            nodes[n].right = right;
            right = io.Create(nodes[n], POSTING_TREE_LARGE_BYTES);
            children[n] = {nodes[n].highKey, right};
        }
        if (children.size() == 1) {
            return children.front().node;
        }
        const uint16_t level = nodes.front().level + 1;
        if (level > 32) {
            TreeLimit();
        }
        nodes.clear();
        nodes.emplace_back();
        nodes.back().level = level;
        for (const auto& child : children) {
            nodes.back().children.push_back(child);
            nodes.back().highKey = child.highKey;
            if (!Fits(nodes.back(), POSTING_TREE_LARGE_BYTES)) {
                nodes.back().children.pop_back();
                if (nodes.back().children.empty()) {
                    TreeLimit();
                }
                nodes.back().highKey = nodes.back().children.back().highKey;
                nodes.emplace_back();
                nodes.back().level = level;
                nodes.back().children.push_back(child);
                nodes.back().highKey = child.highKey;
            }
        }
    }
}

bool CapturePostingTree(Relation index, const StorageRoot& storage, const DirectoryRef& root,
    std::vector<std::vector<BlockDirectoryEntry>>& segments, PositionTileSnapshots& snapshots,
    ScanCounters* counters, PositionIOBudget* budget)
{
    TreeIO io{index, storage, budget, false, nullptr, counters};
    ItemPointerData tuple = RootTuple(root);
    if (Large(root)) {
        LockTuple(index, &tuple, ShareLock);
    }
    PostingTreeNode node;
    DirectoryRef ref = FindLeaf(io, root, 0, node);
    std::vector<BlockDirectoryEntry> base;
    std::vector<BlockDirectoryEntry> delta;
    std::set<uint64_t> visited;
    RowKey previousFence = 0;
    for (;;) {
        if (!visited.insert(PositionAddress(ref.firstBlock, ref.slot)).second || node.level != 0 ||
            node.highKey <= previousFence || (!base.empty() && !node.blocks.empty() &&
                base.back().header.lastKey >= node.blocks.front().header.firstKey)) {
            InvalidTree(index);
        }
        base.insert(base.end(), node.blocks.begin(), node.blocks.end());
        if (!node.delta.empty()) {
            PostingBlockData data;
            if (!EncodePostingBlock(node.delta, &data)) {
                InvalidTree(index);
            }
            BlockDirectoryEntry entry;
            // Physical position addresses use at most 48 bits. Private delta
            // IDs are recognized by RelationPostingSource before disk lookup.
            entry.block = UINT64_MAX - snapshots.size();
            while (snapshots.find(entry.block) != snapshots.end()) {
                --entry.block;
            }
            if (!DecodePostingBlockHeader(PostingBlockBytes(data.header.data(), data.header.size()), &entry.header)) {
                InvalidTree(index);
            }
            entry.impacts = BuildBlockImpacts(node.delta);
            snapshots.emplace(entry.block, std::move(data));
            delta.push_back(std::move(entry));
        }
        previousFence = node.highKey;
        if (node.right.Empty()) {
            if (node.highKey != UINT64_MAX) {
                InvalidTree(index);
            }
            break;
        }
        ref = node.right;
        io.Read(ref, node);
    }
    if (Large(root)) {
        UnlockTuple(index, &tuple, ShareLock);
    }
    segments.clear();
    if (!delta.empty()) {
        segments.push_back(std::move(delta));
    }
    if (!base.empty()) {
        segments.push_back(std::move(base));
    }
    return true;
}

void MarkPostingTree(Relation index, const StorageRoot& storage, const DirectoryRef& root, PositionPageMap& pages)
{
    TreeIO io{index, storage, nullptr, false, nullptr, nullptr};
    std::vector<DirectoryRef> pending{root};
    std::set<uint64_t> visited;
    while (!pending.empty()) {
        const DirectoryRef ref = pending.back();
        pending.pop_back();
        if (!visited.insert(PositionAddress(ref.firstBlock, ref.slot)).second) {
            continue;
        }
        MarkPositionDirectoryExtent(index, pages, Extent(ref));
        PostingTreeNode node;
        io.Read(ref, node);
        if (!node.right.Empty()) {
            pending.push_back(node.right);
        }
        for (const auto& child : node.children) {
            pending.push_back(child.node);
        }
        for (const auto& block : node.blocks) {
            MarkPositionPostingExtent(index, pages, block);
        }
    }
}

} // namespace bm25_position
