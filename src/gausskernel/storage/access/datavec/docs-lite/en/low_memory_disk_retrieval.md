# Ultra-Low-Memory Disk Retrieval

## Introduction

With the widespread adoption of AI applications such as recommendation systems, image recognition, and natural language processing, vector data scales rapidly from the millions to the hundreds of millions, making memory the primary cost factor in large-scale vector retrieval. DiskANN reduces memory consumption through a hybrid architecture of graph indexing and disk storage, but its index still stores complete raw vectors, resulting in retrieval memory usage proportional to the original data size. Ultra-low-memory disk retrieval builds upon DiskANN by introducing PCA dimensionality reduction and RaBitQ quantization. The index stores only compressed encodings, graph traversal uses bitwise operations to estimate distances, and the candidate set is refined with exact distances using raw vectors from the heap table. This further reduces index size and retrieval memory while maintaining query performance and recall, making it suitable for memory-constrained large-scale vector retrieval scenarios.

This feature was introduced in openGauss 8.0.0-RC1. This chapter describes the usage of the ultra-low-memory disk retrieval feature in the openGauss DataVec vector engine to help users complete operations successfully.

## Customer Value

- **Reduced memory and storage costs**: The index no longer stores raw vectors, and graph traversal only reads compressed encodings, allowing machines with the same configuration to handle larger-scale vector data.
- **Maintained query performance**: Bitwise distance estimation of compressed encodings has low memory access overhead. Combined with exact distance refinement using raw vectors, it maintains low query latency with high recall.
- **Unchanged usage**: Follows DiskANN SQL syntax for index creation and distance-based sorted queries. Vectors share the same database as business data, with common transaction, permission, backup, and high availability capabilities.
- **Sustainable data changes**: Supports INSERT, UPDATE, DELETE, and VACUUM. Use REINDEX to reorganize the index after large-scale additions or deletions; for indexes with non-zero `pca_dim`, the number of valid vectors during REINDEX must still be no less than 16,384.

## Feature Principles

Ultra-low-memory disk retrieval uses the Vamana graph index from DiskANN, replacing raw vectors in the index with compressed encodings to reduce memory usage. The implementation principles are as follows:

- **Vector compression**

    PCA dimensionality reduction projects vectors onto the principal component directions with the largest variance to shorten encoding length. When `pca_dim` is 0, no dimensionality reduction is applied. RaBitQ quantization performs 1-bit or 2-bit quantization on each dimension of the transformed vectors, producing fixed-length compressed encodings. The PCA projection and random orthogonal rotation are trained and solidified at index creation time. Subsequently inserted data uses the same transformation without retraining.

- **Hybrid storage architecture**

    Index: stores compressed encodings and the Vamana graph structure for graph traversal and candidate set filtering.

    Heap table: stores complete raw vectors for exact distance calculation of the candidate set.

- **Index retrieval**

    The graph traversal stage only reads compressed encodings, uses bitwise operations to estimate distances, and maintains a candidate set according to `diskann_probes`. After the candidate set is determined, the system reads raw vectors from the heap table to calculate exact distances and sort the output. Quantization error only affects recall, not the returned distance values.

## Dependencies

- [Vector Database Feature](./datavec_overview.md)
- [DISKANN](./diskann.md)
- [RABITQ](./rabitq.md)

## Using Ultra-Low-Memory Disk Retrieval

### Enabling the Feature

Set the index parameter `enable_rabitq = on` to enable ultra-low-memory disk retrieval. When enabled, the index uses a new disk format (metadata version is 2) and no longer stores raw vectors.

### Disabling the Feature

Set the index parameter `enable_rabitq = off` (default) to disable ultra-low-memory disk retrieval.

### Creating an Index

```
openGauss=# CREATE INDEX [INDEX_NAME]
ON [TABLE_NAME]
USING diskann (COLUMN_NAME [TYPE]_[DISTANCE_FUN]_ops)
with (enable_rabitq = on, pca_dim = <PCA_DIM>, rabitq_bits = <BITS>, index_size = <INDEX_SIZE>);
```

- `INDEX_NAME` - Index name
- `TABLE_NAME` - Table name
- `COLUMN_NAME` - Vector data column name

It is recommended to import data before creating the index. When setting `pca_dim`, the table must contain no fewer than 16,384 rows of data, which is used to train the dimensionality reduction matrix.

### Index Operators

DISKANN index operator format: `[TYPE]_[DISTANCE_FUN]_ops`

- `TYPE` - Vector type
    - vector

Supported vector data dimensions:

Name | Dimension Limit
--- | ---
vector | 16,000

- `DISTANCE_FUN` - Distance function
    - l2
    - ip
    - cosine

Index Operator | Operator | Description
--- |--- |---
vector_l2_ops | <-> |L2 distance
vector_ip_ops | <#> |Inner product
vector_cosine_ops | <=> |Cosine distance

### Index Options

- `enable_rabitq` - Controls whether to enable ultra-low-memory disk retrieval. Default is off; when enabled, both `enable_pq` and `enable_vector_payload_storage` must be turned off.
- `pca_dim` - Dimensionality after PCA reduction. Value is 0 (no reduction, default) or 8 ~ dimension-1. Must be used with `enable_rabitq = on`, and the table must contain no fewer than 16,384 rows.
- `rabitq_bits` - Quantization bits per dimension. Value is 1 or 2 (default is 1). Must be used with `enable_rabitq = on`.
- `index_size` - Index build parameter affecting recall accuracy and build time. Value range is 16 ~ 1000 (default is 100). Recommended to set to 50 for million-scale datasets.

`enable_rabitq`, `pca_dim`, and `rabitq_bits` determine the disk format of the index. They cannot be modified via ALTER INDEX after the index is built; the index must be deleted and recreated.

**Example:** Create an ultra-low-memory disk retrieval index using L2 distance with 1-bit quantization and no dimensionality reduction.

```
openGauss=# CREATE INDEX ON items USING diskann (embedding vector_l2_ops) WITH (enable_rabitq = on);
```

**Example:** Create an ultra-low-memory disk retrieval index using cosine distance with PCA reduction to 448 dimensions and 2-bit quantization, suitable for high-dimensional, tens-of-millions-scale datasets.

```
openGauss=# CREATE INDEX ON items USING diskann (embedding vector_cosine_ops) WITH (enable_rabitq = on, pca_dim = 448, rabitq_bits = 2);
```

**Example:** The following statements will report errors.

```
openGauss=# CREATE INDEX ON items USING diskann (embedding vector_l2_ops) WITH (enable_rabitq = on, enable_pq = on);
openGauss=# CREATE INDEX ON items USING diskann (embedding vector_l2_ops) WITH (enable_rabitq = on, enable_vector_payload_storage = on);
openGauss=# CREATE INDEX ON items USING diskann (embedding vector_l2_ops) WITH (pca_dim = 32);
openGauss=# ALTER INDEX items_embedding_idx SET (pca_dim = 16);
```

### Build Options

- `parallel_workers` - Parallelism for index building (default is 0). When the data volume is less than the product of parallel build count and `index_size`, serial build is used to improve build accuracy.

```
openGauss=# ALTER TABLE items SET (parallel_workers = 8);
```

- `diskann_build_in_memory` - Build mode, value on/off (default off). When off, vectors are read from the buffer pool on demand during construction, with low memory usage. When on, all vectors are loaded into memory first, then the graph is built. Construction is faster, requiring approximately `4 × rows × dimensions` bytes of additional memory. This parameter only affects the build process, not retrieval.

```
openGauss=# SET diskann_build_in_memory = on;
```

### Query Options

- `diskann_probes` - Candidate set size during query, default is 128, range [1-32768]. For more details, refer to [DataVec Vector Engine Parameters](https://docs.opengauss.org/en/docs/latest-lite/database_reference/datavec_vector_engine_parameters.html). The more dimensions are reduced and the fewer quantization bits are used, the lower the recall with the same `diskann_probes`. You need to increase this value accordingly. When candidates are exhausted and LIMIT is not met, the retrieval automatically doubles and searches again.

```
openGauss=# SET diskann_probes = 64;
```

- `rbq_query_bits` - Sets whether to perform additional scalar quantization on the query vector. Setting this appropriately can improve recall. Default is 8, range [1-8].

```
openGauss=# SET rbq_query_bits = 8;
```

- `enable_seqscan` - Use non-vector index during query (default on).

```
openGauss=# SET enable_seqscan = off;
```

### Querying with an Index

```
openGauss=# SELECT * FROM [TABLE_NAME] ORDER BY [COLUMN_NAME] [operator] [VALUE];
```

- `TABLE_NAME` - Table name
- `COLUMN_NAME` - Column name
- `operator` - Distance calculation operator, which must match the distance method used when creating the index
- `VALUE` - Query vector

**Example:** Query the top 10 most similar vectors to [1,2,3,4] in the items table using L2 distance.

```
openGauss=# SET diskann_probes = 128;
openGauss=# SELECT id FROM items ORDER BY embedding <-> '[1,2,3,4]' LIMIT 10;
```

### Add, Delete, and Update

INSERT/UPDATE/DELETE/VACUUM use standard SQL with no new syntax.

Newly inserted vectors follow the transformation and quantization parameters from index creation, using estimated distances to select neighbors for graph entry; completely identical vectors are merged into the same index node, with a maximum of 10 duplicate entries merged per node.

This feature is not affected by the `immediate_delete` option on the main table. DELETE/UPDATE do not require enabling this option in advance. Deleted or updated old vectors are filtered by exact distance refinement during retrieval, and their index entries are cleaned up during VACUUM. Emptied nodes remain as routing nodes and no longer return results.

Index files only grow, never shrink. When data distribution changes due to large-scale insertions, or empty nodes accumulate due to large-scale deletions, use REINDEX to reorganize. REINDEX maintains the original index format. For indexes with non-zero `pca_dim`, REINDEX rescans valid vectors and validates the training row count; the rebuild fails if valid vectors are fewer than 16,384.

```
openGauss=# DELETE FROM items WHERE id = 1;
openGauss=# VACUUM items;
openGauss=# REINDEX INDEX items_embedding_idx;
```

## Configuration Recommendations

- Use the default 1-bit, no-dimensionality-reduction configuration when memory is constrained and vector dimensions are moderate.
- When vector dimensions are high and data volume is above tens of millions, it is recommended to set `pca_dim` and `rabitq_bits = 2`, and increase `diskann_probes` based on recall.
- Import data before creating the index. Confirm the table contains no fewer than 16,384 rows before setting `pca_dim`.
- If the build machine has sufficient memory, set `diskann_build_in_memory = on` to reduce build time.
- PCA training and random orthogonal rotation for high-dimensional vectors will increase build time and transformation matrix memory. Reserve resources based on data dimensions.

## Constraints

- Only supports vector data type. Vector indexes cannot be built when vector column dimensions are not specified. Maximum dimension is 16,000. DiskANN indexes with `enable_rabitq` disabled are still limited to 1,536 dimensions.
- Vector indexes only support ordinary row-store tables, temporary tables, Toast tables, unlogged tables, and segment-page tables. For other tables, only btree and ubtree indexes can be created on vector data.
- DISKANN indexes do not support ustore storage.
- Expression indexes are not supported; indexes must be created directly on vector columns.
- When `enable_rabitq` is enabled, both `enable_pq` and `enable_vector_payload_storage` must be turned off. `pca_dim` and `rabitq_bits` must be used with `enable_rabitq = on`.
- When `pca_dim` is non-zero, the table must contain no fewer than 16,384 rows. Empty tables and small tables can only use ultra-low-memory disk retrieval without dimensionality reduction.
- `enable_rabitq`, `pca_dim`, and `rabitq_bits` cannot be modified via ALTER INDEX. The index must be deleted and recreated.
- Exact distance refinement requires reading raw vectors from the heap table, so index-only scans are not supported.
- To use vector indexes in a B-compatible database, execute `set dolphin.nulls_minimal_policy = false` to disable the nulls processing policy.
- Vector index functionality is not supported when the main-standby environment has ultimate RTO enabled.
- Indexes built by this feature cannot be read by old version nodes that have not completed upgrade. The index must be deleted before version rollback.
- This feature supports ARM/x86 architectures, is compatible with A/B/C/PG databases, and supports parallel build.
