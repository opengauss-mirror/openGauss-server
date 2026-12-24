# pgstattuple

## Overview

pgstattuple inspects physical table and index storage, version 1.5. It provides live/dead tuple, free-space, and index-page statistics for storage analysis and maintenance planning.

## Limitations

- No manual configuration of `shared_preload_libraries` is required.
- Column storage, partitioned tables, bucket/segment storage, and temporary objects belonging to other sessions are unsupported.
- Supports UStore/UBtree. UStore approximate statistics still scan all data pages and do not include undo history or auxiliary files.
- Results describe physical tuple versions and may be affected by concurrent changes during scanning; they are not equivalent to a transaction-consistent count(*).
- Functions are not granted to PUBLIC by default. Grant access individually with GRANT EXECUTE.
- Dropping this extension is disabled by default. After you set `support_extended_features` to `on` and restart the instance, you can run `DROP EXTENSION` if no other objects depend on this extension.

## Installation

For build prerequisites, see [Setting up the Build Environment for openGauss Lite](https://docs.opengauss.org/en/docs/latest-lite/compilation_guide/setting_up_the_build_environment.html). The following commands require an openGauss Lite source tree built with configure/Make.

Use `contrib/pgstattuple` in that source tree. From the openGauss source root, build and install the extension separately:

```bash
make -C contrib/pgstattuple all install
```

Run the following statements in the target database:

```sql
CREATE EXTENSION pgstattuple;
```

## Function Reference

| Function | Description |
|---|---|
| pgstattuple(text/regclass) | Exact scan returning relation length, live/dead tuple counts and bytes, free space, and percentages |
| pgstattuple_approx(regclass) | Approximate live-tuple and free-space statistics, exact dead-tuple statistics, and scanned_percent |
| pgstatindex(text/regclass) | B-tree/UBtree levels, page counts, average leaf density, and fragmentation |
| pg_relpages(text/regclass) | Number of pages in the relation's main fork |
| pgstatginindex(regclass) | GIN version, pending_pages, and pending_tuples |
| pgstathashindex(regclass) | Hash version, counts of page types, live/dead index entries, and free-space percentage |

Lengths are in bytes; percent, density, fragmentation, and scanned_percent are percentages. Astore approximate scans use the visibility map to skip all-visible pages; live-tuple estimates also depend on table statistics.

## Examples

### Table Storage and Approximate Scanning

```sql
CREATE TABLE tuple_example(id integer, payload text, tags integer[])
WITH (storage_type=astore);
INSERT INTO tuple_example
SELECT i, repeat('hello', 20), ARRAY[i % 10]
FROM generate_series(1, 1000) AS i;
DELETE FROM tuple_example WHERE id <= 100;
SELECT * FROM pgstattuple('tuple_example'::text);
SELECT * FROM pgstattuple('tuple_example'::regclass);
SELECT pg_relpages('tuple_example'::text), pg_relpages('tuple_example'::regclass);
VACUUM ANALYZE tuple_example;
SELECT * FROM pgstattuple_approx('tuple_example'::regclass);
```

Whether dead tuples can be reclaimed immediately depends on the transaction cleanup horizon. More free space does not mean the file shrinks immediately.

### B-tree, GIN, and Hash Index Statistics

```sql
CREATE INDEX tuple_example_btree ON tuple_example(id);
CREATE INDEX tuple_example_gin ON tuple_example USING gin(tags);
CREATE INDEX tuple_example_hash ON tuple_example USING hash(id);
SELECT * FROM pgstatindex('tuple_example_btree'::text);
SELECT * FROM pgstatindex('tuple_example_btree'::regclass);
SELECT * FROM pgstatginindex('tuple_example_gin'::regclass);
SELECT * FROM pgstathashindex('tuple_example_hash'::regclass);
```

An empty GIN pending list produces zero pending counts; this does not mean the entire index is empty.

## Upgrade and Downgrade

If version 1.0 is already installed, use ALTER EXTENSION instead of CREATE EXTENSION. Before downgrading, handle objects that depend on new functions.

```sql
ALTER EXTENSION pgstattuple UPDATE TO '1.5';
-- Downgrade:
ALTER EXTENSION pgstattuple UPDATE TO '1.0';
```

## Removing the Extension

```sql
DROP EXTENSION pgstattuple;
```
