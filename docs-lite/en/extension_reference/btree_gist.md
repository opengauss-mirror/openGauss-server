# btree_gist

## Overview

btree_gist provides GiST index classes for common scalar types, version 1.7. It combines scalar conditions in multicolumn GiST indexes and supports nearest-neighbor searches for types with distance operators.

## Limitations

- No manual configuration of `shared_preload_libraries` is required.
- Supports Astore GiST, but not UStore GiST.
- Does not provide unique indexes, EXCLUDE constraints, or GiST index-only scans.
- The macaddr8 type is unsupported; six-byte macaddr is supported.
- Run REINDEX on old float4/float8 GiST indexes containing NaN to repair their existing index bounds.
- Dropping this extension is disabled by default. After you set `support_extended_features` to `on` and restart the instance, you can run `DROP EXTENSION` if no other objects depend on this extension.

## Installation

For build prerequisites, see [Setting up the Build Environment for openGauss Lite](https://docs.opengauss.org/en/docs/latest-lite/compilation_guide/setting_up_the_build_environment.html). The following commands require an openGauss Lite source tree built with configure/Make.

Use `contrib/btree_gist` in that source tree. From the openGauss source root, build and install the extension separately:

```bash
make -C contrib/btree_gist all install
```

Run the following statements in the target database:

```sql
CREATE EXTENSION btree_gist;
```

## Common Features

| Feature | Description |
|---|---|
| Scalar comparisons | Comparison conditions for integers, floating-point values, numeric, date/time, interval, text, network addresses, UUID, enum, Boolean, and other supported types |
| Multicolumn GiST | Combines multiple scalar columns, or scalar columns with other GiST index classes |
| Distance operator <-> | Distances for smallint, integer, bigint, real, double precision, money, oid, timestamp, timestamptz, time, date, and interval |
| Nearest-neighbor search | Uses ORDER BY column <-> target LIMIT n for types supporting distance |

GiST invokes index support functions automatically; manual calls are unnecessary.

## Examples

### Multicolumn Indexes with UUID and Boolean Conditions

```sql
CREATE TABLE gist_example(id integer, item uuid, enabled boolean)
WITH (storage_type=astore);
INSERT INTO gist_example VALUES
    (1, '00000000-0000-0000-0000-000000000001', true),
    (2, '00000000-0000-0000-0000-000000000002', false);
CREATE INDEX gist_example_multi ON gist_example USING gist(item, enabled);
SELECT id FROM gist_example
WHERE item = '00000000-0000-0000-0000-000000000001'::uuid AND enabled;
-- Returns 1.
```

### Distances and Nearest Neighbors

```sql
SELECT 10 <-> 13 AS distance;
-- Returns 3.
CREATE TABLE gist_distance_example(value integer) WITH (storage_type=astore);
INSERT INTO gist_distance_example VALUES (2), (8), (11);
CREATE INDEX gist_distance_example_idx ON gist_distance_example USING gist(value);
SELECT value, value <-> 9 AS distance
FROM gist_distance_example ORDER BY value <-> 9 LIMIT 2;
-- Returns 8 and 11, with distances 1 and 2, respectively.
```

### Enum Indexes

```sql
CREATE TYPE gist_priority AS ENUM ('low', 'normal', 'high');
CREATE TABLE gist_tasks(priority gist_priority) WITH (storage_type=astore);
INSERT INTO gist_tasks VALUES ('low'), ('normal'), ('high');
CREATE INDEX gist_tasks_idx ON gist_tasks USING gist(priority);
SELECT priority FROM gist_tasks WHERE priority >= 'normal'::gist_priority
ORDER BY priority;
```

## Upgrade and Downgrade

If version 1.0 is already installed, use ALTER EXTENSION instead of CREATE EXTENSION. Before downgrading, remove indexes using the new UUID, enum, or Boolean index classes and their dependencies.

```sql
ALTER EXTENSION btree_gist UPDATE TO '1.7';
-- Downgrade:
ALTER EXTENSION btree_gist UPDATE TO '1.0';
```

## Removing the Extension

```sql
DROP EXTENSION btree_gist;
```
