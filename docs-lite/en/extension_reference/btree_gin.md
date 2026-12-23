# btree_gin

## Overview

btree_gin provides GIN index classes for common scalar types, version 1.3. It combines scalar conditions with array, full-text search, and other conditions in a multicolumn GIN index.

## Limitations

- No manual configuration of `shared_preload_libraries` is required.
- Supports Astore GIN, but not UStore GIN.
- Does not provide unique indexes, ordered scans, or nearest-neighbor ordering.
- The macaddr8 type is unsupported. interval comparisons follow native openGauss semantics.
- Conditions containing only IS NULL or IS NOT NULL are not guaranteed to use this index.
- Dropping this extension is disabled by default. After you set `support_extended_features` to `on` and restart the instance, you can run `DROP EXTENSION` if no other objects depend on this extension.

## Installation

For build prerequisites, see [Setting up the Build Environment for openGauss Lite](https://docs.opengauss.org/en/docs/latest-lite/compilation_guide/setting_up_the_build_environment.html). The following commands require an openGauss Lite source tree built with configure/Make.

Use `contrib/btree_gin` in that source tree. From the openGauss source root, build and install the extension separately:

```bash
make -C contrib/btree_gin all install
```

Run the following statements in the target database:

```sql
CREATE EXTENSION btree_gin;
```

## Common Features

Supports `<`, `<=`, `=`, `>=`, and `>` conditions for integers, floating-point values, numeric, date/time, interval, text, network addresses, UUID, enum, name, boolean, bpchar, and other supported types. GIN invokes index support functions automatically; manual calls are unnecessary.

## Examples

### Combined Scalar and Array Queries

```sql
CREATE TABLE gin_example(id integer, item uuid, enabled boolean, tags integer[])
WITH (storage_type=astore);
INSERT INTO gin_example VALUES
    (1, '00000000-0000-0000-0000-000000000001', true, ARRAY[1,2]),
    (2, '00000000-0000-0000-0000-000000000002', false, ARRAY[2,3]);
CREATE INDEX gin_example_multi ON gin_example USING gin(item, enabled, tags);
SELECT id FROM gin_example WHERE enabled AND tags @> ARRAY[1];
-- Returns 1.
SELECT id FROM gin_example
WHERE item >= '00000000-0000-0000-0000-000000000002'::uuid;
-- Returns 2.
```

### Enum and Range Queries

```sql
CREATE TYPE gin_priority AS ENUM ('low', 'normal', 'high');
CREATE TABLE gin_tasks(priority gin_priority, score integer)
WITH (storage_type=astore);
INSERT INTO gin_tasks VALUES ('low', 10), ('normal', 50), ('high', 90);
CREATE INDEX gin_tasks_idx ON gin_tasks USING gin(priority, score);
SELECT priority, score FROM gin_tasks
WHERE priority >= 'normal'::gin_priority AND score >= 50 ORDER BY score;
```

Compared with an ordinary B-tree, this extension is primarily useful for combining different GIN conditions. The optimizer decides whether to use the index.

## Upgrade and Downgrade

If version 1.0 is already installed, use ALTER EXTENSION instead of CREATE EXTENSION. Before downgrading, remove indexes using the new date, enum, UUID, name, boolean, or bpchar index classes and their dependencies.

```sql
ALTER EXTENSION btree_gin UPDATE TO '1.3';
-- Downgrade:
ALTER EXTENSION btree_gin UPDATE TO '1.0';
```

## Removing the Extension

```sql
DROP EXTENSION btree_gin;
```
