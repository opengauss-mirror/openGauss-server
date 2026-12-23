# pg_stat_statements

## Overview

pg_stat_statements aggregates SQL statistics by user, database, query fingerprint, and whether the statement is top-level. Version 1.11 helps identify statements with high cumulative execution time, frequent calls, or substantial block reads.

## Limitations

- An administrator must manually add `pg_stat_statements` to `shared_preload_libraries` and restart the instance. Use the matching modified kernel and module.
- The 10 `jit_*` fields return NULL, indicating that the corresponding statistics are unsupported.
- Block activity for ordinary temporary tables is counted in shared_*; temp_* represents temporary files created by sorting, hashing, and similar operations.
- queryid is not guaranteed to remain consistent across versions. Persisted statistics in an older binary format are not retained after a binary upgrade.
- Only users with the required administrative privileges can view other users' SQL text and queryid. Reset functions are not granted to PUBLIC by default.
- Dropping this extension is disabled by default. After you set `support_extended_features` to `on` and restart the instance, you can run `DROP EXTENSION` if no other objects depend on this extension.

## Installation

For build prerequisites, see [Setting up the Build Environment for openGauss Lite](https://docs.opengauss.org/en/docs/latest-lite/compilation_guide/setting_up_the_build_environment.html). The following commands require an openGauss Lite source tree built with configure/Make.

Use `contrib/pg_stat_statements` in that source tree. From the openGauss source root, build and install the extension separately:

```bash
make -C contrib/pg_stat_statements all install
```

An administrator must manually add `pg_stat_statements` to the `shared_preload_libraries` list in `postgresql.conf`, preserving existing library names. The following shows only this extension's setting. Restart the instance after changing it:

```conf
shared_preload_libraries = 'pg_stat_statements'
```

Run the following statements in the target database:

```sql
CREATE EXTENSION pg_stat_statements;
```

## GUC Parameters

### pg_stat_statements.max

**Parameter description**: Sets the maximum number of statement statistics entries to retain. When this limit is reached, the extension evicts entries to make room for new statements.

This parameter is a POSTMASTER parameter.

**Value range**: Integer from `100` to `1073741823`, inclusive.

**Default value**: `5000`

### pg_stat_statements.track

**Parameter description**: Selects which statements to track. `top` tracks only top-level statements, `all` includes nested statements, and `none` disables collection.

This parameter is a SUSET parameter.

**Value range**: Enumerated type. Valid values are `top`, `all`, `none`.

**Default value**: `top`

### pg_stat_statements.track_utility

**Parameter description**: Controls whether the extension collects statistics for utility statements.

This parameter is a SUSET parameter.

**Value range**: Boolean

- **on** collects statistics for utility statements.
- **off** excludes utility statements from statistics collection.

**Default value**: **on**

### pg_stat_statements.track_planning

**Parameter description**: Controls whether the extension records the number of times a statement is planned and the time spent planning it.

This parameter is a SUSET parameter.

**Value range**: Boolean

- **on** records the number of planning operations and the time spent planning.
- **off** stops collecting statistics for subsequent planning operations.

**Default value**: **off**

### pg_stat_statements.save

**Parameter description**: Controls whether the extension saves statement statistics during a clean shutdown and restores them at the next startup.

This parameter is a SIGHUP parameter.

**Value range**: Boolean

- **on** saves statistics at clean shutdown and restores them at the next startup.
- **off** discards statistics at shutdown.

**Default value**: **on**

## Interface Reference

To collect I/O timings, also enable the kernel parameter track_io_timing.

| Interface | Description |
|---|---|
| pg_stat_statements view | Query text, planning/execution counts and times, rows, buffers, I/O, WAL, and statistics start times |
| pg_stat_statements(showtext boolean) | Returns the same statistics; false avoids reading query text |
| pg_stat_statements_info view, pg_stat_statements_info() | Eviction count dealloc and global reset time stats_reset |
| pg_stat_statements_reset(userid oid=0, dbid oid=0, queryid bigint=0, minmax_only boolean=false) | Resets matching entries; 0 means no filter. true resets only minimum/maximum times. Returns the reset time |

Time fields are in milliseconds, and wal_bytes is in bytes. In the main view, stats_since and minmax_stats_since indicate the start times for cumulative statistics and minimum/maximum timings, respectively.

## Examples

### Query Normalization and Timings

```sql
SET pg_stat_statements.track_planning = on;
CREATE TABLE pgss_example(id integer, payload text) WITH (storage_type=astore);
INSERT INTO pgss_example
SELECT i, repeat('x', 50) FROM generate_series(1, 1000) AS i;
SELECT sum(id) FROM pgss_example WHERE id > 10;
SELECT sum(id) FROM pgss_example WHERE id > 20;

SELECT queryid, query, plans, calls, rows, total_plan_time, total_exec_time,
       mean_exec_time, shared_blks_hit, shared_blks_read, wal_bytes
FROM pg_stat_statements
WHERE dbid = (SELECT oid FROM pg_database WHERE datname = current_database())
ORDER BY total_exec_time DESC LIMIT 10;
```

The two sum queries differ only in constants and share one statistics entry. In a fresh test environment, this entry has calls = 2.

### Reading and Resetting Statistics

```sql
SELECT * FROM pg_stat_statements_info;
SELECT * FROM pg_stat_statements_info();
SELECT queryid, calls FROM pg_stat_statements(false) LIMIT 10;
-- Reset only minimum/maximum times for the current database:
SELECT pg_stat_statements_reset(0,
    (SELECT oid FROM pg_database WHERE datname = current_database()), 0, true);
-- Clear statistics for the current database:
SELECT pg_stat_statements_reset(0,
    (SELECT oid FROM pg_database WHERE datname = current_database()), 0, false);
-- Clear all statistics:
SELECT pg_stat_statements_reset();
```

## Upgrade and Downgrade

If version 1.1 is already installed, use ALTER EXTENSION instead of CREATE EXTENSION. Before upgrading or downgrading, handle business objects that depend on the statistics views. Downgrading restores the old SQL interfaces, not the old binary.

```sql
ALTER EXTENSION pg_stat_statements UPDATE TO '1.11';
-- Downgrade:
ALTER EXTENSION pg_stat_statements UPDATE TO '1.1';
```

## Removing the Extension

```sql
DROP EXTENSION pg_stat_statements;
```
