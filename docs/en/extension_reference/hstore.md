# hstore

## Overview

hstore provides a text key/value type. This page describes version 1.8. A column can hold multiple attributes, with key, value, containment, JSON/JSONB conversion, and index support.

## Limitations

- No manual configuration of `shared_preload_libraries` is required.
- Keys and values are text. Keys cannot be NULL; values can. Keys are unique, and output order is not guaranteed to match input order.
- The `attrs['key']` subscript syntax is unsupported. Read values with `->` and update them with `||`.
- GiST signatures have a fixed length of 16 bytes; siglen cannot be configured. UStore does not support GIN/GiST.
- Empty-string handling in A compatibility mode follows the database compatibility configuration.
- Dropping this extension is disabled by default. After you set `support_extended_features` to `on` and restart the instance, you can run `DROP EXTENSION` if no other objects depend on this extension.

## Installation and Upgrade

The official openGauss distribution includes hstore, with **1.1** as the default extension version. After installing a distribution containing the hstore 1.8 upgrade script, manually upgrade it in the target database:

```sql
-- Run this first if the database does not yet contain the extension.
CREATE EXTENSION IF NOT EXISTS hstore;

-- Upgrade to 1.8.
ALTER EXTENSION hstore UPDATE TO '1.8';

-- Verify the version; the result should be 1.8.
SELECT extversion FROM pg_extension WHERE extname = 'hstore';
```

Upgrading preserves existing hstore data and indexes. `CREATE EXTENSION IF NOT EXISTS` does not upgrade an installed extension; an existing 1.1 installation still requires `ALTER EXTENSION`. The following examples describe version 1.8.

## Common Interfaces

| Interface | Description |
|---|---|
| hstore(text, text), hstore(text[], text[]) | Constructs hstore from keys and values |
| ->, ?, ?&, ?\| | Reads values; tests whether one, all, or any keys exist |
| @>, <@ | Contains or is contained by |
| \|\|, delete(hstore, text) | Merges or overwrites attributes; deletes a key |
| akeys, avals, each | Returns key arrays, value arrays, or key/value rows |
| hstore_to_json, hstore_to_jsonb | Preserves non-NULL values as JSON strings |
| hstore_to_json_loose, hstore_to_jsonb_loose | Converts recognized numeric and Boolean text to corresponding JSON values |
| hstore_hash_extended(hstore, bigint) | Computes a seeded 64-bit hash |

## Examples

### Construction, Reading, and Updating

```sql
SELECT hstore('name', 'Alice');
SELECT hstore(ARRAY['name', 'city'], ARRAY['Alice', 'Beijing']);
CREATE TABLE hstore_example(id integer, attrs hstore) WITH (storage_type=astore);
INSERT INTO hstore_example VALUES (1, 'name=>Alice,city=>Beijing');
SELECT attrs -> 'name', attrs ? 'city' FROM hstore_example;
UPDATE hstore_example SET attrs = attrs || hstore('city', 'Shanghai') WHERE id = 1;
UPDATE hstore_example SET attrs = delete(attrs, 'city') WHERE id = 1;
SELECT akeys(attrs), avals(attrs) FROM hstore_example;
SELECT * FROM each('name=>Alice,city=>Beijing'::hstore);
```

### Containment Queries and Indexes

```sql
CREATE INDEX hstore_example_gin ON hstore_example USING gin(attrs);
SELECT id FROM hstore_example WHERE attrs @> 'name=>Alice'::hstore;
SELECT id FROM hstore_example WHERE attrs ?& ARRAY['name', 'city'];
SELECT id FROM hstore_example WHERE attrs ?| ARRAY['name', 'email'];
```

GIN/GiST supports key-existence and containment searches. B-tree/Hash supports equality comparisons of complete hstore values.

### JSON Conversion and Hashing

```sql
SELECT hstore_to_json('count=>12,enabled=>t,missing=>NULL'::hstore);
SELECT hstore_to_jsonb('count=>12,enabled=>t,missing=>NULL'::hstore);
SELECT hstore_to_json_loose('count=>12,enabled=>t,missing=>NULL'::hstore);
SELECT hstore_to_jsonb_loose('count=>12,enabled=>t,missing=>NULL'::hstore);
SELECT hstore_hash_extended('name=>Alice'::hstore, 42);
```

Strict conversion represents count and enabled as strings; loose conversion produces the number 12 and Boolean true. NULL values become JSON null in both cases.

## Upgrade and Downgrade

You can manually upgrade or downgrade between 1.1 and 1.8. Upgrading preserves data and indexes. Before downgrading, handle objects that depend on the new JSON conversion and hash functions.

```sql
ALTER EXTENSION hstore UPDATE TO '1.8';
-- Downgrade:
ALTER EXTENSION hstore UPDATE TO '1.1';
```

## Removing the Extension

```sql
DROP EXTENSION hstore;
```
