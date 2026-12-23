# ltree

## Overview

ltree provides hierarchical path types and queries, version 1.3. Paths consist of dot-separated labels and support ancestor, descendant, and pattern searches for organizational structures, product categories, and directory trees.

## Limitations

- No manual configuration of `shared_preload_libraries` is required.
- Each label contains up to 1000 characters, including letters, digits, underscores, and hyphens. Letter recognition depends on the locale.
- GiST scalar/array signatures have fixed lengths of 8/28 bytes; siglen cannot be configured.
- UStore supports reading and writing these types, but this extension provides no UStore index classes.
- Invalid input raises an error directly; no soft-error input diagnostic interface is provided.
- Dropping this extension is disabled by default. After you set `support_extended_features` to `on` and restart the instance, you can run `DROP EXTENSION` if no other objects depend on this extension.

## Installation

For build prerequisites, see [Setting up the Build Environment for openGauss Lite](https://docs.opengauss.org/en/docs/latest-lite/compilation_guide/setting_up_the_build_environment.html). The following commands require an openGauss Lite source tree built with configure/Make.

Use `contrib/ltree` in that source tree. From the openGauss source root, build and install the extension separately:

```bash
make -C contrib/ltree all install
```

Run the following statements in the target database:

```sql
CREATE EXTENSION ltree;
```

## Common Interfaces

| Interface | Description |
|---|---|
| ltree, lquery, ltxtquery | Paths, level-based matching patterns, and text queries independent of label positions |
| @>, <@ | Ancestor-or-self and descendant-or-self |
| ~, @ | Matches lquery and ltxtquery, respectively |
| \|\| | Concatenates paths |
| nlevel, subpath, subltree | Number of levels, subpath from a start position, and subpath between level positions |
| index(ltree, ltree [, offset]) | Finds the starting level of a subpath; returns -1 if absent |
| lca | Longest common ancestor of multiple paths |
| text2ltree, ltree2text | Converts between text and paths |
| hash_ltree, hash_ltree_extended | Ordinary and seeded hashes |

Levels start at 0. In lquery, `*` matches arbitrary levels and `{n}` specifies repetition counts. ltxtquery combines label conditions with `&`, `|`, and `!`. B-tree/Hash supports comparisons or equality searches, while GiST supports hierarchical and pattern searches.

## Examples

### Path Operations

```sql
SELECT nlevel('Top.Science.Astronomy'::ltree);
SELECT subpath('Top.Science.Astronomy'::ltree, 1);
SELECT subltree('Top.Science.Astronomy'::ltree, 0, 2);
SELECT index('Top.Science.Astronomy'::ltree, 'Science'::ltree);
SELECT 'Top.Science'::ltree || 'Astronomy'::ltree;
SELECT lca('Top.Science.Astronomy'::ltree, 'Top.Science.Physics'::ltree);
SELECT ltree2text(text2ltree('Top.Science'));
SELECT hash_ltree('Top.Science'::ltree), hash_ltree_extended('Top.Science'::ltree, 42);
```

### Hierarchical Queries and Indexes

```sql
CREATE TABLE ltree_example(path ltree) WITH (storage_type=astore);
INSERT INTO ltree_example VALUES
    ('Top'), ('Top.Science'), ('Top.Science.Astronomy'), ('Top.Arts');
CREATE INDEX ltree_example_gist ON ltree_example USING gist(path);
SELECT path FROM ltree_example WHERE path <@ 'Top.Science'::ltree ORDER BY path;
-- Returns Top.Science and Top.Science.Astronomy.
SELECT path FROM ltree_example WHERE path @> 'Top.Science.Astronomy'::ltree ORDER BY path;
-- Returns ancestor paths, including the path itself.
```

### Pattern and Array Queries

```sql
SELECT path FROM ltree_example WHERE path ~ 'Top.*.Astronomy'::lquery;
SELECT path FROM ltree_example WHERE path @ 'Science & !Arts'::ltxtquery;
SELECT 'Top.Child.Child.Leaf'::ltree ~ 'Top.Child{2}.Leaf'::lquery;
SELECT ARRAY['Top.Science'::ltree, 'Top.Arts'::ltree] @> 'Top.Science.Astronomy'::ltree;
```

The last statement tests whether the array contains an ancestor of the target path and returns true. Use gist__ltree_ops to build a GiST index on ltree[].

## Upgrade and Downgrade

If version 1.0 is already installed, use ALTER EXTENSION instead of CREATE EXTENSION. Before downgrading, handle objects that depend on new functions and Hash index classes. Before replacing the library with an older version, also handle new path-query syntax that the old version cannot recognize.

```sql
ALTER EXTENSION ltree UPDATE TO '1.3';
-- Downgrade:
ALTER EXTENSION ltree UPDATE TO '1.0';
```

## Removing the Extension

```sql
DROP EXTENSION ltree;
```
