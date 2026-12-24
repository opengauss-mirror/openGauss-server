# citext

## Overview

citext provides a case-insensitive text type, version 1.6. It is useful for user names, email addresses, and other fields requiring case-insensitive comparisons or uniqueness, while preserving the original stored text.

## Limitations

- No manual configuration of `shared_preload_libraries` is required.
- Case conversion depends on the database locale and does not guarantee all language-specific case mappings.
- For case-sensitive behavior, explicitly cast to text or specify the c flag for regular-expression functions.
- citext_pattern_ops supports explicit pattern comparison operators. LIKE is not guaranteed to generate prefix index conditions automatically.
- Empty-string handling in A compatibility mode follows the database compatibility configuration.
- Dropping this extension is disabled by default. After you set `support_extended_features` to `on` and restart the instance, you can run `DROP EXTENSION` if no other objects depend on this extension.

## Installation

For build prerequisites, see [Setting up the Build Environment for openGauss Lite](https://docs.opengauss.org/en/docs/latest-lite/compilation_guide/setting_up_the_build_environment.html). The following commands require an openGauss Lite source tree built with configure/Make.

Use `contrib/citext` in that source tree. From the openGauss source root, build and install the extension separately:

```bash
make -C contrib/citext all install
```

Run the following statements in the target database:

```sql
CREATE EXTENSION citext;
```

## Common Interfaces

| Interface | Description |
|---|---|
| citext type and comparisons such as =, <>, <, > | Case-insensitive comparisons, with B-tree/Hash and UStore ubtree index support |
| LIKE, ~, !~ | Case-insensitive pattern matching |
| regexp_match(citext, citext [, flags]) | Returns captured groups from the first match, or NULL if none is found |
| regexp_matches(citext, citext [, flags]) | Returns captured groups as rows; the g flag selects all matches |
| regexp_replace, replace, split_part | Case-insensitive replacement or splitting of citext |
| citext_pattern_ops | Index class for ~<~, ~<=~, =, ~>=~, and ~>~ conditions |
| citext_hash_extended(citext, bigint) | Computes a case-insensitive seeded 64-bit hash |

## Examples

### Comparisons and Uniqueness

```sql
SELECT 'Hello'::citext = 'HELLO'::citext;
-- Returns true.
CREATE TABLE citext_example(login citext PRIMARY KEY, email citext)
WITH (storage_type=astore);
INSERT INTO citext_example VALUES ('Alice', 'Alice@example.com');
SELECT login FROM citext_example WHERE login = 'ALICE'::citext;
-- Returns the stored Alice; inserting ALICE again violates the primary key.
SELECT login FROM citext_example WHERE login::text = 'ALICE';
-- Casting to text makes the comparison case-sensitive and returns no rows.
```

### Pattern Matching and Replacement

```sql
SELECT login FROM citext_example WHERE login LIKE 'ali%'::citext;
SELECT regexp_match('AbCd'::citext, '(a)(b)'::citext);
-- Returns {A,b}.
SELECT regexp_match('AbCd'::citext, 'ab'::citext, 'c');
-- Case-sensitive matching finds no match and returns NULL.
SELECT * FROM regexp_matches('AaAa'::citext, 'a'::citext, 'g');
SELECT regexp_replace('AbAb'::citext, 'a'::citext, 'x', 'g');
SELECT replace('AbAb'::citext, 'a'::citext, 'x');
SELECT split_part('A-B-C'::citext, '-b-'::citext, 1);
```

### Explicit Pattern Conditions and Hashing

```sql
CREATE INDEX citext_example_pattern ON citext_example(login citext_pattern_ops);
SELECT login FROM citext_example
WHERE login ~>=~ 'alice'::citext AND login ~<~ 'bob'::citext;
SELECT citext_hash_extended('Hello'::citext, 42)
     = citext_hash_extended('HELLO'::citext, 42);
-- Returns true.
```

## Upgrade and Downgrade

If version 1.0 is already installed, use ALTER EXTENSION instead of CREATE EXTENSION. Before upgrading, handle views that depend on regexp_matches. Before downgrading, handle objects that depend on new functions, operators, and index classes. Existing data and ordinary B-tree/Hash indexes can be retained.

```sql
ALTER EXTENSION citext UPDATE TO '1.6';
-- Downgrade:
ALTER EXTENSION citext UPDATE TO '1.0';
```

## Removing the Extension

```sql
DROP EXTENSION citext;
```
