# pg_trgm

## Overview

pg_trgm calculates text similarity using three-character fragments. Version 1.6 provides fuzzy matching, word similarity, and GIN/GiST index searches for uses such as name searches and approximate spelling matches.

## Limitations

- No manual configuration of `shared_preload_libraries` is required.
- GIN/GiST indexes support Astore, but not UStore.
- GiST signatures have a fixed length of 12 bytes; siglen cannot be configured.
- LIKE or regular expressions without useful extractable fragments may scan the entire index.
- Empty-string handling in A compatibility mode follows the database compatibility configuration.

## Installation

For build prerequisites, see [Setting up the Build Environment for openGauss Lite](https://docs.opengauss.org/en/docs/latest-lite/compilation_guide/setting_up_the_build_environment.html). The following commands require an openGauss Lite source tree built with configure/Make.

Use `contrib/pg_trgm` in that source tree. From the openGauss source root, build and install the extension separately:

```bash
make -C contrib/pg_trgm all install
```

Run the following statements in the target database:

```sql
CREATE EXTENSION pg_trgm;
```

## Common Interfaces

| Interface | Description |
|---|---|
| show_trgm(text) | Returns the text's trigram array |
| similarity(text, text) | Similarity between two complete texts, ranging from 0 to 1 |
| word_similarity(text, text) | Best similarity between the first text and a continuous extent of fragments in the second |
| strict_word_similarity(text, text) | Requires the matched extent to align with word boundaries |
| %, <%, <<% | Tests against the three similarity thresholds above, respectively |
| <->, <<->, <<<-> | Corresponding distances, equal to 1 minus similarity |
| gin_trgm_ops, gist_trgm_ops | Index classes supporting similarity, equality, LIKE/ILIKE, and regular-expression searches |

## GUC Parameters

### pg_trgm.similarity_threshold

**Parameter description**: Sets the similarity threshold for the `%` operator when comparing two complete strings. The operator returns `true` if the similarity meets or exceeds this value. Use `SET` and `SHOW` in place of the legacy `set_limit` and `show_limit` functions.

This parameter is a USERSET parameter.

**Value range**: Floating-point number from `0.0` to `1.0`, inclusive.

**Default value**: `0.3`

### pg_trgm.word_similarity_threshold

**Parameter description**: Sets the word similarity threshold for `<%` and its commutator `%>`. The operators return `true` if the word similarity meets or exceeds this value.

This parameter is a USERSET parameter.

**Value range**: Floating-point number from `0.0` to `1.0`, inclusive.

**Default value**: `0.6`

### pg_trgm.strict_word_similarity_threshold

**Parameter description**: Sets the strict word similarity threshold for `<<%` and its commutator `%>>`. The matching extent must align with word boundaries. The operators return `true` if strict word similarity meets or exceeds this value.

This parameter is a USERSET parameter.

**Value range**: Floating-point number from `0.0` to `1.0`, inclusive.

**Default value**: `0.5`

## Examples

### Similarity and Thresholds

```sql
SELECT show_trgm('word');
SELECT similarity('word', 'two words'),
       word_similarity('word', 'two words'),
       strict_word_similarity('word', 'two words');
SET pg_trgm.similarity_threshold = 0.3;
SET pg_trgm.word_similarity_threshold = 0.6;
SET pg_trgm.strict_word_similarity_threshold = 0.5;
SELECT 'word' % 'world', 'word' <% 'two words', 'word' <<% 'two words';
```

### GIN Fuzzy Search

```sql
CREATE TABLE trgm_example(name text) WITH (storage_type=astore);
INSERT INTO trgm_example VALUES ('word'), ('two words'), ('world'), ('hello');
CREATE INDEX trgm_example_gin ON trgm_example USING gin(name gin_trgm_ops);
SELECT name FROM trgm_example WHERE name % 'word' ORDER BY name;
SELECT name FROM trgm_example WHERE name LIKE '%word%' ORDER BY name;
SELECT name FROM trgm_example WHERE name ~ 'word' ORDER BY name;
```

### GiST Nearest-Neighbor Ordering

```sql
CREATE INDEX trgm_example_gist ON trgm_example USING gist(name gist_trgm_ops);
SELECT name, name <-> 'word' AS distance
FROM trgm_example ORDER BY name <-> 'word' LIMIT 3;
SELECT name FROM trgm_example ORDER BY name <->> 'word' LIMIT 3;
SELECT name FROM trgm_example ORDER BY name <->>> 'word' LIMIT 3;
```

The last two statements use commutator operators for word and strict-word distances, placing the indexed column on the left. GIN does not provide nearest-neighbor ordering. The optimizer decides whether to use an index on a small table.

## Upgrade and Downgrade

If version 1.0 is already installed, use ALTER EXTENSION instead of CREATE EXTENSION. Existing indexes can be retained. Before downgrading, handle objects that depend on new functions and operators.

```sql
ALTER EXTENSION pg_trgm UPDATE TO '1.6';
-- Downgrade:
ALTER EXTENSION pg_trgm UPDATE TO '1.0';
```

## Removing the Extension

```sql
DROP EXTENSION pg_trgm;
```
