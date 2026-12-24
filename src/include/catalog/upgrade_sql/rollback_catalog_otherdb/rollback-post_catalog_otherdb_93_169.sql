/* Remove only the 93.169 term predicates; retain positional BM25 indexes. */
DROP FUNCTION IF EXISTS pg_catalog.bm25_match(pg_catalog.text, pg_catalog.text, pg_catalog.text);
DROP FUNCTION IF EXISTS pg_catalog.bm25_match(pg_catalog.text, pg_catalog.text);
