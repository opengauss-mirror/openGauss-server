/* BM25 term matching, working version 93.169. */
SET LOCAL inplace_upgrade_next_system_object_oids = IUO_PROC, 9802;
CREATE FUNCTION pg_catalog.bm25_match(pg_catalog.text, pg_catalog.text)
RETURNS pg_catalog.bool LANGUAGE INTERNAL STABLE CALLED ON NULL INPUT AS 'bm25_match';
COMMENT ON FUNCTION pg_catalog.bm25_match(pg_catalog.text, pg_catalog.text)
IS 'match any analyzed BM25 query term against a bound column';

SET LOCAL inplace_upgrade_next_system_object_oids = IUO_PROC, 9803;
CREATE FUNCTION pg_catalog.bm25_match(pg_catalog.text, pg_catalog.text, pg_catalog.text)
RETURNS pg_catalog.bool LANGUAGE INTERNAL STABLE CALLED ON NULL INPUT AS 'bm25_match';
COMMENT ON FUNCTION pg_catalog.bm25_match(pg_catalog.text, pg_catalog.text, pg_catalog.text)
IS 'match analyzed BM25 query terms using OR or unordered AND';
