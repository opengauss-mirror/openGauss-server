/* Positional BM25, working version 93.168. Keep the initdb metadata DDL in sync. */
SET LOCAL inplace_upgrade_next_system_object_oids = IUO_PROC, 9796;
CREATE FUNCTION pg_catalog.bm25_match_phrase(pg_catalog.text, pg_catalog.text)
RETURNS pg_catalog.bool LANGUAGE INTERNAL STABLE CALLED ON NULL INPUT AS 'bm25_match_phrase';
COMMENT ON FUNCTION pg_catalog.bm25_match_phrase(pg_catalog.text, pg_catalog.text)
IS 'match a positional BM25 phrase against a bound column';

SET LOCAL inplace_upgrade_next_system_object_oids = IUO_PROC, 9797;
CREATE FUNCTION pg_catalog.bm25_score(pg_catalog.text, pg_catalog.text)
RETURNS pg_catalog.float8 LANGUAGE INTERNAL STABLE CALLED ON NULL INPUT AS 'bm25_score';
COMMENT ON FUNCTION pg_catalog.bm25_score(pg_catalog.text, pg_catalog.text)
IS 'compute the statement BM25 score for a bound column';

CREATE SEQUENCE pg_catalog.pg_bm25_position_version_seq MINVALUE 1 CACHE 1 NO CYCLE;
REVOKE ALL ON SEQUENCE pg_catalog.pg_bm25_position_version_seq FROM PUBLIC;

CREATE TABLE pg_catalog.pg_bm25_position_analyzer (
    version bigint PRIMARY KEY CHECK (version > 0),
    revision integer NOT NULL CHECK (revision > 0),
    use_hmm boolean NOT NULL,
    fold_ascii boolean NOT NULL,
    dictionary bytea NOT NULL,
    hmm bytea NOT NULL,
    user_dictionary bytea NOT NULL,
    idf bytea NOT NULL,
    stop_words bytea NOT NULL
) WITH (orientation = row, storage_type = astore);

CREATE TABLE pg_catalog.pg_bm25_position_binding (
    relation_oid oid NOT NULL,
    attribute_number smallint NOT NULL CHECK (attribute_number > 0),
    analyzer_version bigint NOT NULL REFERENCES pg_catalog.pg_bm25_position_analyzer(version),
    PRIMARY KEY (relation_oid, attribute_number)
) WITH (orientation = row, storage_type = astore);

CREATE TABLE pg_catalog.pg_bm25_position_index (
    index_oid oid PRIMARY KEY,
    relation_oid oid NOT NULL,
    attribute_number smallint NOT NULL CHECK (attribute_number > 0),
    analyzer_version bigint NOT NULL REFERENCES pg_catalog.pg_bm25_position_analyzer(version)
) WITH (orientation = row, storage_type = astore);

CREATE TABLE pg_catalog.pg_bm25_position_stats (
    version bigint PRIMARY KEY CHECK (version > 0),
    relation_oid oid NOT NULL,
    attribute_number smallint NOT NULL CHECK (attribute_number > 0),
    analyzer_version bigint NOT NULL REFERENCES pg_catalog.pg_bm25_position_analyzer(version),
    document_count bigint NOT NULL CHECK (document_count >= 0),
    total_terms bigint NOT NULL,
    complete boolean NOT NULL DEFAULT false,
    published_at timestamp with time zone NOT NULL,
    CHECK (total_terms >= document_count AND (document_count > 0 OR total_terms = 0))
) WITH (orientation = row, storage_type = astore);

CREATE TABLE pg_catalog.pg_bm25_position_stats_term (
    stats_version bigint NOT NULL REFERENCES pg_catalog.pg_bm25_position_stats(version),
    term bytea NOT NULL CHECK (octet_length(term) > 0),
    document_frequency bigint NOT NULL CHECK (document_frequency > 0),
    term_hash bigint NOT NULL CHECK (term_hash >= 0)
) WITH (orientation = row, storage_type = astore);

CREATE INDEX pg_bm25_position_stats_column_index ON pg_catalog.pg_bm25_position_stats
    (relation_oid, attribute_number, analyzer_version, version);
CREATE INDEX pg_bm25_position_stats_term_lookup_index ON pg_catalog.pg_bm25_position_stats_term
    (stats_version, term_hash);

REVOKE ALL ON TABLE pg_catalog.pg_bm25_position_analyzer, pg_catalog.pg_bm25_position_binding,
    pg_catalog.pg_bm25_position_index, pg_catalog.pg_bm25_position_stats, pg_catalog.pg_bm25_position_stats_term
    FROM PUBLIC;

SET LOCAL inplace_upgrade_next_system_object_oids = IUO_PROC, 9798;
CREATE FUNCTION pg_catalog.bm25_position_register_analyzer(bytea, bytea, bytea, bytea, bytea, boolean, boolean)
RETURNS bigint LANGUAGE INTERNAL VOLATILE STRICT AS 'bm25_position_register_analyzer';

SET LOCAL inplace_upgrade_next_system_object_oids = IUO_PROC, 9799;
CREATE FUNCTION pg_catalog.bm25_position_bind(regclass, smallint, bigint)
RETURNS void LANGUAGE INTERNAL VOLATILE STRICT AS 'bm25_position_bind';

DROP FUNCTION IF EXISTS pg_catalog.bm25_position_refresh_stats(regclass, smallint, bigint);
DROP FUNCTION IF EXISTS pg_catalog.bm25_position_refresh_stats(regclass, smallint);

REVOKE ALL ON FUNCTION pg_catalog.bm25_position_register_analyzer(bytea, bytea, bytea, bytea, bytea, boolean, boolean),
    pg_catalog.bm25_position_bind(regclass, smallint, bigint) FROM PUBLIC;
