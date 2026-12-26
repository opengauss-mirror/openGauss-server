SET LOCAL inplace_upgrade_next_system_object_oids = IUO_PROC, 9963;
CREATE FUNCTION pg_catalog.to_regdatabase(pg_catalog.text)
RETURNS pg_catalog.oid AS 'to_regdatabase'
LANGUAGE INTERNAL STABLE STRICT;
COMMENT ON FUNCTION pg_catalog.to_regdatabase(pg_catalog.text) IS 'resolve a database name to its OID';

SET LOCAL inplace_upgrade_next_system_object_oids = IUO_PROC, 9964;
CREATE FUNCTION pg_catalog.to_regtypemod(pg_catalog.text)
RETURNS pg_catalog.int4 AS 'to_regtypemod'
LANGUAGE INTERNAL STABLE STRICT;
COMMENT ON FUNCTION pg_catalog.to_regtypemod(pg_catalog.text) IS 'resolve a type declaration to its type modifier';

SET LOCAL inplace_upgrade_next_system_object_oids = IUO_PROC, 9965;
CREATE FUNCTION pg_catalog.to_regclass(pg_catalog.text)
RETURNS pg_catalog.regclass AS 'to_regclass'
LANGUAGE INTERNAL STABLE STRICT;
COMMENT ON FUNCTION pg_catalog.to_regclass(pg_catalog.text) IS 'resolve a relation name to its OID';

SET LOCAL inplace_upgrade_next_system_object_oids = IUO_PROC, 9966;
CREATE FUNCTION pg_catalog.to_regcollation(pg_catalog.text)
RETURNS pg_catalog.oid AS 'to_regcollation'
LANGUAGE INTERNAL STABLE STRICT;
COMMENT ON FUNCTION pg_catalog.to_regcollation(pg_catalog.text) IS 'resolve a collation name to its OID';

SET LOCAL inplace_upgrade_next_system_object_oids = IUO_PROC, 9967;
CREATE FUNCTION pg_catalog.to_regnamespace(pg_catalog.text)
RETURNS pg_catalog.oid AS 'to_regnamespace'
LANGUAGE INTERNAL STABLE STRICT;
COMMENT ON FUNCTION pg_catalog.to_regnamespace(pg_catalog.text) IS 'resolve a schema name to its OID';

SET LOCAL inplace_upgrade_next_system_object_oids = IUO_PROC, 9968;
CREATE FUNCTION pg_catalog.to_regoper(pg_catalog.text)
RETURNS pg_catalog.regoper AS 'to_regoper'
LANGUAGE INTERNAL STABLE STRICT;
COMMENT ON FUNCTION pg_catalog.to_regoper(pg_catalog.text) IS 'resolve an operator name to its OID';

SET LOCAL inplace_upgrade_next_system_object_oids = IUO_PROC, 9969;
CREATE FUNCTION pg_catalog.to_regoperator(pg_catalog.text)
RETURNS pg_catalog.regoperator AS 'to_regoperator'
LANGUAGE INTERNAL STABLE STRICT;
COMMENT ON FUNCTION pg_catalog.to_regoperator(pg_catalog.text) IS 'resolve an operator signature to its OID';

SET LOCAL inplace_upgrade_next_system_object_oids = IUO_PROC, 9970;
CREATE FUNCTION pg_catalog.to_regproc(pg_catalog.text)
RETURNS pg_catalog.regproc AS 'to_regproc'
LANGUAGE INTERNAL STABLE STRICT;
COMMENT ON FUNCTION pg_catalog.to_regproc(pg_catalog.text) IS 'resolve a function name to its OID';

SET LOCAL inplace_upgrade_next_system_object_oids = IUO_PROC, 9971;
CREATE FUNCTION pg_catalog.to_regprocedure(pg_catalog.text)
RETURNS pg_catalog.regprocedure AS 'to_regprocedure'
LANGUAGE INTERNAL STABLE STRICT;
COMMENT ON FUNCTION pg_catalog.to_regprocedure(pg_catalog.text) IS 'resolve a function signature to its OID';

SET LOCAL inplace_upgrade_next_system_object_oids = IUO_PROC, 9972;
CREATE FUNCTION pg_catalog.to_regrole(pg_catalog.text)
RETURNS pg_catalog.oid AS 'to_regrole'
LANGUAGE INTERNAL STABLE STRICT;
COMMENT ON FUNCTION pg_catalog.to_regrole(pg_catalog.text) IS 'resolve a role name to its OID';

SET LOCAL inplace_upgrade_next_system_object_oids = IUO_PROC, 9973;
CREATE FUNCTION pg_catalog.to_regtype(pg_catalog.text)
RETURNS pg_catalog.regtype AS 'to_regtype'
LANGUAGE INTERNAL STABLE STRICT;
COMMENT ON FUNCTION pg_catalog.to_regtype(pg_catalog.text) IS 'resolve a type name to its OID';
