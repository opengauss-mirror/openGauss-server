-- DataVec: array -> sparsevec and halfvec <-> sparsevec conversions.
SET LOCAL inplace_upgrade_next_system_object_oids = IUO_PROC, 8245;
CREATE FUNCTION pg_catalog.array_to_sparsevec(integer[], integer, boolean)
RETURNS pg_catalog.sparsevec AS 'array_to_sparsevec'
LANGUAGE INTERNAL IMMUTABLE STRICT;
COMMENT ON FUNCTION pg_catalog.array_to_sparsevec(integer[], integer, boolean) IS 'NULL';

SET LOCAL inplace_upgrade_next_system_object_oids = IUO_PROC, 8246;
CREATE FUNCTION pg_catalog.array_to_sparsevec(real[], integer, boolean)
RETURNS pg_catalog.sparsevec AS 'array_to_sparsevec'
LANGUAGE INTERNAL IMMUTABLE STRICT;
COMMENT ON FUNCTION pg_catalog.array_to_sparsevec(real[], integer, boolean) IS 'NULL';

SET LOCAL inplace_upgrade_next_system_object_oids = IUO_PROC, 8247;
CREATE FUNCTION pg_catalog.array_to_sparsevec(double precision[], integer, boolean)
RETURNS pg_catalog.sparsevec AS 'array_to_sparsevec'
LANGUAGE INTERNAL IMMUTABLE STRICT;
COMMENT ON FUNCTION pg_catalog.array_to_sparsevec(double precision[], integer, boolean) IS 'NULL';

SET LOCAL inplace_upgrade_next_system_object_oids = IUO_PROC, 8248;
CREATE FUNCTION pg_catalog.array_to_sparsevec(numeric[], integer, boolean)
RETURNS pg_catalog.sparsevec AS 'array_to_sparsevec'
LANGUAGE INTERNAL IMMUTABLE STRICT;
COMMENT ON FUNCTION pg_catalog.array_to_sparsevec(numeric[], integer, boolean) IS 'NULL';

SET LOCAL inplace_upgrade_next_system_object_oids = IUO_PROC, 8249;
CREATE FUNCTION pg_catalog.halfvec_to_sparsevec(halfvec, integer, boolean)
RETURNS pg_catalog.sparsevec AS 'halfvec_to_sparsevec'
LANGUAGE INTERNAL IMMUTABLE STRICT;
COMMENT ON FUNCTION pg_catalog.halfvec_to_sparsevec(halfvec, integer, boolean) IS 'NULL';

SET LOCAL inplace_upgrade_next_system_object_oids = IUO_PROC, 8250;
CREATE FUNCTION pg_catalog.sparsevec_to_halfvec(sparsevec, integer, boolean)
RETURNS pg_catalog.halfvec AS 'sparsevec_to_halfvec'
LANGUAGE INTERNAL IMMUTABLE STRICT;
COMMENT ON FUNCTION pg_catalog.sparsevec_to_halfvec(sparsevec, integer, boolean) IS 'NULL';

DROP CAST IF EXISTS (integer[] AS pg_catalog.sparsevec);
SET LOCAL inplace_upgrade_next_system_object_oids = IUO_GENERAL, 8280;
CREATE CAST (integer[] AS pg_catalog.sparsevec)
WITH FUNCTION pg_catalog.array_to_sparsevec(integer[], integer, boolean) AS ASSIGNMENT;

DROP CAST IF EXISTS (real[] AS pg_catalog.sparsevec);
SET LOCAL inplace_upgrade_next_system_object_oids = IUO_GENERAL, 8281;
CREATE CAST (real[] AS pg_catalog.sparsevec)
WITH FUNCTION pg_catalog.array_to_sparsevec(real[], integer, boolean) AS ASSIGNMENT;

DROP CAST IF EXISTS (double precision[] AS pg_catalog.sparsevec);
SET LOCAL inplace_upgrade_next_system_object_oids = IUO_GENERAL, 8282;
CREATE CAST (double precision[] AS pg_catalog.sparsevec)
WITH FUNCTION pg_catalog.array_to_sparsevec(double precision[], integer, boolean) AS ASSIGNMENT;

DROP CAST IF EXISTS (numeric[] AS pg_catalog.sparsevec);
SET LOCAL inplace_upgrade_next_system_object_oids = IUO_GENERAL, 8286;
CREATE CAST (numeric[] AS pg_catalog.sparsevec)
WITH FUNCTION pg_catalog.array_to_sparsevec(numeric[], integer, boolean) AS ASSIGNMENT;

DROP CAST IF EXISTS (pg_catalog.halfvec AS pg_catalog.sparsevec);
SET LOCAL inplace_upgrade_next_system_object_oids = IUO_GENERAL, 8287;
CREATE CAST (pg_catalog.halfvec AS pg_catalog.sparsevec)
WITH FUNCTION pg_catalog.halfvec_to_sparsevec(halfvec, integer, boolean) AS IMPLICIT;

DROP CAST IF EXISTS (pg_catalog.sparsevec AS pg_catalog.halfvec);
SET LOCAL inplace_upgrade_next_system_object_oids = IUO_GENERAL, 8288;
CREATE CAST (pg_catalog.sparsevec AS pg_catalog.halfvec)
WITH FUNCTION pg_catalog.sparsevec_to_halfvec(sparsevec, integer, boolean) AS ASSIGNMENT;