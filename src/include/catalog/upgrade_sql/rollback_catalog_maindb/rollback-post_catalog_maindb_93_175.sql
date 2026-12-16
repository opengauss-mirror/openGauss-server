-- Roll back only the DataVec conversion functions and casts added in 93_175.
DROP CAST IF EXISTS (pg_catalog.sparsevec AS pg_catalog.halfvec);
DROP CAST IF EXISTS (pg_catalog.halfvec AS pg_catalog.sparsevec);
DROP CAST IF EXISTS (numeric[] AS pg_catalog.sparsevec);
DROP CAST IF EXISTS (double precision[] AS pg_catalog.sparsevec);
DROP CAST IF EXISTS (real[] AS pg_catalog.sparsevec);
DROP CAST IF EXISTS (integer[] AS pg_catalog.sparsevec);
DROP FUNCTION IF EXISTS pg_catalog.sparsevec_to_halfvec(sparsevec, integer, boolean);
DROP FUNCTION IF EXISTS pg_catalog.halfvec_to_sparsevec(halfvec, integer, boolean);
DROP FUNCTION IF EXISTS pg_catalog.array_to_sparsevec(numeric[], integer, boolean);
DROP FUNCTION IF EXISTS pg_catalog.array_to_sparsevec(double precision[], integer, boolean);
DROP FUNCTION IF EXISTS pg_catalog.array_to_sparsevec(real[], integer, boolean);
DROP FUNCTION IF EXISTS pg_catalog.array_to_sparsevec(integer[], integer, boolean);