select array_remove(array[], 2);
select array_remove(array[1,2,2,3], 2);
select array_remove(array[1,2,2,3], 5);
select array_remove(array[1,NULL,NULL,3], NULL);
select array_remove(array['A','CC','D','C','RR'], 'RR');
select array_remove('{{1,2,2},{1,4,3}}', 2); -- not allowed
select array_remove(array['X','X','X'], 'X') = '{}';
select array_replace(array[[],[]],5,3);
select array_replace(array[1,2,5,4],5,3);
select array_replace(array[1,2,5,4],5,NULL);
select array_replace(array[1,2,NULL,4,NULL],NULL,5);
select array_replace(array['A','B','DD','B'],'B','CC');
select array_replace(array[1,NULL,3],NULL,NULL);
select array_replace(array['AB',NULL,'CDE'],NULL,'12');
select array_replace(array[[NULL,NULL],[NULL,NULL]],NULL,'12');
select array_replace(array[['AB',NULL,'CDE'],['CD','CDE',NULL]],NULL,'12');
select array_replace(array[[[1],[1]],[[1],[1]]], 1, 2);
select array_replace(array[[[1],[1]],[[NULL],[1]]], 1, NULL);

--array test in function, $1 is a string, $2 is delimiter, $3 is index, $4 is mode(for test purpose)
CREATE OR REPLACE FUNCTION substring_index(varchar, varchar, integer, integer)
RETURNS varchar AS $$
  DECLARE
    tokens varchar[];
    length integer ;
    indexnum integer;
  BEGIN
    tokens := pg_catalog.string_to_array($1, $2);
    length := pg_catalog.array_upper(tokens, 1);
    indexnum := length - ($3 * -1) + 1;
    IF $3 >= 0 THEN
      RETURN pg_catalog.array_to_string(tokens[1:$3], $2);
    ELSEIF $4 = 0 THEN
      RETURN pg_catalog.array_to_string(tokens[indexnum:length], $2);
    ELSEIF $4 = 1 THEN
      RETURN pg_catalog.array_to_string(tokens[indexnum:6], $2);
    ELSEIF $4 = 2 THEN
      RETURN pg_catalog.array_to_string(tokens[2:length], $2);
    ELSEIF $4 = 3 THEN
      RETURN pg_catalog.array_to_string(tokens[2:4], $2);
    END IF;
  END;
$$ IMMUTABLE STRICT LANGUAGE PLPGSQL;
create table array_test(a int[7]);
insert into array_test values('{12,3,4,5,6,7,8}');

select substring_index('12,3,4,5,6,7,8', ',', 3, 0), array_to_string(a[1:3], ',') from array_test;
select substring_index('12,3,4,5,6,7,8', ',', -3, 0), array_to_string(a[7 - 3 + 1:7], ',') from array_test;
select substring_index('12,3,4,5,6,7,8', ',', -2, 0), array_to_string(a[7 - 2 + 1:7], ',') from array_test;
select substring_index('12,3,4,5,6,7,8', ',', -3, 1), array_to_string(a[7 - 3 + 1:6], ',') from array_test;
select substring_index('12,3,4,5,6,7,8', ',', -3, 2), array_to_string(a[2:7], ',') from array_test;
select substring_index('12,3,4,5,6,7,8', ',', -3, 3), array_to_string(a[2:4], ',') from array_test;

drop table array_test;
drop function substring_index;

SELECT array_position(ARRAY[3,5,4], 5);
SELECT array_position('3 5 4'::int2vector::int2[], 5);
SELECT array_position('3 5 4'::int2vector::int2[], 5::int2);
SELECT array_position('3 5 4'::int2vector::int2[], 66::int2);
SELECT array_position(string_to_array('3 5 4'::int2vector::TEXT, ' '), '66');

-- DTS21: incomplete multibyte characters at the end of array values
SELECT E'{\302}'::text[] IS NOT NULL;
SELECT E'{"\302"}'::text[] IS NOT NULL;
SELECT format('%s', ARRAY[E'\302 '::text]) IS NOT NULL;

-- Issue #8789: optional and expression slice bounds.
\pset format unaligned
SELECT (ARRAY[1,2,3,4,5])[:3] AS first_three,
       ('[0:2]={10,20,30}'::int[])[:1] AS zero_based,
       (ARRAY[1,2,3])[2:] AS to_end, (ARRAY[1,2,3])[:] AS whole;
WITH p(id, arr) AS (VALUES (1, ARRAY[10,20,30,40,50]))
SELECT array_to_string(arr[1:id+1], ',') AS expression_bound FROM p;
-- A leading colon starts a slice. Parenthesize a leading named bind to index.
SELECT sliced, pg_typeof(sliced) AS slice_type, numeric_upper, qualified_upper
FROM (SELECT arr[:n+1] AS sliced, arr[:3+1] AS numeric_upper,
             arr[:v.n::int+1] AS qualified_upper
      FROM (VALUES ('[0:4]={10,20,30,40,50}'::int[], 1)) AS v(arr,n)) AS q;
PREPARE slice_bound_index(int, int) AS
SELECT indexed, pg_typeof(indexed) AS index_type, bound_upper
FROM (SELECT (ARRAY[10,20,30])[(:idx + 1)] AS indexed,
             (ARRAY[10,20,30])[: (:upper_bound + 1)] AS bound_upper) AS q;
EXECUTE slice_bound_index(1, 1);
DEALLOCATE slice_bound_index;
PREPARE slice_positional_index(int) AS
SELECT (ARRAY[10,20,30])[$1] AS positional_index;
EXECUTE slice_positional_index(2);
DEALLOCATE slice_positional_index;

-- Constructors and operand positions inside actual subscripts preserve binds.
PREPARE array_constructor_bind(int, int, int, int) AS
SELECT ARRAY[5 BETWEEN :lo AND 10] AS one_dim,
       ARRAY[[5 BETWEEN :nested_lo AND 10]] AS two_dim,
       (ARRAY[10,20])[CASE WHEN 5 BETWEEN :index_lo AND 10 THEN 1 ELSE 2 END] AS indexed,
       ARRAY[:elem] AS last_elem;
EXECUTE array_constructor_bind(3, 3, 3, 7);
DEALLOCATE array_constructor_bind;
\pset format aligned
