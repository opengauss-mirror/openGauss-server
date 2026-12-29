-- In B mode Dolphin can translate DROP DATABASE to DROP SCHEMA.
set dolphin.b_compatibility_mode = off;
drop database if exists db_show_warnings;
drop database if exists db_show_warnings_a;
create database db_show_warnings dbcompatibility 'b';
create database db_show_warnings_a dbcompatibility 'A';
\c db_show_warnings

show max_error_count;
show sql_note;
create table test(id int, name varchar default 11);
insert into t1 values(1,'test');
show warnings limit 1;
show errors limit 1;
\pset format unaligned
show errors limit 0, 1;
show errors limit 1, 2;
show errors limit 0, 0;
\pset format aligned
show count(*) warnings;
show count(*) errors;
set max_error_count = 0;
show errors;
set max_error_count = 64;

CREATE OR REPLACE FUNCTION TEST_FUNC(tempdata char) RETURNS VOID AS $$
BEGIN
	raise info'TEST CHAR VALUE IS %',tempdata;  
END;
$$ LANGUAGE plpgsql;
select TEST_FUNC('abc'::clob);

show warnings;

drop table if exists t_showtest;
create table t_showtest(a int, primary key(a));
show errors;
show errors limit 10;

drop table if exists t_showtest;
create table t_showtest(a int, primary key(a));
show warnings;
drop table if exists t_showtest;

update user set b = 'x' where a = 1;
show warnings;
show errors;

set sql_note=false;
select TEST_FUNC('abc'::clob);
show warnings;

SELECT pg_advisory_unlock(1), pg_advisory_unlock_shared(2), pg_advisory_unlock(1, 1), pg_advisory_unlock_shared(2, 2);
show warnings;
show warnings limit 2, 4;

show enable_thread_pool;
set query_mem='32MB';
set query_max_mem='32MB';
create table aaa(a int,b date,partial cluster key(b)) with (orientation = column);
insert into aaa(a ) select generate_series(1,10000000);

\c db_show_warnings_a
-- Reject SHOW WARNINGS and SHOW ERRORS outside B compatibility mode.
show warnings;
show warnings limit 0;
show warnings limit 1, 2;
show count(*) warnings;
show errors;
show errors limit 0;
show errors limit 1, 2;
show count(*) errors;

-- Check the SQLSTATE without depending on verbose source locations.
do $$
declare
    stmt text;
begin
    foreach stmt in array array[
        'show warnings', 'show errors',
        'show show_warnings', 'show show_warnings_count',
        'show show_errors', 'show show_errors_count',
        'show "Show_Warnings"'
    ] loop
        begin
            execute stmt;
        exception when feature_not_supported then
            raise notice '% returned %', stmt, sqlstate;
        end;
    end loop;
end;
$$;

\c postgres
set dolphin.b_compatibility_mode = off;
drop database db_show_warnings;
drop database db_show_warnings_a;
reset dolphin.b_compatibility_mode;
