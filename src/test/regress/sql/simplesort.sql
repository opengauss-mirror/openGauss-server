drop table if exists sorttest;
create table sorttest (a int4, b pg_catalog.date, c timestamp, d int8, e numeric(8,4), f text, g char(16), h varchar(16));
insert into sorttest values (-1, '0001-01-01', '0001-01-01 01:01:01', 9, -1111.1111, '0111111111', '0111111111', '0111111111');
insert into sorttest values (-2, '0002-02-02', '0002-02-02 02:02:02', 8, -2222.2222, '0022222222', '0022222222', '0022222222');
insert into sorttest values (-3, '0003-03-03', '0003-03-03 03:03:03', 7, -3333.3333, '0003333333', '0003333333', '0003333333');
insert into sorttest values (-4, '0004-04-04', '0004-04-04 04:04:04', 6, -4444.4444, '0000444444', '0000444444', '0000444444');
insert into sorttest values (-5, '0005-05-05', '0005-05-05 05:05:05', 5, -5555.5555, '0000055555', '0000055555', '0000055555');
insert into sorttest values (-6, '0006-06-06', '0006-06-06 06:06:06', 4, -6666.6666, '0000006666', '0000006666', '0000006666');
insert into sorttest values (-7, '0007-07-07', '0007-07-07 07:07:07', 3, -7777.7777, '0000000777', '0000000777', '0000000777');
insert into sorttest values (-8, '0008-08-08', '0008-08-08 08:08:08', 2, -8888.8888, '0000000088', '0000000088', '0000000088');
insert into sorttest values (-9, '0009-09-09', '0009-09-09 09:09:09', 1, -9999.9999, '0000000009', '0000000009', '0000000009');
insert into sorttest values (0, '0001-01-10', '0001-01-11 00:00:00', 0, 0, '0', '0', '0');
insert into sorttest values (1, '0001-01-11', '0001-01-11 01:01:01', -1, 1111.1111, '1111111111', '1111111111', '1111111111');
insert into sorttest values (1, '0001-01-11', '0001-01-11 01:01:01', -1, 1111.1111, '1111111111', '1111111111', '1111111111');
insert into sorttest values (1, '0001-01-11', '0001-01-11 01:01:01', -1, 1111.1111, '1111111111', '1111111111', '1111111111');
insert into sorttest values (2, '0002-02-12', '0002-02-12 02:02:02', 6, 2222.2222, '2222222222', '2222222222', '2222222222');
insert into sorttest values ('', '', '', '', '', '', '', '');
insert into sorttest values (2147483647, '9999-12-31', '9999-12-31 23:59:59', 9223372036854775807, 0.9999, 'aaa', 'aaa', 'aaa');
insert into sorttest values (2147483646, '9999-12-30', '9999-12-31 23:59:58', 9223372036854775806, 0.9998, 'bbb', 'bbb', 'bbb');
insert into sorttest values (2147483645, '9999-12-29', '9999-12-31 23:59:57', 9223372036854775805, 0.9997, 'ccc', 'ccc', 'ccc');
insert into sorttest values (1000000000, '9998-12-31', '9999-12-31 23:58:59', 1000000000000000000, 'NaN', '00', '00', '00');
insert into sorttest values (1500000000, '9997-12-31', '9999-12-31 23:57:59', 2000000000000000000, -111.111, '11111111111', '11111111111', '11111111111');
insert into sorttest values (2000000000, '9996-12-31', '9999-12-31 23:56:59', -9223372036854775803, -11.11, '9', '9', '9');
insert into sorttest values (444444444, '9999-09-30', '9995-12-31 23:57:59', -9223372036854775808, 4444, 'ABCABC', 'ABCABC', 'ABCABC');
insert into sorttest values (-555555555, '9999-08-30', '0009-12-30 23:56:59', -555555555555555, -5555, 'XYZ', 'XYZ', 'XYZ');
insert into sorttest values (-666666666, '9999-07-30', '9999-11-30 23:55:59', -666666666666666, -6666, 'XYZX', 'XYZX', 'XYZX');
insert into sorttest values (-777777777, '9999-06-30', '9999-10-30 23:54:59', -777777777777777, -7777, 'XYZXY', 'XYZXY', 'XYZXY');
insert into sorttest values (-888888889, '9999-05-30', '6666-09-30 23:53:59', -888888888888888, -8888, 'XYZXYZ', 'XYZXYZ', 'XYZXYZ');
insert into sorttest values (NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL);

select a from sorttest order by a;
select b from sorttest order by b;
select c from sorttest order by c;
select d from sorttest order by d;
select e from sorttest order by e;
select f from sorttest order by f;
select g from sorttest order by g;
select h from sorttest order by h;

select a from sorttest order by a nulls first;
select b from sorttest order by b nulls first;
select c from sorttest order by c nulls first;
select d from sorttest order by d nulls first;
select e from sorttest order by e nulls first;
select f from sorttest order by f nulls first;
select g from sorttest order by g nulls first;
select h from sorttest order by h nulls first;

select a from sorttest order by a desc;
select b from sorttest order by b desc;
select c from sorttest order by c desc;
select d from sorttest order by d desc;
select e from sorttest order by e desc;
select f from sorttest order by f desc;
select g from sorttest order by g desc;
select h from sorttest order by h desc;

select a from sorttest order by a desc nulls last;
select b from sorttest order by b desc nulls last;
select c from sorttest order by c desc nulls last;
select d from sorttest order by d desc nulls last;
select e from sorttest order by e desc nulls last;
select f from sorttest order by f desc nulls last;
select g from sorttest order by g desc nulls last;
select h from sorttest order by h desc nulls last;

select f from sorttest order by f collate 'C';
select g from sorttest order by g collate 'C';
select h from sorttest order by h collate 'C';

select a from sorttest order by a limit 10;
select d,a from sorttest order by a,d;
select a,d from sorttest order by d,a;
select a from sorttest order by f,g;

-- Reuse datum1 only inside an equal prefix of a final in-memory heap sort.
set enable_vector_engine = off;
set query_dop = 1;
set work_mem = '64MB';
set query_mem = '64MB';
set query_max_mem = '256MB';
create temp table prefix_rows (id int, k int, v text, n numeric, label text collate "C");
insert into prefix_rows
select g, case when g % 13 <> 0 then g % 8 end, case when g % 7 <> 0 then (g % 5)::text end,
       (g % 3)::numeric, lpad((g % 2048)::text, 8, '0') || (g % 3)::text
from generate_series(1, 8192) g;
create temp table prefix_checks (passed boolean check (passed is true));

-- Check the sort method and actual key reuse without depending on timing or costs.
create function pg_temp.check_prefix_sort(query_sql text, expected_group_sort boolean,
    expected_method text) returns boolean as $$
declare
    sort_plan json;
begin
    execute 'explain (analyze, timing off, format json) ' || query_sql into sort_plan;
    sort_plan := sort_plan -> 0 -> 'Plan';
    if sort_plan ->> 'Node Type' = 'Limit' then
        sort_plan := sort_plan -> 'Plans' -> 0;
    end if;
    return sort_plan ->> 'Node Type' = 'Sort'
       and sort_plan ->> 'Sort Method' = expected_method
       and coalesce(sort_plan ->> 'Multikey Group Sort' = 'used', false) = expected_group_sort;
end $$ language plpgsql;

set enable_multikey_group_sort = off;
insert into prefix_checks
select pg_temp.check_prefix_sort('select id from prefix_rows order by k, id desc', false, 'quicksort');
create temp table prefix_ref as
select array(select id from prefix_rows order by k, id desc) as pair_ids,
       array(select id from prefix_rows order by label, id desc) as text_ids,
       array(select id from prefix_rows order by k nulls first, v desc nulls last, n,
             id % 2, id % 4 desc, id % 6, id % 12, id desc) as deep_ids;

set enable_multikey_group_sort = on;
-- Insertion sort and already ordered inputs must finish all equal runs.
insert into prefix_checks
select array(select id from (values (2,2),(1,4),(2,5),(1,3),(3,6),(3,1)) t(k,id)
             order by k, id desc) = array[4,3,5,2,6,1];
-- Inserting at the front shifts a whole tie group, including its first flag.
insert into prefix_checks
select array(select id from (values (2,1),(2,2),(3,3),(1,4),(2,5),(1,6)) t(k,id)
             order by k, id desc) = array[6,4,5,2,1,3];
insert into prefix_checks
select array(select id from (values (1,1),(1,4),(2,2),(3,3),(3,5),(3,6),(null,7),(null,8)) t(k,id)
             order by k nulls last, id desc) = array[4,1,2,6,5,3,8,7];
-- A late inversion invalidates the ties recorded before partitioning.
insert into prefix_checks
select array(select id from (values (1,1),(1,2),(2,3),(2,4),(3,5),(4,6),(1,7)) t(k,id)
             order by k, id desc) = array[7,2,1,4,3,5,6];
-- Recompute ties for the next key inside an already ordered group.
insert into prefix_checks
select array(select id from (values (1,1,1),(1,1,2),(1,2,3),(1,3,4),(1,3,5),(1,4,6),(1,4,7),(2,1,8)) t(k,v,id)
             order by k, v, id desc) = array[2,1,3,5,4,7,6,8];

-- Mixed directions and NULLs, with ties all the way to the eighth key.
insert into prefix_checks
select array(select id from prefix_rows order by k, id desc) = pair_ids from prefix_ref;
insert into prefix_checks
select array(select id from prefix_rows order by k nulls first, v desc nulls last, n,
             id % 2, id % 4 desc, id % 6, id % 12, id desc) = deep_ids from prefix_ref;
insert into prefix_checks
select pg_temp.check_prefix_sort('select id from prefix_rows order by k, v, n, id % 2, id % 4,
    id % 6, id % 12, id desc', true, 'quicksort');

-- A unique first key needs no group work. More than eight keys use the original path.
insert into prefix_checks
select pg_temp.check_prefix_sort('select id from prefix_rows order by id, k', false, 'quicksort');
insert into prefix_checks
select pg_temp.check_prefix_sort('select id from prefix_rows order by k, v, n, id % 2, id % 4,
    id % 6, id % 12, label, id desc', false, 'quicksort');

-- Equal abbreviated prefixes may represent different full text values.
insert into prefix_checks
select array(select id from prefix_rows order by label, id desc) = text_ids from prefix_ref;
insert into prefix_checks
select pg_temp.check_prefix_sort('select id from prefix_rows order by label, id desc', false, 'quicksort');

-- When abbreviation is abandoned, all first-key slots hold full values again.
insert into prefix_checks
select pg_temp.check_prefix_sort(
    'select id from prefix_rows order by (repeat(''x'', 12) || label) collate "C", id desc', true, 'quicksort');
insert into prefix_checks
select array(select id from prefix_rows order by (repeat('x', 12) || label) collate "C", id desc)
    = text_ids from prefix_ref;

-- A large bound can still use quicksort. Top-N and disk sorts must not reuse slots.
insert into prefix_checks
select array(select id from prefix_rows order by k, id desc limit 5000 offset 20)
    = pair_ids[21:5020] from prefix_ref;
insert into prefix_checks
select pg_temp.check_prefix_sort('select id from prefix_rows order by k, id desc limit 5000 offset 20',
    true, 'quicksort');
insert into prefix_checks
select pg_temp.check_prefix_sort('select id from prefix_rows order by k, id desc limit 17',
    false, 'top-N heapsort');
set work_mem = '64kB';
set query_mem = 0;
insert into prefix_checks
select array(select id from prefix_rows order by k, id desc) = pair_ids from prefix_ref;
insert into prefix_checks
select pg_temp.check_prefix_sort('select id from prefix_rows order by k, id desc', false, 'external merge');
drop function pg_temp.check_prefix_sort(text, boolean, text);
drop table prefix_ref;
drop table prefix_checks;
drop table prefix_rows;
reset enable_multikey_group_sort;
reset query_mem;
reset query_max_mem;
reset query_dop;
reset enable_vector_engine;

set work_mem='64kB';

insert into sorttest select * from sorttest;
insert into sorttest select * from sorttest;
insert into sorttest select * from sorttest;
insert into sorttest select * from sorttest;

explain analyze select * from sorttest order by a;
explain analyze select * from sorttest order by e;
explain analyze select * from sorttest order by h;

insert into sorttest select * from sorttest;
insert into sorttest select * from sorttest;
insert into sorttest select * from sorttest;

explain analyze select a from sorttest order by a;
explain analyze select e from sorttest order by e;
explain analyze select h from sorttest order by h;

insert into sorttest select * from sorttest;
insert into sorttest select * from sorttest;
insert into sorttest select * from sorttest;

explain analyze select * from sorttest order by h limit 10000;

create table tmp1(a varchar(20));
create table tmp2(a int);
insert into tmp1 values('aaa');
insert into tmp1 values('bbb');
insert into tmp2 values(NULL);

set enable_material=off;
explain analyze select /*+ leading((tt1 tt2)) */ tt1.a, tt2.a from
(select a from tmp1 limit 2) as tt1, (select a from sorttest order by a limit (select a from tmp2 limit 1)) as tt2;

set enable_hashjoin=off;
insert into tmp2 values(1);
insert into tmp2 values(1);
insert into tmp2 values(2);
explain analyze select tt1.a, tt1.b, tt2.a from sorttest as tt1 left join tmp2 as tt2 on tt1.a = tt2.a;

BEGIN;
DECLARE order_cursor CURSOR FOR SELECT h, e FROM sorttest ORDER BY a;
MOVE LAST IN order_cursor;
FETCH BACKWARD 2 FROM order_cursor;
MOVE BACKWARD 3000 IN order_cursor;
FETCH BACKWARD 3 FROM order_cursor;
CLOSE order_cursor;
COMMIT;

set maintenance_work_mem ='1024kB';
alter table sorttest set (parallel_workers=4);

create index sort_idx on sorttest(a);
drop index sort_idx;
create index sort_idx on sorttest(b);
drop index sort_idx;
create index sort_idx on sorttest(c);
drop index sort_idx;
create index sort_idx on sorttest(d);
drop index sort_idx;
create index sort_idx on sorttest(e);
drop index sort_idx;
create index sort_idx on sorttest(f);
drop index sort_idx;
create index sort_idx on sorttest(g);
drop index sort_idx;
create index sort_idx on sorttest(h);
drop index sort_idx;

create index sort_idx on sorttest(g,h);
drop index sort_idx;

create index CONCURRENTLY sort_idx on sorttest(a); 
drop index sort_idx;
create index CONCURRENTLY sort_idx on sorttest(e); 
drop index sort_idx;
create index CONCURRENTLY sort_idx on sorttest(h); 
drop index sort_idx;

drop table tmp1;
drop table tmp2;
drop table sorttest;
