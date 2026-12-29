create database db_ustore_replace_rollback dbcompatibility='B';
\c db_ustore_replace_rollback

-- A failed speculative REPLACE must remove all USTORE index entries before
-- its heap TID can be reused.  Cover a primary-key conflict and two conflicts.
create table replace_ustore_single(id int primary key, grp int, v int, pad text)
with(storage_type=ustore);
create index replace_ustore_single_gv on replace_ustore_single(grp, v);
insert into replace_ustore_single
select g, g, g * 10, repeat('x', 200) from generate_series(1, 200) g;
analyze replace_ustore_single;
replace into replace_ustore_single values(1, 999, 8888, 'replaced');
set enable_seqscan=off;
set enable_bitmapscan=off;
set enable_indexscan=off;
set enable_indexonlyscan=on;
explain (costs off) select grp, v from replace_ustore_single where grp=999;
select grp, v from replace_ustore_single where grp=999;
select count(*) from replace_ustore_single where grp=999;
delete from replace_ustore_single where id=1;
select grp, v from replace_ustore_single where grp=999;
select count(*) from replace_ustore_single where grp=999;
drop table replace_ustore_single;

create table replace_ustore_double(id int primary key, uq int, v int)
with(storage_type=ustore);
create unique index replace_ustore_double_uq on replace_ustore_double(uq);
create index replace_ustore_double_v on replace_ustore_double(v);
insert into replace_ustore_double select g, 100 + g, g from generate_series(1, 50) g;
analyze replace_ustore_double;
explain (costs off) select count(*) from replace_ustore_double where v>=0;
select count(*) from replace_ustore_double where v>=0;
begin;
replace into replace_ustore_double values(1, 102, 1001);
commit;
begin;
replace into replace_ustore_double values(1, 103, 1002);
commit;
select count(*) from replace_ustore_double where v>=0;
select v from replace_ustore_double where v>=1000 order by v;
-- Statement-local cleanup must not affect the rows restored by transaction abort.
begin;
replace into replace_ustore_double values(1, 104, 1003);
rollback;
select count(*) from replace_ustore_double where v>=0;
select v from replace_ustore_double where v>=1000 order by v;
delete from replace_ustore_double;
select count(*) from replace_ustore_double where v>=0;
drop table replace_ustore_double;
reset enable_seqscan;
reset enable_bitmapscan;
reset enable_indexscan;
reset enable_indexonlyscan;

\c postgres
drop database db_ustore_replace_rollback;
