-- merge join restores the inner index scan after it has read the following pages,
-- index tuples written by the current transaction must not get lost
create schema ustore_mergejoin_restrpos;
set current_schema = ustore_mergejoin_restrpos;
set enable_hashjoin = off;
set enable_nestloop = off;
set enable_material = off;
set enable_sort = off;
set enable_seqscan = off;
set enable_bitmapscan = off;

create table t1 (id int primary key, grp int not null, v int not null) with (storage_type = ustore);
create index idx_t1 on t1 (grp, v);
create table t2 (id int primary key, grp int not null, v int not null) with (storage_type = ustore);
create index idx_t2 on t2 (grp, v);
insert into t1 values (1, 1, 10), (2, 1, 11), (3, 2, 20), (4, 2, 21);
insert into t2 values (1, 1, 10), (3, 2, 20);

-- the inner scan steps to the next array key
explain (costs off) select a.grp, a.v, b.v from t1 a inner join t2 b on a.grp = b.grp where a.grp in (1, 2);
begin;
insert into t2 values (2, 2, 99);
select a.grp, a.v, b.v from t1 a inner join t2 b on a.grp = b.grp where a.grp in (1, 2) order by 1, 2, 3;
rollback;
begin;
update t2 set grp = 2 where id = 1;
insert into t2 values (2, 1, 5);
select a.grp, a.v, b.v from t1 a inner join t2 b on a.grp = b.grp where a.grp in (1, 2) order by 1, 2, 3;
rollback;

-- the inner scan steps to the next page, index only scan and index scan
create table t3 (id int primary key, grp int not null) with (storage_type = ustore);
create index idx_t3 on t3 (grp);
create table t4 (id int primary key, grp int not null, pad text not null) with (storage_type = ustore);
create index idx_t4 on t4 (grp, pad);
insert into t3 values (1, 1), (2, 1), (3, 2), (4, 2);
insert into t4 select g, 1, md5(g::text) || md5((g + 1)::text) from generate_series(1, 300) g;
insert into t4 values (900, 2, md5('900'));
begin;
insert into t4 values (99998, 2, 'zzzz_new');
select a.grp, count(b.pad) from t3 a inner join t4 b on a.grp = b.grp group by a.grp order by a.grp;
select a.grp, count(b.id) from t3 a inner join t4 b on a.grp = b.grp group by a.grp order by a.grp;
rollback;

-- a whole page of index tuples written by the current transaction
begin;
insert into t4 select g, 1 + g % 2, md5(g::text) || md5((g + 1)::text) from generate_series(1001, 2000) g;
select a.grp, count(b.pad) from t3 a inner join t4 b on a.grp = b.grp group by a.grp order by a.grp;
select a.grp, count(b.id) from t3 a inner join t4 b on a.grp = b.grp group by a.grp order by a.grp;
rollback;

reset enable_hashjoin;
reset enable_nestloop;
reset enable_material;
reset enable_sort;
reset enable_seqscan;
reset enable_bitmapscan;
drop schema ustore_mergejoin_restrpos cascade;
