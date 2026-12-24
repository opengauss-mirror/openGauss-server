set enable_ai_stats=0;
set default_statistics_target=100;

set client_min_messages to 'warning';
drop schema if exists statistic_history cascade;
drop schema if exists statistic_history_user cascade;
drop role if exists history_analyze_user;
reset client_min_messages;

create schema statistic_history;

-- 1) statistics reported by pg_stats_history after a full ANALYZE
create table statistic_history.t1(a int, b int, c text);
insert into statistic_history.t1
    select g, g % 10, 'v' || g::text from generate_series(1, 100) as g;
analyze statistic_history.t1;

select attname, null_frac, avg_width, n_distinct, n_dndistinct
  from pg_stats_history
 where schemaname = 'statistic_history' and tablename = 't1'
 order by attname;

-- 2) a partial ANALYZE only records the analyzed columns
create table statistic_history.t2(a int, b int);
insert into statistic_history.t2 select g, g % 3 from generate_series(1, 50) as g;
analyze statistic_history.t2(a);

select attname, n_distinct
  from pg_stats_history
 where schemaname = 'statistic_history' and tablename = 't2'
 order by attname;

-- 3) a second ANALYZE appends a new version instead of overwriting the old one
create table statistic_history.t3(a int);
insert into statistic_history.t3 select g % 10 from generate_series(1, 100) as g;
analyze statistic_history.t3;

insert into statistic_history.t3 select 100 + g from generate_series(1, 90) as g;
analyze statistic_history.t3;

select attname, n_distinct
  from pg_stats_history
 where schemaname = 'statistic_history' and tablename = 't3'
 order by attname, n_distinct;

select attname, count(*) as versions
  from pg_stats_history
 where schemaname = 'statistic_history' and tablename = 't3'
 group by attname
 order by attname;

-- 4) DROP TABLE does not purge the history rows themselves; they are removed
--    by the history retention policy. Just drop the table here.
drop table statistic_history.t3;

-- 5) a plain user may still ANALYZE its own table and see its own history,
--    even though pg_statistic_history is revoked from PUBLIC
create user history_analyze_user password 'Gauss@123';
create schema statistic_history_user authorization history_analyze_user;

set session authorization history_analyze_user password 'Gauss@123';
create table statistic_history_user.t4(a int);
analyze statistic_history_user.t4;
insert into statistic_history_user.t4 select generate_series(1, 20);
analyze statistic_history_user.t4;

select distinct attname
  from pg_stats_history
 where schemaname = 'statistic_history_user' and tablename = 't4'
 order by attname;
reset session authorization;

-- 6) privilege checks: pg_statistic_history is revoked from PUBLIC, and
--    pg_stats_history filters rows by the user's column privilege.
create user history_priv_user password 'Gauss@123';

-- 6a. a plain user with no privilege cannot read the base table directly,
--     and the view returns no rows for a table it has no access to.
set session authorization history_priv_user password 'Gauss@123';
select count(*) from pg_catalog.pg_statistic_history;
select count(*) from pg_stats_history
 where schemaname = 'statistic_history' and tablename = 't1';
reset session authorization;

-- 6b. grant select on a single column: only that column's stats are visible,
--     and the base table is still off-limits.
grant select (a) on statistic_history.t1 to history_priv_user;
set session authorization history_priv_user password 'Gauss@123';
select attname from pg_stats_history
 where schemaname = 'statistic_history' and tablename = 't1'
 order by attname;
select count(*) from pg_catalog.pg_statistic_history;
reset session authorization;

-- 6c. grant select on all columns: every column's stats become visible.
grant select on statistic_history.t1 to history_priv_user;
set session authorization history_priv_user password 'Gauss@123';
select attname from pg_stats_history
 where schemaname = 'statistic_history' and tablename = 't1'
 order by attname;
reset session authorization;

-- 6d. revoke all privileges: nothing is visible again.
revoke all on statistic_history.t1 from history_priv_user;
set session authorization history_priv_user password 'Gauss@123';
select attname from pg_stats_history
 where schemaname = 'statistic_history' and tablename = 't1'
 order by attname;
reset session authorization;

-- clean up
drop schema statistic_history cascade;
drop schema statistic_history_user cascade;
drop user history_analyze_user;
drop user history_priv_user;
