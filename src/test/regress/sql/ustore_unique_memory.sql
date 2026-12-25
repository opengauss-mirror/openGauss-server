-- the memory used by Unique must not grow with the number of rows inserted into a ustore table
create schema ustore_unique_memory;
set current_schema = ustore_unique_memory;
set enable_hashagg = off;

create table src (a int, b text) with (storage_type = ustore);
insert into src select g, rpad(g::text, 800, 'x') from generate_series(1, 10000) g;
insert into src select * from src;
create table dst (a int, b text) with (storage_type = ustore);

create function check_unique_memory() returns trigger as $$
declare
    used bigint;
begin
    select coalesce(max(usedsize), 0) into used from gs_session_memory_detail
        where sessid like '%.' || pg_backend_pid() and contextname like 'Unique%';
    raise notice 'memory used by Unique is below 1MB: %', used < 1024 * 1024;
    return null;
end;
$$ language plpgsql;
create trigger check_memory after insert on dst for each statement execute procedure check_unique_memory();

explain (costs off) insert into dst select distinct * from src;
insert into dst select distinct * from src;
select count(*), count(distinct a), min(length(b)), max(length(b)) from dst;

reset enable_hashagg;
drop schema ustore_unique_memory cascade;
