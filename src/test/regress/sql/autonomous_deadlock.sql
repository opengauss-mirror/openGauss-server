-- test deadlock between parent and autonomous session after inner commit
-- regression test for issue #8840
drop table if exists b13_t;
create table b13_t (id int primary key, v int);
insert into b13_t values (1, 1);
insert into b13_t values (2, 2);
create or replace procedure b13_auto_direct() as
PRAGMA AUTONOMOUS_TRANSACTION;
begin
update b13_t set v = 11 where id = 1;
commit;
end;
/

create or replace procedure b13_auto_after_commit() as
PRAGMA AUTONOMOUS_TRANSACTION;
begin
set update_lockwait_timeout = 3000;
update b13_t set v = 21 where id = 2;
commit;
update b13_t set v = 11 where id = 1;
commit;
end;
/

begin;
update b13_t set v = 100 where id = 1;
call b13_auto_direct();
rollback;

begin;
update b13_t set v = 100 where id = 1;
call b13_auto_after_commit();
rollback;

drop procedure b13_auto_direct;
drop procedure b13_auto_after_commit;
drop table b13_t;
