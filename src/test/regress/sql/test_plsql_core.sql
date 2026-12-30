set enable_pbe_optimization = off;
create table plsql_plan_rows (id int);
create function plsql_plan_count() returns int immutable as $$
declare
    n int;
begin
    begin
        perform 1 / 0;
    exception when division_by_zero then
        select count(*) into n from plsql_plan_rows;
    end;
    return n;
end;
$$ language plpgsql;

\pset tuples_only on
call plsql_plan_count();
insert into plsql_plan_rows select i from generate_series(1, 100) i;
call plsql_plan_count();
\pset tuples_only off

drop function plsql_plan_count();
drop table plsql_plan_rows;
reset enable_pbe_optimization;

set plsql_show_all_error to on;
begin 
forall i in 1 .. v1.count save exceptions insert into tb values v1(i); 
end;
/

create procedure test_plsql_core()
is
begin
forall i in 1 .. v1.count save exceptions insert into tb values v1(i);
end;
/
