create database log10_pg with dbcompatibility = 'pg';
\c log10_pg
select log10(1::numeric);
select log10(10::numeric);
select log10(1::float8);
select log10(10::float8);

select log10(1::int2);
select log10(1::int4);
select log10(1::int8);
select log10(1::float4);

select log10(100.0);
select log10(0.1);
select log10(8.28);

select log10(1.0e5);
select log10(1.2345e-3);

select log10(0::numeric);
select log10(0::float8);
select log10(-1::numeric);
select log10(-1::float8);
select log10('error');
select log10(1, 2);
select pg_catalog.log10(1, 2);

select log10('NaN');
select log10(NULL);
select log10('Infinity');
select log10('-Infinity');
select log10('-0.0');

select log10(10^2);
select log10(10*100);
select log10(100.1/10.0);

create table log10_t (id int, col1 numeric, col2 float8);
insert into log10_t values (1,1,1), (2,10,10), (3,0.1,0.1);
select log10(col1), log10(col2) from log10_t order by id;

select pg_catalog.log10(1::numeric);
select pg_catalog.log10(10::numeric);
select pg_catalog.log10(1::float8);
select pg_catalog.log10(10::float8);
select pg_catalog.log10(col1), pg_catalog.log10(col2) from log10_t order by id;

drop table log10_t;
\c regression
drop database log10_pg;
