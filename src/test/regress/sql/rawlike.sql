create database utf8test template template0 encoding 'utf8';
\c utf8test
create table rawlike_t1(c1 raw);
insert into rawlike_t1 values(hextoraw('D'));
select * from rawlike_t1 where c1 like hextoraw('D');
insert into rawlike_t1 values(hextoraw('D9'));
select * from rawlike_t1 where c1 like hextoraw('D9');
insert into rawlike_t1 values(hextoraw('D9a'));
select * from rawlike_t1 where c1 like hextoraw('D9a');
select * from rawlike_t1 where c1 like hextoraw('D9f');
drop table rawlike_t1;
\c postgres
drop database utf8test;
-- bytea LIKE must treat 0x5c as an escape even after a GBK lead byte.
create database bytea_like_gbk template template0 dbcompatibility = 'A' encoding = 'GBK' lc_ctype = 'C' lc_collate = 'C';
\c bytea_like_gbk
\pset format unaligned
create temp table like_bytes(v bytea);
insert into like_bytes values (decode('815c41', 'hex')), (decode('8141', 'hex'));
select encode(v, 'hex') from like_bytes where v like decode('815c41', 'hex');
select encode(v, 'hex') from like_bytes where v not like decode('815c41', 'hex');
select encode(v, 'hex') from like_bytes where v like decode('5c815f', 'hex');
-- A trailing escape must not produce an equality condition, with or without a prefix.
select encode(v, 'hex') from like_bytes where v like decode('815c', 'hex');
select encode(v, 'hex') from like_bytes where v like decode('5c', 'hex');
create index like_bytes_idx on like_bytes(v);
set enable_seqscan = off;
select encode(v, 'hex') from like_bytes where v like decode('815c41', 'hex');
select encode(v, 'hex') from like_bytes where v like decode('5c815f', 'hex');
select encode(v, 'hex') from like_bytes where v like decode('815c5c41', 'hex');
select encode(v, 'hex') from like_bytes where v like decode('815c', 'hex');
select encode(v, 'hex') from like_bytes where v like decode('5c', 'hex');
reset enable_seqscan;
\pset format aligned
\c postgres
drop database bytea_like_gbk;
