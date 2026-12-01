--test chr function in GBK encoded database
CREATE DATABASE db1 ENCODING 'GBK' TEMPLATE template0 lc_collate = 'zh_CN.gbk' lc_ctype = 'zh_CN.gbk' ;
\c db1
set client_encoding = 'UTF8';
select chr(52144);
select chr(33088); --0x8140
select chr(65278); --0xfefe

-- GBK range endpoints must keep their byte order (B1B1 through BEA9).
SELECT regexp_split_to_array('南北南', '[北-京]') = ARRAY['南', '南'] AS split_ok;

-- Convert the exact regex prefix back to GBK for a B-tree lookup.
CREATE TEMP TABLE gbk_prefix (word text COLLATE "C" PRIMARY KEY);
INSERT INTO gbk_prefix VALUES ('中A'), ('中B');
SET enable_seqscan = off;
SELECT count(*) FROM gbk_prefix WHERE word ~ '^中A$';
RESET enable_seqscan;

--error
select chr(32146);
select chr(33087);
select chr(65279);
select chr(33151); --0x817f
select chr(65151); --0xfe7f
\c regression
clean connection to all force for database db1;
drop database db1;
