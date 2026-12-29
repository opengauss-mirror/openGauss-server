create database b_utf8 dbcompatibility = 'b' encoding = 'utf8' LC_CTYPE = 'C' LC_COLLATE = 'C';
\c b_utf8
SET b_format_behavior_compat_options = 'enable_multi_charset';
select 'ŠSśs' collate "gbk_chinese_ci";
select _gbk'中文ŠSśs' collate "gbk_chinese_ci";
select _utf8'中文ŠSśs' collate "gbk_chinese_ci";
select 'Aaa' = 'aAA' collate gbk_chinese_ci;

select 'ŠSśs' collate "gbk_bin";
select _gbk'中文ŠSśs' collate "gbk_bin";
select _utf8'中文ŠSśs' collate "gbk_bin";
select 'Aaa' = 'aAA' collate gbk_bin;

select 'ŠSśs' collate "gb18030_chinese_ci";
select _gb18030'中文ŠSśs' collate "gb18030_chinese_ci";
select _utf8'中文ŠSśs' collate "gb18030_chinese_ci";
select 'Aaa' = 'aAA' collate gb18030_chinese_ci;

select 'ŠSśs' collate "gb18030_bin";
select _gbk'中文ŠSśs' collate "gb18030_bin";
select _utf8'中文ŠSśs' collate "gb18030_bin";
select 'Aaa' = 'aAA' collate gb18030_bin;

-- set names gbk;
-- select 'ŠSśs' collate "gbk_chinese_ci";
-- select _gbk'中文ŠSśs' collate "gbk_chinese_ci";
-- select _utf8'中文ŠSśs' collate "gbk_chinese_ci";

create database b_gbk dbcompatibility = 'b' encoding = 'gbk' LC_CTYPE = 'C' LC_COLLATE = 'C';
\c b_gbk
SET b_format_behavior_compat_options = 'enable_multi_charset';
select _gbk'中文ŠSśs' collate "gbk_chinese_ci";
select _utf8'中文ŠSśs' collate "gbk_chinese_ci";
select 'ŠSśs' collate "gbk_chinese_ci"; -- fail
select 'Aaa' = 'aAA' collate gbk_chinese_ci;
select 'a' = 'A ' collate gbk_chinese_ci;
select 'a' collate gbk_chinese_ci = 'A ';
select 'y' = '~' collate gbk_chinese_ci;
select 'y中文' = 'Y中文' collate gbk_chinese_ci;
select 'A' > '中文汉字' collate "gbk_chinese_ci";
select '中文汉字AA' > '中文汉字' collate "gbk_chinese_ci";
select '中文汉字AA' = '中文汉字aa' collate "gbk_chinese_ci";
select '中文' < '高斯' collate gbk_chinese_ci;
select '中文' collate gbk_bin > '高斯' collate gbk_chinese_ci;
select '中文' collate gbk_bin > '高斯' collate gbk_chinese_ci;

drop table if exists t1;
create table t1(c1 text character set 'gbk' collate 'gbk_chinese_ci', c2 text collate 'gbk_bin', c3 text) charset utf8;
select pg_get_tabledef('t1');
insert into t1 values('中文ab','中文ab','中文ab'),('中文Ab ','中文Ab ','中文Ab '),('中文','中文','中文'),('中文   ','中文   ','中文   '),(null, null, null);

--test gbk_chinese_ci
select c1 from t1 where c1 = '中文';
select c1 from t1 where c1 = '中文ab';
select c1 from t1 where c1 = '中文ab' collate 'gbk_bin';
select c1 from t1 where c1 = '中文ab' collate 'utf8mb4_bin';
select c1 from t1 where c1 in ('中文ab' collate 'utf8_bin');

select c1 from t1 order by c1;
select distinct c1 from t1 order by c1;
select distinct c1 from t1 order by c1;
select count(c1), c1 from t1 group by c1 order by c1;

-- like ,ilike
select c1 from t1 where c1 like '中文A_%' order by c1;
select c1 from t1 where c1 like '%a%' order by c1;
select c1 from t1 where c1 like '中文__';
select distinct c1 from t1 where c1 like '中文A_%';

-- GBK sort weights must not turn brackets or trail bytes into LIKE syntax.
\pset format unaligned
select 'aaa\123' collate gbk_chinese_ci like '%\\123%' as backslash,
       'a%foo' collate gbk_chinese_ci like '%\%FOO' as literal_percent,
       'a%xxfoo' collate gbk_chinese_ci like '%\%foo' as extra_chars,
       'a_foo' collate gbk_chinese_ci like '%\_foo' as literal_underscore,
       'a[' collate gbk_chinese_ci like '%[' as bracket,
       'a[' collate gbk_chinese_ci like '%\\' as bracket_as_escape;
-- The second byte of a GBK character can be a backslash or underscore.
with samples as (
    select convert_from(decode('815c', 'hex'), 'GBK') as c1,
           convert_from(decode('815f', 'hex'), 'GBK') as c2
)
select c1 collate gbk_chinese_ci like '_' as one_char,
       c1 collate gbk_chinese_ci like '%\\%' as trail_backslash,
       c2 collate gbk_chinese_ci like '%\_%' as trail_underscore,
       c1 collate gbk_chinese_ci like concat('%', c1) as pattern_backslash,
       c2 collate gbk_chinese_ci like concat('%', c2) as pattern_underscore,
       c1 collate gbk_chinese_ci like concat('%', c2) as different_char,
       c1 collate gbk_chinese_ci like concat('%', chr(92), c1) as escaped_char,
       c1 collate gbk_chinese_ci like concat('%', chr(92), c2) as escaped_other
from samples;
-- Retry later suffixes only when enough text remains.
select 'aba' collate gbk_chinese_ci like '%a' as later_match,
       'a' collate gbk_chinese_ci like '%a_' as short_text,
       'a' collate gbk_chinese_ci like '%a%' as trailing_percent;
-- The escaped GBK characters 0x815c and 0x8141 share only their first byte.
begin;
set local client_encoding = 'UTF8';
set local standard_conforming_strings = on;
create temp table like_gbk(v varchar(20) collate gbk_chinese_ci, b varchar(20) collate gbk_bin);
insert into like_gbk values ('中', '乗A'), ('中A', '丄A'), ('中B', '丄'), ('乗A', '乗B');
-- Compare a sequential scan with ordinary indexes on the same values.
select v from like_gbk where v like '\中%' order by v;
select v from like_gbk where v like '\中_' order by v;
select b from like_gbk where b like '\乗A';
select v from like_gbk where v like '!乗A%' escape '!';
create index like_gbk_v_idx on like_gbk(v);
create index like_gbk_b_idx on like_gbk(b);
set local enable_seqscan = off;
select v from like_gbk where v like '\中%' order by v;
select v from like_gbk where v like '\中_' order by v;
select b from like_gbk where b like '\乗A';
select v from like_gbk where v like '!乗A%' escape '!';
-- A high byte must not absorb the following bytea wildcard.
create temp table like_bytes(v bytea);
insert into like_bytes values (decode('8141', 'hex')), (decode('815c', 'hex')), (decode('81', 'hex'));
create index like_bytes_idx on like_bytes(v);
select count(*) from like_bytes where v like decode('815f', 'hex');
rollback;
\pset format aligned

-- test gbk_bin
select c2 from t1 where c2 = '中文';
select c2 from t1 where c2 = '中文ab';
select c2 from t1 where c2 = '中文ab' collate 'utf8mb4_bin';

select c2 from t1 order by c2;
select distinct c2 from t1;
select distinct c2 from t1 order by c2;
select count(c2), c2 from t1 group by c2;
select count(c2), c2 from t1 group by c2 order by c2;

select c2 from t1 where c2 like '中文A_%';
select c2 from t1 where c2 like '%a%';
select c2 from t1 where c2 like '中文__';
select distinct c2 from t1 where c2 like '中文A_%';

--test char(n)
alter table t1 modify c1 char(20) collate gbk_chinese_ci;
alter table t1 modify c2 char(20) collate gbk_bin;
select pg_get_tabledef('t1');

select c1 from t1 where c1 = '中文';
select c1 from t1 where c1 = '中文ab';

select c1 from t1 order by c1;
select distinct c1 from t1;
select distinct c1 from t1 order by c1;
select count(c1), c1 from t1 group by c1;
select count(c1), c1 from t1 group by c1 order by c1;

select c1 from t1 where c1 like '中文A_%' order by c1;
select c1 from t1 where c1 like '%a%' order by c1;
select c1 from t1 where c1 like '中文__';
select distinct c1 from t1 where c1 like '中文A_%';

-- test gbk_bin
select c2 from t1 where c2 = '中文';
select c2 from t1 where c2 = '中文ab';
select c2 from t1 where c2 = '中文ab' collate 'utf8mb4_bin';

select c2 from t1 order by c2;
select distinct c2 from t1;
select distinct c2 from t1 order by c2;
select count(c2), c2 from t1 group by c2;
select count(c2), c2 from t1 group by c2 order by c2;

select c2 from t1 where c2 like '中文A_%';
select c2 from t1 where c2 like '%a%';
select c2 from t1 where c2 like '中文__';
select distinct c2 from t1 where c2 like '中文A_%';

-- create table as/like
create table t2 as select * from t1;
select pg_get_tabledef('t2');
create table t3 (like t1);
select pg_get_tabledef('t3');
create table t4(c1 text character set 'utf8' collate 'gbk_chinese_ci'); --fail








-- test gb18030 collate !!!
create database b_gb18030 dbcompatibility = 'b' encoding = 'gb18030' LC_CTYPE = 'C' LC_COLLATE = 'C';
\c b_gb18030
SET b_format_behavior_compat_options = 'enable_multi_charset';
select _gb18030'中文ŠSśs' collate "gb18030_chinese_ci";
select _utf8'中文ŠSśs' collate "gb18030_chinese_ci";
select 'ŠSśs' collate "gb18030_chinese_ci"; -- fail
select 'Aaa' = 'aAA' collate gb18030_chinese_ci;
select 'a' = 'A ' collate gb18030_chinese_ci;
select 'a' collate gb18030_chinese_ci = 'A ';
select 'y' = '~' collate gb18030_chinese_ci;
select 'y中文' = 'Y中文' collate gb18030_chinese_ci;
select 'A' > '中文汉字' collate "gb18030_chinese_ci";
select '中文汉字AA' > '中文汉字' collate "gb18030_chinese_ci";
select '中文汉字AA' = '中文汉字aa' collate "gb18030_chinese_ci";
select '中文' < '高斯' collate gb18030_chinese_ci;
select '中文' collate gb18030_bin > '高斯' collate gb18030_chinese_ci;
select '中文' collate gb18030_bin > '高斯' collate gb18030_chinese_ci;

drop table if exists t1;
create table t1(c1 text character set 'gb18030' collate 'gb18030_chinese_ci', c2 text collate 'gb18030_bin', c3 text) charset utf8;
select pg_get_tabledef('t1');
insert into t1 values('中文ab','中文ab','中文ab'),('中文Ab ','中文Ab ','中文Ab '),('中文','中文','中文'),('中文   ','中文   ','中文   '),(null, null, null);

--test gb18030_chinese_ci
select c1 from t1 where c1 = '中文';
select c1 from t1 where c1 = '中文ab';
select c1 from t1 where c1 = '中文ab' collate 'gb18030_bin';
select c1 from t1 where c1 = '中文ab' collate 'utf8mb4_bin';
select c1 from t1 where c1 in ('中文ab' collate 'utf8_bin');

select c1 from t1 order by c1;
select distinct c1 from t1;
select distinct c1 from t1 order by c1;
select count(c1), c1 from t1 group by c1;
select count(c1), c1 from t1 group by c1 order by c1;

select c1 from t1 where c1 like '中文A_%' order by c1;
select c1 from t1 where c1 like '%a%' order by c1;
select c1 from t1 where c1 like '中文__';
select distinct c1 from t1 where c1 like '中文A_%';

-- An escaped character after % is a literal, including % itself.
\pset format unaligned
select 'a\0\123' collate gb18030_chinese_ci like '%\\123%' as backslash,
       'a\' collate gb18030_chinese_ci like '%\\' as trailing_backslash,
       'a%foo' collate gb18030_chinese_ci like '%\%FOO' as literal_percent,
       'a%xxfoo' collate gb18030_chinese_ci like '%\%foo' as extra_chars;
-- Do not absorb the wildcard following an escaped four-byte GB18030 character.
begin;
set local client_encoding = 'UTF8';
set local standard_conforming_strings = on;
create temp table like_gb18030(v varchar(20) collate gb18030_chinese_ci);
insert into like_gb18030 values ('㐀'), ('㐀A'), ('㐀B');
select v from like_gb18030 where v like '\㐀_' order by v;
create index like_gb18030_idx on like_gb18030(v);
set local enable_seqscan = off;
select v from like_gb18030 where v like '\㐀_' order by v;
rollback;
\pset format aligned

-- test gb18030_bin
select c2 from t1 where c2 = '中文';
select c2 from t1 where c2 = '中文ab';
select c2 from t1 where c2 = '中文ab' collate 'utf8mb4_bin';

select c2 from t1 order by c2;
select distinct c2 from t1;
select distinct c2 from t1 order by c2;
select count(c2), c2 from t1 group by c2;
select count(c2), c2 from t1 group by c2 order by c2;

select c2 from t1 where c2 like '中文A_%';
select c2 from t1 where c2 like '%a%';
select c2 from t1 where c2 like '中文__';
select distinct c2 from t1 where c2 like '中文A_%';

--test char(n)
alter table t1 modify c1 char(20) collate gb18030_chinese_ci;
alter table t1 modify c2 char(20) collate gb18030_bin;
select pg_get_tabledef('t1');

select c1 from t1 where c1 = '中文';
select c1 from t1 where c1 = '中文ab';

select c1 from t1 order by c1;
select distinct c1 from t1 order by c1;
select distinct c1 from t1 order by c1;
select count(c1), c1 from t1 group by c1 order by c1;

select c1 from t1 where c1 like '中文A_%' order by c1;
select c1 from t1 where c1 like '%a%' order by c1;
select c1 from t1 where c1 like '中文__';
select distinct c1 from t1 where c1 like '中文A_%';

-- test gbk_bin
select c2 from t1 where c2 = '中文';
select c2 from t1 where c2 = '中文ab';
select c2 from t1 where c2 = '中文ab' collate 'utf8mb4_bin';

select c2 from t1 order by c2;
select distinct c2 from t1;
select distinct c2 from t1 order by c2;
select count(c2), c2 from t1 group by c2;
select count(c2), c2 from t1 group by c2 order by c2;

select c2 from t1 where c2 like '中文A_%';
select c2 from t1 where c2 like '%a%';
select c2 from t1 where c2 like '中文__';
select distinct c2 from t1 where c2 like '中文A_%';

-- create table as/like
create table t2 as select * from t1;
select pg_get_tabledef('t2');
create table t3 (like t1);
select pg_get_tabledef('t3');
create table t4(c1 text character set 'utf8' collate 'gb18030_chinese_ci'); --fail

\c regression
clean connection to all force for database b_utf8;
clean connection to all force for database b_gbk;
clean connection to all force for database b_gb18030;
DROP DATABASE IF EXISTS b_utf8;
DROP DATABASE IF EXISTS b_gbk;
DROP DATABASE IF EXISTS b_gb18030;