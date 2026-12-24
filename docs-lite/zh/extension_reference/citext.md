# citext

## 概述

citext 提供比较时忽略大小写的文本类型，扩展版本为 1.6。适用于用户名、邮箱等需要忽略大小写比较和唯一性约束的字段，存储时保留原始文本。

## 限制

- 无需手动配置 `shared_preload_libraries`。
- 大小写转换受数据库区域设置影响，不保证覆盖所有语言的特殊大小写规则。
- 需要区分大小写时，可显式转换为 text 或为正则函数指定 c 标志。
- citext_pattern_ops 支持显式 pattern 比较操作符，不保证 LIKE 自动生成前缀索引条件。
- A 模式下空字符串的处理遵循数据库兼容配置。
- 默认不支持删除本扩展。将 `support_extended_features` 设为 `on` 并重启实例后，若没有其他对象依赖本扩展，即可执行 `DROP EXTENSION`。

## 安装

编译环境要求请参见[搭建轻量版编译环境](https://docs.opengauss.org/zh/docs/latest-lite/compilation_guide/setting_up_the_build_environment.html)。以下命令需要已通过 configure/Make 完成编译的 openGauss 轻量版源码树。

使用该源码树中的 `contrib/citext`，在 openGauss 源码根目录下单独编译安装：

```bash
make -C contrib/citext all install
```

在目标数据库执行以下语句：

```sql
CREATE EXTENSION citext;
```

## 常用接口

| 接口 | 说明 |
|---|---|
| citext 类型、=、<>、<、> 等比较 | 忽略大小写比较，支持 B-tree/Hash 和 UStore 的 ubtree 索引 |
| LIKE、~、!~ | 忽略大小写的模式匹配 |
| regexp_match(citext, citext [, flags]) | 返回第一个匹配的捕获组；无匹配时返回 NULL |
| regexp_matches(citext, citext [, flags]) | 逐行返回捕获组，g 标志用于全部匹配 |
| regexp_replace、replace、split_part | 对 citext 执行忽略大小写的替换或分隔 |
| citext_pattern_ops | 用于 ~<~、~<=~、=、~>=~、~>~ 条件的索引类 |
| citext_hash_extended(citext, bigint) | 计算忽略大小写、带种子的 64 位哈希值 |

## 使用示例

### 比较与唯一性

```sql
SELECT 'Hello'::citext = 'HELLO'::citext;
-- 返回 true。
CREATE TABLE citext_example(login citext PRIMARY KEY, email citext)
WITH (storage_type=astore);
INSERT INTO citext_example VALUES ('Alice', 'Alice@example.com');
SELECT login FROM citext_example WHERE login = 'ALICE'::citext;
-- 返回保存的 Alice；再次插入 ALICE 会违反主键约束。
SELECT login FROM citext_example WHERE login::text = 'ALICE';
-- 转为 text 后区分大小写，不返回记录。
```

### 模式匹配与替换

```sql
SELECT login FROM citext_example WHERE login LIKE 'ali%'::citext;
SELECT regexp_match('AbCd'::citext, '(a)(b)'::citext);
-- 返回 {A,b}。
SELECT regexp_match('AbCd'::citext, 'ab'::citext, 'c');
-- 区分大小写，不匹配，返回 NULL。
SELECT * FROM regexp_matches('AaAa'::citext, 'a'::citext, 'g');
SELECT regexp_replace('AbAb'::citext, 'a'::citext, 'x', 'g');
SELECT replace('AbAb'::citext, 'a'::citext, 'x');
SELECT split_part('A-B-C'::citext, '-b-'::citext, 1);
```

### 显式 pattern 条件与哈希

```sql
CREATE INDEX citext_example_pattern ON citext_example(login citext_pattern_ops);
SELECT login FROM citext_example
WHERE login ~>=~ 'alice'::citext AND login ~<~ 'bob'::citext;
SELECT citext_hash_extended('Hello'::citext, 42)
     = citext_hash_extended('HELLO'::citext, 42);
-- 返回 true。
```

## 升级与降级

已有 1.0 扩展时，使用升级语句代替 CREATE EXTENSION。升级前处理依赖 regexp_matches 的视图；降级前处理依赖新增函数、操作符和索引类的对象。原数据和普通 B-tree/Hash 索引可保留。

```sql
ALTER EXTENSION citext UPDATE TO '1.6';
-- 降级：
ALTER EXTENSION citext UPDATE TO '1.0';
```

## 删除扩展

```sql
DROP EXTENSION citext;
```
