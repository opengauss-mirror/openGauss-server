# btree_gin

## 概述

btree_gin 为常用标量类型提供 GIN 索引类，扩展版本为 1.3。可在同一个多列 GIN 索引中组合标量条件和数组、全文检索等条件。

## 限制

- 无需手动配置 `shared_preload_libraries`。
- 支持 Astore GIN，不支持 UStore GIN。
- 不提供唯一索引、有序扫描或最近邻排序。
- 不支持 macaddr8 类型；interval 比较遵循 openGauss 原生语义。
- 仅含 IS NULL 或 IS NOT NULL 的条件不保证使用该索引。
- 默认不支持删除本扩展。将 `support_extended_features` 设为 `on` 并重启实例后，若没有其他对象依赖本扩展，即可执行 `DROP EXTENSION`。

## 安装

编译环境要求请参见[搭建轻量版编译环境](https://docs.opengauss.org/zh/docs/latest-lite/compilation_guide/setting_up_the_build_environment.html)。以下命令需要已通过 configure/Make 完成编译的 openGauss 轻量版源码树。

使用该源码树中的 `contrib/btree_gin`，在 openGauss 源码根目录下单独编译安装：

```bash
make -C contrib/btree_gin all install
```

在目标数据库执行以下语句：

```sql
CREATE EXTENSION btree_gin;
```

## 常用功能

支持整数、浮点数、numeric、日期时间、interval、文本、网络地址、UUID、枚举、name、boolean、bpchar 等类型的 `<`、`<=`、`=`、`>=`、`>` 条件。索引支持函数由 GIN 自动调用，无需手工执行。

## 使用示例

### 标量与数组组合查询

```sql
CREATE TABLE gin_example(id integer, item uuid, enabled boolean, tags integer[])
WITH (storage_type=astore);
INSERT INTO gin_example VALUES
    (1, '00000000-0000-0000-0000-000000000001', true, ARRAY[1,2]),
    (2, '00000000-0000-0000-0000-000000000002', false, ARRAY[2,3]);
CREATE INDEX gin_example_multi ON gin_example USING gin(item, enabled, tags);
SELECT id FROM gin_example WHERE enabled AND tags @> ARRAY[1];
-- 返回 1。
SELECT id FROM gin_example
WHERE item >= '00000000-0000-0000-0000-000000000002'::uuid;
-- 返回 2。
```

### 枚举与范围查询

```sql
CREATE TYPE gin_priority AS ENUM ('low', 'normal', 'high');
CREATE TABLE gin_tasks(priority gin_priority, score integer)
WITH (storage_type=astore);
INSERT INTO gin_tasks VALUES ('low', 10), ('normal', 50), ('high', 90);
CREATE INDEX gin_tasks_idx ON gin_tasks USING gin(priority, score);
SELECT priority, score FROM gin_tasks
WHERE priority >= 'normal'::gin_priority AND score >= 50 ORDER BY score;
```

与普通 B-tree 相比，该插件主要用于组合多种 GIN 条件；是否使用索引由优化器决定。

## 升级与降级

已有 1.0 扩展时，使用升级语句代替 CREATE EXTENSION。降级前删除使用 date、枚举、UUID、name、boolean、bpchar 新索引类的索引及相关依赖。

```sql
ALTER EXTENSION btree_gin UPDATE TO '1.3';
-- 降级：
ALTER EXTENSION btree_gin UPDATE TO '1.0';
```

## 删除扩展

```sql
DROP EXTENSION btree_gin;
```
