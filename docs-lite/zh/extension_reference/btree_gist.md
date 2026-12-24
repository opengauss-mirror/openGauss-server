# btree_gist

## 概述

btree_gist 为常用标量类型提供 GiST 索引类，扩展版本为 1.7。可在多列 GiST 索引中组合标量条件，并对支持距离运算的类型执行最近邻查询。

## 限制

- 无需手动配置 `shared_preload_libraries`。
- 支持 Astore GiST，不支持 UStore GiST。
- 不提供唯一索引、EXCLUDE 排他约束或 GiST 仅索引扫描。
- 不支持 macaddr8 类型；六字节 macaddr 可用。
- 旧版含 NaN 的 float4/float8 GiST 索引需执行 REINDEX，修复原有索引边界。
- 默认不支持删除本扩展。将 `support_extended_features` 设为 `on` 并重启实例后，若没有其他对象依赖本扩展，即可执行 `DROP EXTENSION`。

## 安装

编译环境要求请参见[搭建轻量版编译环境](https://docs.opengauss.org/zh/docs/latest-lite/compilation_guide/setting_up_the_build_environment.html)。以下命令需要已通过 configure/Make 完成编译的 openGauss 轻量版源码树。

使用该源码树中的 `contrib/btree_gist`，在 openGauss 源码根目录下单独编译安装：

```bash
make -C contrib/btree_gist all install
```

在目标数据库执行以下语句：

```sql
CREATE EXTENSION btree_gist;
```

## 常用功能

| 功能 | 说明 |
|---|---|
| 标量比较 | 整数、浮点数、numeric、日期时间、interval、文本、网络地址、UUID、枚举、布尔等类型的比较条件 |
| 多列 GiST | 将多个标量列，或标量列与其他 GiST 索引类组合 |
| 距离操作符 <-> | smallint、integer、bigint、real、double precision、money、oid、timestamp、timestamptz、time、date、interval 的距离 |
| 最近邻查询 | 对支持距离的类型使用 ORDER BY 列 <-> 目标值 LIMIT n |

索引支持函数由 GiST 自动调用，无需手工执行。

## 使用示例

### UUID 与布尔条件的多列索引

```sql
CREATE TABLE gist_example(id integer, item uuid, enabled boolean)
WITH (storage_type=astore);
INSERT INTO gist_example VALUES
    (1, '00000000-0000-0000-0000-000000000001', true),
    (2, '00000000-0000-0000-0000-000000000002', false);
CREATE INDEX gist_example_multi ON gist_example USING gist(item, enabled);
SELECT id FROM gist_example
WHERE item = '00000000-0000-0000-0000-000000000001'::uuid AND enabled;
-- 返回 1。
```

### 距离与最近邻

```sql
SELECT 10 <-> 13 AS distance;
-- 返回 3。
CREATE TABLE gist_distance_example(value integer) WITH (storage_type=astore);
INSERT INTO gist_distance_example VALUES (2), (8), (11);
CREATE INDEX gist_distance_example_idx ON gist_distance_example USING gist(value);
SELECT value, value <-> 9 AS distance
FROM gist_distance_example ORDER BY value <-> 9 LIMIT 2;
-- 返回 8、11，距离分别为 1、2。
```

### 枚举类型索引

```sql
CREATE TYPE gist_priority AS ENUM ('low', 'normal', 'high');
CREATE TABLE gist_tasks(priority gist_priority) WITH (storage_type=astore);
INSERT INTO gist_tasks VALUES ('low'), ('normal'), ('high');
CREATE INDEX gist_tasks_idx ON gist_tasks USING gist(priority);
SELECT priority FROM gist_tasks WHERE priority >= 'normal'::gist_priority
ORDER BY priority;
```

## 升级与降级

已有 1.0 扩展时，使用升级语句代替 CREATE EXTENSION。降级前删除使用 UUID、枚举、布尔新索引类的索引及相关依赖。

```sql
ALTER EXTENSION btree_gist UPDATE TO '1.7';
-- 降级：
ALTER EXTENSION btree_gist UPDATE TO '1.0';
```

## 删除扩展

```sql
DROP EXTENSION btree_gist;
```
