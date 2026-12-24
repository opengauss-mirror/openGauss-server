# pgstattuple

## 概述

pgstattuple 检查表和索引的物理存储，扩展版本为 1.5。提供活元组、死元组、空闲空间及索引页统计，用于分析空间占用和维护需求。

## 限制

- 无需手动配置 `shared_preload_libraries`。
- 不支持列存、分区表、bucket、segment 存储及其他会话的临时对象。
- 支持 UStore/UBtree；UStore 近似统计仍扫描全部数据页，不统计 undo 历史和辅助文件。
- 结果反映物理版本，扫描期间可能受到并发修改影响，不等同于事务一致的 count(*)。
- 函数默认不向 PUBLIC 授予执行权限；可通过 GRANT EXECUTE 单独授权。
- 默认不支持删除本扩展。将 `support_extended_features` 设为 `on` 并重启实例后，若没有其他对象依赖本扩展，即可执行 `DROP EXTENSION`。

## 安装

编译环境要求请参见[搭建轻量版编译环境](https://docs.opengauss.org/zh/docs/latest-lite/compilation_guide/setting_up_the_build_environment.html)。以下命令需要已通过 configure/Make 完成编译的 openGauss 轻量版源码树。

使用该源码树中的 `contrib/pgstattuple`，在 openGauss 源码根目录下单独编译安装：

```bash
make -C contrib/pgstattuple all install
```

在目标数据库执行以下语句：

```sql
CREATE EXTENSION pgstattuple;
```

## 函数参考

| 函数 | 说明 |
|---|---|
| pgstattuple(text/regclass) | 精确扫描，返回长度、活/死元组数量与字节数、空闲空间及比例 |
| pgstattuple_approx(regclass) | 近似活元组和空闲空间、精确死元组统计，以及 scanned_percent 扫描比例 |
| pgstatindex(text/regclass) | B-tree/UBtree 层级、页数、平均叶页密度和碎片率 |
| pg_relpages(text/regclass) | 关系主文件的页数 |
| pgstatginindex(regclass) | GIN 版本、pending_pages 和 pending_tuples |
| pgstathashindex(regclass) | Hash 版本、各类页数、活/死索引项及空闲比例 |

长度以字节计，percent、density、fragmentation 及 scanned_percent 以百分比计。Astore 近似统计利用可见性映射跳过全部可见页，活元组估算还依赖表统计信息。

## 使用示例

### 表空间占用与近似扫描

```sql
CREATE TABLE tuple_example(id integer, payload text, tags integer[])
WITH (storage_type=astore);
INSERT INTO tuple_example
SELECT i, repeat('hello', 20), ARRAY[i % 10]
FROM generate_series(1, 1000) AS i;
DELETE FROM tuple_example WHERE id <= 100;
SELECT * FROM pgstattuple('tuple_example'::text);
SELECT * FROM pgstattuple('tuple_example'::regclass);
SELECT pg_relpages('tuple_example'::text), pg_relpages('tuple_example'::regclass);
VACUUM ANALYZE tuple_example;
SELECT * FROM pgstattuple_approx('tuple_example'::regclass);
```

死元组能否立即回收取决于事务清理边界；空闲空间增多也不表示文件会立即缩小。

### B-tree、GIN 与 Hash 索引统计

```sql
CREATE INDEX tuple_example_btree ON tuple_example(id);
CREATE INDEX tuple_example_gin ON tuple_example USING gin(tags);
CREATE INDEX tuple_example_hash ON tuple_example USING hash(id);
SELECT * FROM pgstatindex('tuple_example_btree'::text);
SELECT * FROM pgstatindex('tuple_example_btree'::regclass);
SELECT * FROM pgstatginindex('tuple_example_gin'::regclass);
SELECT * FROM pgstathashindex('tuple_example_hash'::regclass);
```

GIN 的 pending list 为空时，相应计数为 0，不代表整个索引为空。

## 升级与降级

已有 1.0 扩展时，使用升级语句代替 CREATE EXTENSION。降级前处理依赖新增函数的对象。

```sql
ALTER EXTENSION pgstattuple UPDATE TO '1.5';
-- 降级：
ALTER EXTENSION pgstattuple UPDATE TO '1.0';
```

## 删除扩展

```sql
DROP EXTENSION pgstattuple;
```
