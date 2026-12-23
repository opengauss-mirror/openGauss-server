# hstore

## 概述

hstore 提供文本键值对类型，本文介绍 1.8 版本的功能。可在一列中保存多个属性，并按键、值或包含关系查询，支持 JSON/JSONB 转换及索引。

## 限制

- 无需手动配置 `shared_preload_libraries`。
- 键和值均为文本；键不能为 NULL，值可以为 NULL。键不重复，输出顺序不保证与输入相同。
- 不支持 `attrs['key']` 下标语法，读取使用 `->`，更新使用 `||`。
- GiST 签名固定为 16 字节，不支持设置 siglen；UStore 不支持 GIN/GiST。
- A 模式下空字符串的处理遵循数据库兼容配置。
- 默认不支持删除本扩展。将 `support_extended_features` 设为 `on` 并重启实例后，若没有其他对象依赖本扩展，即可执行 `DROP EXTENSION`。

## 安装与升级

openGauss 官网安装包自带 hstore，默认扩展版本为 **1.1**。使用包含 hstore 1.8 升级脚本的安装包后，可在目标数据库中手动升级：

```sql
-- 数据库尚未创建扩展时，先执行此语句。
CREATE EXTENSION IF NOT EXISTS hstore;

-- 升级至 1.8。
ALTER EXTENSION hstore UPDATE TO '1.8';

-- 确认升级结果，应返回 1.8。
SELECT extversion FROM pg_extension WHERE extname = 'hstore';
```

升级保留已有的 hstore 数据和索引。`CREATE EXTENSION IF NOT EXISTS` 不会升级已安装的扩展，已有 1.1 版本仍需执行 `ALTER EXTENSION`。后续功能示例按 1.8 版本说明。

## 常用接口

| 接口 | 说明 |
|---|---|
| hstore(text, text)、hstore(text[], text[]) | 从键和值构造 hstore |
| ->、?、?&、?\| | 取值、键存在、全部键存在、任意键存在 |
| @>、<@ | 包含、被包含 |
| \|\|、delete(hstore, text) | 合并或覆盖属性、删除指定键 |
| akeys、avals、each | 返回键数组、值数组、逐行键值对 |
| hstore_to_json、hstore_to_jsonb | 保持非 NULL 值为 JSON 字符串 |
| hstore_to_json_loose、hstore_to_jsonb_loose | 将可识别的数字和布尔文本转换为对应 JSON 值 |
| hstore_hash_extended(hstore, bigint) | 计算带种子的 64 位哈希值 |

## 使用示例

### 构造、读取与更新

```sql
SELECT hstore('name', 'Alice');
SELECT hstore(ARRAY['name', 'city'], ARRAY['Alice', 'Beijing']);
CREATE TABLE hstore_example(id integer, attrs hstore) WITH (storage_type=astore);
INSERT INTO hstore_example VALUES (1, 'name=>Alice,city=>Beijing');
SELECT attrs -> 'name', attrs ? 'city' FROM hstore_example;
UPDATE hstore_example SET attrs = attrs || hstore('city', 'Shanghai') WHERE id = 1;
UPDATE hstore_example SET attrs = delete(attrs, 'city') WHERE id = 1;
SELECT akeys(attrs), avals(attrs) FROM hstore_example;
SELECT * FROM each('name=>Alice,city=>Beijing'::hstore);
```

### 包含查询与索引

```sql
CREATE INDEX hstore_example_gin ON hstore_example USING gin(attrs);
SELECT id FROM hstore_example WHERE attrs @> 'name=>Alice'::hstore;
SELECT id FROM hstore_example WHERE attrs ?& ARRAY['name', 'city'];
SELECT id FROM hstore_example WHERE attrs ?| ARRAY['name', 'email'];
```

GIN/GiST 支持键存在和包含查询；B-tree/Hash 支持整个 hstore 值的等值比较。

### JSON 转换与哈希

```sql
SELECT hstore_to_json('count=>12,enabled=>t,missing=>NULL'::hstore);
SELECT hstore_to_jsonb('count=>12,enabled=>t,missing=>NULL'::hstore);
SELECT hstore_to_json_loose('count=>12,enabled=>t,missing=>NULL'::hstore);
SELECT hstore_to_jsonb_loose('count=>12,enabled=>t,missing=>NULL'::hstore);
SELECT hstore_hash_extended('name=>Alice'::hstore, 42);
```

严格转换的 count、enabled 为字符串；宽松转换分别得到数字 12 和布尔值 true。NULL 值均转为 JSON null。

## 升级与降级

可在 1.1 与 1.8 之间手动升降级。升级保留原数据和索引；降级前需处理依赖新增 JSON 转换和哈希函数的对象。

```sql
ALTER EXTENSION hstore UPDATE TO '1.8';
-- 降级：
ALTER EXTENSION hstore UPDATE TO '1.1';
```

## 删除扩展

```sql
DROP EXTENSION hstore;
```
