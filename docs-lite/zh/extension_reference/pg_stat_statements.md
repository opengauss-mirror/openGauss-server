# pg_stat_statements

## 概述

pg_stat_statements 按用户、数据库、语句指纹及是否为顶层语句汇总 SQL 统计，扩展版本为 1.11。可用于定位累计耗时高、调用频繁或读取数据块较多的语句。

## 限制

- 需要管理员手动将 `pg_stat_statements` 加入 `shared_preload_libraries`，并重启实例；使用配套修改后的内核及模块。
- 10 个 `jit_*` 字段返回 NULL，表示未支持对应统计。
- 普通临时表的数据块活动计入 shared_*；temp_* 表示排序、哈希等产生的临时文件。
- queryid 不保证在不同版本间保持一致；二进制升级后旧格式的持久化统计不保留。
- 其他用户的 SQL 文本与 queryid 仅向具备相应管理权限的用户开放；重置函数默认不向 PUBLIC 授权。
- 默认不支持删除本扩展。将 `support_extended_features` 设为 `on` 并重启实例后，若没有其他对象依赖本扩展，即可执行 `DROP EXTENSION`。

## 安装

编译环境要求请参见[搭建轻量版编译环境](https://docs.opengauss.org/zh/docs/latest-lite/compilation_guide/setting_up_the_build_environment.html)。以下命令需要已通过 configure/Make 完成编译的 openGauss 轻量版源码树。

使用该源码树中的 `contrib/pg_stat_statements`，在 openGauss 源码根目录下单独编译安装：

```bash
make -C contrib/pg_stat_statements all install
```

需要管理员手动将 `pg_stat_statements` 加入 `postgresql.conf` 的 `shared_preload_libraries` 列表，保留已有库名。以下仅展示本插件的配置项，修改后须重启实例：

```conf
shared_preload_libraries = 'pg_stat_statements'
```

在目标数据库执行以下语句：

```sql
CREATE EXTENSION pg_stat_statements;
```

## GUC 参数

### pg_stat_statements.max

**参数说明**：指定最多保留的语句统计条目数。达到上限后，插件会淘汰部分条目，为新语句腾出空间。

该参数属于POSTMASTER类型参数。

**取值范围**：整型，`100`～`1073741823`（含边界）。

**默认值**：`5000`

### pg_stat_statements.track

**参数说明**：指定采集统计信息的语句范围。`top` 仅采集顶层语句，`all` 还采集嵌套语句，`none` 停止采集。

该参数属于SUSET类型参数。

**取值范围**：枚举型，`top`、`all`、`none`。

**默认值**：`top`

### pg_stat_statements.track_utility

**参数说明**：控制是否采集工具类语句的统计信息。

该参数属于SUSET类型参数。

**取值范围**：布尔型

- on表示采集工具类语句的统计信息。
- off表示不采集工具类语句的统计信息。

**默认值**：on

### pg_stat_statements.track_planning

**参数说明**：控制是否采集语句的规划次数和规划耗时。

该参数属于SUSET类型参数。

**取值范围**：布尔型

- on表示记录规划次数和规划耗时。
- off表示停止统计后续的规划次数和规划耗时。

**默认值**：off

### pg_stat_statements.save

**参数说明**：控制实例正常关闭时是否保存语句统计信息，供下次启动时恢复。

该参数属于SIGHUP类型参数。

**取值范围**：布尔型

- on表示实例正常关闭时保存统计信息，下次启动时恢复。
- off表示实例正常关闭时不保存统计信息。

**默认值**：on

## 接口参考

I/O 耗时还需开启内核参数 track_io_timing。

| 接口 | 说明 |
|---|---|
| pg_stat_statements 视图 | 语句文本、规划/执行次数与耗时、行数、缓冲区、I/O、WAL 和统计起始时间 |
| pg_stat_statements(showtext boolean) | 返回相同统计；false 不读取语句文本 |
| pg_stat_statements_info 视图、pg_stat_statements_info() | 淘汰次数 dealloc 和全局重置时间 stats_reset |
| pg_stat_statements_reset(userid oid=0, dbid oid=0, queryid bigint=0, minmax_only boolean=false) | 重置匹配条目，0 表示不限；true 仅重置最小/最大耗时，返回重置时间 |

耗时字段以毫秒计，wal_bytes 以字节计。主视图的 stats_since 和 minmax_stats_since 分别表示累计统计及最小/最大值的起始时间。

## 使用示例

### 观察语句归一化与耗时

```sql
SET pg_stat_statements.track_planning = on;
CREATE TABLE pgss_example(id integer, payload text) WITH (storage_type=astore);
INSERT INTO pgss_example
SELECT i, repeat('x', 50) FROM generate_series(1, 1000) AS i;
SELECT sum(id) FROM pgss_example WHERE id > 10;
SELECT sum(id) FROM pgss_example WHERE id > 20;

SELECT queryid, query, plans, calls, rows, total_plan_time, total_exec_time,
       mean_exec_time, shared_blks_hit, shared_blks_read, wal_bytes
FROM pg_stat_statements
WHERE dbid = (SELECT oid FROM pg_database WHERE datname = current_database())
ORDER BY total_exec_time DESC LIMIT 10;
```

两条 sum 查询仅常量不同，会归入同一统计条目；新建测试环境中该条目的 calls 为 2。

### 读取统计状态与重置

```sql
SELECT * FROM pg_stat_statements_info;
SELECT * FROM pg_stat_statements_info();
SELECT queryid, calls FROM pg_stat_statements(false) LIMIT 10;
-- 仅重置当前数据库的最小/最大耗时：
SELECT pg_stat_statements_reset(0,
    (SELECT oid FROM pg_database WHERE datname = current_database()), 0, true);
-- 清空当前数据库的统计：
SELECT pg_stat_statements_reset(0,
    (SELECT oid FROM pg_database WHERE datname = current_database()), 0, false);
-- 清空所有统计：
SELECT pg_stat_statements_reset();
```

## 升级与降级

已有 1.1 扩展时，使用升级语句代替 CREATE EXTENSION。升级或降级前处理依赖统计视图的业务对象；降级恢复旧版 SQL 接口，不回退二进制。

```sql
ALTER EXTENSION pg_stat_statements UPDATE TO '1.11';
-- 降级：
ALTER EXTENSION pg_stat_statements UPDATE TO '1.1';
```

## 删除扩展

```sql
DROP EXTENSION pg_stat_statements;
```
