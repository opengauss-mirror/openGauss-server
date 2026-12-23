# pg_trgm

## 概述

pg_trgm 使用连续三个字符组成的片段计算文本相似度，扩展版本为 1.6。提供模糊匹配、单词相似度及 GIN/GiST 索引查询，适用于名称检索和拼写近似匹配。

## 限制

- 无需手动配置 `shared_preload_libraries`。
- GIN/GiST 索引支持 Astore，不支持 UStore。
- GiST 签名长度固定为 12 字节，不支持设置 siglen。
- 无法提取有效片段的 LIKE 或正则表达式可能扫描整个索引。
- A 模式下空字符串的处理遵循数据库兼容配置。

## 安装

编译环境要求请参见[搭建轻量版编译环境](https://docs.opengauss.org/zh/docs/latest-lite/compilation_guide/setting_up_the_build_environment.html)。以下命令需要已通过 configure/Make 完成编译的 openGauss 轻量版源码树。

使用该源码树中的 `contrib/pg_trgm`，在 openGauss 源码根目录下单独编译安装：

```bash
make -C contrib/pg_trgm all install
```

在目标数据库执行以下语句：

```sql
CREATE EXTENSION pg_trgm;
```

## 常用接口

| 接口 | 说明 |
|---|---|
| show_trgm(text) | 返回文本的片段数组 |
| similarity(text, text) | 两段完整文本的相似度，范围为 0～1 |
| word_similarity(text, text) | 第一段文本与第二段文本中最佳连续片段的相似度 |
| strict_word_similarity(text, text) | 匹配片段必须对齐单词边界的相似度 |
| %、<%、<<% | 分别按上述三种相似度阈值判断是否匹配 |
| <->、<<->、<<<-> | 对应的距离，等于 1 减去相似度 |
| gin_trgm_ops、gist_trgm_ops | 支持相似度、等值、LIKE/ILIKE 和正则查询的索引类 |

## GUC 参数

### pg_trgm.similarity_threshold

**参数说明**：指定 `%` 操作符比较两个完整字符串时的相似度阈值。相似度大于或等于该值时返回 `true`。旧接口 `set_limit` 和 `show_limit` 对应此参数，建议使用 `SET` 和 `SHOW`。

该参数属于USERSET类型参数。

**取值范围**：浮点型，`0.0`～`1.0`（含边界）。

**默认值**：`0.3`

### pg_trgm.word_similarity_threshold

**参数说明**：指定 `<%` 操作符和反向操作符 `%>` 的单词相似度阈值。单词相似度大于或等于该值时返回 `true`。

该参数属于USERSET类型参数。

**取值范围**：浮点型，`0.0`～`1.0`（含边界）。

**默认值**：`0.6`

### pg_trgm.strict_word_similarity_threshold

**参数说明**：指定 `<<%` 操作符和反向操作符 `%>>` 的严格单词相似度阈值。匹配片段必须对齐单词边界。严格单词相似度大于或等于该值时返回 `true`。

该参数属于USERSET类型参数。

**取值范围**：浮点型，`0.0`～`1.0`（含边界）。

**默认值**：`0.5`

## 使用示例

### 相似度与阈值

```sql
SELECT show_trgm('word');
SELECT similarity('word', 'two words'),
       word_similarity('word', 'two words'),
       strict_word_similarity('word', 'two words');
SET pg_trgm.similarity_threshold = 0.3;
SET pg_trgm.word_similarity_threshold = 0.6;
SET pg_trgm.strict_word_similarity_threshold = 0.5;
SELECT 'word' % 'world', 'word' <% 'two words', 'word' <<% 'two words';
```

### GIN 模糊检索

```sql
CREATE TABLE trgm_example(name text) WITH (storage_type=astore);
INSERT INTO trgm_example VALUES ('word'), ('two words'), ('world'), ('hello');
CREATE INDEX trgm_example_gin ON trgm_example USING gin(name gin_trgm_ops);
SELECT name FROM trgm_example WHERE name % 'word' ORDER BY name;
SELECT name FROM trgm_example WHERE name LIKE '%word%' ORDER BY name;
SELECT name FROM trgm_example WHERE name ~ 'word' ORDER BY name;
```

### GiST 最近邻排序

```sql
CREATE INDEX trgm_example_gist ON trgm_example USING gist(name gist_trgm_ops);
SELECT name, name <-> 'word' AS distance
FROM trgm_example ORDER BY name <-> 'word' LIMIT 3;
SELECT name FROM trgm_example ORDER BY name <->> 'word' LIMIT 3;
SELECT name FROM trgm_example ORDER BY name <->>> 'word' LIMIT 3;
```

后两条使用单词、严格单词距离的反向操作符，适合将索引列放在左侧。GIN 不提供最近邻排序；小表是否使用索引由优化器决定。

## 升级与降级

已有 1.0 扩展时，使用升级语句代替 CREATE EXTENSION。原索引可保留；降级前处理依赖新增函数和操作符的对象。

```sql
ALTER EXTENSION pg_trgm UPDATE TO '1.6';
-- 降级：
ALTER EXTENSION pg_trgm UPDATE TO '1.0';
```

## 删除扩展

```sql
DROP EXTENSION pg_trgm;
```
