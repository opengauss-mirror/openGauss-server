# ltree

## 概述

ltree 提供层级路径类型及查询功能，扩展版本为 1.3。路径由点号分隔的标签组成，可用于组织机构、商品分类和目录树的祖先、后代及模式查询。

## 限制

- 无需手动配置 `shared_preload_libraries`。
- 每个标签最多 1000 个字符，可包含字母、数字、下划线和连字符；字母识别受区域设置影响。
- GiST 标量/数组签名固定为 8/28 字节，不支持设置 siglen。
- UStore 支持类型读写，本扩展未提供 UStore 索引类。
- 无效输入直接报错，不提供软错误输入诊断接口。
- 默认不支持删除本扩展。将 `support_extended_features` 设为 `on` 并重启实例后，若没有其他对象依赖本扩展，即可执行 `DROP EXTENSION`。

## 安装

编译环境要求请参见[搭建轻量版编译环境](https://docs.opengauss.org/zh/docs/latest-lite/compilation_guide/setting_up_the_build_environment.html)。以下命令需要已通过 configure/Make 完成编译的 openGauss 轻量版源码树。

使用该源码树中的 `contrib/ltree`，在 openGauss 源码根目录下单独编译安装：

```bash
make -C contrib/ltree all install
```

在目标数据库执行以下语句：

```sql
CREATE EXTENSION ltree;
```

## 常用接口

| 接口 | 说明 |
|---|---|
| ltree、lquery、ltxtquery | 路径、按层级匹配的模式、忽略层级位置的文本查询 |
| @>、<@ | 祖先或自身、后代或自身 |
| ~、@ | 匹配 lquery、匹配 ltxtquery |
| \|\| | 拼接路径 |
| nlevel、subpath、subltree | 层数、从起点截取路径、按起止层号截取路径 |
| index(ltree, ltree [, offset]) | 查找子路径的起始层号，未找到返回 -1 |
| lca | 返回多条路径的最长公共祖先 |
| text2ltree、ltree2text | 文本与路径转换 |
| hash_ltree、hash_ltree_extended | 普通、带种子的哈希值 |

层号从 0 开始。lquery 中 `*` 表示任意层级，`{n}` 指定重复次数；ltxtquery 使用 `&`、`|`、`!` 组合标签条件。B-tree/Hash 支持比较或等值查询，GiST 支持层级及模式查询。

## 使用示例

### 路径处理

```sql
SELECT nlevel('Top.Science.Astronomy'::ltree);
SELECT subpath('Top.Science.Astronomy'::ltree, 1);
SELECT subltree('Top.Science.Astronomy'::ltree, 0, 2);
SELECT index('Top.Science.Astronomy'::ltree, 'Science'::ltree);
SELECT 'Top.Science'::ltree || 'Astronomy'::ltree;
SELECT lca('Top.Science.Astronomy'::ltree, 'Top.Science.Physics'::ltree);
SELECT ltree2text(text2ltree('Top.Science'));
SELECT hash_ltree('Top.Science'::ltree), hash_ltree_extended('Top.Science'::ltree, 42);
```

### 层级查询与索引

```sql
CREATE TABLE ltree_example(path ltree) WITH (storage_type=astore);
INSERT INTO ltree_example VALUES
    ('Top'), ('Top.Science'), ('Top.Science.Astronomy'), ('Top.Arts');
CREATE INDEX ltree_example_gist ON ltree_example USING gist(path);
SELECT path FROM ltree_example WHERE path <@ 'Top.Science'::ltree ORDER BY path;
-- 返回 Top.Science 和 Top.Science.Astronomy。
SELECT path FROM ltree_example WHERE path @> 'Top.Science.Astronomy'::ltree ORDER BY path;
-- 返回包含该路径自身的祖先路径。
```

### 模式与数组查询

```sql
SELECT path FROM ltree_example WHERE path ~ 'Top.*.Astronomy'::lquery;
SELECT path FROM ltree_example WHERE path @ 'Science & !Arts'::ltxtquery;
SELECT 'Top.Child.Child.Leaf'::ltree ~ 'Top.Child{2}.Leaf'::lquery;
SELECT ARRAY['Top.Science'::ltree, 'Top.Arts'::ltree] @> 'Top.Science.Astronomy'::ltree;
```

最后一条判断数组中是否存在目标路径的祖先，返回 true；ltree[] 可使用 gist__ltree_ops 建立 GiST 索引。

## 升级与降级

已有 1.0 扩展时，使用升级语句代替 CREATE EXTENSION。降级前处理依赖新增函数和 Hash 索引类的对象；更换旧版动态库前，还需处理旧版无法识别的新路径查询语法。

```sql
ALTER EXTENSION ltree UPDATE TO '1.3';
-- 降级：
ALTER EXTENSION ltree UPDATE TO '1.0';
```

## 删除扩展

```sql
DROP EXTENSION ltree;
```
