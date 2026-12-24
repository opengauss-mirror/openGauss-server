# pgcrypto

## 概述

pgcrypto 提供摘要、消息认证、口令散列、随机数据及加解密函数，扩展版本为 1.3。

## 限制

- 无需手动配置 `shared_preload_libraries`。
- 函数在数据库服务端执行，明文和密钥会进入服务端内存；远程连接应使用加密连接。
- 可用算法受编译配置影响；未启用压缩支持时，加密选项应使用 `compress-algo=0`。
- armor 头部只接受 ASCII，名称和值数组必须一维、等长且不含 NULL 或换行。
- `gen_random_uuid()` 是内核函数，无需创建本扩展。
- 默认不支持删除本扩展。将 `support_extended_features` 设为 `on` 并重启实例后，若没有其他对象依赖本扩展，即可执行 `DROP EXTENSION`。

## 安装

编译环境要求请参见[搭建轻量版编译环境](https://docs.opengauss.org/zh/docs/latest-lite/compilation_guide/setting_up_the_build_environment.html)。以下命令需要已通过 configure/Make 完成编译的 openGauss 轻量版源码树。

使用该源码树中的 `contrib/pgcrypto`，在 openGauss 源码根目录下单独编译安装：

```bash
make -C contrib/pgcrypto all install
```

在目标数据库执行以下语句：

```sql
CREATE EXTENSION pgcrypto;
```

## 常用接口

| 接口 | 说明 |
|---|---|
| digest(data, type) | 计算摘要，返回 bytea；data 支持 text 或 bytea |
| hmac(data, key, type) | 使用密钥计算消息认证码，返回 bytea |
| gen_salt(type [, iter_count])、crypt(password, salt) | 生成口令盐并计算口令散列 |
| gen_random_bytes(count) | 生成随机字节，count 为 1～1024 |
| pgp_sym_encrypt(data, password [, options]) | 使用口令加密文本；二进制数据使用 pgp_sym_encrypt_bytea |
| pgp_sym_decrypt(data, password [, options]) | 解密文本；二进制数据使用 pgp_sym_decrypt_bytea |
| armor(data [, keys, values])、dearmor(data) | 二进制与 ASCII 装甲文本转换 |
| pgp_armor_headers(data) | 提取装甲文本的头部名称和值 |

摘要通常使用 sha256 或 sha512。口令校验将保存的散列作为 crypt 的第二个参数；每次 gen_salt 生成的新盐不同，不能直接比较两次新生成的散列。

## 使用示例

### 摘要、认证码与随机数据

```sql
SELECT encode(digest('hello', 'sha256'), 'hex');
SELECT encode(hmac('message', 'example-key', 'sha256'), 'hex');
SELECT encode(gen_random_bytes(16), 'hex');
```

### 口令存储与校验

```sql
CREATE TABLE crypto_accounts(login text, password_hash text)
WITH (storage_type=astore);
INSERT INTO crypto_accounts
VALUES ('alice', crypt('Example_Password_123!', gen_salt('bf', 8)));
SELECT login FROM crypto_accounts
WHERE login = 'alice'
  AND password_hash = crypt('Example_Password_123!', password_hash);
-- 返回 alice。
```

### 加密与解密

```sql
SELECT pgp_sym_decrypt(
    pgp_sym_encrypt('机密内容', 'example-password', 'compress-algo=0'),
    'example-password');
-- 返回机密内容。
SELECT encode(pgp_sym_decrypt_bytea(
    pgp_sym_encrypt_bytea(decode('000102ff', 'hex'),
                         'example-password', 'compress-algo=0'),
    'example-password'), 'hex');
-- 返回 000102ff。
```

示例口令仅用于演示，实际密钥由业务安全保存。

### 装甲文本与自定义头部

```sql
SELECT armor('hello'::bytea);
SELECT armor('hello'::bytea, ARRAY['Version', 'Comment'], ARRAY['openGauss', 'demo']);
SELECT * FROM pgp_armor_headers(
    armor('hello'::bytea, ARRAY['Version', 'Comment'], ARRAY['openGauss', 'demo']));
SELECT convert_from(dearmor(armor('hello'::bytea)), 'UTF8');
-- 最后一条返回 hello。
```

## 升级与降级

已有 1.0 扩展时，使用升级语句代替 CREATE EXTENSION。降级前处理依赖新增头部接口的对象。

```sql
ALTER EXTENSION pgcrypto UPDATE TO '1.3';
-- 降级：
ALTER EXTENSION pgcrypto UPDATE TO '1.0';
```

## 删除扩展

```sql
DROP EXTENSION pgcrypto;
```
