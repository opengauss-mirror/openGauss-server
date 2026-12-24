# pgcrypto

## Overview

pgcrypto provides hashing, message authentication, password hashing, random data, and encryption/decryption functions. The extension version is 1.3.

## Limitations

- No manual configuration of `shared_preload_libraries` is required.
- Functions execute on the database server, where plaintext and keys enter server memory. Use encrypted connections for remote access.
- Available algorithms depend on the build configuration. If compression support is disabled, use the encryption option `compress-algo=0`.
- armor headers accept ASCII only. The name and value arrays must be one-dimensional, have equal lengths, and contain neither NULL nor line breaks.
- `gen_random_uuid()` is a built-in kernel function and does not require this extension.
- Dropping this extension is disabled by default. After you set `support_extended_features` to `on` and restart the instance, you can run `DROP EXTENSION` if no other objects depend on this extension.

## Installation

For build prerequisites, see [Setting up the Build Environment for openGauss Lite](https://docs.opengauss.org/en/docs/latest-lite/compilation_guide/setting_up_the_build_environment.html). The following commands require an openGauss Lite source tree built with configure/Make.

Use `contrib/pgcrypto` in that source tree. From the openGauss source root, build and install the extension separately:

```bash
make -C contrib/pgcrypto all install
```

Run the following statements in the target database:

```sql
CREATE EXTENSION pgcrypto;
```

## Common Interfaces

| Interface | Description |
|---|---|
| digest(data, type) | Computes a hash and returns bytea; data accepts text or bytea |
| hmac(data, key, type) | Computes a keyed message authentication code and returns bytea |
| gen_salt(type [, iter_count]), crypt(password, salt) | Generates a password salt and computes a password hash |
| gen_random_bytes(count) | Generates random bytes; count ranges from 1 to 1024 |
| pgp_sym_encrypt(data, password [, options]) | Encrypts text using a password; use pgp_sym_encrypt_bytea for binary data |
| pgp_sym_decrypt(data, password [, options]) | Decrypts text; use pgp_sym_decrypt_bytea for binary data |
| armor(data [, keys, values]), dearmor(data) | Converts between binary data and ASCII-armored text |
| pgp_armor_headers(data) | Extracts header names and values from armored text |

Use sha256 or sha512 for hashes in typical applications. For password verification, pass the stored hash as the second argument to crypt. Each gen_salt call produces a new salt, so two newly generated hashes cannot be compared directly.

## Examples

### Hashes, Authentication Codes, and Random Data

```sql
SELECT encode(digest('hello', 'sha256'), 'hex');
SELECT encode(hmac('message', 'example-key', 'sha256'), 'hex');
SELECT encode(gen_random_bytes(16), 'hex');
```

### Password Storage and Verification

```sql
CREATE TABLE crypto_accounts(login text, password_hash text)
WITH (storage_type=astore);
INSERT INTO crypto_accounts
VALUES ('alice', crypt('Example_Password_123!', gen_salt('bf', 8)));
SELECT login FROM crypto_accounts
WHERE login = 'alice'
  AND password_hash = crypt('Example_Password_123!', password_hash);
-- Returns alice.
```

### Encryption and Decryption

```sql
SELECT pgp_sym_decrypt(
    pgp_sym_encrypt('机密内容', 'example-password', 'compress-algo=0'),
    'example-password');
-- Returns the original plaintext.
SELECT encode(pgp_sym_decrypt_bytea(
    pgp_sym_encrypt_bytea(decode('000102ff', 'hex'),
                         'example-password', 'compress-algo=0'),
    'example-password'), 'hex');
-- Returns 000102ff.
```

The example password is for demonstration only. Applications must store actual keys securely.

### Armored Text and Custom Headers

```sql
SELECT armor('hello'::bytea);
SELECT armor('hello'::bytea, ARRAY['Version', 'Comment'], ARRAY['openGauss', 'demo']);
SELECT * FROM pgp_armor_headers(
    armor('hello'::bytea, ARRAY['Version', 'Comment'], ARRAY['openGauss', 'demo']));
SELECT convert_from(dearmor(armor('hello'::bytea)), 'UTF8');
-- The last statement returns hello.
```

## Upgrade and Downgrade

If version 1.0 is already installed, use ALTER EXTENSION instead of CREATE EXTENSION. Before downgrading, handle objects that depend on the new header interfaces.

```sql
ALTER EXTENSION pgcrypto UPDATE TO '1.3';
-- Downgrade:
ALTER EXTENSION pgcrypto UPDATE TO '1.0';
```

## Removing the Extension

```sql
DROP EXTENSION pgcrypto;
```
