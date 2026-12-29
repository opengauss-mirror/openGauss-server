# 使用 Supabase Studio 管理数据分支

## 特性简介

Supabase Studio 为 Kubernetes 上的 openGauss 数据分支提供可视化管理。开发人员可以从 `main` 创建独立分支，在 SQL Editor 中验证变更，再按需比较和合并。Studio 还提供 MCP 接口，供客户端调用分支工具。

本指南适用于包含 openGauss 分支控制面和 MCP 接口的 Supabase 源码版本。请按发布说明获取配套的计算和存储镜像。下文以 ARM64 Linux 和 Kubernetes 1.32 或更高版本为例。

**图 1** Supabase Studio 与 openGauss 数据分支

![Supabase Studio 与 openGauss 数据分支架构](figures/supabase-mcp-architecture.png)

## 环境准备

- Kubernetes 集群已安装 Flannel 和 CoreDNS，工作节点处于 `Ready` 状态。Studio 宿主机能够访问 Kubernetes API、CoreDNS 和 Operator API。
- 部署机已安装 `kubectl`、Helm 3、Node.js 22、pnpm 10.24.0、Rust stable 和 Cargo，以及 C/C++ 编译器、`protoc`、`pkg-config`、Python 3、PyYAML 和 OpenSSL。前端工具版本以 Supabase 源码的 `.nvmrc` 和 `package.json` 为准。
- 准备与目标节点架构匹配的 openGauss 数据分支计算和存储镜像。把镜像导入目标节点的 containerd，确认镜像名和标签与部署配置一致。
- 部署账号具备创建分支命名空间内资源、本地 PV、RBAC 和计算池调度 webhook 的权限。

## 安装计算资源池

计算资源池由 openFuyao ServerlessDB Operator 管理。先安装 Operator，再通过 Studio 启动脚本创建计算池。集群已有就绪的 Operator 时，可以从状态检查开始。

### 安装 Operator

```bash
helm pull oci://cr.openfuyao.cn/charts/serverlessdb-operator \
  --version 0.0.0-latest

helm install serverlessdb-operator ./serverlessdb-operator-0.0.0-latest.tgz \
  --namespace serverlessdb --create-namespace \
  --set namespace=serverlessdb
```

`--namespace` 指定 Helm 发布所在的命名空间，`--set namespace=serverlessdb` 指定该版本 Chart 创建 Operator 工作负载的命名空间。

```bash
kubectl -n serverlessdb rollout status deployment/serverlessdb-operator --timeout=180s
kubectl get crd dbresourcepools.serverlessdb.openfuyao.cn dbinstances.serverlessdb.openfuyao.cn
kubectl -n serverlessdb get svc,pods -o wide
```

记下 Studio 宿主机可以访问的 Operator API 地址。使用 Service 时填实际地址和端口。若集群没有为 Operator 提供 Service，可以使用可达的就绪 Pod 地址 `http://<operator-pod-ip>:8080`，并在 Pod IP 变化后更新配置。

### 配置计算池

从发布说明获取对应的 Supabase 源码，在仓库根目录执行以下命令。

```bash
cd apps/studio
cp .env.example .env.local
cp studio-k8s.example.sh .studio-k8s.local.sh
chmod 600 .env.local .studio-k8s.local.sh
```

在 `.env.local` 中设置用于访问 Studio 自托管元数据接口的地址。若调整 Studio 监听端口，同时修改这里的端口。

```dotenv
STUDIO_PG_META_URL=http://127.0.0.1:8082/api/self-hosted
```

编辑 `.studio-k8s.local.sh`，将示例值替换为实际配置。

```bash
K8S_HOME="$HOME/opengauss-branch-stack"
K8S_CONTEXT="<kube-context>"
K8S_NAMESPACE="branch"
K8S_EXISTING_NAMESPACE=0
K8S_STACK_PREFIX="neon"
K8S_NODE_NAME="<worker-node>"
K8S_COMPUTE_CIDR="<compute-and-proxy-pod-cidr>"
K8S_STORAGE_IMAGE="<storage-image>:<tag>"
K8S_COMPUTE_IMAGE="<compute-image>:<tag>"
K8S_OPERATOR_URL="http://<operator-api-host>:8080"
K8S_CONTROL_PLANE_ADDRESS="<studio-host-ip>:18081"
K8S_POOL_SIZE=5
K8S_PROXY_DOMAIN="branches.example.com"
K8S_TLS_CERT="$HOME/branch-tls/proxy.crt"
K8S_TLS_KEY="$HOME/branch-tls/proxy.key"
K8S_PROXY_CA="$HOME/branch-tls/ca.crt"
```

| 配置 | 填写说明 |
| --- | --- |
| `K8S_NAMESPACE`、`K8S_EXISTING_NAMESPACE` | 选择分支命名空间。复用已有分支命名空间时设为 `1`，首次创建时设为 `0`。已有计算池时沿用 Operator 当前管理的分支命名空间。 |
| `K8S_NODE_NAME`、`K8S_POOL_SIZE` | 选择已导入镜像且可提供本地盘的节点，填写计算池大小。例中预备 5 个计算实例。 |
| `K8S_COMPUTE_CIDR` | 填写覆盖分支计算 Pod 和 Proxy Pod 的网段，用于数据库访问控制。 |
| `K8S_OPERATOR_URL`、`K8S_CONTROL_PLANE_ADDRESS` | 分别填写 Studio 宿主机可达的 Operator API 地址和集群 Pod 可达的宿主机 IPv4 地址与控制面端口。 |
| `K8S_PROXY_DOMAIN`、TLS 配置 | 使用实际的分支连接域名。证书 SAN 应覆盖分支域名，例如 `*.branches.example.com`。为外部数据库客户端配置域名解析，使分支域名指向客户端可达的 Proxy 入口。使用自签 CA 时填写 `K8S_PROXY_CA` 并让数据库客户端信任同一 CA。 |

## 准备 Proxy TLS 证书

已有证书时，配置对应的证书和私钥，并确认其 SAN 覆盖分支连接域名。例如，`K8S_PROXY_DOMAIN=branches.example.com` 时，证书 SAN 应包含 `*.branches.example.com`。

测试环境可以在 Studio 宿主机上用 OpenSSL 生成临时 CA 和 Proxy 证书。把下面的 `proxy_domain` 改为与 `K8S_PROXY_DOMAIN` 一致的值。示例在新目录 `$HOME/branch-tls` 中创建证书。若该目录已存在，使用其他目录并同步调整配置中的路径。

```bash
(
  set -e
  umask 077
  tls_dir="$HOME/branch-tls"
  proxy_domain="branches.example.com"
  mkdir -m 700 "$tls_dir"

  openssl req -x509 -newkey rsa:2048 -nodes -sha256 -days 90 \
    -subj '/CN=openGauss Branch Proxy Test CA' \
    -config <(printf '%s\n' '[req]' 'distinguished_name=req_dn' '[req_dn]') \
    -addext 'basicConstraints=critical,CA:TRUE' \
    -addext 'keyUsage=critical,keyCertSign,cRLSign' \
    -keyout "$tls_dir/ca.key" -out "$tls_dir/ca.crt"

  openssl req -new -newkey rsa:2048 -nodes -sha256 \
    -subj "/CN=*.$proxy_domain" \
    -keyout "$tls_dir/proxy.key" -out "$tls_dir/proxy.csr"

  openssl x509 -req -sha256 -days 30 -in "$tls_dir/proxy.csr" \
    -CA "$tls_dir/ca.crt" -CAkey "$tls_dir/ca.key" -CAcreateserial \
    -extfile <(printf '%s\n' \
      'basicConstraints=critical,CA:FALSE' \
      'keyUsage=critical,digitalSignature,keyEncipherment' \
      'extendedKeyUsage=serverAuth' \
      "subjectAltName=DNS:*.$proxy_domain") \
    -out "$tls_dir/proxy.crt"
)
```

在启动 Studio 前，验证 Proxy 证书的签发链和主机名。将示例中的域名后缀换成实际值。

```bash
openssl verify -CAfile "$HOME/branch-tls/ca.crt" \
  -purpose sslserver -verify_hostname "ep-example.branches.example.com" \
  "$HOME/branch-tls/proxy.crt"
```

返回 `OK` 后，在 `.studio-k8s.local.sh` 中将 `K8S_TLS_CERT`、`K8S_TLS_KEY` 和 `K8S_PROXY_CA` 分别指向生成的 `proxy.crt`、`proxy.key` 和 `ca.crt`。使用自签 CA 的外部数据库客户端也需要信任 `ca.crt`。客户端要直连 Proxy 时，还需将分支域名解析到可达的 Proxy 入口。

## 编译并启动 Studio

在 `apps/studio` 执行以下命令。

```bash
./studioctl.sh build
./studioctl.sh admin-password
./studioctl.sh start
./studioctl.sh status
kubectl -n branch get dbresourcepool,dbinstance,pvc,pods
```

`build` 构建 Studio 和 Supabase 分支控制面。首次执行 `start` 时，脚本部署存储和代理组件、主计算节点及计算资源池，登记 `main` 后启动 Studio。使用上述前缀时，计算资源池名为 `neon-opgs-pool`，对应的本地 PV 目录为 `$K8S_HOME/data/compute-pool`。看到计算池有可用实例，且存在 `WarmReady` 状态的 `DBInstance`，即可创建子分支。创建后可通过同一条 `kubectl` 命令观察计算实例分配状态。

Studio 默认可通过宿主机本地地址 `http://127.0.0.1:8082/project/default` 访问。从其他机器访问时，可在客户端建立 SSH 隧道，再打开同一地址。将示例中的 SSH 用户和主机名换成实际值。

```bash
ssh -N -L 8082:127.0.0.1:8082 user@studio-host.example.com
```

## 在 Studio 中使用分支

### 创建分支并验证数据隔离

1. 打开 Studio，在顶部的分支下拉菜单中登录分支管理员，选中 `main`。
2. 在 **SQL Editor** 中创建演示表并写入一行数据。

   ```sql
   CREATE TABLE branch_quickstart (id int PRIMARY KEY, note text);
   INSERT INTO branch_quickstart VALUES (1, 'created on main');
   ```

3. 在分支菜单中选择 **Create branch**，父分支选 `main`，名称填写 `dev`。等待分支就绪，然后切换到 `dev`。
4. 在 `dev` 的 **SQL Editor** 中执行以下语句。第一次查询应返回从 `main` 继承的记录，第二次查询应返回两行。

   ```sql
   SELECT * FROM branch_quickstart ORDER BY id;
   INSERT INTO branch_quickstart VALUES (2, 'created on dev');
   SELECT * FROM branch_quickstart ORDER BY id;
   ```

5. 切回 `main` 执行同一条查询，确认只返回 `id = 1`。需要用数据库客户端访问 `dev` 时，从 Studio 的连接面板获取当前分支的主机、端口和数据库信息。分支主机通常形如 `ep-<endpoint-id>.branches.example.com`。

### 恢复、比较和删除分支

| 操作 | 用法 |
| --- | --- |
| 时间点恢复 | 打开 **Restore from history**，选择源分支和可恢复范围内的时间点，填写新分支名。切换到恢复分支核对数据。 |
| 比较与合并 | 打开 **Branch Diff & Merge**。按界面要求为相关分支启用 Oggit，选择源分支和目标分支，先查看 Diff，再确认是否合并。 |
| 删除分支 | 在分支管理界面选择对应的测试分支并执行 **Delete branch**。Kubernetes 控制面释放该分支的计算资源，存储 timeline 按控制面的保留策略处理。 |

## 在 Cursor 中使用 Supabase MCP

### 配置 Studio 的 MCP 凭据

在 Studio 宿主机生成 MCP 专用 token。使用已经配置好的部署目录作为 `K8S_HOME`。

```bash
K8S_HOME="$HOME/opengauss-branch-stack"
install -d -m 700 "$K8S_HOME"
(umask 077; openssl rand -hex 32 > "$K8S_HOME/opengauss-mcp.token")
chmod 600 "$K8S_HOME/opengauss-mcp.token"
```

在 `apps/studio/.env.local` 中设置 `STUDIO_OPENGAUSS_MCP_TOKEN_FILE`，填写 token 文件的实际绝对路径，然后运行 `./studioctl.sh restart`。首次部署时可在执行 `start` 前完成设置。该文件供 Studio 校验 MCP 请求。

### 添加 Cursor 配置

将下面的条目加入 Cursor 的 `mcp.json`。示例通过本机或前面的 SSH 隧道访问 Studio。将 `<mcp-token>` 替换为文件中的 token。

```json
{
  "mcpServers": {
    "supabase_opengauss_branching": {
      "url": "http://127.0.0.1:8082/api/mcp/opengauss",
      "headers": {
        "Authorization": "Bearer <mcp-token>"
      }
    }
  }
}
```

在 Cursor 的 MCP 列表中确认连接已启用并加载 13 个 `og_*` 工具。使用 Cursor Agent 依次输入以下提示词。

| 提示词 | 预期结果 |
| --- | --- |
| 使用 `supabase_opengauss_branching` 列出当前数据分支。 | 调用 `og_list_branches`，返回 `main` 和已创建的分支。 |
| 从 `main` 创建 `dev_mcp`，等待分支就绪。 | 调用 `og_create_branch`，返回 `dev_mcp` 的创建结果。 |
| 只在 `dev_mcp` 分支执行 `SELECT 1 AS result;`。 | 调用 `og_execute_sql`，返回 `result = 1`。 |
| 删除本次创建的 `dev_mcp` 分支。 | 调用 `og_delete_branch`，释放该测试分支的计算资源。 |

也可通过 MCP 查看分支关系、执行时间点恢复、比较分支，或发起合并并处理冲突。需要直接通过 Cursor 管理 Docker 版本的数据分支时，参见 [Docker 数据分支 MCP](./data_branch_docker_mcp.md)。
