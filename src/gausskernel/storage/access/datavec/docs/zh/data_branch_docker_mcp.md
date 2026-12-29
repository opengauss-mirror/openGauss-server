# 使用 MCP + Docker版openGauss数据分支

## 特性简介

openGauss 数据分支 MCP 为 Docker 部署提供分支管理和 SQL 工具。可以从主分支创建独立的开发分支，在指定分支执行 SQL、查看分支差异，或从历史时间点创建恢复分支。MCP Server 通过 Docker 分支控制面管理分支，并连接目标分支的计算端口执行 SQL。

本指南适用于包含分支工具的 `mcp-opengauss` 源码版本，以及与其配套的 openGauss Docker 数据分支部署。

## 环境准备

- Docker 宿主机已安装 Docker、Docker Compose v2 和 Python 3.11 或更高版本。MCP 运行账号可以访问 Docker 和部署目录。
- 准备已运行的数据分支部署，或准备与宿主机架构匹配的计算和存储镜像。新建体验环境还需要 `curl`，并可访问 GitCode。
- 安装 Cursor。Cursor 与 Docker 宿主机分开时，准备可非交互登录的 SSH 配置。

## 快速搭建

### 获取源码并安装依赖

从 [mcp-opengauss 仓库](https://gitcode.com/opengauss/mcp-opengauss) 获取包含 `src/openGauss_mcp_server/branching/` 和 `tests/branching/` 的版本。进入源码根目录，使用 Python 3.11 或更高版本安装依赖。下文以 Python 3.11 为例。如果使用更高版本，请在安装和 Cursor 配置中使用同一个 Python 命令。

```bash
python3.11 -m pip install 'mcp[cli]>=1,<2' 'psycopg2>=2.9,<3'
```

### 新建体验环境

将 `<tag>` 替换为实际的镜像标签。准备好匹配的 `og_compute:<tag>` 和 `og_storage:<tag>` 后，在 MCP 仓库根目录执行以下命令。目标目录应为尚未创建的绝对路径。

```bash
IMAGE_TAG='<tag>'
DEPLOY_DIR="$HOME/branching-mcp-demo"
docker image inspect "og_compute:$IMAGE_TAG" "og_storage:$IMAGE_TAG" >/dev/null

BRANCH_TEST_COMPUTE_IMAGE="og_compute:$IMAGE_TAG" \
BRANCH_TEST_STORAGE_IMAGE="og_storage:$IMAGE_TAG" \
bash tests/branching/prepare_docker.sh "$DEPLOY_DIR"
```

脚本通过 `curl` 从 openGauss/neon 的 `neon_release_9129` 下载部署文件，使用指定的本地镜像启动控制面和存储，并创建启用 Oggit 的 `main`。看到 `Deployment ready` 后，使用生成的 `$DEPLOY_DIR/mcp.env` 配置 agent。


### 接入已有 Docker 部署

在部署目录创建 `mcp.env`，把示例值替换为现有部署的参数。如果控制面启用了认证，再设置其管理 token。

```bash
OPENGAUSS_DOCKER_LOCAL="<deploy-dir>/docker-compose/bin/docker_local"
DOCKER_CONTROL_PLANE_URL="http://127.0.0.1:<control-plane-port>"
OPENGAUSS_USER="<database-user>"
OPENGAUSS_PASSWORD="<database-password>"
OPENGAUSS_DBNAME="postgres"
# DOCKER_CONTROL_PLANE_TOKEN="<control-plane-token>"
```

`<deploy-dir>` 使用 Docker 宿主机上的绝对路径，数据库账号需要能连接目标分支。将 `mcp.env` 的权限设为 `0600`。Cursor 配置引用这个文件的路径。

## 在 Cursor 中配置 MCP

![Cursor 通过 stdio 连接 MCP Server，MCP Server 调用 Docker 控制面并连接目标分支计算实例](figures/data-branch-docker-mcp.png)

Cursor 读取 `mcp.env` 并使用已安装依赖的 Python 启动 MCP Server，通过标准输入输出通信。将下面的配置加入 Cursor 的 `mcp.json`。`<mcp-source-dir>` 和 `<deploy-dir>` 均填写 Docker 宿主机上的实际绝对路径。

### Cursor 与 Docker 同机

```json
{
  "mcpServers": {
    "opengauss_docker_branching": {
      "command": "bash",
      "args": [
        "-ec",
        "set -a; source \"$1\"; set +a; export PYTHONPATH=\"$2/src${PYTHONPATH:+:$PYTHONPATH}\"; exec python3.11 -m openGauss_mcp_server.branching",
        "mcp",
        "<deploy-dir>/mcp.env",
        "<mcp-source-dir>"
      ]
    }
  }
}
```

### Cursor 通过 SSH 连接 Docker 宿主机

将 `<docker-ssh-host>` 替换为 SSH 配置中的主机别名或 `用户@主机`。

```json
{
  "mcpServers": {
    "opengauss_docker_branching": {
      "command": "ssh",
      "args": [
        "-T",
        "-o",
        "BatchMode=yes",
        "<docker-ssh-host>",
        "bash -ec 'set -a; source \"$1\"; set +a; export PYTHONPATH=\"$2/src${PYTHONPATH:+:$PYTHONPATH}\"; exec python3.11 -m openGauss_mcp_server.branching' mcp '<deploy-dir>/mcp.env' '<mcp-source-dir>'"
      ]
    }
  }
}
```

保存配置后，在 Cursor 的 MCP 列表中确认 `opengauss_docker_branching` 已启用并加载 13 个工具。

## MCP 工具

| 工具 | 用途 |
| --- | --- |
| `og_list_branches` | 查看分支及计算状态。 |
| `og_get_branch_relations` | 查看分支的父子关系和祖先、后代。 |
| `og_create_branch` | 从父分支创建并启动开发分支。 |
| `og_delete_branch` | 删除分支的 timeline 并清理计算资源。 |
| `og_execute_sql` | 在指定分支执行 SQL。 |
| `og_pitr_branch` | 从指定时间点创建可写的恢复分支。 |
| `og_diff_branches` | 查看已启用 Oggit 的分支之间的增量差异。 |
| `og_merge_branches` | 把源分支的增量变更合入目标分支。 |
| `og_get_merge_status` | 查看指定合并会话的状态。 |
| `og_list_merge_conflicts` | 查看指定合并会话的冲突。 |
| `og_resolve_merge_conflict` | 为指定冲突登记处理方式。 |
| `og_continue_merge` | 应用已登记的冲突处理方式并继续合并。 |
| `og_abort_merge` | 中止合并会话。 |

## Cursor 使用示例

打开 Cursor Agent，依次输入以下提示词。

| 提示词 | 预期结果 |
| --- | --- |
| 使用 `opengauss_docker_branching` 列出当前数据分支。 | `og_list_branches` 返回 `main` 的名称和计算状态。 |
| 从 `main` 创建 `demo_branch`，等待就绪。 | `og_create_branch` 返回 `status=ready`。 |
| 只在 `demo_branch` 上执行 `SELECT 1 AS result;`。 | `og_execute_sql` 返回分支名 `demo_branch`，并查询到 `result = 1`。 |
| 查看 `demo_branch` 的父分支。 | `og_get_branch_relations` 返回它与 `main` 的父子关系。 |
| 删除本次创建的 `demo_branch`。 | `og_delete_branch` 返回 `status=deleted`。如果清理失败且返回 `cleanup_id`，重试时传入原分支名和该 ID。 |


下图展示了在测试环境中使用 Cursor 列出分支，在 `main` 上创建 `test` 表并插入两条记录的过程。


![在 Cursor 中列出 Docker 数据分支、建表并插入两条记录](figures/data-branch-docker-mcp-cursor.png)



想通过网页管理 Kubernetes 上的数据分支，参见 [使用 Supabase Studio 管理数据分支](./data_branch_supabase.md)。
