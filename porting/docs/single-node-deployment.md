# CogLink 单节点 Docker Compose 部署手册

## 适用范围

第一阶段使用一个 Docker Compose 应用栈，包含 Caddy、PostgreSQL 和 `coglink-center`。目标场景是 50 个 Client、500 个 Edge，总计约 550 条 WebSocket 连接。

Center 集群、跨节点 WebSocket 派发、Redis、NATS 和节点租约暂不进入本阶段部署。

## 拓扑

```text
Client / Edge
      |
      | HTTPS / WSS
      v
Caddy container
      |
      | HTTP / WebSocket
      v
coglink-center container
      |
      v
PostgreSQL container
```

三个服务由同一个 `compose.yaml` 管理。Caddy 使用独立数据卷保存证书和运行配置，PostgreSQL 使用独立数据卷保存数据库，Center 使用独立数据卷保存运行时数据。

## 目录

```text
deploy/center/
├── compose.yaml
├── .env
├── caddy/Caddyfile
├── config/center.yaml
├── scripts/install.sh
├── scripts/uninstall.sh
├── scripts/upgrade.sh
├── scripts/upgrade-platform.sh
├── scripts/upgrade-postgres-major.sh
├── scripts/backup.sh
└── backups/
```

## 镜像版本

Compose 使用固定镜像标签，不使用 `latest`。

```text
CADDY_IMAGE=caddy:<version>-alpine
POSTGRES_IMAGE=postgres:<major>.<minor>-alpine
COGLINK_CENTER_IMAGE=<private-registry>/coglink-center:<center-version>
```

安装脚本会从官方发布源解析当前稳定的 Caddy 和 PostgreSQL 版本，并写入 `.env`。Center 发布工作流也要在生成发布包时执行同一个解析脚本，把解析结果写进发布清单和 `.env.example`。

## 配置文件

Center 使用外部 `config/center.yaml`。示例内容：

```yaml
version: 1

server:
  host: 0.0.0.0
  port: 8181
  public_url: https://center.example.com

database:
  url: postgres://coglink:password@postgres:5432/coglink
  min_connections: 4
  max_connections: 32
  acquire_timeout_ms: 3000

security:
  session_secret: replace-in-secret
```

Compose 通过 `DATABASE_URL` 覆盖数据库连接。实际部署的 `.env` 和 `center.yaml` 使用 0600 权限保存。

## 安装

```bash
cd deploy/center
./scripts/install.sh --domain center.example.com --version 1.0.0
```

安装脚本执行以下步骤：

```text
检查 Docker 和 Docker Compose
    ↓
创建 .env、config、backups 和 logs
    ↓
查询并固定 Caddy、PostgreSQL 最新稳定版本
    ↓
生成随机 PostgreSQL 密码和 session secret
    ↓
执行 docker compose config
    ↓
拉取 Caddy、PostgreSQL 和 Center 镜像
    ↓
启动 PostgreSQL
    ↓
执行 coglink-center db upgrade
    ↓
启动 Center
    ↓
等待 Center /readyz
    ↓
启动 Caddy
    ↓
安装平台镜像定时升级任务
```

安装脚本不会把 secret 打到日志中。第一次安装完成后，应保存 `.env`、`config/center.yaml` 和数据库备份目录。

## Compose 服务

```text
postgres
  PostgreSQL 数据库

center-migrate
  一次性 migration 容器，使用 Center 同版本镜像

center
  Center 服务容器

caddy
  TLS 和反向代理容器
```

`center-migrate` 使用：

```bash
coglink-center db upgrade --config /etc/coglink/center.yaml
```

Center 运行使用：

```bash
coglink-center run --config /etc/coglink/center.yaml
```

## Caddyfile

```caddyfile
{$COGLINK_DOMAIN} {
    encode gzip

    reverse_proxy center:8181 {
        health_uri /readyz
        health_interval 5s
        health_timeout 2s
        health_passes 2
        health_fails 3
        lb_try_duration 5s
        stream_close_delay 5m
    }
}
```

Center 提供：

```text
GET /healthz
GET /readyz
```

`/healthz` 只检查进程存活。`/readyz` 检查 PostgreSQL、migration 状态和 Center runtime。

## Center 升级

```bash
cd deploy/center
./scripts/upgrade.sh 1.0.1 --manifest release-manifest.json
```

Center 升级脚本执行：

```text
读取当前 Center 版本
    ↓
判断 compatible、breaking 或 major
    ↓
检查版本清单
    ↓
备份 PostgreSQL 和部署配置
    ↓
更新 COGLINK_CENTER_VERSION
    ↓
拉取 Center 镜像
    ↓
执行 Center migration
    ↓
启动 Center 和 Caddy
    ↓
等待 /readyz
```

版本关系遵循以下规则：

| 变化 | 版本示例 | Client 和 Edge 要求 |
|---|---|---|
| 兼容升级 | `1.0.0` → `1.0.1` | 可以单独升级 Center，Client 和 Edge 保持兼容窗口内版本 |
| 不兼容升级 | `1.0.0` → `1.1.0` | Center、Client、Edge 需要同一发布线，协调升级 |
| 大版本升级 | `1.0.0` → `2.0.0` | Center、Client、Edge 需要同一大版本发布线，协调升级 |

Center 升级脚本不会替代 Client 和 Edge 的远程升级。`breaking` 和 `major` 版本必须带 `--allow-breaking`，并提供包含三端版本的发布清单。

## Caddy 和 PostgreSQL 自动升级

安装脚本会安装定时任务：

```text
默认每天 03:17 执行
```

执行脚本：

```bash
./scripts/upgrade-platform.sh --scheduled
```

它会完成：

- 查询官方 Caddy 最新稳定版本
- 查询官方 PostgreSQL 最新稳定镜像标签
- 备份 PostgreSQL
- 升级 Caddy
- 升级同一 PostgreSQL 大版本内的镜像更新
- 重新启动服务并检查健康状态

### PostgreSQL 大版本升级

PostgreSQL 大版本升级使用独立数据卷和逻辑备份恢复流程：

```bash
./scripts/upgrade-platform.sh --allow-postgres-major
```

流程会创建：

```text
旧 PostgreSQL 数据卷
新 PostgreSQL 数据卷
pg_dump 备份
pg_dumpall globals 备份
```

旧数据卷保留，直到新版本恢复、Center migration 和 `/readyz` 全部通过。定时任务默认不会自动执行 PostgreSQL 大版本切换。需要自动执行时，在 `.env` 设置：

```text
COGLINK_AUTO_POSTGRES_MAJOR_UPGRADE=true
```

这个开关只应在已经验证过升级恢复流程的环境中打开。

## 卸载

保留数据库和配置：

```bash
./scripts/uninstall.sh
```

同时删除 Docker 数据卷：

```bash
./scripts/uninstall.sh --purge-data --yes
```

默认卸载只停止容器和删除定时任务，保留 PostgreSQL、Center 和 Caddy 数据卷。

## 备份

手工备份：

```bash
./scripts/backup.sh
```

备份目录包含：

```text
postgres.dump
postgres-globals.sql
deployment-config.tar.gz
SHA256SUMS
```

升级脚本在 Center、Caddy 或 PostgreSQL 更新前自动执行备份。

## 资源基线

| 资源 | 起始规格 |
|---|---:|
| CPU | 4 至 8 vCPU |
| 内存 | 8 至 16 GB |
| 磁盘 | NVMe |
| 文件描述符 | 65536 |
| PostgreSQL pool | 4 至 32 |
| WebSocket | 约 550 条 |

## 单节点压测

压测至少包含：

1. 50 个 Client 建立并保持连接。
2. 500 个 Edge 建立并保持连接。
3. 每个 Client 控制 2 至 3 个 Edge。
4. 所有连接持续发送心跳。
5. 同时执行 tcp_probe、http_request、exec 和 ssh_exec。
6. 运行知识库查询和同步。
7. 重启 Center 容器。
8. 重启 Caddy 容器。
9. 执行一次平台镜像升级演练。

通过条件：

- 550 条连接保持稳定
- PostgreSQL pool 没有长期等待
- Center 内存没有持续增长
- 任务结果和 task_event 数量一致
- Center、Caddy 重启后 Client 和 Edge 可以自动恢复
- 平台镜像升级失败时旧版本可以恢复
