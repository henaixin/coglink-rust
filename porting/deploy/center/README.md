# CogLink Center Docker Compose 交付目录

这个目录是 Center 单节点 Docker Compose 交付包。默认环境使用 `site`，配置通过上层发布包或部署系统生成。

## 服务

- `postgres` 使用固定版本的官方 PostgreSQL Alpine 镜像
- `center` 使用指定 Center 版本镜像
- `caddy` 使用固定版本的官方 Caddy Alpine 镜像
- `center-migrate` 使用 Center 同版本镜像执行数据库 migration

## 脚本

```text
scripts/install.sh
scripts/uninstall.sh
scripts/upgrade.sh
scripts/upgrade-platform.sh
scripts/upgrade-postgres-major.sh
scripts/backup.sh
scripts/resolve-platform-images.py
```

## 安装

```bash
./scripts/install.sh --domain center.example.com --version 1.0.0
```

安装时会解析 Caddy 和 PostgreSQL 的当前稳定版本号，写入 `.env`，执行 migration，启动 Compose 服务，并安装平台镜像定时升级任务。

## Center 升级

```bash
./scripts/upgrade.sh 1.0.1 --manifest release-manifest.json
```

Center 版本变化按照三段式规则处理：

- 第一段变化代表大版本
- 第二段变化代表不兼容版本
- 第三段变化代表兼容版本

第一段和第二段变化需要 Center、Client、Edge 使用同一发布线。第三段可以在兼容窗口内单独升级。

## 平台镜像升级

```bash
./scripts/upgrade-platform.sh --scheduled
```

定时任务自动检查 Caddy 和 PostgreSQL 镜像。Caddy 和同一 PostgreSQL 大版本内的更新可以自动升级。PostgreSQL 大版本变更使用独立数据卷和备份恢复流程。

```bash
./scripts/upgrade-platform.sh --allow-postgres-major
```

## 卸载

```bash
./scripts/uninstall.sh
```

这个命令保留数据卷。删除 PostgreSQL、Center 和 Caddy 数据卷需要显式执行：

```bash
./scripts/uninstall.sh --purge-data --yes
```
