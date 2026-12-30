# CogLink Rust 重写 Agent 执行分工

## 1. 执行方式

每个 Agent 领取一个任务卡，先阅读：

- `docs/rust-migration-technical-book.md`
- `docs/rust-project-spec.md`
- `configs/site.yaml.example`

每个任务必须提交以下内容：

- 代码或文档变更
- 单元测试或契约测试
- 本地验证命令和结果
- 未完成项和风险
- 对其他任务的接口依赖

任务之间共享同一个 Workspace。修改共享协议、配置或数据库 migration 前，需要先在对应任务的说明中登记字段变更。

## 2. 任务依赖图

```text
A0 基础 Workspace
  ├── A1 协议和配置
  ├── A2 PostgreSQL Center
  ├── A3 知识库和同步
  ├── A4 Plink 和 Actions
  ├── A5 Runner 和 Edge
  ├── A6 GPUI
  ├── A7 Client MCP
  ├── A8 GitHub Actions 和发布
  ├── A9 单节点压测和运行手册
  └── A10 Docker Compose 交付和升级
```

A0 完成后，A1、A2、A4、A6、A8 可以并行。A3 依赖 A1 和 A2 的协议定义。A5 依赖 A1 和 A4。A7 依赖 A1、A3 和 A5 的 Action 接口。A9 依赖 A2、A5、A7 和 A8。A10 依赖 A2、A8 和 A9。

## 3. 任务卡

### A0 基础 Workspace

负责：Workspace、Cargo profiles、公共 lint、基础 CI。

输入：迁移技术书第 3 节。

输出：

- 根 `Cargo.toml`
- 三个 apps crate
- 共享 crates 空目录和最小 lib
- `cargo fmt`、`cargo clippy`、`cargo test` 基础命令

验收：

```bash
cargo metadata --no-deps
cargo check --workspace
cargo test --workspace
```

### A1 协议和配置

负责：`coglink-protocol` 和 `coglink-config`。

输出：

- 17 个 MCP 工具定义
- 46 个错误码
- WebSocket 消息模型
- Center、Client、Edge 配置模型
- `CONFIG` 合并规则
- `site` 默认环境测试

重点：

- 配置字段使用严格校验
- secret 字段禁止普通日志输出
- `EDGE_ENROLL` 和 `CA_CRT` 的渲染规则集中在一个模块

验收：

- Python fixture 可以被 Rust 反序列化
- 生成的 YAML 可以被 Rust 重新校验
- 缺少必须字段时返回字段级错误

### A2 PostgreSQL Center

负责：`coglink-storage-pg`、Center migrations、Repository 和 outbox。

输出：

- `admin`、`forward`、`knowledge` Schema
- PostgreSQL migration
- PgPool 初始化
- task、task_event、outbox 事务
- SQLite 到 PostgreSQL 导入工具

重点：

- 终态更新使用行锁或原子状态条件
- 事件必须在同一事务中写入
- outbox 支持重试和恢复

验收：

- 空 PostgreSQL 数据库可以初始化
- 任务结果事务回滚测试通过
- Center 重启后能恢复未发送 outbox

### A3 知识库和同步

负责：`coglink-kb-tokenizer`、`coglink-kb-center`、`coglink-kb-local`。

输出：

- 中文 tokenizer
- Center chunks、Embedding、change_log
- Client SQLite schema
- FTS5 索引
- sqlite-vec 集成
- full snapshot 和 delta sync
- query embedding API
- 混合排序

重点：

- 本地文档进入 FTS5
- 中心文档进入 FTS5 和 sqlite-vec
- `last_revision` 和所有索引更新在一个事务中提交
- tokenizer、模型、维度和 sqlite-vec 版本都写入元数据

验收：

- 中文短词和长词检索结果与旧实现一致
- 结构化条件可以过滤结果
- vector 版本变化会触发重建
- Center 断开时 FTS5 仍能返回结果

### A4 Plink 和 Actions

负责：`coglink-plink` 和 Windows action 适配。

输出：

- Windows `plink.exe` 内嵌
- 版本和 SHA-256 校验
- 缓存目录释放
- serial action
- capabilities 输出

重点：

- Linux 和 macOS 构建不带 Plink
- action 名称保留 `serial_exec`
- Windows 使用 `-batch -serial -sercfg`
- 包含 PuTTY 许可证文件

验收：

- Windows 可以打开虚拟 COM 端口或测试串口
- Plink 替换后运行时校验失败
- 非 Windows 目标不会链接 Plink 文件

### A5 Runner 和 Edge

负责：`coglink-runner`、Edge WebSocket 和设备身份。

输出：

- 快慢车道
- 有界队列和 E_BUSY
- 进度和心跳
- 取消和超时
- Edge register、reconnect
- device.json 兼容

重点：

- 慢车道拥塞不能阻塞快速探活
- 队列满时立即返回
- 终态和迟到结果保持当前语义
- device.json 原子写和权限保持兼容

验收：

- 快车道和慢车道隔离测试通过
- 断线重连测试通过
- 旧 Python Center 可以接受 Rust Edge 注册

### A6 GPUI

负责：`coglink-ui-gpui` 和 Edge GUI。

输出：

- 首次登记页面
- 连接状态页面
- 设备信息页面
- 任务日志页面
- UI 与 Tokio controller 的 channel

重点：

- UI 线程不执行网络和进程操作
- GPUI revision 固定
- 关闭窗口可以停止后台任务

验收：

- Linux、Windows、macOS 目标至少完成启动和退出 smoke test
- 连接状态变化可以反映到 UI
- 登记错误可以显示字段级信息

### A7 Client MCP

负责：`coglink-client`、MCP stdio、Session Runtime、local actions 和远程任务。

输出：

- 17 个 MCP 工具
- Client WebSocket
- 本地和远程执行路径
- Task waiter
- 混合 `kb_search`
- Client 配置加载

重点：

- 远程任务保持原任务状态语义
- 本地 action 复用 `coglink-actions`
- local 文档和 center 文档同时返回
- query embedding 失败时保留 FTS5 结果

验收：

- MCP host 可以发现 17 个工具
- Rust Client 可以调用 Python Center
- Rust Client 可以调用 Rust Center
- `kb_search` 返回分数和来源

### A8 GitHub Actions 和发布

负责：`.github/workflows/`、`coglink-pack`、发布 manifest。

输出：

- 默认 `site` environment
- site matrix
- platform matrix
- Center、Client、Edge 发布包
- `manifest.json`
- SHA-256SUMS

重点：

- `site` 是默认环境
- `site-a`、`site-b`、`site-c` 无需代码变更
- Edge 按站点编译配置
- Center 和 Client 二进制可以复用并附加配置
- secret 不出现在日志

验收：

- 选择 `site` 可以完整发布
- 复制同一 Environment 配置创建 `site-b` 后可以发布
- 9 个目标组合全部生成或明确报告不支持原因
- 包校验失败时 workflow 失败

## 4. Agent 提交规范

提交标题建议使用：

```text
feat(protocol): add sync manifest models
feat(storage-pg): add forward task repository
feat(kb-local): add sqlite-vec index
feat(plink): embed windows plink
feat(edge-ui): add gpui onboarding
ci(release): add site environment matrix
```

每次提交说明至少包含：

```text
Scope
Changed files
Compatibility impact
Tests
Known limitations
Next dependency
```

## 5. Definition of Done

任务只有满足以下条件才算完成：

- 代码经过 `cargo fmt --check`
- 代码经过 `cargo clippy --workspace --all-targets -- -D warnings`
- 相关测试通过
- 关键错误路径有测试
- 不破坏当前协议 fixture
- 不把 secret、token 或数据库密码写入日志
- 文档说明了配置、运行和回滚方式
- 交付 manifest 和校验方式已更新

### A9 单节点压测和运行手册

负责：单 Center 部署、Caddy 反向代理、PostgreSQL 连接池、长连接压测和运行手册。

输出：

- `center.yaml` 单节点生产模板
- Caddyfile 示例
- `/healthz`、`/readyz` 和 drain 验证
- 50 Client、500 Edge 的连接压测工具
- 任务并发和输出限制
- Center 重启、Caddy 重启和 PostgreSQL 重连测试
- 单节点部署和回滚说明

重点：

- 当前版本不引入集群节点表和消息总线
- WebSocket 连接数量和 PostgreSQL 连接池数量分开控制
- 测试动作进程数、输出大小和慢车道队列
- 记录 CPU、内存、连接数、任务延迟和数据库池等待

验收：

- 550 条 WebSocket 连接可以稳定保持
- 每个 Client 控制 2 至 3 个 Edge 的场景通过
- Center 重启后 Client 和 Edge 可以重连
- 压测期间没有持续内存增长或 PostgreSQL pool 耗尽

### A10 Docker Compose 交付和升级

负责：Center Compose、Caddy、PostgreSQL、安装脚本、卸载脚本、Center 升级脚本和平台镜像升级脚本。

输出：

- `deploy/center/compose.yaml`
- `deploy/center/scripts/install.sh`
- `deploy/center/scripts/uninstall.sh`
- `deploy/center/scripts/upgrade.sh`
- `deploy/center/scripts/upgrade-platform.sh`
- `deploy/center/scripts/upgrade-postgres-major.sh`
- `deploy/center/scripts/backup.sh`
- Caddyfile 和 Center 配置模板
- release manifest
- Cron 定时任务安装逻辑

重点：

- Compose 使用固定 Caddy、PostgreSQL 和 Center 镜像版本
- 安装时刷新 Caddy 和 PostgreSQL 稳定版本
- Center 发布时刷新平台镜像版本并写入发布清单
- PostgreSQL 大版本升级使用备份和新数据卷
- Center、Client、Edge 版本关系由 manifest 校验

验收：

- 空机器安装可以完成 migration 和健康检查
- 卸载默认保留数据卷
- Center patch 升级成功
- breaking 和 major 升级需要显式确认
- Caddy 平台升级脚本可以回滚配置
- PostgreSQL 同大版本升级通过
- PostgreSQL 大版本升级失败时旧 volume 可以重新启动
