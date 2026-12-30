# CogLink Rust 项目实施规范

## 1. 文档用途

本文把迁移技术书拆成可执行的工程规范。每个实现 Agent 需要根据需求编号提交代码、测试和验证记录。

默认站点为 `site`。新增站点使用 GitHub Environment，不改变代码和 Cargo 配置。

## 2. 目录要求

```text
apps/
  coglink-center/
  coglink-client/
  coglink-edge/

crates/
  coglink-protocol/
  coglink-config/
  coglink-transport/
  coglink-identity/
  coglink-actions/
  coglink-runner/
  coglink-storage-pg/
  coglink-storage-sqlite/
  coglink-kb-tokenizer/
  coglink-kb-center/
  coglink-kb-local/
  coglink-plink/
  coglink-ui-gpui/
  coglink-pack/

migrations/
  postgres/
  sqlite/

configs/
docs/
.github/workflows/
```

## 3. 需求编号

### DEP 单节点部署

#### DEP-001 单节点范围

第一阶段只实现单个 Center 进程。Caddy 负责 TLS 和反向代理，PostgreSQL 负责持久化。

验收条件：

- 部署文档只需要一个 `coglink-center` 实例
- 不引入 Redis、NATS、节点租约或跨节点派发
- WebSocket 连接注册表保存在单个 Center 进程内
- PostgreSQL 连接池和任务 outbox 可恢复

#### DEP-002 容量压测

按照 50 个 Client、500 个 Edge 和每个 Client 控制 2 至 3 个 Edge 的场景进行压测。

验收条件：

- 550 条 WebSocket 连接保持稳定
- 心跳、任务和连接重连没有持续积压
- PostgreSQL pool 没有长期耗尽
- Center 重启后的状态收敛符合任务状态机

#### DEP-003 未来集群边界

为未来集群保留 `ConnectionLocator`、`TaskRouter` 和 `MessageDispatcher` 的内部边界。第一阶段使用 local implementation，不创建集群数据库表和消息总线。

验收条件：

- 任务路由不直接散落在 WebSocket handler 中
- 未来可以替换路由实现而不改变 MCP 和 WS 协议
- 当前版本没有未使用的 Redis、NATS 或节点租约依赖

### PKG Docker Compose 交付

#### PKG-001 Compose 统一交付

Center、Caddy 和 PostgreSQL 必须由同一个 `deploy/center/compose.yaml` 管理。

验收条件：

- Compose 包含 `postgres`、`center-migrate`、`center` 和 `caddy`
- Center migration 使用与 Center 相同的镜像版本
- PostgreSQL、Center 和 Caddy 都有持久化 volume
- Caddy 只暴露 80 和 443
- Center 8181 不直接暴露到宿主机公网

#### PKG-002 安装、卸载和升级

交付目录必须提供 install、uninstall、upgrade 和 backup 脚本。

验收条件：

- install 会执行 migration、启动服务和安装平台升级定时任务
- uninstall 默认保留数据卷
- `--purge-data --yes` 才会删除数据卷
- Center upgrade 先备份 PostgreSQL，再 migration，再执行健康检查
- 升级失败时保留备份路径和旧配置

#### PKG-003 平台镜像版本

Caddy 和 PostgreSQL 使用固定版本标签。安装和发布流程通过 `resolve-platform-images.py` 查询官方稳定版本。

验收条件：

- Compose 不使用 `latest`
- `.env` 写入解析后的固定镜像标签
- 定时任务可以升级 Caddy
- 定时任务可以升级同一 PostgreSQL 大版本内的镜像
- PostgreSQL 大版本切换使用独立数据卷和备份恢复

#### PKG-004 组件版本关系

使用 `V<major>.<minor>.<patch>`。第一段是大版本，第二段是不兼容版本，第三段是兼容版本。

验收条件：

- patch 可以在兼容窗口内单独升级
- minor 和 major 需要 Center、Client、Edge 同一发布线
- Center upgrade 对 minor 和 major 要求显式确认
- release manifest 包含 Center、Client、Edge 版本和 `center_bound`

### ARCH 架构

#### ARCH-001 Cargo Workspace

创建一个 Workspace，包含 Center、Client、Edge 三个 binary crate 和共享 library crates。

验收条件：

- `cargo metadata --no-deps` 成功
- `cargo build --workspace` 成功
- 三个 binary 名称分别为 `coglink-center`、`coglink-client`、`coglink-edge`

#### ARCH-002 协议兼容

迁移现有 WebSocket 消息模型、错误码、任务状态和 17 个 MCP 工具名称。

验收条件：

- 协议 fixture 能反序列化
- 错误码编号与旧实现一致
- 17 个工具名称和分组测试通过

#### ARCH-003 运行时边界

Center、Client、Edge 使用 Tokio。GPUI UI 线程通过 channel 与 Tokio controller 通信。

验收条件：

- UI 线程不执行阻塞数据库或子进程操作
- SQLite 操作在 `spawn_blocking` 或专用 worker 中执行
- WebSocket 读写任务可以独立关闭

### CFG 配置

#### CFG-001 默认站点

默认站点 ID 为 `site`。代码中不得写死 `site-a` 或 `site-b`。

验收条件：

- `configs/site.yaml.example` 的 `site.id` 为 `site`
- GitHub Actions 第一次运行选择 `site` 环境即可完成构建
- 新增环境名称不需要修改 Rust 源码

#### CFG-002 CONFIG 渲染

`coglink-pack` 读取 `CONFIG`、`EDGE_ENROLL` 和可选 `CA_CRT`，生成 Center、Client、Edge 三端配置。

验收条件：

- `CONFIG` 缺失时明确失败
- `EDGE_ENROLL` 缺失时 Edge 包明确失败
- `CA_CRT` 缺失时省略 `ca_pem`
- 渲染结果通过 `deny_unknown_fields` 校验
- secret 不出现在构建日志

#### CFG-003 Edge 内嵌配置

Release Edge 把完整 Edge 配置编译进二进制，运行时只读取内嵌内容。

验收条件：

- Release 包中没有可编辑 `edge.yaml`
- 二进制能输出 `site_id` 和 `config_sha256`
- 修改外部同名文件不会改变 Release Edge 的配置
- Debug 构建可以保留外部配置入口

#### CFG-004 配置来源

Center 和 Client 默认使用外部配置文件。支持 CLI 指定路径和环境变量路径。

验收条件：

- `--config` 优先级清晰
- 配置错误显示字段名和原因
- 密码和 token 不进入普通日志

### DB PostgreSQL

#### DB-001 PostgreSQL 连接

Center 使用 `sqlx::PgPool` 或等价的异步 PostgreSQL pool。Center 运行时不创建业务 SQLite 数据库。

验收条件：

- PostgreSQL migration 可以从空库执行
- 数据库连接失败时进程以非零退出码结束
- migration 失败时不启动 HTTP 或 WebSocket 服务

#### DB-002 Schema

使用 `admin`、`forward`、`knowledge` 三个 PostgreSQL Schema。

验收条件：

- 关键表和索引存在
- 旧 SQLite 字段有明确映射
- 时间字段使用 `TIMESTAMPTZ`
- JSON 字段使用 `JSONB`

#### DB-003 任务状态事务

任务结果、任务事件和 outbox 在一个事务中写入。

验收条件：

- 任务终态只能写一次
- 迟到结果不会覆盖终态
- 事务回滚后 task、event 和 outbox 都没有部分写入

#### DB-004 Outbox

WebSocket 主动消息使用 outbox 表保证提交后可重试发送。

验收条件：

- Center 重启后可以恢复未发送事件
- 发送失败会增加重试次数并保留错误
- 已发送事件不会重复发送

### KB 知识库

#### KB-001 Center 知识表

Center PostgreSQL 保存正文、结构化字段、版本、删除标记、token 字段和 Embedding。

验收条件：

- 每个 chunk 有唯一 `center_id`
- 每次变更获得递增 `revision`
- 删除操作保留 tombstone
- embedding 记录模型、版本、维度和格式

#### KB-002 共享 tokenizer

把现有 Python 中文 tokenizer 迁移为 Rust crate，Center 和 Client 使用同一版本。

验收条件：

- 中文单字、双字和三字查询保持原有行为
- 英文和数字查询保持原有行为
- tokenizer 版本写入同步 manifest

#### KB-003 Client SQLite

Client 使用 SQLite 保存正文、FTS5、sqlite-vec 和同步元数据。

验收条件：

- SQLite schema migration 可以重复执行
- FTS5 和正文表在一个事务中更新
- 向量维度固定且可校验
- sqlite-vec 版本不兼容时阻止向量索引继续使用

#### KB-004 混合检索

`kb_search` 并行执行 FTS5 和 sqlite-vec，合并后返回结构化结果。

验收条件：

- service、version、error_code 可以参与过滤
- FTS5 结果包含本地和中心文档
- sqlite-vec 结果默认只包含有向量的中心文档
- 结果包含 `keyword_score`、`vector_distance` 和 `final_score`
- Center 不可用时返回 FTS5 结果

#### KB-005 查询 Embedding

Center 提供查询 Embedding API。Client 不加载第二套模型。

验收条件：

- 模型名和维度不匹配时返回明确错误
- Client 可以缓存短时间内重复查询向量
- Center 不可用时自动走关键词路径

#### KB-006 同步

支持全量快照和增量变更。Client 保存 `last_revision`。

验收条件：

- 初次同步从 revision 0 获取全量
- 增量应用具备幂等性
- 删除操作不会在下一次索引重建时复活
- 一个事务同时更新正文、FTS、向量和 last_revision

### PLINK Plink

#### PLINK-001 Windows 内嵌

Windows Client 和 Edge 内嵌固定版本的 `plink.exe`。Linux 和 macOS 省略该资源。

验收条件：

- Windows 二进制包含 Plink SHA-256
- 运行时释放到版本化缓存目录
- 释放后重新校验 SHA-256
- 包含许可证文件

#### PLINK-002 serial action

`serial_exec` 通过 Plink 实现。

验收条件：

- 支持 COM 端口和 baud 配置
- 默认使用 batch 模式
- stdout、stderr 和 exit code 统一进入 action result
- Linux 和 macOS capabilities 标记 `serial_exec=false`

### GUI GPUI

#### GUI-001 GPUI

Edge GUI 使用 GPUI，UI 层不直接操作网络、数据库和子进程。

验收条件：

- 首次登记界面可用
- 连接状态可显示
- 任务日志可显示
- 关闭窗口可以停止 Tokio runtime
- GPUI revision 固定并写入 manifest

### CI 发布

#### CI-001 目标矩阵

必须构建以下 target：

```text
x86_64-unknown-linux-gnu
aarch64-unknown-linux-gnu
x86_64-pc-windows-msvc
aarch64-apple-darwin
```

Center 使用前两个 target。Client 使用 Linux x86_64、Windows x86_64 和 macOS arm64。Edge 使用四个 target。

#### CI-002 Environment

Workflow 使用 `workflow_dispatch` 的 `environment` 类型输入。Job 设置：

```yaml
environment: ${{ inputs.site }}
```

验收条件：

- 选择 `site` 可以构建默认包
- 选择 `site-b` 使用 `site-b` 的 CONFIG 和 EDGE_ENROLL
- 未设置 CA_CRT 的环境仍然可以构建
- 构建日志没有 secret 内容

#### CI-003 manifest

每个包生成 `manifest.json` 和 SHA-256 校验文件。

验收条件：

- manifest 包含 site、component、version、target
- Edge manifest 包含 config SHA-256
- Windows manifest 包含 Plink SHA-256
- GPUI、sqlite-vec、Embedding 模型版本可追溯

## 4. 接口约束

### 4.1 新增 HTTP 接口

```text
POST /api/v1/kb/query-embedding
GET  /api/v1/kb/sync/status
GET  /api/v1/kb/sync/snapshot
GET  /api/v1/kb/sync/changes
POST /api/v1/kb/sync/applied
```

具体字段必须放入 `coglink-protocol`，不要在各个应用中手写 JSON 字符串。

### 4.2 Action 接口

```rust
#[async_trait]
pub trait Action: Send + Sync {
    fn name(&self) -> &'static str;
    fn lane(&self) -> Lane;
    fn supported(&self, capabilities: &Capabilities) -> bool;
    async fn execute(
        &self,
        context: ActionContext,
        params: serde_json::Value,
    ) -> Result<ActionResult, ActionError>;
}
```

### 4.3 Package manifest

```rust
pub struct PackageManifest {
    pub site_id: String,
    pub component: String,
    pub version: String,
    pub target: String,
    pub config_sha256: Option<String>,
    pub plink_sha256: Option<String>,
    pub gpui_revision: Option<String>,
    pub sqlite_vec_version: String,
    pub embedding_model: Option<String>,
    pub embedding_dim: Option<u32>,
}
```

## 5. 测试要求

每个 crate 至少包含以下测试类别：

- 单元测试
- 序列化和反序列化测试
- 错误路径测试
- 目标平台条件测试
- 数据迁移测试
- 兼容性 fixture 测试

最终集成测试必须覆盖：

1. Rust Client 到 Python Center
2. Rust Edge 到 Python Center
3. Python Client 到 Rust Center
4. Rust Client、Rust Center、Rust Edge 三端
5. 默认 `site` 环境构建
6. 新增 `site-b` 环境构建
7. PostgreSQL 空库 migration
8. SQLite 全量同步和增量同步
9. Windows Plink serial action
