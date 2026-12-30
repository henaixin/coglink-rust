# CogLink Rust 重写迁移技术书

## 文档用途

本文是 CogLink 从 Python 实现迁移到 Rust 的技术基线。执行 Agent 以本文的架构边界、数据约束、迁移顺序和验收条件为准。默认站点名称为 `site`。新增站点使用 `site-a`、`site-b`、`site-c` 等 GitHub Environment 名称，不需要修改 Rust 代码。

本文覆盖以下内容：

- 三端 Rust Workspace 的边界
- Center 从 SQLite 迁移到 PostgreSQL
- Center PostgreSQL 知识库与 Client 本地混合检索
- SQLite FTS5 与 sqlite-vec 的一致性
- Edge 和 Client 的 Windows Plink 集成
- GPUI Edge GUI
- GitHub Actions 多站点和多平台构建
- Python 旧系统的数据迁移和灰度切换
- 执行 Agent 的阶段目标和验收方法

## 1. 迁移目标

Rust 版本需要提供三个独立程序。

| 程序 | 作用 | 目标平台 |
|---|---|---|
| `coglink-center` | 中心服务、WebSocket 路由、管理 API、中心知识库 | Linux x86_64、Linux arm64 |
| `coglink-client` | MCP Server、本地动作、本地知识库、远程任务控制 | Linux x86_64、Windows x86_64、macOS arm64 |
| `coglink-edge` | Edge 连接、动作执行、设备登记、GPUI 界面 | Linux x86_64、Linux arm64、Windows x86_64、macOS arm64 |

迁移过程中继续保持以下兼容约束：

- 17 个 MCP 工具继续使用原名称和分组
- 46 个错误码继续使用原编号
- WebSocket JSON 信封和消息类型继续兼容
- 任务终态和超时语义继续兼容
- Edge `device.json` 身份文件继续兼容
- `serial_exec` action 名称继续兼容，内部实现改为 Plink
- Client 继续同时检索本地知识和中心知识

## 当前部署范围

第一阶段采用单节点 Center 部署。Caddy 只承担 TLS 终结和反向代理，后端运行一个 `coglink-center` 进程。Center 集群、节点租约、跨节点 WebSocket 派发、Redis、NATS 和 PostgreSQL LISTEN/NOTIFY 均列入后续阶段。

当前容量基线按以下极限场景设计：

| 指标 | 设计值 | 说明 |
|---|---:|---|
| 同时在线 Client | 50 | 长连接数量，不等于数据库连接数 |
| 同时在线 Edge | 500 | 长连接、心跳和设备状态 |
| 总 WebSocket 连接 | 550 | Client 和 Edge 合计 |
| 每个 Client 控制 Edge | 2 至 3 | 主要任务路由场景 |
| Center 节点 | 1 | 单进程部署 |
| PostgreSQL | 1 个写入端点 | 高可用数据库暂不纳入应用集群设计 |

550 条 WebSocket 连接本身不是主要压力。需要重点限制的是 Edge 动作并发、子进程数量、任务输出、PostgreSQL 事务写入和管理后台查询。Center 不为每条 WebSocket 长期占用一个 PostgreSQL 连接。

推荐的第一版运行基线是 4 至 8 vCPU、8 至 16 GB 内存、NVMe 磁盘。这个配置需要通过压测确认，不能替代实际业务数据和动作耗时下的容量测试。

## Center Docker Compose 交付

Center 单节点交付使用一个 Docker Compose 文件，包含以下服务：

```text
postgres
center-migrate
center
caddy
```

Caddy、PostgreSQL 和 Center 都由 `deploy/center/compose.yaml` 管理。PostgreSQL、Center 运行数据、Caddy 证书和 Caddy 配置分别使用持久化 Docker volume。

交付目录提供：

```text
deploy/center/scripts/install.sh
deploy/center/scripts/uninstall.sh
deploy/center/scripts/upgrade.sh
deploy/center/scripts/upgrade-platform.sh
deploy/center/scripts/upgrade-postgres-major.sh
deploy/center/scripts/backup.sh
deploy/center/scripts/resolve-platform-images.py
```

安装脚本执行 PostgreSQL migration、启动 Center 和 Caddy，并安装平台镜像定时升级任务。Center 升级脚本只修改 Center 镜像版本。平台升级脚本检查 Caddy 和 PostgreSQL 的官方稳定版本，自动处理 Caddy 更新和同一 PostgreSQL 大版本内的镜像更新。

PostgreSQL 大版本升级使用备份、独立数据卷和逻辑恢复流程，默认不由定时任务直接切换。

## 组件版本规则

组件版本使用 `V<major>.<minor>.<patch>`。

| 变化 | 含义 | 三端关系 |
|---|---|---|
| 第一段 | 大版本变化 | Center、Client、Edge 同一大版本发布线 |
| 第二段 | 不兼容变化 | Center、Client、Edge 同一兼容发布线 |
| 第三段 | 兼容变化 | 允许单个组件在兼容窗口内升级 |

发布清单记录 Center、Client、Edge 的版本和 `center_bound`。Center 升级脚本对第一段和第二段变化要求显式确认，并要求提供三端发布清单。

## 2. 最终运行架构

```mermaid
flowchart TB
    AGENT["Agent / MCP Host"]

    subgraph CLIENT["coglink-client"]
        MCP["MCP Server"]
        SESSION["Session Runtime"]
        LOCAL["Local Actions"]
        KB["Hybrid Knowledge Search"]
        SQLITE[("SQLite FTS5 + sqlite-vec")]
        WSC["Client WebSocket"]
        PLINKC["Windows Plink"]
    end

    subgraph CENTER["coglink-center"]
        HTTP["HTTP API"]
        WS["WebSocket Hub"]
        TASK["Task Manager"]
        SYNC["Knowledge Sync API"]
        EMBED["Embedding Service"]
        OUTBOX["PostgreSQL Outbox"]
        PG[("PostgreSQL")]
    end

    subgraph EDGE["coglink-edge"]
        GUI["GPUI GUI"]
        RUNNER["Runner"]
        ACTION["Action Registry"]
        PLINKE["Windows Plink"]
        WSE["Edge WebSocket"]
    end

    AGENT <-->|MCP stdio| MCP
    MCP --> SESSION
    MCP --> LOCAL
    MCP --> KB
    MCP --> WSC
    LOCAL --> ACTION
    LOCAL --> PLINKC
    KB --> SQLITE
    WSC <-->|WSS| WS
    WSE <-->|WSS| WS
    HTTP --> SYNC
    HTTP --> TASK
    SYNC --> PG
    EMBED --> PG
    TASK --> PG
    TASK --> OUTBOX
    OUTBOX --> WS
    GUI --> RUNNER
    WSE --> RUNNER
    RUNNER --> ACTION
    ACTION --> PLINKE
```

## 3. Cargo Workspace

```text
coglink-rs/
├── Cargo.toml
├── Cargo.lock
├── apps/
│   ├── coglink-center/
│   ├── coglink-client/
│   └── coglink-edge/
├── crates/
│   ├── coglink-protocol/
│   ├── coglink-config/
│   ├── coglink-transport/
│   ├── coglink-identity/
│   ├── coglink-actions/
│   ├── coglink-runner/
│   ├── coglink-storage-pg/
│   ├── coglink-storage-sqlite/
│   ├── coglink-kb-tokenizer/
│   ├── coglink-kb-center/
│   ├── coglink-kb-local/
│   ├── coglink-plink/
│   ├── coglink-ui-gpui/
│   └── coglink-pack/
├── migrations/
│   ├── postgres/
│   └── sqlite/
├── configs/
└── .github/workflows/
```

### 3.1 Crate 职责

| Crate | 职责 |
|---|---|
| `coglink-protocol` | WS、HTTP、MCP 参数、错误码和消息模型 |
| `coglink-config` | YAML、环境变量、站点配置合并和校验 |
| `coglink-transport` | WebSocket、HTTP、TLS、重连 |
| `coglink-identity` | token、device.json、哈希、原子写和权限 |
| `coglink-actions` | exec、ssh、http、tcp、CRIP、serial action |
| `coglink-runner` | 快慢车道、队列、并发、进度、取消 |
| `coglink-storage-pg` | PostgreSQL pool、Repository、migration |
| `coglink-storage-sqlite` | Client SQLite、事务、FTS5、sqlite-vec |
| `coglink-kb-tokenizer` | 中文预分词、查询 token、tokenizer 版本 |
| `coglink-kb-center` | 中心知识库、Embedding、快照、增量变更 |
| `coglink-kb-local` | 本地索引、混合检索和排序 |
| `coglink-plink` | Plink 内嵌资源、释放、校验和进程管理 |
| `coglink-ui-gpui` | Edge GPUI View 和 UI 状态管理 |
| `coglink-pack` | 配置渲染、构建元数据、发布包校验 |

## 4. 配置和站点模型

### 4.1 默认站点

第一次部署只创建一个 GitHub Environment。

```text
site
```

默认配置中的站点 ID 也是：

```yaml
site:
  id: site
```

以后新增站点只需创建新的 GitHub Environment：

```text
site-a
site-b
site-c
```

每个站点使用相同的 `CONFIG`、`EDGE_ENROLL` 和可选 `CA_CRT` secret 名称。Rust 代码、Cargo feature 和发布工作流保持不变。

### 4.2 CONFIG 内容

`CONFIG` 是一个包含三端配置的 YAML 文档。打包工具根据组件生成三个输出。

```yaml
site:
  id: site

center:
  database:
    url: postgres://user:password@postgres.example.com:5432/coglink
  server:
    host: 0.0.0.0
    port: 8181
    public_url: https://center.example.com

client:
  center:
    ws_url: wss://center.example.com/ws/v1/client
    api_url: https://center.example.com
    tls_verify: true
  state_dir: ~/.config/coglink

edge:
  agent:
    name: edge
    state_dir: ~/.config/coglink-edge
  center:
    ws_url: wss://center.example.com/ws/v1/edge
    enroll_url: https://center.example.com/api/v1/edge/enroll
    tls_verify: true
  runtime:
    fast_lane: 8
    slow_lane: 2
    queue_size: 32
    max_output_bytes: 1048576
    heartbeat_interval_ms: 30000
    default_deadline_ms: 1800000
```

`EDGE_ENROLL` 由打包工具注入 Edge 配置的 `tokens.edge_enroll` 字段。`CA_CRT` 有值时注入 `center.ca_pem`。`CA_CRT` 为空时省略该字段并使用系统信任库。

### 4.3 配置输出

| 组件 | 输出配置 | 运行时读取方式 |
|---|---|---|
| Center | `center.yaml` | 外部文件 |
| Client | `client.yaml` | 外部文件 |
| Edge | `edge.yaml` 构建输入 | 编译进可执行文件，只读 |

Release Edge 不携带可编辑的 `edge.yaml`。开发构建可以通过 `--config` 使用外部文件。运行时日志只输出 `site_id`、配置来源和配置 SHA-256，不输出 token、数据库密码或 CA 私钥。

## 5. Center PostgreSQL 架构

Center 使用一个 PostgreSQL 数据库，通过 Schema 保持模块边界。

```text
coglink
├── admin
├── forward
└── knowledge
```

### 5.1 PostgreSQL 连接

推荐使用 `sqlx::PgPool`。

```text
Center startup
    ↓
读取 center.yaml
    ↓
创建 PgPool
    ↓
执行 PostgreSQL migrations
    ↓
恢复未发送 outbox 事件
    ↓
启动 HTTP、WS、watchdog 和同步服务
```

PostgreSQL 版本、连接池大小和 migration 版本写入启动日志。启动失败时禁止启动 WebSocket 服务。

### 5.2 任务事务

Center 保留现有任务状态：

```text
pending
  → dispatched
  → running
  → succeeded
  → failed
  → timeout_not_started
  → timeout_unknown
  → cancelled
```

结果处理必须在一个事务中完成：

```text
锁定 task
    ↓
检查终态
    ↓
更新 task
    ↓
写 task_event
    ↓
写 websocket_outbox
    ↓
提交事务
    ↓
由 outbox worker 发送消息
```

使用 `SELECT ... FOR UPDATE` 或带状态条件的原子 `UPDATE` 保证终态只能写一次。迟到结果写入事件表，保留审计信息。

### 5.3 Outbox

`forward.websocket_outbox` 保存需要转发的消息。

```sql
CREATE TABLE forward.websocket_outbox (
    outbox_id      BIGSERIAL PRIMARY KEY,
    event_type     TEXT NOT NULL,
    entity_id      TEXT NOT NULL,
    payload        JSONB NOT NULL,
    created_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    sent_at        TIMESTAMPTZ,
    retry_count    INTEGER NOT NULL DEFAULT 0,
    last_error     TEXT
);

CREATE INDEX idx_websocket_outbox_pending
    ON forward.websocket_outbox (created_at)
    WHERE sent_at IS NULL;
```

进程重启后先恢复未发送事件，再接受新的任务消息。

## 6. 中心知识库

Center 是知识正文、版本和文档 Embedding 的唯一写入源。

### 6.1 关键表

```sql
CREATE TABLE knowledge.embedding_config (
    id              BOOLEAN PRIMARY KEY DEFAULT TRUE,
    model_name      TEXT NOT NULL,
    model_revision  TEXT NOT NULL,
    embedding_dim   INTEGER NOT NULL CHECK (embedding_dim > 0),
    vector_format   TEXT NOT NULL DEFAULT 'f32le',
    sqlite_vec_ver  TEXT NOT NULL,
    tokenizer_ver   TEXT NOT NULL,
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE knowledge.chunks (
    center_id          TEXT PRIMARY KEY,
    title              TEXT,
    content            TEXT NOT NULL,
    service            TEXT,
    error_code         TEXT,
    version            TEXT,
    metadata           JSONB NOT NULL DEFAULT '{}',
    title_tokens       TEXT NOT NULL DEFAULT '',
    content_tokens     TEXT NOT NULL DEFAULT '',
    service_tokens     TEXT NOT NULL DEFAULT '',
    error_code_tokens  TEXT NOT NULL DEFAULT '',
    revision           BIGINT NOT NULL,
    deleted            BOOLEAN NOT NULL DEFAULT FALSE,
    embedding          BYTEA,
    embedding_sha256   TEXT,
    created_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at         TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE knowledge.change_log (
    revision       BIGINT PRIMARY KEY,
    center_id      TEXT NOT NULL,
    operation      TEXT NOT NULL CHECK (operation IN ('add', 'update', 'delete')),
    payload        JSONB NOT NULL,
    created_at     TIMESTAMPTZ NOT NULL DEFAULT now()
);
```

文档发布事务需要同时写入 `knowledge.chunks` 和 `knowledge.change_log`。只有 Embedding 已经生成、维度和模型版本正确的文档才能进入可同步版本。

### 6.2 查询 Embedding

Client 需要查询向量时调用：

```text
POST /api/v1/kb/query-embedding
```

请求：

```json
{
  "text": "网络连接超时怎么处理",
  "embedding_model": "model-name",
  "embedding_dim": 1536
}
```

响应：

```json
{
  "embedding_model": "model-name",
  "embedding_dim": 1536,
  "vector_format": "f32le",
  "embedding": "base64 encoded f32 bytes"
}
```

Client 不在本地加载第二套模型。网络不可用时继续使用 FTS5 关键词检索。中心知识的文档向量来自 Center，Client 本地文档默认只参与关键词检索，避免把本地私有文档上传到 Center。

## 7. Client 本地混合检索

### 7.1 本地数据表

```sql
CREATE TABLE knowledge_meta (
    key   TEXT PRIMARY KEY,
    value TEXT NOT NULL
);

CREATE TABLE knowledge_chunks (
    id                 INTEGER PRIMARY KEY,
    center_id          TEXT NOT NULL UNIQUE,
    origin             TEXT NOT NULL CHECK (origin IN ('local', 'center')),
    title              TEXT,
    content            TEXT NOT NULL,
    service            TEXT,
    error_code         TEXT,
    version            TEXT,
    metadata           TEXT NOT NULL DEFAULT '{}',
    title_tokens       TEXT NOT NULL DEFAULT '',
    content_tokens     TEXT NOT NULL DEFAULT '',
    service_tokens     TEXT NOT NULL DEFAULT '',
    error_code_tokens  TEXT NOT NULL DEFAULT '',
    revision           INTEGER NOT NULL,
    deleted            INTEGER NOT NULL DEFAULT 0
);

CREATE VIRTUAL TABLE knowledge_fts USING fts5(
    title_tokens,
    content_tokens,
    service_tokens,
    error_code_tokens,
    content='knowledge_chunks',
    content_rowid='id'
);

CREATE VIRTUAL TABLE knowledge_vec USING vec0(
    chunk_id INTEGER PRIMARY KEY,
    embedding FLOAT[1536] distance_metric=cosine,
    service TEXT,
    error_code TEXT,
    version TEXT,
    deleted INTEGER
);
```

`origin=local` 的文档来自 Client 本地工作区。`origin=center` 的文档来自 Center 同步。两类文档都进入 FTS5，只有 Center 文档默认进入 sqlite-vec。

### 7.2 查询过程

```text
解析 query 和结构化条件
    ↓
本地 FTS5 查询
    ↓
请求 Center 生成 query embedding
    ↓
sqlite-vec KNN 查询
    ↓
按 chunk_id 合并
    ↓
归一化 keyword_score 和 vector_distance
    ↓
计算 final_score
    ↓
返回正文、元数据和分数
```

建议的结果字段：

```json
{
  "chunk_id": 123,
  "center_id": "chunk-001",
  "origin": "center",
  "title": "网络连接超时",
  "content": "...",
  "service": "network",
  "error_code": "E_TIMEOUT",
  "keyword_score": 0.82,
  "vector_distance": 0.17,
  "final_score": 0.76
}
```

关键词权重和向量权重写入 `client.yaml`。原始 BM25 分数和 cosine distance 不能直接相加，必须先转换到同一方向和范围。

### 7.3 同步事务

每次增量或全量同步在一个 SQLite 事务中完成：

```text
读取旧行
    ↓
删除旧 FTS 记录
    ↓
写入正文、元数据和 token 字段
    ↓
写入新的 FTS 记录
    ↓
删除旧向量
    ↓
写入新的向量
    ↓
更新 last_revision
    ↓
提交事务
```

本地表记录以下兼容信息：

```text
last_revision
embedding_model
embedding_model_revision
embedding_dim
vector_format
sqlite_vec_version
tokenizer_version
index_schema_version
```

当模型、维度、向量格式、sqlite-vec 版本或 tokenizer 版本不兼容时，Client 先重建本地索引，再应用新的同步版本。

## 8. Edge 和 Client 的 Plink

### 8.1 Windows 资源

Windows 的 Client 和 Edge 都内嵌 `plink.exe`。Linux 和 macOS 构建不包含 Plink。

推荐目录：

```text
third_party/putty/
└── windows-x86_64/
    ├── plink.exe
    ├── plink.sha256
    └── LICENSE.txt
```

如果不把二进制提交到 Git，`coglink-pack` 在构建阶段下载固定版本并校验 SHA-256。构建清单记录 Plink 版本和 SHA-256。

### 8.2 serial action

保留 action 名称：

```text
serial_exec
```

Windows 实现使用：

```text
plink -batch -serial <COM_PORT> -sercfg <BAUD>,8,n,1,N
```

Linux 和 macOS 的 action registry 不注册 `serial_exec`。设备 capabilities 中标记：

```json
{
  "serial_exec": false
}
```

### 8.3 设备身份兼容

Rust Edge 继续读取：

```text
<state_dir>/device.json
```

需要兼容现有字段：

```json
{
  "device_id": "...",
  "device_secret": "...",
  "local_password": "..."
}
```

Rust 实现保持原有的 SHA-256 设备密钥派生、0600 文件权限、原子写和 enroll 锁。

## 9. GPUI

GPUI 只用于 Edge 的桌面界面。网络、Runner、动作执行和设备身份代码放在 UI 之外。

```text
coglink-ui-gpui/
├── src/lib.rs
├── src/app.rs
├── src/state.rs
├── src/onboarding.rs
├── src/connection.rs
└── src/task_log.rs
```

UI 与 Tokio runtime 通过 channel 通信：

```text
GPUI event
    ↓
UiCommand channel
    ↓
EdgeController
    ↓
Tokio runtime
    ↓
UI State channel
    ↓
GPUI render
```

GPUI 依赖固定到一个 Git revision，并将 revision 写入构建清单。Edge 的构建环境需要安装对应平台的图形库和系统依赖。

## 10. GitHub Actions 多站点和多平台

### 10.1 Environment

第一次只建立：

```text
site
```

以后新增：

```text
site-a
site-b
site-c
```

每个 Environment 使用相同 secret 名称：

```text
CONFIG
EDGE_ENROLL
CA_CRT
```

`CA_CRT` 为可选 secret。

### 10.2 Workflow 输入

```yaml
on:
  workflow_dispatch:
    inputs:
      site:
        type: environment
        required: true
      version:
        type: string
        required: true
```

Job 使用所选环境：

```yaml
jobs:
  package:
    environment: ${{ inputs.site }}
```

### 10.3 目标矩阵

| 组件 | Rust target |
|---|---|
| Center | `x86_64-unknown-linux-gnu` |
| Center | `aarch64-unknown-linux-gnu` |
| Client | `x86_64-unknown-linux-gnu` |
| Client | `x86_64-pc-windows-msvc` |
| Client | `aarch64-apple-darwin` |
| Edge | `x86_64-unknown-linux-gnu` |
| Edge | `aarch64-unknown-linux-gnu` |
| Edge | `x86_64-pc-windows-msvc` |
| Edge | `aarch64-apple-darwin` |

### 10.4 构建分层

Center 和 Client 的二进制可以按平台构建一次，再为不同站点附加配置文件。

Edge 的配置进入二进制，因此 Edge 按站点和平台构建：

```text
site × target × edge
```

每个包附带 `manifest.json`：

```json
{
  "site_id": "site",
  "component": "edge",
  "version": "2.0.0",
  "target": "x86_64-pc-windows-msvc",
  "config_sha256": "...",
  "plink_sha256": "...",
  "gpui_revision": "...",
  "sqlite_vec_version": "...",
  "embedding_model": "...",
  "embedding_dim": 1536
}
```

## 11. Python 到 Rust 的迁移顺序

### 阶段 0 兼容基线

- 记录当前 Python 版本、协议样例和错误码
- 保存 17 个 MCP 工具的契约输出
- 保存 Center 三个 SQLite 数据库的 schema 和数据样本
- 保存 `device.json` 样本
- 固定 WebSocket 帧样例

### 阶段 1 Workspace 和协议

- 建立 Cargo Workspace
- 实现 protocol crate
- 实现配置模型
- 实现错误码和序列化测试
- 完成 GitHub Actions 基础矩阵

### 阶段 2 Center PostgreSQL

- 建立 PostgreSQL migration
- 实现 admin、forward、knowledge Repository
- 实现 WebSocket Hub
- 实现任务状态和 outbox
- 完成 SQLite 到 PostgreSQL 导入工具

### 阶段 3 知识库

- 迁移中文 tokenizer
- 实现 PostgreSQL chunks、embedding 和 change log
- 实现 Client SQLite schema
- 集成 FTS5
- 集成 sqlite-vec
- 实现全量和增量同步
- 实现查询 Embedding API

### 阶段 4 Edge

- 迁移 device.json 和 enroll
- 迁移 Runner 和 action registry
- 集成 Plink
- 实现 GPUI
- 完成 Windows 和 Linux smoke test

### 阶段 5 Client

- 迁移 MCP Server
- 迁移 Session Runtime
- 接入本地和远程 actions
- 接入混合检索
- 完成断线重连和任务等待

### 阶段 6 灰度切换

- Rust Client 连接 Python Center
- Rust Edge 连接 Python Center
- Python Client 连接 Rust Center
- Rust 三端联调
- 进行数据导入、回滚和发布验收

## 12. 数据迁移方案

### 12.1 Center SQLite 到 PostgreSQL

旧数据库和新 Schema 的映射如下。

| 旧 SQLite | 新 PostgreSQL |
|---|---|
| `admin_user` | `admin.user` |
| `admin_session` | `admin.session` |
| `admin_token` | `admin.token` |
| `admin_audit` | `admin.audit` |
| `principal` | `forward.principal` |
| `edge_enroll_token` | `forward.edge_enroll_token` |
| `edge_enroll_event` | `forward.edge_enroll_event` |
| `task` | `forward.task` |
| `task_event` | `forward.task_event` |
| `task_output` | `forward.task_output` |
| `kb_blob` | `knowledge.blob` |
| `kb_release` | `knowledge.release` |
| `kb_release_file` | `knowledge.release_file` |
| `kb_submission` | `knowledge.submission` |
| `kb_node` | `knowledge.node` |
| `kb_sync_event` | `knowledge.sync_event` |

迁移工具要求：

1. 进入 Center 维护模式，停止新的知识发布和设备登记。
2. 导出 SQLite 原始数据，不经过业务层重新序列化。
3. 按固定映射写入 PostgreSQL。
4. 保留 ID、时间戳、哈希、状态和审计字段。
5. 对每张表输出行数、主键数量和 SHA-256 汇总。
6. 校验外键、唯一索引和终态任务数量。
7. 迁移成功后再开放新 Center。

### 12.2 本地知识库迁移

当前 Client 的 `kb_doc` 和 `kb_fts` 迁移到新的 `knowledge_chunks` 和 `knowledge_fts`。

- `origin=local` 的文档继续保留
- `origin=center` 的旧镜像通过 Center 全量快照重新建立
- `last_revision` 设置为 `0`，强制获取一次完整中心快照
- FTS5 统一使用 Rust tokenizer 重建
- 本地文档保留正文和关键词索引
- 中心文档在同步时写入 Embedding
- 模型和维度发生变化时重建 `knowledge_vec`

### 12.3 Edge 身份迁移

Rust Edge 直接读取原有 `device.json`。升级过程不删除设备身份文件，不要求已经登记的设备重新登记。

## 13. 回滚方案

### Center 回滚

- 保留旧 Python Center 包
- PostgreSQL 保留迁移前快照
- Rust Center 切换失败时停止 Rust 服务并恢复 Python Center
- Rust 期间写入的数据需要按迁移时间点导出，避免静默丢失

### Edge 回滚

- Edge 二进制可以回滚到旧版本
- `device.json` 格式保持兼容
- 新增状态字段必须使用可选字段
- Plink 缓存按版本和 SHA-256 隔离

### Client 回滚

- 保留旧 `index.db`
- Rust Client 使用独立数据库文件或版本化 schema
- 旧 Client 继续读取原数据库
- 新 Client 完成全量同步后再切换默认路径

## 14. 关键风险

| 风险 | 处理方式 |
|---|---|
| sqlite-vec 版本变化 | 固定版本，记录 `sqlite_vec_version`，升级时重建索引 |
| Embedding 模型变化 | 记录模型名、版本和维度，变化时全量同步 |
| 本地文档无法使用中心向量 | 保留 FTS5，本地文档默认关键词检索 |
| Plink 二进制被替换 | 构建期和运行期校验 SHA-256 |
| Edge 配置泄露 | 只嵌入站点配置和短期登记令牌，不嵌入长期设备密钥 |
| PostgreSQL 写入与消息转发不一致 | 使用事务和 outbox |
| GPUI API 变动 | 固定 Git revision |
| 中文 FTS 结果退化 | Center 和 Client 共用 tokenizer crate |
| site 配置误发到其他站点 | manifest 记录 site_id，发布前做配置哈希校验 |

## 15. 单节点压测标准

在进入发布阶段前，至少完成一次单节点长连接和任务压测。

测试场景：

- 50 个 Client 同时保持 WebSocket 连接
- 500 个 Edge 同时保持 WebSocket 连接
- 每个 Client 创建 2 至 3 个 Edge 会话
- 持续发送心跳、设备列表和少量任务
- 同时运行快车道探测任务和慢车道命令任务
- 记录 PostgreSQL pool、任务延迟、WebSocket 重连、内存和 CPU

压测验收项：

- WebSocket 连接保持稳定
- 心跳延迟不持续增长
- Center 进程内存没有持续泄漏
- PostgreSQL 连接池没有长期耗尽
- 任务结果与 task_event 数量一致
- Center 重启后未完成任务按既有状态机收敛
- Caddy 和 Center 重启后 Client、Edge 可以自动重连

## 16. 完成标准

迁移可以进入发布阶段，需要满足：

- 三端在目标平台编译通过
- Rust Client 能连接 Python Center
- Rust Edge 能连接 Python Center
- Python Client 能连接 Rust Center
- Rust 三端可以完成一次完整任务
- Center PostgreSQL 迁移校验通过
- Client 全量同步和增量同步通过
- FTS5、sqlite-vec 和结构化过滤结果通过
- Windows serial action 可以通过 Plink 打开 COM 端口
- Edge GPUI 启动和退出正常
- 默认 `site` 环境打包通过
- 新增 `site-a` 环境无需修改代码即可打包
- 每个包都有 `manifest.json` 和 SHA-256 校验文件

## 17. 参考资料

- [sqlite-vec 官方仓库](https://github.com/asg017/sqlite-vec)
- [sqlite-vec vec0 文档](https://github.com/asg017/sqlite-vec/blob/main/site/features/vec0.md)
- [SQLite FTS5 external content 文档](https://sqlite.org/fts5.html)
- [GPUI 官方仓库](https://github.com/zed-industries/zed/tree/main/crates/gpui)
- [PuTTY Plink 官方手册](https://the.earth.li/~sgtatham/putty/latest/htmldoc/Chapter7.html)
- [PuTTY 许可证](https://the.earth.li/~sgtatham/putty/latest/LICENCE)
- [GitHub Actions workflow syntax](https://docs.github.com/en/actions/using-workflows/workflow-syntax-for-github-actions)
- [GitHub Actions matrix strategy](https://docs.github.com/en/actions/using-jobs/using-a-matrix-for-your-jobs)
