# DevForge

个人开发工作区。**所有产品的开发都在这里**，按产品隔离、公共组件复用。

```
DevForge/
├── README.md          本文件：工作区总览与入口
├── .gitignore         通用忽略规则
├── .pi/               Pi Agent 全局配置（可选）
├── shared/             公共复用组件
├── skills/             工作区级 Agent Skill
├── products/           所有独立产品
├── sandboxes/         临时实验，一次性原型
├── docs/              整体架构文档
└── infra/             本地基础设施配置
```

---

## 目录职责

| 目录 | 放什么 | 不放什么 |
|---|---|---|
| `products/` | **可发布的独立产品**，每个产品一个子目录 | 实验代码、临时脚本 |
| `shared/` | 被多个产品复用的组件 | 产品专属逻辑 |
| `sandboxes/` | 一次性原型、验证想法 | 正式产品代码 |
| `docs/` | 跨产品的架构与决策文档 | 单个产品的 README |
| `infra/` | 容器编排、监控、跳板机等基础设施 | 产品业务代码 |

**核心规则**：

1. **一个产品一个目录**，产品自包含，可独立构建与发布
2. **产品之间不互相 import**；需要复用的提到 `shared/`
3. `sandboxes/` 里的东西**随时可以删**，不进任何发布流程

---

## 产品索引

| 产品 | 目录 | 定位 | 状态 |
|---|---|---|---|
| **CogLink** | [`products/coglink/`](products/coglink/) | 跨局域网远程运维 + 知识库同步（LanJumpbox + VaultRelay 合并） | `released` · 4 个交付包 |

> 完整产品清单和状态以 [`docs/产品索引.md`](docs/产品索引.md) 为准。新增产品时，同时更新产品清单和 `products/manifest.yaml`。

---

## shared/ 组件

| 目录 | 用途 |
|---|---|
| `ts-utils/` | TypeScript 公共工具（Pi 扩展可复用） |
| `scripts/` | 公共 shell / python 脚本、构建脚本 |
| `knowledge-base/` | 共享 Obsidian 知识库核心库 |

> 组件被第二个产品用到时，才从产品目录提到这里。

---

## shared/scripts 的定位

跨产品的构建、打包、同步脚本放这里，例如：

- 通用 `build.sh` 模板
- 通用 `pack-zips.sh`（打 zip + CRC 校验 + 密钥扫描）
- 通用 `sync-to-delivery.sh` 模式

**但产品专属的同步脚本留在产品内**——它们依赖产品的目录结构。

---

## 环境约定

| 项 | 约定 |
|---|---|
| 开发目录 | `/home/corerain/env/DevForge`（本目录） |
| 交付目录 | `/home/corerain/env/Corerain/33-远程运维agent工具/` |
| 原则 | **开发目录是唯一事实源；交付目录只由脚本生成，不手改** |

### 开发目录 vs 交付目录

```
DevForge/products/coglink/     ← 源码、测试、构建、git
        │
        │  sync 脚本（单向）
        ▼
Corerain/33-远程运维agent工具/  ← 只放成品，供分发
```

**绝不反向修改交付目录**：那里的改动没有版本记录，且会被下次同步覆盖。

---

## 产品命名与交付包命名

**统一前缀规则**（自 CogLink 起）：交付包以产品名开头。

CogLink 当前交付包：

```
coglink-client-workbuddy
coglink-aect-client
coglink-admin
coglink-server
```

---

## 新产品的检查清单

- [ ] `products/<name>/` 建立，含 `README.md`
- [ ] 有 `go.mod` / `package.json` 等构建描述
- [ ] `.gitignore` 排除构建产物与敏感文件
- [ ] 交付脚本的 `DST=` 与命名规则一致
- [ ] 更新本文件的「产品索引」表
- [ ] 如跨模块组合，参考 `products/coglink/skills/`
