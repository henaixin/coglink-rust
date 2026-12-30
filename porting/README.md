# CogLink Rust

CogLink Rust 重写项目。默认站点使用 GitHub Environment `site`，其他站点通过 `site-a`、`site-b`、`site-c` 等 Environment 管理。

## 文档

- [迁移技术书](docs/rust-migration-technical-book.md)
- [项目实施规范](docs/rust-project-spec.md)
- [Agent 执行分工](docs/rust-agent-work-breakdown.md)
- [默认站点配置模板](configs/site.yaml.example)
- [单节点 Docker Compose 部署手册](docs/single-node-deployment.md)
- [Center Docker Compose 交付目录](deploy/center/)
- [Center 发布工作流](docs/center-release-workflow.md)

第一阶段采用单节点 Center。项目实现前，先完成 Workspace 和协议兼容基线，再按 Agent 任务卡推进 PostgreSQL、知识库、Plink、GPUI、单节点压测和多平台发布。
