# products

这里存放可以独立构建、测试和发布的正式产品。每个产品使用一个子目录，并拥有自己的 Git 仓库。

## 产品仓库规则

- 产品之间不直接互相 import；跨产品复用能力放到 `shared/`。
- 产品目录必须包含 `README.md`、构建描述和 `.gitignore`。
- `dist/`、`build/`、`bin/`、压缩包、敏感配置和本地数据不得提交。
- 产品自己的提交、分支、标签和发布版本在产品仓库内管理。
- DevForge 根仓库只维护工作区约定、产品索引和产品清单，不跟踪产品源码。

当前产品清单见 [`manifest.yaml`](manifest.yaml)，概览见 [`../docs/产品索引.md`](../docs/产品索引.md)。

## 新增产品

```text
products/<product-name>/
├── README.md
├── .gitignore
├── scripts/
├── docs/
└── <source-layout>/
```

新增产品后需要：

1. 创建独立 Git 仓库。
2. 添加产品 README 和构建入口。
3. 更新 `manifest.yaml` 与 `docs/产品索引.md`。
4. 确认产品工作区干净，并验证构建和测试命令。
