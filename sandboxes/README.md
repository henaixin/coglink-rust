# sandboxes

这里放一次性原型、技术验证和临时实验。内容默认被 Git 忽略，可以随时删除，不进入正式产品发布流程。

建议每个实验使用独立目录，并包含简短的 `README.md`：

```text
sandboxes/<experiment-name>/
├── README.md
├── run.sh
└── src/
```

README 至少记录实验目的、创建时间、结论，以及是否应该迁移到 `products/` 或 `shared/`。实验转正后，应复制必要内容并重新整理，不要让正式产品依赖沙盒路径。
