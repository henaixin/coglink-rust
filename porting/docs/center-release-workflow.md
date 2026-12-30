# Center 发布工作流

## 目的

每次 Center 发布都重新查询官方 Caddy 和 PostgreSQL 稳定版本，并把解析后的固定镜像标签写入 Center 交付包、发布清单和 `.env.example`。

Center 版本由发布输入决定。Caddy 和 PostgreSQL 版本由发布时的解析步骤决定。

## 发布步骤

```text
选择 Center 版本
    ↓
调用 resolve-platform-images.py
    ↓
得到 caddy:<version>-alpine
得到 postgres:<major>.<minor>-alpine
    ↓
生成 compose.yaml、.env.example 和 release-manifest.json
    ↓
构建 Center 镜像
    ↓
生成 SHA-256SUMS
    ↓
发布 Docker Compose 交付包
```

## GitHub Actions 片段

```yaml
- name: Resolve platform image versions
  id: platform
  shell: bash
  run: |
    set -euo pipefail
    python3 deploy/center/scripts/resolve-platform-images.py --json \
      > "$RUNNER_TEMP/platform-images.json"
    cat "$RUNNER_TEMP/platform-images.json"

- name: Render Center Compose package
  env:
    CENTER_VERSION: ${{ inputs.version }}
    PLATFORM_JSON: ${{ runner.temp }}/platform-images.json
  run: |
    python3 tools/render_center_compose.py \
      --version "$CENTER_VERSION" \
      --platform-json "$PLATFORM_JSON" \
      --out "dist/center-${CENTER_VERSION}"
```

`tools/render_center_compose.py` 需要把以下字段写入发布包：

```text
CADDY_IMAGE
POSTGRES_IMAGE
COGLINK_CENTER_IMAGE
COGLINK_CENTER_VERSION
```

## 版本清单

发布包包含：

```json
{
  "release_version": "1.0.0",
  "change_kind": "compatible",
  "components": {
    "center": {"version": "1.0.0"},
    "client": {"version": "1.0.0", "center_bound": ">=1.0.0,<1.1.0"},
    "edge": {"version": "1.0.0", "center_bound": ">=1.0.0,<1.1.0"}
  },
  "platform_images": {
    "caddy": "caddy:2.11.9-alpine",
    "postgres": "postgres:19.0-alpine"
  }
}
```

## 发布前检查

- Caddy 镜像标签不是 `latest`
- PostgreSQL 镜像标签包含明确的 major 和 minor
- Center 镜像标签与 Center 版本一致
- compose 配置可以通过 `docker compose config`
- migration 容器使用和 Center 相同的镜像版本
- `.env.example` 和 release manifest 中的平台镜像一致
- 发布包包含 install、uninstall、upgrade 和 backup 脚本
- 发布包包含 `SHA256SUMS`
