#!/usr/bin/env bash
set -euo pipefail

usage() {
  echo "Usage: scripts/package-release.sh <version> <target> <environment> <output-directory> [component]" >&2
  exit 2
}

[[ $# == 4 || $# == 5 ]] || usage
version=$1
target=$2
environment=$3
output=$4
component=${5:-all}
python3 "$(dirname "$0")/release.py" parse-tag "center-v${version}" >/dev/null
[[ "$environment" =~ ^[a-z][a-z0-9-]*$ ]] || { echo "invalid environment: $environment" >&2; exit 2; }
[[ "$component" == all || "$component" =~ ^(center|client|edge|client-skill|admin-skill)$ ]] || { echo "invalid component: $component" >&2; exit 2; }

repo_root=$(cd "$(dirname "$0")/.." && pwd)
mkdir -p "$output"

sha256_file() {
  if command -v sha256sum >/dev/null 2>&1; then
    sha256sum "$1" | cut -d' ' -f1
  else
    shasum -a 256 "$1" | cut -d' ' -f1
  fi
}

if [[ "$component" == client-skill || "$component" == admin-skill ]]; then
  python3 "$repo_root/scripts/release.py" package-skill "$component" "$version" "$repo_root/skills" "$output"
  exit 0
fi

[[ "$component" != all ]] || { echo "binary packaging requires one component" >&2; exit 2; }
binary_dir="$repo_root/target/$target/release"
binary="$binary_dir/coglink-$component"
if [[ ! -x "$binary" && -x "$binary.exe" ]]; then
  binary="$binary.exe"
fi
[[ -x "$binary" ]] || { echo "missing release binary: $binary" >&2; exit 1; }
root_name="coglink-$component-$version-$target-$environment"
staging=$(mktemp -d)
trap 'rm -rf "$staging"' EXIT
root="$staging/$root_name"
mkdir -p "$root/bin" "$root/config"
binary_name="coglink-$component"; [[ "$binary" == *.exe ]] && binary_name="coglink-$component.exe"
install -m 0755 "$binary" "$root/bin/$binary_name"
if [[ "$target" == *windows* ]]; then
  plink="$binary_dir/plink.exe"
  [[ -f "$plink" ]] || plink="$binary_dir/coglink-plink.exe"
  [[ -f "$plink" ]] || { echo "Windows release requires Plink" >&2; exit 1; }
  install -m 0755 "$plink" "$root/bin/plink.exe"
fi
sed "s/^  id: site$/  id: $environment/" "$repo_root/configs/site.yaml.example" > "$root/config/site.yaml"

hash=$(sha256_file "$root/bin/$binary_name")
config_hash=$(sha256_file "$root/config/site.yaml")
size=$(wc -c < "$root/bin/$binary_name" | tr -d ' ')
config_size=$(wc -c < "$root/config/site.yaml" | tr -d ' ')
plink_artifact=""
if [[ -f "$root/bin/plink.exe" ]]; then
  plink_artifact=$(printf ',\n    {"path": "bin/plink.exe", "sha256": "%s", "size": %s}' \
    "$(sha256_file "$root/bin/plink.exe")" \
    "$(wc -c < "$root/bin/plink.exe" | tr -d ' ')")
fi
cat > "$root/manifest.json" <<EOF
{
  "schema_version": 1,
  "product": "coglink-rust",
  "site_id": "$environment",
  "version": "$version",
  "component": "$component",
  "target": "$target",
  "environment": "$environment",
  "config_sha256": "$config_hash",
  "plink_sha256": $(if [[ -f "$root/bin/plink.exe" ]]; then printf '"%s"' "$(sha256_file "$root/bin/plink.exe")"; else printf 'null'; fi),
  "gpui_revision": "${GPUI_REVISION:-workspace}",
  "sqlite_vec_version": "pinned",
  "embedding_model": "coglink-embedding",
  "embedding_model_revision": "v1",
  "embedding_dim": 1536,
  "artifacts": [
    {"path": "bin/$binary_name", "sha256": "$hash", "size": $size},
    {"path": "config/site.yaml", "sha256": "$config_hash", "size": $config_size}$plink_artifact
  ]
}
EOF
archive="$output/$root_name.tar.gz"
tar -C "$staging" -czf "$archive" "$root_name"
printf '%s  %s\n' "$(sha256_file "$archive")" "$(basename "$archive")" > "$output/SHA-256SUMS"
