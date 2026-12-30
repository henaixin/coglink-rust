#!/usr/bin/env bash
set -euo pipefail

usage() {
    cat >&2 <<'EOF'
Usage: scripts/package-release.sh <version> <target> <environment> <output-directory>

The release binaries must already exist under target/<target>/release.
EOF
    exit 2
}

[[ $# -eq 4 ]] || usage

version="$1"
target="$2"
environment="$3"
output_directory="$4"

[[ "$version" =~ ^[0-9]+\.[0-9]+\.[0-9]+([+-][0-9A-Za-z.-]+)?$ ]] || {
    echo "version must be a semantic version without a leading v: $version" >&2
    exit 2
}
[[ "$environment" =~ ^[a-z][a-z0-9-]*$ ]] || {
    echo "environment must contain lowercase letters, digits, and hyphens: $environment" >&2
    exit 2
}

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
binary_directory="$repo_root/target/$target/release"
staging_directory="$repo_root/target/package-staging/$target/$environment"
mkdir -p "$output_directory" "$staging_directory"
: > "$output_directory/SHA-256SUMS"

for component in center client edge; do
    binary="$binary_directory/coglink-$component"
    if [[ ! -x "$binary" && -x "$binary.exe" ]]; then
        binary="$binary.exe"
    fi
    [[ -x "$binary" ]] || {
        echo "missing release binary: $binary_directory/coglink-$component(.exe)" >&2
        exit 1
    }

    package_name="coglink-$component-$version-$target-$environment"
    package_directory="$staging_directory/$package_name"
    rm -rf "$package_directory"
    mkdir -p "$package_directory/bin" "$package_directory/config"
    install -m 0755 "$binary" "$package_directory/bin/coglink-$component"

    # The public template is safe to ship. The environment id is the only
    # release-specific value materialized here. Secrets are injected at run time.
    sed "s/^  id: site$/  id: $environment/" \
        "$repo_root/configs/site.yaml.example" > "$package_directory/config/site.yaml"

    manifest="$package_directory/manifest.json"
    binary_sha256="$(sha256sum "$package_directory/bin/coglink-$component" | cut -d ' ' -f 1)"
    config_sha256="$(sha256sum "$package_directory/config/site.yaml" | cut -d ' ' -f 1)"
    binary_size="$(wc -c < "$package_directory/bin/coglink-$component" | tr -d ' ')"
    config_size="$(wc -c < "$package_directory/config/site.yaml" | tr -d ' ')"
    cat > "$manifest" <<EOF
{
  "schema_version": 1,
  "product": "coglink-rust",
  "version": "$version",
  "component": "$component",
  "target": "$target",
  "environment": "$environment",
  "artifacts": [
    {"path": "bin/coglink-$component", "sha256": "$binary_sha256", "size": $binary_size},
    {"path": "config/site.yaml", "sha256": "$config_sha256", "size": $config_size}
  ]
}
EOF

    archive="$output_directory/$package_name.tar.gz"
    tar -C "$staging_directory" -czf "$archive" "$package_name"
    (cd "$output_directory" && sha256sum "$(basename "$archive")" >> SHA-256SUMS)
done

sort -o "$output_directory/SHA-256SUMS" "$output_directory/SHA-256SUMS"
