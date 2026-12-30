#!/usr/bin/env bash
set -euo pipefail

usage() {
    cat >&2 <<'EOF'
Usage: scripts/package-release.sh <version> <target> <environment> <output-directory> [component]

The release binaries must already exist under target/<target>/release.
EOF
    exit 2
}

[[ $# -eq 4 || $# -eq 5 ]] || usage

version="$1"
target="$2"
environment="$3"
output_directory="$4"
component_filter="${5:-all}"

[[ "$version" =~ ^(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)(-([0-9A-Za-z-]+(\.[0-9A-Za-z-]+)*))?(\+([0-9A-Za-z-]+(\.[0-9A-Za-z-]+)*))?$ ]] || {
    echo "version must be a semantic version without a leading v: $version" >&2
    exit 2
}
[[ "$component_filter" == "all" || "$component_filter" =~ ^(center|client|edge)$ ]] || {
    echo "component must be center, client, edge, or all: $component_filter" >&2
    exit 2
}
if [[ "${REQUIRE_CONFIG:-0}" == "1" && -z "${CONFIG:-}" ]]; then
    echo "CONFIG is required for release packaging" >&2
    exit 1
fi
[[ "$environment" =~ ^[a-z][a-z0-9-]*$ ]] || {
    echo "environment must contain lowercase letters, digits, and hyphens: $environment" >&2
    exit 2
}

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
binary_directory="$repo_root/target/$target/release"
pack_binary="$binary_directory/coglink-pack"
if [[ ! -x "$pack_binary" && -x "$pack_binary.exe" ]]; then
    pack_binary="$pack_binary.exe"
fi
staging_directory="$repo_root/target/package-staging/$target/$environment"
mkdir -p "$output_directory" "$staging_directory"
: > "$output_directory/SHA-256SUMS"

components=(center client edge)
if [[ "$component_filter" != "all" ]]; then
    components=("$component_filter")
fi

for component in "${components[@]}"; do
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
    binary_name="coglink-$component"
    if [[ "$binary" == *.exe ]]; then
        binary_name+=".exe"
    fi
    install -m 0755 "$binary" "$package_directory/bin/$binary_name"

    if [[ -n "${CONFIG:-}" ]]; then
        rendered_config="$(
            cd "$repo_root"
            CONFIG="$CONFIG" EDGE_ENROLL="${EDGE_ENROLL:-}" CA_CRT="${CA_CRT:-}" \
                "$pack_binary" render "$component"
        )"
        printf '%s\n' "$rendered_config" > "$package_directory/config/site.yaml"
    else
        sed "s/^  id: site$/  id: $environment/" \
            "$repo_root/configs/site.yaml.example" > "$package_directory/config/site.yaml"
    fi

    manifest="$package_directory/manifest.json"
    binary_sha256="$(sha256sum "$package_directory/bin/$binary_name" | cut -d ' ' -f 1)"
    config_sha256="$(sha256sum "$package_directory/config/site.yaml" | cut -d ' ' -f 1)"
    binary_size="$(wc -c < "$package_directory/bin/$binary_name" | tr -d ' ')"
    config_size="$(wc -c < "$package_directory/config/site.yaml" | tr -d ' ')"
    plink_sha256="null"
    for plink in "$binary_directory/plink" "$binary_directory/plink.exe"; do
        if [[ -f "$plink" ]]; then
            plink_sha256="\"$(sha256sum "$plink" | cut -d ' ' -f 1)\""
            break
        fi
    done
    cat > "$manifest" <<EOF
{
  "schema_version": 1,
  "product": "coglink-rust",
  "site_id": "$environment",
  "version": "$version",
  "component": "$component",
  "target": "$target",
  "environment": "$environment",
  "config_sha256": "$config_sha256",
  "plink_sha256": $plink_sha256,
  "gpui_revision": "workspace",
  "sqlite_vec_version": "pinned",
  "embedding_model": "coglink-embedding",
  "embedding_dim": 1536,
  "artifacts": [
    {"path": "bin/$binary_name", "sha256": "$binary_sha256", "size": $binary_size},
    {"path": "config/site.yaml", "sha256": "$config_sha256", "size": $config_size}
  ]
}
EOF

    archive="$output_directory/$package_name.tar.gz"
    tar -C "$staging_directory" -czf "$archive" "$package_name"
    (cd "$output_directory" && sha256sum "$(basename "$archive")" >> SHA-256SUMS)
done

sort -o "$output_directory/SHA-256SUMS" "$output_directory/SHA-256SUMS"
