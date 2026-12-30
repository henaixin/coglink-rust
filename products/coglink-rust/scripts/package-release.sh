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
if [[ "$version" == *-* ]]; then
    prerelease="${version#*-}"
    prerelease="${prerelease%%+*}"
    IFS='.' read -r -a prerelease_identifiers <<< "$prerelease"
    for identifier in "${prerelease_identifiers[@]}"; do
        if [[ "$identifier" =~ ^0[0-9]+$ ]]; then
            echo "numeric prerelease identifiers cannot have leading zeroes: $version" >&2
            exit 2
        fi
    done
fi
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

sha256_file() {
    if command -v sha256sum >/dev/null 2>&1; then
        sha256sum "$1" | cut -d ' ' -f 1
    elif command -v shasum >/dev/null 2>&1; then
        shasum -a 256 "$1" | cut -d ' ' -f 1
    else
        echo "sha256sum or shasum is required" >&2
        exit 1
    fi
}

binary_directory="$repo_root/target/$target/release"
pack_binary="$binary_directory/coglink-pack"
if [[ ! -x "$pack_binary" && -x "$pack_binary.exe" ]]; then
    pack_binary="$pack_binary.exe"
fi
staging_directory="$repo_root/target/package-staging/$target/$environment"
mkdir -p "$output_directory" "$staging_directory"
: > "$output_directory/SHA-256SUMS"

public_config="$(sed "s/^  id: site$/  id: $environment/" "$repo_root/configs/site.yaml.example")"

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

    if [[ -x "$pack_binary" ]]; then
        rendered_config="$(
            cd "$repo_root"
            CONFIG="$public_config" EDGE_ENROLL="__RUNTIME_EDGE_ENROLL__" CA_CRT="" \
                "$pack_binary" render "$component"
        )"
        printf '%s\n' "$rendered_config" > "$package_directory/config/site.yaml"
    else
        printf '%s\n' "$public_config" > "$package_directory/config/site.yaml"
    fi

    embedding_model="coglink-embedding"
    embedding_dim=1536
    sqlite_vec_version="pinned"
    embedding_model_revision="v1"
    if [[ -n "${CONFIG:-}" ]]; then
        metadata="$(
            cd "$repo_root"
            CONFIG="$CONFIG" "$pack_binary" metadata
        )"
        IFS=$'\t' read -r config_site_id embedding_model embedding_dim sqlite_vec_version embedding_model_revision <<< "$metadata"
    fi

    manifest="$package_directory/manifest.json"
    binary_sha256="$(sha256_file "$package_directory/bin/$binary_name")"
    config_sha256="$(sha256_file "$package_directory/config/site.yaml")"
    binary_size="$(wc -c < "$package_directory/bin/$binary_name" | tr -d ' ')"
    config_size="$(wc -c < "$package_directory/config/site.yaml" | tr -d ' ')"
    plink_sha256="null"
    plink_source=""
    for plink in "$binary_directory/plink" "$binary_directory/plink.exe" "$binary_directory/coglink-plink" "$binary_directory/coglink-plink.exe"; do
        if [[ -f "$plink" ]]; then
            plink_source="$plink"
            plink_sha256="\"$(sha256_file "$plink_source")\""
            break
        fi
    done
    plink_artifact=""
    if [[ "$target" == *windows* ]]; then
        [[ -n "$plink_source" ]] || {
            echo "Windows release requires a Plink binary" >&2
            exit 1
        }
        plink_name="plink.exe"
        install -m 0755 "$plink_source" "$package_directory/bin/$plink_name"
        plink_artifact="$(printf ',\n    {\"path\": \"bin/%s\", \"sha256\": \"%s\", \"size\": %s}' \
            "$plink_name" "$(sha256_file "$package_directory/bin/$plink_name")" \
            "$(wc -c < "$package_directory/bin/$plink_name" | tr -d ' ')")"
    fi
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
  "gpui_revision": "${GPUI_REVISION:-workspace}",
  "sqlite_vec_version": "$sqlite_vec_version",
  "embedding_model": "$embedding_model",
  "embedding_model_revision": "$embedding_model_revision",
  "embedding_dim": $embedding_dim,
  "artifacts": [
    {"path": "bin/$binary_name", "sha256": "$binary_sha256", "size": $binary_size},
    {"path": "config/site.yaml", "sha256": "$config_sha256", "size": $config_size}$plink_artifact
  ]
}
EOF

    archive="$output_directory/$package_name.tar.gz"
    tar -C "$staging_directory" -czf "$archive" "$package_name"
    printf '%s  %s\n' "$(sha256_file "$archive")" "$(basename "$archive")" >> "$output_directory/SHA-256SUMS"
done

sort -o "$output_directory/SHA-256SUMS" "$output_directory/SHA-256SUMS"
