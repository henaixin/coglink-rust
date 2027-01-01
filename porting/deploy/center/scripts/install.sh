#!/usr/bin/env bash
set -Eeuo pipefail

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=common.sh
source "$SCRIPT_DIR/common.sh"
require_commands

usage() {
    cat <<USAGE
Usage: $0 [--domain example.com] [--version 1.0.0] [--skip-platform-refresh]
USAGE
}

domain=""
version=""
skip_platform_refresh=0
while [[ $# -gt 0 ]]; do
    case "$1" in
        --domain) domain="${2:?missing domain}"; shift 2 ;;
        --version) version="${2:?missing version}"; shift 2 ;;
        --skip-platform-refresh) skip_platform_refresh=1; shift ;;
        -h|--help) usage; exit 0 ;;
        *) echo "unknown argument: $1" >&2; usage >&2; exit 2 ;;
    esac
done

mkdir -p "$ROOT_DIR/config" "$ROOT_DIR/caddy" "$ROOT_DIR/backups" "$ROOT_DIR/logs"
umask 077

if [[ ! -f "$ENV_FILE" ]]; then
    cp "$ROOT_DIR/.env.example" "$ENV_FILE"
    chmod 600 "$ENV_FILE"
fi
load_env

if [[ -n "$domain" ]]; then
    write_env_value COGLINK_DOMAIN "$domain"
fi
if [[ -n "$version" ]]; then
    assert_version "$version"
    write_env_value COGLINK_CENTER_VERSION "$version"
fi

load_env
if [[ -z "${COGLINK_DOMAIN:-}" || "$COGLINK_DOMAIN" == "center.example.com" ]]; then
    echo "set COGLINK_DOMAIN in $ENV_FILE or pass --domain" >&2
    exit 2
fi

if [[ "$skip_platform_refresh" -eq 0 ]]; then
    resolved="$(python3 "$SCRIPT_DIR/resolve-platform-images.py" --json)"
    caddy_image="$(python3 -c 'import json,sys; print(json.loads(sys.argv[1])["caddy_image"])' "$resolved")"
    postgres_image="$(python3 -c 'import json,sys; print(json.loads(sys.argv[1])["postgres_image"])' "$resolved")"
    write_env_value CADDY_IMAGE "$caddy_image"
    write_env_value POSTGRES_IMAGE "$postgres_image"
fi

load_env
if [[ -z "${POSTGRES_PASSWORD:-}" || "$POSTGRES_PASSWORD" == "replace-with-a-long-url-safe-secret" ]]; then
    write_env_value POSTGRES_PASSWORD "$(python3 -c 'import secrets; print(secrets.token_hex(32))')"
fi
if [[ -z "${COGLINK_SESSION_SECRET:-}" || "$COGLINK_SESSION_SECRET" == "replace-with-a-long-random-secret" ]]; then
    write_env_value COGLINK_SESSION_SECRET "$(python3 -c 'import secrets; print(secrets.token_hex(32))')"
fi
if [[ -z "${COGLINK_CLIENT_SECRET:-}" || "$COGLINK_CLIENT_SECRET" == "replace-with-a-long-client-secret" ]]; then
    write_env_value COGLINK_CLIENT_SECRET "$(python3 -c 'import secrets; print(secrets.token_hex(32))')"
fi
if [[ -z "${COGLINK_EDGE_ENROLL_TOKEN:-}" || "$COGLINK_EDGE_ENROLL_TOKEN" == "replace-with-a-long-edge-enroll-token" ]]; then
    write_env_value COGLINK_EDGE_ENROLL_TOKEN "$(python3 -c 'import secrets; print(secrets.token_hex(32))')"
fi
load_env

if [[ ! -f "$ROOT_DIR/config/center.yaml" ]]; then
    cp "$ROOT_DIR/config/center.yaml.example" "$ROOT_DIR/config/center.yaml"
    sed -i \
        -e "s/__COGLINK_DOMAIN__/${COGLINK_DOMAIN}/g" \
        -e "s/__POSTGRES_PASSWORD__/${POSTGRES_PASSWORD}/g" \
        -e "s/__COGLINK_SESSION_SECRET__/${COGLINK_SESSION_SECRET:-replace-in-secret}/g" \
        -e "s/__COGLINK_CLIENT_ID__/${COGLINK_CLIENT_ID:-client-site}/g" \
        -e "s/__COGLINK_CLIENT_SECRET__/${COGLINK_CLIENT_SECRET:-replace-in-secret}/g" \
        -e "s/__COGLINK_EDGE_ENROLL_TOKEN__/${COGLINK_EDGE_ENROLL_TOKEN:-replace-in-secret}/g" \
        "$ROOT_DIR/config/center.yaml"
    chmod 600 "$ROOT_DIR/config/center.yaml"
fi

compose config >/dev/null
compose pull postgres center caddy
compose --profile tools run --rm center-migrate
compose up -d --wait
compose ps

if [[ "$(id -u)" -eq 0 ]]; then
    run_user="${SUDO_USER:-root}"
    cron_file="/etc/cron.d/coglink-platform-upgrade"
    cat > "$cron_file" <<CRON
SHELL=/bin/bash
PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin
${COGLINK_PLATFORM_UPGRADE_SCHEDULE:-17 3 * * *} ${run_user} $SCRIPT_DIR/upgrade-platform.sh --scheduled >> $ROOT_DIR/logs/platform-upgrade.log 2>&1
CRON
    chmod 644 "$cron_file"
    echo "installed cron job $cron_file"
else
    echo "install completed without a system cron entry because the script was not run as root" >&2
fi
