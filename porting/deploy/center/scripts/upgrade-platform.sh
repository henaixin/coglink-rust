#!/usr/bin/env bash
set -Eeuo pipefail

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=common.sh
source "$SCRIPT_DIR/common.sh"
require_commands
load_env

scheduled=0
allow_pg_major=0
for arg in "$@"; do
    case "$arg" in
        --scheduled) scheduled=1 ;;
        --allow-postgres-major) allow_pg_major=1 ;;
        -h|--help)
            echo "Usage: $0 [--scheduled] [--allow-postgres-major]"
            exit 0
            ;;
        *) echo "unknown argument: $arg" >&2; exit 2 ;;
    esac
done

if [[ "$scheduled" -eq 1 ]] && command -v flock >/dev/null 2>&1; then
    exec 9>"$ROOT_DIR/.platform-upgrade.lock"
    flock -n 9 || { echo "another platform upgrade is already running"; exit 0; }
fi

resolved="$(python3 "$SCRIPT_DIR/resolve-platform-images.py" --json)"
latest_caddy="$(python3 -c 'import json,sys; print(json.loads(sys.argv[1])["caddy_image"])' "$resolved")"
latest_postgres="$(python3 -c 'import json,sys; print(json.loads(sys.argv[1])["postgres_image"])' "$resolved")"
current_caddy="${CADDY_IMAGE:?CADDY_IMAGE is required}"
current_postgres="${POSTGRES_IMAGE:?POSTGRES_IMAGE is required}"

if [[ "$latest_caddy" == "$current_caddy" && "$latest_postgres" == "$current_postgres" ]]; then
    echo "platform images are current"
    exit 0
fi

backup_dir="$($SCRIPT_DIR/backup.sh)"

if [[ "$latest_caddy" != "$current_caddy" ]]; then
    write_env_value CADDY_IMAGE "$latest_caddy"
    load_env
    compose pull caddy
    compose up -d --no-deps --wait caddy
    echo "Caddy upgraded to $latest_caddy"
fi

if [[ "$latest_postgres" != "$current_postgres" ]]; then
    current_pg_major="$(sed -E 's#^postgres:([0-9]+).*#\1#' <<< "$current_postgres")"
    latest_pg_major="$(sed -E 's#^postgres:([0-9]+).*#\1#' <<< "$latest_postgres")"
    if [[ "$current_pg_major" != "$latest_pg_major" ]]; then
        pending="$ROOT_DIR/backups/postgres-major-upgrade.pending"
        printf 'current=%s\nlatest=%s\nbackup=%s\n' "$current_postgres" "$latest_postgres" "$backup_dir" > "$pending"
        if [[ "$allow_pg_major" -ne 1 && "${COGLINK_AUTO_POSTGRES_MAJOR_UPGRADE:-false}" != true ]]; then
            echo "PostgreSQL major upgrade is pending at $pending" >&2
            echo "run with --allow-postgres-major after reviewing the backup" >&2
            exit 3
        fi
        if [[ "$allow_pg_major" -eq 1 || "${COGLINK_AUTO_POSTGRES_MAJOR_UPGRADE:-false}" == true ]]; then
            "$SCRIPT_DIR/upgrade-postgres-major.sh" "$latest_postgres"
            exit 0
        fi
        echo "automatic PostgreSQL major migration is disabled" >&2
        echo "run with --allow-postgres-major after reviewing the backup" >&2
        echo "backup: $backup_dir" >&2
        exit 4
    fi

    write_env_value POSTGRES_IMAGE "$latest_postgres"
    load_env
    compose pull postgres
    compose up -d --no-deps --wait postgres
    compose up -d --wait center caddy
    echo "PostgreSQL upgraded to $latest_postgres"
fi

echo "platform upgrade completed"
echo "backup: $backup_dir"
