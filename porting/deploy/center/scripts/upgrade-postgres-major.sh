#!/usr/bin/env bash
set -Eeuo pipefail

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=common.sh
source "$SCRIPT_DIR/common.sh"
require_commands
load_env

new_image="${1:?Usage: $0 postgres:<major>.<minor>-alpine}"
[[ "$new_image" =~ ^postgres:[0-9]+\.[0-9]+-alpine$ ]] || {
    echo "expected a pinned PostgreSQL alpine image, got $new_image" >&2
    exit 2
}
old_image="${POSTGRES_IMAGE:?POSTGRES_IMAGE is required}"
old_major="$(sed -E 's#^postgres:([0-9]+)(\.[0-9]+)?-alpine$#\1#' <<< "$old_image")"
new_major="$(sed -E 's#^postgres:([0-9]+)(\.[0-9]+)?-alpine$#\1#' <<< "$new_image")"
[[ "$old_major" != "$new_major" ]] || {
    echo "the PostgreSQL major version did not change" >&2
    exit 2
}

backup_dir="$($SCRIPT_DIR/backup.sh)"
old_env="$ROOT_DIR/.env.before-postgres-major"
cp "$ENV_FILE" "$old_env"
old_volume="${POSTGRES_VOLUME_NAME:-coglink-center-postgres}"
new_volume="${COMPOSE_PROJECT_NAME:-coglink-center}-postgres-v${new_major}"
restore_old() {
    cp "$old_env" "$ENV_FILE"
    rm -f "$old_env"
    compose down --remove-orphans >/dev/null 2>&1 || true
    compose up -d --wait postgres center caddy >/dev/null 2>&1 || true
}
trap 'rm -f "$old_env"' EXIT
trap 'restore_old' ERR

compose stop caddy center postgres
write_env_value POSTGRES_IMAGE "$new_image"
write_env_value POSTGRES_VOLUME_NAME "$new_volume"
load_env
compose up -d --wait postgres

cat "$backup_dir/postgres-globals.sql" | compose exec -T -e "PGPASSWORD=${POSTGRES_PASSWORD}" postgres \
    psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -v ON_ERROR_STOP=0
cat "$backup_dir/postgres.dump" | compose exec -T -e "PGPASSWORD=${POSTGRES_PASSWORD}" postgres \
    pg_restore -U "$POSTGRES_USER" -d "$POSTGRES_DB" --clean --if-exists --no-owner --no-privileges

compose --profile tools run --rm center-migrate
compose up -d --wait center caddy
rm -f "$old_env"
trap - ERR

echo "PostgreSQL major upgrade completed"
echo "old image: $old_image"
echo "new image: $new_image"
echo "old volume preserved: $old_volume"
echo "new volume: $new_volume"
echo "backup: $backup_dir"
