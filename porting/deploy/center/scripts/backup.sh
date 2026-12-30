#!/usr/bin/env bash
set -Eeuo pipefail

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=common.sh
source "$SCRIPT_DIR/common.sh"
require_commands
load_env

backup_root="$ROOT_DIR/backups"
timestamp="$(date -u +%Y%m%dT%H%M%SZ)"
backup_dir="$backup_root/$timestamp"
umask 077
mkdir -p "$backup_dir"

compose exec -T -e "PGPASSWORD=${POSTGRES_PASSWORD}" postgres \
    pg_dump -U "$POSTGRES_USER" -d "$POSTGRES_DB" -Fc > "$backup_dir/postgres.dump"
compose exec -T -e "PGPASSWORD=${POSTGRES_PASSWORD}" postgres \
    pg_dumpall -U "$POSTGRES_USER" --globals-only > "$backup_dir/postgres-globals.sql"

tar -czf "$backup_dir/deployment-config.tar.gz" \
    -C "$ROOT_DIR" .env compose.yaml caddy config
sha256sum "$backup_dir"/* > "$backup_dir/SHA256SUMS"
printf '%s\n' "$backup_dir"
