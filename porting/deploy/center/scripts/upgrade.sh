#!/usr/bin/env bash
set -Eeuo pipefail

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=common.sh
source "$SCRIPT_DIR/common.sh"
require_commands
load_env

usage() {
    cat <<USAGE
Usage: $0 <center-version> [--allow-breaking] [--manifest release-manifest.json]
USAGE
}

[[ $# -ge 1 ]] || { usage >&2; exit 2; }
target="$1"
shift
allow_breaking=0
manifest=""
while [[ $# -gt 0 ]]; do
    case "$1" in
        --allow-breaking) allow_breaking=1; shift ;;
        --manifest) manifest="${2:?missing manifest path}"; shift 2 ;;
        -h|--help) usage; exit 0 ;;
        *) echo "unknown argument: $1" >&2; usage >&2; exit 2 ;;
    esac
done

assert_version "$target"
current="${COGLINK_CENTER_VERSION:?COGLINK_CENTER_VERSION is required in .env}"
assert_version "$current"
IFS=. read -r current_major current_minor current_patch <<< "$current"
IFS=. read -r target_major target_minor target_patch <<< "$target"

if (( target_major < current_major || (target_major == current_major && target_minor < current_minor) || (target_major == current_major && target_minor == current_minor && target_patch <= current_patch) )); then
    echo "target version must be newer than $current" >&2
    exit 2
fi

kind=compatible
if (( target_major != current_major )); then
    kind=major
elif (( target_minor != current_minor )); then
    kind=breaking
fi

if [[ "$kind" != compatible && "$allow_breaking" -ne 1 ]]; then
    echo "$kind upgrade requires --allow-breaking" >&2
    echo "client and edge must be upgraded from the same release train before traffic resumes" >&2
    exit 3
fi

if [[ "$kind" != compatible && -z "$manifest" ]]; then
    echo "$kind upgrade requires --manifest release-manifest.json" >&2
    exit 2
fi

if [[ -n "$manifest" ]]; then
    python3 - "$manifest" "$target" "$kind" <<'PY'
import json
import sys
from pathlib import Path
path, target, kind = sys.argv[1:]
data = json.loads(Path(path).read_text(encoding='utf-8'))
if data.get('release_version') != target:
    raise SystemExit(f'manifest release_version does not match {target}')
if data.get('change_kind') != kind:
    raise SystemExit(f'manifest change_kind does not match {kind}')
for component in ('center', 'client', 'edge'):
    if component not in data.get('components', {}):
        raise SystemExit(f'manifest missing {component}')
PY
fi

backup_dir="$($SCRIPT_DIR/backup.sh)"
env_backup="$ROOT_DIR/.env.before-upgrade"
cp "$ENV_FILE" "$env_backup"
write_env_value COGLINK_CENTER_VERSION "$target"
load_env

if ! compose pull center center-migrate || ! compose --profile tools run --rm center-migrate || ! compose up -d --wait; then
    cp "$env_backup" "$ENV_FILE"
    load_env
    echo "upgrade failed; restored previous .env from $env_backup" >&2
    echo "database backup: $backup_dir" >&2
    exit 1
fi

rm -f "$env_backup"

compose ps
echo "Center upgraded from $current to $target"
echo "database backup: $backup_dir"
