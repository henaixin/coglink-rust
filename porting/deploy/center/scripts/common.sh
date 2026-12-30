#!/usr/bin/env bash
set -Eeuo pipefail

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(cd -- "$SCRIPT_DIR/.." && pwd)"
COMPOSE_FILE="$ROOT_DIR/compose.yaml"
ENV_FILE="$ROOT_DIR/.env"

require_commands() {
    command -v docker >/dev/null 2>&1 || {
        echo "docker is required" >&2
        exit 2
    }
    docker compose version >/dev/null 2>&1 || {
        echo "docker compose plugin is required" >&2
        exit 2
    }
}

load_env() {
    if [[ ! -f "$ENV_FILE" ]]; then
        echo "missing $ENV_FILE" >&2
        exit 2
    fi
    set -a
    # shellcheck disable=SC1090
    source "$ENV_FILE"
    set +a
}

compose() {
    docker compose --project-directory "$ROOT_DIR" --env-file "$ENV_FILE" -f "$COMPOSE_FILE" "$@"
}

write_env_value() {
    local key="$1"
    local value="$2"
    local tmp
    tmp="$(mktemp "$ROOT_DIR/.env.XXXXXX")"
    awk -v key="$key" -v value="$value" '
        BEGIN { updated = 0 }
        $0 ~ "^" key "=" {
            print key "=" value
            updated = 1
            next
        }
        { print }
        END {
            if (!updated) print key "=" value
        }
    ' "$ENV_FILE" > "$tmp"
    chmod 600 "$tmp"
    mv "$tmp" "$ENV_FILE"
}

assert_version() {
    [[ "$1" =~ ^[0-9]+\.[0-9]+\.[0-9]+$ ]] || {
        echo "invalid version: $1" >&2
        exit 2
    }
}
