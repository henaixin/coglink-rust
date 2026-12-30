#!/usr/bin/env bash
set -Eeuo pipefail

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=common.sh
source "$SCRIPT_DIR/common.sh"
require_commands
load_env

purge=0
confirmed=0
for arg in "$@"; do
    case "$arg" in
        --purge-data) purge=1 ;;
        --yes) confirmed=1 ;;
        -h|--help)
            echo "Usage: $0 [--purge-data --yes]"
            exit 0
            ;;
        *) echo "unknown argument: $arg" >&2; exit 2 ;;
    esac
done

compose down --remove-orphans

if [[ "$purge" -eq 1 ]]; then
    if [[ "$confirmed" -ne 1 ]]; then
        echo "--purge-data permanently removes PostgreSQL, Center and Caddy volumes" >&2
        echo "rerun with --purge-data --yes" >&2
        exit 2
    fi
    compose down --volumes --remove-orphans
fi

if [[ "$(id -u)" -eq 0 ]]; then
    rm -f /etc/cron.d/coglink-platform-upgrade
fi

if [[ "$purge" -eq 1 ]]; then
    echo "CogLink Center stopped and persistent volumes removed"
else
    echo "CogLink Center stopped; persistent volumes and configuration were preserved"
fi
