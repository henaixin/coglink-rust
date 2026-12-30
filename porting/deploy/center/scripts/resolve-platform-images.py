#!/usr/bin/env python3
"""Resolve the latest stable Caddy and PostgreSQL image tags.

Caddy comes from the official caddyserver/caddy GitHub release.
PostgreSQL comes from the official Docker Hub library/postgres tags.
"""
from __future__ import annotations

import argparse
import json
import re
import urllib.request
from datetime import datetime, timezone


def fetch_json(url: str) -> object:
    request = urllib.request.Request(
        url,
        headers={"Accept": "application/vnd.github+json", "User-Agent": "coglink-release"},
    )
    with urllib.request.urlopen(request, timeout=20) as response:
        return json.load(response)


def resolve() -> dict[str, str]:
    caddy = fetch_json("https://api.github.com/repos/caddyserver/caddy/releases/latest")
    if not isinstance(caddy, dict) or not isinstance(caddy.get("tag_name"), str):
        raise RuntimeError("official Caddy release response has no tag_name")
    caddy_version = caddy["tag_name"].removeprefix("v")
    if not re.fullmatch(r"\d+\.\d+\.\d+", caddy_version):
        raise RuntimeError(f"unexpected Caddy version {caddy_version!r}")

    postgres = fetch_json(
        "https://hub.docker.com/v2/repositories/library/postgres/tags"
        "?page_size=100&ordering=last_updated"
    )
    if not isinstance(postgres, dict) or not isinstance(postgres.get("results"), list):
        raise RuntimeError("official PostgreSQL image response has no results")
    postgres_versions = []
    for item in postgres["results"]:
        if not isinstance(item, dict) or not isinstance(item.get("name"), str):
            continue
        match = re.fullmatch(r"(\d+)\.(\d+)-alpine", item["name"])
        if match:
            postgres_versions.append((int(match.group(1)), int(match.group(2))))
    if not postgres_versions:
        raise RuntimeError("no stable PostgreSQL alpine version tag found")
    postgres_major, postgres_minor = max(postgres_versions)
    postgres_version = f"{postgres_major}.{postgres_minor}"

    return {
        "caddy_version": caddy_version,
        "caddy_image": f"caddy:{caddy_version}-alpine",
        "postgres_major": str(postgres_major),
        "postgres_version": postgres_version,
        "postgres_image": f"postgres:{postgres_version}-alpine",
        "resolved_at": datetime.now(timezone.utc).replace(microsecond=0).isoformat(),
    }


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--json", action="store_true")
    args = parser.parse_args()
    result = resolve()
    if args.json:
        print(json.dumps(result, sort_keys=True))
    else:
        for key, value in result.items():
            print(f"{key}={value}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
