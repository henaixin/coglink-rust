#!/usr/bin/env python3
"""Fail when configured secrets or sensitive CONFIG values enter release archives."""

import os
import re
import sys
import tarfile
from pathlib import Path

SENSITIVE_KEY_PARTS = {"secret", "token", "password", "certificate", "cert", "pem", "key", "private"}


def sensitive_config_values(config: str) -> set[str]:
    values = set()
    values.update(re.findall(r"-----BEGIN [^-]+-----.*?-----END [^-]+-----", config, re.DOTALL))
    for line in config.splitlines():
        if ":" not in line or line.lstrip().startswith("#"):
            continue
        key, value = line.split(":", 1)
        key_lower = key.strip().lower()
        key_parts = set(re.split(r"[_-]", key_lower))
        value = value.split(" #", 1)[0].strip().strip("'\"")
        is_database_url = key_lower == "url" and value.startswith(("postgres://", "mysql://", "sqlite:"))
        is_sensitive_key = bool(key_parts & SENSITIVE_KEY_PARTS) or key_lower in {"session_secret", "edge_enroll"}
        if (is_sensitive_key or is_database_url) and value and value not in {"change-me", "pinned"} and value != "|":
            values.add(value)
    return values


def main() -> int:
    if len(sys.argv) != 2:
        raise SystemExit("usage: scripts/verify-no-secrets.py <release-directory>")

    patterns = sensitive_config_values(os.environ.get("CONFIG", ""))
    for name in ("EDGE_ENROLL", "CA_CRT"):
        value = os.environ.get(name, "")
        if value:
            patterns.add(value)
    if not patterns:
        raise SystemExit("no secret values were supplied for the release scan")

    for archive in sorted(Path(sys.argv[1]).glob("*.tar.gz")):
        with tarfile.open(archive) as package:
            for member in package.getmembers():
                if not member.isfile():
                    continue
                content = package.extractfile(member).read()
                for pattern in patterns:
                    if pattern.encode() in content:
                        raise SystemExit(f"sensitive value found in {archive.name}:{member.name}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
