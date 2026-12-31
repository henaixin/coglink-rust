#!/usr/bin/env python3
"""Reject configured secret values and credential-shaped archive content."""

from __future__ import annotations

import json
import os
import re
import sys
import tarfile
from pathlib import Path

PLACEHOLDERS = {"change-me", "__RUNTIME_EDGE_ENROLL__", "__RUNTIME_ADMIN_TOKEN__", "__RUNTIME_CA_PEM__", "center.example.invalid"}
PEM = re.compile(rb"-----BEGIN [^-]+-----")
URL = re.compile(rb"(?:postgres|postgresql|mysql|sqlite)://[^\s\"']+", re.IGNORECASE)
KEY_VALUE = re.compile(
    rb"[\"']?(?:session[_-]?secret|admin[_-]?token|enrollment[_-]?token|authorization)[\"']?\s*[:=]\s*(['\"]?)([^\r\n,}\]]+)\1",
    re.IGNORECASE,
)


def clean_value(value: bytes) -> bytes:
    return value.strip().strip(b"'\"").strip()


def config_values(config: str) -> set[bytes]:
    values = set()
    try:
        parsed = json.loads(config)
    except json.JSONDecodeError:
        parsed = None

    def collect_json(value: object) -> None:
        if isinstance(value, dict):
            for key, nested in value.items():
                if re.search(r"secret|token|password|authorization|ca[_-]?pem|enroll", str(key), re.IGNORECASE) and isinstance(nested, str) and nested not in PLACEHOLDERS:
                    values.add(nested.encode())
                collect_json(nested)
        elif isinstance(value, list):
            for nested in value:
                collect_json(nested)

    collect_json(parsed)
    for line in config.splitlines():
        if ":" not in line:
            continue
        key, value = line.split(":", 1)
        if not re.search(r"secret|token|password|authorization|ca[_-]?pem|enroll", key, re.IGNORECASE):
            continue
        value_bytes = clean_value(re.split(r"\s+#", value, maxsplit=1)[0].encode())
        if value_bytes and value_bytes.decode(errors="ignore") not in PLACEHOLDERS and value_bytes not in {b"|", b">"}:
            values.add(value_bytes)
    return values


def suspicious_values(content: bytes) -> set[bytes]:
    values = set()
    values.update(match.group(0) for match in PEM.finditer(content))
    values.update(match.group(0) for match in URL.finditer(content))
    values.update(clean_value(match.group(2)) for match in KEY_VALUE.finditer(content))
    return {
        value
        for value in values
        if value
        and b"<" not in value
        and b"`" not in value
        and b"{" not in value
        and b"}" not in value
        and not any(placeholder.encode() in value for placeholder in PLACEHOLDERS)
    }


def main() -> int:
    if len(sys.argv) != 2:
        raise SystemExit("usage: scripts/verify-no-secrets.py <release-directory>")
    configured = set()
    for name in ("CONFIG", "EDGE_ENROLL", "CA_CRT"):
        value = os.environ.get(name, "")
        if value:
            configured.add(value.encode())
            configured.update(config_values(value))
    for archive in sorted(Path(sys.argv[1]).glob("*.tar.gz")):
        with tarfile.open(archive) as package:
            for member in package.getmembers():
                if not member.isfile():
                    continue
                if Path(member.name).name == "plink.exe":
                    continue
                content = package.extractfile(member).read()
                if any(value in content for value in configured if value not in {b"change-me"}):
                    raise SystemExit(f"configured secret found in {archive.name}:{member.name}")
                for value in suspicious_values(content):
                    if b"change-me" not in value and b"example.invalid" not in value and b"__RUNTIME_" not in value:
                        raise SystemExit(f"credential-shaped content found in {archive.name}:{member.name}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
