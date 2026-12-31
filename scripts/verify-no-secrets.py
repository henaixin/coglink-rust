#!/usr/bin/env python3
"""Reject configured secret values and credential-shaped archive content."""

from __future__ import annotations

import os
import re
import sys
import tarfile
from pathlib import Path

PLACEHOLDERS = {"change-me", "__RUNTIME_EDGE_ENROLL__", "__RUNTIME_ADMIN_TOKEN__", "__RUNTIME_CA_PEM__", "center.example.invalid"}
PATTERNS = (
    re.compile(rb"-----BEGIN [^-]+-----"),
    re.compile(rb"(?:postgres|mysql|sqlite)://[^\s\"']+"),
    re.compile(rb"(?:session[_-]?secret|admin[_-]?token|enrollment[_-]?token|authorization)\s*[:=]\s*[^\s\"']+", re.IGNORECASE),
)


def main() -> int:
    if len(sys.argv) != 2:
        raise SystemExit("usage: scripts/verify-no-secrets.py <release-directory>")
    configured = {value.encode() for value in (os.environ.get(name, "") for name in ("CONFIG", "EDGE_ENROLL", "CA_CRT")) if value and value not in PLACEHOLDERS}
    for archive in sorted(Path(sys.argv[1]).glob("*.tar.gz")):
        with tarfile.open(archive) as package:
            for member in package.getmembers():
                if not member.isfile():
                    continue
                content = package.extractfile(member).read()
                if any(value in content for value in configured):
                    raise SystemExit(f"configured secret found in {archive.name}:{member.name}")
                if Path(member.name).suffix.lower() not in {".yaml", ".yml", ".json", ".pem", ".crt"}:
                    continue
                for pattern in PATTERNS:
                    for match in pattern.finditer(content):
                        value = match.group(0)
                        if not any(placeholder in value for placeholder in (b"change-me", b"example.invalid", b"__RUNTIME_")):
                            raise SystemExit(f"credential-shaped content found in {archive.name}:{member.name}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
