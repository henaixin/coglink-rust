#!/usr/bin/env python3
"""Reject configured secret values and credential-shaped archive content."""

from __future__ import annotations

import ast
import json
import os
import re
import sys
import tarfile
from pathlib import Path

PLACEHOLDERS = {"change-me", "...", "…", "***", "******", "483920", "__RUNTIME_EDGE_ENROLL__", "__RUNTIME_ADMIN_TOKEN__", "__RUNTIME_CA_PEM__", "center.example.invalid"}
PEM = re.compile(rb"-----BEGIN [^-]+-----")
URL = re.compile(rb"(?:postgres|postgresql|mysql|sqlite)://[^\s\"']+", re.IGNORECASE)
KEY_VALUE = re.compile(
    rb"[\"']?[A-Za-z0-9_.-]*(?:secret|token|password|authorization|ca[_-]?pem|enroll)[A-Za-z0-9_.-]*[\"']?\s*[:=]\s*(['\"]?)([^\r\n,}\]]+)\1",
    re.IGNORECASE,
)


def clean_value(value: bytes) -> bytes:
    return value.strip().strip(b"'\"").strip()


def config_values(config: str) -> set[bytes]:
    values = set()

    def add_text(value: str) -> None:
        value = re.split(r"\s+#", value, maxsplit=1)[0].strip().strip("{},")
        if not value or value in PLACEHOLDERS or value in {"|", ">"}:
            return
        if value[:1] in {"'", '"'}:
            try:
                decoded = ast.literal_eval(value)
                if isinstance(decoded, str):
                    value = decoded
            except (SyntaxError, ValueError):
                pass
        values.add(value.encode())
        values.update(token.encode() for token in re.findall(r"[A-Za-z0-9][A-Za-z0-9_.:/+=@-]{3,}", value))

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
    sensitive = re.compile(
        r"(?m)^(?P<indent>[ \t]*)(?:-[ \t]*)?[\"']?[A-Za-z0-9_.-]*(?:secret|token|password|authorization|ca[_-]?pem|enroll)[A-Za-z0-9_.-]*[\"']?\s*:\s*(?P<value>.*)$",
        re.IGNORECASE,
    )
    lines = config.splitlines()
    for match in sensitive.finditer(config):
        value = match.group("value")
        add_text(value)
        if re.fullmatch(r"[|>](?:[+-]?[1-9]|[1-9][+-])?", value.strip()):
            indent = len(match.group("indent").replace("\t", "    "))
            line_index = config.count("\n", 0, match.start())
            for continuation in lines[line_index + 1 :]:
                if continuation.strip() and len(continuation) - len(continuation.lstrip()) <= indent:
                    break
                add_text(continuation.strip())
    for match in KEY_VALUE.finditer(config.encode()):
        add_text(match.group(2).decode(errors="ignore"))
    return values


def suspicious_values(content: bytes, structured: bool = True) -> set[bytes]:
    values = set()
    values.update(match.group(0) for match in PEM.finditer(content))
    values.update(match.group(0) for match in URL.finditer(content))
    if structured:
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
                structured = Path(member.name).suffix.lower() in {".yaml", ".yml", ".json", ".md", ".txt", ".pem", ".crt"}
                for value in suspicious_values(content, structured=structured):
                    if b"change-me" not in value and b"example.invalid" not in value and b"__RUNTIME_" not in value:
                        raise SystemExit(f"credential-shaped content found in {archive.name}:{member.name}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
