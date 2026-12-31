#!/usr/bin/env python3
"""Validate every archive, manifest entry, and aggregate checksum."""

from __future__ import annotations

import hashlib
import json
import sys
import tarfile
from pathlib import Path


def digest(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def main() -> int:
    if len(sys.argv) != 2:
        raise SystemExit("usage: scripts/verify-release.py <release-directory>")
    directory = Path(sys.argv[1])
    archives = sorted(directory.glob("*.tar.gz"))
    sums = directory / "SHA-256SUMS"
    if not archives or not sums.is_file():
        raise SystemExit("release directory must contain archives and SHA-256SUMS")
    checksums = {parts[1]: parts[0] for line in sums.read_text().splitlines() if (parts := line.split(maxsplit=1)) and len(parts) == 2}
    if set(checksums) != {archive.name for archive in archives}:
        raise SystemExit("SHA-256SUMS does not contain exactly the release archives")
    for archive in archives:
        if checksums[archive.name] != digest(archive.read_bytes()):
            raise SystemExit(f"archive checksum mismatch: {archive.name}")
        with tarfile.open(archive) as package:
            members = {member.name: member for member in package.getmembers() if member.isfile()}
            manifests = [name for name in members if name.endswith("/manifest.json")]
            if len(manifests) != 1:
                raise SystemExit(f"archive must contain one manifest: {archive.name}")
            manifest_name = manifests[0]
            manifest = json.load(package.extractfile(manifest_name))
            root = manifest_name.rsplit("/", 1)[0]
            if not manifest.get("component") or not manifest.get("version"):
                raise SystemExit(f"manifest identity is incomplete: {archive.name}")
            for artifact in manifest.get("artifacts", []):
                member_name = f"{root}/{artifact['path']}"
                if member_name not in members:
                    raise SystemExit(f"missing manifest artifact: {archive.name}:{artifact['path']}")
                content = package.extractfile(members[member_name]).read()
                if digest(content) != artifact["sha256"] or len(content) != artifact["size"]:
                    raise SystemExit(f"manifest artifact mismatch: {archive.name}:{artifact['path']}")
            if manifest.get("schema") == "coglink.package/v2":
                for entry in manifest.get("files", []):
                    member_name = f"{root}/{entry['path']}"
                    if member_name not in members:
                        raise SystemExit(f"missing Skill file: {archive.name}:{entry['path']}")
                    content = package.extractfile(members[member_name]).read()
                    if digest(content) != entry["sha256"] or len(content) != entry["size"]:
                        raise SystemExit(f"Skill file mismatch: {archive.name}:{entry['path']}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
