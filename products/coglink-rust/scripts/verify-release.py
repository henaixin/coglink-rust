#!/usr/bin/env python3
"""Validate release archives, their manifests, and the release checksum file."""

import hashlib
import json
import sys
import tarfile
from pathlib import Path


def main() -> int:
    if len(sys.argv) != 2:
        raise SystemExit("usage: scripts/verify-release.py <release-directory>")

    directory = Path(sys.argv[1])
    archives = sorted(directory.glob("*.tar.gz"))
    if not archives:
        raise SystemExit("release directory does not contain any archives")

    checksum_file = directory / "SHA-256SUMS"
    checksums = {}
    for line in checksum_file.read_text(encoding="utf-8").splitlines():
        digest, name = line.split(maxsplit=1)
        checksums[name] = digest
    for archive in archives:
        digest = hashlib.sha256(archive.read_bytes()).hexdigest()
        if checksums.get(archive.name) != digest:
            raise SystemExit(f"archive checksum mismatch: {archive.name}")
        with tarfile.open(archive) as package:
            manifest_name = next(
                name for name in package.getnames() if name.endswith("/manifest.json")
            )
            manifest = json.load(package.extractfile(manifest_name))
            if not manifest.get("site_id") or not manifest.get("component"):
                raise SystemExit(f"manifest identity is incomplete: {archive.name}")
            root = manifest_name.rsplit("/", 1)[0]
            for artifact in manifest["artifacts"]:
                content = package.extractfile(f"{root}/{artifact['path']}").read()
                if hashlib.sha256(content).hexdigest() != artifact["sha256"]:
                    raise SystemExit(f"manifest hash mismatch: {archive.name}:{artifact['path']}")
            config_artifact = next(
                artifact for artifact in manifest["artifacts"] if artifact["path"] == "config/site.yaml"
            )
            if manifest.get("config_sha256") != config_artifact["sha256"]:
                raise SystemExit(f"config checksum field mismatch: {archive.name}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
