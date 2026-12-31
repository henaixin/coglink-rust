#!/usr/bin/env python3
"""Validate release archives, manifests, internal sums, and component boundaries."""

from __future__ import annotations

import argparse
import hashlib
import json
import re
import tarfile
from pathlib import Path

from release import ADMIN_FILES, CLIENT_FILES, parse_tag


def digest(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def fail(message: str) -> None:
    raise SystemExit(message)


def expected_identity(archive: Path) -> tuple[str, str]:
    name = archive.name.removesuffix(".tar.gz")
    match = re.fullmatch(r"CogLink-(Client-Skill|Admin)-(.+)", name)
    if match:
        return ("client-skill" if match.group(1) == "Client-Skill" else "admin-skill", match.group(2))
    targets = r"(?:x86_64-unknown-linux-gnu|aarch64-unknown-linux-gnu|x86_64-pc-windows-msvc|aarch64-apple-darwin)"
    match = re.fullmatch(rf"coglink-(center|client|edge)-(.+)-{targets}-(.+)", name)
    if not match:
        fail(f"cannot infer archive identity: {archive.name}")
    return match.group(1), match.group(2)


def verify_skill(package: tarfile.TarFile, root: str, manifest: dict, component: str) -> None:
    expected_paths = set(CLIENT_FILES if component == "client-skill" else ("admin.yaml", *ADMIN_FILES))
    entries = manifest.get("files")
    if not isinstance(entries, list) or {entry.get("path") for entry in entries} != expected_paths:
        fail(f"manifest file list mismatch for {component}")
    regular = {
        member.name.removeprefix(f"{root}/")
        for member in package.getmembers()
        if member.isfile() and member.name.startswith(f"{root}/")
    }
    if regular != expected_paths | {"manifest.json", "SHA256SUMS"}:
        fail(f"archive file list mismatch for {component}")
    sums = package.extractfile(f"{root}/SHA256SUMS").read().decode().splitlines()
    expected_sums = {entry["path"]: entry["sha256"] for entry in entries}
    actual_sums = {}
    for line in sums:
        parts = line.split(maxsplit=1)
        if len(parts) != 2:
            fail(f"invalid internal checksum line in {root}")
        actual_sums[parts[1]] = parts[0]
    if actual_sums != expected_sums:
        fail(f"internal SHA256SUMS mismatch in {root}")
    for entry in entries:
        member = package.getmember(f"{root}/{entry['path']}")
        content = package.extractfile(member).read()
        if digest(content) != entry["sha256"] or len(content) != entry["size"] or f"{member.mode & 0o777:04o}" != entry["mode"]:
            fail(f"Skill file mismatch: {root}/{entry['path']}")
    if manifest.get("secrets", {}).get("embedded") is not False:
        fail(f"Skill package embeds secrets: {root}")


def verify_binary(package: tarfile.TarFile, root: str, manifest: dict, component: str) -> None:
    artifacts = manifest.get("artifacts")
    if not isinstance(artifacts, list) or not artifacts:
        fail(f"binary artifacts are missing: {root}")
    artifact_paths = set()
    for artifact in artifacts:
        path = artifact.get("path")
        if not isinstance(path, str) or path in artifact_paths:
            fail(f"binary artifact list is invalid: {root}")
        artifact_paths.add(path)
        try:
            member = package.getmember(f"{root}/{path}")
        except KeyError:
            fail(f"missing binary artifact: {root}/{path}")
        content = package.extractfile(member).read()
        if digest(content) != artifact.get("sha256") or len(content) != artifact.get("size"):
            fail(f"binary artifact mismatch: {root}/{path}")
    expected_config = next((artifact["sha256"] for artifact in artifacts if artifact["path"] == "config/site.yaml"), None)
    if expected_config is None or manifest.get("config_sha256") != expected_config:
        fail(f"config checksum field mismatch: {root}")
    plink = next((artifact for artifact in artifacts if artifact["path"] == "bin/plink.exe"), None)
    if "windows" in manifest.get("target", "") and plink is None:
        fail(f"Windows package is missing Plink: {root}")
    if plink is not None and manifest.get("plink_sha256") != plink["sha256"]:
        fail(f"Plink checksum field mismatch: {root}")


def verify_archive(archive: Path, expected_component: str | None, expected_version: str | None) -> tuple[str, str]:
    component, version = expected_identity(archive)
    if expected_component and component != expected_component:
        fail(f"archive component mismatch: {archive.name}")
    if expected_version and version != expected_version:
        fail(f"archive version mismatch: {archive.name}")
    with tarfile.open(archive) as package:
        manifests = [member for member in package.getmembers() if member.isfile() and member.name.endswith("/manifest.json")]
        if len(manifests) != 1:
            fail(f"archive must contain one manifest: {archive.name}")
        manifest_member = manifests[0]
        root = manifest_member.name.rsplit("/", 1)[0]
        manifest = json.load(package.extractfile(manifest_member))
        if manifest.get("component") != component or manifest.get("version") != version:
            fail(f"manifest identity mismatch: {archive.name}")
        if manifest.get("schema") == "coglink.package/v2":
            verify_skill(package, root, manifest, component)
        else:
            verify_binary(package, root, manifest, component)
    return component, version


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("directory", type=Path)
    parser.add_argument("--tag")
    parser.add_argument("--component", choices=("center", "client", "edge", "client-skill", "admin-skill"))
    parser.add_argument("--version")
    args = parser.parse_args()
    expected_component = args.component
    expected_version = args.version
    if args.tag:
        expected_component, expected_version = parse_tag(args.tag)
    archives = sorted(args.directory.glob("*.tar.gz"))
    sums = args.directory / "SHA-256SUMS"
    if not archives or not sums.is_file():
        fail("release directory must contain archives and SHA-256SUMS")
    checksums = {}
    for line in sums.read_text().splitlines():
        parts = line.split(maxsplit=1)
        if len(parts) != 2:
            fail("invalid SHA-256SUMS line")
        checksums[parts[1]] = parts[0]
    if set(checksums) != {archive.name for archive in archives}:
        fail("SHA-256SUMS does not contain exactly the release archives")
    identities = set()
    for archive in archives:
        if checksums[archive.name] != digest(archive.read_bytes()):
            fail(f"archive checksum mismatch: {archive.name}")
        identities.add(verify_archive(archive, expected_component, expected_version))
    components = {component for component, _ in identities}
    if len(components) != 1:
        fail("release directory mixes multiple components")
    if len(identities) != 1:
        fail("release directory mixes multiple versions")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
