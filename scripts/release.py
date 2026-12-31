#!/usr/bin/env python3
"""Shared release tag parsing, Skill packaging, and archive validation."""

from __future__ import annotations

import argparse
import hashlib
import json
import re
import shutil
import sys
import tarfile
import tempfile
from datetime import UTC, datetime
from pathlib import Path

COMPONENTS = ("center", "client", "edge", "client-skill", "admin-skill")
SEMVER = re.compile(
    r"^(0|[1-9]\d*)\.(0|[1-9]\d*)\.(0|[1-9]\d*)"
    r"(?:-([0-9A-Za-z-]+(?:\.[0-9A-Za-z-]+)*))?"
    r"(?:\+([0-9A-Za-z-]+(?:\.[0-9A-Za-z-]+)*))?$"
)


def fail(message: str, code: int = 1) -> None:
    print(message, file=sys.stderr)
    raise SystemExit(code)


def validate_version(version: str) -> str:
    match = SEMVER.fullmatch(version)
    if not match:
        fail(f"invalid semantic version: {version}", 2)
    prerelease = match.group(4)
    if prerelease and any(part.startswith("0") and len(part) > 1 for part in prerelease.split(".")):
        fail(f"numeric prerelease identifiers cannot have leading zeroes: {version}", 2)
    return version


def parse_tag(tag: str) -> tuple[str, str]:
    matches = [(component, tag[len(component) + 2 :]) for component in COMPONENTS if tag.startswith(f"{component}-v")]
    if len(matches) != 1 or not matches[0][1]:
        fail(f"tag must match exactly one component prefix: {tag}", 2)
    component, version = matches[0]
    return component, validate_version(version)


def sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def public_admin_yaml() -> str:
    return """version: 1
center:
  api_base: https://center.example.invalid
  api_version: v1
  tls_verify: true
  ca_pem: __RUNTIME_CA_PEM__
credentials:
  admin_token: __RUNTIME_ADMIN_TOKEN__
"""


def files_for(component: str, source: Path) -> list[tuple[Path, str]]:
    if component == "client-skill":
        paths = sorted(path for path in source.joinpath("client").rglob("*") if path.is_file())
        return [(path, path.relative_to(source / "client").as_posix()) for path in paths]
    paths = sorted(path for path in source.joinpath("admin").rglob("*") if path.is_file())
    return [(path, path.relative_to(source / "admin").as_posix()) for path in paths]


def package_skill(component: str, version: str, source: Path, dist: Path) -> Path:
    expected = "client-skill" if component == "client-skill" else "admin-skill"
    if component != expected:
        fail(f"unsupported Skill component: {component}")
    version = validate_version(version)
    root_name = f"CogLink-Client-Skill-{version}" if component == "client-skill" else f"CogLink-Admin-{version}"
    staging = Path(tempfile.mkdtemp(prefix="coglink-skill-"))
    root = staging / root_name
    root.mkdir(parents=True)
    try:
        entries = files_for(component, source)
        if not entries:
            fail(f"missing source files for {component}")
        if component == "admin-skill":
            target = root / "admin.yaml"
            target.write_text(public_admin_yaml(), encoding="utf-8")
            entries.insert(0, (target, "admin.yaml"))
        for source_file, relative in entries:
            target = root / relative
            if source_file != target:
                target.parent.mkdir(parents=True, exist_ok=True)
                shutil.copy2(source_file, target)
        files = []
        for path in sorted(path for path in root.rglob("*") if path.is_file()):
            relative = path.relative_to(root).as_posix()
            files.append({"path": relative, "size": path.stat().st_size, "sha256": sha256(path), "mode": f"{path.stat().st_mode & 0o777:04o}"})
        manifest = {
            "schema": "coglink.package/v2",
            "component": component,
            "version": version,
            "center_id": "__RUNTIME_CENTER_ID__",
            "api_version": "v1",
            "platform": "any",
            "built_at": datetime.now(UTC).isoformat().replace("+00:00", "Z"),
            "commit": "__BUILD_COMMIT__",
            "reproducible": False,
            "secrets": {"embedded": False, "rotation": "edit-yaml" if component == "admin-skill" else "runtime"},
            "files": files,
        }
        (root / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
        checksum_paths = [path for path in sorted(root.rglob("*")) if path.is_file()]
        sums = "".join(f"{sha256(path)}  {path.relative_to(root).as_posix()}\n" for path in checksum_paths)
        (root / "SHA256SUMS").write_text(sums, encoding="utf-8")
        # Regenerate the manifest after adding generated files so its file list is complete.
        files = []
        for path in sorted(path for path in root.rglob("*") if path.is_file() and path.name not in {"manifest.json", "SHA256SUMS"}):
            files.append({"path": path.relative_to(root).as_posix(), "size": path.stat().st_size, "sha256": sha256(path), "mode": f"{path.stat().st_mode & 0o777:04o}"})
        # Generated metadata is deliberately excluded from manifest.files. This avoids a
        # self-referential hash and matches the supplied Skill package contract.
        manifest["files"] = files
        (root / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
        (root / "SHA256SUMS").write_text("".join(f"{sha256(path)}  {path.relative_to(root).as_posix()}\n" for path in sorted(root.rglob("*")) if path.is_file()), encoding="utf-8")
        dist.mkdir(parents=True, exist_ok=True)
        archive = dist / f"{root_name}.tar.gz"
        with tarfile.open(archive, "w:gz") as output:
            output.add(root, arcname=root_name, recursive=True)
        archives = sorted(dist.glob("*.tar.gz"))
        (dist / "SHA-256SUMS").write_text(
            "".join(f"{sha256(path)}  {path.name}\n" for path in archives), encoding="utf-8"
        )
        return archive
    finally:
        shutil.rmtree(staging, ignore_errors=True)


def main() -> int:
    parser = argparse.ArgumentParser()
    subparsers = parser.add_subparsers(dest="command", required=True)
    tag_parser = subparsers.add_parser("parse-tag")
    tag_parser.add_argument("tag")
    package_parser = subparsers.add_parser("package-skill")
    package_parser.add_argument("component", choices=("client-skill", "admin-skill"))
    package_parser.add_argument("version")
    package_parser.add_argument("source", type=Path)
    package_parser.add_argument("dist", type=Path)
    args = parser.parse_args()
    if args.command == "parse-tag":
        component, version = parse_tag(args.tag)
        print(json.dumps({"component": component, "version": version}))
    else:
        package_skill(args.component, args.version, args.source, args.dist)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
