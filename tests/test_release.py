import hashlib
import json
import os
import shutil
import subprocess
import sys
import tarfile
from pathlib import Path

ROOT = Path(__file__).parents[1]
RELEASE = ROOT / "scripts" / "release.py"


def run(*arguments: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, str(RELEASE), *arguments],
        check=False,
        cwd=ROOT,
        text=True,
        capture_output=True,
    )


def test_component_tags_map_one_to_one() -> None:
    for tag, component in (
        ("center-v2.3.0", "center"),
        ("client-v2.3.0", "client"),
        ("edge-v2.3.0", "edge"),
        ("client-skill-v2.3.0", "client-skill"),
        ("admin-skill-v2.3.2", "admin-skill"),
    ):
        result = run("parse-tag", tag)
        assert result.returncode == 0
        assert json.loads(result.stdout)["component"] == component


def test_invalid_tag_and_semver_are_rejected() -> None:
    assert run("parse-tag", "v2.3.0").returncode == 2
    assert run("parse-tag", "client-v2.03.0").returncode == 2


def test_semver_allows_alphanumeric_prerelease_starting_with_zero() -> None:
    result = run("parse-tag", "center-v1.2.3-0a")
    assert result.returncode == 0
    assert json.loads(result.stdout)["version"] == "1.2.3-0a"


def test_skill_package_has_only_manifest_files(tmp_path: Path) -> None:
    dist = tmp_path / "dist"
    result = run("package-skill", "admin-skill", "2.3.2", "skills", str(dist))
    assert result.returncode == 0, result.stderr
    archive = dist / "CogLink-Admin-2.3.2.tar.gz"
    assert archive.is_file()
    listing = subprocess.run(["tar", "-tzf", str(archive)], text=True, capture_output=True, check=True).stdout
    assert "admin.yaml" in listing
    assert "manifest.json" in listing
    assert "admin-000000" not in listing


def test_skill_archives_match_allowlists_and_internal_sums(tmp_path: Path) -> None:
    for component, version, root_name, expected_count in (
        ("client-skill", "2.3.0", "CogLink-Client-Skill-2.3.0", 35),
        ("admin-skill", "2.3.2", "CogLink-Admin-2.3.2", 6),
    ):
        dist = tmp_path / component
        result = run("package-skill", component, version, "skills", str(dist))
        assert result.returncode == 0, result.stderr
        archive = dist / f"{root_name}.tar.gz"
        with tarfile.open(archive) as package:
            files = [member.name for member in package.getmembers() if member.isfile()]
            assert len(files) == expected_count
            assert all(name.startswith(f"{root_name}/") for name in files)
        assert subprocess.run(
            [sys.executable, str(ROOT / "scripts" / "verify-release.py"), str(dist), "--tag", f"{component}-v{version}"],
            check=False,
        ).returncode == 0


def test_extra_and_missing_skill_files_fail(tmp_path: Path) -> None:
    source = tmp_path / "skills"
    shutil.copytree(ROOT / "skills", source)
    (source / "client" / ".env").write_text("Authorization: sentinel\n", encoding="utf-8")
    result = run("package-skill", "client-skill", "2.3.0", str(source), str(tmp_path / "extra"))
    assert result.returncode == 1

    shutil.rmtree(source)
    shutil.copytree(ROOT / "skills", source)
    (source / "client" / "ask" / "SKILL.md").unlink()
    result = run("package-skill", "client-skill", "2.3.0", str(source), str(tmp_path / "missing"))
    assert result.returncode == 1


def test_sensitive_json_keys_are_rejected(tmp_path: Path) -> None:
    source = tmp_path / "skills"
    shutil.copytree(ROOT / "skills", source)
    flow = source / "client" / "crip" / "flows" / "camera-add.json"
    flow.write_text(flow.read_text(encoding="utf-8") + '\n{"admin_token": "SENTINEL_VALUE"}\n', encoding="utf-8")
    dist = tmp_path / "dist"
    result = run("package-skill", "client-skill", "2.3.0", str(source), str(dist))
    assert result.returncode == 0, result.stderr
    scan = subprocess.run(
        [sys.executable, str(ROOT / "scripts" / "verify-no-secrets.py"), str(dist)],
        check=False,
    )
    assert scan.returncode == 1


def test_config_secret_values_support_json_and_inline_comments(tmp_path: Path) -> None:
    root = tmp_path / "root"
    root.mkdir()
    archive = tmp_path / "release.tar.gz"
    sums = tmp_path / "SHA-256SUMS"
    content = root / "flow.txt"
    content.write_text("SENTINEL_CONFIG", encoding="utf-8")
    subprocess.run(["tar", "-czf", str(archive), "-C", str(tmp_path), "root"], check=True)
    sums.write_text(f"{hashlib.sha256(archive.read_bytes()).hexdigest()}  release.tar.gz\n", encoding="utf-8")
    scanner = [sys.executable, str(ROOT / "scripts" / "verify-no-secrets.py"), str(tmp_path)]
    for config in (
        '{"security":{"session_secret":"SENTINEL_CONFIG"}}',
        "session_secret: SENTINEL_CONFIG # comment",
        "security:\n  ca_pem: |\n    SENTINEL_CONFIG\n",
        "{session_secret: SENTINEL_CONFIG}",
        'session_secret: "x \\"SENTINEL_CONFIG\\""',
        "security:\n  session_secret: |\n    SENTINEL_CONFIG\n",
        "admin_token: |\n  SENTINEL_CONFIG\n",
        "db_password: SENTINEL_CONFIG # comment",
        "session_secret: |2\n    SENTINEL_CONFIG\n",
        "session_secret: |-2\n    SENTINEL_CONFIG\n",
        "ca_pem: >2\n    SENTINEL_CONFIG\n",
        "items:\n  - admin_token: |\n      SENTINEL_CONFIG\n",
        "security.session_secret: |\n  SENTINEL_CONFIG\n",
        "{ca_pem: SENTINEL_CONFIG}",
        "{db_password: SENTINEL_CONFIG}",
        "{password: SENTINEL_CONFIG}",
    ):
        result = subprocess.run(scanner, check=False, env={**os.environ, "CONFIG": config})
        assert result.returncode == 1


def test_placeholder_chomp_markers_do_not_fail_clean_archives(tmp_path: Path) -> None:
    dist = tmp_path / "dist"
    result = run("package-skill", "client-skill", "2.3.0", "skills", str(dist))
    assert result.returncode == 0, result.stderr
    scan = subprocess.run(
        [sys.executable, str(ROOT / "scripts" / "verify-no-secrets.py"), str(dist)],
        check=False,
        env={**os.environ, "CONFIG": "session_secret: |-\n  change-me\n"},
    )
    assert scan.returncode == 0
