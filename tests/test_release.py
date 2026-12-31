import json
import subprocess
import sys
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
