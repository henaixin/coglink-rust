#!/usr/bin/env python3
"""Run release gates locally without invoking GitHub or ``gh release create``."""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
from pathlib import Path

from release import parse_tag


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("tag")
    parser.add_argument("dist", type=Path)
    parser.add_argument("--release-log", type=Path)
    args = parser.parse_args()
    component, version = parse_tag(args.tag)
    commands = [
        [sys.executable, str(Path(__file__).with_name("verify-no-secrets.py")), str(args.dist)],
        [sys.executable, str(Path(__file__).with_name("verify-release.py")), str(args.dist), "--component", component, "--version", version],
    ]
    report = {"tag": args.tag, "component": component, "version": version, "release_create_calls": 0}
    try:
        for command in commands:
            subprocess.run(command, check=True)
    except subprocess.CalledProcessError as error:
        report["status"] = "failed"
        report["failed_command"] = error.cmd
        if args.release_log:
            args.release_log.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
        print(json.dumps(report), file=sys.stderr)
        return error.returncode or 1
    report["status"] = "passed"
    if args.release_log:
        args.release_log.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(report))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
