#!/usr/bin/env python3
"""Refuses to release a commit that isn't on main or didn't pass every check, and a
tag that doesn't match the version in the code.

Runs in the release workflow, which sets GH_TOKEN and the GITHUB_ variables.
"""

from __future__ import annotations

import json
import os
import re
import subprocess
import sys
from pathlib import Path

REQUIRED = [
    "format", "worker", "compose", "supply-chain",
    "coordinator (ubuntu-24.04, debug-asan)",
    "coordinator (ubuntu-24.04, debug-tsan)",
    "coordinator (macos-15, debug-asan)",
]
VERSIONS = {  # where the version is written
    "coordinator/CMakeLists.txt": r"VERSION (\S+) LANGUAGES",
    "coordinator/src/version.cpp": r'return "([^"]+)"',
    "coordinator/vcpkg.json": r'"version": "([^"]+)"',
    "worker/pyproject.toml": r'^version = "([^"]+)"',
    "worker/orch_worker/__init__.py": r'^__version__ = "([^"]+)"',
}
GITHUB_ACTIONS = 15368  # the app id: another app's check with the same name doesn't count


def problems(comparison: str, runs: list[dict]) -> list[str]:
    """`comparison` is main's position relative to the commit; `runs` its check runs."""
    found = []
    if comparison not in ("ahead", "identical"):
        found.append(f"the commit is not on main (main is {comparison})")
    for name in REQUIRED:
        mine = [r for r in runs if r["name"] == name and r["app"]["id"] == GITHUB_ACTIONS]
        result = max(mine, key=lambda r: r["id"])["conclusion"] if mine else "never ran"
        if result != "success":
            found.append(f"{name}: {result or 'not finished'}")
    return found


def versions() -> dict[str, str]:
    root = Path(__file__).resolve().parents[1]
    return {path: re.search(pattern, (root / path).read_text(), re.MULTILINE)[1]
            for path, pattern in VERSIONS.items()}


def self_test() -> None:
    def run(name: str, conclusion: str | None = "success", id: int = 1, app: int = GITHUB_ACTIONS):
        return {"name": name, "conclusion": conclusion, "id": id, "app": {"id": app}}

    good = [run(name) for name in REQUIRED]
    assert problems("ahead", good) == problems("identical", good) == []
    assert problems("diverged", good) and problems("behind", good)
    assert problems("ahead", good[1:])
    assert problems("ahead", [*good[1:], run(REQUIRED[0], app=1)])
    for conclusion in ("failure", "skipped", "cancelled", None):
        assert problems("ahead", [*good, run(REQUIRED[0], conclusion, id=2)])
    assert problems("ahead", [*good, run(REQUIRED[0], "failure", id=0)]) == []  # a rerun passed
    assert len(set(versions().values())) == 1, versions()


def api(path: str) -> dict:
    return json.loads(subprocess.run(["gh", "api", path], check=True, capture_output=True).stdout)


def main() -> int:
    self_test()
    if sys.argv[1:] == ["--self-test"]:
        return 0
    repo, sha = os.environ["GITHUB_REPOSITORY"], os.environ["GITHUB_SHA"]
    runs = api(f"repos/{repo}/commits/{sha}/check-runs?per_page=100&filter=latest")
    if runs["total_count"] > 100:
        raise SystemExit("more than 100 check runs: this script reads only the first 100")
    bad = problems(api(f"repos/{repo}/compare/{sha}...main")["status"], runs["check_runs"])
    if os.environ.get("GITHUB_REF_TYPE") == "tag":
        tag = os.environ["GITHUB_REF_NAME"]
        bad += [f"{path} says {v}, not {tag}" for path, v in versions().items() if f"v{v}" != tag]
    print("\n".join(bad) or f"{sha} is on main and passed all {len(REQUIRED)} checks")
    return 1 if bad else 0


if __name__ == "__main__":
    sys.exit(main())
