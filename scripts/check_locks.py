#!/usr/bin/env python3
"""Checks that every Python lock file matches what it was made from.

CI and the images install from the lock files. Dependabot changes only the files they
are made from, so without this check its pull requests would pass on the old versions.
To fix a failure: pip install uv && scripts/lock_python.sh
"""

from __future__ import annotations

import re
import sys
import tomllib
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
# The same sources as in lock_python.sh. An extra is written after a '#'.
LOCKS = {
    "worker/requirements.lock": ["worker/pyproject.toml"],
    "worker/requirements-test.lock": ["worker/pyproject.toml", "worker/pyproject.toml#test"],
    "requirements-dev.lock": ["requirements-dev.txt"],
    "tests/integration/requirements.lock": [
        "tests/integration/requirements.txt", "worker/pyproject.toml"],
}
PIN = re.compile(r"([\w.-]+)(?:\[[^\]]*\])?\s*==\s*([^\s;\\,]+)")


def pins(lines: list[str]) -> tuple[dict[str, str], list[str]]:
    """The version each line asks for, and the lines that don't name exactly one."""
    found, loose = {}, []
    for line in lines:
        line = line.split(" #")[0].strip()
        if not line or line.startswith(("#", "--hash")):
            continue
        if m := PIN.match(line):
            found[re.sub(r"[-_.]+", "-", m[1]).lower()] = m[2]
        else:
            loose.append(line)
    return found, loose


def problems(wanted: list[str], lock: list[str]) -> list[str]:
    locked, _ = pins(lock)
    asked, loose = pins(wanted)
    return [f"{line} is not an exact version" for line in loose] + [
        f"{name} is {locked.get(name, 'missing')}, not {version}"
        for name, version in asked.items() if locked.get(name) != version]


def requirements(source: str) -> list[str]:
    path, _, extra = source.partition("#")
    text = (ROOT / path).read_text()
    if not path.endswith(".toml"):
        return text.splitlines()
    project = tomllib.loads(text)["project"]
    return project["optional-dependencies"][extra] if extra else project["dependencies"]


def self_test() -> None:
    lock = ["a-b==1.0 \\", "    --hash=sha256:00", "c==2 ; python_version < '3.13' \\"]
    assert problems(["A_b[x,y]==1.0", "c==2", "# note", ""], lock) == []
    for bad in ("a-b==1.0.1", "c==3", "d==1", "c>=2", "c"):
        assert problems([bad], lock), bad


def main() -> int:
    self_test()
    bad = [f"{lock}: {p}" for lock, sources in LOCKS.items()
           for p in problems([r for s in sources for r in requirements(s)],
                             (ROOT / lock).read_text().splitlines())]
    known = {ROOT / lock for lock in LOCKS}
    folders = [ROOT, ROOT / ".github", *ROOT.glob("*/"), ROOT / "tests/integration"]
    bad += [f"{path.relative_to(ROOT)}: not listed in {Path(__file__).name}"
            for folder in folders for path in folder.glob("*.lock") if path not in known]
    print("\n".join(sorted(set(bad))) or f"{len(LOCKS)} lock files match their sources")
    return 1 if bad else 0


if __name__ == "__main__":
    sys.exit(main())
