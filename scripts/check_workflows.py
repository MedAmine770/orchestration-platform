#!/usr/bin/env python3
"""Checks the rules CI must keep, so they can't be undone by accident:

- every action is pinned to a full commit, because a tag can be moved
- every workflow states its permissions, and none is given broad write access
- Python packages are installed from hash-checked lock files
- base images and the images Compose runs are pinned to a digest
"""

from __future__ import annotations

import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
WORKFLOWS = ROOT / ".github" / "workflows"
USES = re.compile(r"^\s*(?:-\s+)?uses:\s*([^\s#]+)")
PINNED = re.compile(r"^[^@]+@[0-9a-f]{40}$")


def problems(text: str) -> list[str]:
    found = []
    if not re.search(r"^permissions:", text, re.MULTILINE):
        found.append("no top-level permissions")
    for number, line in enumerate(text.splitlines(), 1):
        code = line.split(" #")[0]
        if (m := USES.match(line)) and not m[1].startswith("./") and not PINNED.match(m[1]):
            found.append(f"line {number}: {m[1]} is not pinned to a commit")
        if "write-all" in code:
            found.append(f"line {number}: write-all permissions")
        if "pull_request_target" in code:
            found.append(f"line {number}: pull_request_target runs with secrets on outside code")
        if re.search(r"\bpip install\b", code) and not re.search(r"--require-hashes|--no-deps", code):
            found.append(f"line {number}: pip install without --require-hashes or --no-deps")
    return found


def unpinned_images(text: str) -> list[str]:
    """In a Dockerfile or Compose file. Images built here are tagged :dev."""
    images = re.findall(r"^\s*(?:FROM(?:\s+--\S+)*|image:)\s+(\S+)", text, re.MULTILINE)
    stages = re.findall(r"^FROM\s.*\sAS\s+(\S+)", text, re.MULTILINE | re.IGNORECASE)
    return [f"{image} is not pinned to a digest" for image in images
            if not re.search(r"@sha256:[0-9a-f]{64}$", image)
            and not image.endswith(":dev") and image not in stages]


def self_test() -> None:
    sha = "a" * 40
    ok = f"permissions:\n  contents: read\n  - uses: a/b@{sha} # v1\n  - uses: ./local\n"
    assert problems(ok) == []
    for bad in ("  - uses: a/b@v1\n", "  - uses: a/b@main # " + sha + "\n", "permissions: write-all\n",
                "on: pull_request_target\n", "  - run: pip install x\n"):
        assert problems(ok + bad), bad
    assert problems("on: push\n")
    pinned = "a:1@sha256:" + "b" * 64
    assert unpinned_images(f"FROM {pinned} AS build\nFROM build\n  image: x:dev\n") == []
    assert len(unpinned_images("FROM a:1 AS build\nFROM --platform=x b\n  image: c:2\n")) == 3


def main() -> int:
    self_test()
    files = sorted([*WORKFLOWS.glob("*.yml"), *WORKFLOWS.glob("*.yaml")])
    bad = [f"{path.name}: {p}" for path in files for p in problems(path.read_text())]
    image_files = [ROOT / "compose.yaml", *ROOT.glob("*/Dockerfile")]
    bad += [f"{path.relative_to(ROOT)}: {p}" for path in image_files
            for p in unpinned_images(path.read_text())]
    print("\n".join(bad) or f"{len(files)} workflow(s) and {len(image_files)} image file(s) follow the rules")
    return 1 if bad or not files else 0


if __name__ == "__main__":
    sys.exit(main())
