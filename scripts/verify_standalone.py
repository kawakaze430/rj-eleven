"""Verify the standalone checkout and its locked, portable dependencies."""

from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import tomllib
from zipfile import ZipFile

ROOT = Path(__file__).resolve().parents[1]
WHEELS = Path("vendor/wheels")
POINTER = b"version https://git-lfs.github.com/spec/v1"
LOCAL_BUILD_DIRS = {".venv", "node_modules", "dist", "out", ".vite", "__pycache__"}


def verify_checkout() -> set[Path]:
    entries = subprocess.check_output(["git", "ls-files", "--stage", "-z"], cwd=ROOT)
    tracked = set()
    for record in entries.split(b"\0"):
        if not record:
            continue
        metadata, filename = record.split(b"\t", 1)
        path = Path(os.fsdecode(filename))
        assert not metadata.startswith(b"160000 "), f"Git submodule: {path}"
        assert path.name not in {".gitmodules", ".git"}, f"Nested Git metadata: {path}"
        assert LOCAL_BUILD_DIRS.isdisjoint(path.parts), path
        tracked.add(path)

    for directory, names, files in os.walk(ROOT):
        if Path(directory) == ROOT and ".git" in names:
            names.remove(".git")
        assert ".git" not in names and ".git" not in files, f"Nested Git checkout: {directory}"
        assert ".gitmodules" not in files, f"Submodule configuration: {directory}"
        # The index check above rejects tracked paths under these directories.
        names[:] = [name for name in names if name not in LOCAL_BUILD_DIRS]

    for path in sorted(tracked):
        file = ROOT / path
        if file.is_symlink():
            continue
        with file.open("rb") as stream:
            assert stream.read(len(POINTER)) != POINTER, f"Unresolved LFS object: {path}"
        if path.suffix in {".py", ".sh", ".ps1", ".json", ".toml", ".yml", ".yaml", ".mjs", ".ts", ".tsx", ".md"} or path.name.endswith(".lock"):
            data = file.read_bytes()
            assert b"/tmp" + b"/rj-eleven-setup" not in data, f"Setup checkout path: {path}"
            assert not re.search(rb"(?<!/)/workspace" + rb"/", data), f"Cloud workspace path: {path}"
    for path in ("voicestudio-gallery/manifest.json", "omnivoice/__init__.py", "vendor/MANIFEST.md"):
        assert Path(path) in tracked, f"Missing bundled component: {path}"
    return tracked


def verify_wheels(tracked: set[Path]) -> None:
    project = tomllib.loads((ROOT / "pyproject.toml").read_text(encoding="utf-8"))
    lock = tomllib.loads((ROOT / "uv.lock").read_text(encoding="utf-8"))
    wheel_data = json.loads((ROOT / WHEELS / "SOURCES.json").read_text(encoding="utf-8"))
    expected = wheel_data["wheels"] + wheel_data["release_wheels"]
    locked = {item["name"]: item for item in lock["package"] if "path" in item["source"]}
    sources = project["tool"]["uv"]["sources"]
    assert len(expected) == 5
    assert set(locked) == {entry["name"] for entry in expected}
    assert {path for path in tracked if path.parent == WHEELS and path.suffix == ".whl"} == {
        WHEELS / entry["wheel"] for entry in expected
    }
    for entry in expected:
        name = entry["name"]
        path = WHEELS / entry["wheel"]
        assert sources[name] == {"path": path.as_posix()}, f"Nonportable source for {name}"
        package = locked[name]
        assert package["source"] == {"path": path.as_posix()} and package["version"] == entry["version"]
        digest = hashlib.sha256((ROOT / path).read_bytes()).hexdigest()
        assert [wheel["hash"] for wheel in package["wheels"]] == [f"sha256:{digest}"], path
        if "wheel_sha256" in entry:
            assert digest == entry["wheel_sha256"], path
        with ZipFile(ROOT / path) as wheel:
            assert wheel.testzip() is None, f"Damaged wheel: {path}"

    for path in ("pyproject.toml", "uv.lock"):
        content = (ROOT / path).read_text(encoding="utf-8").lower()
        assert not any(
            release["release_url"].rsplit("/releases/", 1)[0].lower() in content
            for release in wheel_data["release_wheels"]
        ), f"Remote wheel reference: {path}"
        assert "/tmp/" not in content and "/workspace" + "/" not in content, path


if __name__ == "__main__":
    verify_wheels(verify_checkout())
    print("Git checkout, bundled components and five locked wheels verified.")
