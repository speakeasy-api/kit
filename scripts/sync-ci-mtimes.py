#!/usr/bin/env python3
"""Preserve content-addressed file and directory mtimes across ephemeral CI checkouts.

A fresh `git checkout` on a new CI runner sets every file and directory mtime to
`now`, which invalidates Cargo's mtime-based fingerprinting even when compiled
artifacts are mounted on a persistent sticky disk.

Usage:
  sync-ci-mtimes.py restore STATE_FILE [--repo-root PATH]
  sync-ci-mtimes.py save STATE_FILE [--repo-root PATH]

On `restore`:
  - Tracked files whose SHA-256 matches the saved build state have their saved
    mtime restored so Cargo skips recompiling unchanged crates.
  - Tracked files that are new, modified, or reverted have their mtime bumped to
    `max(now_ns, last_build_ns + 1s)` so they are strictly newer than any
    cached `.fingerprint` even under VM clock skew.
  - Tracked directories whose recursive `(relpath, sha256)` tree hash matches
    the saved state have their saved mtime restored (keeping `build.rs`
    `rerun-if-changed=<dir>` directives fast); any added, removed, or edited
    file under a directory bumps that directory's mtime.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time

SCHEMA_VERSION = 1
CLOCK_SKEW_MARGIN_NS = 1_000_000_000  # 1 second


def list_tracked_files(repo_root: Path) -> list[str]:
    result = subprocess.run(
        ["git", "ls-files", "-z"],
        cwd=repo_root,
        check=True,
        capture_output=True,
    )
    entries = [
        raw.decode("utf-8", errors="surrogateescape")
        for raw in result.stdout.split(b"\0")
        if raw
    ]
    tracked: list[str] = []
    for rel in entries:
        full = repo_root / rel
        if full.is_symlink() or not full.is_file():
            continue
        tracked.append(rel)
    tracked.sort()
    return tracked


def sha256_file(path: Path) -> str:
    hasher = hashlib.sha256()
    with path.open("rb") as handle:
        while chunk := handle.read(1024 * 1024):
            hasher.update(chunk)
    return hasher.hexdigest()


def compute_dir_hashes(file_hashes: dict[str, str]) -> dict[str, str]:
    """Compute a deterministic SHA-256 over the tracked subtree under each dir."""
    per_dir: dict[str, list[tuple[str, str]]] = {}
    for rel, digest in file_hashes.items():
        parts = rel.split("/")
        for depth in range(1, len(parts)):
            dir_rel = "/".join(parts[:depth])
            per_dir.setdefault(dir_rel, []).append((rel, digest))

    dir_hashes: dict[str, str] = {}
    for dir_rel, items in per_dir.items():
        items.sort()
        hasher = hashlib.sha256()
        for rel, digest in items:
            hasher.update(rel.encode("utf-8", errors="surrogateescape"))
            hasher.update(b"\0")
            hasher.update(digest.encode("ascii"))
            hasher.update(b"\n")
        dir_hashes[dir_rel] = hasher.hexdigest()
    return dir_hashes


def restore_mtimes(state_file: Path, repo_root: Path) -> tuple[int, int, int, int]:
    """Restore unchanged file/dir mtimes and bump changed ones."""
    if not state_file.is_file():
        print(f"[mtimes] no state file at {state_file}; keeping checkout mtimes")
        return (0, 0, 0, 0)

    try:
        state = json.loads(state_file.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        print(f"[mtimes] ignoring unreadable state file ({exc}); keeping checkout mtimes")
        return (0, 0, 0, 0)

    if not isinstance(state, dict) or state.get("version") != SCHEMA_VERSION:
        print("[mtimes] state schema mismatch; keeping checkout mtimes")
        return (0, 0, 0, 0)

    saved_files = state.get("files")
    saved_dirs = state.get("dirs")
    last_build_ns = state.get("last_build_ns")
    if (
        not isinstance(saved_files, dict)
        or not isinstance(saved_dirs, dict)
        or not isinstance(last_build_ns, int)
    ):
        print("[mtimes] malformed state file; keeping checkout mtimes")
        return (0, 0, 0, 0)

    bump_ns = max(time.time_ns(), last_build_ns + CLOCK_SKEW_MARGIN_NS)
    tracked = list_tracked_files(repo_root)

    file_hashes: dict[str, str] = {}
    files_restored = 0
    files_bumped = 0
    for rel in tracked:
        full = repo_root / rel
        digest = sha256_file(full)
        file_hashes[rel] = digest
        saved = saved_files.get(rel)
        if (
            isinstance(saved, list)
            and len(saved) == 2
            and saved[0] == digest
            and isinstance(saved[1], int)
        ):
            mtime_ns = saved[1]
            os.utime(full, ns=(mtime_ns, mtime_ns))
            files_restored += 1
        else:
            os.utime(full, ns=(bump_ns, bump_ns))
            files_bumped += 1

    dir_hashes = compute_dir_hashes(file_hashes)
    dirs_restored = 0
    dirs_bumped = 0
    for dir_rel in sorted(dir_hashes, key=lambda d: d.count("/"), reverse=True):
        full_dir = repo_root / dir_rel
        if full_dir.is_symlink() or not full_dir.is_dir():
            continue
        saved = saved_dirs.get(dir_rel)
        if (
            isinstance(saved, list)
            and len(saved) == 2
            and saved[0] == dir_hashes[dir_rel]
            and isinstance(saved[1], int)
        ):
            mtime_ns = saved[1]
            os.utime(full_dir, ns=(mtime_ns, mtime_ns))
            dirs_restored += 1
        else:
            os.utime(full_dir, ns=(bump_ns, bump_ns))
            dirs_bumped += 1

    print(
        f"[mtimes] restored {files_restored} files ({files_bumped} changed), "
        f"{dirs_restored} dirs ({dirs_bumped} changed)"
    )
    return (files_restored, files_bumped, dirs_restored, dirs_bumped)


def save_mtimes(state_file: Path, repo_root: Path) -> None:
    """Persist current tracked file/dir content hashes and mtimes atomically."""
    tracked = list_tracked_files(repo_root)
    file_hashes: dict[str, str] = {}
    saved_files: dict[str, list[object]] = {}
    for rel in tracked:
        full = repo_root / rel
        digest = sha256_file(full)
        file_hashes[rel] = digest
        st = full.stat()
        saved_files[rel] = [digest, st.st_mtime_ns]

    dir_hashes = compute_dir_hashes(file_hashes)
    saved_dirs: dict[str, list[object]] = {}
    for dir_rel, digest in dir_hashes.items():
        full_dir = repo_root / dir_rel
        if full_dir.is_symlink() or not full_dir.is_dir():
            continue
        st = full_dir.stat()
        saved_dirs[dir_rel] = [digest, st.st_mtime_ns]

    payload = {
        "version": SCHEMA_VERSION,
        "last_build_ns": time.time_ns(),
        "files": saved_files,
        "dirs": saved_dirs,
    }
    state_file.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(
        prefix=".src-mtimes.", suffix=".tmp", dir=str(state_file.parent)
    )
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            json.dump(payload, handle, separators=(",", ":"))
        os.replace(tmp_name, state_file)
    except Exception:
        try:
            os.unlink(tmp_name)
        except OSError:
            pass
        raise
    print(f"[mtimes] saved {len(saved_files)} files and {len(saved_dirs)} dirs to {state_file}")


def parse_args(argv: list[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Save or restore content-addressed git file/dir mtimes for CI caching."
    )
    parser.add_argument("action", choices=("restore", "save"))
    parser.add_argument("state_file", type=Path)
    parser.add_argument("--repo-root", type=Path, default=Path("."))
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(sys.argv[1:] if argv is None else argv)
    repo_root = args.repo_root.resolve()
    if args.action == "restore":
        restore_mtimes(args.state_file, repo_root)
    else:
        save_mtimes(args.state_file, repo_root)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
