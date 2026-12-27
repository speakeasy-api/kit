#!/usr/bin/env python3
"""Preserve content-addressed file, symlink, and directory mtimes across CI checkouts.

A fresh `git checkout` on a new CI runner sets every file and directory mtime to
`now`, which invalidates Cargo's mtime-based fingerprinting even when compiled
artifacts are mounted on a persistent sticky disk.

Usage:
  sync-ci-mtimes.py restore STATE_FILE [--repo-root PATH] [--target-dir PATH]
  sync-ci-mtimes.py save STATE_FILE [--repo-root PATH] [--target-dir PATH]

Correctness guarantees:
  - Watermark monotonicity: `last_build_ns` is never allowed to decrease below
    the previous manifest's watermark or any retained Cargo `.fingerprint`
    mtime in `--target-dir`.
  - Unknown/ahead watermark safety: if the manifest is missing, corrupt, or has
    an incompatible schema—or if the runner's wall clock lags behind the
    retained fingerprint watermark—compiled profile artifacts in `--target-dir`
    are invalidated so Cargo cannot reuse stale outputs.
  - Symlink tracking: tracked symlinks are recorded by `(kind="symlink", target)`
    without following links; any symlink addition, removal, retargeting, or
    file<->symlink type change bumps parent directory mtimes and invalidates
    `--target-dir`.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import stat
import subprocess
import sys
import tempfile
import time

SCHEMA_VERSION = 2
CLOCK_SKEW_MARGIN_NS = 1_000_000_000  # 1 second


def is_real_dir(path: Path) -> bool:
    try:
        return stat.S_ISDIR(path.lstat().st_mode)
    except OSError:
        return False


def list_tracked_paths(repo_root: Path) -> list[str]:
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
        try:
            st = full.lstat()
        except OSError:
            continue
        if stat.S_ISREG(st.st_mode) or stat.S_ISLNK(st.st_mode):
            tracked.append(rel)
    tracked.sort()
    return tracked


def sha256_file(path: Path) -> str:
    hasher = hashlib.sha256()
    with path.open("rb") as handle:
        while chunk := handle.read(1024 * 1024):
            hasher.update(chunk)
    return hasher.hexdigest()


def inspect_entry(full: Path) -> tuple[str, str, int]:
    """Return (kind, identity, mtime_ns) without following symlinks."""
    st = full.lstat()
    if stat.S_ISLNK(st.st_mode):
        return ("symlink", os.readlink(full), st.st_mtime_ns)
    return ("file", sha256_file(full), st.st_mtime_ns)


def compute_dir_hashes(entry_identities: dict[str, tuple[str, str]]) -> dict[str, str]:
    """Compute a deterministic SHA-256 over the tracked subtree under each dir."""
    per_dir: dict[str, list[tuple[str, str, str]]] = {}
    for rel, (kind, ident) in entry_identities.items():
        parts = rel.split("/")
        for depth in range(1, len(parts)):
            dir_rel = "/".join(parts[:depth])
            per_dir.setdefault(dir_rel, []).append((rel, kind, ident))

    dir_hashes: dict[str, str] = {}
    for dir_rel, items in per_dir.items():
        items.sort()
        hasher = hashlib.sha256()
        for rel, kind, ident in items:
            hasher.update(rel.encode("utf-8", errors="surrogateescape"))
            hasher.update(b"\0")
            hasher.update(kind.encode("ascii"))
            hasher.update(b":")
            hasher.update(ident.encode("utf-8", errors="surrogateescape"))
            hasher.update(b"\n")
        dir_hashes[dir_rel] = hasher.hexdigest()
    return dir_hashes


def child_dirs(path: Path) -> list[Path]:
    try:
        with os.scandir(path) as entries:
            return [Path(e.path) for e in entries if e.is_dir(follow_symlinks=False)]
    except OSError:
        return []


def iter_fingerprint_dirs(target_dir: Path) -> list[Path]:
    """Find both Cargo layouts, including profiles under a target triple."""
    if not is_real_dir(target_dir):
        return []
    found: list[Path] = []
    profiles = []
    for entry in child_dirs(target_dir):
        if is_real_dir(entry / ".fingerprint") or is_real_dir(entry / "build"):
            profiles.append(entry)
        else:
            profiles.extend(child_dirs(entry))
    for profile in profiles:
        legacy = profile / ".fingerprint"
        if is_real_dir(legacy):
            found.append(legacy)
        # Cargo 1.100+ stores each unit's fingerprint beside its output.
        # An upgraded cache can still contain the old .fingerprint tree.
        build = profile / "build"
        if is_real_dir(build):
            for crate in child_dirs(build):
                for unit in child_dirs(crate):
                    if not re.fullmatch(r"[0-9a-f]{16}", unit.name):
                        continue
                    fingerprint = unit / "fingerprint"
                    if is_real_dir(fingerprint):
                        found.append(fingerprint)
    return found


def max_fingerprint_mtime_ns(target_dir: Path | None) -> int:
    """Return the maximum st_mtime_ns across all retained Cargo fingerprints."""
    if target_dir is None or not is_real_dir(target_dir):
        return 0
    max_ns = 0
    stack = list(iter_fingerprint_dirs(target_dir))
    while stack:
        current = stack.pop()
        try:
            st = current.lstat()
            if st.st_mtime_ns > max_ns:
                max_ns = st.st_mtime_ns
            with os.scandir(current) as it:
                for entry in it:
                    try:
                        est = entry.stat(follow_symlinks=False)
                    except OSError:
                        continue
                    if est.st_mtime_ns > max_ns:
                        max_ns = est.st_mtime_ns
                    if stat.S_ISDIR(est.st_mode):
                        stack.append(Path(entry.path))
        except OSError:
            continue
    return max_ns


def _has_compiled_artifacts(target_dir: Path | None) -> bool:
    if target_dir is None or not is_real_dir(target_dir):
        return False
    try:
        with os.scandir(target_dir) as it:
            for entry in it:
                if entry.name != "CACHEDIR.TAG":
                    return True
    except OSError:
        return False
    return False


def invalidate_target_dir(target_dir: Path | None, reason: str) -> bool:
    """Clear compiled contents inside target_dir when cache freshness cannot be trusted."""
    if target_dir is None or not is_real_dir(target_dir):
        return False
    removed_any = False
    try:
        entries = list(os.scandir(target_dir))
    except OSError:
        return False
    for entry in entries:
        if entry.name == "CACHEDIR.TAG":
            continue
        p = Path(entry.path)
        try:
            st = p.lstat()
            if stat.S_ISDIR(st.st_mode) and not stat.S_ISLNK(st.st_mode):
                shutil.rmtree(p)
            else:
                p.unlink()
            removed_any = True
        except FileNotFoundError:
            pass
    if removed_any:
        print(f"[mtimes] invalidated {target_dir}: {reason}")
    return removed_any


def _set_mtime_ns(path: Path, mtime_ns: int, is_symlink: bool) -> None:
    if is_symlink:
        try:
            os.utime(path, ns=(mtime_ns, mtime_ns), follow_symlinks=False)
        except (NotImplementedError, OSError):
            pass
    else:
        os.utime(path, ns=(mtime_ns, mtime_ns))


def _load_valid_state(state_file: Path) -> tuple[dict | None, str]:
    if not state_file.is_file():
        return (None, f"no state file at {state_file}")
    try:
        state = json.loads(state_file.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
        return (None, f"unreadable state file ({exc})")
    if not isinstance(state, dict) or state.get("version") != SCHEMA_VERSION:
        return (None, "state schema mismatch")
    saved_entries = state.get("entries")
    saved_dirs = state.get("dirs")
    last_build_ns = state.get("last_build_ns")
    if (
        not isinstance(saved_entries, dict)
        or not isinstance(saved_dirs, dict)
        or not isinstance(last_build_ns, int)
    ):
        return (None, "malformed state file")
    return (state, "")


def restore_mtimes(
    state_file: Path,
    repo_root: Path,
    target_dir: Path | None = None,
    now_ns: int | None = None,
) -> tuple[int, int, int, int]:
    """Restore unchanged file/symlink/dir mtimes and bump changed ones."""
    state, error_reason = _load_valid_state(state_file)
    if state is None:
        if _has_compiled_artifacts(target_dir):
            invalidate_target_dir(target_dir, error_reason)
        print(f"[mtimes] {error_reason}; keeping checkout mtimes")
        return (0, 0, 0, 0)

    saved_entries: dict = state["entries"]
    saved_dirs: dict = state["dirs"]
    saved_last_build_ns: int = state["last_build_ns"]

    fp_max_ns = max_fingerprint_mtime_ns(target_dir)
    watermark_ns = max(saved_last_build_ns, fp_max_ns)
    now_ns = time.time_ns() if now_ns is None else now_ns

    if now_ns < watermark_ns and _has_compiled_artifacts(target_dir):
        invalidate_target_dir(
            target_dir,
            f"runner clock ({now_ns}) lags retained fingerprint watermark ({watermark_ns})",
        )

    bump_ns = max(now_ns, watermark_ns + CLOCK_SKEW_MARGIN_NS)
    tracked = list_tracked_paths(repo_root)
    tracked_set = set(tracked)

    # Detect deleted symlinks from the previous build state.
    symlink_changed = False
    for old_rel, old_val in saved_entries.items():
        if (
            old_rel not in tracked_set
            and isinstance(old_val, list)
            and len(old_val) == 3
            and old_val[0] == "symlink"
        ):
            symlink_changed = True
            break

    entry_identities: dict[str, tuple[str, str]] = {}
    files_restored = 0
    files_bumped = 0
    for rel in tracked:
        full = repo_root / rel
        kind, ident, _cur_mtime_ns = inspect_entry(full)
        entry_identities[rel] = (kind, ident)
        saved = saved_entries.get(rel)
        is_symlink = kind == "symlink"
        if (
            isinstance(saved, list)
            and len(saved) == 3
            and saved[0] == kind
            and saved[1] == ident
            and isinstance(saved[2], int)
        ):
            _set_mtime_ns(full, saved[2], is_symlink=is_symlink)
            files_restored += 1
        else:
            if is_symlink or (
                isinstance(saved, list) and len(saved) == 3 and saved[0] == "symlink"
            ):
                symlink_changed = True
            _set_mtime_ns(full, bump_ns, is_symlink=is_symlink)
            files_bumped += 1

    if symlink_changed and _has_compiled_artifacts(target_dir):
        invalidate_target_dir(target_dir, "tracked symlink added, removed, retargeted, or replaced")

    dir_hashes = compute_dir_hashes(entry_identities)
    dirs_restored = 0
    dirs_bumped = 0
    for dir_rel in sorted(dir_hashes, key=lambda d: d.count("/"), reverse=True):
        full_dir = repo_root / dir_rel
        if not is_real_dir(full_dir):
            continue
        saved = saved_dirs.get(dir_rel)
        if (
            isinstance(saved, list)
            and len(saved) == 2
            and saved[0] == dir_hashes[dir_rel]
            and isinstance(saved[1], int)
        ):
            os.utime(full_dir, ns=(saved[1], saved[1]))
            dirs_restored += 1
        else:
            os.utime(full_dir, ns=(bump_ns, bump_ns))
            dirs_bumped += 1

    print(
        f"[mtimes] restored {files_restored} entries ({files_bumped} changed), "
        f"{dirs_restored} dirs ({dirs_bumped} changed)"
    )
    return (files_restored, files_bumped, dirs_restored, dirs_bumped)


def save_mtimes(
    state_file: Path,
    repo_root: Path,
    target_dir: Path | None = None,
    now_ns: int | None = None,
) -> None:
    """Persist current tracked entry/dir hashes and monotonic build watermark."""
    prev_state, _ = _load_valid_state(state_file)
    prev_last_build_ns = prev_state["last_build_ns"] if prev_state is not None else 0

    tracked = list_tracked_paths(repo_root)
    entry_identities: dict[str, tuple[str, str]] = {}
    saved_entries: dict[str, list[object]] = {}
    for rel in tracked:
        full = repo_root / rel
        kind, ident, mtime_ns = inspect_entry(full)
        entry_identities[rel] = (kind, ident)
        saved_entries[rel] = [kind, ident, mtime_ns]

    dir_hashes = compute_dir_hashes(entry_identities)
    saved_dirs: dict[str, list[object]] = {}
    for dir_rel, digest in dir_hashes.items():
        full_dir = repo_root / dir_rel
        if not is_real_dir(full_dir):
            continue
        st = full_dir.lstat()
        saved_dirs[dir_rel] = [digest, st.st_mtime_ns]

    fp_max_ns = max_fingerprint_mtime_ns(target_dir)
    now_ns = time.time_ns() if now_ns is None else now_ns
    last_build_ns = max(now_ns, prev_last_build_ns, fp_max_ns)

    payload = {
        "version": SCHEMA_VERSION,
        "last_build_ns": last_build_ns,
        "entries": saved_entries,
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
    print(
        f"[mtimes] saved {len(saved_entries)} entries and {len(saved_dirs)} dirs "
        f"(watermark={last_build_ns}) to {state_file}"
    )


def parse_args(argv: list[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Save or restore content-addressed git file/symlink/dir mtimes for CI caching."
    )
    parser.add_argument("action", choices=("restore", "save"))
    parser.add_argument("state_file", type=Path)
    parser.add_argument("--repo-root", type=Path, default=Path("."))
    parser.add_argument("--target-dir", type=Path, default=None)
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(sys.argv[1:] if argv is None else argv)
    repo_root = args.repo_root.resolve()
    target_dir = args.target_dir.resolve() if args.target_dir is not None else None
    if args.action == "restore":
        restore_mtimes(args.state_file, repo_root, target_dir=target_dir)
    else:
        save_mtimes(args.state_file, repo_root, target_dir=target_dir)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
