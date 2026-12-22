#!/usr/bin/env python3
"""Keep persistent Cargo target and cache directories bounded on CI sticky disks.

Prevents sticky-disk bloat from exhausting disk space (ENOSPC) by:
  1. Removing crashed incremental `*-working` directories and stale `tmp/`.
  2. Compacting incremental compilation sessions to the newest session per crate
     and pruning idle incremental crate directories older than `--incremental-days`.
  3. Pruning orphaned large compiled binaries in `deps/` when more than 2 build
     hashes accumulate for the same stem.
  4. Enforcing hard size (`--max-size-gb`) and filesystem-utilization
     (`--max-fs-percent` / `--pre-fs-percent`) high-water marks via staged
     eviction: drop incremental -> evict oldest build-hash artifact groups ->
     clean target reset -> prune Cargo registry cache as a last resort.
"""

from __future__ import annotations

import argparse
from dataclasses import dataclass
import os
from pathlib import Path
import re
import shutil
import stat
import sys
import time

GIB = 1024**3
MIB = 1024**2
DAY_SECS = 86400.0

# Compiled executable binaries in target/<profile>/deps/ have no file extension
# and end with Cargo's 16-hex metadata hash.
EXEC_BIN_RE = re.compile(r"^([A-Za-z0-9_-]+)-([0-9a-f]{16})$")
CARGO_HASH_RE = re.compile(r"-([0-9a-f]{16})(?:\.[A-Za-z0-9_.]+)?$")
MIN_ORPHAN_BIN_BYTES = 1 * MIB
MAX_HASHES_PER_BIN_STEM = 2


@dataclass
class SweepStats:
    bytes_reclaimed: int = 0
    items_removed: int = 0
    stage_triggered: str = "none"


def fs_used_percent(path: Path) -> float:
    """Return filesystem utilization % using non-root-available blocks (f_bavail)."""
    probe = path
    while not probe.exists() and probe != probe.parent:
        probe = probe.parent
    st = os.statvfs(probe)
    if st.f_blocks == 0:
        return 0.0
    used = max(0, st.f_blocks - st.f_bavail)
    return (used / st.f_blocks) * 100.0


def entry_size_bytes(path: Path) -> int:
    """Recursively sum st_size without following symlinks."""
    try:
        st = path.lstat()
    except OSError:
        return 0
    if not stat.S_ISDIR(st.st_mode):
        return st.st_size
    total = 0
    stack = [path]
    while stack:
        current = stack.pop()
        try:
            with os.scandir(current) as it:
                for entry in it:
                    try:
                        est = entry.stat(follow_symlinks=False)
                    except OSError:
                        continue
                    if stat.S_ISDIR(est.st_mode):
                        stack.append(Path(entry.path))
                    else:
                        total += est.st_size
        except OSError:
            continue
    return total


def entry_newest_mtime(path: Path) -> float:
    """Return the newest mtime of a file, or of a non-empty directory's children."""
    try:
        st = path.lstat()
    except OSError:
        return 0.0
    if not stat.S_ISDIR(st.st_mode):
        return st.st_mtime
    newest: float | None = None
    try:
        with os.scandir(path) as it:
            for entry in it:
                try:
                    mt = entry.stat(follow_symlinks=False).st_mtime
                    if newest is None or mt > newest:
                        newest = mt
                except OSError:
                    continue
    except OSError:
        pass
    return st.st_mtime if newest is None else newest


def _handle_remove_readonly(func, path, _exc) -> None:
    try:
        os.chmod(path, stat.S_IWUSR | stat.S_IRUSR | stat.S_IXUSR)
    except OSError:
        pass
    try:
        func(path)
    except FileNotFoundError:
        pass


def remove_path(path: Path, stats: SweepStats) -> int:
    """Delete a file, symlink, or directory tree and account reclaimed bytes."""
    if not path.exists() and not path.is_symlink():
        return 0
    size = entry_size_bytes(path)
    try:
        st = path.lstat()
    except FileNotFoundError:
        return 0
    if stat.S_ISDIR(st.st_mode) and not stat.S_ISLNK(st.st_mode):
        if sys.version_info >= (3, 12):
            shutil.rmtree(path, onexc=_handle_remove_readonly)
        else:
            shutil.rmtree(path, onerror=_handle_remove_readonly)
    else:
        try:
            path.unlink()
        except FileNotFoundError:
            return 0
        except PermissionError:
            try:
                os.chmod(path, stat.S_IWUSR | stat.S_IRUSR)
                path.unlink()
            except OSError:
                return 0
    stats.bytes_reclaimed += size
    stats.items_removed += 1
    return size


def iter_profile_dirs(target_dir: Path) -> list[Path]:
    """Return Cargo profile directories (e.g. debug, release, <triple>/debug)."""
    if not target_dir.is_dir():
        return []
    profiles: list[Path] = []
    markers = ("deps", "incremental", ".fingerprint", "build")
    try:
        with os.scandir(target_dir) as it:
            for entry in it:
                if not entry.is_dir(follow_symlinks=False):
                    continue
                p = Path(entry.path)
                if any((p / m).is_dir() for m in markers):
                    profiles.append(p)
                else:
                    # Handle target/<triple>/<profile>/ layouts.
                    try:
                        with os.scandir(p) as sub_it:
                            for sub in sub_it:
                                if not sub.is_dir(follow_symlinks=False):
                                    continue
                                sp = Path(sub.path)
                                if any((sp / m).is_dir() for m in markers):
                                    profiles.append(sp)
                    except OSError:
                        continue
    except OSError:
        pass
    return profiles


def clean_crashed_and_tmp(target_dir: Path, stats: SweepStats) -> None:
    """Remove crashed `*-working` incremental dirs and `target/tmp/` contents."""
    tmp_dir = target_dir / "tmp"
    if tmp_dir.is_dir():
        remove_path(tmp_dir, stats)
    for profile in iter_profile_dirs(target_dir):
        inc_dir = profile / "incremental"
        if not inc_dir.is_dir():
            continue
        try:
            with os.scandir(inc_dir) as crate_it:
                for crate_entry in crate_it:
                    if not crate_entry.is_dir(follow_symlinks=False):
                        continue
                    try:
                        with os.scandir(crate_entry.path) as sess_it:
                            for sess in sess_it:
                                if sess.name.endswith("-working"):
                                    remove_path(Path(sess.path), stats)
                    except OSError:
                        continue
        except OSError:
            continue


def compact_incremental(
    target_dir: Path, incremental_days: float, now: float, stats: SweepStats
) -> None:
    """Keep only the newest incremental session per crate and prune idle dirs."""
    cutoff = now - (incremental_days * DAY_SECS)
    for profile in iter_profile_dirs(target_dir):
        inc_dir = profile / "incremental"
        if not inc_dir.is_dir():
            continue
        try:
            crate_entries = list(os.scandir(inc_dir))
        except OSError:
            continue
        for crate_entry in crate_entries:
            if not crate_entry.is_dir(follow_symlinks=False):
                continue
            crate_path = Path(crate_entry.path)
            sessions: list[tuple[float, Path]] = []
            try:
                with os.scandir(crate_path) as sess_it:
                    for sess in sess_it:
                        if not sess.is_dir(follow_symlinks=False):
                            continue
                        if sess.name.startswith("s-"):
                            sp = Path(sess.path)
                            sessions.append((entry_newest_mtime(sp), sp))
            except OSError:
                continue

            if not sessions:
                if entry_newest_mtime(crate_path) < cutoff:
                    remove_path(crate_path, stats)
                continue

            sessions.sort(key=lambda item: item[0], reverse=True)
            newest_mtime = sessions[0][0]
            if newest_mtime < cutoff:
                remove_path(crate_path, stats)
                continue

            for _mtime, old_session in sessions[1:]:
                remove_path(old_session, stats)


def prune_orphaned_binaries(target_dir: Path, stats: SweepStats) -> None:
    """Keep at most MAX_HASHES_PER_BIN_STEM large executables per stem in deps/."""
    for profile in iter_profile_dirs(target_dir):
        deps_dir = profile / "deps"
        if not deps_dir.is_dir():
            continue
        by_stem: dict[str, list[tuple[float, Path, str]]] = {}
        try:
            with os.scandir(deps_dir) as it:
                for entry in it:
                    if "." in entry.name or not entry.is_file(follow_symlinks=False):
                        continue
                    match = EXEC_BIN_RE.match(entry.name)
                    if not match:
                        continue
                    try:
                        st = entry.stat(follow_symlinks=False)
                    except OSError:
                        continue
                    if st.st_size < MIN_ORPHAN_BIN_BYTES:
                        continue
                    if not (st.st_mode & (stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH)):
                        continue
                    stem, hash_part = match.group(1), match.group(2)
                    by_stem.setdefault(stem, []).append(
                        (st.st_mtime, Path(entry.path), hash_part)
                    )
        except OSError:
            continue

        for stem, entries in by_stem.items():
            if len(entries) <= MAX_HASHES_PER_BIN_STEM:
                continue
            entries.sort(key=lambda item: item[0], reverse=True)
            for _mtime, bin_path, hash_part in entries[MAX_HASHES_PER_BIN_STEM:]:
                remove_path(bin_path, stats)
                dep_info = deps_dir / f"{stem}-{hash_part}.d"
                if dep_info.exists():
                    remove_path(dep_info, stats)


def drop_all_incremental(target_dir: Path, stats: SweepStats) -> None:
    for profile in iter_profile_dirs(target_dir):
        inc_dir = profile / "incremental"
        if inc_dir.is_dir():
            remove_path(inc_dir, stats)


def evict_oldest_artifact_groups(
    target_dir: Path,
    goal_bytes: int,
    goal_fs_percent: float,
    stats: SweepStats,
) -> None:
    """Evict oldest Cargo build-hash groups across deps/build/.fingerprint/examples."""
    groups: dict[tuple[Path, str], list[Path]] = {}
    subdirs = ("deps", "build", ".fingerprint", "examples")
    for profile in iter_profile_dirs(target_dir):
        for sub in subdirs:
            sub_path = profile / sub
            if not sub_path.is_dir():
                continue
            try:
                with os.scandir(sub_path) as it:
                    for entry in it:
                        p = Path(entry.path)
                        match = CARGO_HASH_RE.search(entry.name)
                        key = (
                            (profile, f"hash:{match.group(1)}")
                            if match
                            else (profile, f"item:{sub}/{entry.name}")
                        )
                        groups.setdefault(key, []).append(p)
            except OSError:
                continue

    scored: list[tuple[float, list[Path]]] = []
    for paths in groups.values():
        newest = max((entry_newest_mtime(p) for p in paths), default=0.0)
        scored.append((newest, paths))
    scored.sort(key=lambda item: item[0])

    current_bytes = entry_size_bytes(target_dir)
    for _mtime, paths in scored:
        if current_bytes <= goal_bytes and fs_used_percent(target_dir) <= goal_fs_percent:
            break
        for p in paths:
            current_bytes -= remove_path(p, stats)


def wipe_target_contents(target_dir: Path, stats: SweepStats) -> None:
    """Wipe all compiled contents inside target_dir while keeping the directory itself."""
    if not target_dir.is_dir():
        return
    try:
        entries = list(os.scandir(target_dir))
    except OSError:
        return
    for entry in entries:
        if entry.name == "CACHEDIR.TAG":
            continue
        remove_path(Path(entry.path), stats)


def sweep_cargo_home(
    cargo_home: Path,
    max_cargo_home_bytes: int,
    max_fs_percent: float,
    stats: SweepStats,
) -> None:
    """Bound $CARGO_HOME registry/git caches only when over cap or disk pressure."""
    cache_roots = [
        cargo_home / "registry" / "cache",
        cargo_home / "registry" / "src",
        cargo_home / "git" / "checkouts",
    ]
    total_bytes = sum(entry_size_bytes(r) for r in cache_roots if r.exists())
    if total_bytes <= max_cargo_home_bytes and fs_used_percent(cargo_home) < max_fs_percent:
        return

    goal_bytes = int(max_cargo_home_bytes * 0.75)
    goal_fs = max(0.0, max_fs_percent - 5.0)
    candidates: list[tuple[float, Path]] = []

    for reg_root in (cargo_home / "registry" / "cache", cargo_home / "registry" / "src"):
        if not reg_root.is_dir():
            continue
        try:
            with os.scandir(reg_root) as index_it:
                for index_dir in index_it:
                    if not index_dir.is_dir(follow_symlinks=False):
                        continue
                    with os.scandir(index_dir.path) as pkg_it:
                        for pkg in pkg_it:
                            p = Path(pkg.path)
                            candidates.append((entry_newest_mtime(p), p))
        except OSError:
            continue

    git_checkouts = cargo_home / "git" / "checkouts"
    if git_checkouts.is_dir():
        try:
            with os.scandir(git_checkouts) as it:
                for entry in it:
                    p = Path(entry.path)
                    candidates.append((entry_newest_mtime(p), p))
        except OSError:
            pass

    candidates.sort(key=lambda item: item[0])
    for _mtime, path in candidates:
        if total_bytes <= goal_bytes and fs_used_percent(cargo_home) <= goal_fs:
            break
        total_bytes -= remove_path(path, stats)


def run_pre_check(
    target_dir: Path,
    cargo_home: Path | None,
    max_size_bytes: int,
    pre_fs_percent: float,
    max_cargo_home_bytes: int,
) -> SweepStats:
    stats = SweepStats()
    if target_dir.is_dir():
        clean_crashed_and_tmp(target_dir, stats)

    before_bytes = entry_size_bytes(target_dir) if target_dir.is_dir() else 0
    before_fs = fs_used_percent(target_dir)
    pre_size_limit = int(max_size_bytes * 1.25)

    if before_fs >= pre_fs_percent or before_bytes >= pre_size_limit:
        stats.stage_triggered = "pre-stage1-drop-incremental"
        drop_all_incremental(target_dir, stats)

        if (
            fs_used_percent(target_dir) >= pre_fs_percent
            or entry_size_bytes(target_dir) >= pre_size_limit
        ):
            stats.stage_triggered = "pre-stage2-wipe-target"
            wipe_target_contents(target_dir, stats)

        if cargo_home is not None and fs_used_percent(target_dir) >= pre_fs_percent:
            stats.stage_triggered = "pre-stage3-prune-cargo-home"
            sweep_cargo_home(cargo_home, max_cargo_home_bytes, pre_fs_percent, stats)

    after_bytes = entry_size_bytes(target_dir) if target_dir.is_dir() else 0
    after_fs = fs_used_percent(target_dir)
    print(
        f"[sweep --pre-check] target={before_bytes / GIB:.2f}->{after_bytes / GIB:.2f} GiB "
        f"fs={before_fs:.1f}%->{after_fs:.1f}% "
        f"reclaimed={stats.bytes_reclaimed / MIB:.1f} MiB "
        f"items={stats.items_removed} stage={stats.stage_triggered}"
    )
    return stats


def run_post_sweep(
    target_dir: Path,
    cargo_home: Path | None,
    max_size_bytes: int,
    max_fs_percent: float,
    incremental_days: float,
    max_cargo_home_bytes: int,
    now: float | None = None,
) -> SweepStats:
    stats = SweepStats()
    now = time.time() if now is None else now
    before_bytes = entry_size_bytes(target_dir) if target_dir.is_dir() else 0
    before_fs = fs_used_percent(target_dir)

    if target_dir.is_dir():
        clean_crashed_and_tmp(target_dir, stats)
        compact_incremental(target_dir, incremental_days, now, stats)
        prune_orphaned_binaries(target_dir, stats)

        current_bytes = entry_size_bytes(target_dir)
        current_fs = fs_used_percent(target_dir)
        if current_bytes > max_size_bytes or current_fs >= max_fs_percent:
            stats.stage_triggered = "stage1-drop-incremental"
            drop_all_incremental(target_dir, stats)

            goal_bytes = int(max_size_bytes * 0.75)
            goal_fs = max(0.0, max_fs_percent - 5.0)
            if (
                entry_size_bytes(target_dir) > max_size_bytes
                or fs_used_percent(target_dir) >= max_fs_percent
            ):
                stats.stage_triggered = "stage2-evict-oldest-hashes"
                evict_oldest_artifact_groups(target_dir, goal_bytes, goal_fs, stats)

            if fs_used_percent(target_dir) >= max_fs_percent:
                stats.stage_triggered = "stage3-wipe-target"
                wipe_target_contents(target_dir, stats)

    if cargo_home is not None and cargo_home.is_dir():
        sweep_cargo_home(cargo_home, max_cargo_home_bytes, max_fs_percent, stats)

    after_bytes = entry_size_bytes(target_dir) if target_dir.is_dir() else 0
    after_fs = fs_used_percent(target_dir)
    cargo_part = ""
    if cargo_home is not None and cargo_home.is_dir():
        cargo_part = f" cargo_home={entry_size_bytes(cargo_home) / GIB:.2f} GiB"
    print(
        f"[sweep] target={before_bytes / GIB:.2f}->{after_bytes / GIB:.2f} GiB"
        f"{cargo_part} fs={before_fs:.1f}%->{after_fs:.1f}% "
        f"reclaimed={stats.bytes_reclaimed / MIB:.1f} MiB "
        f"items={stats.items_removed} stage={stats.stage_triggered}"
    )
    return stats


def parse_args(argv: list[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Sweep and cap persistent Cargo target and cache directories."
    )
    parser.add_argument("target_dir", type=Path, help="Cargo target directory to sweep.")
    parser.add_argument(
        "--pre-check",
        action="store_true",
        help="Fast pre-build guard that recovers full or oversized sticky disks.",
    )
    parser.add_argument(
        "--cargo-home",
        type=Path,
        default=None,
        help="Optional CARGO_HOME directory whose registry/git caches are also bounded.",
    )
    parser.add_argument(
        "--max-size-gb",
        type=float,
        default=8.0,
        help="Maximum target directory size in GiB before staged eviction (default: 8.0).",
    )
    parser.add_argument(
        "--max-fs-percent",
        type=float,
        default=70.0,
        help="Maximum filesystem used %% after post-sweep (default: 70.0).",
    )
    parser.add_argument(
        "--pre-fs-percent",
        type=float,
        default=80.0,
        help="Emergency filesystem used %% threshold in --pre-check mode (default: 80.0).",
    )
    parser.add_argument(
        "--incremental-days",
        type=float,
        default=7.0,
        help="Remove incremental crate directories idle longer than this many days (default: 7.0).",
    )
    parser.add_argument(
        "--max-cargo-home-gb",
        type=float,
        default=2.0,
        help="Maximum CARGO_HOME registry/git cache size in GiB before pruning (default: 2.0).",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(sys.argv[1:] if argv is None else argv)
    max_size_bytes = max(0, int(args.max_size_gb * GIB))
    max_cargo_home_bytes = max(0, int(args.max_cargo_home_gb * GIB))
    if args.pre_check:
        run_pre_check(
            target_dir=args.target_dir,
            cargo_home=args.cargo_home,
            max_size_bytes=max_size_bytes,
            pre_fs_percent=args.pre_fs_percent,
            max_cargo_home_bytes=max_cargo_home_bytes,
        )
    else:
        run_post_sweep(
            target_dir=args.target_dir,
            cargo_home=args.cargo_home,
            max_size_bytes=max_size_bytes,
            max_fs_percent=args.max_fs_percent,
            incremental_days=args.incremental_days,
            max_cargo_home_bytes=max_cargo_home_bytes,
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
