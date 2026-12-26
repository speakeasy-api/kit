#!/usr/bin/env python3
"""Keep persistent Cargo target and cache directories bounded on CI sticky disks.

Prevents sticky-disk bloat from exhausting disk space (ENOSPC) by:
  1. Removing crashed incremental `*-working` directories and stale `tmp/`.
  2. Trimming over-budget `$CARGO_HOME` registry/git caches before escalating
     compiled target eviction.
  3. Compacting incremental compilation sessions to the newest session per crate
     and pruning idle incremental crate directories older than `--incremental-days`.
  4. Pruning orphaned large compiled binaries when more than 2 build
     hashes accumulate for the same stem, while protecting artifacts used by the
     current job (profile-root hard links and `--protect-path`/`--protect-paths-file`).
  5. Enforcing hard size (`--max-size-gb`) and filesystem-utilization
     (`--max-fs-percent` / `--pre-fs-percent`) high-water marks via staged
     eviction, and failing explicitly if either limit remains violated after all
     sweepable caches are exhausted.
"""

from __future__ import annotations

import argparse
from collections.abc import Iterator
from dataclasses import dataclass, field
import json
import os
from pathlib import Path
import re
import shutil
import stat
import sys
import tempfile
import time

GIB = 1024**3
MIB = 1024**2
DAY_SECS = 86400.0

EXEC_BIN_RE = re.compile(r"^([A-Za-z0-9_-]+)-([0-9a-f]{16})$")
CARGO_HASH_RE = re.compile(r"-([0-9a-f]{16})(?:\.[A-Za-z0-9_.]+)?$")
MIN_ORPHAN_BIN_BYTES = 1 * MIB
MAX_HASHES_PER_BIN_STEM = 2
USAGE_STATE_FILENAME = ".sweep-last-used.json"


@dataclass
class SweepStats:
    bytes_reclaimed: int = 0
    items_removed: int = 0
    stage_triggered: str = "none"
    errors: list[str] = field(default_factory=list)
    within_limits: bool = True


def is_real_dir(path: Path) -> bool:
    """Return True only when path is a directory and NOT a symlink."""
    try:
        return stat.S_ISDIR(path.lstat().st_mode)
    except OSError:
        return False


def is_within_root(path: Path, root: Path) -> bool:
    """Check lexicographically (without resolving symlinks) that path is inside root."""
    try:
        path.relative_to(root)
        return True
    except ValueError:
        return False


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


def _stat_bytes(st: os.stat_result, seen_inodes: set[tuple[int, int]]) -> int:
    """Count file size once per unique inode when hard-linked."""
    if st.st_nlink > 1:
        key = (st.st_dev, st.st_ino)
        if key in seen_inodes:
            return 0
        seen_inodes.add(key)
    return st.st_size


def entry_size_bytes(path: Path, seen_inodes: set[tuple[int, int]] | None = None) -> int:
    """Recursively sum unique-inode st_size without following symlinks."""
    if seen_inodes is None:
        seen_inodes = set()
    try:
        st = path.lstat()
    except OSError:
        return 0
    if not stat.S_ISDIR(st.st_mode):
        return _stat_bytes(st, seen_inodes)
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
                        total += _stat_bytes(est, seen_inodes)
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


def _chmod_writable(path: Path, root: Path | None) -> None:
    """Make an owned file or directory writable if inside root and not a symlink."""
    if root is not None and not is_within_root(path, root):
        return
    try:
        st = path.lstat()
    except OSError:
        return
    if stat.S_ISLNK(st.st_mode):
        return
    if stat.S_ISDIR(st.st_mode):
        mode = stat.S_IMODE(st.st_mode) | stat.S_IRUSR | stat.S_IWUSR | stat.S_IXUSR
    else:
        mode = stat.S_IMODE(st.st_mode) | stat.S_IRUSR | stat.S_IWUSR
    try:
        os.chmod(path, mode)
    except OSError:
        pass


def _make_tree_writable(path: Path, root: Path | None) -> None:
    """Pre-repair read-only directories inside an owned cache subtree before rmtree."""
    _chmod_writable(path, root)
    stack = [path]
    while stack:
        current = stack.pop()
        try:
            with os.scandir(current) as it:
                for entry in it:
                    p = Path(entry.path)
                    try:
                        st = entry.stat(follow_symlinks=False)
                    except OSError:
                        continue
                    if stat.S_ISDIR(st.st_mode):
                        _chmod_writable(p, root)
                        stack.append(p)
        except OSError:
            continue


def remove_path(path: Path, stats: SweepStats, root: Path | None = None) -> int:
    """Delete a file, symlink, or directory tree safely inside root."""
    if root is not None and not is_within_root(path, root):
        stats.errors.append(f"refused to delete path outside cache root: {path}")
        return 0
    try:
        st = path.lstat()
    except FileNotFoundError:
        return 0
    except OSError as exc:
        stats.errors.append(f"could not stat {path}: {exc}")
        return 0

    size = entry_size_bytes(path)

    def _on_error(func, failed_path, exc) -> None:
        failed = Path(failed_path)
        # On Linux/POSIX, unlinking a child requires +wx on its parent directory.
        _chmod_writable(failed.parent, root)
        _chmod_writable(failed, root)
        try:
            func(failed_path)
        except FileNotFoundError:
            pass
        except OSError as retry_exc:
            stats.errors.append(f"failed to remove {failed_path}: {retry_exc}")

    if stat.S_ISDIR(st.st_mode) and not stat.S_ISLNK(st.st_mode):
        _chmod_writable(path.parent, root)
        _make_tree_writable(path, root)
        if sys.version_info >= (3, 12):
            shutil.rmtree(path, onexc=_on_error)
        else:
            shutil.rmtree(path, onerror=_on_error)
    else:
        try:
            path.unlink()
        except FileNotFoundError:
            return 0
        except PermissionError:
            _chmod_writable(path.parent, root)
            _chmod_writable(path, root)
            try:
                path.unlink()
            except FileNotFoundError:
                return 0
            except OSError as exc:
                stats.errors.append(f"failed to remove {path}: {exc}")
                return 0
        except OSError as exc:
            stats.errors.append(f"failed to remove {path}: {exc}")
            return 0

    if not path.exists() and not path.is_symlink():
        stats.bytes_reclaimed += size
        stats.items_removed += 1
        return size
    return 0


def iter_profile_dirs(target_dir: Path) -> list[Path]:
    """Return real Cargo profile directories (e.g. debug, release, <triple>/debug)."""
    if not is_real_dir(target_dir):
        return []
    profiles: list[Path] = []
    markers = ("deps", "incremental", ".fingerprint", "build")
    try:
        with os.scandir(target_dir) as it:
            for entry in it:
                if not entry.is_dir(follow_symlinks=False):
                    continue
                p = Path(entry.path)
                if any(is_real_dir(p / m) for m in markers):
                    profiles.append(p)
                else:
                    try:
                        with os.scandir(p) as sub_it:
                            for sub in sub_it:
                                if not sub.is_dir(follow_symlinks=False):
                                    continue
                                sp = Path(sub.path)
                                if any(is_real_dir(sp / m) for m in markers):
                                    profiles.append(sp)
                    except OSError:
                        continue
    except OSError:
        pass
    return profiles


def _entries(directory: Path) -> Iterator[os.DirEntry[str]]:
    if not is_real_dir(directory):
        return
    try:
        with os.scandir(directory) as entries:
            yield from entries
    except OSError:
        return


def _build_units(package: Path) -> Iterator[Path]:
    """Cargo 1.100+ stores separate compilation units in build/<package>/<hash>."""
    for entry in _entries(package):
        if re.fullmatch(r"[0-9a-f]{16}", entry.name) and entry.is_dir(follow_symlinks=False):
            yield Path(entry.path)


def _artifact_dirs(profile: Path) -> Iterator[tuple[Path, Path | None]]:
    yield profile / "deps", None
    for package in _entries(profile / "build"):
        for unit in _build_units(Path(package.path)):
            yield unit / "out", unit


def collect_protected_artifacts(
    target_dir: Path,
    protect_paths: list[Path],
    now: float,
) -> tuple[set[tuple[int, int]], set[str], dict[str, float]]:
    """Collect active inodes, active Cargo hashes, and persisted hash last-used times."""
    protected_inodes: set[tuple[int, int]] = set()
    protected_hashes: set[str] = set()

    # Load historical last-used timestamps so reused hashes retain recency.
    usage_file = target_dir / USAGE_STATE_FILENAME
    last_used: dict[str, float] = {}
    if usage_file.is_file() and not usage_file.is_symlink():
        try:
            raw = json.loads(usage_file.read_text(encoding="utf-8"))
            if isinstance(raw, dict):
                for k, v in raw.items():
                    if isinstance(k, str) and isinstance(v, (int, float)):
                        last_used[k] = float(v)
        except (OSError, json.JSONDecodeError):
            pass

    def _register(p: Path) -> None:
        match = CARGO_HASH_RE.search(p.name)
        if match:
            h = match.group(1)
            protected_hashes.add(h)
            last_used[h] = now
        try:
            st = p.lstat()
        except OSError:
            return
        if stat.S_ISREG(st.st_mode):
            protected_inodes.add((st.st_dev, st.st_ino))

    # Automatically protect regular files directly inside each profile dir
    # (e.g. target/debug/kit hard-linked to target/debug/deps/kit-<hash>).
    for profile in iter_profile_dirs(target_dir):
        try:
            with os.scandir(profile) as it:
                for entry in it:
                    if entry.is_file(follow_symlinks=False):
                        _register(Path(entry.path))
        except OSError:
            continue

    # Explicit outputs can live in run/out or artifact/<kind>, not just out/.
    build_roots = {Path(os.path.abspath(profile)) / "build" for profile in iter_profile_dirs(target_dir)}
    for p in protect_paths:
        _register(p)
        for parent in Path(os.path.abspath(p)).parents:
            if parent.parent.parent in build_roots and re.fullmatch(r"[0-9a-f]{16}", parent.name):
                protected_hashes.add(parent.name)
                last_used[parent.name] = now
                break

    # A profile output may be a hard link to an unhashed binary. Protect
    # its entire unit, including the fingerprint, using the directory hash.
    if protected_inodes:
        for profile in iter_profile_dirs(target_dir):
            for directory, unit in _artifact_dirs(profile):
                for entry in _entries(directory):
                    try:
                        st = entry.stat(follow_symlinks=False)
                    except OSError:
                        continue
                    if (st.st_dev, st.st_ino) not in protected_inodes:
                        continue
                    if unit is not None:
                        h = unit.name
                    else:
                        match = CARGO_HASH_RE.search(entry.name)
                        if not match:
                            continue
                        h = match.group(1)
                    protected_hashes.add(h)
                    last_used[h] = now

    return (protected_inodes, protected_hashes, last_used)


def save_usage_state(target_dir: Path, last_used: dict[str, float]) -> None:
    if not is_real_dir(target_dir) or not last_used:
        return
    usage_file = target_dir / USAGE_STATE_FILENAME
    try:
        fd, tmp_name = tempfile.mkstemp(
            prefix=".sweep-usage.", suffix=".tmp", dir=str(target_dir)
        )
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as handle:
                json.dump(last_used, handle, separators=(",", ":"))
            os.replace(tmp_name, usage_file)
        except Exception:
            try:
                os.unlink(tmp_name)
            except OSError:
                pass
            raise
    except OSError:
        pass


def clean_crashed_and_tmp(target_dir: Path, stats: SweepStats) -> None:
    """Remove crashed `*-working` incremental dirs and `target/tmp/` contents."""
    tmp_dir = target_dir / "tmp"
    if is_real_dir(tmp_dir):
        remove_path(tmp_dir, stats, root=target_dir)
    for profile in iter_profile_dirs(target_dir):
        inc_dir = profile / "incremental"
        if not is_real_dir(inc_dir):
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
                                    remove_path(Path(sess.path), stats, root=target_dir)
                    except OSError:
                        continue
        except OSError:
            continue


def compact_incremental(
    target_dir: Path,
    incremental_days: float,
    now: float,
    stats: SweepStats,
    protected_hashes: set[str] | None = None,
    last_used: dict[str, float] | None = None,
) -> None:
    """Keep only the newest incremental session per crate and prune idle dirs."""
    protected_hashes = protected_hashes or set()
    last_used = last_used or {}
    cutoff = now - (incremental_days * DAY_SECS)
    for profile in iter_profile_dirs(target_dir):
        inc_dir = profile / "incremental"
        if not is_real_dir(inc_dir):
            continue
        try:
            crate_entries = list(os.scandir(inc_dir))
        except OSError:
            continue
        for crate_entry in crate_entries:
            if not crate_entry.is_dir(follow_symlinks=False):
                continue
            crate_path = Path(crate_entry.path)
            hash_match = CARGO_HASH_RE.search(crate_entry.name)
            crate_hash = hash_match.group(1) if hash_match else None
            is_protected = crate_hash is not None and crate_hash in protected_hashes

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
                eff_mtime = max(
                    entry_newest_mtime(crate_path),
                    last_used.get(crate_hash, 0.0) if crate_hash else 0.0,
                )
                if not is_protected and eff_mtime < cutoff:
                    remove_path(crate_path, stats, root=target_dir)
                continue

            sessions.sort(key=lambda item: item[0], reverse=True)
            newest_mtime = max(
                sessions[0][0],
                last_used.get(crate_hash, 0.0) if crate_hash else 0.0,
            )
            if not is_protected and newest_mtime < cutoff:
                remove_path(crate_path, stats, root=target_dir)
                continue

            for _mtime, old_session in sessions[1:]:
                remove_path(old_session, stats, root=target_dir)


def prune_orphaned_binaries(
    target_dir: Path,
    stats: SweepStats,
    protected_inodes: set[tuple[int, int]] | None = None,
    protected_hashes: set[str] | None = None,
    last_used: dict[str, float] | None = None,
) -> None:
    """Keep active and newest large executables per package and stem."""
    protected_inodes = protected_inodes or set()
    protected_hashes = protected_hashes or set()
    last_used = last_used or {}

    for profile in iter_profile_dirs(target_dir):
        by_stem: dict[tuple[str, str], list[tuple[bool, float, Path]]] = {}
        for directory, unit in _artifact_dirs(profile):
            # Fingerprints distinguish same-named bins, examples and tests.
            # Ignore custom build scripts and unknown or incomplete units.
            if unit is not None:
                for marker in _entries(unit / "fingerprint"):
                    if (
                        marker.name.startswith(("bin-", "example-", "test-", "bench-"))
                        and not marker.name.endswith(".json")
                        and marker.is_file(follow_symlinks=False)
                    ):
                        key = (unit.parent.name, marker.name)
                        hash_part = unit.name
                        break
                else:
                    continue
            for entry in _entries(directory):
                name = entry.name.removesuffix(".exe")
                if "." in name:
                    continue
                if unit is None:
                    match = EXEC_BIN_RE.fullmatch(name)
                    if not match:
                        continue
                    stem, hash_part = match.groups()
                    key = ("", stem)
                try:
                    st = entry.stat(follow_symlinks=False)
                except OSError:
                    continue
                if not stat.S_ISREG(st.st_mode) or st.st_size < MIN_ORPHAN_BIN_BYTES:
                    continue
                if not (st.st_mode & (stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH)):
                    continue
                is_protected = (
                    (st.st_dev, st.st_ino) in protected_inodes
                    or hash_part in protected_hashes
                )
                eff_time = max(st.st_mtime, last_used.get(hash_part, 0.0))
                by_stem.setdefault(key, []).append(
                    (is_protected, eff_time, Path(entry.path))
                )

        for entries in by_stem.values():
            entries.sort(key=lambda item: (item[0], item[1]), reverse=True)
            for is_protected, _eff_time, bin_path in entries[MAX_HASHES_PER_BIN_STEM:]:
                if is_protected:
                    continue
                remove_path(bin_path, stats, root=target_dir)
                dep_info = bin_path.with_suffix(".d")
                if not dep_info.is_symlink() and dep_info.is_file():
                    remove_path(dep_info, stats, root=target_dir)


def drop_all_incremental(target_dir: Path, stats: SweepStats) -> None:
    for profile in iter_profile_dirs(target_dir):
        inc_dir = profile / "incremental"
        if is_real_dir(inc_dir):
            remove_path(inc_dir, stats, root=target_dir)


def evict_oldest_artifact_groups(
    target_dir: Path,
    goal_bytes: int,
    goal_fs_percent: float,
    stats: SweepStats,
    protected_hashes: set[str] | None = None,
    last_used: dict[str, float] | None = None,
) -> set[Path]:
    """Evict oldest groups and return protected paths for emergency cleanup."""
    retained: set[Path] = set()
    protected_hashes = protected_hashes or set()
    last_used = last_used or {}
    groups: dict[tuple[Path, str], tuple[str | None, list[Path]]] = {}
    subdirs = ("deps", "build", ".fingerprint", "examples")

    scored: list[tuple[float, list[Path]]] = []
    for profile in iter_profile_dirs(target_dir):
        for sub in subdirs:
            for entry in _entries(profile / sub):
                p = Path(entry.path)
                match = CARGO_HASH_RE.search(entry.name)
                if sub == "build":
                    # Never evict a package wholesale, even if its name ends
                    # in a hash. Each unit owns its out/, fingerprint/ and run/.
                    units = list(_build_units(p))
                    for unit in units:
                        if unit.name in protected_hashes:
                            retained.add(unit)
                            continue
                        newest = max(
                            (entry_newest_mtime(Path(child.path)) for child in _entries(unit)),
                            default=0.0,
                        )
                        scored.append((max(newest, last_used.get(unit.name, 0.0)), [unit]))
                    if units or not match:
                        continue
                if match:
                    h = match.group(1)
                    key = (profile, f"hash:{h}")
                else:
                    h = None
                    key = (profile, f"item:{sub}/{entry.name}")
                groups.setdefault(key, (h, []))[1].append(p)

    for hash_part, paths in groups.values():
        if hash_part in protected_hashes:
            retained.update(paths)
            continue
        newest = max((entry_newest_mtime(p) for p in paths), default=0.0)
        if hash_part is not None:
            newest = max(newest, last_used.get(hash_part, 0.0))
        scored.append((newest, paths))
    scored.sort(key=lambda item: item[0])

    est_bytes = entry_size_bytes(target_dir)
    for _mtime, paths in scored:
        if est_bytes <= goal_bytes and fs_used_percent(target_dir) <= goal_fs_percent:
            est_bytes = entry_size_bytes(target_dir)
            if est_bytes <= goal_bytes and fs_used_percent(target_dir) <= goal_fs_percent:
                break
        for p in paths:
            est_bytes -= remove_path(p, stats, root=target_dir)
    return retained


def wipe_target_contents(
    target_dir: Path, stats: SweepStats, retained: set[Path] | None = None
) -> None:
    """Clear residual data without deleting retained groups or their ancestors."""
    keep = retained or set()
    ancestors = {parent for path in keep for parent in path.parents}
    pending = [target_dir]
    while pending:
        for entry in _entries(pending.pop()):
            path = Path(entry.path)
            if path in keep or path == target_dir / "CACHEDIR.TAG":
                continue
            if path in ancestors:
                pending.append(path)
            else:
                remove_path(path, stats, root=target_dir)


def _cargo_home_cache_roots(cargo_home: Path, include_emergency: bool = False) -> list[Path]:
    roots = [
        cargo_home / "registry" / "cache",
        cargo_home / "registry" / "src",
        cargo_home / "git" / "checkouts",
    ]
    if include_emergency:
        roots.extend([cargo_home / "registry" / "index", cargo_home / "git" / "db"])
    return roots


def measure_cargo_cache_bytes(cargo_home: Path, include_emergency: bool = False) -> int:
    seen: set[tuple[int, int]] = set()
    total = 0
    for root in _cargo_home_cache_roots(cargo_home, include_emergency=include_emergency):
        if is_real_dir(root):
            total += entry_size_bytes(root, seen_inodes=seen)
    return total


def sweep_cargo_home(
    cargo_home: Path,
    max_cargo_home_bytes: int,
    max_fs_percent: float,
    stats: SweepStats,
    allow_emergency: bool = False,
) -> int:
    """Bound $CARGO_HOME registry/git caches; return measured cache bytes afterwards."""
    if not is_real_dir(cargo_home):
        return 0
    total_bytes = measure_cargo_cache_bytes(cargo_home)
    if total_bytes <= max_cargo_home_bytes and fs_used_percent(cargo_home) < max_fs_percent:
        return total_bytes

    goal_bytes = int(max_cargo_home_bytes * 0.75)
    goal_fs = max(0.0, max_fs_percent - 5.0)
    candidates: list[tuple[float, Path]] = []

    for reg_root in (cargo_home / "registry" / "cache", cargo_home / "registry" / "src"):
        if not is_real_dir(reg_root):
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
    if is_real_dir(git_checkouts):
        try:
            with os.scandir(git_checkouts) as it:
                for entry in it:
                    p = Path(entry.path)
                    candidates.append((entry_newest_mtime(p), p))
        except OSError:
            pass

    candidates.sort(key=lambda item: item[0])
    removed_any = False
    est_bytes = total_bytes
    for _mtime, path in candidates:
        if est_bytes <= goal_bytes and fs_used_percent(cargo_home) <= goal_fs:
            est_bytes = measure_cargo_cache_bytes(cargo_home)
            if est_bytes <= goal_bytes and fs_used_percent(cargo_home) <= goal_fs:
                break
        removed = remove_path(path, stats, root=cargo_home)
        if removed > 0:
            removed_any = True
            est_bytes -= removed

    if allow_emergency and fs_used_percent(cargo_home) >= max_fs_percent:
        for emergency_root in (cargo_home / "registry" / "index", cargo_home / "git" / "db"):
            if is_real_dir(emergency_root):
                if remove_path(emergency_root, stats, root=cargo_home) > 0:
                    removed_any = True

    return measure_cargo_cache_bytes(cargo_home) if removed_any else total_bytes


def run_pre_check(
    target_dir: Path,
    cargo_home: Path | None,
    max_size_bytes: int,
    pre_fs_percent: float,
    max_cargo_home_bytes: int,
) -> SweepStats:
    stats = SweepStats()
    if is_real_dir(target_dir):
        clean_crashed_and_tmp(target_dir, stats)

    items_at_measure = stats.items_removed
    before_bytes = entry_size_bytes(target_dir) if is_real_dir(target_dir) else 0
    before_fs = fs_used_percent(target_dir)
    pre_size_limit = int(max_size_bytes * 1.25)

    # Trim an over-budget Cargo registry before evicting warm compiled targets.
    if cargo_home is not None and is_real_dir(cargo_home):
        cargo_bytes = measure_cargo_cache_bytes(cargo_home)
        if cargo_bytes > max_cargo_home_bytes:
            sweep_cargo_home(cargo_home, max_cargo_home_bytes, pre_fs_percent, stats)

    current_fs = before_fs if stats.items_removed == items_at_measure else fs_used_percent(target_dir)
    current_bytes = before_bytes

    if current_fs >= pre_fs_percent or current_bytes > pre_size_limit:
        stats.stage_triggered = "pre-stage1-drop-incremental"
        drop_all_incremental(target_dir, stats)

        current_bytes = entry_size_bytes(target_dir) if is_real_dir(target_dir) else 0
        current_fs = fs_used_percent(target_dir)
        if current_fs >= pre_fs_percent or current_bytes > pre_size_limit:
            stats.stage_triggered = "pre-stage2-wipe-target"
            wipe_target_contents(target_dir, stats)
            current_bytes = entry_size_bytes(target_dir) if is_real_dir(target_dir) else 0
            current_fs = fs_used_percent(target_dir)

        if cargo_home is not None and is_real_dir(cargo_home) and current_fs >= pre_fs_percent:
            stats.stage_triggered = "pre-stage3-prune-cargo-home"
            sweep_cargo_home(
                cargo_home,
                max_cargo_home_bytes,
                pre_fs_percent,
                stats,
                allow_emergency=True,
            )
            current_fs = fs_used_percent(target_dir)

    after_bytes = (
        before_bytes
        if stats.items_removed == items_at_measure
        else (entry_size_bytes(target_dir) if is_real_dir(target_dir) else 0)
    )
    after_fs = before_fs if stats.items_removed == items_at_measure else fs_used_percent(target_dir)

    print(
        f"[sweep --pre-check] target={before_bytes / GIB:.2f}->{after_bytes / GIB:.2f} GiB "
        f"fs={before_fs:.1f}%->{after_fs:.1f}% "
        f"reclaimed={stats.bytes_reclaimed / MIB:.1f} MiB "
        f"items={stats.items_removed} stage={stats.stage_triggered}"
    )

    if after_bytes > pre_size_limit or after_fs >= pre_fs_percent:
        stats.within_limits = False
        print(
            f"[sweep --pre-check] ERROR: cache still over limit after recovery "
            f"(target={after_bytes / GIB:.2f} GiB > {pre_size_limit / GIB:.2f} GiB or "
            f"fs={after_fs:.1f}% >= {pre_fs_percent:.1f}%)",
            file=sys.stderr,
        )
    for err in stats.errors:
        print(f"[sweep --pre-check] warning: {err}", file=sys.stderr)
    return stats


def run_post_sweep(
    target_dir: Path,
    cargo_home: Path | None,
    max_size_bytes: int,
    max_fs_percent: float,
    incremental_days: float,
    max_cargo_home_bytes: int,
    protect_paths: list[Path] | None = None,
    now: float | None = None,
) -> SweepStats:
    stats = SweepStats()
    now = time.time() if now is None else now
    protect_paths = protect_paths or []

    before_bytes = entry_size_bytes(target_dir) if is_real_dir(target_dir) else 0
    before_fs = fs_used_percent(target_dir)
    cargo_cache_bytes: int | None = None

    # Trim an over-budget Cargo registry before evicting compiled targets.
    if cargo_home is not None and is_real_dir(cargo_home):
        cargo_cache_bytes = measure_cargo_cache_bytes(cargo_home)
        if cargo_cache_bytes > max_cargo_home_bytes:
            cargo_cache_bytes = sweep_cargo_home(
                cargo_home, max_cargo_home_bytes, max_fs_percent, stats
            )

    protected_inodes: set[tuple[int, int]] = set()
    protected_hashes: set[str] = set()
    last_used: dict[str, float] = {}

    if is_real_dir(target_dir):
        protected_inodes, protected_hashes, last_used = collect_protected_artifacts(
            target_dir, protect_paths, now
        )
        items_before_target = stats.items_removed
        clean_crashed_and_tmp(target_dir, stats)
        compact_incremental(
            target_dir,
            incremental_days,
            now,
            stats,
            protected_hashes=protected_hashes,
            last_used=last_used,
        )
        prune_orphaned_binaries(
            target_dir,
            stats,
            protected_inodes=protected_inodes,
            protected_hashes=protected_hashes,
            last_used=last_used,
        )

        current_bytes = (
            before_bytes
            if stats.items_removed == items_before_target
            else entry_size_bytes(target_dir)
        )
        current_fs = before_fs if stats.items_removed == 0 else fs_used_percent(target_dir)

        if current_bytes > max_size_bytes or current_fs >= max_fs_percent:
            stats.stage_triggered = "stage1-drop-incremental"
            drop_all_incremental(target_dir, stats)

            goal_bytes = int(max_size_bytes * 0.75)
            goal_fs = max(0.0, max_fs_percent - 5.0)
            current_bytes = entry_size_bytes(target_dir)
            current_fs = fs_used_percent(target_dir)

            if current_bytes > max_size_bytes or current_fs >= max_fs_percent:
                stats.stage_triggered = "stage2-evict-oldest-hashes"
                retained = evict_oldest_artifact_groups(
                    target_dir,
                    goal_bytes,
                    goal_fs,
                    stats,
                    protected_hashes=protected_hashes,
                    last_used=last_used,
                )
                current_bytes = entry_size_bytes(target_dir)
                current_fs = fs_used_percent(target_dir)

            if current_bytes > max_size_bytes or current_fs >= max_fs_percent:
                stats.stage_triggered = "stage3-wipe-target"
                # Keep profile aliases and explicitly named files too.
                for profile in iter_profile_dirs(target_dir):
                    for entry in _entries(profile):
                        if entry.is_file(follow_symlinks=False):
                            retained.add(Path(entry.path))
                # Normalize parent segments without following symlinks. Keep keys
                # in the same spelling as the traversal rooted at target_dir.
                root = Path(os.path.abspath(target_dir))
                for path in protect_paths:
                    normalized = Path(os.path.abspath(path))
                    if normalized.is_relative_to(root):
                        retained.add(target_dir / normalized.relative_to(root))
                wipe_target_contents(target_dir, stats, retained)
                last_used = {h: t for h, t in last_used.items() if h in protected_hashes}
                current_bytes = entry_size_bytes(target_dir)
                current_fs = fs_used_percent(target_dir)

        if last_used:
            save_usage_state(target_dir, last_used)
    else:
        current_bytes = 0
        current_fs = before_fs if stats.items_removed == 0 else fs_used_percent(target_dir)

    if cargo_home is not None and is_real_dir(cargo_home):
        if current_fs >= max_fs_percent or (
            cargo_cache_bytes is not None and cargo_cache_bytes > max_cargo_home_bytes
        ):
            cargo_cache_bytes = sweep_cargo_home(
                cargo_home,
                max_cargo_home_bytes,
                max_fs_percent,
                stats,
                allow_emergency=True,
            )
            current_fs = fs_used_percent(target_dir)

    after_bytes = current_bytes
    after_fs = current_fs
    cargo_part = ""
    if cargo_cache_bytes is not None:
        cargo_part = f" cargo_cache={cargo_cache_bytes / GIB:.2f} GiB"
    print(
        f"[sweep] target={before_bytes / GIB:.2f}->{after_bytes / GIB:.2f} GiB"
        f"{cargo_part} fs={before_fs:.1f}%->{after_fs:.1f}% "
        f"reclaimed={stats.bytes_reclaimed / MIB:.1f} MiB "
        f"items={stats.items_removed} stage={stats.stage_triggered}"
    )

    cargo_over = (
        cargo_cache_bytes is not None and cargo_cache_bytes > max_cargo_home_bytes
    )
    if after_bytes > max_size_bytes or after_fs >= max_fs_percent or cargo_over:
        stats.within_limits = False
        print(
            f"[sweep] ERROR: cache still over limit after sweep "
            f"(target={after_bytes / GIB:.2f}/{max_size_bytes / GIB:.2f} GiB, "
            f"cargo_cache={(cargo_cache_bytes or 0) / GIB:.2f}/{max_cargo_home_bytes / GIB:.2f} GiB, "
            f"fs={after_fs:.1f}%/{max_fs_percent:.1f}%)",
            file=sys.stderr,
        )
    for err in stats.errors:
        print(f"[sweep] warning: {err}", file=sys.stderr)
    return stats


def _load_protect_paths(
    direct_paths: list[Path], paths_file: Path | None
) -> list[Path]:
    result = list(direct_paths)
    if paths_file is not None and paths_file.is_file():
        for line in paths_file.read_text(encoding="utf-8").splitlines():
            stripped = line.strip()
            if stripped:
                result.append(Path(stripped))
    return result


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
        "--protect-path",
        action="append",
        type=Path,
        default=[],
        help="Artifact path used by the current job to protect from pruning (repeatable).",
    )
    parser.add_argument(
        "--protect-paths-file",
        type=Path,
        default=None,
        help="File containing newline-delimited artifact paths used by the current job.",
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
        stats = run_pre_check(
            target_dir=args.target_dir,
            cargo_home=args.cargo_home,
            max_size_bytes=max_size_bytes,
            pre_fs_percent=args.pre_fs_percent,
            max_cargo_home_bytes=max_cargo_home_bytes,
        )
    else:
        protect_paths = _load_protect_paths(args.protect_path, args.protect_paths_file)
        stats = run_post_sweep(
            target_dir=args.target_dir,
            cargo_home=args.cargo_home,
            max_size_bytes=max_size_bytes,
            max_fs_percent=args.max_fs_percent,
            incremental_days=args.incremental_days,
            max_cargo_home_bytes=max_cargo_home_bytes,
            protect_paths=protect_paths,
        )
    return 0 if stats.within_limits else 1


if __name__ == "__main__":
    raise SystemExit(main())
