"""Exercise the Cargo sticky-disk sweeper through its CLI and module helpers."""

from __future__ import annotations

import importlib.util
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time
import unittest
from unittest import mock

SCRIPT = Path(__file__).resolve().parents[1] / "sweep-cargo-target.py"
SPEC = importlib.util.spec_from_file_location("sweep_cargo_target", SCRIPT)
assert SPEC is not None and SPEC.loader is not None
SWEEP = importlib.util.module_from_spec(SPEC)
sys.modules["sweep_cargo_target"] = SWEEP
SPEC.loader.exec_module(SWEEP)


def make_file(path: Path, size: int, mtime: float, executable: bool = False) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(b"x" * size)
    if executable:
        os.chmod(path, 0o755)
    os.utime(path, (mtime, mtime))
    return path


class SweepCargoTargetTests(unittest.TestCase):
    def run_cli(self, *args: str) -> subprocess.CompletedProcess[str]:
        return subprocess.run(
            [sys.executable, str(SCRIPT), *args],
            capture_output=True,
            text=True,
        )

    def test_compacts_incremental_sessions_and_removes_crashed_working_and_tmp(self):
        now = time.time()
        with tempfile.TemporaryDirectory() as tmp:
            target = Path(tmp) / "target"
            crate_inc = target / "debug" / "incremental" / "kit_core-1111"
            old_sess = crate_inc / "s-old"
            new_sess = crate_inc / "s-new"
            working = crate_inc / "s-crashed-working"
            idle_crate = target / "debug" / "incremental" / "stale_crate-2222" / "s-ancient"

            make_file(old_sess / "dep-graph.bin", 4096, now - 3600)
            os.utime(old_sess, (now - 3600, now - 3600))
            make_file(new_sess / "dep-graph.bin", 4096, now - 60)
            os.utime(new_sess, (now - 60, now - 60))
            make_file(working / "dep-graph.bin", 4096, now - 10)
            make_file(idle_crate / "dep-graph.bin", 4096, now - (10 * 86400))
            os.utime(idle_crate, (now - (10 * 86400), now - (10 * 86400)))
            os.utime(idle_crate.parent, (now - (10 * 86400), now - (10 * 86400)))
            make_file(target / "tmp" / "leftover.bin", 1024, now - 10)

            res = self.run_cli(
                str(target),
                "--max-size-gb", "10",
                "--max-fs-percent", "99.9",
                "--incremental-days", "7",
            )
            self.assertEqual(res.returncode, 0, res.stderr)
            self.assertTrue(new_sess.exists())
            self.assertFalse(old_sess.exists())
            self.assertFalse(working.exists())
            self.assertFalse(idle_crate.parent.exists())
            self.assertFalse((target / "tmp").exists())

    def test_prunes_orphaned_large_binaries_while_protecting_active_reused_binary(self):
        now = time.time()
        with tempfile.TemporaryDirectory() as tmp:
            target = Path(tmp) / "target"
            deps = target / "debug" / "deps"
            h_active_old = "0000000000000001"
            h_mid = "0000000000000002"
            h_new = "0000000000000003"
            size = SWEEP.MIN_ORPHAN_BIN_BYTES + 1024

            active_bin = make_file(
                deps / f"kit_core-{h_active_old}", size, now - 300, executable=True
            )
            make_file(deps / f"kit_core-{h_active_old}.d", 64, now - 300)
            make_file(deps / f"kit_core-{h_mid}", size, now - 200, executable=True)
            make_file(deps / f"kit_core-{h_mid}.d", 64, now - 200)
            make_file(deps / f"kit_core-{h_new}", size, now - 100, executable=True)
            make_file(deps / f"kit_core-{h_new}.d", 64, now - 100)
            for idx, h in enumerate((h_active_old, h_mid, h_new)):
                make_file(deps / f"libfoo-{h}.rlib", size, now - (300 - idx * 100))

            res = self.run_cli(
                str(target),
                "--max-size-gb", "10",
                "--max-fs-percent", "99.9",
                "--protect-path", str(active_bin),
            )
            self.assertEqual(res.returncode, 0, res.stderr)
            # The protected older binary survives; the oldest unprotected hash (h_mid) is pruned.
            self.assertTrue(active_bin.exists())
            self.assertFalse((deps / f"kit_core-{h_mid}").exists())
            self.assertFalse((deps / f"kit_core-{h_mid}.d").exists())
            self.assertTrue((deps / f"kit_core-{h_new}").exists())
            for h in (h_active_old, h_mid, h_new):
                self.assertTrue((deps / f"libfoo-{h}.rlib").exists())

    def test_enforces_hard_size_cap_including_untracked_target_subdirs(self):
        now = time.time()
        with tempfile.TemporaryDirectory() as tmp:
            target = Path(tmp) / "target"
            make_file(target / "doc" / "large.html", 4096, now)
            with mock.patch.object(SWEEP, "fs_used_percent", return_value=20.0):
                stats = SWEEP.run_post_sweep(
                    target_dir=target,
                    cargo_home=None,
                    max_size_bytes=1024,
                    max_fs_percent=70.0,
                    incremental_days=7.0,
                    max_cargo_home_bytes=2 * SWEEP.GIB,
                    now=now,
                )
            self.assertTrue(stats.within_limits)
            self.assertEqual(stats.stage_triggered, "stage3-wipe-target")
            self.assertLessEqual(SWEEP.entry_size_bytes(target), 1024)

    def test_enforces_hard_size_cap_by_dropping_incremental_then_oldest_hash_groups(self):
        now = time.time()
        with tempfile.TemporaryDirectory() as tmp:
            target = Path(tmp) / "target"
            make_file(
                target / "debug" / "incremental" / "kit-1" / "s-1" / "data",
                20 * 1024,
                now - 5,
            )
            old_h = "aaaaaaaaaaaaaaaa"
            make_file(target / "debug" / "deps" / f"libold-{old_h}.rlib", 50 * 1024, now - 500)
            old_fp = target / "debug" / ".fingerprint" / f"old-{old_h}"
            make_file(old_fp / "invoked.timestamp", 10 * 1024, now - 500)
            os.utime(old_fp, (now - 500, now - 500))
            new_h = "bbbbbbbbbbbbbbbb"
            make_file(target / "debug" / "deps" / f"libnew-{new_h}.rlib", 35 * 1024, now - 10)
            new_fp = target / "debug" / ".fingerprint" / f"new-{new_h}"
            make_file(new_fp / "invoked.timestamp", 5 * 1024, now - 10)
            os.utime(new_fp, (now - 10, now - 10))

            with mock.patch.object(SWEEP, "fs_used_percent", return_value=20.0):
                stats = SWEEP.run_post_sweep(
                    target_dir=target,
                    cargo_home=None,
                    max_size_bytes=60 * 1024,
                    max_fs_percent=70.0,
                    incremental_days=7.0,
                    max_cargo_home_bytes=2 * SWEEP.GIB,
                    now=now,
                )

            self.assertTrue(stats.within_limits)
            self.assertEqual(stats.stage_triggered, "stage2-evict-oldest-hashes")
            self.assertFalse((target / "debug" / "incremental").exists())
            self.assertFalse((target / "debug" / "deps" / f"libold-{old_h}.rlib").exists())
            self.assertFalse((target / "debug" / ".fingerprint" / f"old-{old_h}").exists())
            self.assertTrue((target / "debug" / "deps" / f"libnew-{new_h}.rlib").exists())
            self.assertTrue((target / "debug" / ".fingerprint" / f"new-{new_h}").exists())

    def test_trims_over_budget_registry_before_evicting_compiled_targets(self):
        now = time.time()
        with tempfile.TemporaryDirectory() as tmp:
            target = Path(tmp) / "target"
            cargo_home = Path(tmp) / "cargo"
            artifact = make_file(
                target / "debug" / "deps" / "libwarm-1111111111111111.rlib", 16 * 1024, now - 10
            )
            bloated_crate = make_file(
                cargo_home / "registry" / "cache" / "idx" / "huge.crate", 64 * 1024, now - 100
            )

            # Simulate disk pressure that clears as soon as the over-budget registry is trimmed.
            def fake_fs(_path: Path) -> float:
                return 85.0 if bloated_crate.exists() else 40.0

            with mock.patch.object(SWEEP, "fs_used_percent", side_effect=fake_fs):
                stats = SWEEP.run_post_sweep(
                    target_dir=target,
                    cargo_home=cargo_home,
                    max_size_bytes=8 * SWEEP.GIB,
                    max_fs_percent=70.0,
                    incremental_days=7.0,
                    max_cargo_home_bytes=16 * 1024,
                    now=now,
                )

            self.assertTrue(stats.within_limits)
            self.assertFalse(bloated_crate.exists())
            self.assertTrue(artifact.exists())

    def test_pre_check_reports_failure_when_disk_pressure_remains_unrecoverable(self):
        now = time.time()
        with tempfile.TemporaryDirectory() as tmp:
            target = Path(tmp) / "target"
            cargo_home = Path(tmp) / "cargo"
            make_file(target / "CACHEDIR.TAG", 32, now)
            make_file(target / "debug" / "deps" / "liba-1111111111111111.rlib", 8192, now - 10)
            make_file(cargo_home / "registry" / "cache" / "index" / "old.crate", 4096, now - 100)
            make_file(cargo_home / "registry" / "index" / "sparse" / "data", 4096, now - 10)

            with mock.patch.object(SWEEP, "fs_used_percent", return_value=85.0):
                stats = SWEEP.run_pre_check(
                    target_dir=target,
                    cargo_home=cargo_home,
                    max_size_bytes=8 * SWEEP.GIB,
                    pre_fs_percent=80.0,
                    max_cargo_home_bytes=2 * SWEEP.GIB,
                )

            self.assertEqual(stats.stage_triggered, "pre-stage3-prune-cargo-home")
            self.assertFalse(stats.within_limits)
            self.assertTrue((target / "CACHEDIR.TAG").exists())
            self.assertFalse((target / "debug").exists())
            self.assertFalse((cargo_home / "registry" / "cache" / "index" / "old.crate").exists())
            self.assertFalse((cargo_home / "registry" / "index").exists())

    def test_counts_hard_linked_cargo_outputs_once(self):
        now = time.time()
        with tempfile.TemporaryDirectory() as tmp:
            target = Path(tmp) / "target"
            binary = make_file(target / "debug" / "kit", 4096, now)
            deps_bin = target / "debug" / "deps" / "kit-1234567890abcdef"
            deps_bin.parent.mkdir(parents=True, exist_ok=True)
            os.link(binary, deps_bin)
            self.assertEqual(SWEEP.entry_size_bytes(target), SWEEP.entry_size_bytes(binary))

    def test_does_not_follow_symlinks_outside_cache_root(self):
        now = time.time()
        with tempfile.TemporaryDirectory() as tmp:
            target = Path(tmp) / "target"
            outside = Path(tmp) / "outside"
            victim = make_file(outside / "important.txt", 4096, now - 500)
            (target / "debug").mkdir(parents=True)
            os.symlink(outside, target / "debug" / "deps")

            with mock.patch.object(SWEEP, "fs_used_percent", return_value=20.0):
                SWEEP.run_post_sweep(
                    target_dir=target,
                    cargo_home=None,
                    max_size_bytes=128,
                    max_fs_percent=70.0,
                    incremental_days=7.0,
                    max_cargo_home_bytes=2 * SWEEP.GIB,
                    now=now,
                )

            self.assertTrue(victim.exists())

    def test_repairs_read_only_directory_permissions_before_deleting(self):
        now = time.time()
        with tempfile.TemporaryDirectory() as tmp:
            target = Path(tmp) / "target"
            ro_dir = target / "read-only"
            make_file(ro_dir / "file.bin", 1024, now)
            ro_dir.chmod(0o500)
            stats = SWEEP.SweepStats()
            try:
                SWEEP.remove_path(ro_dir, stats, root=target)
            finally:
                if ro_dir.exists():
                    ro_dir.chmod(0o700)
            self.assertFalse(ro_dir.exists())
            self.assertEqual(stats.errors, [])

    def test_post_sweep_fails_if_cargo_cache_remains_over_cap(self):
        now = time.time()
        with tempfile.TemporaryDirectory() as tmp:
            target = Path(tmp) / "target"
            target.mkdir()
            cargo_home = Path(tmp) / "cargo"
            make_file(
                cargo_home / "registry" / "cache" / "idx" / "stuck.crate", 40 * 1024, now - 100
            )
            with (
                mock.patch.object(SWEEP, "fs_used_percent", return_value=20.0),
                mock.patch.object(SWEEP, "remove_path", return_value=0),
            ):
                stats = SWEEP.run_post_sweep(
                    target_dir=target,
                    cargo_home=cargo_home,
                    max_size_bytes=8 * SWEEP.GIB,
                    max_fs_percent=70.0,
                    incremental_days=7.0,
                    max_cargo_home_bytes=16 * 1024,
                    now=now,
                )
            self.assertFalse(stats.within_limits)


if __name__ == "__main__":
    unittest.main()
