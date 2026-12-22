"""Exercise the Cargo sticky-disk sweeper through its CLI and module helpers."""

from __future__ import annotations

import importlib.util
import os
from pathlib import Path
import stat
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

    def test_prunes_orphaned_large_binaries_keeping_newest_two_hashes(self):
        now = time.time()
        with tempfile.TemporaryDirectory() as tmp:
            target = Path(tmp) / "target"
            deps = target / "debug" / "deps"
            h_old = "0000000000000001"
            h_mid = "0000000000000002"
            h_new = "0000000000000003"
            size = SWEEP.MIN_ORPHAN_BIN_BYTES + 1024

            make_file(deps / f"kit_core-{h_old}", size, now - 300, executable=True)
            make_file(deps / f"kit_core-{h_old}.d", 64, now - 300)
            make_file(deps / f"kit_core-{h_mid}", size, now - 200, executable=True)
            make_file(deps / f"kit_core-{h_mid}.d", 64, now - 200)
            make_file(deps / f"kit_core-{h_new}", size, now - 100, executable=True)
            make_file(deps / f"kit_core-{h_new}.d", 64, now - 100)
            # Non-executable .rlib files with 3 hashes must NOT be touched by binary pruning.
            for idx, h in enumerate((h_old, h_mid, h_new)):
                make_file(deps / f"libfoo-{h}.rlib", size, now - (300 - idx * 100))

            res = self.run_cli(
                str(target),
                "--max-size-gb", "10",
                "--max-fs-percent", "99.9",
            )
            self.assertEqual(res.returncode, 0, res.stderr)
            self.assertFalse((deps / f"kit_core-{h_old}").exists())
            self.assertFalse((deps / f"kit_core-{h_old}.d").exists())
            self.assertTrue((deps / f"kit_core-{h_mid}").exists())
            self.assertTrue((deps / f"kit_core-{h_new}").exists())
            for h in (h_old, h_mid, h_new):
                self.assertTrue((deps / f"libfoo-{h}.rlib").exists())

    def test_enforces_hard_size_cap_by_dropping_incremental_then_oldest_hash_groups(self):
        now = time.time()
        with tempfile.TemporaryDirectory() as tmp:
            target = Path(tmp) / "target"
            # Incremental session (20 KiB)
            make_file(
                target / "debug" / "incremental" / "kit-1" / "s-1" / "data",
                20 * 1024,
                now - 5,
            )
            # Old hash group (60 KiB across deps + .fingerprint)
            old_h = "aaaaaaaaaaaaaaaa"
            make_file(target / "debug" / "deps" / f"libold-{old_h}.rlib", 50 * 1024, now - 500)
            old_fp = target / "debug" / ".fingerprint" / f"old-{old_h}"
            make_file(old_fp / "invoked.timestamp", 10 * 1024, now - 500)
            os.utime(old_fp, (now - 500, now - 500))
            # New hash group (40 KiB across deps + .fingerprint)
            new_h = "bbbbbbbbbbbbbbbb"
            make_file(target / "debug" / "deps" / f"libnew-{new_h}.rlib", 35 * 1024, now - 10)
            new_fp = target / "debug" / ".fingerprint" / f"new-{new_h}"
            make_file(new_fp / "invoked.timestamp", 5 * 1024, now - 10)
            os.utime(new_fp, (now - 10, now - 10))

            # Cap at 60 KiB so Stage 1 (drop incremental -> 100 KiB) is not enough
            # and Stage 2 evicts old_h (leaving new_h at 40 KiB <= 45 KiB goal).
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

            self.assertEqual(stats.stage_triggered, "stage2-evict-oldest-hashes")
            self.assertFalse((target / "debug" / "incremental").exists())
            self.assertFalse((target / "debug" / "deps" / f"libold-{old_h}.rlib").exists())
            self.assertFalse((target / "debug" / ".fingerprint" / f"old-{old_h}").exists())
            self.assertTrue((target / "debug" / "deps" / f"libnew-{new_h}.rlib").exists())
            self.assertTrue((target / "debug" / ".fingerprint" / f"new-{new_h}").exists())

    def test_pre_check_wipes_target_and_prunes_cargo_home_under_disk_pressure(self):
        now = time.time()
        with tempfile.TemporaryDirectory() as tmp:
            target = Path(tmp) / "target"
            cargo_home = Path(tmp) / "cargo"
            make_file(target / "CACHEDIR.TAG", 32, now)
            make_file(target / "debug" / "deps" / "liba-1111111111111111.rlib", 8192, now - 10)
            make_file(cargo_home / "registry" / "cache" / "index" / "old.crate", 4096, now - 100)
            make_file(cargo_home / "registry" / "cache" / "index" / "new.crate", 4096, now - 10)

            # Simulate persistent >= 85% disk pressure until cargo_home is pruned.
            with mock.patch.object(SWEEP, "fs_used_percent", return_value=85.0):
                stats = SWEEP.run_pre_check(
                    target_dir=target,
                    cargo_home=cargo_home,
                    max_size_bytes=8 * SWEEP.GIB,
                    pre_fs_percent=80.0,
                    max_cargo_home_bytes=2 * SWEEP.GIB,
                )

            self.assertEqual(stats.stage_triggered, "pre-stage3-prune-cargo-home")
            self.assertTrue((target / "CACHEDIR.TAG").exists())
            self.assertFalse((target / "debug").exists())
            self.assertFalse((cargo_home / "registry" / "cache" / "index" / "old.crate").exists())

    def test_cargo_home_is_pruned_oldest_first_when_over_cap(self):
        now = time.time()
        with tempfile.TemporaryDirectory() as tmp:
            target = Path(tmp) / "target"
            target.mkdir()
            cargo_home = Path(tmp) / "cargo"
            old_crate = make_file(
                cargo_home / "registry" / "cache" / "idx" / "old-1.0.crate", 40 * 1024, now - 500
            )
            new_crate = make_file(
                cargo_home / "registry" / "cache" / "idx" / "new-1.0.crate", 20 * 1024, now - 10
            )

            with mock.patch.object(SWEEP, "fs_used_percent", return_value=20.0):
                SWEEP.run_post_sweep(
                    target_dir=target,
                    cargo_home=cargo_home,
                    max_size_bytes=8 * SWEEP.GIB,
                    max_fs_percent=70.0,
                    incremental_days=7.0,
                    max_cargo_home_bytes=35 * 1024,
                    now=now,
                )

            self.assertFalse(old_crate.exists())
            self.assertTrue(new_crate.exists())


if __name__ == "__main__":
    unittest.main()
