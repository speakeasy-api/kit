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

    def test_prunes_unit_binaries_per_package_and_preserves_active_outputs(self):
        now = time.time()
        with tempfile.TemporaryDirectory() as tmp:
            target = Path(tmp) / "target"
            profile = target / "debug"
            build = profile / "build"
            size = SWEEP.MIN_ORPHAN_BIN_BYTES
            binaries = []
            for i in range(4):
                h = f"{i:016x}"
                out = build / "kit-core" / h / "out"
                make_file(out.parent / "fingerprint/test-lib-kit-core", 8, now)
                binary = make_file(out / f"kit_core-{h}", size, now - 100 + i, True)
                make_file(binary.with_suffix(".d"), 64, now)
                binaries.append(binary)
            os.link(binaries[0], profile / "kit-core")
            other = make_file(
                build / "other" / "aaaaaaaaaaaaaaaa" / "out" / "kit_core-aaaaaaaaaaaaaaaa",
                size, now - 500, True,
            )
            sidecar = make_file(binaries[2].parent / "libkit_core.rlib", 64, now)
            result = self.run_cli(
                str(target), "--max-fs-percent", "100", "--protect-path", str(binaries[1])
            )
            self.assertEqual(result.returncode, 0, result.stderr)
            for i, binary in enumerate(binaries):
                self.assertEqual(binary.exists(), i < 2)
                self.assertEqual(binary.with_suffix(".d").exists(), i < 2)
            self.assertTrue(other.exists())
            self.assertTrue(sidecar.exists())

    def test_unit_pruning_distinguishes_target_kinds_and_executable_suffix(self):
        now = time.time()
        with tempfile.TemporaryDirectory() as tmp:
            target = Path(tmp) / "target"
            package = target / "debug/build/kit"
            binaries = []
            for i, kind in enumerate(("example", "bin", "example", "bin", "bin")):
                unit = package / f"{i:016x}"
                make_file(unit / "fingerprint" / f"{kind}-demo", 8, now)
                binaries.append(make_file(unit / "out/demo.exe", SWEEP.MIB, now + i, True))
                make_file(unit / "out/demo.d", 8, now)
            SWEEP.prune_orphaned_binaries(target, SWEEP.SweepStats())
            for i, binary in enumerate(binaries):
                self.assertEqual(binary.exists(), i != 1)
                self.assertEqual(binary.with_suffix(".d").exists(), i != 1)

    def test_emergency_cleanup_keeps_explicit_nested_outputs_and_active_unit(self):
        now = time.time()
        with tempfile.TemporaryDirectory() as tmp:
            target = Path(tmp) / "target"
            profile = target / "debug"
            package = profile / "build/kit"
            binary = make_file(package / "aaaaaaaaaaaaaaaa/out/kit", 512, now, True)
            os.link(binary, profile / "kit")
            outputs = [
                make_file(package / "bbbbbbbbbbbbbbbb/run/out/data", 512, now),
                make_file(package / "cccccccccccccccc/artifact/bin/tool", 512, now, True),
            ]
            sibling = target.parent / "scripts"
            sibling.mkdir()
            generated = make_file(target / "doc/generated-aaaaaaaaaaaaaaaa.js", 256, now)
            aliases = [sibling / ".." / path.relative_to(target.parent) for path in [*outputs, generated]]
            docs = make_file(target / "doc/large.html", 8192, now)
            with mock.patch.object(SWEEP, "fs_used_percent", return_value=20.0):
                stats = SWEEP.run_post_sweep(target, None, 4096, 70.0, 7.0, 0, aliases, now)
            self.assertTrue(stats.within_limits)
            self.assertFalse(docs.exists())
            self.assertTrue(generated.exists())
            self.assertTrue(binary.samefile(profile / "kit"))
            self.assertTrue(all(path.exists() for path in outputs))

    def test_pressure_evicts_one_unit_and_preserves_active_hard_link(self):
        now = time.time()
        with tempfile.TemporaryDirectory() as tmp:
            target = Path(tmp) / "target"
            profile = target / "triple" / "debug"
            package = profile / "build" / "kit-core"
            active = package / "aaaaaaaaaaaaaaaa"
            recent = package / "bbbbbbbbbbbbbbbb"
            stale = package / "cccccccccccccccc"
            binary = make_file(active / "out" / "kit_core", 1024, now - 500, True)
            os.link(binary, profile / "kit-core")
            make_file(active / "fingerprint" / "bin-kit-core", 10, now - 500)
            make_file(recent / "out" / "libkit_core.rlib", 1024, now - 10)
            make_file(stale / "out" / "libkit_core.rlib", 4096, now - 100)
            make_file(stale / "fingerprint" / "lib-kit-core", 10, now - 100)
            with mock.patch.object(SWEEP, "fs_used_percent", return_value=20.0):
                stats = SWEEP.run_post_sweep(target, None, 4096, 70.0, 7.0, 0, now=now)
                self.assertTrue(stats.within_limits)
                self.assertEqual(stats.stage_triggered, "stage2-evict-oldest-hashes")
                self.assertFalse(stale.exists())
                self.assertTrue(recent.exists())
                self.assertTrue(binary.exists())
                # An impossible limit must not wipe the active unit.
                stats = SWEEP.run_post_sweep(target, None, 512, 70.0, 7.0, 0, now=now)
                self.assertFalse(stats.within_limits)
                self.assertTrue(binary.samefile(profile / "kit-core"))
                self.assertTrue((active / "fingerprint" / "bin-kit-core").exists())

    def test_does_not_prune_through_package_unit_or_output_symlinks(self):
        now = time.time()
        with tempfile.TemporaryDirectory() as tmp:
            target = Path(tmp) / "target"
            build = target / "debug" / "build"
            outside = Path(tmp) / "outside"
            victims = []
            for i, level in enumerate(("package", "unit", "out")):
                package = build / level
                unit = package / "0000000000000000"
                link = (package, unit, unit / "out")[i]
                link.parent.mkdir(parents=True)
                dest = outside / level
                link.symlink_to(dest, target_is_directory=True)
                victim = dest / (unit / "out").relative_to(link) / "kit"
                victims.append(make_file(victim, SWEEP.MIB, now - 500, True))
                make_file(unit / "fingerprint/bin-kit", 8, now)
                # If traversal follows the link, the victim is the oldest of three.
                base = dest if link == package else package
                for k in (1, 2):
                    make_file(base / f"{k:016x}" / "out" / "kit", SWEEP.MIB, now, True)
                    make_file(base / f"{k:016x}" / "fingerprint/bin-kit", 8, now)
            stats = SWEEP.SweepStats()
            SWEEP.prune_orphaned_binaries(target, stats)
            SWEEP.evict_oldest_artifact_groups(target, 0, 100, stats)
            self.assertTrue(all(victim.exists() for victim in victims))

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
