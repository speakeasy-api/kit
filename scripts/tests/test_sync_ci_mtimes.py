"""Exercise content-addressed CI mtime save/restore behavior."""

from __future__ import annotations

import importlib.util
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

SCRIPT = Path(__file__).resolve().parents[1] / "sync-ci-mtimes.py"
SPEC = importlib.util.spec_from_file_location("sync_ci_mtimes", SCRIPT)
assert SPEC is not None and SPEC.loader is not None
MTIMES = importlib.util.module_from_spec(SPEC)
sys.modules["sync_ci_mtimes"] = MTIMES
SPEC.loader.exec_module(MTIMES)


def git(repo: Path, *args: str) -> None:
    subprocess.run(["git", *args], cwd=repo, check=True, capture_output=True)


class SyncCiMtimesTests(unittest.TestCase):
    def run_cli(self, *args: str) -> subprocess.CompletedProcess[str]:
        return subprocess.run(
            [sys.executable, str(SCRIPT), *args],
            capture_output=True,
            text=True,
        )

    def init_repo(self, root: Path) -> None:
        git(root, "init")
        git(root, "config", "user.email", "ci@example.com")
        git(root, "config", "user.name", "CI")

    def test_restores_unchanged_file_and_dir_mtimes_and_bumps_changed_ones(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp) / "repo"
            root.mkdir()
            state_file = Path(tmp) / "cache" / "src-mtimes.json"
            self.init_repo(root)

            (root / "docs" / "user").mkdir(parents=True)
            (root / "src").mkdir()
            doc = root / "docs" / "user" / "guide.md"
            src = root / "src" / "lib.rs"
            doc.write_text("# Guide\n", encoding="utf-8")
            src.write_text("pub fn a() {}\n", encoding="utf-8")
            git(root, "add", ".")
            git(root, "commit", "-m", "init")

            old_ns = 1_700_000_000_000_000_000
            os.utime(doc, ns=(old_ns, old_ns))
            os.utime(src, ns=(old_ns, old_ns))
            os.utime(root / "docs" / "user", ns=(old_ns, old_ns))
            os.utime(root / "docs", ns=(old_ns, old_ns))
            os.utime(root / "src", ns=(old_ns, old_ns))

            res = self.run_cli("save", str(state_file), "--repo-root", str(root))
            self.assertEqual(res.returncode, 0, res.stderr)
            saved = json.loads(state_file.read_text(encoding="utf-8"))
            last_build_ns = saved["last_build_ns"]

            checkout_ns = last_build_ns + 500_000_000
            src.write_text("pub fn a() { /* edited */ }\n", encoding="utf-8")
            for p in (doc, src, root / "docs" / "user", root / "docs", root / "src"):
                os.utime(p, ns=(checkout_ns, checkout_ns))

            res = self.run_cli("restore", str(state_file), "--repo-root", str(root))
            self.assertEqual(res.returncode, 0, res.stderr)

            self.assertEqual(doc.stat().st_mtime_ns, old_ns)
            self.assertEqual((root / "docs" / "user").stat().st_mtime_ns, old_ns)
            self.assertEqual((root / "docs").stat().st_mtime_ns, old_ns)
            self.assertGreater(src.stat().st_mtime_ns, last_build_ns)
            self.assertGreater((root / "src").stat().st_mtime_ns, last_build_ns)

    def test_adding_or_deleting_tracked_file_bumps_parent_dir_mtime(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp) / "repo"
            root.mkdir()
            state_file = Path(tmp) / "src-mtimes.json"
            self.init_repo(root)

            (root / "docs" / "user").mkdir(parents=True)
            doc_a = root / "docs" / "user" / "a.md"
            doc_b = root / "docs" / "user" / "b.md"
            doc_a.write_text("a\n", encoding="utf-8")
            doc_b.write_text("b\n", encoding="utf-8")
            git(root, "add", ".")
            git(root, "commit", "-m", "init")

            old_ns = 1_700_000_000_000_000_000
            for p in (doc_a, doc_b, root / "docs" / "user", root / "docs"):
                os.utime(p, ns=(old_ns, old_ns))

            self.assertEqual(
                self.run_cli("save", str(state_file), "--repo-root", str(root)).returncode, 0
            )
            last_build_ns = json.loads(state_file.read_text(encoding="utf-8"))["last_build_ns"]

            git(root, "rm", "docs/user/b.md")
            self.assertEqual(
                self.run_cli("restore", str(state_file), "--repo-root", str(root)).returncode, 0
            )

            self.assertEqual(doc_a.stat().st_mtime_ns, old_ns)
            self.assertGreater((root / "docs" / "user").stat().st_mtime_ns, last_build_ns)
            self.assertGreater((root / "docs").stat().st_mtime_ns, last_build_ns)

    def test_watermark_stays_above_retained_fingerprints_across_clock_skew(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp) / "repo"
            target = Path(tmp) / "target"
            root.mkdir()
            state_file = Path(tmp) / "src-mtimes.json"
            self.init_repo(root)

            src = root / "lib.rs"
            src.write_text("pub fn v1() {}\n", encoding="utf-8")
            git(root, "add", ".")
            git(root, "commit", "-m", "init")

            t100 = 1_800_000_100_000_000_000
            t95 = 1_800_000_095_000_000_000
            t96 = 1_800_000_096_000_000_000

            fp = target / "debug" / ".fingerprint" / "kit-1234" / "invoked.timestamp"
            fp.parent.mkdir(parents=True)
            fp.write_text("", encoding="utf-8")
            os.utime(fp, ns=(t100, t100))
            os.utime(src, ns=(t100 - 5_000_000_000, t100 - 5_000_000_000))

            # Initial save at t=100, followed by warm save on skewed runner at t=95.
            MTIMES.save_mtimes(state_file, root, target_dir=target, now_ns=t100)
            MTIMES.save_mtimes(state_file, root, target_dir=target, now_ns=t95)
            saved = json.loads(state_file.read_text(encoding="utf-8"))
            self.assertGreaterEqual(saved["last_build_ns"], t100)

            # Next run at skewed clock t=96 with changed source must stamp source > t100
            # AND invalidate the stale target whose fingerprints are ahead of runner clock.
            src.write_text("pub fn v2() {}\n", encoding="utf-8")
            MTIMES.restore_mtimes(state_file, root, target_dir=target, now_ns=t96)
            self.assertGreater(src.stat().st_mtime_ns, t100)
            self.assertFalse(fp.exists())

    def test_mixed_cargo_layouts_and_target_triples_respect_newest_fingerprint(self):
        with tempfile.TemporaryDirectory() as tmp:
            target = Path(tmp) / "target"
            profile = target / "x86_64-pc-windows-msvc" / "debug"
            paths = [
                profile / ".fingerprint" / "kit-1234",
                target / "release/build/kit/1234567890abcdef/fingerprint",
                profile / "build/kit/abcde12345678901/fingerprint",
            ]
            for i, path in enumerate(paths):
                path.mkdir(parents=True)
                stamp = path / "invoked.timestamp"
                stamp.touch()
                future = 2_000_000_000_000_000_000 + i * 1_000_000_000
                os.utime(stamp, ns=(future, future))
                self.assertEqual(MTIMES.max_fingerprint_mtime_ns(target), future)

    def test_unit_fingerprint_scan_does_not_follow_directory_symlinks(self):
        with tempfile.TemporaryDirectory() as tmp:
            target = Path(tmp) / "target"
            build = target / "debug/build"
            build.mkdir(parents=True)
            outside = Path(tmp) / "outside"
            (outside / "1234567890abcdef/fingerprint").mkdir(parents=True)
            (build / "kit").symlink_to(outside, target_is_directory=True)
            self.assertEqual(MTIMES.max_fingerprint_mtime_ns(target), 0)

    def test_missing_or_corrupt_state_invalidates_non_empty_target(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp) / "repo"
            target = Path(tmp) / "target"
            root.mkdir()
            self.init_repo(root)
            (root / "a.txt").write_text("hi\n", encoding="utf-8")
            git(root, "add", ".")
            git(root, "commit", "-m", "init")

            artifact = target / "debug" / "deps" / "libkit.rlib"
            artifact.parent.mkdir(parents=True)
            artifact.write_bytes(b"rlib")
            (target / "CACHEDIR.TAG").write_text("Signature", encoding="utf-8")

            missing = Path(tmp) / "does-not-exist.json"
            self.assertEqual(
                self.run_cli(
                    "restore", str(missing), "--repo-root", str(root), "--target-dir", str(target)
                ).returncode,
                0,
            )
            self.assertFalse(artifact.exists())
            self.assertTrue((target / "CACHEDIR.TAG").exists())

            artifact.parent.mkdir(parents=True)
            artifact.write_bytes(b"rlib")
            corrupt = Path(tmp) / "corrupt.json"
            corrupt.write_text("{not json", encoding="utf-8")
            self.assertEqual(
                self.run_cli(
                    "restore", str(corrupt), "--repo-root", str(root), "--target-dir", str(target)
                ).returncode,
                0,
            )
            self.assertFalse(artifact.exists())

            artifact.parent.mkdir(parents=True)
            artifact.write_bytes(b"rlib")
            bad_utf8 = Path(tmp) / "bad-utf8.json"
            bad_utf8.write_bytes(b"\xff")
            self.assertEqual(
                self.run_cli(
                    "restore", str(bad_utf8), "--repo-root", str(root), "--target-dir", str(target)
                ).returncode,
                0,
            )
            self.assertFalse(artifact.exists())

    def test_tracked_symlink_addition_and_retargeting_invalidates_target(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp) / "repo"
            target = Path(tmp) / "target"
            root.mkdir()
            state_file = Path(tmp) / "src-mtimes.json"
            self.init_repo(root)

            (root / "docs" / "user").mkdir(parents=True)
            (root / "docs" / "user" / "a.md").write_text("a\n", encoding="utf-8")
            (root / "docs" / "user" / "b.md").write_text("b\n", encoding="utf-8")
            git(root, "add", ".")
            git(root, "commit", "-m", "init")

            artifact = target / "debug" / "deps" / "libkit.rlib"
            artifact.parent.mkdir(parents=True)
            artifact.write_bytes(b"rlib")
            MTIMES.save_mtimes(state_file, root, target_dir=target)

            # Add a dangling tracked symlink under docs/user; restore must invalidate target.
            link = root / "docs" / "user" / "dangling.md"
            os.symlink("does-not-exist.md", link)
            git(root, "add", "docs/user/dangling.md")
            MTIMES.restore_mtimes(state_file, root, target_dir=target)
            self.assertFalse(artifact.exists())

            # Save with symlink present, then retarget it -> must invalidate target again.
            artifact.parent.mkdir(parents=True)
            artifact.write_bytes(b"rlib")
            MTIMES.save_mtimes(state_file, root, target_dir=target)
            link.unlink()
            os.symlink("a.md", link)
            git(root, "add", "docs/user/dangling.md")
            MTIMES.restore_mtimes(state_file, root, target_dir=target)
            self.assertFalse(artifact.exists())


if __name__ == "__main__":
    unittest.main()
