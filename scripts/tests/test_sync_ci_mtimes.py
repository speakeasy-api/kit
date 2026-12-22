"""Exercise content-addressed CI mtime save/restore behavior."""

from __future__ import annotations

import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

SCRIPT = Path(__file__).resolve().parents[1] / "sync-ci-mtimes.py"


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

            # Anchor initial mtimes far in the past.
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

            # Simulate fresh git checkout touching all mtimes to a newer timestamp,
            # while modifying src/lib.rs and leaving docs/user/guide.md unchanged.
            checkout_ns = last_build_ns + 500_000_000
            src.write_text("pub fn a() { /* edited */ }\n", encoding="utf-8")
            for p in (doc, src, root / "docs" / "user", root / "docs", root / "src"):
                os.utime(p, ns=(checkout_ns, checkout_ns))

            res = self.run_cli("restore", str(state_file), "--repo-root", str(root))
            self.assertEqual(res.returncode, 0, res.stderr)

            # Unchanged doc file and its parent dirs get exact saved old_ns back.
            self.assertEqual(doc.stat().st_mtime_ns, old_ns)
            self.assertEqual((root / "docs" / "user").stat().st_mtime_ns, old_ns)
            self.assertEqual((root / "docs").stat().st_mtime_ns, old_ns)
            # Modified source file and its parent dir are strictly newer than last_build_ns.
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

            # Delete doc_b so docs/user tree hash changes even though doc_a is unchanged.
            git(root, "rm", "docs/user/b.md")
            self.assertEqual(
                self.run_cli("restore", str(state_file), "--repo-root", str(root)).returncode, 0
            )

            self.assertEqual(doc_a.stat().st_mtime_ns, old_ns)
            self.assertGreater((root / "docs" / "user").stat().st_mtime_ns, last_build_ns)
            self.assertGreater((root / "docs").stat().st_mtime_ns, last_build_ns)

    def test_missing_or_corrupt_state_file_is_non_fatal(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp) / "repo"
            root.mkdir()
            self.init_repo(root)
            (root / "a.txt").write_text("hi\n", encoding="utf-8")
            git(root, "add", ".")
            git(root, "commit", "-m", "init")

            missing = Path(tmp) / "does-not-exist.json"
            self.assertEqual(
                self.run_cli("restore", str(missing), "--repo-root", str(root)).returncode, 0
            )

            corrupt = Path(tmp) / "corrupt.json"
            corrupt.write_text("{not json", encoding="utf-8")
            self.assertEqual(
                self.run_cli("restore", str(corrupt), "--repo-root", str(root)).returncode, 0
            )


if __name__ == "__main__":
    unittest.main()
