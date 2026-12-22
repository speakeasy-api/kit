"""Exercise the mise.toml Rust toolchain configuration parser."""

from __future__ import annotations

import importlib.util
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

SCRIPT = Path(__file__).resolve().parents[1] / "parse-mise-rust.py"
SPEC = importlib.util.spec_from_file_location("parse_mise_rust", SCRIPT)
assert SPEC is not None and SPEC.loader is not None
PARSER = importlib.util.module_from_spec(SPEC)
sys.modules["parse_mise_rust"] = PARSER
SPEC.loader.exec_module(PARSER)


class ParseMiseRustTests(unittest.TestCase):
    def write_toml(self, directory: Path, content: str) -> Path:
        path = directory / "mise.toml"
        path.write_text(content, encoding="utf-8")
        return path

    def test_parses_comma_separated_components(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = self.write_toml(
                Path(tmp),
                '[tools]\nrust = { version = "1.99.0", profile = "minimal", components = "rustfmt,clippy" }\n',
            )
            parsed = PARSER.parse_mise_rust(path)
            self.assertEqual(parsed["version"], "1.99.0")
            self.assertEqual(parsed["profile"], "minimal")
            self.assertEqual(parsed["components"], ["rustfmt", "clippy"])
            self.assertEqual(parsed["targets"], [])
            self.assertEqual(
                parsed["required_bins"], ["cargo", "rustc", "rustfmt", "cargo-clippy"]
            )

    def test_parses_array_components_and_targets(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = self.write_toml(
                Path(tmp),
                '[tools]\nrust = { version = "1.99.0", profile = "minimal", components = ["rustfmt", "clippy"], targets = ["wasm32-unknown-unknown"] }\n',
            )
            parsed = PARSER.parse_mise_rust(path)
            self.assertEqual(parsed["components"], ["rustfmt", "clippy"])
            self.assertEqual(parsed["targets"], ["wasm32-unknown-unknown"])
            self.assertIn("wasm32-unknown-unknown", parsed["spec"])

    def test_minimal_profile_without_extra_components_only_requires_cargo_and_rustc(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = self.write_toml(
                Path(tmp),
                '[tools]\nrust = { version = "1.99.0", profile = "minimal" }\n',
            )
            parsed = PARSER.parse_mise_rust(path)
            self.assertEqual(parsed["required_bins"], ["cargo", "rustc"])

    def test_rejects_unknown_options_explicitly(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = self.write_toml(
                Path(tmp),
                '[tools]\nrust = { version = "1.99.0", extra_flag = true }\n',
            )
            res = subprocess.run(
                [sys.executable, str(SCRIPT), str(path)],
                capture_output=True,
                text=True,
            )
            self.assertNotEqual(res.returncode, 0)
            self.assertIn("unsupported tools.rust option", res.stderr)


if __name__ == "__main__":
    unittest.main()
