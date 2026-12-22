#!/usr/bin/env python3
"""Parse the pinned Rust toolchain specification from mise.toml for CI setup.

Supports both string (`rust = "1.99.0"`) and table forms (`version`, `profile`,
`components`, `targets`), with `components` and `targets` accepted as either
comma-separated strings or TOML string arrays. Fails explicitly on unknown keys
or unsupported types instead of silently dropping configuration.
"""

from __future__ import annotations

import argparse
from pathlib import Path
import shlex
import sys
import tomllib

ALLOWED_KEYS = frozenset({"version", "profile", "components", "targets"})


def normalize_list_option(name: str, value: object) -> list[str]:
    if value is None:
        return []
    if isinstance(value, str):
        return [item.strip() for item in value.split(",") if item.strip()]
    if isinstance(value, list):
        items: list[str] = []
        for entry in value:
            if not isinstance(entry, str):
                raise ValueError(f"tools.rust.{name} entries must be strings")
            stripped = entry.strip()
            if stripped:
                items.append(stripped)
        return items
    raise ValueError(f"tools.rust.{name} must be a string or list of strings")


def parse_mise_rust(path: Path) -> dict[str, object]:
    with path.open("rb") as handle:
        data = tomllib.load(handle)

    tools = data.get("tools")
    if not isinstance(tools, dict) or "rust" not in tools:
        raise ValueError(f"{path} is missing [tools].rust")

    rust = tools["rust"]
    if isinstance(rust, str):
        version = rust.strip()
        profile = "minimal"
        components: list[str] = []
        targets: list[str] = []
    elif isinstance(rust, dict):
        unknown = sorted(set(rust) - ALLOWED_KEYS)
        if unknown:
            raise ValueError(
                f"unsupported tools.rust option(s) in {path}: {', '.join(unknown)}"
            )
        raw_version = rust.get("version")
        if not isinstance(raw_version, str) or not raw_version.strip():
            raise ValueError(f"tools.rust.version in {path} must be a non-empty string")
        version = raw_version.strip()

        raw_profile = rust.get("profile", "minimal")
        if not isinstance(raw_profile, str) or not raw_profile.strip():
            raise ValueError(f"tools.rust.profile in {path} must be a non-empty string")
        profile = raw_profile.strip()

        components = normalize_list_option("components", rust.get("components"))
        targets = normalize_list_option("targets", rust.get("targets"))
    else:
        raise ValueError(f"tools.rust in {path} must be a string or table")

    if not version:
        raise ValueError(f"tools.rust.version in {path} must not be empty")

    required_bins = ["cargo", "rustc"]
    comp_set = set(components)
    if profile != "minimal" or "rustfmt" in comp_set:
        required_bins.append("rustfmt")
    if profile != "minimal" or "clippy" in comp_set:
        required_bins.append("cargo-clippy")

    spec = "|".join(
        [
            version,
            profile,
            ",".join(sorted(comp_set)),
            ",".join(sorted(set(targets))),
        ]
    )
    return {
        "version": version,
        "profile": profile,
        "components": components,
        "targets": targets,
        "required_bins": required_bins,
        "spec": spec,
    }


def format_shell_exports(parsed: dict[str, object]) -> str:
    lines = [
        f"RUST_VERSION={shlex.quote(str(parsed['version']))}",
        f"RUST_PROFILE={shlex.quote(str(parsed['profile']))}",
        f"RUST_COMPONENTS={shlex.quote(','.join(parsed['components']))}",
        f"RUST_TARGETS={shlex.quote(','.join(parsed['targets']))}",
        f"RUST_REQUIRED_BINS={shlex.quote(','.join(parsed['required_bins']))}",
        f"RUST_SPEC={shlex.quote(str(parsed['spec']))}",
    ]
    return "\n".join(lines) + "\n"


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Read [tools].rust from mise.toml.")
    parser.add_argument("mise_toml", type=Path, nargs="?", default=Path("mise.toml"))
    args = parser.parse_args(sys.argv[1:] if argv is None else argv)
    try:
        parsed = parse_mise_rust(args.mise_toml)
    except (OSError, tomllib.TOMLDecodeError, ValueError) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1
    sys.stdout.write(format_shell_exports(parsed))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
