#!/bin/sh
# Runs `cargo test --locked --workspace` for bare invocations, positional test
# filters, or harness-only arguments after `--`. Any explicit Cargo option
# before `--` (such as `-pkit-core`, `--test cli`, `--lib`, `--manifest-path`,
# `--exclude`, or `--no-default-features`) is forwarded unchanged so Cargo
# applies its standard package, target, and feature selection rules.
set -eu

workspace="--workspace"
for arg in "$@"; do
    case "$arg" in
        --)
            break
            ;;
        -*)
            workspace=""
            break
            ;;
    esac
done

dir=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
if [ -n "$workspace" ]; then
    exec "$dir/isolated-home.sh" cargo test --locked --workspace "$@"
else
    exec "$dir/isolated-home.sh" cargo test --locked "$@"
fi
