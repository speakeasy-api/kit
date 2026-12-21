#!/bin/sh
# Runs `cargo test --locked` across the whole workspace unless the caller
# selects a specific package or target (e.g. `--test cli` or `-p kit-tui`).
set -eu

workspace="--workspace"
for arg in "$@"; do
    case "$arg" in
        -p|--package|--package=*|--test|--test=*|--bin|--bin=*|--example|--example=*|--workspace)
            workspace=""
            break
            ;;
        --)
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
