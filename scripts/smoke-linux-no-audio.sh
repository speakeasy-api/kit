#!/usr/bin/env bash
# usage: smoke-linux-no-audio.sh PATH/kit
# Requires a native Linux GNU binary, readelf, and a working Docker daemon.
set -euo pipefail
root=$(CDPATH= cd -- "$(dirname "$0")/.." && pwd)
"$root/scripts/check-linux-audio-linkage.sh" "$@"
binary=$(CDPATH= cd -- "$(dirname "$1")" && pwd)/$(basename "$1")
# ubuntu:24.04 already ships libstdc++6 and has no audio libraries or devices;
# never invoke voice or consume model quota.
docker run --rm --network none -v "$binary:/kit:ro" ubuntu:24.04 \
  sh -ec 'if ldconfig -p | grep -E "lib(asound|pulse).*\.so"; then exit 1; fi; /kit --version'
