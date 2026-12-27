#!/bin/sh
# Install the latest Kit release binary.
#
#   curl -fsSL https://raw.githubusercontent.com/speakeasy-api/kit/main/install.sh | sh
#
# Environment:
#   KIT_VERSION      release to install, e.g. v0.1.108 (default: latest)
#   KIT_INSTALL_DIR  destination directory (default: ~/.local/bin)
#   GITHUB_TOKEN     optional, raises the GitHub API rate limit
set -eu

REPO="speakeasy-api/kit"
INSTALL_DIR="${KIT_INSTALL_DIR:-$HOME/.local/bin}"
VERSION="${KIT_VERSION:-latest}"

log() { printf '%s\n' "$*" >&2; }
die() { log "install.sh: $*"; exit 1; }
need() { command -v "$1" >/dev/null 2>&1 || die "missing required command: $1"; }

need curl
need tar

os=$(uname -s)
arch=$(uname -m)
case "$os/$arch" in
  Darwin/arm64) target="aarch64-apple-darwin" ;;
  Linux/x86_64) target="x86_64-unknown-linux-gnu" ;;
  Linux/aarch64|Linux/arm64) target="aarch64-unknown-linux-gnu" ;;
  Darwin/x86_64) die "no prebuilt Intel macOS binary yet; use 'cargo install --git https://github.com/$REPO' or Rosetta is not supported" ;;
  *) die "unsupported platform: $os/$arch" ;;
esac

tmp=$(mktemp -d 2>/dev/null || mktemp -d -t kit-install)
stage=""
trap 'rm -rf "$tmp"; [ -z "$stage" ] || rm -rf "$stage"' EXIT

fetch_latest_release() {
  api="https://api.github.com/repos/$REPO/releases/latest"
  # The composite action supplies a best-effort token for this public API.
  token=${GITHUB_TOKEN:-${KIT_INSTALL_TOKEN:-}}
  if [ -n "$token" ]; then
    status=$(curl -sSL -o "$tmp/release.json" -w '%{http_code}' \
      -H "Authorization: Bearer $token" "$api") || {
      # A curl config with --fail returns 22 even when -w reports the HTTP status.
      rc=$?
      [ "$rc" = 22 ] || return "$rc"
    }
    case "$status" in
      200) return 0 ;;
      401) log "GitHub rejected GITHUB_TOKEN; retrying anonymously" ;;
      403|429)
        [ -z "${GITHUB_TOKEN:-}" ] || die "could not resolve the latest release tag (HTTP $status)"
        log "GitHub declined the action token (HTTP $status); retrying anonymously"
        ;;
      *) die "could not resolve the latest release tag (HTTP $status)" ;;
    esac
  fi
  curl -fsSL -o "$tmp/release.json" "$api"
}

if [ "$VERSION" = "latest" ]; then
  fetch_latest_release
  VERSION=$(sed -n 's/.*"tag_name": *"\([^"]*\)".*/\1/p' "$tmp/release.json" | head -n 1)
  [ -n "$VERSION" ] || die "could not resolve the latest release tag"
fi
case "$VERSION" in v*) ;; *) VERSION="v$VERSION" ;; esac

asset="kit-$VERSION-$target.tar.gz"
base="https://github.com/$REPO/releases/download/$VERSION"

log "Downloading $asset"
curl -fsSL -o "$tmp/$asset" "$base/$asset"
curl -fsSL -o "$tmp/SHA256SUMS" "$base/SHA256SUMS"

expected=$(grep " $asset\$" "$tmp/SHA256SUMS" | cut -d ' ' -f 1)
[ -n "$expected" ] || die "$asset is not listed in SHA256SUMS"
if command -v sha256sum >/dev/null 2>&1; then
  actual=$(sha256sum "$tmp/$asset" | cut -d ' ' -f 1)
else
  actual=$(shasum -a 256 "$tmp/$asset" | cut -d ' ' -f 1)
fi
[ "$actual" = "$expected" ] || die "checksum mismatch for $asset"

tar -xzf "$tmp/$asset" -C "$tmp"
mkdir -p "$INSTALL_DIR"
# Stage on the destination filesystem, then rename over the running binary.
# Writing the executable in place fails with ETXTBSY on Linux.
[ ! -d "$INSTALL_DIR/kit" ] || die "destination is a directory: $INSTALL_DIR/kit"
stage=$(mktemp -d "$INSTALL_DIR/.kit-install.XXXXXX")
install -m 0755 "$tmp/kit" "$stage/kit"
mv -f "$stage/kit" "$INSTALL_DIR/kit"

log "Installed kit $VERSION to $INSTALL_DIR/kit"
case ":$PATH:" in
  *":$INSTALL_DIR:"*) ;;
  *) log "Add $INSTALL_DIR to your PATH, for example: export PATH=\"$INSTALL_DIR:\$PATH\"" ;;
esac
log "Next: kit init && kit auth login openai"
