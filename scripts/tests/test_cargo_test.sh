#!/bin/sh
set -eu

root=$(CDPATH= cd -- "$(dirname -- "$0")/../.." && pwd)
temporary=$(mktemp -d "${TMPDIR:-/tmp}/kit-cargo-test.XXXXXX")
trap 'rm -rf "$temporary"' EXIT

mkdir -p "$temporary/scripts"
cp "$root/scripts/cargo-test.sh" "$temporary/scripts/cargo-test.sh"
cat <<'EOF' > "$temporary/scripts/isolated-home.sh"
#!/bin/sh
for arg in "$@"; do
    printf '%s\n' "$arg"
done
EOF
chmod +x "$temporary/scripts/cargo-test.sh" "$temporary/scripts/isolated-home.sh"

assert_args() {
    expected=$1
    shift
    actual=$("$temporary/scripts/cargo-test.sh" "$@")
    if [ "$actual" != "$expected" ]; then
        printf 'unexpected args for [%s]:\nexpected:\n%s\nactual:\n%s\n' "$*" "$expected" "$actual" >&2
        exit 1
    fi
}

# Implicit workspace mode: bare, positional filter, and harness-only args after --
assert_args "$(printf '%s\n' cargo test --locked --workspace)"
assert_args "$(printf '%s\n' cargo test --locked --workspace some_case)" some_case
assert_args "$(printf '%s\n' cargo test --locked --workspace -- --nocapture)" -- --nocapture
assert_args "$(printf '%s\n' cargo test --locked --workspace some_case -- --nocapture)" some_case -- --nocapture

# Explicit Cargo options before -- must be forwarded unchanged without --workspace
assert_args "$(printf '%s\n' cargo test --locked -pkit-core)" -pkit-core
assert_args "$(printf '%s\n' cargo test --locked -p kit-core)" -p kit-core
assert_args "$(printf '%s\n' cargo test --locked -qpkit-core)" -qpkit-core
assert_args "$(printf '%s\n' cargo test --locked --package=kit-tui)" --package=kit-tui
assert_args "$(printf '%s\n' cargo test --locked --manifest-path crates/kit-core/Cargo.toml)" --manifest-path crates/kit-core/Cargo.toml
assert_args "$(printf '%s\n' cargo test --locked --no-default-features)" --no-default-features
assert_args "$(printf '%s\n' cargo test --locked --exclude kit-tui)" --exclude kit-tui
assert_args "$(printf '%s\n' cargo test --locked --all)" --all
assert_args "$(printf '%s\n' cargo test --locked --workspace --exclude kit-tui)" --workspace --exclude kit-tui
assert_args "$(printf '%s\n' cargo test --locked --test cli)" --test cli
assert_args "$(printf '%s\n' cargo test --locked --lib some_case)" --lib some_case

printf 'cargo-test wrapper tests passed\n'
