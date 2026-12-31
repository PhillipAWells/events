#!/bin/sh
# Project checks, run by scripts/check.sh after check.rust.sh (which covers all features).
# Stops at the first failure.
set -eu

cd "$(dirname "$0")/.."

# The core must build and pass without the `time` feature, and without tokio.
cargo clippy --locked -p pawells-events --all-targets --no-default-features -- -D warnings
cargo test --locked -p pawells-events --no-default-features
tree=$(cargo tree --locked -p pawells-events -e normal --no-default-features --prefix none)
if printf '%s\n' "$tree" | grep -q '^tokio '; then
  printf 'FAIL: pawells-events depends on tokio without the time feature\n' >&2
  exit 1
fi

RUSTDOCFLAGS="-D warnings" cargo doc --locked -p pawells-events --all-features --no-deps
