#!/usr/bin/env bash
set -euo pipefail
export CARGO_TARGET_DIR="${CARGO_TARGET_DIR:-$PWD/target}"
cargo build --workspace --release
mkdir -p dist
for n in arouter wrouter panel mockup; do
  [ -f "$CARGO_TARGET_DIR/release/$n" ] && cp "$CARGO_TARGET_DIR/release/$n" "dist/$n"
done
