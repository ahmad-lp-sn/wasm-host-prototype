#!/usr/bin/env bash
# Builds the guest modules and verifies the artifacts exist and are non-empty.
set -euo pipefail
cd "$(dirname "$0")/.."

cargo build --release --target wasm32-unknown-unknown \
  -p guest_ping -p guest_pong -p guest_hang -p guest_signal

out="${CARGO_TARGET_DIR:-target}/wasm32-unknown-unknown/release"
for m in guest_ping guest_pong guest_hang guest_signal; do
  f="$out/$m.wasm"
  if [[ ! -s "$f" ]]; then
    echo "missing or empty artifact: $f" >&2
    exit 1
  fi
  echo "built $f ($(wc -c <"$f") bytes)"
done
