#!/usr/bin/env bash
# Runs the host binary, captures its output and asserts the expected invariants.
set -uo pipefail
cd "$(dirname "$0")/.."

LOG="${1:-host-e2e.log}"

# Compile first so the watchdog only covers the run itself.
cargo build --release -p host || exit 1

cargo run --release -p host >"$LOG" 2>&1 &
pid=$!
# Fail instead of hanging if the host deadlocks.
( sleep 120; kill "$pid" 2>/dev/null ) &
watchdog=$!
wait "$pid"
status=$?
kill "$watchdog" 2>/dev/null
wait "$watchdog" 2>/dev/null

fail() { echo "verify-e2e-output: $*" >&2; echo "--- $LOG ---" >&2; cat "$LOG" >&2; exit 1; }

[[ $status -eq 0 ]] || fail "host exited with status $status"

for marker in \
  "[RESULT] ping-pong completed" \
  "[RESULT] killed runaway module hang" \
  "[RESULT] host healthy" \
  "[RESULT] clean shutdown" \
  "[ROUTER] ping -> pong" \
  "[ROUTER] pong -> ping" \
  "[SUPERVISOR] killed module hang"; do
  grep -qF -- "$marker" "$LOG" || fail "missing expected line: $marker"
done

if grep -Eiq "panicked|deadlock" "$LOG"; then
  fail "found panic/deadlock in output"
fi

echo "verify-e2e-output: OK"
