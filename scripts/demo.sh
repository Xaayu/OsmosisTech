#!/usr/bin/env bash
# Throwaway demo cluster: coordinator + 3 workers, some jobs, one worker killed.
# Usage: scripts/demo.sh [path/to/symbion]     (default: target/release/symbion)
set -u
BIN="$(cd "$(dirname "${1:-target/release/symbion}")" && pwd)/$(basename "${1:-target/release/symbion}")"
[ -x "$BIN" ] || { echo "build first:  cargo build --release   (looked for $BIN)"; exit 1; }

ROOT="$(mktemp -d)"
export XDG_DATA_HOME="$ROOT/data"      # isolates this demo from your real Symbion files
export RUST_LOG=warn
PIDS=()
cleanup() { kill "${PIDS[@]}" 2>/dev/null; pkill -P $$ 2>/dev/null; rm -rf "$ROOT"; }
trap cleanup EXIT

say() { printf '\n\033[1m== %s\033[0m\n' "$*"; }

say "Starting the coordinator"
"$BIN" coordinator start --listen 127.0.0.1:7788 > "$ROOT/coord.log" 2>&1 & PIDS+=($!)
sleep 2
CODE="$(grep -o 'SYM1\.[A-Za-z0-9_.-]*' "$ROOT/coord.log" | head -1)"
[ -n "$CODE" ] || { echo "coordinator did not start:"; cat "$ROOT/coord.log"; exit 1; }
export SYMBION_COORDINATOR=127.0.0.1:7788

say "Three workers join with the join code"
for i in 1 2 3; do
  "$BIN" join 127.0.0.1:7788 --code "$CODE" --data-dir "$ROOT/w$i" > "$ROOT/w$i.log" 2>&1 &
  PIDS+=($!); WPID[$i]=$!; sleep 0.5
done
sleep 2
"$BIN" nodes

say "Nine quick jobs: Round Robin spreads them evenly"
for i in $(seq 1 9); do "$BIN" run --detach -- echo "job $i" > /dev/null; done
sleep 6
"$BIN" jobs

say "One job, output returned to you"
"$BIN" run -- echo "hello from a worker"

say "Ship a folder to a worker and get a result file back"
mkdir -p "$ROOT/proj" && echo 21 > "$ROOT/proj/data.txt"
"$BIN" run --files "$ROOT/proj" --out out.txt -- sh -c 'echo "doubled: $(( $(cat data.txt) * 2 ))" > out.txt'
JOB="$("$BIN" jobs | tail -1 | awk '{print $1}')"
"$BIN" fetch "$JOB" -o "$ROOT/got" && cat "$ROOT/got/out.txt"

say "Kill worker 3 while it runs a job (it will be marked DEAD, the job LOST)"
"$BIN" run --detach --timeout 120 -- sleep 40 > /dev/null
"$BIN" run --detach --timeout 120 -- sleep 40 > /dev/null
"$BIN" run --detach --timeout 120 -- sleep 40 > /dev/null
sleep 2
kill -9 "${WPID[3]}"
echo "(waiting ~18 s for failure detection...)"
sleep 18
"$BIN" nodes
"$BIN" jobs | tail -3

say "Done. Cleaning up."
pkill -x sleep 2>/dev/null
