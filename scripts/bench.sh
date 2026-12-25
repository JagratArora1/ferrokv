#!/usr/bin/env bash
# Runs the benchmark matrix against real nodes and saves the raw results.
#   bash scripts/bench.sh [output directory]    (default: bench-results/<date>)
# 1 node without fsync, 1 node with fsync, 3 nodes with fsync; SET and GET;
# pipeline 1 and 16; RUNS runs of SECS measured seconds each. Runs are
# sequential on purpose: anything in parallel would disturb the numbers.
# Close other programs first. Needs release builds, which it makes.
set -euo pipefail
cd "$(dirname "$0")/.."
source scripts/windows-gnu/env.sh

RUNS="${RUNS:-3}"
SECS="${SECS:-10}"
WARMUP="${WARMUP:-2}"
CONNECTIONS="${CONNECTIONS:-32}"
OUT="${1:-bench-results/$(date +%Y-%m-%d)}"
COMMIT="$(git rev-parse --short HEAD)"
if [ -n "$(git status --porcelain --untracked-files=no)" ]; then
  COMMIT="$COMMIT-dirty"
fi

cargo build --release --locked -p ferrokv-server -p ferrokv-loadgen
BIN="${CARGO_TARGET_DIR:-target}/release"
mkdir -p "$OUT"
DATA="$(mktemp -d)"
pids=()
stop() {
  if [ "${#pids[@]}" -gt 0 ]; then
    kill -INT "${pids[@]}" 2>/dev/null || true
    wait "${pids[@]}" 2>/dev/null || true
  fi
  pids=()
}
trap 'stop; rm -rf "$DATA"' EXIT

{
  echo "date: $(date -u +%Y-%m-%dT%H:%M:%SZ)"
  echo "commit: $COMMIT"
  echo "os: $(uname -srm)"
  if [ "$(uname -s)" = Darwin ]; then
    echo "cpu: $(sysctl -n machdep.cpu.brand_string), $(sysctl -n hw.ncpu) cores"
    echo "memory: $(($(sysctl -n hw.memsize) / 1073741824)) GiB"
  elif [ -r /proc/cpuinfo ]; then
    echo "cpu: $(sed -n 's/^model name[^:]*: //p' /proc/cpuinfo | head -1), $(nproc) cores"
  fi
  echo "rustc: $(rustc --version)"
  echo "load before: $(uptime)"
  echo "runs: $RUNS x ${SECS}s after ${WARMUP}s warm-up, $CONNECTIONS connections, 64-byte values, 10000 keys"
} | tee "$OUT/machine.txt"

start() { # start <nodes> [extra flags...]
  local nodes="$1" dir id other peers
  shift
  dir="$(mktemp -d "$DATA/run.XXXXXX")"
  ADDRS=""
  for id in $(seq "$nodes"); do
    peers=""
    for other in $(seq "$nodes"); do
      if [ "$other" != "$id" ]; then peers+="${peers:+,}$other=127.0.0.1:1810$other"; fi
    done
    local args=(--node-id "$id" --listen "127.0.0.1:1800$id" --cluster-id bench --data-dir "$dir/$id")
    if [ -n "$peers" ]; then args+=(--peer-listen "127.0.0.1:1810$id" --peers "$peers"); fi
    RUST_LOG=warn "$BIN/ferrokv-server" "${args[@]}" "$@" 2>>"$OUT/server.log" &
    pids+=("$!")
  done
  sleep 3 # elects a leader
  # Clients talk to the leader: forwarding is a different measurement.
  ADDRS="$(python3 - "$nodes" <<'PY'
import socket, sys, time
for _ in range(50):
    for i in range(1, int(sys.argv[1]) + 1):
        try:
            with socket.create_connection(("127.0.0.1", 18000 + i), 1) as s:
                s.sendall(b"RAFT.STATUS\r\n")
                if b"\r\nleader\r\n$4\r\nterm" in s.recv(4096):
                    print(f"127.0.0.1:{18000 + i}")
                    sys.exit()
        except OSError:
            pass
    time.sleep(0.2)
sys.exit("no leader")
PY
)"
}

measure() { # measure <name>
  local op ratio depth run
  for op in set get; do
    ratio=0
    if [ "$op" = get ]; then ratio=1; fi
    for depth in 1 16; do
      for run in $(seq "$RUNS"); do
        echo "==> $1 $op pipeline $depth run $run"
        "$BIN/ferrokv-loadgen" --addrs "$ADDRS" --connections "$CONNECTIONS" --pipeline "$depth" \
          --read-ratio "$ratio" --prefill --warmup-secs "$WARMUP" --duration-secs "$SECS" --seed "$run" \
          --git-commit "$COMMIT" --json "$OUT/$1-$op-p$depth-run$run.json" >/dev/null
      done
    done
  done
}

start 1 --unsafe-no-fsync; measure 1node-nofsync; stop
start 1; measure 1node-fsync; stop
start 3; measure 3node-fsync; stop

echo "load after: $(uptime)" | tee -a "$OUT/machine.txt"
if [ ! -s "$OUT/server.log" ]; then rm -f "$OUT/server.log"; fi
python3 scripts/bench_table.py "$OUT" | tee "$OUT/summary.md"
