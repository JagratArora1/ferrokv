#!/usr/bin/env bash
# Runs every fuzz target at the same time (docs/FUZZING.md).
#   bash scripts/fuzz.sh [seconds per target, default 60]
# Needs a C++ compiler and `cargo install --locked cargo-fuzz --version 0.13.2`.
set -euo pipefail
cd "$(dirname "$0")/../fuzz"
seconds="${1:-60}"

# The sanitizer flags are unstable; this unlocks them on the pinned toolchain,
# so that the fuzzed code is compiled by the compiler that is shipped.
export RUSTC_BOOTSTRAP=1
cargo fuzz build

pids=()
targets=(resp requests peer wal)
mkdir -p logs
for target in "${targets[@]}"; do
  mkdir -p "corpus/$target" "seeds/$target"
  options=(-max_total_time="$seconds" -max_len=2048 -timeout=10)
  if [ -f "$target.dict" ]; then options+=(-dict="$target.dict"); fi
  # New inputs go to the first directory; the committed seeds stay as they are.
  cargo fuzz run "$target" "corpus/$target" "seeds/$target" -- "${options[@]}" \
    >"logs/$target.log" 2>&1 &
  pids+=("$!")
done

failed=0
for i in "${!targets[@]}"; do
  if wait "${pids[$i]}"; then
    echo "ok      ${targets[$i]}: $(grep -E 'DONE' "logs/${targets[$i]}.log" | tail -1)"
  else
    echo "FAILED  ${targets[$i]}"
    tail -n 60 "logs/${targets[$i]}.log"
    failed=1
  fi
done
exit "$failed"
