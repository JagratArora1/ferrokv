#!/usr/bin/env bash
# The full check: the same steps CI runs. Run from the repo root:
#   bash scripts/check.sh
# Set SKIP_AGES=1 to skip the crate-age gate when offline.
set -euo pipefail

cd "$(dirname "$0")/.."

# Puts cargo on PATH and, on the Windows GNU toolchain, sets up the dlltool
# stand-in (docs/DECISIONS.md D-010). Does nothing else on other hosts.
# shellcheck source=windows-gnu/env.sh
source scripts/windows-gnu/env.sh

if [ "${SKIP_AGES:-0}" != "1" ]; then
  echo "==> crate ages (>= 14 days)"
  # Prefer `python`: on Windows, `python3` may be the Microsoft Store stub.
  PY="$(command -v python || command -v python3)"
  "$PY" scripts/check_crate_ages.py --days 14
  "$PY" scripts/check_crate_ages.py --days 14 --lockfile fuzz/Cargo.lock
fi

echo "==> site matches docs/PLAN.md (scripts/check_site.py)"
"$(command -v python || command -v python3)" scripts/check_site.py

echo "==> cargo fmt --all --check"
cargo fmt --all --check
cargo fmt --manifest-path fuzz/Cargo.toml --check

echo "==> cargo clippy --workspace --all-targets --locked -- -D warnings"
cargo clippy --workspace --all-targets --locked -- -D warnings

echo "==> cargo test --workspace --locked"
cargo test --workspace --locked

echo "==> cargo build --workspace --locked"
cargo build --workspace --locked

echo "==> all checks passed"
