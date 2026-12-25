#!/usr/bin/env bash
# Builds the simulator for the site's /sim page into site/sim/pkg/ (generated,
# gitignored) and checks that it replays seeds exactly like the native build.
#   bash scripts/build_sim_site.sh          build and test
#   bash scripts/build_sim_site.sh --serve  then preview on localhost:8000
# CI runs the same script before a deploy. Needs Node for the test.
set -euo pipefail

cd "$(dirname "$0")/.."

# Puts cargo on PATH; Windows GNU build fix (docs/DECISIONS.md D-010).
# shellcheck source=windows-gnu/env.sh
source scripts/windows-gnu/env.sh

PY="$(command -v python || command -v python3)"
OUT=site/sim/pkg

# The CLI must match the library exactly, so the lockfile decides both.
VERSION="$(cargo metadata --locked --format-version 1 --filter-platform wasm32-unknown-unknown |
  "$PY" -c 'import json, sys
print(next(p["version"] for p in json.load(sys.stdin)["packages"] if p["name"] == "wasm-bindgen"))')"

# Use an installed CLI of that version, else install one under target/.
BINDGEN="$(command -v wasm-bindgen || true)"
if [ -z "$BINDGEN" ] || [ "$("$BINDGEN" --version)" != "wasm-bindgen $VERSION" ]; then
  BINDGEN="$PWD/target/tools/bin/wasm-bindgen"
  if [ "$("$BINDGEN" --version 2>/dev/null || true)" != "wasm-bindgen $VERSION" ]; then
    echo "==> installing wasm-bindgen-cli $VERSION into target/tools"
    cargo install --locked --root "$PWD/target/tools" wasm-bindgen-cli --version "$VERSION"
  fi
fi

echo "==> building ferrokv-sim-wasm for wasm32-unknown-unknown"
rustup target add wasm32-unknown-unknown
cargo build --locked -p ferrokv-sim-wasm --lib --target wasm32-unknown-unknown --profile wasm-release

echo "==> wasm-bindgen $VERSION -> $OUT"
rm -rf "$OUT"
"$BINDGEN" --target web --no-typescript --remove-name-section --remove-producers-section \
  --out-dir "$OUT" target/wasm32-unknown-unknown/wasm-release/ferrokv_sim_wasm.wasm

echo "==> same seed, same trace hash: WebAssembly under Node against native"
cargo build --locked -p ferrokv-sim-wasm --example replay
node scripts/check_sim_trace.mjs

echo "==> sizes"
"$PY" - "$OUT" <<'PYTHON'
import gzip, pathlib, sys
for f in sorted(pathlib.Path(sys.argv[1]).iterdir()):
    data = f.read_bytes()
    print(f"{f}: {len(data)} bytes, {len(gzip.compress(data, mtime=0))} gzipped")
PYTHON

if [ "${1:-}" = "--serve" ]; then
  exec "$PY" scripts/serve_site.py
fi
