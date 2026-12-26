#!/usr/bin/env bash
# Runs a local 3-node cluster until Ctrl+C.
#   bash scripts/cluster.sh [extra ferrokv-server flags, e.g. --redirect
#     or --peer-secret-file FILE]
# Clients: 127.0.0.1:7001-7003. Peers: 127.0.0.1:7101-7103.
# Data and logs live in data/cluster/<id>; delete data/cluster to start over.
# FERROKV_CLUSTER_DIR overrides that directory.
set -euo pipefail
cd "$(dirname "$0")/.."
case "$(uname -s)" in
  MINGW* | MSYS*) source scripts/windows-gnu/env.sh ;;
esac

dir="${FERROKV_CLUSTER_DIR:-data/cluster}"
cargo build --release --locked -p ferrokv-server
bin="${CARGO_TARGET_DIR:-target}/release/ferrokv-server"

pids=()
stop() {
  trap - EXIT INT TERM
  # The nodes may have received Ctrl+C from the terminal already.
  kill -INT "${pids[@]}" 2>/dev/null || true
  wait
}
trap stop EXIT
trap 'exit 0' INT TERM

for id in 1 2 3; do
  peers=""
  for other in 1 2 3; do
    if [ "$other" != "$id" ]; then
      peers+="${peers:+,}$other=127.0.0.1:710$other"
    fi
  done
  mkdir -p "$dir/$id"
  "$bin" --node-id "$id" --listen "127.0.0.1:700$id" --peer-listen "127.0.0.1:710$id" \
    --peers "$peers" --cluster-id local --data-dir "$dir/$id/store" "$@" \
    >>"$dir/$id/node.log" 2>&1 &
  pids+=("$!")
  echo "node $id: pid $!, clients 127.0.0.1:700$id, log $dir/$id/node.log"
done
echo "Try: redis-cli -p 7001 set k v; redis-cli -p 7002 get k. Ctrl+C stops the cluster."
wait
