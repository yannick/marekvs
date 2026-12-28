#!/usr/bin/env bash
# CLUSTER protocol smoke: slot mapping, topology replies, direct-master routing,
# MOVED redirects for cluster clients (redis-cli -c, go-redis ClusterClient).
# Usage: tests/cluster_protocol.sh [binary]
set -euo pipefail
cd "$(dirname "$0")/.."

BIN=${1:-target/debug/marekvs-server}
[ -x "$BIN" ] || cargo build -p marekvs-server
N=3
DIR=$(mktemp -d)
SEEDS=""
for i in $(seq 0 $((N - 1))); do SEEDS+="127.0.0.1:$((17946 + i)),"; done

pids=()
cleanup() {
  kill "${pids[@]}" 2>/dev/null || true
  wait "${pids[@]}" 2>/dev/null || true # free the ports for the next run
  rm -rf "$DIR"
}
trap cleanup EXIT

for i in $(seq 0 $((N - 1))); do
  MAREKVS_NODE_ID=$i \
    MAREKVS_DATA_DIR="$DIR/n$i" \
    MAREKVS_RESP_ADDR="127.0.0.1:$((16379 + i))" \
    MAREKVS_MESH_ADDR="127.0.0.1:$((17373 + i))" \
    MAREKVS_GOSSIP_ADDR="127.0.0.1:$((17946 + i))" \
    MAREKVS_METRICS_ADDR="127.0.0.1:$((19121 + i))" \
    MAREKVS_ADVERTISE_IP=127.0.0.1 \
    MAREKVS_SEEDS="${SEEDS%,}" \
    MAREKVS_REPLICAS_N=2 \
    MAREKVS_CLUSTER_REDIRECT_SETTLE_MS=1000 \
    RUST_LOG=warn "$BIN" &
  pids+=($!)
done

for i in $(seq 0 $((N - 1))); do
  for _ in $(seq 1 60); do
    redis-cli -p $((16379 + i)) PING 2>/dev/null | grep -q PONG && break
    sleep 0.5
  done
done
# All RESP ports up ≠ every node's VIEW has all members Active yet (gossip
# interval 500 ms), and full membership ≠ slot ownership assigned yet either
# — slot assignment lags membership convergence by a further beat. Poll for
# both full membership AND full slot coverage before asserting topology.
for _ in $(seq 1 60); do
  nodes_now=$(redis-cli -p 16379 CLUSTER NODES 2>/dev/null || true)
  n=$(echo "$nodes_now" | grep -c .)
  cov=$(echo "$nodes_now" | awk '{for(i=9;i<=NF;i++){split($i,a,"-"); s+=a[2]-a[1]+1}} END{print s+0}')
  [ "$n" = "$N" ] && [ "$cov" = "16384" ] && break
  sleep 0.2
done

fail() { echo "FAIL: $1" >&2; exit 1; }

# 1. Redis-identical slot mapping.
[ "$(redis-cli -p 16379 CLUSTER KEYSLOT foo)" = "12182" ] || fail "KEYSLOT foo"
[ "$(redis-cli -p 16379 CLUSTER KEYSLOT bar)" = "5061" ] || fail "KEYSLOT bar"

# 2. MYID shape and stability across nodes' views.
id0=$(redis-cli -p 16379 CLUSTER MYID)
[ "${#id0}" = "40" ] || fail "MYID length (${#id0})"

# 3. INFO says enabled/ok.
redis-cli -p 16379 CLUSTER INFO | grep -q "cluster_enabled:1" || fail "INFO enabled"
redis-cli -p 16379 CLUSTER INFO | grep -q "cluster_state:ok" || fail "INFO state"

# 4. Full slot coverage == 16384, computed from CLUSTER NODES trailing
# slot-range fields (robust — CLUSTER SLOTS wire shape varies by redis-cli
# version, and the all-digit 40-hex node ids poison numeric line grubbing).
covered=$(redis-cli -p 16379 CLUSTER NODES \
  | awk '{for(i=9;i<=NF;i++){split($i,a,"-"); s+=a[2]-a[1]+1}} END{print s+0}')
[ "$covered" = "16384" ] || fail "slot coverage ($covered != 16384)"

# 5. NODES lists all members.
[ "$(redis-cli -p 16379 CLUSTER NODES | wc -l | tr -d ' ')" = "$N" ] || fail "NODES count"

# 6. The slot map is real: for each key, query the master CLUSTER NODES
# reports for its slot DIRECTLY (no -c; a plain connection is never
# redirected) and expect a hit.
nodes=$(redis-cli -p 16379 CLUSTER NODES)
for k in alpha bravo charlie delta echo foxtrot golf hotel; do
  [ "$(redis-cli -p 16379 SET "k:$k" "v:$k")" = "OK" ] || fail "SET k:$k"
done
sleep 1 # replication settle
for k in alpha bravo charlie delta echo foxtrot golf hotel; do
  slot=$(redis-cli -p 16379 CLUSTER KEYSLOT "k:$k")
  mport=$(echo "$nodes" | awk -v s="$slot" '{
    for(i=9;i<=NF;i++){split($i,a,"-"); if (s>=a[1] && s<=a[2]) {
      split($2,hp,"@"); split(hp[1],ip,":"); print ip[2]; exit }}}')
  [ -n "$mport" ] || fail "no master for slot $slot"
  [ "$(redis-cli -p "$mport" GET "k:$k")" = "v:$k" ] || fail "GET k:$k on master :$mport"
done

# 7. MOVED, only for connections that asked for the slot map. Redirects wait
# for a quiet membership view (settle window, 1 s here): poll until one shows.
# With 3 nodes and RF2 exactly one node does not own a given key's pid.
# The master is re-read every round: H1 is the first *Active* owner, so it
# can still move while the last nodes finish joining.
k="k:alpha"
slot=$(redis-cli -p 16379 CLUSTER KEYSLOT "$k")
nonowner=""
for _ in $(seq 1 50); do
  mport=$(redis-cli -p 16379 CLUSTER NODES | awk -v s="$slot" '{
    for(i=9;i<=NF;i++){split($i,a,"-"); if (s>=a[1] && s<=a[2]) {
      split($2,hp,"@"); split(hp[1],ip,":"); print ip[2]; exit }}}')
  for i in $(seq 0 $((N - 1))); do
    p=$((16379 + i))
    if printf 'CLUSTER SLOTS\nGET %s\n' "$k" | redis-cli -p "$p" 2>&1 \
      | grep -q "MOVED $slot 127.0.0.1:$mport"; then
      nonowner=$p
    fi
  done
  [ -n "$nonowner" ] && break
  sleep 0.2
done
[ -n "$nonowner" ] || fail "no node sent MOVED $slot 127.0.0.1:$mport for $k"
[ "$nonowner" != "$mport" ] || fail "the master redirected its own key"
moved_from=0
for i in $(seq 0 $((N - 1))); do
  p=$((16379 + i))
  printf 'CLUSTER SLOTS\nGET %s\n' "$k" | redis-cli -p "$p" 2>&1 | grep -q MOVED \
    && moved_from=$((moved_from + 1))
done
[ "$moved_from" = "1" ] || fail "MOVED from $moved_from nodes, want exactly the non-owner"
# Fresh key in the same slot (hash tag), written now that every node is
# Active: a write acked while the cluster was still forming can reach its
# final master only through anti-entropy, which says nothing about MOVED.
k="{k:alpha}:moved"
# redis-cli -c sends the write to the non-owner, follows MOVED to the master.
got=$(printf 'CLUSTER SLOTS\nSET %s v:moved\n' "$k" | redis-cli -c -p "$nonowner" 2>&1 | tail -1)
[ "$got" = "OK" ] || fail "redis-cli -c SET (got: $got)"
[ "$(redis-cli -p "$mport" GET "$k")" = "v:moved" ] || fail "redirected SET not on the master"
got=$(printf 'CLUSTER SLOTS\nGET %s\n' "$k" | redis-cli -c -p "$nonowner" 2>&1 | tail -1)
[ "$got" = "v:moved" ] || fail "redis-cli -c did not follow MOVED (got: $got)"
sleep 1 # replication settle
# A plain connection to the non-owner is served (read-through), never MOVED.
got=$(redis-cli -p "$nonowner" GET "$k")
[ "$got" = "v:moved" ] || fail "plain GET on non-owner :$nonowner (got: $got)"
# MAREKVS_CLUSTER_REDIRECTS' live switch.
redis-cli -p "$nonowner" CONFIG SET cluster-redirects no >/dev/null
got=$(printf 'CLUSTER SLOTS\nGET %s\n' "$k" | redis-cli -p "$nonowner" 2>&1 | tail -1)
[ "$got" = "v:moved" ] || fail "redirect with cluster-redirects off (got: $got)"
redis-cli -p "$nonowner" CONFIG SET cluster-redirects yes >/dev/null

# 8. A real cluster client (go-redis) following redirects, if Go is around.
if command -v go >/dev/null; then
  resp=""; metrics=""
  for i in $(seq 0 $((N - 1))); do
    resp+="127.0.0.1:$((16379 + i)),"; metrics+="127.0.0.1:$((19121 + i)),"
  done
  (cd tests/cluster_redirect && go run . -resp "${resp%,}" -metrics "${metrics%,}") \
    || fail "go-redis cluster client"
else
  echo "skip: go not installed (go-redis ClusterClient check)"
fi

echo "cluster_protocol: OK"
