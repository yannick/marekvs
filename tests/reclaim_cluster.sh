#!/usr/bin/env bash
# Disk reclaim after a scale-out (plan 04), against a local cluster.
#
# Usage: tests/reclaim_cluster.sh <marekvs-server binary>
#
#   1. Two nodes, MAREKVS_REPLICAS_N=2 (each owns everything), loaded with
#      ~KEYS x 400 B values.
#   2. A third node joins. Nodes 0 and 1 each give up about a third of the
#      partitions; the cold purge (lowered to 5 s and one clean proof) drops
#      them, and the reclaim worker (MAREKVS_RECLAIM_MODE=compact) gives the
#      bytes back. Asserted: purges happened, reclaim cycles ran and
#      compacted, marekvs_db_total_bytes on nodes 0 and 1 fell by at least
#      MIN_DROP_PCT, no reclaim failures, and every key still reads back
#      from every node.
#   3. SIGTERM while a forced full sweep is compacting: the node exits
#      within the close budget and restarts with every key.
#   4. kill -9 while compacting: the node restarts (WAL replay, orphan
#      compaction output removed) with every key.
#   Between 2 and 3: concurrent HINCRBY on all three nodes converges to the
#   exact sum everywhere (counter-valued fields enabled on every node).
#
# Needs redis-cli and curl. Uses ports 1750x-1753x and a temp directory.
set -euo pipefail

BIN=${1:?usage: reclaim_cluster.sh <binary>}
KEYS=${KEYS:-120000}
MIN_DROP_PCT=${MIN_DROP_PCT:-20}
WORK=$(mktemp -d "${TMPDIR:-/tmp}/mkv-reclaim-cluster.XXXXXX")
LOGS="$WORK/logs"
mkdir -p "$LOGS"
SEEDS="127.0.0.1:17520,127.0.0.1:17521"
declare -a PIDS=()
fail=0

cleanup() {
  for p in "${PIDS[@]:-}"; do [ -n "$p" ] && kill -9 "$p" 2>/dev/null || true; done
  if [ "$fail" = 0 ]; then rm -rf "$WORK"; else echo "logs kept in $WORK"; fi
}
trap cleanup EXIT

r() { redis-cli -p $((17500 + $1)) "${@:2}"; }
metric() { # <node> <name>
  curl -s "127.0.0.1:$((17530 + $1))/metrics" | awk -v m="$2" '$1 == m { printf "%d\n", $2 }'
}

start() { # <node> [extra env...]
  local i=$1; shift
  mkdir -p "$WORK/n$i"
  env MAREKVS_NODE_ID="$i" MAREKVS_DATA_DIR="$WORK/n$i" \
    MAREKVS_RESP_ADDR="127.0.0.1:$((17500 + i))" \
    MAREKVS_MESH_ADDR="127.0.0.1:$((17510 + i))" \
    MAREKVS_GOSSIP_ADDR="127.0.0.1:$((17520 + i))" \
    MAREKVS_METRICS_ADDR="127.0.0.1:$((17530 + i))" \
    MAREKVS_ADVERTISE_IP=127.0.0.1 MAREKVS_SEEDS="$SEEDS" MAREKVS_REPLICAS_N=2 \
    MAREKVS_CLUSTER=reclaim MAREKVS_COLD_PURGE_SECS=5 MAREKVS_COLD_PURGE_CLEAN_ROUNDS=1 \
    MAREKVS_RECLAIM_MODE=compact MAREKVS_RECLAIM_CHUNK_BYTES=$((8 << 20)) \
    MAREKVS_CLOSE_TIMEOUT_SECS=20 \
    RUST_LOG=${RUST_LOG:-info,chitchat=warn} "$@" \
    "$BIN" >>"$LOGS/n$i.log" 2>&1 &
  PIDS[$i]=$!
}

ready() { # <node> [timeout_s]
  local i=$1 deadline=$((SECONDS + ${2:-120}))
  while [ $SECONDS -lt $deadline ]; do
    r "$i" ping 2>/dev/null | grep -q PONG && return 0
    sleep 0.3
  done
  echo "FAIL: node $i never became ready"; fail=1; return 1
}

settled() { # <nodes...>
  local deadline=$((SECONDS + 300))
  while [ $SECONDS -lt $deadline ]; do
    local ok=1
    for i in "$@"; do
      [ "$(metric "$i" marekvs_cluster_underreplicated_partitions)" = 0 ] || ok=0
    done
    [ $ok = 1 ] && return 0
    sleep 1
  done
  echo "FAIL: cluster never settled"; fail=1; return 1
}

load() {
  # Distinct, incompressible values, so on-disk bytes track what was written.
  head -c $((KEYS * 300)) /dev/urandom | base64 | tr -d '\n' | fold -w 400 | head -n "$KEYS" \
    | awk '{ printf "SET k%d %s\r\n", NR - 1, $0 }' | redis-cli -p 17500 --pipe >/dev/null
}

check_keys() { # <node> <desc>
  local missing
  missing=$(for ((k = 0; k < KEYS; k += 97)); do printf 'EXISTS k%d\r\n' "$k"; done \
    | redis-cli -p $((17500 + $1)) | grep -vc '^1$' || true)
  if [ "$missing" = 0 ]; then echo "ok: $2: sampled keys all present on node $1"
  else echo "FAIL: $2: $missing sampled keys missing on node $1"; fail=1; fi
}

reclaim_field() { # <node> <field>
  r "$1" DEBUG RECLAIM STATUS | sed -n "/^$2\$/{n;p;}"
}

wait_compacting() { # <node>
  local deadline=$((SECONDS + 60))
  while [ $SECONDS -lt $deadline ]; do
    [ "$(reclaim_field "$1" state)" = compacting ] && return 0
    sleep 0.05
  done
  echo "FAIL: node $1 never reached state compacting"; fail=1; return 1
}

echo "== scale-out reclaim"
start 0; start 1; ready 0; ready 1; settled 0 1
load
# Let replication drain: node 1 must hold every key before the baseline.
deadline=$((SECONDS + 180))
while [ "$(r 1 DBSIZE)" != "$KEYS" ] && [ $SECONDS -lt $deadline ]; do sleep 1; done
echo "node 1 DBSIZE $(r 1 DBSIZE) of $KEYS"
for i in 0 1; do r "$i" DEBUG RECLAIM ALL >/dev/null; done # settle the LSM shape
sleep 5
declare -a BEFORE
for i in 0 1; do BEFORE[$i]=$(metric "$i" marekvs_db_total_bytes); echo "node $i data before: ${BEFORE[$i]} bytes"; done
start 2; ready 2 600; settled 0 1 2

# Cold purge ticks every 60 s; give it several ticks for proofs and purges.
deadline=$((SECONDS + ${PURGE_WAIT:-420}))
while [ $SECONDS -lt $deadline ]; do
  done_nodes=0
  for i in 0 1; do
    now=$(metric "$i" marekvs_db_total_bytes)
    drop=$(( (BEFORE[i] - now) * 100 / (BEFORE[i] > 0 ? BEFORE[i] : 1) ))
    [ "$drop" -ge "$MIN_DROP_PCT" ] && done_nodes=$((done_nodes + 1))
  done
  [ $done_nodes = 2 ] && break
  sleep 5
done
for i in 0 1; do
  now=$(metric "$i" marekvs_db_total_bytes)
  purged=$(metric "$i" marekvs_cold_purged_partitions_total)
  cycles=$(metric "$i" marekvs_reclaim_cycles_total)
  chunks=$(metric "$i" marekvs_reclaim_chunks_total)
  failures=$(metric "$i" marekvs_reclaim_failures_total)
  echo "node $i cold: stale_proofs=$(metric "$i" marekvs_cold_purge_stale_proofs_total) empty_skips=$(metric "$i" marekvs_cold_purge_empty_skips_total) owned=$(metric "$i" marekvs_cluster_owned_partitions)"
  drop=$(( (BEFORE[i] - now) * 100 / (BEFORE[i] > 0 ? BEFORE[i] : 1) ))
  echo "node $i: data ${BEFORE[$i]} -> $now (-$drop%), purged=$purged cycles=$cycles chunks=$chunks failures=$failures elapsed=${SECONDS}s"
  [ "$purged" -gt 0 ] || { echo "FAIL: node $i purged nothing"; fail=1; }
  [ "$chunks" -gt 0 ] || { echo "FAIL: node $i compacted nothing"; fail=1; }
  [ "$failures" = 0 ] || { echo "FAIL: node $i reclaim failures"; fail=1; }
  [ "$drop" -ge "$MIN_DROP_PCT" ] || { echo "FAIL: node $i freed only $drop%"; fail=1; }
done
for i in 0 1 2; do check_keys "$i" "after scale-out"; done

echo "== HINCRBY across nodes (counter-valued fields need every peer's features)"
# Before the mesh acceptor answered Hello, only the highest-id node knew all
# its peers' features, so the others kept LWW HINCRBY and concurrent
# increments on different nodes could lose updates.
for i in 0 1 2; do
  grep -q 'HINCRBY PN semantics) toggled.*enabled.*true' "$LOGS/n$i.log" \
    || { echo "FAIL: node $i never enabled counter-valued fields"; fail=1; }
done
jobs_=()
for i in 0 1 2; do
  (for _ in $(seq 1 200); do printf 'HINCRBY ctr:h f 1\r\n'; done | redis-cli -p $((17500 + i)) --pipe >/dev/null) &
  jobs_+=($!)
done
wait "${jobs_[@]}" # not a bare wait: the servers are children of this shell too
for i in 0 1 2; do
  deadline=$((SECONDS + 60)); got=""
  while [ $SECONDS -lt $deadline ]; do
    got=$(r "$i" HGET ctr:h f)
    [ "$got" = 600 ] && break
    sleep 0.5
  done
  if [ "$got" = 600 ]; then echo "ok: node $i HGET ctr:h f = 600"
  else echo "FAIL: node $i HGET ctr:h f = $got, wanted 600"; fail=1; fi
done

echo "== SIGTERM while compacting"
r 0 DEBUG RECLAIM ALL FORCE >/dev/null
wait_compacting 0
t0=$SECONDS
kill -TERM "${PIDS[0]}"
wait "${PIDS[0]}" 2>/dev/null || true
took=$((SECONDS - t0))
echo "node 0 exited ${took}s after SIGTERM"
[ "$took" -le 60 ] || { echo "FAIL: exit took ${took}s"; fail=1; }
grep -E "storage closed|exceeded its budget|storage close failed" "$LOGS/n0.log" | tail -1
start 0; ready 0
check_keys 0 "restart after SIGTERM"

echo "== kill -9 while compacting"
r 1 DEBUG RECLAIM ALL FORCE >/dev/null
wait_compacting 1
kill -9 "${PIDS[1]}"; wait "${PIDS[1]}" 2>/dev/null || true
start 1; ready 1
check_keys 1 "restart after kill -9"
[ "$(metric 1 marekvs_reclaim_failures_total)" = 0 ] || { echo "FAIL: reclaim failures after restart"; fail=1; }

[ "$fail" = 0 ] && echo "PASS" || echo "FAILED"
exit "$fail"
