#!/usr/bin/env bash
# Backup/restore against a local 3-node cluster (plan 01, step 6 cluster tests).
#
# Usage: tests/backup_cluster.sh <marekvs-server binary> [scenario...]
# Scenarios (default: all): ring, cluster, gcgrace
#
#   ring     node-mode restore of a backup younger than gc_grace, after the
#            source node had restarted twice (each restart jumps its ring
#            sequence by 1M): writes accepted by the restored node right after
#            it is Active must reach the other replicas through the ring,
#            i.e. well before an anti-entropy round could heal them. This is
#            the ring:hw regression test.
#   cluster  back up the nodes at DIFFERENT cuts (node 0 first, then writes,
#            then nodes 1 and 2), wipe every volume, restore all in cluster
#            mode: every key any backup holds is present on every node.
#   gcgrace  node-mode restore of a backup older than gc_grace: keys deleted
#            after the backup must not come back anywhere.
#
# Needs redis-cli and curl. Uses ports 1740x-1743x and a temp directory.
set -euo pipefail

BIN=${1:?usage: backup_cluster.sh <binary> [scenario...]}
shift
SCENARIOS=${*:-ring cluster gcgrace}
WORK=$(mktemp -d "${TMPDIR:-/tmp}/mkv-backup-cluster.XXXXXX")
DEST="$WORK/backups"
LOGS="$WORK/logs"
mkdir -p "$LOGS"
SCEN=init
N=3
SEEDS="127.0.0.1:17420,127.0.0.1:17421,127.0.0.1:17422"
declare -a PIDS=()
fail=0

cleanup() {
  for p in "${PIDS[@]:-}"; do [ -n "$p" ] && kill -9 "$p" 2>/dev/null || true; done
  if [ "$fail" = 0 ]; then rm -rf "$WORK"; else echo "logs kept in $WORK"; fi
}
trap cleanup EXIT

r() { redis-cli -p $((17400 + $1)) "${@:2}"; }

start() { # <node> [extra env...]
  local i=$1; shift
  mkdir -p "$WORK/n$i"
  env MAREKVS_NODE_ID="$i" MAREKVS_DATA_DIR="$WORK/n$i" \
    MAREKVS_RESP_ADDR="127.0.0.1:$((17400 + i))" \
    MAREKVS_MESH_ADDR="127.0.0.1:$((17410 + i))" \
    MAREKVS_GOSSIP_ADDR="127.0.0.1:$((17420 + i))" \
    MAREKVS_METRICS_ADDR="127.0.0.1:$((17430 + i))" \
    MAREKVS_ADVERTISE_IP=127.0.0.1 MAREKVS_SEEDS="$SEEDS" MAREKVS_REPLICAS_N=$N \
    MAREKVS_CLUSTER=bkt MAREKVS_BACKUP_URL="file://$DEST" \
    MAREKVS_GC_GRACE_SECS="${GC_GRACE:-3600}" \
    RUST_LOG=${RUST_LOG:-info,chitchat=warn} "$@" \
    "$BIN" >>"$LOGS/$SCEN-n$i.log" 2>&1 &
  PIDS[$i]=$!
}

stop() { # <node>  graceful
  local i=$1
  kill -TERM "${PIDS[$i]}" 2>/dev/null || true
  wait "${PIDS[$i]}" 2>/dev/null || true
  PIDS[$i]=""
}

ready() { # <node> [timeout_s]
  local i=$1 deadline=$((SECONDS + ${2:-120}))
  while [ $SECONDS -lt $deadline ]; do
    r "$i" ping 2>/dev/null | grep -q PONG && return 0
    sleep 0.3
  done
  echo "FAIL: node $i never became ready"; fail=1; return 1
}

backup() { # <node>  synchronous
  local i=$1 id
  id=$(r "$i" BACKUP)
  case "$id" in gen-*) ;; *) echo "FAIL: BACKUP on node $i: $id"; fail=1; return 1;; esac
  for _ in $(seq 1 200); do
    local st
    st=$(r "$i" BACKUP STATUS | sed -n '/^state$/{n;p;}')
    [ "$st" = idle ] && return 0
    [ "$st" = failed ] && { echo "FAIL: backup on node $i failed"; r "$i" BACKUP STATUS; fail=1; return 1; }
    sleep 0.1
  done
  echo "FAIL: backup on node $i did not finish"; fail=1; return 1
}

converge() { # <desc> <expected> <timeout_s> <cmd...>
  local desc=$1 expected=$2 timeout=$3; shift 3
  local deadline=$((SECONDS + timeout)) got=""
  while [ $SECONDS -lt $deadline ]; do
    got=$("$@" 2>/dev/null || true)
    [ "$got" = "$expected" ] && { echo "ok: $desc"; return 0; }
    sleep 0.2
  done
  echo "FAIL: $desc: wanted [$expected], last [$got]"; fail=1
}

wipe_all() {
  for i in $(seq 0 $((N - 1))); do [ -n "${PIDS[$i]:-}" ] && stop "$i"; done
  rm -rf "$WORK"/n* "$DEST"
}

# Every node Active and every partition fully replicated, as each node sees it.
settled() { # [timeout_s]
  local deadline=$((SECONDS + ${1:-120}))
  while [ $SECONDS -lt $deadline ]; do
    local ok=1
    for i in $(seq 0 $((N - 1))); do
      curl -s "127.0.0.1:$((17430 + i))/metrics" \
        | grep -q '^marekvs_cluster_underreplicated_partitions 0$' || ok=0
    done
    [ $ok = 1 ] && return 0
    sleep 0.5
  done
  echo "FAIL: cluster never settled"; fail=1; return 1
}

up_all() {
  for i in $(seq 0 $((N - 1))); do start "$i" "$@"; done
  for i in $(seq 0 $((N - 1))); do ready "$i"; done
  settled
}

scenario_ring() {
  echo "=== ring: node-mode restore, writes right after Active must replicate"
  wipe_all; up_all
  for k in $(seq 1 50); do r 1 SET "pre:$k" v >/dev/null; done
  backup 1
  # Two restarts of node 1 after the backup: its ring sequence jumps 2M
  # above the backup's ring:hw, and the peers' cursors follow.
  for round in 1 2; do
    stop 1; start 1; ready 1
    for k in $(seq 1 20); do r 1 SET "mid$round:$k" v >/dev/null; done
    converge "mid$round writes reach node 0" v 60 r 0 GET "mid$round:20"
  done
  stop 1; rm -rf "$WORK/n1"
  start 1 MAREKVS_RESTORE_FROM=latest; ready 1; settled
  grep -q "applied restore repairs" "$LOGS/$SCEN-n1.log" || { echo "FAIL: no repair logged"; fail=1; }
  converge "restored node serves backed-up keys" v 10 r 1 GET pre:50
  r 1 SET after:restore yes >/dev/null
  # The ring delivers in milliseconds; anti-entropy would take 5 s or more.
  converge "write on the restored node reaches node 0 via the ring" yes 3 r 0 GET after:restore
  converge "...and node 2" yes 3 r 2 GET after:restore
}

scenario_cluster() {
  echo "=== cluster: restore every node, cuts at different times"
  wipe_all; up_all
  for k in $(seq 1 100); do r 0 SET "early:$k" v >/dev/null; done
  converge "early keys everywhere" v 60 r 2 GET early:100
  backup 0
  for k in $(seq 1 100); do r 1 SET "late:$k" v >/dev/null; done
  converge "late keys on node 2" v 60 r 2 GET late:100
  converge "late keys on node 1" v 60 r 1 GET late:100
  backup 1; backup 2
  for k in $(seq 1 20); do r 0 SET "lost:$k" v >/dev/null; done  # after every cut
  for i in 0 1 2; do stop "$i"; done
  rm -rf "$WORK"/n0 "$WORK"/n1 "$WORK"/n2
  for i in 0 1 2; do start "$i" MAREKVS_RESTORE_FROM=latest MAREKVS_RESTORE_MODE=cluster; done
  for i in 0 1 2; do ready "$i"; done
  settled
  for i in 0 1 2; do
    if grep -q "pull-only rejoin" "$LOGS/$SCEN-n$i.log"; then
      echo "FAIL: node $i entered the gc_grace rejoin in cluster mode"; fail=1
    fi
  done
  for i in 0 1 2; do
    converge "node $i has the keys only nodes 1-2 backed up" v 60 r "$i" GET late:100
    converge "node $i has the early keys" v 60 r "$i" GET early:1
  done
  # early:* and late:*; lost:* came after every cut. Anti-entropy fills node
  # 0 (whose own backup predates late:*) key by key.
  for i in 0 1 2; do
    converge "node $i holds all 200 backed-up keys" 200 120 r "$i" DBSIZE
  done
}

scenario_gcgrace() {
  echo "=== gcgrace: node-mode restore of a backup older than gc_grace"
  wipe_all
  GC_GRACE=8 up_all
  for k in $(seq 1 50); do r 0 SET "g:$k" v >/dev/null; done
  converge "keys on node 1" v 60 r 1 GET g:50
  backup 1
  for k in $(seq 1 25); do r 0 DEL "g:$k" >/dev/null; done
  converge "delete reached node 1" "" 60 r 1 GET g:1
  stop 1; rm -rf "$WORK/n1"
  sleep 12   # past gc_grace: the tombstones may now be purged everywhere
  GC_GRACE=8 start 1 MAREKVS_RESTORE_FROM=latest
  ready 1 180
  grep -q "pull-only rejoin" "$LOGS/$SCEN-n1.log" && echo "ok: restored node took the pull-only rejoin" \
    || { echo "FAIL: no pull-only rejoin"; fail=1; }
  sleep 6
  for i in 0 1 2; do
    converge "deleted key stays deleted on node $i" "" 10 r "$i" GET g:1
    converge "surviving key present on node $i" v 10 r "$i" GET g:50
  done
}

for s in $SCENARIOS; do SCEN=$s; "scenario_$s"; done
wipe_all
[ "$fail" = 0 ] && echo "ALL OK" || { echo "FAILURES"; exit 1; }
