#!/usr/bin/env bash
# Whole-cluster backup/restore against a local 3-node cluster (plan 01).
#
# Usage: tests/backup_cluster.sh <marekvs-server binary> [scenario...]
# Scenarios (default: all): ring, cluster, replace, stale, nodemode
#
#   ring      node 0 is backed up, then restarts twice (each restart moves its
#             ring sequence 1M up, and the peers' cursors for it follow), then
#             nodes 1 and 2 are backed up. After a cluster restore, the peers'
#             restored cursors for node 0 sit above node 0's restored ring:hw.
#             Writes on node 0 right after the restore must still reach them
#             through the ring, well before anti-entropy could. This is the
#             ring:hw regression test: it fails without the repair.
#   cluster   back up the nodes at DIFFERENT cuts (node 0 first, then writes,
#             then nodes 1 and 2), wipe every volume, restore all: every key
#             any backup holds is present on every node, and no node takes
#             the gc_grace pull-only rejoin.
#   replace   after a cluster restore, a node whose volume is lost again
#             while the restore configuration is still set starts empty and
#             bootstraps from its peers (one restore per node per
#             MAREKVS_RESTORE_ID) instead of restoring as an authority.
#   stale     with gc_grace 8 s: a key deleted between node 0's cut and the
#             others' cuts, restored more than gc_grace/2 later. Without the
#             override every node refuses; with
#             MAREKVS_RESTORE_ALLOW_EXPIRED_TOMBSTONES the deleted key comes
#             back (the restored tombstones have expired), which is exactly
#             the failure the refusal prevents.
#   nodemode  MAREKVS_RESTORE_MODE=node restores one node into the live
#             cluster as seed mode from its own backup (plan 02; the full
#             seed scenarios are in tests/seed_cluster.sh).
#
# Needs redis-cli and curl. Uses ports 1740x-1743x and a temp directory.
set -euo pipefail

BIN=${1:?usage: backup_cluster.sh <binary> [scenario...]}
shift
SCENARIOS=${*:-ring cluster replace stale nodemode}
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

RESTORE_ENV=(MAREKVS_RESTORE_FROM=latest MAREKVS_RESTORE_MODE=cluster MAREKVS_RESTORE_ID=dr1)

restore_all() { # [extra env...]
  for i in 0 1 2; do stop "$i"; done
  rm -rf "$WORK"/n0 "$WORK"/n1 "$WORK"/n2
  for i in 0 1 2; do start "$i" "${RESTORE_ENV[@]}" "$@"; done
  for i in 0 1 2; do ready "$i"; done
  settled
  for i in 0 1 2; do
    grep -q "applied restore repairs" "$LOGS/$SCEN-n$i.log" || { echo "FAIL: node $i logged no repair"; fail=1; }
    if grep -q "pull-only rejoin" "$LOGS/$SCEN-n$i.log"; then
      echo "FAIL: node $i entered the gc_grace rejoin after a cluster restore"; fail=1
    fi
  done
}

scenario_ring() {
  echo "=== ring: after a cluster restore, a node whose backup is older than its peers' replicates at once"
  wipe_all; up_all
  for k in $(seq 1 50); do r 0 SET "pre:$k" v >/dev/null; done
  converge "pre keys on node 1" v 60 r 1 GET pre:50
  backup 0
  for round in 1 2; do
    stop 0; start 0; ready 0 300; settled 300
    for k in $(seq 1 20); do r 0 SET "mid$round:$k" v >/dev/null; done
    converge "mid$round writes reach node 1" v 60 r 1 GET "mid$round:20"
    converge "mid$round writes reach node 2" v 60 r 2 GET "mid$round:20"
  done
  backup 1; backup 2
  restore_all
  converge "node 0 serves its backed-up keys" v 10 r 0 GET pre:50
  r 0 SET after:restore yes >/dev/null
  # The ring delivers in milliseconds; anti-entropy would take 5 s or more.
  converge "write on node 0 reaches node 1 via the ring" yes 3 r 1 GET after:restore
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
  restore_all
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

scenario_replace() {
  echo "=== replace: a volume lost after the recovery is not restored again"
  wipe_all; up_all
  for k in $(seq 1 50); do r 0 SET "r:$k" v >/dev/null; done
  converge "keys on node 2" v 60 r 2 GET r:50
  for i in 0 1 2; do backup "$i"; done
  restore_all
  r 0 SET after:recovery yes >/dev/null
  converge "post-recovery write on node 1" yes 30 r 1 GET after:recovery
  stop 1; rm -rf "$WORK/n1"
  start 1 "${RESTORE_ENV[@]}"; ready 1 300; settled 300
  grep -q "already ran restore dr1" "$LOGS/$SCEN-n1.log" \
    && echo "ok: the replaced node did not restore again" \
    || { echo "FAIL: the replaced node restored again"; fail=1; }
  converge "replaced node bootstrapped the post-recovery write" yes 60 r 1 GET after:recovery
  converge "...and the restored keys" v 60 r 1 GET r:1
}

scenario_stale() {
  echo "=== stale: a restore past gc_grace/2 is refused; overridden, deletes come back"
  local GC_GRACE=8
  wipe_all; up_all
  r 0 SET doomed v >/dev/null
  converge "doomed on node 1" v 60 r 1 GET doomed
  converge "doomed on node 2" v 60 r 2 GET doomed
  backup 0                       # node 0's cut holds the live key
  r 1 DEL doomed >/dev/null
  converge "delete on node 0" "" 60 r 0 GET doomed
  converge "delete on node 2" "" 60 r 2 GET doomed
  backup 1; backup 2             # their cuts hold the tombstone
  sleep 10                       # the tombstones' TTL (gc_grace) passes
  for i in 0 1 2; do stop "$i"; done
  rm -rf "$WORK"/n0 "$WORK"/n1 "$WORK"/n2
  for i in 0 1 2; do start "$i" "${RESTORE_ENV[@]}"; done
  for i in 0 1 2; do
    local code=0
    wait "${PIDS[$i]}" || code=$?
    PIDS[$i]=""
    if [ "$code" != 0 ] && grep -q "MAREKVS_RESTORE_ALLOW_EXPIRED_TOMBSTONES" "$LOGS/$SCEN-n$i.log"; then
      echo "ok: node $i refused the stale restore"
    else
      echo "FAIL: node $i did not refuse the stale restore (exit $code)"; fail=1
    fi
  done
  rm -rf "$WORK"/n0 "$WORK"/n1 "$WORK"/n2
  for i in 0 1 2; do start "$i" "${RESTORE_ENV[@]}" MAREKVS_RESTORE_ALLOW_EXPIRED_TOMBSTONES=true; done
  for i in 0 1 2; do ready "$i"; done
  settled
  # The documented risk of the override, demonstrated: anti-entropy copies the
  # live key from node 0 to nodes whose tombstones expired.
  converge "overridden: the deleted key is back on node 1" v 60 r 1 GET doomed
}

scenario_nodemode() {
  echo "=== nodemode: one node restored into a live cluster seeds and verifies"
  wipe_all; up_all
  for k in $(seq 1 50); do r 0 SET "nm:$k" v >/dev/null; done
  converge "keys on node 1" v 60 r 1 GET nm:50
  backup 1
  r 0 SET nm:after yes >/dev/null
  converge "post-backup write on node 1" yes 30 r 1 GET nm:after
  stop 1; rm -rf "$WORK/n1"
  start 1 MAREKVS_RESTORE_FROM=latest MAREKVS_RESTORE_MODE=node
  ready 1 300; settled 300
  grep -q "seed: complete" "$LOGS/$SCEN-n1.log" \
    && echo "ok: node mode seeded from the node's own backup" \
    || { echo "FAIL: node mode did not seed"; fail=1; }
  converge "restored keys on node 1" v 10 r 1 GET nm:1
  converge "post-backup write on node 1" yes 10 r 1 GET nm:after
}

for s in $SCENARIOS; do SCEN=$s; "scenario_$s"; done
wipe_all
[ "$fail" = 0 ] && echo "ALL OK" || { echo "FAILURES"; exit 1; }
