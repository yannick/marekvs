#!/usr/bin/env bash
# Joining a node from a checkpoint (plan 02, "seed mode") on a local cluster.
#
# Usage: tests/seed_cluster.sh <marekvs-server binary> [scenario...]
# Scenarios (default: all but olddonor unless OLD_BIN is set):
#
#   noresurrect  (chaos seed_join_no_resurrect; also node-mode restore)
#                gc_grace 8 s. Back up node 2, then delete keys the backup
#                holds, update others, write new ones, and wait past
#                gc_grace so the tombstones are gone everywhere. Wipe node 2
#                and restore it with MAREKVS_RESTORE_MODE=node: it seeds from
#                its own backup, sheds the deleted keys, pulls the rest, and no
#                deleted key is readable anywhere for 4 AE rounds after.
#   scaleup      RF 2, 3 -> 4 nodes: node 3 seeds from another node's backup
#                (MAREKVS_RESTORE_MODE=seed, source auto), serves every key,
#                and range-deletes the partitions it will not own.
#   adopt        a full generation directory copied to node 3's db/ with a
#                seed.adopt marker (a volume clone, without any backup
#                configuration on node 3).
#   underwrites  (chaos seed_join_under_writes) writes keep landing on the
#                donors during a seeded join; all of them reach the joiner
#                within the anti-entropy bound after it is Active.
#   donorcrash   (chaos seed_donor_crash) donors pace seed scans at 1 MiB/s;
#                one is killed mid-sync; the joiner retries another co-owner
#                and finishes.
#   timeout      (chaos seed_join_timeout) the join gate times out while the
#                seed is still syncing: the unverified partitions are dropped
#                (never served stale), the node goes Active, and anti-entropy
#                refills it.
#   olddonor     (needs OLD_BIN=<marekvs-server without SEED_SYNC>) donors
#                run the old binary: every seed partition is demoted and
#                streamed, nothing breaks on the old nodes.
#
# Needs redis-cli and curl. Uses ports 1750x-1753x and a temp directory.
set -euo pipefail

BIN=${1:?usage: seed_cluster.sh <binary> [scenario...]}
shift
DEFAULT="noresurrect scaleup adopt underwrites donorcrash timeout"
[ -n "${OLD_BIN:-}" ] && DEFAULT="$DEFAULT olddonor"
SCENARIOS=${*:-$DEFAULT}
WORK=$(mktemp -d "${TMPDIR:-/tmp}/mkv-seed-cluster.XXXXXX")
DEST="$WORK/backups"
LOGS="$WORK/logs"
mkdir -p "$LOGS"
SCEN=init
RF=3
SEEDS="127.0.0.1:17520,127.0.0.1:17521,127.0.0.1:17522"
declare -a PIDS=()
fail=0

cleanup() {
  for p in "${PIDS[@]:-}"; do [ -n "$p" ] && kill -9 "$p" 2>/dev/null || true; done
  if [ "$fail" = 0 ] && [ -z "${KEEP:-}" ]; then rm -rf "$WORK"; else echo "logs kept in $WORK"; fi
}
trap cleanup EXIT

r() { redis-cli -p $((17500 + $1)) "${@:2}"; }

start_with() { # <binary> <node> [extra env...]
  local bin=$1 i=$2; shift 2
  mkdir -p "$WORK/n$i"
  env MAREKVS_NODE_ID="$i" MAREKVS_DATA_DIR="$WORK/n$i" \
    MAREKVS_RESP_ADDR="127.0.0.1:$((17500 + i))" \
    MAREKVS_MESH_ADDR="127.0.0.1:$((17510 + i))" \
    MAREKVS_GOSSIP_ADDR="127.0.0.1:$((17520 + i))" \
    MAREKVS_METRICS_ADDR="127.0.0.1:$((17530 + i))" \
    MAREKVS_ADVERTISE_IP=127.0.0.1 MAREKVS_SEEDS="$SEEDS" MAREKVS_REPLICAS_N=$RF \
    MAREKVS_CLUSTER=seedt MAREKVS_BACKUP_URL="file://$DEST" \
    MAREKVS_GC_GRACE_SECS="${GC_GRACE:-3600}" \
    RUST_LOG=${RUST_LOG:-info,chitchat=warn} "$@" \
    "$bin" >>"$LOGS/$SCEN-n$i.log" 2>&1 &
  PIDS[$i]=$!
}
start() { start_with "$BIN" "$@"; }

stop() { # <node>  graceful
  local i=$1
  kill -TERM "${PIDS[$i]}" 2>/dev/null || true
  wait "${PIDS[$i]}" 2>/dev/null || true
  PIDS[$i]=""
}

kill9() { kill -9 "${PIDS[$1]}" 2>/dev/null || true; wait "${PIDS[$1]}" 2>/dev/null || true; PIDS[$1]=""; }

ready() { # <node> [timeout_s]
  local i=$1 deadline=$((SECONDS + ${2:-120}))
  while [ $SECONDS -lt $deadline ]; do
    r "$i" ping 2>/dev/null | grep -q PONG && return 0
    sleep 0.3
  done
  echo "FAIL: node $i never became ready"; fail=1; return 1
}

metric() { # <node> <name or name{labels}>  -> value (0 when absent)
  local v
  v=$(curl -s "127.0.0.1:$((17530 + $1))/metrics" | awk -v m="$2" '$1 == m { print $2 }' | head -1)
  echo "${v:-0}" | awk '{ printf "%d", $1 }'
}

backup() { # <node>  synchronous
  local i=$1 id
  id=$(r "$i" BACKUP)
  case "$id" in gen-*) ;; *) echo "FAIL: BACKUP on node $i: $id"; fail=1; return 1;; esac
  for _ in $(seq 1 600); do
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

check() { # <desc> <condition...>
  local desc=$1; shift
  if "$@"; then echo "ok: $desc"; else echo "FAIL: $desc"; fail=1; fi
}

wipe_all() {
  for i in 0 1 2 3 4; do [ -n "${PIDS[$i]:-}" ] && stop "$i"; done
  rm -rf "$WORK"/n* "$DEST"
}

settled() { # <nodes> [timeout_s]
  local nodes=$1 deadline=$((SECONDS + ${2:-120}))
  while [ $SECONDS -lt $deadline ]; do
    local ok=1
    for i in $(seq 0 $((nodes - 1))); do
      curl -s "127.0.0.1:$((17530 + i))/metrics" \
        | grep -q '^marekvs_cluster_underreplicated_partitions 0$' || ok=0
    done
    [ $ok = 1 ] && return 0
    sleep 0.5
  done
  echo "FAIL: cluster never settled"; fail=1; return 1
}

# No bootstrap stream moved a byte on any node for 3 s. A cold-started
# cluster keeps streaming (mostly empty) partitions for a while after every
# node is ready; with gc_grace at 8 s, a stream still carrying a record whose
# tombstone has already expired elsewhere would resurrect it on its own,
# seeding or not.
quiet() { # <nodes>
  local nodes=$1 last="" now deadline=$((SECONDS + 120))
  while [ $SECONDS -lt $deadline ]; do
    now=""
    for i in $(seq 0 $((nodes - 1))); do
      now="$now $(metric "$i" marekvs_bootstrap_bytes_sent_total)/$(metric "$i" marekvs_bootstraps_completed_total)"
    done
    [ "$now" = "$last" ] && return 0
    last=$now
    sleep 3
  done
  echo "FAIL: bootstrap traffic never stopped"; fail=1
}

up3() { # [extra env...]
  for i in 0 1 2; do start "$i" "$@"; done
  for i in 0 1 2; do ready "$i"; done
  settled 3
  quiet 3
}

fill() { # <node> <prefix> <count> [value]
  local i=$1 p=$2 n=$3 v=${4:-v}
  seq 1 "$n" | awk -v p="$p" -v v="$v" '{ print "SET " p ":" $1 " " v }' | r "$i" >/dev/null
}

# Every key of <prefix>:1..<count> on node <n> reads <value> (or "" = absent).
all_read() { # <node> <prefix> <count> <value>
  local i=$1 p=$2 n=$3 want=$4 got
  got=$(seq 1 "$n" | awk -v p="$p" '{ print "GET " p ":" $1 }' | r "$i" | sort | uniq -c | awk '{ print $1 " [" $2 "]" }' | tr '\n' ' ')
  [ "$got" = "$n [$want] " ]
}

seed_metrics() { # <node>
  echo "info: node $1 seed metrics:"
  curl -s "127.0.0.1:$((17530 + $1))/metrics" | grep -E '^marekvs_(seed|bootstrap|rejoin)' | sed 's/^/  /'
}

no_seed_left() { # <node>
  [ "$(metric "$1" marekvs_seed_active)" = 0 ]
}

scenario_noresurrect() {
  echo "=== noresurrect: node mode past gc_grace sheds keys deleted after its backup"
  local GC_GRACE=8
  wipe_all; up3
  fill 0 keep 300 v1
  fill 0 doomed 200 v
  fill 0 upd 100 old
  r 0 ZADD zs 1 a 2 b 3 c >/dev/null
  r 0 HSET hs f1 a f2 b >/dev/null
  converge "data on node 2" v 60 r 2 GET doomed:200
  converge "zset on node 2" 3 60 r 2 ZCARD zs
  backup 2
  seq 1 200 | awk '{ print "DEL doomed:" $1 }' | r 0 >/dev/null
  fill 0 upd 100 new
  fill 0 post 100 p
  r 0 ZREM zs b >/dev/null
  r 0 HDEL hs f2 >/dev/null
  converge "deletes on node 2" "" 60 r 2 GET doomed:200
  converge "updates on node 2" new 60 r 2 GET upd:100
  sleep 12                      # past gc_grace: the tombstones are gone
  stop 2; rm -rf "$WORK/n2"
  start 2 MAREKVS_RESTORE_FROM=latest MAREKVS_RESTORE_MODE=node
  ready 2 300; settled 3 300
  grep -q "seed download complete" "$LOGS/$SCEN-n2.log" \
    && echo "ok: node 2 downloaded its own backup" \
    || { echo "FAIL: node 2 did not seed"; fail=1; }
  grep -q "seed: complete" "$LOGS/$SCEN-n2.log" \
    && echo "ok: seed sync completed" || { echo "FAIL: no seed completion"; fail=1; }
  seed_metrics 2
  check "seed mode over on node 2" no_seed_left 2
  check "node 2 shed checkpoint records" [ "$(metric 2 marekvs_seed_shed_records_total)" -ge 200 ]
  check "matching ranges were kept, not pulled" \
    [ "$(metric 2 'marekvs_seed_sync_ranges_total{result="match"}')" -gt 0 ]
  # Straight after Active, from node 2's own copy (it is a home for every
  # partition at RF 3, so reads are local).
  check "post-cut writes on node 2" all_read 2 post 100 p
  check "post-cut updates on node 2" all_read 2 upd 100 new
  check "untouched keys on node 2" all_read 2 keep 300 v1
  local deadline=$((SECONDS + 20))
  while [ $SECONDS -lt $deadline ]; do
    for i in 0 1 2; do
      all_read "$i" doomed 200 "" || { echo "FAIL: a deleted key is readable on node $i"; fail=1; break 2; }
    done
    sleep 2
  done
  echo "ok: no deleted key readable on any node for 20 s after Active"
  converge "zset on node 2" "a c" 10 bash -c "redis-cli -p 17502 ZRANGE zs 0 -1 | tr '\n' ' ' | sed 's/ \$//'"
  converge "hash on node 2" 1 10 r 2 HLEN hs
  local streamed=0
  for i in 0 1; do streamed=$((streamed + $(metric "$i" marekvs_bootstrap_bytes_sent_total))); done
  echo "info: donors streamed ${streamed} bootstrap bytes; node 2 pulled $(metric 2 marekvs_seed_sync_pulled_bytes_total) seed bytes"
}

scenario_scaleup() {
  echo "=== scaleup: RF 2, a fourth node seeds from another node's backup"
  local RF=2
  wipe_all; up3
  fill 0 s 2000 v
  converge "keys on node 2" v 60 r 2 GET s:2000
  for i in 0 1 2; do backup "$i"; done
  fill 1 later 200 l
  start 3 MAREKVS_RESTORE_FROM=latest MAREKVS_RESTORE_MODE=seed MAREKVS_SEED_MIN_COVERAGE_PCT=10
  ready 3 300; settled 4 300
  grep -q "seeding the database from a backup" "$LOGS/$SCEN-n3.log" \
    && echo "ok: node 3 seeded" || { echo "FAIL: node 3 did not seed"; fail=1; }
  check "seed mode over on node 3" no_seed_left 3
  check "unowned partitions range-deleted" [ "$(metric 3 marekvs_seed_purged_unowned_pids_total)" -gt 0 ]
  check "every key reads on node 3" all_read 3 s 2000 v
  check "post-backup keys read on node 3" all_read 3 later 200 l
}

scenario_adopt() {
  echo "=== adopt: a copied database with seed.adopt"
  local GC_GRACE=8
  wipe_all; up3
  fill 0 a 500 v
  fill 0 gone 100 v
  converge "keys on node 1" v 60 r 1 GET gone:100
  backup 1
  seq 1 100 | awk '{ print "DEL gone:" $1 }' | r 0 >/dev/null
  converge "deletes on node 1" "" 60 r 1 GET gone:100
  sleep 12
  local gen
  gen=$(ls -d "$DEST"/seedt/node-1/gen-* | tail -1)
  mkdir -p "$WORK/n3"
  cp -R "$gen" "$WORK/n3/db"
  rm -f "$WORK/n3/db/marekvs-backup.json"
  echo "1 unknown" >"$WORK/n3/seed.adopt"
  # No backup configuration on the adopting node.
  start 3 MAREKVS_BACKUP_URL=
  ready 3 300; settled 4 300
  check "seed.adopt consumed" [ ! -e "$WORK/n3/seed.adopt" ]
  sed 's/\x1b\[[0-9;]*m//g' "$LOGS/$SCEN-n3.log" | grep -q 'trigger="adopt"' \
    && echo "ok: node 3 adopted the copy" || { echo "FAIL: no adopt"; fail=1; }
  check "seed mode over on node 3" no_seed_left 3
  check "keys on node 3" all_read 3 a 500 v
  check "deleted keys absent on node 3" all_read 3 gone 100 ""
}

scenario_underwrites() {
  echo "=== underwrites: writes on the donors during a seeded join"
  wipe_all; up3
  fill 0 u 3000 v
  converge "keys on node 2" v 60 r 2 GET u:3000
  backup 2
  stop 2; rm -rf "$WORK/n2"
  start 2 MAREKVS_RESTORE_FROM=latest MAREKVS_RESTORE_MODE=node
  local k=0
  while ! r 2 ping 2>/dev/null | grep -q PONG; do
    k=$((k + 1))
    r $((k % 2)) SET "w:$k" "$k" >/dev/null
    r $((k % 2)) INCR ctr >/dev/null
    [ $k -gt 20000 ] && break
  done
  echo "info: $k writes during the join"
  ready 2 300
  converge "every write during the join on node 2" "$k" 30 bash -c \
    "seq 1 $k | awk '{ print \"EXISTS w:\" \$1 }' | redis-cli -p 17502 | awk '{ s += \$1 } END { print s }'"
  converge "counter on node 2" "$k" 30 r 2 GET ctr
}

scenario_donorcrash() {
  echo "=== donorcrash: a donor dies mid-sync"
  wipe_all; up3 MAREKVS_SEED_SYNC_RATE_MB=1
  local big
  big=$(head -c 2000 /dev/zero | tr '\0' x)
  fill 0 c 20000 "$big"
  converge "keys on node 2" "$big" 300 r 2 GET c:20000
  backup 2
  fill 0 c 2000 y            # churn so ranges mismatch
  converge "churn on node 1" y 120 r 1 GET c:2000
  stop 2; rm -rf "$WORK/n2"
  start 2 MAREKVS_RESTORE_FROM=latest MAREKVS_RESTORE_MODE=node
  local deadline=$((SECONDS + 120))
  until grep -q "seed: sync scoped" "$LOGS/$SCEN-n2.log" || [ $SECONDS -ge $deadline ]; do sleep 0.2; done
  sleep 2
  check "the seed is still syncing when the donor dies" [ "$(metric 2 marekvs_seed_active)" = 1 ]
  kill9 0
  echo "info: killed donor node 0 mid-sync"
  ready 2 600
  grep -q "donor disconnected\|partition sync failed" "$LOGS/$SCEN-n2.log" \
    && echo "ok: the joiner retried the dead donor's partitions elsewhere" \
    || { echo "FAIL: no attempt on the dead donor failed"; fail=1; }
  check "seed mode over on node 2" no_seed_left 2
  check "nothing demoted: node 1 served the retries" \
    [ "$(metric 2 'marekvs_seed_demoted_pids_total{reason="retries"}')" = 0 ]
  check "churned keys on node 2" all_read 2 c 2000 y
  start 0; ready 0 300; settled 3 300
}

scenario_timeout() {
  echo "=== timeout: the join gate expires while the seed syncs"
  local GC_GRACE=8
  wipe_all; up3 MAREKVS_SEED_SYNC_RATE_MB=1
  local big
  big=$(head -c 2000 /dev/zero | tr '\0' x)
  fill 0 t 20000 "$big"
  fill 0 dead 200 v
  converge "keys on node 2" v 300 r 2 GET dead:200
  backup 2
  seq 1 200 | awk '{ print "DEL dead:" $1 }' | r 0 >/dev/null
  converge "deletes on node 1" "" 60 r 1 GET dead:200
  sleep 12
  stop 2; rm -rf "$WORK/n2"
  start 2 MAREKVS_RESTORE_FROM=latest MAREKVS_RESTORE_MODE=node MAREKVS_JOIN_TIMEOUT_SECS=6
  ready 2 120
  grep -q "JOIN GATE TIMEOUT" "$LOGS/$SCEN-n2.log" \
    && echo "ok: the gate timed out" || { echo "FAIL: the seed finished before the timeout"; fail=1; }
  check "seed mode over on node 2" no_seed_left 2
  check "unverified partitions dropped on timeout" \
    [ "$(metric 2 'marekvs_seed_demoted_pids_total{reason="timeout"}')" -gt 0 ]
  check "no deleted key on node 2 right after Active" all_read 2 dead 200 ""
  converge "anti-entropy refills node 2" "$big" 120 r 2 GET t:20000
}

scenario_olddonor() {
  echo "=== olddonor: donors without SEED_SYNC stream instead"
  wipe_all
  for i in 0 1 2; do start_with "$OLD_BIN" "$i"; done
  for i in 0 1 2; do ready "$i"; done
  settled 3
  fill 0 o 1000 v
  converge "keys on node 2" v 60 r 2 GET o:1000
  backup 2
  fill 0 o 100 w
  stop 2; rm -rf "$WORK/n2"
  start 2 MAREKVS_RESTORE_FROM=latest MAREKVS_RESTORE_MODE=node
  ready 2 300; settled 3 300
  check "every seed partition demoted for lack of a donor" \
    [ "$(metric 2 'marekvs_seed_demoted_pids_total{reason="no_donor"}')" -gt 0 ]
  check "updated keys on node 2" all_read 2 o 100 w
  for i in 0 1; do
    if grep -qi "postcard\|decode" "$LOGS/$SCEN-n$i.log"; then
      echo "FAIL: old node $i failed to decode a message"; fail=1
    fi
  done
}

for s in $SCENARIOS; do SCEN=$s; "scenario_$s"; done
wipe_all
[ "$fail" = 0 ] && echo "ALL OK" || { echo "FAILURES"; exit 1; }
