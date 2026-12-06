#!/usr/bin/env bash
# Join benchmark for seed mode (plan 02): join a fourth node to a 3-node RF 3
# cluster four ways and compare.
#
#   stream       empty joiner, bootstrap stream at the default rate
#   stream-max   empty joiner, MAREKVS_BOOTSTRAP_RATE_MB=0 (unthrottled)
#   seed-1       seed from node 0's backup, 1% of the keys rewritten since
#   seed-30      seed from node 0's backup, 30% of the keys rewritten since
#
# Usage: bench/seed_join.sh <marekvs-server (release)> [variant...]
#
# Knobs (env): BENCH_KEYS (default 1000000), BENCH_VALUE_BYTES (1000; random,
# incompressible), BENCH_S3_ENDPOINT + BENCH_S3_BUCKET (back up to an S3 store
# such as a local MinIO, credentials from AWS_*; default a file:// target),
# BENCH_LOAD_CLIENTS (4: closed-loop GET clients on donor node 1 during each
# join, for donor latency), KEEP=1 keeps the work directory.
#
# Each variant starts the three donors from an APFS/reflink clone of one
# loaded data set (cp -c), so every join sees the same data. Prints one row
# per variant: join wall time (start to RESP ready) split into download and
# sync where they apply, bytes moved, CPU of the two donors not under client
# load, and donor GET p99.
#
# Needs python3, redis-cli, redis-benchmark, curl. Ports 1760x-1763x.
set -euo pipefail

BIN=${1:?usage: seed_join.sh <binary> [variant...]}
shift
VARIANTS=${*:-stream stream-max seed-1 seed-30}
KEYS=${BENCH_KEYS:-1000000}
VBYTES=${BENCH_VALUE_BYTES:-1000}
CLIENTS=${BENCH_LOAD_CLIENTS:-4}
WORK=$(mktemp -d "${TMPDIR:-/tmp}/mkv-seed-bench.XXXXXX")
BASE="$WORK/base"
LOGS="$WORK/logs"
mkdir -p "$LOGS" "$BASE"
SEEDS="127.0.0.1:17620,127.0.0.1:17621,127.0.0.1:17622"
if [ -n "${BENCH_S3_ENDPOINT:-}" ]; then
  DEST="s3://${BENCH_S3_BUCKET:?set BENCH_S3_BUCKET}/seedbench-$$"
  S3ENV=(MAREKVS_BACKUP_S3_ENDPOINT="$BENCH_S3_ENDPOINT" MAREKVS_BACKUP_S3_PATH_STYLE=true)
else
  DEST="file://$WORK/backups"
  S3ENV=()
fi
declare -a PIDS=()
TAG=load

cleanup() {
  for p in "${PIDS[@]:-}"; do [ -n "$p" ] && kill -9 "$p" 2>/dev/null || true; done
  [ -n "${LOADPID:-}" ] && kill "$LOADPID" 2>/dev/null || true
  if [ -z "${KEEP:-}" ]; then rm -rf "$WORK"; else echo "kept $WORK"; fi
}
trap cleanup EXIT

r() { redis-cli -p $((17600 + $1)) "${@:2}"; }

start() { # <node> <datadir> [extra env...]
  local i=$1 dir=$2; shift 2
  env MAREKVS_NODE_ID="$i" MAREKVS_DATA_DIR="$dir" \
    MAREKVS_RESP_ADDR="127.0.0.1:$((17600 + i))" \
    MAREKVS_MESH_ADDR="127.0.0.1:$((17610 + i))" \
    MAREKVS_GOSSIP_ADDR="127.0.0.1:$((17620 + i))" \
    MAREKVS_METRICS_ADDR="127.0.0.1:$((17630 + i))" \
    MAREKVS_ADVERTISE_IP=127.0.0.1 MAREKVS_SEEDS="$SEEDS" MAREKVS_REPLICAS_N=3 \
    MAREKVS_CLUSTER=seedbench MAREKVS_BACKUP_URL="$DEST" "${S3ENV[@]}" \
    MAREKVS_GC_GRACE_SECS=864000 RUST_LOG=${RUST_LOG:-info,chitchat=warn} "$@" \
    "$BIN" >>"$LOGS/$TAG-n$i.log" 2>&1 &
  PIDS[$i]=$!
}

stop() {
  kill -TERM "${PIDS[$1]}" 2>/dev/null || true
  wait "${PIDS[$1]}" 2>/dev/null || true
  PIDS[$1]=""
}

ready() { # <node> [timeout_s]
  local deadline=$((SECONDS + ${2:-600}))
  until r "$1" ping 2>/dev/null | grep -q PONG; do
    [ $SECONDS -ge $deadline ] && { echo "node $1 never became ready" >&2; exit 1; }
    sleep 0.1
  done
}

metric() { # <node> <name{labels}> -> integer, 0 when absent
  local v
  v=$(curl -s "127.0.0.1:$((17630 + $1))/metrics" | awk -v m="$2" '$1 == m { print $2 }' | head -1)
  echo "${v:-0}" | awk '{ printf "%d", $1 }'
}

cpu_secs() { # <pid> -> CPU seconds used so far
  ps -o cputime= -p "$1" | awk -F'[:.]' '{ n = NF; s = $(n-1) + 60 * $(n-2); if (n > 3) s += 3600 * $(n-3); print s }'
}

# SET key:%012d <random bytes> for keys in [<from>, <to>): range <from> <to>
gen() {
  python3 - "$KEYS" "$VBYTES" "$@" <<'EOF'
import os, sys
keys, vbytes, mode = int(sys.argv[1]), int(sys.argv[2]), sys.argv[3]
out = sys.stdout.buffer
assert mode == "range"
picks = range(int(sys.argv[4]), min(int(sys.argv[5]), keys))
buf = []
for k in picks:
    key = b"key:%012d" % k
    val = os.urandom(vbytes)
    buf.append(b"*3\r\n$3\r\nSET\r\n$%d\r\n%s\r\n$%d\r\n%s\r\n" % (len(key), key, len(val), val))
    if len(buf) >= 4096:
        out.write(b"".join(buf)); buf = []
out.write(b"".join(buf))
EOF
}

quiet() { # wait until the three donors hold the same key count twice in a row
  local last="" now
  for _ in $(seq 1 600); do
    now="$(r 0 DBSIZE) $(r 1 DBSIZE) $(r 2 DBSIZE)"
    if [ "$now" = "$last" ] && [ "$(echo "$now" | tr ' ' '\n' | sort -u | wc -l)" -eq 1 ]; then return 0; fi
    last=$now
    sleep 2
  done
  echo "donors never converged: $now" >&2
}

# Rewrite <pct>% of the keys on node 0 in chunks small enough for the
# replication ring (128 MiB), waiting after each until both replicas hold
# the chunk's last write. A chunk that overflowed the ring would fall back to
# anti-entropy, and seed sync would then compete with it on the donors.
churn() {
  local n chunk=5000
  python3 - "$KEYS" "$1" >"$WORK/churn.keys" <<'EOF2'
import random, sys
keys, pct = int(sys.argv[1]), float(sys.argv[2])
for k in random.Random(7).sample(range(keys), int(keys * pct / 100)):
    print(k)
EOF2
  n=$(wc -l <"$WORK/churn.keys")
  for ((at = 1; at <= n; at += chunk)); do
    sed -n "${at},$((at + chunk - 1))p" "$WORK/churn.keys" | python3 -c '
import os, sys
out = sys.stdout.buffer
for line in sys.stdin:
    key = b"key:%012d" % int(line)
    val = os.urandom('"$VBYTES"')
    out.write(b"*3\r\n$3\r\nSET\r\n$%d\r\n%s\r\n$%d\r\n%s\r\n" % (len(key), key, len(val), val))
' | redis-cli -p 17600 --pipe >/dev/null
    local last k
    k=$(sed -n "$(( at + chunk - 1 < n ? at + chunk - 1 : n ))p" "$WORK/churn.keys")
    last=$(printf 'key:%012d' "$k")
    local want
    want=$(r 0 GET "$last" | xxd -p | tr -d '\n')
    for _ in $(seq 1 1200); do
      [ "$(r 1 GET "$last" | xxd -p | tr -d '\n')" = "$want" ] \
        && [ "$(r 2 GET "$last" | xxd -p | tr -d '\n')" = "$want" ] && break
      sleep 0.25
    done
  done
}

backup0() {
  r 0 BACKUP >/dev/null
  for _ in $(seq 1 6000); do
    case "$(r 0 BACKUP STATUS | sed -n '/^state$/{n;p;}')" in
      idle) return 0 ;; failed) echo "backup failed" >&2; r 0 BACKUP STATUS >&2; exit 1 ;;
    esac
    sleep 0.1
  done
}

p99s() { # GET load on donor node 1 until killed; one p99 (ms) per batch
  while :; do
    redis-benchmark -p 17601 -c "$CLIENTS" -n 20000 -r "$KEYS" -t get --precision 3 2>/dev/null \
      | awk '/latency summary/ { getline; getline; print $5 }'
  done
}

# --- the data set, loaded once -------------------------------------------
echo "loading $KEYS keys of $VBYTES B into a 3-node RF 3 cluster (backups: $DEST)"
# Load node 0 alone (replicating a bulk load through the ring is far slower
# than the load), then give nodes 1 and 2 copies of its database with
# seed.adopt: they scrub them and verify them against node 0.
mkdir -p "$BASE/n0" "$BASE/n1" "$BASE/n2"
start 0 "$BASE/n0"
ready 0 120
t0=$SECONDS
gen range 0 "$KEYS" | redis-cli -p 17600 --pipe >/dev/null
stop 0
for i in 1 2; do cp -cR "$BASE/n0/db" "$BASE/n$i/db"; echo "0 unknown" >"$BASE/n$i/seed.adopt"; done
for i in 0 1 2; do start "$i" "$BASE/n$i"; done
for i in 0 1 2; do ready "$i" 1800; done
quiet
echo "loaded in $((SECONDS - t0)) s; $(du -sk "$BASE/n0" | awk '{ printf "%.0f MiB", $1 / 1024 }') per node"
backup0
echo "node 0 backed up: $(du -sk "$WORK/backups" 2>/dev/null | awk '{ printf "%.0f MiB", $1 / 1024 }')"
for i in 0 1 2; do stop "$i"; done

printf '\n%-10s %7s %8s %7s %10s %10s %10s %10s %10s %9s %9s\n' \
  variant join_s download sync stream_MiB pulled_MiB dl_MiB scan_MiB joiner_MiB donor_cpu p99_ms
for v in $VARIANTS; do
  TAG=$v
  rm -rf "$WORK/run"; mkdir -p "$WORK/run"
  for i in 0 1 2; do cp -cR "$BASE/n$i" "$WORK/run/n$i"; done
  for i in 0 1 2; do start "$i" "$WORK/run/n$i"; done
  for i in 0 1 2; do ready "$i" 120; done
  sleep 3
  case $v in
    seed-*) churn "${v#seed-}" ;;
  esac
  # baseline donor latency, then the join under the same load
  base_p99=$(redis-benchmark -p 17601 -c "$CLIENTS" -n 50000 -r "$KEYS" -t get --precision 3 2>/dev/null \
    | awk '/latency summary/ { getline; getline; print $5 }')
  p99s >"$WORK/p99-$v" &
  LOADPID=$!
  sent0=0; scan0=0; cpu0=0
  for i in 0 1 2; do
    sent0=$((sent0 + $(metric "$i" marekvs_bootstrap_bytes_sent_total)))
    scan0=$((scan0 + $(metric "$i" marekvs_seed_sync_scanned_bytes_total)))
  done
  for i in 0 2; do cpu0=$((cpu0 + $(cpu_secs "${PIDS[$i]}"))); done
  case $v in
    stream) extra=() ;;
    stream-max) extra=(MAREKVS_BOOTSTRAP_RATE_MB=0) ;;
    seed-*) extra=(MAREKVS_RESTORE_FROM=latest MAREKVS_RESTORE_MODE=seed) ;;
  esac
  mkdir -p "$WORK/run/n3"
  t0=$(python3 -c 'import time; print(time.time())')
  start 3 "$WORK/run/n3" "${extra[@]}"
  ready 3 3600
  t1=$(python3 -c 'import time; print(time.time())')
  kill "$LOADPID" 2>/dev/null || true; wait "$LOADPID" 2>/dev/null || true; LOADPID=""
  sent=0; scan=0; cpu=0
  for i in 0 1 2; do
    sent=$((sent + $(metric "$i" marekvs_bootstrap_bytes_sent_total)))
    scan=$((scan + $(metric "$i" marekvs_seed_sync_scanned_bytes_total)))
  done
  for i in 0 2; do cpu=$((cpu + $(cpu_secs "${PIDS[$i]}"))); done
  log=$(sed 's/\x1b\[[0-9;]*m//g' "$LOGS/$v-n3.log")
  dl=$(echo "$log" | sed -n 's/.*seed download complete.* elapsed_ms=\([0-9]*\).*/\1/p' | tail -1 || true)
  ts() { { echo "$log" | grep "$1" || true; } | tail -1 | cut -c1-26 | python3 -c 'import sys, datetime; s = sys.stdin.read().strip(); print(datetime.datetime.fromisoformat(s.rstrip("Z")).timestamp() if s else "")'; }
  s0=$(ts "seed: sync scoped"); s1=$(ts "seed: complete")
  sync=$( [ -n "$s0" ] && [ -n "$s1" ] && python3 -c "print(f'{$s1 - $s0:.1f}')" || echo -)
  p99=$(sort -n "$WORK/p99-$v" | awk '{ a[NR] = $1 } END { if (NR) print a[int((NR + 1) / 2)] "/" a[NR]; else print "-" }')
  mib() { awk -v b="$1" 'BEGIN { printf "%.0f", b / 1048576 }'; }
  printf '%-10s %7.1f %8s %7s %10s %10s %10s %10s %10s %9s %9s\n' "$v" \
    "$(python3 -c "print($t1 - $t0)")" "$( [ -n "$dl" ] && awk -v m="$dl" 'BEGIN { printf "%.1f", m / 1000 }' || echo -)" "$sync" \
    "$(mib $((sent - sent0)))" "$(mib "$(metric 3 marekvs_seed_sync_pulled_bytes_total)")" \
    "$(mib "$(metric 3 marekvs_seed_restored_bytes)")" "$(mib $((scan - scan0)))" \
    "$(du -sk "$WORK/run/n3" | awk '{ printf "%.0f", $1 / 1024 }')" "$((cpu - cpu0))s" \
    "$base_p99>$p99"
  echo "  $v: seed ranges match=$(metric 3 'marekvs_seed_sync_ranges_total{result="match"}') mismatch=$(metric 3 'marekvs_seed_sync_ranges_total{result="mismatch"}') shed=$(metric 3 marekvs_seed_shed_records_total) demoted=$(( $(metric 3 'marekvs_seed_demoted_pids_total{reason="no_donor"}') + $(metric 3 'marekvs_seed_demoted_pids_total{reason="retries"}') )) purged=$(metric 3 marekvs_seed_purged_unowned_pids_total)" >&2
  for i in 0 1 2 3; do stop "$i"; done
done
cat <<'EOF'

join_s: node 3 start to RESP ready. download/sync: seed phases (s). stream_MiB:
bootstrap bytes the donors sent. pulled_MiB: seed range data received.
dl_MiB: backup bytes downloaded. scan_MiB: donor bytes read for seed digests.
joiner_MiB: node 3's data directory after the join. donor_cpu: CPU seconds
of donors 0 and 2 during the join (node 1 also serves the GET load). p99_ms: donor node 1 GET p99 without a
join > median/max of 20k-request batches during the join.
EOF
