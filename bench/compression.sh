#!/usr/bin/env bash
# Server-level MAREKVS_COMPRESSION benchmark (plan 07 step 3).
#
# Runs a native single-node marekvs-server per arm on a fresh data directory,
# loads a generated corpus through `redis-cli --pipe` (redis-benchmark's own
# `-d` payload is a run of 'x' and compresses to nothing, which would make the
# comparison meaningless), waits for compaction to go quiet, records the data
# directory size and server CPU, restarts the server (empty block cache) and
# drives GETs with redis-benchmark twice over the same random keys: `get_cold`
# (empty block cache) and `get_warm` (block cache sized by COMP_WARM_CACHE).
#
# The OS page cache is not dropped and the process is not memory-limited, so
# `get_cold` measures block-cache misses served from the page cache, not
# device reads. For a true cold-cache number run it on Linux bare metal inside
# a cgroup with a memory limit below the data set (plan 07, "Measurements").
#
# Usage: bench/compression.sh [arm ...]
#        (default arms: lz4 graduated lz4,lz4,zstd zstd none)
# Env:   COMP_KEYS (2000000), COMP_CORPUS (json | text | random; json),
#        COMP_GET_REQUESTS (500000), COMP_CLIENTS (50), COMP_THREADS (4),
#        COMP_WARM_CACHE (4294967296), COMP_PORT (16379),
#        MAREKVS_BIN (target/release/marekvs-server), COMP_DIR (a mktemp dir)
#
# Output (stdout), one CSV row per arm and phase:
#   arm,corpus,phase,keys,rps,avg_ms,p50_ms,p95_ms,p99_ms,max_ms,disk_bytes,server_cpu_s,seconds
set -euo pipefail

ARMS=("$@")
[ ${#ARMS[@]} -eq 0 ] && ARMS=(lz4 graduated lz4,lz4,zstd zstd none)
KEYS=${COMP_KEYS:-2000000}
CORPUS=${COMP_CORPUS:-json}
GETS=${COMP_GET_REQUESTS:-500000}
CLIENTS=${COMP_CLIENTS:-50}
THREADS=${COMP_THREADS:-4}
WARM_CACHE=${COMP_WARM_CACHE:-4294967296}
PORT=${COMP_PORT:-16379}
METRICS_PORT=$((PORT + 1))
BIN=${MAREKVS_BIN:-target/release/marekvs-server}
WORK=${COMP_DIR:-$(mktemp -d)}

for tool in redis-cli redis-benchmark curl python3; do
  command -v "$tool" >/dev/null || { echo "missing $tool" >&2; exit 1; }
done
[ -x "$BIN" ] || { echo "build the server first: cargo build --release -p marekvs-server" >&2; exit 1; }

PID=
start_server() { # <arm> <data_dir> <block_cache_bytes>
  MAREKVS_COMPRESSION=$1 MAREKVS_DATA_DIR=$2 MAREKVS_BLOCK_CACHE_BYTES=$3 \
    MAREKVS_NODE_ID=1 MAREKVS_REPLICAS_N=1 \
    MAREKVS_RESP_ADDR=127.0.0.1:$PORT MAREKVS_METRICS_ADDR=127.0.0.1:$METRICS_PORT \
    MAREKVS_MESH_ADDR=127.0.0.1:$((PORT + 2)) MAREKVS_GOSSIP_ADDR=127.0.0.1:$((PORT + 3)) \
    "$BIN" >>"$WORK/server.log" 2>&1 &
  PID=$!
  for _ in $(seq 1 300); do
    redis-cli -p "$PORT" ping 2>/dev/null | grep -q PONG && return 0
    sleep 0.2
  done
  echo "server did not start; see $WORK/server.log" >&2
  exit 1
}

stop_server() {
  kill -TERM "$PID" 2>/dev/null || true
  wait "$PID" 2>/dev/null || true
}
trap stop_server EXIT

cpu_secs() { # ps cputime ([[dd-]hh:]mm:ss.ss) in seconds
  ps -o time= -p "$PID" | awk -F'[:-]' '{ s = 0; for (i = 1; i <= NF; i++) s = s * 60 + $i; print s }'
}

metric() { # <name>: first sample's value
  curl -fsS "http://127.0.0.1:$METRICS_PORT/metrics" | awk -v m="$1" '$1 == m { print $2; exit }'
}

wait_quiet() { # compaction debt at zero for 2 s
  local quiet=0
  while [ $quiet -lt 4 ]; do
    sleep 0.5
    if [ "$(metric marekvs_db_compaction_debt_bytes)" = "0" ]; then
      quiet=$((quiet + 1))
    else
      quiet=0
    fi
  done
}

# Deterministic RESP stream of SET key:%012d <value>, keys in random order.
generate() {
  python3 -I - "$KEYS" "$CORPUS" <<'PY'
import random, sys
n, corpus = int(sys.argv[1]), sys.argv[2]
r = random.Random(42)
words = ["".join(r.choice("abcdefghijklmnopqrstuvwxyz") for _ in range(r.randint(3, 10)))
         for _ in range(4096)]
def word():
    return words[int(r.random() ** 3 * len(words))]
def value(i):
    if corpus == "json":
        v = ('{"id":%d,"user":"%s","email":"%s@%s.com","age":%d,"active":%s,"tags":["%s","%s"],"bio":"'
             % (i, word(), word(), words[r.randrange(32)], r.randint(18, 77),
                "true" if r.random() < .5 else "false", word(), word()))
        target = r.randint(150, 250)
        while len(v) < target:
            v += word() + " "
        return (v[:target - 2] + '"}').encode()
    if corpus == "text":
        target, v = r.randint(1024, 4096), ""
        while len(v) < target:
            v += "%d [%s] %s: %s\n" % (1700000000 + r.randrange(10**7),
                                       r.choice(["INFO", "WARN", "DEBUG", "ERROR"]),
                                       words[r.randrange(48)],
                                       " ".join(word() for _ in range(r.randint(4, 15))))
        return v[:target].encode()
    return r.randbytes(r.randint(256, 1024))
order = list(range(n))
r.shuffle(order)
out = sys.stdout.buffer
for i in order:
    k = b"key:%012d" % i
    v = value(i)
    out.write(b"*3\r\n$3\r\nSET\r\n$%d\r\n%s\r\n$%d\r\n%s\r\n" % (len(k), k, len(v), v))
PY
}

get_phase() { # <arm> <phase>
  local start end
  start=$(date +%s)
  redis-benchmark -p "$PORT" -n "$GETS" -c "$CLIENTS" --threads "$THREADS" \
    -r "$KEYS" -t get --csv -q 2>/dev/null |
    while IFS= read -r line; do
      case "$line" in \"test\"*) continue ;; esac
      local clean=${line//\"/}
      IFS=',' read -r _test rps avg _min p50 p95 p99 max <<<"$clean"
      echo "$1,$CORPUS,$2,$KEYS,$rps,$avg,$p50,$p95,$p99,$max,,,"
    done
  end=$(date +%s)
  echo "  $2 took $((end - start)) s" >&2
}

mkdir -p "$WORK"
generate >"$WORK/corpus.resp"
echo "corpus: $(du -h "$WORK/corpus.resp" | cut -f1) of RESP in $WORK" >&2
echo "arm,corpus,phase,keys,rps,avg_ms,p50_ms,p95_ms,p99_ms,max_ms,disk_bytes,server_cpu_s,seconds"
for arm in "${ARMS[@]}"; do
  echo "== $arm" >&2
  data="$WORK/data"
  rm -rf "$data"
  start_server "$arm" "$data" 67108864
  cpu0=$(cpu_secs)
  t0=$(python3 -c 'import time; print(time.time())')
  redis-cli -p "$PORT" --pipe <"$WORK/corpus.resp" >/dev/null
  t1=$(python3 -c 'import time; print(time.time())')
  wait_quiet
  t2=$(python3 -c 'import time; print(time.time())')
  cpu=$(awk -v a="$(cpu_secs)" -v b="$cpu0" 'BEGIN { print a - b }')
  stop_server
  disk=$(du -sk "$data" | awk '{ print $1 * 1024 }')
  load_s=$(awk -v a="$t1" -v b="$t0" 'BEGIN { printf "%.1f", a - b }')
  drain_s=$(awk -v a="$t2" -v b="$t1" 'BEGIN { printf "%.1f", a - b }')
  rps=$(awk -v n="$KEYS" -v s="$load_s" 'BEGIN { printf "%.0f", n / s }')
  echo "$arm,$CORPUS,load,$KEYS,$rps,,,,,,$disk,$cpu,$load_s"
  echo "$arm,$CORPUS,drain,$KEYS,,,,,,,$disk,,$drain_s"

  start_server "$arm" "$data" "$WARM_CACHE"
  get_phase "$arm" get_cold
  get_phase "$arm" get_warm
  stop_server
  rm -rf "$data"
done
rm -f "$WORK/corpus.resp"
