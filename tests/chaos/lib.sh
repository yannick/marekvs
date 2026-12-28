#!/usr/bin/env bash
# Chaos/churn harness core — Jepsen-inspired fault injection for marekvs.
# Sourced by chaos_test.sh. Two backends:
#
#   BACKEND=docker  full fault menu incl. TRUE network partitions: every node
#                   joins two networks — "mesh" (advertised; gossip/mesh/
#                   replication) and "edge" (host-published client ports).
#                   A partition disconnects only the mesh net, so clients
#                   keep writing to BOTH sides of the split (split-brain,
#                   the AP case that matters).
#   BACKEND=apple   Apple `container` CLI: one lightweight VM per node with
#                   its OWN clock (real clock skew — this environment found
#                   the HLC receive-rule bug). No runtime net detach, so
#                   partition scenarios are skipped; crash/freeze/churn run.
#
# History model (jepsen/src/jepsen/checker.clj): every op is acked (:ok),
# failed (:fail, definitely not applied) or indeterminate (:info — timeout/
# connection error, may or may not have applied). Checkers accept exactly
# what Jepsen's counter / set checkers accept:
#   counter  every read r satisfies lower(r) <= value <= upper(r), where
#            lower = acked increments when the read started and upper =
#            acked+indeterminate when it finished (checker.clj:828)
#   set      no acked element may be absent (lost), no element that was
#            never attempted may be present (phantom), no element may
#            appear twice (duplicate — the CRDT merge bug class); elements
#            from indeterminate adds are legal (recovered) (checker.clj:324)

set -euo pipefail

BACKEND=${BACKEND:-docker}
# CHAOS_DEBUG=1: use the debug image (same binary over alpine + iptables/tc/
# GNU date, see Dockerfile.debug) and grant the fault-injection caps. The
# grudge/netem/clock nemeses require it; everything else runs on scratch.
CHAOS_DEBUG=${CHAOS_DEBUG:-0}
if [ "$CHAOS_DEBUG" = 1 ]; then
  IMAGE=${IMAGE:-marekvs:debug}
else
  IMAGE=${IMAGE:-marekvs:dev}
fi
N=${N:-3}
MESH_NET=chaos-mesh
EDGE_NET=chaos-edge
MESH_SUBNET=172.29.10.0/24
EDGE_SUBNET=172.29.11.0/24
CHAOS_DIR=${CHAOS_DIR:-$(mktemp -d /tmp/marekvs-chaos.XXXXXX)}
# Apple containers get a NEW IP on every restart (like k8s pods) and the
# v1.0 CLI offers neither static IPs nor working DNS registration. Initial
# seeding is therefore staged (node 0 boots first, the rest seed off its
# current IP); RESTART survival comes from marekvs itself: every node
# persists its peers'\'' gossip addresses (meta "peers:last") and merges them
# into its seed list at boot, so a revived node re-finds the survivors at
# their unchanged addresses and gossip heals the rest.

mesh_ip() { echo "172.29.10.$((10 + $1))"; }
edge_ip() { echo "172.29.11.$((10 + $1))"; }
resp_port() { echo $((26379 + $1)); }
metrics_port() { echo $((27121 + $1)); }

# ── backend dispatch ─────────────────────────────────────────────────────

crt() { # container runtime verb passthrough
  if [ "$BACKEND" = docker ]; then docker "$@"; else container "$@"; fi
}

apple_ip() { # container name → ip
  container inspect "$1" 2>/dev/null | python3 -c '
import json, sys
try: data = json.load(sys.stdin)
except Exception: sys.exit(0)
item = data[0] if isinstance(data, list) else data
for n in item.get("status", {}).get("networks", []):
    addr = n.get("ipv4Address") or ""
    if addr: print(addr.split("/")[0]); break'
}

# redis-cli against node i (host-published port on docker, VM IP on apple).
rcli() { # <i> <args...>
  local i=$1; shift
  if [ "$BACKEND" = docker ]; then
    redis-cli -p "$(resp_port "$i")" "$@"
  else
    redis-cli -h "$(apple_ip "chaos-$i")" -p 6379 "$@"
  fi
}

metrics() { # <i> → prometheus body ("" on failure)
  local i=$1
  if [ "$BACKEND" = docker ]; then
    curl -s --max-time 2 "http://127.0.0.1:$(metrics_port "$i")/metrics" || true
  else
    curl -s --max-time 2 "http://$(apple_ip "chaos-$i"):9121/metrics" || true
  fi
}

seeds() {
  local out="" i
  for i in $(seq 0 $((N - 1))); do out+="$(mesh_ip "$i"):7946,"; done
  echo "${out%,}"
}

# Extra `docker/container run` args for every node, e.g. scenario-scoped env
# tunables: CHAOS_EXTRA_ARGS="-e MAREKVS_GC_GRACE_SECS=20". Scenarios that
# set it must reset it (fresh_cluster keeps whatever is exported).
CHAOS_EXTRA_ARGS=${CHAOS_EXTRA_ARGS:-}
# "<i> <bytes>": mount a tmpfs of that size as node i's /data (docker only) —
# the disk-full fault for the write-stop guard scenario.
CHAOS_TMPFS=${CHAOS_TMPFS:-}
# "<size>" (e.g. 256m): every docker node's /data on its own tmpfs. For a
# Docker VM whose disk is nearly full: on the VM disk every node's disk
# guard trips (MISCONF, all writes refused) and every checker fails.
CHAOS_DATA_TMPFS=${CHAOS_DATA_TMPFS:-}

node_run() { # <i> — create + start node i
  local i=$1
  local extra=()
  # shellcheck disable=SC2206 -- intentional word split of user-provided args
  [ -n "$CHAOS_EXTRA_ARGS" ] && extra=($CHAOS_EXTRA_ARGS)
  if [ "$BACKEND" = docker ]; then
    local caps=()
    [ "$CHAOS_DEBUG" = 1 ] && caps=(--cap-add NET_ADMIN --cap-add SYS_TIME)
    if [ -n "$CHAOS_TMPFS" ]; then
      local ti tsz
      read -r ti tsz <<<"$CHAOS_TMPFS"
      [ "$ti" = "$i" ] && extra+=(--mount "type=tmpfs,destination=/data,tmpfs-size=$tsz")
    elif [ -n "$CHAOS_DATA_TMPFS" ]; then
      extra+=(--tmpfs "/data:size=$CHAOS_DATA_TMPFS")
    fi
    docker run -d --name "chaos-$i" "${caps[@]}" "${extra[@]}" \
      --network "$EDGE_NET" --ip "$(edge_ip "$i")" \
      -p "$(resp_port "$i"):6379" -p "$(metrics_port "$i"):9121" \
      -e MAREKVS_NODE_ID="$i" -e MAREKVS_REPLICAS_N=2 \
      -e MAREKVS_PROTO_WARM_SECS=2 \
      -e MAREKVS_DATA_DIR=/data -e MAREKVS_ADVERTISE_IP="$(mesh_ip "$i")" \
      -e MAREKVS_SEEDS="$(seeds)" -e RUST_LOG=${CHAOS_LOG:-info},chitchat=warn \
      "$IMAGE" >/dev/null
    docker network connect --ip "$(mesh_ip "$i")" "$MESH_NET" "chaos-$i"
  else
    local aseeds="" caps=()
    if [ "$i" != 0 ]; then aseeds="$(apple_ip chaos-0):7946"; fi
    [ "$CHAOS_DEBUG" = 1 ] && caps=(--cap-add CAP_SYS_TIME --cap-add CAP_NET_ADMIN)
    container run -d --name "chaos-$i" "${caps[@]}" "${extra[@]}" \
      -e MAREKVS_NODE_ID="$i" -e MAREKVS_REPLICAS_N=2 \
      -e MAREKVS_PROTO_WARM_SECS=2 \
      -e MAREKVS_DATA_DIR=/data -e MAREKVS_ADVERTISE_IP=auto \
      -e MAREKVS_SEEDS="$aseeds" -e RUST_LOG=${CHAOS_LOG:-info},chitchat=warn \
      "$IMAGE" >/dev/null
  fi
}

wait_ready() { # <i> [tries=100]
  local i=$1 tries=${2:-100} t
  for t in $(seq 1 "$tries"); do
    if rcli "$i" ping 2>/dev/null | grep -q PONG; then return 0; fi
    if [ "$t" = "$tries" ]; then
      echo "node $i never became ready" >&2
      crt logs "chaos-$i" 2>&1 | tail -10 >&2
      return 1
    fi
    sleep 0.4
  done
}

cluster_up() {
  echo "chaos: starting $N-node cluster (backend=$BACKEND, history=$CHAOS_DIR)"
  local i
  if [ "$BACKEND" = docker ]; then
    docker network create --subnet "$MESH_SUBNET" "$MESH_NET" >/dev/null 2>&1 || true
    docker network create --subnet "$EDGE_SUBNET" "$EDGE_NET" >/dev/null 2>&1 || true
    for i in $(seq 0 $((N - 1))); do node_run "$i"; done
  else
    container system start 2>/dev/null || true
    node_run 0
    sleep 2
    for i in $(seq 1 $((N - 1))); do node_run "$i"; done
  fi
  for i in $(seq 0 $((N - 1))); do wait_ready "$i"; done
  echo "chaos: cluster ready"
}

cluster_down() {
  local i
  for i in $(seq 0 9); do
    crt rm -f "chaos-$i" >/dev/null 2>&1 || true
  done
  # Safety sweep: also remove any container still running a marekvs image.
  # An apple `container run` without --name (e.g. an ad-hoc probe) leaves a
  # UUID-named container the chaos-N loop above can't see; without this it
  # lingers forever (a stray debug cluster was found exactly that way).
  if [ "$BACKEND" = docker ]; then
    local stray
    stray=$(docker ps -aq --filter "ancestor=marekvs:debug" --filter "ancestor=marekvs:dev" 2>/dev/null | sort -u)
    [ -n "$stray" ] && docker rm -f $stray >/dev/null 2>&1 || true
    docker network rm "$MESH_NET" "$EDGE_NET" >/dev/null 2>&1 || true
  else
    local id
    for id in $(container ls -a 2>/dev/null | awk '/marekvs:(debug|dev)/ {print $1}'); do
      container rm -f "$id" >/dev/null 2>&1 || true
    done
  fi
}

# ── debug-image helpers ──────────────────────────────────────────────────

# Run a command inside node i (debug image only — scratch has no shell).
nexec() { # <i> <cmd...>
  crt exec "chaos-$1" "${@:2}"
}

require_debug() { # <what>
  if [ "$CHAOS_DEBUG" != 1 ]; then
    echo "ERROR: $1 needs the debug image — rerun with CHAOS_DEBUG=1 (just chaos-debug / chaos-clock)" >&2
    exit 2
  fi
}

# The interface on the MESH subnet inside node i (nodes have two nics on
# docker; tc/iptables must hit the mesh one, matched by address).
mesh_nic() { # <i>
  nexec "$1" sh -c "ip -o -4 addr show | awk '/172\.29\.10\./ {print \$2; exit}'"
}

# ── nemeses (jepsen/src/jepsen/nemesis.clj) ──────────────────────────────

crash() { # <i> — kill -9; container filesystem (and data) survives
  echo "  nemesis: crash node $1 (SIGKILL)"
  crt kill -s KILL "chaos-$1" >/dev/null 2>&1 || true
}

revive() { # <i> — restart a crashed/stopped node
  echo "  nemesis: revive node $1"
  crt start "chaos-$1" >/dev/null
  wait_ready "$1"
}

freeze() { # <i> — SIGSTOP: silent but alive (Jepsen hammer-time)
  echo "  nemesis: freeze node $1 (SIGSTOP)"
  crt kill -s STOP "chaos-$1" >/dev/null
}

thaw() { # <i>
  echo "  nemesis: thaw node $1 (SIGCONT)"
  crt kill -s CONT "chaos-$1" >/dev/null
}

graceful_restart() { # <i> — SIGTERM drain, then start again
  echo "  nemesis: graceful restart node $1"
  crt stop "chaos-$1" >/dev/null
  crt start "chaos-$1" >/dev/null
  wait_ready "$1"
}

partition() { # <i> — cut node i's mesh link; clients still reach it.
  # docker: disconnect the mesh network. apple: each node is a VM on one
  # shared network, so realize the cut as in-VM iptables DROPs against every
  # peer's address (debug image; host/client traffic is unaffected because
  # clients are not peers).
  if [ "$BACKEND" = apple ]; then
    require_debug "partition (apple backend uses in-VM iptables)"
    echo "  nemesis: partition node $1 from the mesh (iptables)"
    local j ip
    for j in $(seq 0 $((N - 1))); do
      [ "$j" = "$1" ] && continue
      ip=$(apple_ip "chaos-$j")
      [ -n "$ip" ] || continue
      nexec "$1" iptables -A INPUT  -s "$ip" -j DROP 2>/dev/null || true
      nexec "$1" iptables -A OUTPUT -d "$ip" -j DROP 2>/dev/null || true
    done
    return 0
  fi
  echo "  nemesis: partition node $1 from the mesh"
  docker network disconnect "$MESH_NET" "chaos-$1"
  # verify it actually took effect (docker desktop can lag)
  for _ in 1 2 3 4 5; do
    docker network inspect "$MESH_NET" 2>/dev/null | grep -q "\"chaos-$1\"" || return 0
    sleep 0.5
  done
  echo "  WARNING: partition of node $1 did not take effect" >&2
}

heal() { # <i> — idempotent: docker's disconnect can lag, so tolerate an
  # endpoint that never left and retry once on transient connect errors.
  if [ "$BACKEND" = apple ]; then
    echo "  nemesis: heal partition of node $1 (iptables flush)"
    nexec "$1" iptables -F 2>/dev/null || true
    return 0
  fi
  echo "  nemesis: heal partition of node $1"
  if docker network inspect "$MESH_NET" 2>/dev/null | grep -q "\"chaos-$1\""; then
    return 0
  fi
  docker network connect --ip "$(mesh_ip "$1")" "$MESH_NET" "chaos-$1" 2>/dev/null || {
    sleep 1
    docker network inspect "$MESH_NET" 2>/dev/null | grep -q "\"chaos-$1\"" ||
      docker network connect --ip "$(mesh_ip "$1")" "$MESH_NET" "chaos-$1"
  }
}

# ── grudge partitions (debug image, iptables) ────────────────────────────
# Realize a Jepsen grudge (tests/chaos/grudge.py) as symmetric iptables DROP
# rules on the MESH subnet: node a drops packets from/to node b's mesh IP,
# both directions, for every cut in the grudge. Clients on the edge net are
# untouched, so writes continue on every side of the split.

# CHAOS_GRUDGE_SEED: shuffle which physical node plays which role in the
# topology (Jepsen shuffles its ring). Unset = the unshuffled layout. The
# seed in use is logged so a failing run can be replayed exactly.
CHAOS_GRUDGE_SEED=${CHAOS_GRUDGE_SEED:-}

grudge_py() { python3 "$(dirname "${BASH_SOURCE[0]}")/grudge.py" "$@"; }

grudge_apply() { # <topology> — halves|bridge|ring, over N nodes
  require_debug "grudge partitions"
  echo "  nemesis: grudge partition ($1) over $N nodes${CHAOS_GRUDGE_SEED:+ (seed $CHAOS_GRUDGE_SEED)}"
  grudge_py --describe "$1" "$N" $CHAOS_GRUDGE_SEED | sed 's/^/    /'
  local a b
  while read -r a b; do
    [ -n "$a" ] || continue
    # a refuses b's mesh address in both directions.
    nexec "$a" iptables -A INPUT  -s "$(mesh_ip "$b")" -j DROP 2>/dev/null || true
    nexec "$a" iptables -A OUTPUT -d "$(mesh_ip "$b")" -j DROP 2>/dev/null || true
  done < <(grudge_py "$1" "$N" $CHAOS_GRUDGE_SEED)
}

# Verify the grudge actually took effect, so a scenario can never pass
# against an unpartitioned cluster: every node holds exactly two DROP rules
# per node it cuts, and on every node one cut peer is unreachable over the
# mesh (ICMP to its mesh address goes unanswered) while one peer it still
# sees answers.
grudge_verify() { # <topology>
  local i want have bad=0 cut seen
  for i in $(seq 0 $((N - 1))); do
    want=$(grudge_py "$1" "$N" $CHAOS_GRUDGE_SEED | awk -v a="$i" '$1 == a' | wc -l | tr -d ' ')
    have=$(nexec "$i" iptables -S 2>/dev/null | grep -c -- '-j DROP' || true)
    if [ "$have" != $((want * 2)) ]; then
      bad=1
      echo "    node $i: $have DROP rules, expected $((want * 2))" >&2
      continue
    fi
    cut=$(grudge_py "$1" "$N" $CHAOS_GRUDGE_SEED | awk -v a="$i" '$1 == a {print $2; exit}')
    seen=$(grudge_py --describe "$1" "$N" $CHAOS_GRUDGE_SEED |
      awk -v a="$i" '$3 == a' | tr -d '[],' | awk -v a="$i" '{for (k = 5; k <= NF; k++) if ($k != a) {print $k; exit}}')
    if [ -n "$cut" ] && nexec "$i" ping -c 1 -W 1 "$(mesh_ip "$cut")" >/dev/null 2>&1; then
      bad=1
      echo "    node $i still reaches cut node $cut over the mesh" >&2
    fi
    if [ -n "$seen" ] && ! nexec "$i" ping -c 2 -W 2 "$(mesh_ip "$seen")" >/dev/null 2>&1; then
      bad=1
      echo "    node $i cannot reach node $seen, which it should still see" >&2
    fi
  done
  chk $bad "grudge $1 in effect on all $N nodes (rule counts + reachability probes)" \
    "the partition was not applied as built — the scenario would be vacuous"
}

grudge_heal() { # flush all grudge rules on every node
  echo "  nemesis: heal grudge partition"
  local i
  for i in $(seq 0 $((N - 1))); do
    nexec "$i" iptables -F 2>/dev/null || true
  done
}

# ── conntrack blackhole (debug image, iptables) ──────────────────────────
# Wedge the ESTABLISHED mesh TCP connections between two nodes without
# closing them: drop mesh-port TCP in both directions on both nodes, but
# leave gossip UDP (7946) untouched. Membership keeps both nodes Active
# while their replication link is silently dead — the exact failure the
# mesh heartbeat exists to detect (phi-accrual can't see it).

blackhole() { # <a> <b>
  require_debug "conntrack blackhole"
  echo "  nemesis: blackhole mesh TCP between node $1 and node $2"
  local a b
  for pair in "$1 $2" "$2 $1"; do
    read -r a b <<<"$pair"
    nexec "$a" iptables -A INPUT  -p tcp -s "$(mesh_ip "$b")" --dport 7373 -j DROP 2>/dev/null || true
    nexec "$a" iptables -A INPUT  -p tcp -s "$(mesh_ip "$b")" --sport 7373 -j DROP 2>/dev/null || true
    nexec "$a" iptables -A OUTPUT -p tcp -d "$(mesh_ip "$b")" --dport 7373 -j DROP 2>/dev/null || true
    nexec "$a" iptables -A OUTPUT -p tcp -d "$(mesh_ip "$b")" --sport 7373 -j DROP 2>/dev/null || true
  done
}

blackhole_heal() { # flush on every node (same rules table as grudge)
  grudge_heal
}

# ── tc-netem packet faults (debug image) ─────────────────────────────────
# Shape the mesh nic of one node. root qdisc, so a second call replaces the
# first; net_clear removes it.

net_netem() { # <i> <netem-args...>
  require_debug "tc-netem packet faults"
  local nic; nic=$(mesh_nic "$1")
  nexec "$1" tc qdisc replace dev "$nic" root netem "${@:2}"
}
net_delay()   { echo "  nemesis: netem delay ${2}ms on node $1";  net_netem "$1" delay "${2}ms" "${3:-0}ms"; }
net_loss()    { echo "  nemesis: netem ${2}% loss on node $1";     net_netem "$1" loss "${2}%"; }
net_corrupt() { echo "  nemesis: netem ${2}% corrupt on node $1";  net_netem "$1" corrupt "${2}%"; }
# Jepsen packet behaviours (jepsen.net): reorder needs a delay to reorder
# against — packets picked by `reorder` jump the 50 ms (±10 ms) queue.
net_reorder() { # <i> [pct=20] [corr=75]
  echo "  nemesis: netem reorder ${2:-20}% (corr ${3:-75}%) behind 50ms±10ms delay on node $1"
  net_netem "$1" delay 50ms 10ms reorder "${2:-20}%" "${3:-75}%"
}
net_duplicate() { # <i> [pct=20] [corr=75]
  echo "  nemesis: netem duplicate ${2:-20}% (corr ${3:-75}%) on node $1"
  net_netem "$1" duplicate "${2:-20}%" "${3:-75}%"
}
net_clear() { # <i>
  echo "  nemesis: clear netem on node $1"
  local nic; nic=$(mesh_nic "$1")
  nexec "$1" tc qdisc del dev "$nic" root 2>/dev/null || true
}
# The netem qdisc on node i's mesh nic must carry <keyword> (reorder,
# duplicate, loss, ...): fails the run when the fault was never installed.
net_verify() { # <i> <keyword>
  local nic q; nic=$(mesh_nic "$1")
  q=$(nexec "$1" tc qdisc show dev "$nic" 2>/dev/null || true)
  case "$q" in
    *netem*"$2"*) chk 0 "netem $2 active on node $1 ($nic: ${q#qdisc })" ;;
    *) chk 1 "netem $2 on node $1" "qdisc on $nic is [$q] — the fault was never applied" ;;
  esac
}

# ── clock faults (debug image, apple backend) ────────────────────────────
# Each apple container is its own VM with its own clock, so `date -s` inside
# node i skews ONLY that node — the vehicle for real HLC clock-skew tests
# (docker shares one VM clock; can't skew a single node). Needs SYS_TIME /
# VM root. The static-musl marekvs binary rules out libfaketime.

# Offsets follow Jepsen's nemesis/time.clj generators (tests/chaos/
# clockdist.py): bumps of ±1.5^(6+U[0,25)) ms — 11 ms to 288 s, log-uniform
# ("exponentially distributed"), random sign; strobes of delta 2^(2+U[0,16))
# ms (4 ms..262 s), period 2^U[0,10) ms (1 ms..1 s), duration U[0,32) s; both
# on random non-empty node subsets. CHAOS_SEED makes the draws reproducible.
CHAOS_SEED=${CHAOS_SEED:-$(date +%s)}
_clock_draws=0
clockdist() { python3 "$(dirname "${BASH_SOURCE[0]}")/clockdist.py" "$@"; }
# A fresh deterministic seed per draw: CHAOS_SEED plus a draw counter.
next_seed() { _clock_draws=$((_clock_draws + 1)); echo $((CHAOS_SEED * 1000 + _clock_draws)); }

host_ms() { # wall clock of the harness host, in ms
  if [ -n "${EPOCHREALTIME:-}" ]; then
    local t=${EPOCHREALTIME/[.,]/}; echo "${t:0:13}"
  else
    perl -MTime::HiRes=time -e 'printf "%d\n", time * 1000'
  fi
}

# Node i's clock minus the host's, in ms, as "offset uncertainty": the node
# is read between two host readings, so the true offset lies within
# ±uncertainty (half the exec round trip) of the reported one.
clock_offset_ms() { # <i>
  local t0 n t1
  t0=$(host_ms)
  n=$(nexec "$1" date +%s%3N 2>/dev/null || echo "")
  t1=$(host_ms)
  [ -n "$n" ] || { echo "? ?"; return 0; }
  echo "$(( n - (t0 + t1) / 2 )) $(( (t1 - t0) / 2 + 1 ))"
}

# Fail the run unless node i's clock sits <expected_ms> from the host (±
# measurement uncertainty + 250 ms of slack). A bump below what the probe can
# resolve is reported, not counted. Scenarios call assert_clock_verified at
# the end: at least one bump must have been measured, so a run where every
# skew was a silent no-op (missing CAP_SYS_TIME, busybox date) fails instead
# of passing vacuously.
CLOCK_VERIFIED=0
assert_skewed() { # <i> <expected_ms>
  local off err
  read -r off err <<<"$(clock_offset_ms "$1")"
  if [ "$off" = "?" ]; then
    chk 1 "clock offset probe on node $1" "could not read the node's clock"
    return 0
  fi
  local tol=$((err + 250)) exp=$2
  local mag=$(( exp < 0 ? -exp : exp )) d=$(( off - exp ))
  d=$(( d < 0 ? -d : d ))
  if [ "$mag" -lt $((2 * tol)) ]; then
    echo "  (clock offset on node $1: ${off}ms ±${err}, expected ${exp}ms — below probe resolution, not counted)"
  elif [ "$d" -le "$tol" ]; then
    CLOCK_VERIFIED=$((CLOCK_VERIFIED + 1))
    chk 0 "clock skew active: node $1 is ${off}ms (±${err}) from true time, expected ${exp}ms"
  else
    chk 1 "clock skew injection on node $1" "offset ${off}ms (±${err}), expected ${exp}ms — the bump did not take (missing CAP_SYS_TIME?); test would be vacuous"
  fi
}

assert_clock_verified() {
  if [ "$CLOCK_VERIFIED" -gt 0 ]; then
    chk 0 "$CLOCK_VERIFIED clock fault(s) measured in effect"
  else
    chk 1 "clock faults" "no bump was ever measured in effect — the scenario ran without skew"
  fi
  CLOCK_VERIFIED=0
}

clock_bump() { # <i> <±ms> — step node i's wall clock by delta milliseconds
  require_debug "clock skew"
  echo "  nemesis: bump node $1 clock by ${2}ms"
  nexec "$1" sh -c "date -s @\$(awk -v t=\$(date +%s.%N) -v d=$2 'BEGIN { printf \"%.3f\", t + d / 1000 }')" >/dev/null 2>&1 ||
    echo "  WARNING: clock bump on node $1 failed (needs SYS_TIME / VM root)" >&2
}

clock_reset() { # <i> — resync node i to the harness host clock (ms)
  echo "  nemesis: reset node $1 clock to true time"
  local t; t=$(host_ms)
  nexec "$1" sh -c "date -s @${t:0:10}.${t:10:3}" >/dev/null 2>&1 || true
}

clock_reset_all() {
  local i
  for i in $(seq 0 $((N - 1))); do clock_reset "$i"; done
}

# Jepsen bump-gen: a random non-empty subset of nodes, each bumped by its own
# exponentially distributed offset. Prints "node ms" per bumped node to
# $CHAOS_DIR/clock.bumps and asserts each measurable one took effect.
# min_ms > 0 redraws offsets until |offset| >= min_ms (used once per
# scenario so the offset check always has a bump it can resolve).
clock_bump_random() { # [min_ms=0]
  local min=${1:-0} nodes i ms
  nodes=$(clockdist subset "$N" "$(next_seed)")
  for i in $nodes; do
    ms=$(clockdist bump "$(next_seed)" "$min")
    echo "$i $ms" >> "$CHAOS_DIR/clock.bumps"
    clock_bump "$i" "$ms"
  done
  for i in $nodes; do
    # expected offset = everything bumped on this node since its last reset
    assert_skewed "$i" "$(clock_expected "$i")"
  done
}

# Sum of bumps on node i since its last reset (clock.bumps; reset lines are
# "i reset").
clock_expected() { # <i>
  awk -v n="$1" '$1 == n { if ($2 == "reset") s = 0; else s += $2 } END { print s + 0 }' "$CHAOS_DIR/clock.bumps"
}

clock_reset_random_all() { # reset every node and record it
  local i
  for i in $(seq 0 $((N - 1))); do
    clock_reset "$i"
    echo "$i reset" >> "$CHAOS_DIR/clock.bumps"
  done
}

# Strobe node i's clock between true time and true time + delta, toggling
# every period ms for duration s (Jepsen strobe-time). The loop runs INSIDE
# the node (one exec, not one per toggle) and steers from /proc/uptime, so
# toggling never accumulates drift; at the end it restores true time. A
# period shorter than one loop iteration (awk + date -s, a few ms) runs as
# fast as the loop allows. The toggle count is written to
# $CHAOS_DIR/strobe.<i> when the loop ends.
# The in-node loop (busybox sh + awk; GNU date from coreutils). Arguments:
# delta_ms period_ms duration_s. Prints the number of clock steps taken.
read -r -d '' STROBE_SH <<'STROBE' || true
delta=$1 period=$2 dur=$3
read up0 _ < /proc/uptime
real0=$(date +%s.%N)
pause=$(awk -v p="$period" 'BEGIN { printf "%.3f", p / 1000 }')
n=0 weird=0
while :; do
  read up _ < /proc/uptime
  el=$(awk -v a="$up" -v b="$up0" 'BEGIN { print a - b }')
  awk -v e="$el" -v d="$dur" 'BEGIN { exit !(e < d) }' || break
  weird=$((1 - weird))
  date -s "@$(awk -v r="$real0" -v e="$el" -v w="$weird" -v d="$delta" \
    'BEGIN { printf "%.3f", r + e + w * d / 1000 }')" >/dev/null 2>&1 && n=$((n + 1))
  sleep "$pause"
done
read up _ < /proc/uptime
date -s "@$(awk -v r="$real0" -v u="$up" -v b="$up0" 'BEGIN { printf "%.3f", r + u - b }')" >/dev/null 2>&1
echo "$n"
STROBE

clock_strobe_run() { # <i> <delta_ms> <period_ms> <duration_s>
  require_debug "clock strobe"
  echo "  nemesis: strobe node $1 clock +${2}ms every ${3}ms for ${4}s"
  nexec "$1" sh -c "$STROBE_SH" strobe "$2" "$3" "$4" > "$CHAOS_DIR/strobe.$1" 2>/dev/null &
}

wipe_node() { # <i> — destroy node incl. its data, boot a fresh replacement
  echo "  nemesis: wipe node $1 (data destroyed) and boot a replacement"
  crt rm -f "chaos-$1" >/dev/null
  node_run "$1"
  wait_ready "$1" 300 # fresh node must bootstrap
}

# ── workloads ────────────────────────────────────────────────────────────
# One writer process per workload (histories are single-writer, so the
# Jepsen read-window bookkeeping needs no locking). Ops rotate across nodes
# so faults always hit active writers.

_pick() { echo $(( $1 % N )); }

# INCR loop with interleaved windowed reads (Jepsen counter workload).
# Files: counter.acked (one line per acked +1), counter.indet,
#        counter.reads (lines "lower value upper").
counter_workload() { # <key> <duration_s>
  local key=$1 dur=$2 t0=$SECONDS n=0
  : > "$CHAOS_DIR/counter.acked"
  : > "$CHAOS_DIR/counter.indet"
  : > "$CHAOS_DIR/counter.reads"
  while [ $((SECONDS - t0)) -lt "$dur" ]; do
    local i; i=$(_pick $n); n=$((n + 1))
    local out
    out=$(rcli "$i" -t 2 incr "$key" 2>/dev/null || true)
    case "$out" in
      ''|*[!0-9]*) echo "n$i $out" >> "$CHAOS_DIR/counter.indet" ;;
      *) echo "n$i $out" >> "$CHAOS_DIR/counter.acked" ;;
    esac
    if [ $((n % 20)) = 0 ]; then
      # windowed read: lower at invoke, upper at completion (checker.clj:832)
      local lower value upper ri
      lower=$(wc -l < "$CHAOS_DIR/counter.acked" | tr -d ' ')
      ri=$(_pick $((n / 20)))
      value=$(rcli "$ri" -t 2 get "$key" 2>/dev/null || true)
      upper=$(( $(wc -l < "$CHAOS_DIR/counter.acked" | tr -d ' ') \
              + $(wc -l < "$CHAOS_DIR/counter.indet" | tr -d ' ') ))
      case "$value" in
        ''|*[!0-9]*) : ;; # nil / error / non-numeric: skip this read
        *) echo "$lower $value $upper n$ri" >> "$CHAOS_DIR/counter.reads" ;;
      esac
    fi
  done
}

# SADD of unique elements (Jepsen set workload).
set_workload() { # <key> <duration_s>
  local key=$1 dur=$2 t0=$SECONDS n=0
  : > "$CHAOS_DIR/set.acked"
  : > "$CHAOS_DIR/set.indet"
  while [ $((SECONDS - t0)) -lt "$dur" ]; do
    local i el; i=$(_pick $n); el="el-$n"; n=$((n + 1))
    local out
    out=$(rcli "$i" -t 2 sadd "$key" "$el" 2>/dev/null || true)
    case "$out" in
      ''|*[!0-9]*) echo "$el n$i" >> "$CHAOS_DIR/set.indet" ;;
      *) echo "$el n$i" >> "$CHAOS_DIR/set.acked" ;;
    esac
  done
}

# LWW SET churn (convergence fuel — checked only for total convergence).
register_workload() { # <key> <duration_s>
  local key=$1 dur=$2 t0=$SECONDS n=0
  while [ $((SECONDS - t0)) -lt "$dur" ]; do
    rcli "$(_pick $n)" -t 2 set "$key" "val-$n" >/dev/null 2>&1 || true
    n=$((n + 1))
  done
}

# ── checkers ─────────────────────────────────────────────────────────────

fail=0
chk() { # <ok?> <desc> [detail]
  if [ "$1" = 0 ]; then echo "  ok: $2"; else echo "  FAIL: $2 — ${3:-}"; fail=1; fi
}

# Counter acceptance, adapted to AP semantics the way Jepsen's set-full
# adapts with :linearizable? false — staleness is legal, loss is not:
# (a) mid-run reads assert only the UPPER bound (value <= acked+indet at
#     completion — more increments than were ever sent = invented state);
#     reads below `lower` are bounded staleness on a replica and are
#     reported as a distribution, not failed;
# (b) the FINAL read must satisfy the full Jepsen window
#     [acked, acked+indet] on EVERY node — checked with a convergence
#     retry (AE may still be repairing right after the last fault heals).
check_counter() { # <key> [converge_timeout=45]
  local acked indet timeout=${2:-45}
  acked=$(wc -l < "$CHAOS_DIR/counter.acked" | tr -d ' ')
  indet=$(wc -l < "$CHAOS_DIR/counter.indet" | tr -d ' ')

  local total_reads invented stale max_lag
  total_reads=$(wc -l < "$CHAOS_DIR/counter.reads" | tr -d ' ')
  invented=$(awk '$2 > $3' "$CHAOS_DIR/counter.reads" | wc -l | tr -d ' ')
  stale=$(awk '$2 < $1' "$CHAOS_DIR/counter.reads" | wc -l | tr -d ' ')
  max_lag=$(awk '$2 < $1 { d = $1 - $2; if (d > m) m = d } END { print m + 0 }' "$CHAOS_DIR/counter.reads")
  if [ "$invented" = 0 ]; then
    chk 0 "counter: no invented increments in $total_reads mid-run reads ($stale stale reads, max lag $max_lag — legal AP staleness)"
  else
    chk 1 "counter mid-run reads" "$invented of $total_reads ABOVE upper bound (invented increments); worst: $(awk '$2 > $3' "$CHAOS_DIR/counter.reads" | head -1)"
  fi

  local deadline=$((SECONDS + timeout)) i v ok
  while :; do
    ok=1
    for i in $(seq 0 $((N - 1))); do
      v=$(rcli "$i" get "$1" 2>/dev/null || true)
      case "$v" in ''|*[!0-9]*) ok=0; break ;; esac
      { [ "$v" -ge "$acked" ] && [ "$v" -le $((acked + indet)) ]; } || { ok=0; break; }
    done
    [ "$ok" = 1 ] && break
    [ $SECONDS -lt "$deadline" ] || break
    sleep 1
  done
  for i in $(seq 0 $((N - 1))); do
    v=$(rcli "$i" get "$1" 2>/dev/null || true)
    if [ -z "$v" ]; then
      chk 1 "counter final on node $i" "unreadable"
    elif [ "$v" -ge "$acked" ] && [ "$v" -le $((acked + indet)) ]; then
      chk 0 "counter final on node $i: $v in [$acked, $((acked + indet))]"
    elif [ "$v" -lt "$acked" ]; then
      chk 1 "counter final on node $i" "$v < acked $acked after ${timeout}s: $((acked - v)) acked increments LOST"
    else
      chk 1 "counter final on node $i" "$v > acked+indet $((acked + indet)): $((v - acked - indet)) increments INVENTED (double-merge?)"
    fi
  done
}

# Set acceptance: lost / phantom / duplicate per node (checker.clj:324 +
# the set-full duplicate rule), with a convergence retry — an element
# missing on one node right after heal is AE lag (legal staleness); LOST
# means it never arrives within the timeout.
check_set() { # <key> [converge_timeout=45]
  local timeout=${2:-45}
  awk '{print $1}' "$CHAOS_DIR/set.acked" | sort -u > "$CHAOS_DIR/set.acked.sorted"
  awk '{print $1}' "$CHAOS_DIR/set.acked" "$CHAOS_DIR/set.indet" | sort -u > "$CHAOS_DIR/set.legal.sorted"
  local total i
  total=$(wc -l < "$CHAOS_DIR/set.acked.sorted" | tr -d ' ')

  _set_node_ok() { # <i> — 0 iff node i currently satisfies the checker
    rcli "$1" smembers "$2" 2>/dev/null > "$CHAOS_DIR/set.read.$1.raw"
    sort "$CHAOS_DIR/set.read.$1.raw" > "$CHAOS_DIR/set.read.$1"
    sort -u "$CHAOS_DIR/set.read.$1" > "$CHAOS_DIR/set.read.$1.uniq"
    lost=$(comm -23 "$CHAOS_DIR/set.acked.sorted" "$CHAOS_DIR/set.read.$1.uniq" | wc -l | tr -d ' ')
    phantom=$(comm -13 "$CHAOS_DIR/set.legal.sorted" "$CHAOS_DIR/set.read.$1.uniq" | wc -l | tr -d ' ')
    dups=$(uniq -d "$CHAOS_DIR/set.read.$1" | wc -l | tr -d ' ')
    [ "$lost" = 0 ] && [ "$phantom" = 0 ] && [ "$dups" = 0 ]
  }

  local deadline=$((SECONDS + timeout)) all_ok lost phantom dups
  while :; do
    all_ok=1
    for i in $(seq 0 $((N - 1))); do
      _set_node_ok "$i" "$1" || { all_ok=0; break; }
    done
    [ "$all_ok" = 1 ] && break
    [ $SECONDS -lt "$deadline" ] || break
    sleep 1
  done
  for i in $(seq 0 $((N - 1))); do
    if _set_node_ok "$i" "$1"; then
      chk 0 "set on node $i: all $total acked elements present, no phantoms, no duplicates"
    else
      chk 1 "set on node $i" "$lost acked LOST after ${timeout}s (first: $(comm -23 "$CHAOS_DIR/set.acked.sorted" "$CHAOS_DIR/set.read.$i.uniq" | head -1)), $phantom PHANTOM, $dups DUPLICATED"
      local el
      comm -23 "$CHAOS_DIR/set.acked.sorted" "$CHAOS_DIR/set.read.$i.uniq" | head -8 | while read -r el; do
        local origin present="" j
        origin=$(awk -v e="$el" '$1 == e {print $2; exit}' "$CHAOS_DIR/set.acked")
        for j in $(seq 0 $((N - 1))); do
          present+="n$j=$(rcli "$j" sismember "$1" "$el" 2>/dev/null || echo '?') "
        done
        echo "    post-mortem: $el acked-by $origin, present: $present"
      done
    fi
  done
}

# All nodes converge to the identical reply for <cli-args...>.
check_converged() { # <desc> <timeout_s> <cli-args...>
  local desc=$1 timeout=$2; shift 2
  local deadline=$((SECONDS + timeout)) v0 vi i all_same
  while [ $SECONDS -lt "$deadline" ]; do
    v0=$(rcli 0 "$@" 2>/dev/null || echo "?0")
    all_same=1
    for i in $(seq 1 $((N - 1))); do
      vi=$(rcli "$i" "$@" 2>/dev/null || echo "?$i")
      [ "$vi" = "$v0" ] || { all_same=0; break; }
    done
    if [ "$all_same" = 1 ] && [ "$v0" != "?0" ]; then
      chk 0 "$desc converged on all nodes"
      return 0
    fi
    sleep 0.5
  done
  chk 1 "$desc" "no total convergence within ${timeout}s (node0=[$v0] node$i=[${vi:-}])"
  return 0
}

# Set convergence with order-insensitive comparison (SMEMBERS order is
# arbitrary). expected="" waits for the set to be empty everywhere.
check_set_converged() { # <desc> <key> <timeout_s> [expected space-joined sorted members]
  local desc=$1 key=$2 timeout=$3 expected=${4-__any__}
  local deadline=$((SECONDS + timeout)) v0 vi i all_same
  while [ $SECONDS -lt "$deadline" ]; do
    v0=$(rcli 0 smembers "$key" 2>/dev/null | sort | tr '\n' ' ' | sed 's/ *$//')
    all_same=1
    for i in $(seq 1 $((N - 1))); do
      vi=$(rcli "$i" smembers "$key" 2>/dev/null | sort | tr '\n' ' ' | sed 's/ *$//')
      [ "$vi" = "$v0" ] || { all_same=0; break; }
    done
    if [ "$all_same" = 1 ]; then
      if [ "$expected" = "__any__" ] || [ "$v0" = "$expected" ]; then
        chk 0 "$desc converged on all nodes [$v0]"
        return 0
      fi
    fi
    sleep 0.5
  done
  chk 1 "$desc" "no convergence to [${expected}] within ${timeout}s (node0=[$v0])"
  return 0
}

# Post-mortem: dump every node's logs into the history dir.
capture_logs() { # <label>
  local i
  for i in $(seq 0 $((N))); do
    crt logs "chaos-$i" > "$CHAOS_DIR/logs.$1.node$i" 2>&1 || true
  done
  echo "  (node logs captured to $CHAOS_DIR/logs.$1.*)"
}

# One unlabeled prometheus metric from node i ("" when absent/unreachable).
metric_value() { # <i> <metric_name>
  metrics "$1" | awk -v m="$2" '$1 == m {print $2; exit}'
}

# Every node's underreplicated gauge must return to 0 after faults — this
# is the operator's scale-safety signal.
check_replication_healed() { # <timeout_s>
  local deadline=$((SECONDS + $1)) worst i u
  while [ $SECONDS -lt "$deadline" ]; do
    worst=0
    for i in $(seq 0 $((N - 1))); do
      u=$(metrics "$i" | awk '/^marekvs_cluster_underreplicated_partitions/ {print $2}')
      [ -n "$u" ] || u=99999
      [ "$u" -gt "$worst" ] && worst=$u
    done
    if [ "$worst" = 0 ]; then
      chk 0 "underreplicated_partitions back to 0 on all nodes"
      return 0
    fi
    sleep 1
  done
  chk 1 "replication heal" "underreplicated_partitions stuck at $worst after $1s"
  return 0
}
