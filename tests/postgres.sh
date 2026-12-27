#!/usr/bin/env bash
# PostgreSQL change streaming against a real PostgreSQL.
#
# Usage: PG_BIN=/usr/lib/postgresql/19/bin tests/postgres.sh <suite> [binary]
#   core      3 nodes: copy, filters, column lists, key changes, TOAST,
#             truncate, read-only on every node and write path, bad setups
#   flush     1 node: on_flush modes, during a copy and across a restart,
#             PG.DROP, PG.RESYNC
#   chaos     3 nodes: consumer killed mid-stream (with a successor whose
#             clock runs behind), lost slot, PostgreSQL restart
#   failover  1 node: PostgreSQL primary replaced by its standby
#
# Suites are independent and use their own ports (from PORT, by default one
# range per suite), so they can run at the same time. PSQL names the psql to
# use when it is not in PG_BIN. Everything lives in a temporary directory under
# TMP_BASE (default /tmp; keep it short, PostgreSQL puts its socket there).
set -euo pipefail
cd "$(dirname "$0")/.."

SUITE=${1:?usage: postgres.sh core|flush|chaos|failover [binary]}
BIN=${2:-target/debug/marekvs-server}
PG_BIN=${PG_BIN:?set PG_BIN to the directory of initdb and pg_ctl}
PSQL=${PSQL:-$PG_BIN/psql}
case $SUITE in
  core) PORT=${PORT:-21000} ;;
  flush) PORT=${PORT:-21100} ;;
  chaos) PORT=${PORT:-21200} ;;
  failover) PORT=${PORT:-21300} ;;
  *) echo "unknown suite $SUITE" >&2; exit 2 ;;
esac
PGPORT=$((PORT + 90))
DIR=$(mktemp -d "${TMP_BASE:-/tmp}/mkpg.XXXXXX")
NODES=()
PG_DIRS=()
VERSION=$("$PG_BIN/postgres" --version | sed 's/[^0-9]*\([0-9]*\).*/\1/')

cleanup() {
  local rc=$?
  set +e
  for p in ${NODES[@]+"${NODES[@]}"}; do [ -n "$p" ] && kill -9 "$p" 2>/dev/null; done
  for d in ${PG_DIRS[@]+"${PG_DIRS[@]}"}; do
    "$PG_BIN/pg_ctl" -D "$d" -m immediate -w stop >/dev/null 2>&1
  done
  if [ $rc -ne 0 ] && [ -n "${KEEP_LOGS:-}" ]; then
    mkdir -p "$KEEP_LOGS" && cp "$DIR"/*.log "$DIR"/*.toml "$KEEP_LOGS/" 2>/dev/null
  fi
  rm -rf "$DIR"
  exit $rc
}
trap cleanup EXIT

fail() { echo "FAIL [$SUITE pg$VERSION]: $*" >&2; exit 1; }
ok() { echo "ok   [$SUITE pg$VERSION] $* (${SECONDS}s)"; }
# eq <what> <expected> <command...>: now
eq() {
  local what=$1 want=$2 got; shift 2
  got=$("$@" 2>&1) || true
  [ "$got" = "$want" ] || fail "$what: expected '$want', got '$got'"
}
# until_eq <what> <expected> <command...>: within LIMIT seconds (90)
until_eq() {
  local what=$1 want=$2 got="" end=$((SECONDS + ${LIMIT:-90})); shift 2
  while [ $SECONDS -lt $end ]; do
    got=$("$@" 2>&1) || true
    [ "$got" = "$want" ] && return 0
    sleep 0.2
  done
  fail "$what: expected '$want', got '$got' $(sample_diff)"
}
has() { local n=$1; shift; "$@" 2>&1 | grep -c -- "$n" || true; }

# --- PostgreSQL ---------------------------------------------------------
pg_new() { # <dir>
  "$PG_BIN/initdb" -D "$1" -U postgres -A trust -E UTF8 --no-locale >/dev/null
  cat >>"$1/postgresql.conf" <<C
port = $PGPORT
listen_addresses = '127.0.0.1'
unix_socket_directories = '$DIR'
fsync = off
C
  [ "$VERSION" -ge 19 ] || echo "wal_level = logical" >>"$1/postgresql.conf"
}
pg_start() {
  PG_DIRS+=("$1")
  "$PG_BIN/pg_ctl" -D "$1" -l "$1.log" -w start >/dev/null || { cat "$1.log"; fail "PostgreSQL"; }
}
pg_stop() { "$PG_BIN/pg_ctl" -D "$1" -m fast -w stop >/dev/null; }
sql() { "$PSQL" -h 127.0.0.1 -p "${SQLPORT:-$PGPORT}" -U postgres -qAtX -v ON_ERROR_STOP=1 -c "$1"; }

# --- marekvs ------------------------------------------------------------
source_toml() { # <name> [extra lines]
  printf '[[source]]\nname = "%s"\nhost = "127.0.0.1"\nport = %s\nuser = "postgres"\ndatabase = "postgres"\ntls = "disable"\n%s\n' \
    "$1" "$PGPORT" "${2:-}"
}
start_node() { # <i> <cluster size> [env...]
  local i=$1 n=$2 seeds="" j; shift 2
  if [ "$n" -gt 1 ]; then
    for ((j = 0; j < n; j++)); do seeds+="127.0.0.1:$((PORT + 20 + j)),"; done
  fi
  env "$@" MAREKVS_NODE_ID="$i" MAREKVS_DATA_DIR="$DIR/n$i" \
    MAREKVS_RESP_ADDR="127.0.0.1:$((PORT + i))" \
    MAREKVS_MESH_ADDR="127.0.0.1:$((PORT + 10 + i))" \
    MAREKVS_GOSSIP_ADDR="127.0.0.1:$((PORT + 20 + i))" \
    MAREKVS_METRICS_ADDR="127.0.0.1:$((PORT + 30 + i))" \
    MAREKVS_ADVERTISE_IP=127.0.0.1 MAREKVS_SEEDS="${seeds%,}" \
    MAREKVS_REPLICAS_N=$((n > 1 ? 2 : 1)) MAREKVS_PG_CONFIG="$DIR/pg.toml" \
    RUST_LOG=info,chitchat=warn "$BIN" >>"$DIR/n$i.log" 2>&1 &
  NODES[i]=$!
}
stop_node() { # <i> [signal]
  kill "-${2:-9}" "${NODES[$1]}"
  wait "${NODES[$1]}" 2>/dev/null || true
  NODES[$1]=""
}
kv() { local i=$1; shift; redis-cli -p $((PORT + i)) "$@"; }
status() { kv "$1" PG.STATUS | paste -sd' ' -; }
phase() { # <node> <source>
  kv "$1" INFO postgres | tr -d '\r' | sed -n "s/^pg_source_$2:phase=\([a-z]*\),.*/\1/p"
}
consumer() { # <source>: node that streams it
  local i
  for i in 0 1 2; do
    [ -n "${NODES[i]:-}" ] || continue
    kv "$i" INFO postgres | grep -q "^pg_source_$1:.*connected_here=1" && echo "$i" && return
  done
  echo none
}
# Killing a node that has not finished its first join keeps it out of service
# until it has, which is not what these suites test.
joined() { curl -s "127.0.0.1:$((PORT + 30 + $1))/metrics" | sed -n 's/^marekvs_join_gate_pending_pids //p'; }
streaming() { [ "$(consumer "$1")" != none ] && echo yes || echo no; }
sample_diff() { # what table_diff last compared
  [ -s "$DIR/got" ] && paste "$DIR/want" "$DIR/got" | awk -F'\t' '$3 != $4' | head -4 | tr '\n\t' '; '
}
# table_diff <node> <sql printing "key<TAB>field<TAB>value">: prints 0 if equal
table_diff() {
  sql "$2" | tr '|' '\t' >"$DIR/want"
  awk -F'\t' '{print "HGET " $1 " " $2}' "$DIR/want" | kv "$1" >"$DIR/got"
  cut -f3 "$DIR/want" | diff - "$DIR/got" | grep -c '^[<>]' || true
}

# ------------------------------------------------------------------------
core() {
  pg_new "$DIR/pg"; pg_start "$DIR/pg"
  sql "
    CREATE TABLE users(id bigint PRIMARY KEY, name text, email text, secret text, bio text);
    ALTER TABLE users ALTER bio SET STORAGE EXTERNAL;
    INSERT INTO users SELECT g, 'n' || g, NULL, 's', NULL FROM generate_series(1, 3000) g;
    CREATE TABLE notes(id int PRIMARY KEY, ok bool, n int, f float8, d numeric, j jsonb, t timestamptz, body text);
    ALTER TABLE notes ALTER body SET STORAGE EXTERNAL;
    INSERT INTO notes VALUES (1, true, 5, 1.5, 1.10, '{\"a\":[1,2]}', '2026-01-02 03:04:05+02', NULL);
    CREATE TABLE parts(region text, id int, qty int, PRIMARY KEY(region, id)) PARTITION BY LIST(region);
    CREATE TABLE parts_eu PARTITION OF parts FOR VALUES IN ('eu');
    CREATE TABLE parts_us PARTITION OF parts FOR VALUES IN ('us');
    INSERT INTO parts SELECT r, g, g FROM generate_series(1, 50) g, unnest(array['eu','us']) r;
    CREATE TABLE jobs(id int PRIMARY KEY, state text, big text);
    ALTER TABLE jobs ALTER big SET STORAGE EXTERNAL;
    ALTER TABLE jobs REPLICA IDENTITY FULL;
    INSERT INTO jobs VALUES (1, 'open', NULL), (2, 'done', NULL);
    CREATE TABLE trouble(id int PRIMARY KEY, state text);
    INSERT INTO trouble VALUES (1, 'a');
    CREATE TABLE ext(id int PRIMARY KEY, a text, b text);
    INSERT INTO ext VALUES (1, 'x', 'y'), (9, 'x', 'y');
    CREATE PUBLICATION ext_pub FOR TABLE ext (id, a) WHERE (id < 5) WITH (publish_via_partition_root = true);" >/dev/null
  sql "SELECT pg_create_logical_replication_slot('ext_slot', 'pgoutput')" >/dev/null
  {
    source_toml shop
    cat <<'C'
[[source.table]]
table = "users"
columns = ["id", "name", "email", "bio"]
where = "id > 10"
key = "user:{id}"
[[source.table]]
table = "public.notes"
key = "note:{id}"
format = "json"
[[source.table]]
table = "parts"
key = "part:{{{region}}}:{id}"
[[source.table]]
table = "jobs"
where = "state = 'open'"
key = "job:{id}"
C
    source_toml bad
    printf '[[source.table]]\ntable = "trouble"\nwhere = "state = '"'a'"'"\nkey = "trouble:{id}"\n'
    source_toml ext $'setup = "external"\npublication = "ext_pub"\nslot = "ext_slot"'
    printf '[[source.table]]\ntable = "ext"\nkey = "ext:{id}"\n'
  } >"$DIR/pg.toml"
  for i in 0 1 2; do start_node $i 3; done
  until_eq "shop streams" yes streaming shop
  until_eq "ext streams" yes streaming ext

  for i in 0 1 2; do
    until_eq "copy on node $i" 0 table_diff $i "SELECT 'user:'||id, 'name', name FROM users WHERE id > 10 ORDER BY id"
    until_eq "partitions on node $i" 0 table_diff $i "SELECT 'part:{'||region||'}:'||id, 'qty', qty FROM parts"
  done
  eq "filtered row" 0 kv 0 EXISTS user:10
  eq "unlisted column" "" kv 1 HGET user:11 secret
  eq "NULL is absent" 0 kv 2 HEXISTS user:11 email
  eq "identity full filter" "1 0" bash -c "echo \$(redis-cli -p $PORT EXISTS job:1) \$(redis-cli -p $PORT EXISTS job:2)"
  eq "json types" '{"body":null,"d":"1.10","f":1.5,"id":1,"j":{"a":[1,2]},"n":5,"ok":true,"t":"2026-01-02 01:04:05+00"}' \
    bash -c "redis-cli -p $PORT JSON.GET note:1 | tr -d '\n' | python3 -c 'import json,sys; print(json.dumps(json.loads(sys.stdin.read()), sort_keys=True, separators=(\",\",\":\")))'"
  eq "external list and filter" "1 a id x" bash -c "redis-cli -p $PORT HGETALL ext:1 | sort | paste -sd' ' -"
  eq "external filter" 0 kv 0 EXISTS ext:9
  ok "initial copy, column lists, filters, partitions, types"

  local c; c=$(consumer shop)
  sql "UPDATE users SET name = 'new', email = 'e@x' WHERE id = 11;
       INSERT INTO users VALUES (5000, 'late', 'l@x', 's', NULL), (4, 'low', NULL, NULL, NULL) ON CONFLICT DO NOTHING;
       DELETE FROM users WHERE id = 12;
       UPDATE users SET id = 6000 WHERE id = 13;
       UPDATE users SET id = 5 + 2000000 WHERE id = 5;
       UPDATE users SET id = -14 WHERE id = 14;
       UPDATE jobs SET state = 'done' WHERE id = 1;
       UPDATE jobs SET state = 'open' WHERE id = 2;
       UPDATE parts SET qty = 777 WHERE id = 1;"
  for i in 0 1 2; do
    until_eq "last change on node $i" 777 kv $i HGET 'part:{us}:1' qty
    until_eq "update on node $i" new kv $i HGET user:11 name
    until_eq "insert on node $i" late kv $i HGET user:5000 name
    until_eq "delete on node $i" 0 kv $i EXISTS user:12
    until_eq "key change, old, node $i" 0 kv $i EXISTS user:13
    until_eq "key change, new, node $i" n13 kv $i HGET user:6000 name
    until_eq "into the filter, node $i" n5 kv $i HGET user:2000005 name
    until_eq "out of the filter, node $i" 0 kv $i EXISTS user:14 user:-14
    until_eq "full identity filter, node $i" 1 kv $i EXISTS job:1 job:2
  done
  sql "UPDATE users SET email = NULL WHERE id = 11"
  until_eq "NULL removes the field" 0 kv 0 HEXISTS user:11 email
  ok "insert, update, delete, key change, filter moves"

  sql "UPDATE users SET bio = repeat('b', 20000) WHERE id = 20;
       UPDATE notes SET body = repeat('c', 20000) WHERE id = 1;
       UPDATE jobs SET big = repeat('d', 20000) WHERE id = 2;"
  until_eq "toasted value" 20000 kv 0 HSTRLEN user:20 bio
  sql "UPDATE users SET name = 'toast' WHERE id = 20;
       UPDATE users SET id = 7020 WHERE id = 20;
       UPDATE notes SET n = 6 WHERE id = 1;
       UPDATE jobs SET id = 3 WHERE id = 2;"
  for i in 0 1 2; do
    until_eq "json patch $i" 6 kv $i JSON.GET note:1 .n
    eq "json keeps the toasted value $i" 20000 bash -c "redis-cli -p $((PORT + i)) JSON.GET note:1 .body | tr -d '\"\n' | wc -c | tr -d ' '"
    eq "json keeps other types $i" '[1,2]' kv $i JSON.GET note:1 .j.a
    until_eq "toasted value moves $i" 20000 kv $i HSTRLEN user:7020 bio
    until_eq "with the new field $i" toast kv $i HGET user:7020 name
    until_eq "toasted value from full identity $i" 20000 kv $i HSTRLEN job:3 big
  done
  ok "unchanged TOAST values"

  for i in 0 1 2; do
    for cmd in "SET user:11 x" "HSET user:11 name x" "HDEL user:11 name" "DEL user:11" "UNLINK a user:11" \
      "EXPIRE user:11 9" "RENAME user:11 y" "MSET a 1 user:new 2" "JSON.SET note:1 $ 1" "SADD user:new 1" \
      "SUNIONSTORE user:new a b" "INCR part:{x" "EXPIREMEMBER user:11 name 5" "PROTO.SET job:7 x"; do
      eq "'$cmd' on node $i" 1 has "READONLY key is replicated from PostgreSQL source 'shop'" kv $i $cmd
    done
    eq "script on node $i" 1 has READONLY kv $i EVAL "return redis.call('SET', KEYS[1], 'x')" 1 user:11
    eq "MULTI on node $i" 1 has READONLY bash -c "printf 'MULTI\nSET user:11 x\nEXEC\n' | redis-cli -p $((PORT + i))"
    kv $i SET plain:$i 1 >/dev/null
    eq "RENAME into, node $i" 1 has READONLY kv $i RENAME plain:$i user:9
    eq "COPY into, node $i" 1 has READONLY kv $i COPY plain:$i user:9
    eq "COPY out of, node $i" 1 kv $i COPY user:11 mine:$i
    eq "other keys stay writable, node $i" OK kv $i SET users:$i 1
    eq "row untouched, node $i" new kv $i HGET user:11 name
  done
  ok "read-only on every node and write path"

  sql "TRUNCATE parts; INSERT INTO parts VALUES ('eu', 1, 1);"
  for i in 0 1 2; do
    until_eq "truncate on node $i" "0 1" bash -c "echo \$(redis-cli -p $((PORT + i)) EXISTS 'part:{eu}:2' 'part:{us}:1') \$(redis-cli -p $((PORT + i)) HGET 'part:{eu}:1' qty)"
  done
  ok "truncate"

  eq "phase" streaming phase 0 shop
  until_eq "confirmed to PostgreSQL" t sql "SELECT confirmed_flush_lsn >= '$(sql 'SELECT pg_current_wal_lsn()')'::pg_lsn FROM pg_replication_slots WHERE slot_name = 'marekvs_shop'"
  eq "failover slot" t sql "SELECT failover FROM pg_replication_slots WHERE slot_name = 'marekvs_shop'"
  eq "one consumer" 1 sql "SELECT count(*) FROM pg_stat_replication WHERE application_name = 'marekvs-shop' AND state = 'streaming'"
  eq "metrics" 1 bash -c "curl -s 127.0.0.1:$((PORT + 30 + c))/metrics | grep -c 'marekvs_pg_connected{source=\"shop\"} 1'"
  eq "plan" 1 has 'CREATE PUBLICATION "marekvs_shop" FOR TABLE ONLY "public"."users" ("id", "name", "email", "bio") WHERE (id > 10)' kv 0 PG.PLAN shop
  until_eq "bad filter is reported" 1 has "uses 'state', which is not part of the replica identity" status 1
  eq "and leaves no publication" 0 sql "SELECT count(*) FROM pg_publication WHERE pubname = 'marekvs_bad'"
  sql "UPDATE trouble SET state = 'b'"
  eq "unlimited WAL is warned about" 1 has "max_slot_wal_keep_size is unlimited" status 2
  ok "status, plan, metrics, confirmation, rejected setup"
}

# ------------------------------------------------------------------------
rows_left() { # <prefix>
  { seq 1 2000; seq 10000 90000; } | sed "s/^/$1:/" | xargs -n 2000 redis-cli -p "$PORT" EXISTS | awk '{n += $1} END {print n}'
}
flush() {
  pg_new "$DIR/pg"; pg_start "$DIR/pg"
  local s
  : >"$DIR/pg.toml"
  for s in skip clear drop; do
    sql "CREATE TABLE t_$s(id int PRIMARY KEY, v text, big text);
         ALTER TABLE t_$s ALTER big SET STORAGE EXTERNAL;
         INSERT INTO t_$s SELECT g, 'v' || g, CASE WHEN g = 7 THEN repeat('x', 9000) END FROM generate_series(1, 2000) g;"
    source_toml $s "on_flush = \"$s\"" >>"$DIR/pg.toml"
    printf '[[source.table]]\ntable = "t_%s"\nkey = "%s:{id}"\n' $s $s >>"$DIR/pg.toml"
  done
  start_node 0 1
  for s in skip clear drop; do
    until_eq "$s copied" v2000 kv 0 HGET $s:2000 v
    until_eq "$s streams" yes streaming $s
  done
  kv 0 SET other 1 >/dev/null
  eq "FLUSHALL" OK kv 0 FLUSHALL
  eq "other keys go" 0 kv 0 EXISTS other
  eq "skip keeps the rows" v7 kv 0 HGET skip:7 v
  until_eq "clear removes the rows" 0 kv 0 EXISTS clear:7 clear:2000
  until_eq "drop removes the rows" 0 kv 0 EXISTS drop:7 drop:2000
  until_eq "drop ends" dropped phase 0 drop
  eq "slot and publication are gone" 0 sql "SELECT (SELECT count(*) FROM pg_replication_slots WHERE slot_name = 'marekvs_drop') + (SELECT count(*) FROM pg_publication WHERE pubname = 'marekvs_drop')"
  eq "dropped keys are writable" OK kv 0 SET drop:7 mine
  eq "cleared keys are not" 1 has READONLY kv 0 SET clear:7 mine
  sql "UPDATE t_skip SET v = 'up' WHERE id = 7; UPDATE t_clear SET v = 'up' WHERE id = 7; UPDATE t_drop SET v = 'up' WHERE id = 7"
  until_eq "skip still replicates" up kv 0 HGET skip:7 v
  until_eq "clear still replicates" up kv 0 HGET clear:7 v
  eq "a returning row is complete" 9000 kv 0 HSTRLEN clear:7 big
  eq "only the changed row returned" 0 kv 0 EXISTS clear:8
  kv 0 PG.RESYNC clear >/dev/null
  until_eq "PG.RESYNC brings all back" v2000 kv 0 HGET clear:2000 v
  ok "on_flush skip, clear, drop"

  stop_node 0 TERM
  start_node 0 1
  until_eq "clear streams again" yes streaming clear
  sleep 3
  eq "a restart keeps the drop" dropped phase 0 drop
  eq "and the client's key" mine kv 0 GET drop:7
  eq "no slot was made" 0 sql "SELECT count(*) FROM pg_replication_slots WHERE slot_name = 'marekvs_drop'"
  kv 0 PG.RESYNC drop >/dev/null
  until_eq "PG.RESYNC turns it on again" up kv 0 HGET drop:7 v
  until_eq "and it streams" yes streaming drop
  eq "read-only again" 1 has READONLY kv 0 SET drop:7 mine
  ok "drop survives a restart, PG.RESYNC reverts it"

  eq "PG.DROP" OK kv 0 PG.DROP skip
  until_eq "PG.DROP ends" dropped phase 0 skip
  eq "rows stay" v8 kv 0 HGET skip:8 v
  eq "and are writable" 0 kv 0 HSET skip:8 v mine
  eq "unknown source" 1 has "no PostgreSQL source 'nope'" kv 0 PG.DROP nope
  ok "PG.DROP"

  # During the initial copy: enough rows that the copy takes a while.
  sql "INSERT INTO t_clear SELECT g, 'w', NULL FROM generate_series(10000, 90000) g;
       INSERT INTO t_drop SELECT g, 'w', NULL FROM generate_series(10000, 90000) g;" 
  until_eq "inserts arrive" w kv 0 HGET clear:90000 v
  until_eq "inserts arrive" w kv 0 HGET drop:90000 v
  kv 0 PG.RESYNC clear >/dev/null; kv 0 PG.RESYNC drop >/dev/null
  until_eq "copying" copying phase 0 drop
  eq "FLUSHALL while copying" OK kv 0 FLUSHALL
  until_eq "drop ends" dropped phase 0 drop
  until_eq "drop leaves nothing" 0 rows_left drop
  eq "KEYS agrees" "" kv 0 KEYS 'drop:*'
  eq "no slot is left" 0 sql "SELECT count(*) FROM pg_replication_slots WHERE slot_name = 'marekvs_drop'"
  until_eq "clear goes on" streaming phase 0 clear
  sql "UPDATE t_clear SET v = 'after' WHERE id = 1"
  until_eq "and replicates" after kv 0 HGET clear:1 v
  ok "FLUSHALL during the initial copy"
}

# ------------------------------------------------------------------------
skew_lib() { # a wall clock that runs SKEW_MS off, for one process
  cat >"$DIR/skew.c" <<'C'
#define _GNU_SOURCE
#include <dlfcn.h>
#include <stdlib.h>
#include <time.h>
static void shift(clockid_t id, struct timespec *t) {
  const char *s = getenv("SKEW_MS");
  if (id != CLOCK_REALTIME || !s) return;
  long long ns = t->tv_sec * 1000000000LL + t->tv_nsec + atoll(s) * 1000000LL;
  t->tv_sec = ns / 1000000000LL;
  t->tv_nsec = ns % 1000000000LL;
}
#ifdef __APPLE__
static int skewed(clockid_t id, struct timespec *t) {
  int r = clock_gettime(id, t);
  if (!r) shift(id, t);
  return r;
}
__attribute__((used, section("__DATA,__interpose"))) static struct { const void *a, *b; } ip = {
    (const void *)skewed, (const void *)clock_gettime};
#else
int clock_gettime(clockid_t id, struct timespec *t) {
  static int (*real)(clockid_t, struct timespec *);
  if (!real) real = dlsym(RTLD_NEXT, "clock_gettime");
  int r = real(id, t);
  if (!r) shift(id, t);
  return r;
}
#endif
C
  cc -shared -fPIC -o "$DIR/skew.so" "$DIR/skew.c" -ldl 2>/dev/null || cc -shared -fPIC -o "$DIR/skew.so" "$DIR/skew.c"
  if [ "$(uname)" = Darwin ]; then echo "DYLD_INSERT_LIBRARIES=$DIR/skew.so"; else echo "LD_PRELOAD=$DIR/skew.so"; fi
}

chaos() {
  pg_new "$DIR/pg"; pg_start "$DIR/pg"
  sql "CREATE TABLE c(id int PRIMARY KEY, v int); INSERT INTO c SELECT g, 0 FROM generate_series(1, 500) g;"
  { source_toml c; printf '[[source.table]]\ntable = "c"\nkey = "c:{id}"\n'; } >"$DIR/pg.toml"
  local preload; preload=$(skew_lib)
  # Every node has another clock: 0, -2 and -4 seconds, within the allowed drift.
  for i in 0 1 2; do start_node $i 3 "$preload" SKEW_MS=$((-2000 * i)); done
  until_eq "streams" yes streaming c
  for i in 0 1 2; do until_eq "node $i joined" 0 joined $i; done
  local a b; a=$(kv 0 TIME | head -1); b=$(kv 2 TIME | head -1)
  [ $((a - b)) -ge 3 ] || fail "the clock skew did not take effect ($a, $b)"
  local all="SELECT 'c:'||id, 'v', v FROM c ORDER BY id"

  # Two takeovers, so that at least one successor's clock is behind.
  local round victim
  for round in 1 2; do
    victim=$(consumer c)
    for ((k = 0; k < 60; k++)); do
      sql "UPDATE c SET v = v + 1 WHERE id % 5 = $((k % 5)); INSERT INTO c VALUES ($((round * 1000 + k)), 1); DELETE FROM c WHERE id = $((round * 100 + k))"
      sleep 0.05
      [ $k = 30 ] && stop_node "$victim"
    done
    until_eq "round $round: a successor streams" yes streaming c
    [ "$(consumer c)" != "$victim" ] || fail "no takeover"
    for i in 0 1 2; do
      [ $i = "$victim" ] && continue
      until_eq "round $round: node $i has every row" 0 table_diff $i "$all"
      until_eq "round $round: node $i lost the deleted ones" 0 kv $i EXISTS c:$((round * 100)) c:$((round * 100 + 59))
    done
    start_node "$victim" 3 "$preload" SKEW_MS=$((-2000 * victim))
    until_eq "round $round: node $victim is back" PONG kv "$victim" PING
    until_eq "round $round: and equal" 0 table_diff "$victim" "$all"
    ok "round $round: node $victim killed mid-stream, clocks skewed"
    until_eq "streams" yes streaming c
  done

  pg_stop "$DIR/pg"
  "$PG_BIN/pg_ctl" -D "$DIR/pg" -l "$DIR/pg.log" -w start >/dev/null
  sql "UPDATE c SET v = -1 WHERE id = 1"
  until_eq "after a PostgreSQL restart" -1 kv 0 HGET c:1 v
  ok "PostgreSQL restart"

  local n0; n0=$(cat "$DIR"/n*.log | grep -c 'copying from PostgreSQL' || true)
  for _ in $(seq 100); do
    sql "SELECT pg_terminate_backend(active_pid) FROM pg_replication_slots WHERE active" >/dev/null
    sql "SELECT pg_drop_replication_slot('marekvs_c'); DELETE FROM c WHERE id < 50; UPDATE c SET v = -2 WHERE id = 60" >/dev/null 2>&1 && break
  done
  for i in 0 1 2; do
    until_eq "lost slot: changed row, node $i" -2 kv $i HGET c:60 v
    until_eq "lost slot: deleted rows, node $i" 0 kv $i EXISTS c:1 c:2 c:49
    until_eq "lost slot: all rows, node $i" 0 table_diff $i "$all"
  done
  [ "$(cat "$DIR"/n*.log | grep -c 'copying from PostgreSQL')" -gt "$n0" ] || fail "no new copy after the slot was lost"
  ok "lost slot: new copy, deleted rows purged"
}

# ------------------------------------------------------------------------
failover() {
  pg_new "$DIR/pg"
  # Logical decoding on a standby needs the level set on both sides.
  echo "wal_level = logical" >>"$DIR/pg/postgresql.conf"
  cp -R "$DIR/pg" "$DIR/sb"
  pg_start "$DIR/pg"
  sql "SELECT pg_create_physical_replication_slot('sb', true)" >/dev/null
  cat >>"$DIR/sb/postgresql.conf" <<C
port = $((PGPORT + 1))
primary_conninfo = 'host=127.0.0.1 port=$PGPORT user=postgres dbname=postgres'
primary_slot_name = 'sb'
hot_standby_feedback = on
sync_replication_slots = on
wal_receiver_status_interval = 1
C
  touch "$DIR/sb/standby.signal"
  pg_start "$DIR/sb"
  sql "ALTER SYSTEM SET synchronized_standby_slots = 'sb'" && sql "SELECT pg_reload_conf()" >/dev/null
  sql "CREATE TABLE f(id int PRIMARY KEY, v int); INSERT INTO f SELECT g, 0 FROM generate_series(1, 300) g"
  { source_toml f; printf '[[source.table]]\ntable = "f"\nkey = "f:{id}"\n'; } >"$DIR/pg.toml"
  start_node 0 1
  until_eq "streams" yes streaming f
  sql "UPDATE f SET v = 1"
  until_eq "replicates" 1 kv 0 HGET f:300 v
  SQLPORT=$((PGPORT + 1)) until_eq "slot is synced" t sql "SELECT bool_and(synced AND NOT temporary) FROM pg_replication_slots WHERE slot_name = 'marekvs_f'"
  sql "UPDATE f SET v = 2 WHERE id <= 100; DELETE FROM f WHERE id = 300"
  pg_stop "$DIR/pg"
  # The standby takes over the address, as a service or proxy would do.
  pg_stop "$DIR/sb"
  echo "port = $PGPORT" >>"$DIR/sb/postgresql.conf"
  "$PG_BIN/pg_ctl" -D "$DIR/sb" -l "$DIR/sb.log" -w start >/dev/null
  "$PG_BIN/pg_ctl" -D "$DIR/sb" -w promote >/dev/null
  sql "UPDATE f SET v = 3 WHERE id <= 50"
  until_eq "all rows after the failover" 0 table_diff 0 "SELECT 'f:'||id, 'v', v FROM f ORDER BY id"
  until_eq "and the delete" 0 kv 0 EXISTS f:300
  eq "without a new copy" 1 grep -c 'copying from PostgreSQL' "$DIR/n0.log"
  ok "PostgreSQL failover"
}

$SUITE
echo "PASS [$SUITE pg$VERSION]"
