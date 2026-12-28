---
title: Redis API reference
description: The Redis command surface marekvs actually implements — taken from the dispatch table, not a wish list.
---

marekvs speaks RESP2 and RESP3. The tables below list the commands that are
actually wired into the command dispatcher (`crates/marekvs-engine/src/cmd/`),
so if a command is here, it runs. Commands that some tools assume exist but that
marekvs does **not** implement are called out explicitly in
[Not implemented](#not-implemented).

```note
Read guarantees are **per connection**: a connection sees its own writes and
never reads backward in time. They are *not* cross-client — two clients on two
nodes can briefly observe different values. See [Consistency](../consistency/).
```

## Connection & server

| Command | Notes |
|---|---|
| `PING` `ECHO` | Liveness / echo. |
| `HELLO` | Protocol handshake; selects RESP2/RESP3. |
| `AUTH` | Single-password auth when `MAREKVS_REQUIREPASS` is set. |
| `QUIT` `RESET` | Close / reset the connection state. |
| `SELECT` | Accepted (single logical keyspace). |
| `CLIENT` `COMMAND` `CONFIG` `INFO` `DBSIZE` | Introspection / runtime config. |
| `FLUSHALL` `FLUSHDB` | Clear data. Keys replicated from PostgreSQL follow their source's [`on_flush`](../postgresql/#flushall-and-flushdb) and stay by default. |
| `TIME` | Server time. |
| `REPLICAOF` / `SLAVEOF` | Follow a real Redis master (live migration). |
| `SHUTDOWN` `DEBUG` | Lifecycle / debug helpers. `DEBUG RECLAIM STATUS\|RUN\|RANGE lo hi\|ALL [FORCE]` drives this node's disk-reclaim worker — see [Disk reclaim](../disk-reclaim/). `DEBUG PERFCTX key [key ...]` reads the named string keys once on their shard and replies with ondaDB's read-path counters for that one read. `DEBUG READPROFILE [GET\|RESET\|ON\|OFF\|SAMPLE seconds]` reads or controls node-wide read profiling — see [Performance](../performance/#read-profiling). |
| `PG.STATUS` `PG.PLAN` `PG.RESYNC` `PG.DROP` | marekvs extension: follow a PostgreSQL database — see [PostgreSQL replication](../postgresql/). |
| `BACKUP` | marekvs extension: start (`BACKUP [FULL]`), inspect (`STATUS`, `LIST`) or `ABORT` this node's online backup — see [Backup & restore](../backup/). |
| `CLUSTER INFO/MYID/KEYSLOT/SLOTS/SHARDS/NODES` | Read-only topology for cluster-aware client routing. `SLOTS`, `SHARDS` and `NODES` mark the connection a cluster client, which then gets `MOVED` for keys this node does not own. See [Cluster protocol](../cluster-protocol/#moved-redirects). |
| `CLUSTER MEMBERS` | marekvs extension: every member with `node`, `id`, `resp-addr` (nil if none), `gossip-port`, `generation`, `phase` (`joining`, `active` or `leaving`) and `myself`. |
| `CLUSTER PARTITIONS` | marekvs extension: the owners of each of the 4096 partitions, indexed by partition id, primary first. A key's partition is `CLUSTER KEYSLOT` divided by 4. |
| `READONLY` `READWRITE` `ASKING` | `OK`; mark the connection a cluster client. No other effect: any owner serves reads and writes, and marekvs never sends `ASK`. Error without cluster support. |

A few settings are live-reconfigurable via `CONFIG SET`: `requirepass`,
`lua-time-limit`, `loglevel`, and `read-profiling` (`yes`/`no`; per node,
until restart; the boot default is `MAREKVS_READ_PROFILING`).

## Generic / keyspace

| Command | Notes |
|---|---|
| `DEL` `UNLINK` `EXISTS` `TYPE` `TOUCH` | Standard key ops. |
| `TTL` `PTTL` `EXPIRETIME` `PEXPIRETIME` | Read expiry. |
| `EXPIRE` `PEXPIRE` `EXPIREAT` `PEXPIREAT` `PERSIST` | Set / clear expiry. |
| `KEYS` `SCAN` `RANDOMKEY` | Enumerate keys. |
| `RENAME` `RENAMENX` | Rename keys. |
| `COPY` | Copy a key within DB 0; supports `REPLACE` and accepts `DB 0`. |
| `OBJECT` | Compatibility introspection: `ENCODING`, `REFCOUNT`, `IDLETIME`, `FREQ`, `HELP`. |
| `MEMORY USAGE` | Bytes stored for a key: the internal keys and values of all its records, before compression, including deleted elements that compaction has not removed yet. Always exact; `SAMPLES` is accepted and ignored. Read from a snapshot, so a large collection does not block other commands. Nil when the key does not exist. |
| `EXPIREMEMBER` `EXPIREMEMBERAT` `PEXPIREMEMBERAT` | KeyDB-style per-member TTL. |
| `TTL key member` | Per-member TTL read (KeyDB extension). |

## Strings

| Command | Notes |
|---|---|
| `GET` `SET` `SETNX` `SETEX` `PSETEX` | Get / set with options. |
| `GETSET` `GETDEL` `GETEX` | Get-and-mutate. |
| `APPEND` `STRLEN` `SETRANGE` `GETRANGE` / `SUBSTR` | Substring ops. |
| `INCR` `DECR` `INCRBY` `DECRBY` `INCRBYFLOAT` | Counters (see below). |
| `MGET` `MSET` `MSETNX` | Multi-key get / set. |

```success
`INCR` / `DECR` / `INCRBY` / `DECRBY` are backed by **PN-counters**: concurrent
increments on different nodes are all preserved, never lost. An explicit `SET`
resets the counter. See [counters](../data-model/#counters-pn-counters).
```

## Hashes

| Command | Notes |
|---|---|
| `HSET` `HMSET` `HSETNX` `HGET` `HMGET` `HGETALL` | Field get / set. |
| `HGETDEL` | Return and delete one or more fields using `FIELDS n field ...`. |
| `HDEL` `HEXISTS` `HLEN` `HKEYS` `HVALS` `HSTRLEN` | Field inspection. |
| `HEXPIRE` `HPEXPIRE` `HEXPIREAT` `HPEXPIREAT` | Set field-level TTLs using `FIELDS n field ...`; supports `NX`/`XX`/`GT`/`LT`. |
| `HTTL` `HPTTL` `HEXPIRETIME` `HPEXPIRETIME` `HPERSIST` | Read or clear field-level TTL metadata. |
| `HGETEX` | Return fields and optionally set `EX`/`PX`/`EXAT`/`PXAT` or `PERSIST`. |
| `HSETEX` | Set field/value pairs using `FVS n field value ...`; supports `FNX`/`FXX`, expiry options, and `KEEPTTL`. |
| `HINCRBY` | Field arithmetic. A PN counter: concurrent increments on different nodes all survive. |
| `HINCRBYFLOAT` | Field arithmetic. Last-writer-wins — float addition is not associative, so per-node slots would drift. |
| `HRANDFIELD` `HSCAN` | Sample / iterate. |

## Sets

| Command | Notes |
|---|---|
| `SADD` `SREM` `SCARD` `SISMEMBER` `SMISMEMBER` | Membership. |
| `SMEMBERS` `SPOP` `SRANDMEMBER` `SSCAN` | Read / sample / iterate. |
| `SMOVE` | Move a member between sets. |
| `SUNION` `SINTER` `SDIFF` (+ `STORE`) `SINTERCARD` | Set algebra. |

Concurrent `SADD`s on different nodes both survive (ORSWOT merge).

## Sorted sets

| Command | Notes |
|---|---|
| `ZADD` `ZINCRBY` `ZREM` | Add / mutate. |
| `ZSCORE` `ZMSCORE` `ZCARD` `ZRANK` `ZREVRANK` `ZCOUNT` `ZLEXCOUNT` | Inspect. |
| `ZRANGE` `ZRANGEBYSCORE` `ZREVRANGE` `ZREVRANGEBYSCORE` `ZRANGEBYLEX` `ZREVRANGEBYLEX` | Range queries. |
| `ZRANDMEMBER` | Return one or more members, optionally `WITHSCORES`. |
| `ZRANGESTORE` | Store a `ZRANGE` result in a destination key. |
| `ZPOPMIN` `ZPOPMAX` `BZPOPMIN` `BZPOPMAX` `ZMPOP` `BZMPOP` | Pop commands, including blocking variants. |
| `ZREMRANGEBYSCORE` `ZREMRANGEBYRANK` `ZREMRANGEBYLEX` | Range deletion. |
| `ZUNION` `ZINTER` `ZDIFF` | Return sorted-set algebra results; supports `WEIGHTS`, `AGGREGATE`, and `WITHSCORES`. |
| `ZUNIONSTORE` `ZINTERSTORE` `ZDIFFSTORE` `ZINTERCARD` | Store or count sorted-set algebra results. |
| `ZSCAN` | Iterate members and scores. |

```note
Lexicographical sorted-set operations are implemented as scans over live members
(`O(N)`). `ZRANDMEMBER` follows marekvs' deterministic sampling style rather
than making distribution guarantees.
```

## Lists

| Command | Notes |
|---|---|
| `LPUSH` `RPUSH` `LPUSHX` `RPUSHX` | Push. |
| `LPOP` `RPOP` `LLEN` `LRANGE` `LINDEX` | Pop / read. |
| `LSET` `LREM` `LTRIM` `LINSERT` `LPOS` | Mutate / search. |
| `LMOVE` `RPOPLPUSH` | Move between lists. |
| `LMPOP` | Pop multiple elements from the first non-empty list. |
| `BLPOP` `BRPOP` `BLMOVE` `BRPOPLPUSH` `BLMPOP` | Blocking variants. |

```note
Lists are per-element position-keyed LWW registers. Blocking commands poll at
~50 ms and also wake on a replicated push. Concurrent cross-node pushes can
collide on a position — see the [list caveat](../data-model/#lists).
```

## Streams

| Command | Notes |
|---|---|
| `XADD` `XLEN` `XDEL` `XTRIM` | Append / size / trim. |
| `XRANGE` `XREVRANGE` `XREAD` | Read entries. |
| `XSETID` | Set last-generated-id metadata, with optional `ENTRIESADDED` and `MAXDELETEDID`. |
| `XINFO STREAM` | Return stream metadata, length, first/last entry, and placeholder radix/group fields. |

```warning
**Consumer groups are not implemented** — `XGROUP`, `XREADGROUP`, `XACK`,
`XCLAIM`, `XAUTOCLAIM`, `XPENDING`, and `XINFO GROUPS`/`XINFO CONSUMERS` are
absent. Streams provide raw, at-least-once entry operations plus basic stream
metadata.
```

## HyperLogLog

| Command | Notes |
|---|---|
| `PFADD` `PFCOUNT` `PFMERGE` | Convergent (per-register max) cardinality. |

## Pub/Sub

| Command | Notes |
|---|---|
| `SUBSCRIBE` `UNSUBSCRIBE` `PSUBSCRIBE` `PUNSUBSCRIBE` | Channel / pattern. |
| `PUBLISH` `PUBSUB` | Publish / introspect. |

## Scripting

| Command | Notes |
|---|---|
| `EVAL` `EVALSHA` `SCRIPT` | Lua 5.4; keys must co-locate. See [Lua scripting](../lua-scripting/). |

## Transactions

| Command | Notes |
|---|---|
| `MULTI` `EXEC` `DISCARD` | Queue and run sequentially. |

```warning
Transactions are a **convenience batch, not ACID**: queued commands run
sequentially with no atomicity beyond per-key shard serialization. `WATCH` /
`UNWATCH` are **rejected** with an error — marekvs is AP and has no transactional
compare-and-swap.
```

## Distributed budgets (marekvs extension)

Not a Redis family — `BG.*` is marekvs-native: escrow-based shared budgets
with a hard **never-overspend** invariant that holds through partitions,
crashes, and split-brain (fail-closed). Full guide: [Distributed
budgets](../budget/).

| Command | Notes |
|---|---|
| `BG.CREATE` `BG.TOPUP` | Create / fund a budget (central actor; `SEQ`-idempotent; `MODE WINDOW` = self-refilling rate limit). |
| `BG.RESERVE` | Reserve an amount → token + deadline; forwards to a peer with escrow headroom; fails closed (`-BUDGETEXHAUSTED`). |
| `BG.COMMIT` `BG.RELEASE` `BG.DRAW` | Report spend / return / draw incrementally against a token (routed to its issuing node). |
| `BG.INFO` | Node-local ledger view. |
| `BG.RECLAIM` | Admin: fence a permanently dead node and redistribute its unconsumed escrow. |

`TYPE` reports `budget`; `EXPIRE`, `RENAME`, and `COPY` are rejected on budget
keys; `DEL` starts a fresh generation (outstanding tokens die with the old one).

## JSON documents (RedisJSON-compatible)

Full RedisJSON v2 surface over a **per-path CRDT** document model —
concurrent editors on different nodes merge structurally instead of
last-writer-wins on whole documents. Full guide: [JSON documents](../json/).

| Command | Notes |
|---|---|
| `JSON.SET` `JSON.GET` `JSON.MGET` `JSON.MSET` | Both path dialects (`$…` JSONPath, legacy `.a.b[3]`); `MSET` not atomic across keys. |
| `JSON.DEL` `JSON.FORGET` `JSON.TYPE` `JSON.CLEAR` | Subtree delete wins over concurrent interior edits; add-wins per record. |
| `JSON.NUMINCRBY` `JSON.NUMMULTBY` | LWW under concurrency (unlike `HINCRBY`, which is a PN counter). |
| `JSON.STRAPPEND` `JSON.STRLEN` `JSON.TOGGLE` | Scalar ops. |
| `JSON.ARRAPPEND` `JSON.ARRINDEX` `JSON.ARRINSERT` `JSON.ARRLEN` `JSON.ARRPOP` `JSON.ARRTRIM` | Arrays are RGA sequences: concurrent appends all survive, runs never interleave. |
| `JSON.OBJKEYS` `JSON.OBJLEN` | Lexicographic key order. |
| `JSON.MERGE` | RFC 7386 merge-patch, decomposed into per-field deltas. |
| `JSON.RESP` `JSON.DEBUG` | RESP view; MEMORY = stored-record bytes. |

`TYPE` reports `ReJSON-RL` (module-compat); `OBJECT ENCODING` reports `json`;
TTL and RENAME/COPY behave like other collection types.

## Document comparison (marekvs extension)

`DIFF.*` compares canonical document trees stored with `JSON.*`. It creates
reviewable suggestions, replicates per-change decisions, and applies accepted
changes to immutable snapshots. Full guide and runnable walkthrough:
[Document comparison](../diff/).

| Commands | Purpose |
|---|---|
| `DIFF.SNAPSHOT` `DIFF.FORK` | Save a semantic version and create an editable branch. |
| `DIFF.COMPARE` `DIFF.MERGE3` | Build two-way or three-way suggestion graphs. |
| `DIFF.DECIDE` `DIFF.DECISIONS` | Record attributed decisions; inspect revisions and unresolved groups. |
| `DIFF.APPLY` | Apply the accepted selection with a retryable request token. |
| `DIFF.IMPORT` | Update a branch from a complete tree while preserving supported identities. |
| `DIFF.HASH` `DIFF.STATS` | Inspect subtree hashes and local resource counters. |

Inputs share one hash tag. Snapshot, graph, and result keys are immutable to
ordinary client writers. These commands are experimental marekvs extensions
and are unavailable inside Lua scripts.

## Protobuf values (marekvs extension)

Not a Redis family — `PROTO.*` is marekvs-native: a server-side protobuf
schema registry with prefix bindings, validated typed values, field access
and JSON projection. Full guide: [Protobuf values](../protobuf/).

| Command | Notes |
|---|---|
| `PROTO.SCHEMA SET/COMPILE/GET/LIST/TYPES/DEL` | Registry: upload `.proto` source (server-compiled, imports resolve from the registry) or a compiled descriptor set; versioned; `DEL` keeps old versions so stored values always decode. |
| `PROTO.BIND` `PROTO.UNBIND` `PROTO.BINDINGS` | Bind key prefixes to message types; longest prefix wins; explicit `TYPE` argument overrides. |
| `PROTO.SET` `PROTO.GET` `PROTO.INFO` | Validated values stored decomposed into per-field CRDT records; `GET` materializes the message, `INFO` reports `{schema, version, type, format, records, bytes}` (`format` = `whole` for legacy values, `fields` for decomposed). |
| `PROTO.GETJSON` `PROTO.SETJSON` | Canonical protobuf-JSON projection in/out. |
| `PROTO.GETFIELD` `PROTO.SETFIELD` `PROTO.CLEARFIELD` | Dot-path field access; `SETFIELD`/`CLEARFIELD` write per-field CRDT deltas — concurrent edits to different fields merge (repeated = RGA, map = add-wins, oneof = deterministic winner). Legacy whole-message values upgrade on first write; upgrade the whole cluster before the first field-level write. |
| `PROTO.HSET` `PROTO.SADD` | Validate values, then store as ordinary hash fields / set members (raw bytes; plain `HGET`/`SMEMBERS` unchanged). |
| `PROTO.HGETJSON` `PROTO.HGETFIELD` | Decode one hash element at read time. |

`TYPE` reports `proto`; `OBJECT ENCODING` reports the fq message type; plain
`SET` overwrites a proto value (standard Redis semantics). Errors are raw
codes: `-NOSCHEMA`, `-SCHEMAERR`, `-PROTOVALIDATE`, `-NOBINDING`,
`-PROTOPATH`. `PROTO.*` is not callable from Lua scripts in v1.

## Not implemented

These are **not** in the dispatch table, even though some clients or older design
notes assume them. Calling one returns an error:

- **Keyspace:** `SORT`, `DUMP`, `RESTORE`, `MOVE`
- **Stream:** consumer-group commands (`XGROUP`, `XREADGROUP`, `XACK`,
  `XCLAIM`, `XAUTOCLAIM`, `XPENDING`, `XINFO GROUPS`, `XINFO CONSUMERS`)
- **Cluster / HA:** `WAIT`, `FAILOVER`, `FUNCTION`. `CLUSTER SETSLOT`/`FORGET`/
  `MEET` are also absent — topology is gossip+HRW managed, not client-mutated.
  (Read-only `CLUSTER` topology commands and `MOVED` redirects *are*
  implemented — see [Cluster protocol](../cluster-protocol/).)
- **Modules / extras:** `GEO*`, bitfield/bit ops, `CLIENT TRACKING`
  (client-side caching)
- **Transport:** no TLS.

## Cross-cutting semantics

- **Protocols:** RESP2 and RESP3, negotiated with `HELLO`; inline commands are
  supported.
- **Atomicity:** per-key only. A key's operations are serialized on one shard
  thread; there is no multi-key or cross-node atomicity.
- **Type errors:** operating on the wrong structure returns `WRONGTYPE`.
- **Expiry:** absolute deadlines decided at the origin, converging cluster-wide.
- **Counters:** exact under concurrency (PN-counters).
- **Blocking commands:** implemented via ~50 ms polling that also wakes on a
  replicated push.
- **Cluster routing:** any node serves any key. A connection that identified
  itself as a cluster client (`CLUSTER SLOTS`/`SHARDS`/`NODES`, `READONLY`,
  `READWRITE`, `ASKING`) gets `-MOVED slot ip:port` for a keyed command whose
  keys share one slot that this node does not own; every other command and
  connection is served where it lands. No `ASK`; no `CROSSSLOT` outside Lua
  scripts. `MAREKVS_CLUSTER_REDIRECTS=off` disables redirects. See
  [Cluster protocol](../cluster-protocol/#moved-redirects).

## Where to go next

- The structures behind these commands: [Data model](../data-model/).
- What "eventually consistent" means for reads: [Consistency](../consistency/).
- Scripting details and caveats: [Lua scripting](../lua-scripting/).
- Client-side slot routing: [Cluster protocol](../cluster-protocol/).
