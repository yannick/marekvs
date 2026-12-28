---
title: Cluster protocol
description: CRC16 slot mapping, the read-only CLUSTER command family and MOVED redirects for cluster clients — client-side routing without adopting Redis Cluster's failure model.
---

marekvs speaks enough of the Redis Cluster wire protocol for cluster-aware
clients (redis-rs `ClusterClient`, lettuce, jedis, go-redis) to route commands
straight to the node that owns a key, cutting out the extra intra-cluster hop
you'd otherwise pay on every command sent to a node that doesn't hold the key.

```note
This is client-side routing. marekvs does **not** adopt Redis Cluster's
failure model: every node can still serve every key. Connections that
identify themselves as cluster clients get `MOVED` for keys the node they
asked does not own, so a stale slot map refreshes itself; every other
connection is served wherever it lands, as before. There are no `ASK`
redirects and no `CROSSSLOT` errors outside Lua scripts.
```

## Why bother

With N nodes, a client connecting to whatever node the Kubernetes Service
happens to pick will miss the right node roughly `(N-1)/N` of the time; today
that's fine because the engine forwards the request through the mesh
(read-through), but it costs an extra round trip and doubles intra-cluster
bandwidth for large values. Redis Cluster solves this on the client: the
client hashes the key itself, fetches a slot→node map once, and sends future
commands directly to the owner. marekvs only has to place keys where that
hash says they are and answer the topology queries — everything about the
underlying architecture (HRW placement, gossip, anti-entropy) is unchanged.

## Slot mapping

```text
slot: u16 = crc16_xmodem(key) % 16384   // Redis-identical
pid:  u16 = slot >> 2                   // 4 slots per pid
```

The slot function is CRC16/XMODEM (poly `0x1021`, init `0`) over the same
hash-tag-aware key slice Redis Cluster clients use
(`crc16("123456789") == 0x31C3`) — see [Data model](../data-model/#partitioning)
for how `pid` continues to drive internal key layout, anti-entropy, and
placement.

## Compatibility

`pid` is encoded in the first two bytes of every internal storage key, so this
is a data-format change, not an additive one — keys written under the old
`xxh3`-based mapping aren't reachable under CRC16 mapping. There's no dual-hash
mode:

- **New clusters:** nothing to do.
- **Existing clusters:** migrate through the ordinary upstream-replication
  path (`REPLICAOF` / `MAREKVS_REPLICAOF`, [Redis API](../redis-api/)): stand
  up a fresh CRC16 cluster, point it at the old one as an upstream, let it
  sync, then cut clients over. It's the same live-migration path already used
  for moving off real Redis.

## The `CLUSTER` command family

All read-only — topology mutation (`SETSLOT`, `FORGET`, `MEET`) isn't
supported; placement is managed by gossip and HRW, not by clients. `SLOTS`,
`SHARDS` and `NODES` also mark the connection a cluster client (see
[MOVED redirects](#moved-redirects)).

| Command | Reply |
|---|---|
| `CLUSTER KEYSLOT key` | Integer slot, Redis-identical — handy for testing your client's hashing. |
| `CLUSTER MYID` | 40-hex node id, stable across restarts. |
| `CLUSTER INFO` | `cluster_enabled:1`, `cluster_state:ok`, `cluster_slots_assigned:16384`, plus known-node count, cluster size, and epoch fields. |
| `CLUSTER SLOTS` | Array of `[start, end, [master ip, port, id], [replica…]…]`; adjacent slot ranges with the same owner set are merged. |
| `CLUSTER SHARDS` | The same ranges in the Redis 7 map-shaped view. |
| `CLUSTER NODES` | Bulk string, one Redis-format line per member with its slot ranges. |
| `CLUSTER MEMBERS` | marekvs extension: every member with its phase, including members without a client address. Does not mark the connection. |
| `CLUSTER PARTITIONS` | marekvs extension: the owners of each of the 4096 partitions, primary first. Does not mark the connection. |
| `READONLY` / `READWRITE` | `OK`, and the connection is a cluster client. Otherwise no-ops: every owner of a partition serves its reads and writes, so reading from "replicas" changes nothing. |
| `ASKING` | `OK`, and the connection is a cluster client. A no-op otherwise: marekvs never sends `ASK`. |

A few mapping notes if you're comparing against real Redis Cluster:

- **"Master" of a slot range** is the top-ranked Active HRW owner (H1) for
  that range's `pid`; the remaining HRW owners show up as "replicas".
  Every node is a master for the ranges it owns — marekvs has no whole-node replicas, and
  clients don't need to know that; they just route writes to the reported
  master, which is exactly where you want the first hop to land.
- **Client address** comes from a `resp_addr` gossip value nodes advertise
  alongside their mesh address. A node mid-rolling-upgrade that hasn't started
  gossiping it yet is simply left out of `CLUSTER SLOTS` — clients treat that
  range as uncovered and fall back to whatever node they're already
  connected to, which still serves the key via read-through. Fail-safe, not
  fail-closed.

## MOVED redirects

A connection becomes a **cluster client** when it sends `CLUSTER SLOTS`,
`CLUSTER SHARDS`, `CLUSTER NODES`, `READONLY`, `READWRITE` or `ASKING` — the
commands Redis Cluster clients use to bootstrap their slot map or that only
they send. `RESET` makes it an ordinary connection again. For a cluster
client, a command gets

```text
-MOVED <slot> <ip>:<port>
```

instead of a reply when all of these hold:

- it is a keyed command and **all its keys hash to one slot** (`MGET` over
  hash-tagged keys counts; keys spread over several slots are served here,
  as for any client);
- this node is **not one of the N owners** of the slot's partition — any
  owner accepts reads and writes, so an owner never redirects, whichever of
  them a client's map calls the master;
- the slot's master (H1) is Active and gossips a client address. The target
  is exactly the master and address `CLUSTER SLOTS` reports for that slot;
  `ip` is bare even for IPv6, as in Redis;
- this node is not `Joining`, and its membership view has not changed for
  `MAREKVS_CLUSTER_REDIRECT_SETTLE_MS` (default 5000 ms). Right after a
  membership change two nodes can briefly disagree about a partition's
  owners and would send a client back and forth; serving locally is always
  correct, so while the view is settling the node serves instead.

Never redirected: keyless commands (`PING`, `INFO`, `SCAN`, `KEYS`, `DBSIZE`,
`CLUSTER`…), pub/sub (channels are not keys), commands queued in
`MULTI` and run by `EXEC`, and the commands a Lua script calls. `EVAL` and
`EVALSHA` themselves are routed by their declared keys like any keyed
command. Connections that never identify themselves — plain clients,
`redis-cli` without `-c`, the [monitoring UI](../ui/) (it reads topology with
`CLUSTER MEMBERS` and `CLUSTER PARTITIONS`), and the `REPLICAOF` ingest — are
never redirected.

The marker is per connection. A client that asks for the slot map on one
connection of its pool (go-redis loads it through a pooled node connection)
gets `MOVED` on that connection only; commands on its other connections are
served where they land. Since every node serves every key, that is a
latency difference, not an error: the next redirect the client does get
refreshes its map. A client that sends `READONLY` on every new connection
(go-redis with `ReadOnly: true`) is redirected on all of them.

Redirects are counted in `marekvs_cluster_redirects_total`.
`MAREKVS_CLUSTER_REDIRECTS=off` turns them off for every connection (default
`on`); `CONFIG SET cluster-redirects no|yes` does the same at runtime until
the next restart. Off, every node serves every key to every client, as
marekvs did before redirects.

Default on, because only connections that asked for Redis Cluster behaviour
see it, every Redis Cluster client must follow `MOVED`, and a redirect fixes
a stale slot map at the first command it misroutes instead of at the
client's next periodic refresh. A redirect loop needs two nodes that each
think the other is a slot's master while neither is an owner; the settle
window keeps transient view differences from producing one, and with plain
HRW placement a node that sees fewer members still owns everything it owned
before. Clients cap redirects per command (go-redis 3, redis-rs 16), so a loop
during a lasting split view ends in an error for that command, not a hang;
turning redirects off returns those clients to plain read-through.

## What's deliberately different from real Redis Cluster

```warning
marekvs can serve any key from any node; real Redis Cluster cannot. We keep
that superset behavior rather than emulate Redis Cluster's stricter one.
```

- **No `CROSSSLOT` errors outside scripts.** Multi-key commands spanning
  slots keep working via read-through, for cluster clients too (they are
  served, not redirected). Lua scripts are the exception: their declared
  keys must share a partition (see [Lua scripting](../lua-scripting/)).
- **`MOVED` only for cluster clients.** Other connections are served wherever
  they land. A cluster client is redirected only away from nodes that do not
  own the key at all — never from one owner to another, and never while
  membership is changing.
- **No `ASK`.** Partitions move with HRW placement and bootstrap streaming,
  not slot migration, so there is no "migrating" state to ask about;
  `ASKING` is accepted and does nothing.

## Where to go next

- The rest of the command surface: [Redis API reference](../redis-api/).
- How `pid` drives internal key layout: [Data model](../data-model/#partitioning).
- Full protocol writeup, rejected alternatives, and test plan:
  [design/15-cluster-protocol.md](https://github.com/yannick/marekvs/blob/main/design/15-cluster-protocol.md).
