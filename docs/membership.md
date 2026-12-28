---
title: Cluster membership
description: Gossip, failure detection, the node state machine, join/leave/crash handling, the minimum-node floor, and the AP fine print of a divergent membership view.
---

Membership is the source of truth for [placement](../replication/#topology):
every node computes `owners(pid)` from the same gossiped view. The view itself
is maintained by gossip, not by Kubernetes — the data plane never depends on the
apiserver. This page covers how nodes discover each other, how the cluster
decides a node is alive or dead, and what happens as nodes join, leave, and
crash.

Every tunable named here lives in the
[defaults table](../consistency/#defaults-table).

## Gossip

marekvs uses **chitchat** (Quickwit's SWIM-flavored gossip crate) over UDP
`:7946`:

- `gossip_interval = 500 ms`; a phi-accrual failure detector marks a node
  `Down` after ~5 s.
- **Seeds** are the Kubernetes headless-service DNS (`marekvs-headless.<ns>.svc`),
  resolved at boot and re-resolved whenever a node finds itself isolated.
  Kubernetes is used **only** for seeding.
- The gossiped node payload is `state`, `mesh_addr` (ip:7373), `epoch`
  (incarnation, bumped every boot), `pubsub_summary`, `has_patterns`, and a
  `last_alive` heartbeat stamp.

Gossip runs on chitchat 0.14 pinned to wire protocol `V0` (byte-compatible with
0.9, so a rolling upgrade does not split the cluster); `V1` (compressed digests)
must not be enabled until every node runs a build that decodes it.

Gossip is **not authenticated** (chitchat 0.14 offers only a cleartext
`cluster_id` match); `MAREKVS_CLUSTER_SECRET` protects the replication mesh, not
the gossip port. Restrict `:7946` with a network policy. See
[Securing the mesh](../replication/#securing-the-mesh).

**Node identity** is `NodeId: u16` = the StatefulSet pod ordinal, stable across
restarts. The PVC keeps the data, so most "crashes" resolve by cursor resume,
not re-replication. The epoch disambiguates a restarted incarnation from a stale
gossip echo.

### Persisted fallback seeds

```note
**A chaos finding.** Every node stores its peers' gossip addresses in its meta
CF (`peers:last`, updated on every view change) and merges them into the seed
list at boot. Apple containers hand out a **fresh IP on every restart**, so a
revived node's configured seeds are all stale — but the persisted survivor
addresses are unchanged (the survivors did not restart), which lets the revived
node rejoin; gossip then propagates its new address to everyone else. On
Kubernetes this is a no-op safety net behind DNS.
```

## Node state machine

State is published in gossip; placement reads it.

```text
             bootstrap done                 drain signal (preStop)
  Joining ────────────────────► Active ─────────────────────────► Leaving
     ▲ │                          ▲                                  │
     │ │ restart w/ data:         │ gossip re-sees node              │ ring drained
     │ │ fast-path (below)        │ (same epoch rules)               │ (or 9 s cap)
     │ ▼                          │                                  ▼
   (boot)                        Down ◄── failure detector          Left (process exits)
```

| State | In placement? | Serves clients? | Notes |
|---|---|---|---|
| Joining | no | no (readiness gate) | bootstrapping future-owned partitions |
| Active | yes | yes | steady state |
| Leaving | yes (keeps its partitions; not H1 while an Active owner exists) | yes | draining its replication ring, then exits |
| Down | no | — | failure-detected; new owners repair after the [repair delay](#crash-handling) |
| Left | no | — | clean exit |

### Restart fast-path

<a name="restart-fast-path"></a>
On boot with existing data, a node **skips bootstrap** if `meta` records a clean
shutdown, the gossip view shows ownership unchanged since `last_alive`, **and**
`now − last_alive ≤ gc_grace`. It then closes the gap with cursor-resume
(`ResumeFrom` to each peer) and goes `Active`. This is why a kubelet restart
usually costs only a catch-up, not a re-replication.

If `now − last_alive > gc_grace`, the node must instead come back **pull-only
until synced** — see the [tombstone GC safe
point](../consistency/#tombstone-lifecycle--gc-safe-point). The node stays Joining, serving nothing it holds, until its partitions have
synchronized with their pre-outage co-owners.

## Join / bootstrap

A joining node computes the partitions it will own once Active (placement with
itself included), then per partition:

```text
NeedPid ── BootstrapReq{pid} ──► source records the ring seq S as of the start,
                                 then walks the partition in chunks
Streaming: BootstrapChunk × n    256-record / 1 MiB chunks, ≤ 64 MiB/s per stream,
                                 ≤ MAREKVS_BOOTSTRAP_MAX_STREAMS concurrent streams
Streaming ── BootstrapDone{S} ──► Done (the pid no longer holds the join gate)
```

- Chunks apply through the normal **merge** path (idempotent — a crashed
  bootstrap restarts safely, and a concurrent client write to the joining node
  can't be clobbered).
- The source is the first owner of the partition in placement order, skipping
  owners that were promoted by a lost owner and may still be
  [delaying their repair](#crash-handling) (they refuse to be a source until
  repaired). A source that does not own the partition refuses, and the joiner
  asks again with backoff (5, 10, then every 20 s).
- When **all** future-owned pids are done, the node flips `Joining → Active`
  in one gossip update — a single atomic ownership change, no per-partition
  churn. Previous owners that drop out of `owners(pid)` demote those partitions
  to cold.
- There is no tailing phase: a joining node is not an owner, so writes that
  reach a donor during the join are not pushed to it. Once it is Active they
  reach it through the regular anti-entropy rounds, within the
  [staleness bound](../consistency/#staleness-bound).

Chunks are cut at 256 records **or** 1 MiB, whichever comes first (a single
larger record ships alone, fragmented). Each chunk is one bounded read on the
partition's shard; a stream pins no [read view](../consistency/#read-views),
so the stream limit and the read-view limit are independent. Each
`BootstrapReq` is served by its own task, at most `MAREKVS_BOOTSTRAP_MAX_STREAMS`
(8) at a time (the same slots serve seed sync), so a long stream never occupies
the anti-entropy lane. A stream is pinned to one bulk connection and ends in
`BootstrapDone` only if every chunk was queued on it; any failure or reconnect
abandons it without `Done` and the joiner re-requests.

Each stream is paced to `MAREKVS_BOOTSTRAP_RATE_MB` (64 MiB/s; `0` = unlimited),
so a donor sends at most 8 × 64 MiB/s = 512 MiB/s with the defaults. Lower either
knob when donors' disks or links cannot take that next to client traffic.

### Joining from a backup (seed mode)

A replaced node or a scale-up node can start from a backup instead of an
empty disk ([Backup & restore](../backup/#seeding-a-node-from-a-backup)). It
still holds the join gate, but instead of streaming each partition it checks
its copy against a live co-owner, range by range, and fetches only the
ranges that differ; records no live owner holds are dropped, so keys deleted
since the backup stay deleted. Partitions it cannot verify fall back to the
stream above, and partitions it will not own are deleted before it goes
`Active`. It needs at least one `Active` co-owner per partition, so it is for
joining a **live** cluster; a whole-cluster recovery uses cluster-mode restore.

## Planned leave (Kubernetes drain)

SIGTERM, or a preStop hook calling `/drain`, sets the node to `Leaving`:

1. Placement does not change: HRW ignores the phase, so the node keeps its
   partitions, but it is no longer `H1` of any partition that has an Active
   owner. It still serves clients and replication.
2. On SIGTERM the node waits 2 s for the phase to gossip out, then up to 7 s
   more until every connected peer has acknowledged its replication ring
   (`pending_backlog() == 0`), and exits. (`/drain` only sets the phase;
   `/undrain` reverts it.)
3. Once it is gone from the view its partitions move to new owners exactly as
   after a [crash](#crash-handling), repair delay included. A rolling restart
   drains every pod in turn, and the delay is what lets each one come back to
   cursor catch-up instead of a re-replication. A permanent scale-down pays
   the delay once: its partitions stay at `N−1` homes for 30–40 s longer
   before the new owners copy them. Writes still reach all `N` current owners
   in that time.

## Crash handling

1. Phi-accrual marks the node `Down` (~5 s) and it leaves the view; placement
   recomputes. A node that restarts before that shows up as `Joining`, which
   takes it out of placement the same way.
2. Each node that gains partitions this way (it was Active and owned them
   not, an old owner dropped out of placement) delays their repair by
   `repair_delay` = 30 s plus a uniform per-partition jitter of up to 10 s
   (`MAREKVS_REPAIR_DELAY_MS`, `MAREKVS_REPAIR_DELAY_JITTER_MS`; a delay of `0`
   disables it). While a partition is delayed the new owner:
   - starts no bootstrap stream and no Merkle exchange for it, and answers no
     `MerkleRoot` for it. Every few rounds it offers its own copy push-only,
     like stranded data, so writes it accepted reach a settled owner;
   - serves reads of it by read-through from the surviving owners (and caches
     what it fetches under a lease) instead of from its incomplete copy;
   - refuses to be a bootstrap or seed-sync source for it, and does not answer
     fetches for it.

   Writes are never held: the new owner accepts them, and every write is
   pushed to all current owners as usual. Nothing is deleted. The delay only
   defers copying the partition, so it cannot lose data.
3. Every node sees the same transitions, so every node knows which owners were
   just promoted. Until their delay can have ended, those owners are the last
   choice as anti-entropy peer, read-through target and bootstrap source; the
   surviving owners keep exchanging with each other.
4. If the lost node comes back first (Active again within the delay), it
   outranks the new owner again, the partitions leave the new owner's
   ownership (they become cold there), and the delay is cancelled. The returned
   node catches up by `ResumeFrom` and anti-entropy.
5. When the delay ends the new owner repairs the partition from a surviving
   owner. If it holds nothing for it, it bootstraps it with the
   [join protocol](#join-bootstrap) (its reads stay read-through until
   `BootstrapDone`). If it already holds part of it (cold data or cached keys),
   it starts a Merkle exchange at once, and the regular rounds finish it.
6. HRW scatters a dead node's ~`P/n` partitions evenly across survivors, so
   repair fan-in is inherently balanced, and the jitter spreads the start of
   the streams over 10 s.

`marekvs_repair_delayed_partitions` counts the partitions still waiting,
`marekvs_repair_streaming_partitions` those whose repair stream is in flight, and
`marekvs_repair_delay_partitions_total{event}` counts `delayed`, `released`
(repair started) and `cancelled` (the owner came back).

Gossip detects dead *nodes*; the mesh detects dead *connections*. Every ctl and
bulk connection pings its peer each second (`MAREKVS_MESH_PING_INTERVAL_MS`) and
is closed after 3 s without inbound bytes (`MAREKVS_MESH_IDLE_TIMEOUT_MS`), then
redialed with `ResumeFrom`. That catches a wedged-open connection TCP alone never
reports; closures count in `marekvs_mesh_conn_timeouts_total`.

## Minimum node floor

`min_nodes = N = 3`. Below the floor, placement returns fewer than `N` distinct
owners (the top-N dedupes), and the system **keeps serving** (AP) — but some
partitions run under-replicated, so one more failure risks data loss on them.

These are signals, not stoppage:

- gauges `marekvs_underreplicated_partitions`, `marekvs_effective_rf_min`;
- `INFO replication` → `cluster_degraded:1`;
- readiness stays green (degraded ≠ down);
- a PodDisruptionBudget with `maxUnavailable: 1` allows only one *voluntary*
  eviction at a time.

## Membership-view divergence

<a name="divergence"></a>
Two nodes may briefly compute different `owners(pid)` / `H1(pid)` during
propagation (≤ a few gossip rounds, ≈ 1–2 s). This is the AP fine print, and
every case is self-healing:

| Case | Effect | Heal |
|---|---|---|
| **Two H1s** | both fan out to subscribers | harmless duplicates (idempotent merges) |
| **Zero H1s** (each thinks the other is it) | subscriber pushes miss | repaired by AE — this path is what actually consumes the 15 s [staleness bound](../consistency/#staleness-bound) |
| **Fetch misroute** | a `Fetch` hits a non-owner | it answers from cold data or redirects to its own current H1 view; one extra hop, client-visible only as latency |

The churn tests target exactly these windows.

## Where to go next

- How ownership drives the write path: [Replication](../replication/#topology).
- The bound that heals divergence: [Consistency & anti-entropy](../consistency/).
- Running it on Kubernetes: [Quickstart](../quickstart/).
