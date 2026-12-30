---
title: Consistency & anti-entropy
description: The two-layer anti-entropy model, the derived 15 s staleness bound, tombstone GC, TTL convergence, HLC discipline — and the canonical defaults table.
---

marekvs is eventually consistent, but *bounded*-eventually: the requirement is
that stale records never live for long. This page is the mechanism and the math
behind the **15 s worst-case, milliseconds-typical** staleness bound the
[overview](../overview/#published-guarantees) promises.

Anti-entropy (AE) runs in **two layers**, log-first with Merkle as a backstop.
Both run **only between home replicas** — interest replicas get their bound from
connection-scoped leases ([replication](../replication/#interest-subscriptions))
and never participate in AE.

## Layer 1 — sequence-cursor catch-up

<a name="layer-1"></a>
Every node persists `applied_seq[origin_node]` in the `meta` CF, updated as
`ReplBatch`es are applied (each batch carries the origin's `first_seq`). On
(re)connect to a peer, a node sends `ResumeFrom{origin: self, seq}`; if the
peer's [replication ring](../replication/#replication-ring--backpressure) still
holds that seq, it replays from there.

This is the **log-first resume**: it covers restarts and brief blips at
near-zero cost, and it is exact — no digests, no scanning. Merkle exchange only
runs when the log has already rolled past the gap.

## Layer 2 — per-partition Merkle exchange

<a name="layer-2"></a>
Per owned partition, a 2-level digest:

- **256 leaf buckets**: `bucket = xxh3_64(ikey) & 0xFF`.
- **Bucket digest** = XOR-fold of `xxh3(ikey ‖ hlc ‖ value_hash)` over the
  bucket's records. XOR is commutative, so no sorting is needed. Digests are
  **content-aware** (`value_hash = xxh3(stored bytes)`), not just version-aware.
- **Root** = xxh3 over the 256 bucket digests.

```note
**Why content-aware.** Merged CRDT records (PN counters, HLL) can hold
*different* slot sets under the *same* envelope version (symmetric max). An
`(ikey, hlc)`-only digest would call two divergent replicas identical and repair
would never fire — the chaos-suite clock-skew finding (design/10). Keying the
digest on `value_hash` too makes equal-version / different-content records repair
in both directions.
```

Buckets are **dirty-marked** by the commit hook (a bit set, nothing else) and
recomputed lazily by prefix scan at sync time. A bucket is ~1/256 of a
partition (≈1/1M of the keyspace), so scan cost is bounded and the hook never
needs old values. Its root is cached together with the partition generation
read in the same shard job as the scan (optionally run off the shard under a
[read view](#read-views)), so a partition under steady writes still
gets a root every round.

### Read views

<a name="read-views"></a>
A **read view** is a pinned ondaDB snapshot with a hard hold bound, used for
reads that should not occupy a shard thread:

- **Anti-entropy**, only with `MAREKVS_READ_VIEW_AE=on` (default off): digests
  and roots, the `MerkleBuckets` responder, `BucketKeys` and serving
  `RequestKeys`. Reads that justify a deletion (the gc_grace rejoin drop) and
  partitions with a cold marker always stay on the shard. Independently of the
  setting, `MerkleBuckets` answers from one pass instead of one scan per
  differing bucket.
- **`KEYS`, `SCAN`, `RANDOMKEY`, `DBSIZE`, `INFO keyspace`, `FLUSHALL`** walk
  the keyspace off shard 0, in chunks that re-pin every 15 s, so they no longer
  stall every key on shard 0 and always complete. **`SCAN` holds no snapshot
  between calls**: its guarantee is Redis's (a key present for the whole
  iteration is returned at least once; keys added or removed during it may or
  may not appear).
  `FLUSHALL` enumerates the same way, so on a walk longer than one chunk a key
  created after the `FLUSHALL` started may still be deleted by it (Redis
  allows this too; only keys that existed when it started are guaranteed gone).

A view is consistent against writes, not against time (TTL keeps running).
Every user falls back to the on-shard read when a pin is refused (limit, disk
or compaction-debt write stop, or `MAREKVS_READ_VIEWS=off`). A watchdog revokes
any view past its deadline (ceiling `MAREKVS_READ_VIEW_MAX_HOLD_MS`, 30 s);
while a view is held, compaction retains at most the bytes written during the
hold. Alert on `marekvs_read_view_oldest_age_seconds > 60` for a minute, or on
any increase of `marekvs_read_view_revoked_total`.

### Round protocol

Every `ae_round = 5 s` (plus jitter), each node walks its owned partitions in
rotation and, for each, picks a random other owner (pairwise, Dynamo-style):

```text
for each owned pid this round:
    peer = random other member of owners(pid)
    → MerkleRoot{pid, root}
    if roots differ:
        ← MerkleBuckets{pid, [256 × u64]}
        → per differing bucket: BucketKeys{pid, bucket, [(ikey_hash, hlc, value_hash)]}
        ↔ push/pull ReplOps for keys whose hlc or content differs or that are missing
```

Exchange messages travel on the `ctl` connection and are handled on the
receiver's heavy lane, a task separate from replication and fetches. Steady-state cost is one 12-byte root
per (pid, round-participation) — tens of KB/s per node even on a 50-node
cluster. Repair cost is proportional to the actual diff, which per-element keys
keep minimal.

## Staleness bound

<a name="staleness-bound"></a>
A committed write can be missing on some home only if its replication push
failed (peer down, ring overrun, or membership-view divergence). Then:

```text
staleness ≤ AE rotation delay + round exchange time
rotation delay ≤ ae_round × ceil(owned_pids / ae_partitions_per_round)
```

Owned pids shrink with cluster size (≈ `4096 × N / n`), so the bound is sized
for the worst supported small cluster:

- **n ≥ 24**: all owned pids fit in one round → bound ≈ `2 × ae_round + 1 s ≈ 11 s`.
- **n = 3** (floor): by default every round walks every owned pid
  (`MAREKVS_AE_PARTITIONS_PER_ROUND=0`), so the rotation delay is one round at
  any cluster size.

**Published bound: 15 s worst case** (2 rounds + exchange + margin);
**typical: replication-push latency, single-digit milliseconds.** The single
knob to tighten it is `ae_round`, and cost scales linearly.

`MAREKVS_AE_PARTITIONS_PER_ROUND` caps the pids probed per round, for nodes that
own very many partitions; a rotating cursor still covers every pid. Setting it
stretches the rotation delay to `ceil(owned_pids / cap)` rounds, so the 15 s
bound only holds while that stays at 2 or less.

A partition a node gains because an owner dropped out of placement is not
repaired for the [repair delay](../membership/#crash-handling) (30–40 s). That
node reads it through the surviving owners in the meantime, and its peers run
their anti-entropy with the survivors, so the bound above still holds for what
clients read.

For interest replicas, the bound is ≤ the home bound plus push latency while
connected; after a disconnect it is bounded by liveness detection plus
revalidation on the next read. A wedged-open connection is closed by the mesh
idle timeout (3 s without inbound bytes); the 60 s lease timer stays the ceiling.

## Tombstone lifecycle & GC safe point

A delete is never a raw storage delete at write time — it is an envelope with
the tombstone flag set (and, for element removes, the observed dots). GC works
off the storage engine's per-key TTL:

- Every tombstone is kept until **`gc_grace` (1 h) after the delete**, as an
  ondaDB per-key TTL, so the engine purges it automatically at the safe point —
  no sweep needed. The time counts from the tombstone's own HLC, not from when
  this node stored it, so every replica purges it at the same moment, however
  late its copy arrived.
- A tombstone past its safe point is not stored where the key is absent, and
  anti-entropy ignores it. A replica that has not purged one yet cannot hand it
  back to one that has.
- **Safety invariant.** A replica partitioned or down longer than `gc_grace`
  may hold data whose covering tombstone was already purged elsewhere; merging
  it back would resurrect the delete.

The rejoin gate is enforced. An `alive:last` heartbeat persists while the node
is Active/Leaving. After an absence longer than `gc_grace`, the node stays
Joining while its data-bearing home partitions synchronize with their
pre-outage co-owners. Stale extras are dropped locally without replication;
only after synchronization does the node regain normal push eligibility.


Interest replicas cannot resurrect by construction: they never push AE, and
lease-gated reads revalidate against homes.

Consumer groups follow the same lifecycle: an acknowledged pending entry, a
deleted consumer and a destroyed group are tombstones, purged after
`gc_grace`. A replica back after a longer absence could otherwise re-deliver an
old pending entry as unacknowledged, which is the at-least-once direction.

## Consumer groups

Group state converges like every other record, but one property is not a
merge property: two consumers must not both receive a new entry. A merge can
only decide afterwards which of two deliveries owns the entry. marekvs avoids
the double delivery instead of repairing it: every consumer-group command runs
on the stream partition's primary home, which serializes the stream's
deliveries in one shard job per command
([details](../data-model/#where-group-commands-run)). The guarantee therefore
holds exactly while the nodes agree on that home and can reach it; a node cut
off from it serves group commands from its own replica (AP), and a membership
change can briefly give a stream two homes. Delivery across nodes is
at-least-once, never at-most-once: the records always converge to one owner
per pending entry and the furthest cursor, and no entry is dropped from the
pending list except by an acknowledgement or `DELCONSUMER`.

## TTL convergence

<a name="ttl-convergence"></a>
- Deadlines are **absolute milliseconds**, set once at the origin, shipped in
  the envelope, never recomputed per hop.
- **Reads** evaluate `now ≥ deadline` on the local clock: from its deadline on,
  an expired key is absent on every replica, modulo clock skew.
- **Stored state** changes only through the expiry sweep. Each replica's sweep
  writes the key's expiry tombstone once its own clock passes
  `deadline + ttl_skew_grace` (5 s, `MAREKVS_TTL_SKEW_GRACE_MS`; `0` = at the
  deadline). The tombstone is built from the record alone, with
  `hlc = HLC(deadline, 0)` and the record's origin, so every replica writes the
  identical bytes. It is an ordinary write: the first sweeper's copy is pushed
  to the other homes and merged like any delete, and any pre-expiry version
  loses against it.
- `EXPIRE` / `PERSIST` / `EXPIREAT` are ordinary LWW envelope writes and
  replicate like any write.

Merkle digests hash the stored records `(ikey, hlc, value_hash)`. They look at
the clock only to leave out records past their
[GC safe point](#tombstone-lifecycle-gc-safe-point), never for a TTL deadline.
From the deadline until the first replica's sweep, every replica
holds the same expired record, so digests agree. They differ only from the
first tombstone commit until it arrives elsewhere, normally milliseconds by the
push path. If anti-entropy runs in that window, the tombstone, the newer
version, goes one way and the digests converge.

The grace exists because of clock skew between replicas. As long as skew stays
below 5 s:

- A tombstone only reaches replicas whose own clock already treats the key as
  expired. No replica sees a key vanish before its own deadline, and an expiry
  tombstone never carries an HLC ahead of the receiver's wall clock. Without
  the grace, the fastest clock's tombstones would arrive "from the future" and
  pull the other HLCs forward, or trip the `max_clock_drift` clamp.
- A write that replaces a key just before its deadline (a `SET`, or an
  `EXPIRE` / `PERSIST` that extends it) reaches every replica before any of them
  sweeps, provided its push takes less than the grace minus the skew. The
  sweep then finds the new record and writes nothing. Without the grace, a
  replica with a faster clock could tombstone the old version first. That
  tombstone is stamped at the deadline, after the replacing write, so it would
  win the merge everywhere and the write would be lost. A push that misses the
  window, for example because the peer is down, can still lose that race.

Digests deliberately do **not** drop records that have merely expired. A clock-based exclusion
would make two replicas' digests differ, around every deadline, for as long as
their clocks differ, and anti-entropy would repair the record back and forth
in that window.

The cost is that an expired record stays on disk 5 s longer. Keep the grace
uniform across the cluster and above the worst clock skew you expect.

A record whose own HLC is above its deadline is never tombstoned. This happens
when the record is written by a node whose HLC runs ahead of its wall clock,
with a TTL shorter than that lead. The expiry tombstone would lose the merge,
so the sweep writes nothing. The record stays invisible to reads, and the
storage TTL purges it at `deadline + gc_grace`.

## Idle expiry and cold data cleanup

Each shard discovers TTLs only in its own partitions, with a quantum of at most
128 records, eight partitions and a 2 ms elapsed-time target. One iterator step
or storage commit can exceed that target; the elapsed budget is checked between processed records.
Discovery also runs between foreground jobs, so busy clients cannot starve it.

A completed partition with no TTLs parks without opening more expiry iterators.
Partitions with future TTLs wait until their earliest deadline plus the
[skew grace](#ttl-convergence). Committed writes,
replication, bootstrap and local range deletion invalidate the affected partition;
restart requires fresh discovery. Wall-clock changes are rechecked within one
second. This preserves expiry while eliminating repeated scans of persistent data.

Cold data remains available for stranded-record anti-entropy after ownership
loss. Cleanup requires the node itself to be Active (not joining or leaving),
the configured retention delay (15 minutes by default),
a healthy full owner set, no active rejoin, and clean proof exchanges (three by default, configured with
`MAREKVS_COLD_PURGE_CLEAN_ROUNDS`) for
the current data generation and membership epoch. A feature-negotiated request
nonce binds each reply to its peer and request; stale, duplicate and prior-boot
replies cannot authorize deletion. Older peers continue ordinary replication and
anti-entropy, but cannot supply cleanup proofs until upgraded.

The final eligibility check, bounded empty probe and local range delete run on
the owning shard under a stable placement view. An already empty partition emits
no new range tombstone. Clean proofs are rebuilt after restart.

The range delete masks the partition at once but frees no disk by itself. Once
per sweep, the store's reclaim worker flushes the tombstone into an SSTable and
unlinks the tables it wholly covers, and in `compact` mode also compacts the
partially covered ones. See [Disk reclaim after a rebalance](../disk-reclaim/).

Observe `marekvs_expiry_iterators_total` and `marekvs_expiry_records_total` to
check that discovery settles. `marekvs_db_range_fragments` counts catalogued SST
fragments only; the separate memtable and range-cache memory gauges expose
in-memory range tombstones and retained fragment snapshots. See
[Testing](../testing/) for deterministic CI regressions and disposable benchmarks.

## HLC discipline

The full layout is in the [data model](../data-model/#hybrid-logical-clock);
the rules that matter for convergence:

- One process-wide HLC (an atomic `u64`). Local event:
  `max(prev + 1, wall << 16)`. Receive: `max(local, remote) + 1`.
- **The receive rule runs at the replication apply point** (`apply_op` in
  marekvs-repl): every ingested record's HLC is observed before it is merged.
  This is load-bearing. Without it, a node with a lagging wall clock that reads a
  value and then overwrites it stamps the overwrite *below* the value it
  causally read, and the overwrite loses LWW everywhere.
- LWW total order is `(hlc, origin)`; equal pairs denote the identical write.
- A remote HLC more than `max_clock_drift = 5 s` ahead of local wall clock is
  clamped with a loud log. NTP is assumed on k8s nodes; the receive-max rule
  keeps causally-related updates ordered even under skew.

```note
The clock-skew failure above was found in practice on Apple containers
(per-container VMs with skewed clocks). Docker Compose shares one VM clock and
cannot reproduce it, so the apple-container cluster test (`just apple-test`) is
also the clock-skew regression test.
```

## Defaults table

<a name="defaults-table"></a>
This is the **single source of truth** for every tunable — other pages reference
it and never restate values.

The **Where set** column says how a value is changed:

- `env VAR` — startup environment variable (restart to change).
- `const (crate)` — compile-time constant (rebuild to change).
- `manifest` — the k8s pod spec.

**Runtime** = adjustable on a live node without a restart. `CONFIG SET` applies
these live keys — `requirepass`, `lua-time-limit` (alias
`busy-reply-threshold`), `loglevel`, `read-profiling`, `cluster-redirects` and
the `budget-*-ms` timings — and accepts-but-ignores everything
else. All runtime changes are ephemeral: the env is the source of truth again
after a restart (`CONFIG REWRITE` is a no-op; the k8s manifest is the durable
config).

| Parameter | Default | Where set | Notes |
|---|---|---|---|
| replicas N | 3 | env `MAREKVS_REPLICAS_N` | per-key homes; also the minimum node floor; must match cluster-wide |
| partitions P | 4096 | const (marekvs-core `PARTITIONS`) | fixed at cluster creation; u16 prefix, 12 bits used |
| shard threads | cores − 2, min 2 | env `MAREKVS_SHARDS` | storage/execution threads per node |
| gossip interval | 500 ms | const (marekvs-server) | chitchat |
| failure detection | ~5 s | chitchat defaults | phi-accrual |
| gossip dead-node grace | 1 h | const (marekvs-cluster) | chitchat `marked_for_deletion_grace_period` |
| ae_round | 5 s + 0–2 s jitter | const (marekvs-repl `AE_ROUND`) | jitter is uniform 0–2 s |
| ae_partitions_per_round | 0 (all owned pids) | env `MAREKVS_AE_PARTITIONS_PER_ROUND` | cap on pids probed per round; a rotating cursor covers the rest in later rounds |
| stranded-record AE | every 3rd round | const (marekvs-repl) | push-only roots for non-owned pids with local data (chaos finding, design/10) |
| **published staleness bound** | **15 s worst / ms typical** | derived | derivation above |
| merkle buckets / partition | 256 | const (marekvs-repl `BUCKETS`) | content-aware digests: (ikey, hlc, value_hash) |
| read views | on | env `MAREKVS_READ_VIEWS` | `off` = AE and keyspace walks read on the shard as before |
| AE read views | off | env `MAREKVS_READ_VIEW_AE` | `on` = anti-entropy scans run off the shard under views |
| read view limit | 4 | env `MAREKVS_READ_VIEW_MAX_LIVE` | over it a pin is refused and the caller reads on the shard |
| read view hold ceiling | 30 s | env `MAREKVS_READ_VIEW_MAX_HOLD_MS` | watchdog revocation; per purpose `MAREKVS_READ_VIEW_{AE,BOOTSTRAP,KEYSPACE}_HOLD_MS` (10 s / 15 s / 30 s); metrics `marekvs_read_view_*` |
| interest_lease | 60 s | const (marekvs-repl `INTEREST_LEASE`) | connection-scoped; a lease is refreshed by the next read-through fetch after it expires |
| read-through fetch timeout | 300 ms | const (marekvs-repl `FETCH_TIMEOUT`) | miss → serve local/empty, AE reconciles |
| mesh ping / idle timeout | 1 s / 3 s | env `MAREKVS_MESH_PING_INTERVAL_MS` / `MAREKVS_MESH_IDLE_TIMEOUT_MS` | a connection silent for the timeout is closed and redialed; catches wedged-open connections |
| interest_max_entries | 1,000,000 | env `MAREKVS_INTEREST_MAX_ENTRIES` | at the cap new registrations are rejected (refreshes still apply), counted in `marekvs_interest_rejected_total`; expired entries are dropped each AE round |
| replication ring | 128 MiB / 262,144 ops | const (marekvs-repl `RING_MAX_*`) | overrun → ring gap warning + AE backstop |
| repl batch | 256 ops or 1 MiB | const (marekvs-repl `BATCH_MAX_OPS`, `BATCH_MAX_BYTES`) | pumped after a ring notify plus the linger, or on a 50 ms tick |
| repl linger | 2 ms | env `MAREKVS_REPL_LINGER_US` | after a ring notify the sender waits up to this long for a batch to fill; a full batch is sent at once; `0` = pump on every notify |
| per-peer unacked window | 4 MiB | env `MAREKVS_REPL_WINDOW_BYTES` | advanced by `AckSeq`; a full window stalls that peer only, entries stay in the ring |
| ring high-water persist | 1 s | const (marekvs-repl) | restart resumes seq space +1,000,000 above persisted HW |
| mesh writer queue | 4096 msgs | const (marekvs-repl) | per-peer, per-lane |
| mesh reconnect backoff | 100 ms → 5 s | const (marekvs-repl) | exponential |
| repair_delay | 30 s + 0–10 s jitter | env `MAREKVS_REPAIR_DELAY_MS` / `MAREKVS_REPAIR_DELAY_JITTER_MS` | wait before repairing partitions gained through a lost owner; per-partition uniform jitter; `0` = repair at once; see [crash handling](../membership/#crash-handling) |
| ttl_skew_grace | 5 s | env `MAREKVS_TTL_SKEW_GRACE_MS` | the expiry sweep writes tombstones at deadline + grace (reads expire at the deadline); uniform cluster-wide, above clock skew; see [TTL convergence](#ttl-convergence) |
| gc_grace | 1 h | const (marekvs-engine `GC_GRACE`) | tombstone TTL; rejoin stays Joining until synchronization with pre-outage co-owners |
| expiry sweep budget | 128 records / 8 partitions / 2 ms target | const (marekvs-engine) | fair partition discovery and deadline scheduling between shard jobs |
| max_clock_drift | 5 s | const (marekvs-core `MAX_CLOCK_DRIFT_MS`) | remote HLC clamp + loud log |
| bootstrap chunk | 256 records or 1 MiB | const (marekvs-repl `BOOTSTRAP_CHUNK_OPS`) | bulk lane |
| bootstrap streams | 8 | env `MAREKVS_BOOTSTRAP_MAX_STREAMS` | partitions (and seed-sync serves) a donor streams concurrently; the rest wait for a slot; streams read on the shard and pin no read view |
| bootstrap rate | 64 MiB/s per stream | env `MAREKVS_BOOTSTRAP_RATE_MB` | `0` = unlimited |
| cold_purge_delay | 15 m | env `MAREKVS_COLD_PURGE_SECS` | generation/epoch-fenced local cleanup after fresh clean proofs; see above |
| terminationGracePeriodSeconds | 60 | manifest (k8s/statefulset.yaml) | drain typically completes in ~3 s |
| listen addresses | :6379 / :7373 / :7946 / :9121 | env `MAREKVS_{RESP,MESH,GOSSIP,METRICS}_ADDR` | RESP / mesh / gossip(UDP) / metrics+probes |
| node identity | hostname ordinal, else 0 | env `MAREKVS_NODE_ID` | `marekvs-3` → 3; StatefulSet needs no per-pod config |
| data dir | `.data/n0` | env `MAREKVS_DATA_DIR` | |
| seeds | empty | env `MAREKVS_SEEDS` | chitchat re-resolves DNS names continuously |
| advertise IP | 127.0.0.1 | env `MAREKVS_ADVERTISE_IP` | `auto` = self-detect the pod IP |
| cluster name | `marekvs` | env `MAREKVS_CLUSTER` | gossip cluster isolation |
| requirepass | off | env `MAREKVS_REQUIREPASS` | runtime via `CONFIG SET requirepass`; new connections need the new password, authenticated sessions stay |
| upstream Redis master | none | env `MAREKVS_REPLICAOF` | runtime via `REPLICAOF`/`SLAVEOF`; live-migration ingest, node stays writable |
| cluster redirects | on | env `MAREKVS_CLUSTER_REDIRECTS` | `MOVED` for self-identified cluster clients only; runtime via `CONFIG SET cluster-redirects yes\|no`; see [Cluster protocol](../cluster-protocol/#moved-redirects) |
| redirect settle window | 5000 ms | env `MAREKVS_CLUSTER_REDIRECT_SETTLE_MS` | no `MOVED` until the membership view has been unchanged this long, nor while the node is Joining |
| script time limit | 20 ms | env `MAREKVS_SCRIPT_TIME_LIMIT_MS` | runtime via `CONFIG SET lua-time-limit` (alias `busy-reply-threshold`); applies from the next EVAL |
| Lua allocator limit | 16 MiB | const (marekvs-engine) | per script VM |
| blocking-list poll | 50 ms | const (marekvs-engine `POLL_MS`) | BLPOP/BRPOP wakeup granularity |
| blocking-stream poll | 50 ms | const (marekvs-engine `BLOCK_POLL_MS`) | XREAD / XREADGROUP wakeup granularity |
| consumer-group forward timeout | 2 s | const (marekvs-repl `GROUP_FORWARD_TIMEOUT`) | a forwarded group command with no answer replies `TRYAGAIN` |
| ondaDB sync_mode | Interval, 128 ms | ondadb default | durability window per node |
| log level | `info,chitchat=warn` | env `RUST_LOG` | runtime via `CONFIG SET loglevel`; Redis levels map to tracing, any other value is a raw filter spec |

## Where to go next

- How writes are pushed before AE ever runs: [Replication](../replication/).
- Join, leave, and failure detection: [Cluster membership](../membership/).
- The guarantees this all backs: [Overview](../overview/#published-guarantees).
