# 05 — Consistency, Anti-Entropy & the Staleness Bound

The requirement: *"we need to make 100% sure that we don't have stale records
for a longer period of time."* This document is the mechanism and the math.

Two layers, log-first with Merkle as backstop. Both run **only between home
replicas** — interest replicas get their bound from connection-scoped leases
([04-replication.md](04-replication.md#interest-subscriptions)) and never
participate in anti-entropy (AE).

## Layer 1 — sequence-cursor catch-up

Every node persists `applied_seq[origin_node]` in the `meta` CF, updated as
`ReplBatch`es are applied (each batch carries the origin's `first_seq`).
On (re)connect to a peer, a node sends `ResumeFrom{origin: self, seq}`; if the
peer's replication ring still holds that seq, it replays from there. This
covers restarts and brief blips at near-zero cost, and is exact (no digests).

## Layer 2 — per-partition Merkle exchange

Per owned partition: a 2-level digest.

- **256 leaf buckets**: `bucket = xxh3_64(ikey) & 0xFF`.
- **Bucket digest** = XOR-fold of `xxh3(ikey ‖ hlc ‖ value_hash)` over the
  bucket's records — commutative, so no sorting needed. Digests are
  **content-aware** (`value_hash = xxh3(stored bytes)`), not just
  version-aware: merged CRDT records (PN counters, HLL) can hold *different*
  slot sets under the *same* envelope version (symmetric max), so an
  `(ikey, hlc)`-only digest calls two divergent replicas identical and
  repair never fires (chaos clock-skew finding, design/10).
- **Root** = xxh3 over the 256 bucket digests.

Buckets are **dirty-marked** by the commit hook (a bit set, nothing else) and
recomputed lazily by prefix scan at sync time. Scan cost is bounded (a bucket
is ~1/256 of a partition ≈ 1/1M of the keyspace) and avoids needing old values
inside the hook. The partition generation is read in the same shard job as
the scan, so the `(generation, digests)` pair is exact. With
`MAREKVS_READ_VIEW_AE=on` the scan instead runs **off the shard thread under a
read view** (below): one short shard job reads the generation and pins the
view, and the walk runs on the blocking pool; the pair stays exact because the
commit hook bumps the generation on that shard thread. It is off by default: a
local benchmark (3 nodes, RF 3, ~75 records per partition) showed no change in
foreground p99.9, because partition scans that small do not stall a shard.

Per-partition **roots are cached** with the generation they describe: a root is
rescanned only when the commit hook has dirtied the pid since the last scan
(and the cached generation is no longer current), or after a 10-min TTL (ondaDB's
TTL backstop purges expired records *without* a commit hook, so a purely
dirty-driven cache could hold a stale root forever on a quiescent pid).
Quiescent partitions therefore cost no scan per round;
`marekvs_ae_digest_scans_total` counts real scans. An empty partition's root
is the documented `0` sentinel (it was previously a nonzero xxh3-of-zeros
constant, so the stranded-AE "no local data" skip never fired).

A root computed while writes continue is still cached (it describes its own
generation, read in the scan job); the lookup simply will not use it once the
generation moves on. Earlier releases read the generation off-shard before and
after the scan and failed the round on any difference, so a partition under
steady writes could go without a root for as long as the writes lasted
(`marekvs_ae_scan_failures_total`).

### Read views

A **read view** (`store::read_view::ReadView`) is a registered ondaDB
`SnapshotHandle` with a hard hold bound, for reads that must outlive one shard
job or run off the shard thread. A view pinned inside a shard job is a command
boundary for every partition that shard owns (and only those); a view pinned
anywhere else is one engine sequence, not a command boundary. A view is stable
against **writes**, not against time: ondaDB TTL is evaluated on the wall
clock, so a record whose engine TTL passes during the hold disappears from
later reads of the same view.

Users:

- **Anti-entropy** (only with `MAREKVS_READ_VIEW_AE=on`): digests/roots, the
  `MerkleBuckets` responder, `BucketKeys` and the serving branch of
  `RequestKeys`. Whatever the setting, `MerkleBuckets` is one read (one pass
  for the digests and the entries of every differing bucket; a second pass
  only past 262,144 records, which bounds the buffer at 8 MiB) instead of a whole-partition scan per differing
  bucket, and `MerkleRoot` reuses the digests its root was just computed from. The
  gc_grace rejoin branch of `RequestKeys` deletes what it reads and therefore
  reads **on the shard**: evidence for a destructive action is never read
  through a view. Partitions with a cold marker are read on the shard too, so a
  purge's excise never waits on AE.
- **Whole-keyspace walks** (`KEYS`, `SCAN`, `RANDOMKEY`, `DBSIZE`/`INFO
  keyspace`, `FLUSHALL` enumeration): read off shard 0 in chunks; a chunk that
  runs half the keyspace deadline re-pins and continues from the same key, so a
  walk always completes and is never revoked. **`SCAN` holds no snapshot
  between calls**: one view per call, dropped before the reply, so the
  guarantee stays Redis's (a key present for the whole iteration is returned at
  least once). `FLUSHALL` is point-in-time per chunk too: on a long walk, a key
  created after it started may still be deleted by it, which Redis also allows.

Every user falls back to its on-shard read when a pin is refused: at
`MAREKVS_READ_VIEW_MAX_LIVE` live views, while the disk or compaction-debt
write stop is set (a node short of space needs compaction, and a pin works
against it), or with `MAREKVS_READ_VIEWS=off`. A watchdog in the 2 s stats task
revokes any view older than its purpose deadline; reads through a revoked view
fail, and a scan in progress stops within 256 records. `Store::close` revokes
every view before closing the database. The reclaim worker waits (≤ 5 s) for
views pinned before an excise to drop, since ondaDB excises no table a live
pin older than the range delete can see.

**Space bound.** While a view is held, compaction keeps versions newer than its
sequence, bottom-level tombstones and expired values newer than it, and tables
under a newer range delete. The extra bytes are at most what is written during
the hold: `write rate × MAREKVS_READ_VIEW_MAX_HOLD_MS` (50 MiB/s × 30 s ≈
1.5 GiB), released by the next compaction after the view drops. AE views are
held for one partition scan (microseconds to milliseconds in practice).
Alert on `marekvs_read_view_oldest_age_seconds > 60` for 1 minute, or on any
increase of `marekvs_read_view_revoked_total`.

### Round protocol

Every `ae_round = 5 s` (±20 % jitter), each node walks its owned partitions in
rotation, ≤ `ae_partitions_per_round` per round
(`MAREKVS_AE_PARTITIONS_PER_ROUND`, default 0 = all owned; a cap rotates a
per-round probe cursor):

```
for each owned pid this round:
    peer = random other member of owners(pid)        # pairwise, Dynamo-style
    → MerkleRoot{pid, root}
    if roots differ:
        ← MerkleBuckets{pid, [256 × u64]}
        → per differing bucket: BucketKeys{pid, bucket, [(ikey_hash, hlc, value_hash)]}
        ↔ push/pull ReplOps for keys whose hlc or content differs or that are missing
```

Runs on the `bulk` connection, lz4-framed. Steady-state cost: one 12-byte root
per (pid, round-participation) — with 4096 partitions × 3 owners spread over a
50-node cluster, tens of KB/s per node. Repair cost is proportional to the
actual diff (per-element keys keep diffs minimal).

## Staleness bound

<a name="staleness-bound"></a>
A committed write can be missing on some home only if its replication push
failed (peer down, ring overrun, membership-view divergence). Then:

```
staleness ≤ AE rotation delay + round exchange time
rotation delay ≤ ae_round × ceil(owned_pids / ae_partitions_per_round)
```

Defaults: a 3-node cluster owns ≤ 4096 pids each → `ceil(4096/512) = 8` rounds
worst case... but owned pids shrink with cluster size (≈ 4096×3/n). We size the
published bound for the worst supported small cluster:

- **n ≥ 24**: all owned pids fit in one round → bound ≈ `2 × ae_round + 1 s ≈ 11 s`.
- **n = 3** (floor): 4096 owned pids → 8 rounds → 40 s at a 512 cap.
  Unacceptable; as implemented the default (cap = 0) probes **all** owned pids
  every round, so the ≤ 2-round bound holds trivially at any cluster size —
  cached roots keep the per-round cost proportional to *dirty* partitions, not
  owned partitions. Setting `MAREKVS_AE_PARTITIONS_PER_ROUND` trades rotation
  delay for a hard per-round ceiling
  (`rotation ≤ ae_round × ceil(owned_pids / cap)`).

**Published bound: 15 s worst case** (2 rounds + exchange + margin);
**typical: replication push latency, single-digit milliseconds.** The single
knob to tighten it is `ae_round`; cost scales linearly.

Interest replicas: ≤ home bound + push latency while connected; after a
disconnect, ≤ 3 s heartbeat detection + revalidation on next read. The
formerly pathological wedged-open connection is now closed by the mesh
heartbeat (ping every 1 s, close after 3 s without inbound bytes —
`MAREKVS_MESH_PING_INTERVAL_MS` / `MAREKVS_MESH_IDLE_TIMEOUT_MS`), bounding
detection at ~3 s; the 60 s lease timer remains the absolute backstop
(risky assumption 4, [00-overview.md](00-overview.md)).

## Tombstone lifecycle & GC safe point

Deletes are never raw storage deletes at write time — a delete is an envelope
with the tombstone flag (and, for element removes, observed dots). GC:

- Every tombstone carries **ondaDB per-key TTL = `gc_grace` = 1 h**
  (`MAREKVS_GC_GRACE_SECS`, must be uniform cluster-wide) → the
  storage engine purges it automatically at the safe point; no sweep needed.
- **Safety invariant**: a replica partitioned/down longer than `gc_grace` may
  hold data whose covering tombstone was already purged elsewhere; merging it
  back would resurrect deletes. Enforcement on rejoin (implemented): an
  `alive:last` heartbeat is written to `meta` every `min(gc_grace/4, 30 s)`
  while Active/Leaving; a node whose downtime exceeds `gc_grace` stays
  **Joining** (held by the join gate) and Merkle-syncs each data-bearing home
  partition against its **pre-outage co-owner** — placement computed with
  itself included — never a current-view owner, which after a long outage can
  be an empty crash-era owner whose want-set would destroy valid data. Stale
  extras (records only the rejoiner holds, HLC before its death) are
  **dropped** when the co-owner's `RequestKeys` enumerates them
  (commit-hook-suppressed delete, so the drops don't replicate) instead of
  served; every other requester is refused without deletion while rejoining,
  and outbound stranded-AE is suppressed. A sole survivor (no Active peers
  anywhere) stands down and serves — there is no one to sync against.
  `MerkleRootMatch{pid}` confirms each partition; its local data serves as a
  warm base — the diff is pulled, not re-streamed. Only then does the node
  regain push eligibility. *Pull-only-until-synced is the precise rule that
  prevents resurrection.* Metrics: `marekvs_rejoin_active`,
  `marekvs_rejoin_dropped_records_total`.
- Interest replicas cannot resurrect by construction: they never push AE, and
  lease-gated reads revalidate against homes.

## TTL convergence

- Deadlines are **absolute ms**, set once at origin, shipped in the envelope,
  never recomputed per hop. Every replica evaluates `now ≥ deadline` locally →
  convergence identical modulo NTP-level skew.
- Expiry is an **implicit tombstone** with `hlc = HLC(deadline, 0)`: any stale
  pre-expiry version loses the merge against expiry — no expiry messages
  needed, replicas can't disagree for longer than skew.
- Expired records are excluded from Merkle digests only after
  `deadline + ttl_skew_grace = 5 s`, so skewed replicas don't ping-pong
  repairs around the deadline.
- EXPIRE/PERSIST/EXPIREAT are ordinary LWW envelope writes and replicate like
  any write.

## HLC discipline (summary; layout in [02](02-data-model.md#hybrid-logical-clock))

- One process-wide HLC (atomic u64). Local event: `max(prev+1, wall<<16)`.
  Receive: `max(local, remote) + 1`.
- **The receive rule runs at the replication apply point** (`apply_op` in
  marekvs-repl): every ingested record's HLC is observed before it is merged.
  This is load-bearing, not bookkeeping: without it, a node with a lagging
  wall clock that reads a value and then overwrites it stamps the overwrite
  *below* the value it causally read — the overwrite loses LWW everywhere.
  Found in practice on Apple containers (per-container VMs with skewed
  clocks); Docker Compose shares one VM clock and cannot reproduce it. The
  apple-container cluster test (`just apple-test`) is therefore also our
  clock-skew regression test.
- Remote HLC > 5 s ahead of local wall clock → clamp + loud log
  (`max_clock_drift`). NTP assumed on k8s nodes; HLC's receive-max rule keeps
  causally-related updates ordered even under skew.
- LWW total order `(hlc, origin)`; equal pairs denote the identical write.

## Defaults table

<a name="defaults-table"></a>
Single source of truth — other documents reference, never restate, these.

**Where set** says what changing the value takes: `env VAR` = startup
environment variable (restart to change), `const (crate)` = compile-time
constant (rebuild to change), `manifest` = the k8s pod spec, `design` = a
design target **not yet implemented** (the Notes column says what the code
does instead). **Runtime** = adjustable on a live node without a restart.

`CONFIG SET` applies **three live keys** — `requirepass`, `lua-time-limit`
(alias `busy-reply-threshold`), and `loglevel` (a Redis level *or* a raw
tracing filter spec like `info,chitchat=debug`) — and accepts-but-ignores
everything else (Redis-client compat; config is env-driven). The upstream
master is changeable via the `REPLICAOF`/`SLAVEOF` command. All runtime
changes are **ephemeral**: the env is the source of truth again after a
restart (`CONFIG REWRITE` is a no-op — the k8s manifest is the durable
config).

| Parameter | Default | Where set | Runtime | Notes |
|---|---|---|---|---|
| replicas N | 3 | env `MAREKVS_REPLICAS_N` | no | per-key homes; also the minimum node floor; must match cluster-wide |
| partitions P | 4096 | const (marekvs-core `PARTITIONS`) | no | fixed at cluster creation; u16 prefix, 12 bits used |
| shard threads | cores − 2, min 2 | env `MAREKVS_SHARDS` | no | storage/execution threads per node |
| gossip interval | 500 ms | const (marekvs-server) | no | chitchat |
| failure detection | ~5 s | chitchat defaults | no | phi-accrual |
| gossip dead-node grace | 1 h | const (marekvs-cluster) | no | chitchat `marked_for_deletion_grace_period` |
| ae_round | 5 s + 0–2 s jitter | const (marekvs-repl `AE_ROUND`) | no | jitter is uniform 0–2 s, not ±20 % |
| ae_partitions_per_round | 0 = all owned pids | env `MAREKVS_AE_PARTITIONS_PER_ROUND` | no | default walks all owned pids (≤ 2-round rotation bound holds trivially); a cap rotates a per-round probe cursor |
| ae root cache TTL | 10 m | const (marekvs-repl `AE_ROOT_CACHE_TTL`) | no | roots rescanned only when the commit hook dirtied the pid or on TTL (ondaDB TTL purge bypasses the hook); `marekvs_ae_digest_scans_total` counts real scans |
| stranded-record AE | every 3rd round | const (marekvs-repl) | no | push-only roots for non-owned pids with local data (chaos finding, design/10); suppressed during a gc_grace rejoin |
| **published staleness bound** | **15 s worst / ms typical** | derived | — | derivation above |
| merkle buckets / partition | 256 | const (marekvs-repl `BUCKETS`) | no | content-aware digests: (ikey, hlc, value_hash) |
| interest_lease | 60 s | const (marekvs-repl `INTEREST_LEASE`) | no | connection-scoped |
| interest renew interval | — | design (15 s) | — | `InterestRenew` msg exists and is handled but never sent; leases refresh by re-fetch on expiry |
| read-through fetch timeout | 300 ms | const (marekvs-repl `FETCH_TIMEOUT`) | no | miss → serve local/empty, AE reconciles |
| peer heartbeat / timeout | 1 s / 3 s | env `MAREKVS_MESH_PING_INTERVAL_MS` / `MAREKVS_MESH_IDLE_TIMEOUT_MS` | no | every ctl+bulk connection pings; closed after the idle timeout without inbound bytes (`marekvs_mesh_conn_timeouts_total`); disconnect deregisters the peer entry, so `connected_peers` is truthful |
| interest_escalate | — | design (4096 keys/pid) | — | whole-partition escalation unimplemented |
| interest_max_entries | 1,000,000 | env `MAREKVS_INTEREST_MAX_ENTRIES` | no | reject-at-cap (refresh always allowed); a rejected registration degrades to worst-case-lease (60 s) staleness; `marekvs_interest_entries` / `marekvs_interest_rejected_total` |
| replication ring | 128 MiB / 262,144 ops | const (marekvs-repl `RING_MAX_*`) | no | overrun → ring gap warning + AE backstop; the ring is also the flow-control retransmit buffer |
| repl batch | 256 ops / 1 MiB payload / pump on notify or 50 ms tick | const (marekvs-repl `BATCH_MAX_OPS`, `BATCH_MAX_BYTES`) | no | byte cap keeps frames under proto MAX_FRAME (oversized frames previously failed encode silently); design 2 ms linger unimplemented |
| per-peer unacked window | 4 MiB | env `MAREKVS_REPL_WINDOW_BYTES` | no | `AckSeq` (= `ReplBatch.last_seq`) drains it; a full window stalls only that peer's lane (`marekvs_repl_window_stalls_total`, warn after 5 s); cursor advances only on successful send |
| ring high-water persist | 1 s | const (marekvs-repl) | no | restart resumes seq space +1,000,000 above persisted HW |
| mesh writer queue | 4096 msgs | const (marekvs-repl) | no | per-peer, per-lane |
| mesh reconnect backoff | 100 ms → 5 s | const (marekvs-repl) | no | exponential |
| gc_grace | 1 h | env `MAREKVS_GC_GRACE_SECS` | no | tombstone TTL; must be uniform cluster-wide; pull-only-until-synced rejoin rule **enforced** (above); `alive:last` heartbeat every min(gc_grace/4, 30 s) |
| ttl_skew_grace | — | design (5 s) | — | expiry is materialized by the sweep as an ordinary tombstone write; digest-exclusion grace unimplemented |
| expiry sweep budget | 128 records / 8 partitions / 2 ms target | const (marekvs-engine) | no | fair own-partition discovery; park TTL-free partitions and schedule deadlines; commit generations invalidate proofs |
| max_clock_drift | 5 s | const (marekvs-core `MAX_CLOCK_DRIFT_MS`) | no | remote HLC clamp + loud log |
| repair_delay | — | design (30 s + jitter) | — | unimplemented; AE repairs fire on the next round |
| bootstrap chunking | 256 ops/chunk, sequential | const (marekvs-repl) | no | lz4 bulk lane; donors refuse non-owned pids and dedup duplicate (peer, pid) streams within a 20 s window; design 8 concurrent streams unimplemented |
| bootstrap rate cap | 64 MiB/s | env `MAREKVS_BOOTSTRAP_RATE_MB` | no | donor-side stream pacing; 0 = unlimited; `marekvs_bootstrap_bytes_sent_total` |
| join gate timeout | 0 = wait forever | env `MAREKVS_JOIN_TIMEOUT_SECS` | no | operator escape hatch: forces Active with incomplete bootstrap (loud log + `marekvs_join_gate_timeouts_total`); gate progress visible via `marekvs_join_gate_pending_pids` |
| disk high/low water | 90 % / 85 % | env `MAREKVS_DISK_HIGH_WATER_PCT` / `MAREKVS_DISK_LOW_WATER_PCT` | no | client writes (incl. DEL/EXPIRE/FLUSHALL — LSM deletes grow disk) get MISCONF at high-water; peer replication/AE/bootstrap and the REPLICAOF apply session are exempt; `marekvs_disk_write_stopped` |
| disk min-avail floor | 1024 MiB | env `MAREKVS_DISK_MIN_AVAIL_MB` | no | write stop engages only when used% ≥ high-water AND available < floor (shared-fs false positives); releases at low-water or 2× the floor; statvfs + ondaDB DbStats polled every 2 s (`marekvs_disk_total_bytes` / `_avail_bytes`, `marekvs_db_total_bytes`) |
| cold_purge_delay | 15 m | env `MAREKVS_COLD_PURGE_SECS` | no | after the delay a partition this node no longer owns is dropped locally, reclaiming disk stranded by every scale event. Fenced by three further conditions, because this data is stranded-record AE's last-copy safety net: ≥ `MAREKVS_COLD_PURGE_CLEAN_ROUNDS` (3) feature-gated nonce cold-proof exchanges must match the local root, current data generation and send-time view epoch, the view must show a full `replicas_n` set of **Active** owners, this node must itself be Active, and no rejoin may be active. (The proofs are feature-gated; until the mesh acceptor answered Hello, the dialing side never learned peer features and no proof ever completed, so no node purged.) Runtime proof is rebuilt after restart; legacy AE responses do not authorize cleanup. Eligibility, an empty probe and deletion are serialized on the owning shard under a stable placement view. An empty partition emits no tombstone. The nonempty drop is a single ondaDB **range delete** over `[pid, pid+1)` — internal keys lead with the partition id big-endian, so a partition is exactly that interval — after which the store's reclaim worker (plan 04, one request per purge sweep) flushes the memtable so the tombstone is durable and runs a delete-only **excise** pass that unlinks wholly-covered SSTables by catalog edit without reading them; in `MAREKVS_RECLAIM_MODE=compact` it also runs chunked `compact_range` over the touched partitions (see docs/disk-reclaim.md). An excise straight after the range delete, as earlier releases did, cannot see a memtable tombstone and frees nothing. It is local-only, and structurally so: ondaDB never surfaces a range delete to a commit hook, so unlike the scan-and-tombstone predecessor it cannot reach the ring even if the `suppress_commit_hook()` discipline were lost. Signal: `marekvs_cold_purged_partitions_total` (`marekvs_cold_purged_records_total` is frozen — a range delete has no record count without reinstating the scan it replaced), with reclamation on `marekvs_db_excised_bytes`, `marekvs_db_range_fragments` and `marekvs_reclaim_*` |
| backups | off | env `MAREKVS_BACKUP_URL` (+ `MAREKVS_BACKUP_*`, see docs/backup.md) | no | per-node online checkpoints to S3/`file://`; generations (full every `MAREKVS_BACKUP_FULL_INTERVAL_SECS`, 7 d, then incrementals), retain 2; schedule `MAREKVS_BACKUP_INTERVAL_SECS` (0 = manual `BACKUP`) aligned to wall-clock multiples so a round stays inside gc_grace; refused above disk low-water, cancelled at `MAREKVS_BACKUP_ABORT_DISK_PCT` (high − 3) because a backup pauses obsolete-file deletion (design/20) |
| restore | off | env `MAREKVS_RESTORE_FROM` / `_MODE` / `_ID` / `_ONLY` | no | `cluster`: whole-cluster recovery; `seed`/`node`: seed mode (next row). Empty data directory only; cluster mode: once per node per restore id, refused for a cut older than gc_grace/2 (tombstone TTLs are absolute) unless `MAREKVS_RESTORE_ALLOW_EXPIRED_TOMBSTONES`; first boot raises `ring:hw` to wall-clock µs, resets `alive:last`, budget grant-fence applies (design/20) |
| seed mode | off | env `MAREKVS_RESTORE_MODE=seed\|node`, file `seed.adopt`; `MAREKVS_SEED_SOURCE` (`auto`), `_MAX_AGE_SECS` (86400), `_MIN_COVERAGE_PCT` (50), `_SYNC_PARALLEL` (4), `_SYNC_RETRIES` (3), `_PEER_WAIT_SECS` (0 = forever; operator 600), `_DEADLINE_SECS` (7200), `_SYNC_RATE_MB` (256, donor) | no | join a live cluster from a backup: scrub `meta`, new epoch, hold the gate until each future-owned partition is verified against an `Active` co-owner (32-record range digests, adjacent mismatches pulled as one span, records the co-owner lacks shed — so no tombstone age bound), quarantined meanwhile; a verification older than gc_grace/2 is redone (no replication is applied while seeding); unverifiable partitions demoted to the stream; non-owned partitions range-deleted at finish; `alive:last` set to the oldest verification (design/20) |
| read views | on | env `MAREKVS_READ_VIEWS` | no | `off` = every AE and keyspace read runs on the shard as before (kill switch); `marekvs_read_view_refused_total{reason="disabled"}` |
| AE read views | off | env `MAREKVS_READ_VIEW_AE` | no | `on` = anti-entropy partition scans run on the blocking pool under views instead of on the shard; off pending a benchmark on production-sized partitions |
| read view limit | 4 | env `MAREKVS_READ_VIEW_MAX_LIVE` | no | live views process-wide; over it a pin is refused (`reason="limit"`), not queued, and the caller reads on the shard |
| read view hold ceiling | 30 s | env `MAREKVS_READ_VIEW_MAX_HOLD_MS` | no | the watchdog (2 s) revokes any view older than its purpose deadline, clamped to this; `marekvs_read_view_revoked_total`, `marekvs_read_view_oldest_age_seconds`, `marekvs_read_view_pinned_seq_lag`, `marekvs_read_view_hold_seconds`, `marekvs_read_views_live` |
| read view deadlines | AE 10 s / bootstrap 15 s / keyspace 30 s | env `MAREKVS_READ_VIEW_{AE,BOOTSTRAP,KEYSPACE}_HOLD_MS` | no | keyspace walks re-pin at half their deadline (`marekvs_read_view_repins_total`); bootstrap does not use views yet |
| mesh peer GC | 5 m | env `MAREKVS_MESH_PEER_GC_SECS` | no | dial loops for a node absent from the view this long are torn down (previously redialed until process exit, accumulating one pair per node ever seen). Reversible: a node that returns — including on a new address — is dialed again; `marekvs_mesh_peers_forgotten_total` |
| terminationGracePeriodSeconds | 60 | manifest (k8s/statefulset.yaml) | k8s edit | drain typically completes in ~3 s |
| listen addresses | :6379 / :7373 / :7946 / :9121 | env `MAREKVS_{RESP,MESH,GOSSIP,METRICS}_ADDR` | no | RESP / mesh / gossip(UDP) / metrics+probes |
| node identity | hostname ordinal, else 0 | env `MAREKVS_NODE_ID` | no | `marekvs-3` → 3; StatefulSet needs no per-pod config |
| data dir | `.data/n0` | env `MAREKVS_DATA_DIR` | no | |
| seeds | empty | env `MAREKVS_SEEDS` | no | chitchat re-resolves DNS names continuously |
| advertise IP | 127.0.0.1 | env `MAREKVS_ADVERTISE_IP` | no | `auto` = self-detect the pod IP |
| cluster name | `marekvs` | env `MAREKVS_CLUSTER` | no | gossip cluster isolation |
| requirepass | off | env `MAREKVS_REQUIREPASS` | **yes** — `CONFIG SET requirepass` | new connections need the new password; authenticated sessions stay (Redis semantics) |
| upstream Redis master | none | env `MAREKVS_REPLICAOF` | **yes** — `REPLICAOF`/`SLAVEOF` cmd | live-migration ingest (design/03); node stays writable |
| script time limit | 20 ms | env `MAREKVS_SCRIPT_TIME_LIMIT_MS` | **yes** — `CONFIG SET lua-time-limit` | alias `busy-reply-threshold`; applies from the next EVAL |
| Lua allocator limit | 16 MiB | const (marekvs-engine) | no | per script VM |
| blocking-list poll | 50 ms | const (marekvs-engine `POLL_MS`) | no | BLPOP/BRPOP wakeup granularity |
| ondaDB sync_mode | Interval, 128 ms | ondadb default | no | durability window per node |
| log level | `info,chitchat=warn` | env `RUST_LOG` | **yes** — `CONFIG SET loglevel` | Redis levels map to tracing (`debug`→trace, `verbose`→debug, `notice`→info, `warning`→warn, `nothing`→off); any other value is a raw tracing filter spec |


### Structured document comparison

All DIFF settings are read once when the engine starts. Positive integer values
are accepted; missing, malformed, or zero values fall back to defaults. Values
are node-local, so use the same deterministic work limits on nodes where equal
comparison requests should produce equal graph identities. Products used for
default in-flight capacity and cache MiB conversion use checked arithmetic;
overflow is a configuration error at startup. These limits are provisional;
see the [scan/decode measurements](../docs/superpowers/plans/2026-09-13-diff-commands-measurements.md).

| Parameter | Default | Where set | Runtime | Notes |
|---|---|---|---|---|
| DIFF workers | floor(available CPUs / 4), min 1, max 8 | env `MAREKVS_DIFF_CONCURRENCY` | no | explicit override capped at 256; dedicated CPU threads, not Tokio workers |
| DIFF per-input scanned bytes | 16 MiB | env `MAREKVS_DIFF_MAX_BYTES` | no | also canonical-model, graph and artifact byte budget; physical record bytes include internal keys/envelopes |
| DIFF total input reservations | `3 × MAX_BYTES × CONCURRENCY` | env `MAREKVS_DIFF_INFLIGHT_BYTES` | no | checked default product admits a three-input request; separate from bounded trees/graphs/candidates/cache, not an RSS limit |
| DIFF admitted requests | `2 × CONCURRENCY` | derived | no | admission rejects immediately when request or byte capacity is exhausted |
| DIFF worker queue | `CONCURRENCY` jobs | derived | no | bounded nonblocking queue; saturation returns `DIFFBUSY` |
| DIFF queue deadline | 2,000 ms | env `MAREKVS_DIFF_QUEUE_MS` | no | max wait to start a worker; request deadline may expire earlier |
| DIFF request deadline | 5,000 ms | env `MAREKVS_DIFF_TIME_LIMIT_MS` | no | starts at admission; cancellation checks around synchronous shard work and within algorithms |
| DIFF live scan records | 50,000 | env `MAREKVS_DIFF_MAX_RECORDS` | no | live candidate records before parent/RGA materialization; also import delta-record cap |
| DIFF physical scan records | 200,000 | env `MAREKVS_DIFF_MAX_PHYSICAL` | no | includes tombstones/invisible records; `MAREKVS_DIFF_MAX_PHYSICAL_RECORDS` is a lower-priority alias |
| DIFF semantic nodes | 50,000 | env `MAREKVS_DIFF_MAX_NODES` | no | canonical document model bound |
| DIFF tree depth | 64 | env `MAREKVS_DIFF_MAX_DEPTH` | no | validated before recursive model parsing |
| DIFF tokens per leaf | 8,192 | env `MAREKVS_DIFF_MAX_LEAF_TOKENS` | no | bounds individual text leaves |
| DIFF candidate pairs | 50,000 | env `MAREKVS_DIFF_MAX_CANDIDATES` | no | bounded near matching |
| DIFF edit/graph work | 2,000,000 | env `MAREKVS_DIFF_MAX_ND` | no | deterministic work bound; also bounds anchors and planning work |
| DIFF emitted changes | 100,000 | env `MAREKVS_DIFF_MAX_CHANGES` | no | graph construction and decision-batch count bound |
| DIFF semantic cache | 256 MiB | env `MAREKVS_DIFF_CACHE_MB` | no | `MAREKVS_DIFF_CACHE_BYTES` overrides this in bytes; conservative LRU accounting, excludes source identity bindings |
| DIFF default compare level / threshold | word / 0.5 | per-command `LEVEL` / `THETA` | per call | MERGE3 uses these library defaults; IMPORT defaults to threshold 0.7 |
