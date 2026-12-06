# 20 — Backup and restore to an object store

Operator documentation: [docs/backup.md](../docs/backup.md). Code:
`crates/marekvs-engine/src/backup/` (runner, destinations, sink, catalog,
restore), the repairs in `crates/marekvs-repl/src/lib.rs`
(`apply_restore_repairs`), and the wiring in
`crates/marekvs-server/src/main.rs`.

## What a backup is

One node's ondaDB database, cut at one instant by
`DB::checkpoint_to_object_store` (ondaDB 0.23): both column families' memtables
are sealed inside one commit critical section and flushed, obsolete-file
deletion is paused for the upload, every live table is uploaded, and the
MANIFEST goes last as the commit marker. `data` and `meta` are cut together, so
a backup carries this node's replication state (`ring:hw`, `cur:<origin>`,
`alive:last`, join and cold markers) and its store epoch along with the data.

There is no cluster-wide cut. marekvs has no global sequence and the CRDT/HLC
merge does not need one; a restore of every node converges through replication
and anti-entropy to the join of the per-node backups.

## Generations

Only the latest checkpoint in an ondaDB object prefix is restorable, and an
incremental skips its parent's tables **by id alone**, with no check that the
parent came from the same database. Both facts shape the layout:

- Backups are grouped into generations, `<base>/<cluster>/node-<id>/gen-<utc>/`.
  The first is full, the rest incremental into the same prefix.
- The parent comes only from `<data_dir>/backup-state.json`, never from a bucket
  listing, and is trusted only for the same destination, cluster, node and store
  epoch, and when every parent table still live has the same klog and vlog
  sizes. A restored database re-issues table ids the parent already used, for
  different contents; the size check catches that, and the restore deletes the
  state file as well.
- The state lives beside `db/`, not in `meta`: state inside the database would
  be captured by the checkpoint and come back stale after a restore.
- Objects an incremental dropped are deleted after a grace (at least one
  interval), because `restore_from_object_store` reads the MANIFEST first and
  the tables after, without a lock. Retention deletes whole generations,
  MANIFEST first.
- Generation names strictly increase: a `BACKUP FULL` in the same second, or a
  clock step backwards, takes the successor of the previous name.
- Before an incremental the runner lists the generation and checks for its
  MANIFEST and every parent object. The local state cannot see a second writer
  on the prefix, a lifecycle rule, or a `backup-state.json` rolled back by a
  volume snapshot; a missing object starts a new full generation.

`marekvs-backup.json` beside each MANIFEST records the cut (wall clock and HLC,
both read just before the checkpoint call, so lower bounds), the node, cluster,
store epoch, ondaDB capability word, sizes, and the placement at the cut
(owned-partition bitmap, `replicas_n`, members). It is informational: restore
pre-checks and `BACKUP LIST` read it, and bootstrap-from-checkpoint (plan 02)
reads it from a joining node. The ondaDB MANIFEST is the only commit marker.

## The upload path

ondaDB's checkpoint has no cancel, progress, throttle or HTTP retry, and its S3
backend owns a private tokio runtime that panics if called (or dropped) on a
runtime worker. So:

- every storage call runs on a blocking thread, and the S3 client is created
  and dropped there, once per backup;
- the destination is wrapped in `BackupSink`, a `Storage` that checks a cancel
  flag before each object, counts progress, paces a byte rate, and retries
  5xx/408/429 and transport failures with exponential backoff (ondaDB retries
  only transport errors, within ~200 ms);
- a watchdog samples `statvfs` and cancels the run before the deletion pause can
  push the node into its disk write stop.

## Restore and the state a rollback breaks

Restore is whole-cluster recovery (`MAREKVS_RESTORE_MODE=cluster`): every node
restored together, each from its own backup. Restoring one node into a live
cluster (`node` mode) is seed mode (below) with the node's own backup as the
source: it scrubs `meta`, verifies every owned partition against a live
co-owner and purges the partitions the node will not own.

Restore runs before `Store::open`, only into a data directory with no database,
and leaves `restore.pending`. `Store::open` exposes it as `Store::restored`;
the replication layer repairs, before it reads them:

| State | Problem after rollback | Repair |
|---|---|---|
| `ring:hw` | The ring restarts just above the backup's value, below the cursors peers hold for this node: the pump ships nothing until the sequence passes them. | Raise to `max(restored, now_ms × 1000)`. |
| `cur:<origin>` | Stale. | None: `ResumeFrom` below a peer's ring tail takes the existing gap-to-anti-entropy path. |
| `alive:last` | Decides the gc_grace rejoin. | Set to now (below). |
| Budget escrow | The data directory is not empty, so the boot grant-fence would be skipped, yet grants acked after the cut are missing. | Fence whenever `Store::restored` is set. The epoch is kept. |

`alive:last` is reset because, with every node past gc_grace, the
cohort would cold-start, the first node to go Active would become the sync
source, and the others would drop whatever it lacks.

## Tombstones expire on the wall clock

Tombstones carry an ondaDB TTL of `gc_grace`, stored as an absolute expiry
and compared with the wall clock on every read (ondaDB's TTL clock is not
injectable, and expired entries cannot be read). A restored tombstone
therefore vanishes `gc_grace` after its delete. In a cluster restore, a key
deleted between two nodes' cuts is live in the earlier backup and a tombstone
in the later one; once the tombstone has expired, anti-entropy copies the live
record back. There is no repair from marekvs: the tombstone is gone before
the database is opened. The restore instead refuses a cut older than half its
source `gc_grace` (each node checks its own; the node with the earliest cut
is the one that matters, and it refuses too), leaving half of `gc_grace` for
the download and for anti-entropy to carry the tombstones (which get a fresh
TTL on receipt). `MAREKVS_RESTORE_ALLOW_EXPIRED_TOMBSTONES` overrides it. A
real fix needs ondaDB: a read mode that sees expired entries, or a restore
option that rebases TTLs.

## One restore per node per id

A restore configuration left in a pod template must not restore again into a
live cluster: a pod replaced on an empty volume would come back as an
authority from an old backup. `MAREKVS_RESTORE_ID` names a recovery, and a
node records `restore-<id>.json` under its prefix once it has restored (or
found no backup and started empty, which covers nodes added by a scale-up).
A later start with the same id and an empty volume starts empty and
bootstraps from its peers. The record is written after the download, so a
crash before it resumes the same restore.

## Tests

`tests/backup_cluster.sh` (`just backup-cluster-test`) checks these on a local
3-node cluster: after a cluster restore, writes on a node whose backup is
older than its peers' (so they hold cursors for it above its restored
`ring:hw`) replicate through the ring within seconds (fails without the
`ring:hw` repair); a restore of backups cut at different times converges to
their union without the pull-only rejoin; a node replaced after the recovery
does not restore again; a restore past half of gc_grace is refused, and with
the override the deleted key comes back; and `MAREKVS_RESTORE_MODE=node`
seeds the node from its own backup.

`tests/seed_cluster.sh` (`just seed-cluster-test`) covers seed mode:
`noresurrect` (node mode past gc_grace: keys deleted after the backup, whose
tombstones have expired everywhere, stay deleted on every node; post-cut
writes and updates arrive; matching ranges are not pulled), `scaleup` (RF 2,
a fourth node seeds from another node's backup and range-deletes the
partitions it will not own), `adopt` (`seed.adopt` on a copied directory),
`underwrites` (writes during the join), `donorcrash` (a donor killed
mid-sync; its partitions are retried on the other co-owner), `timeout` (the
join gate expires mid-sync; unverified partitions are dropped, not served),
and `olddonor` (`OLD_BIN=` a binary without `SEED_SYNC`: every partition is
demoted and streamed).

The marker is removed when the node finishes joining, so a crash during the
rejoin re-applies the (idempotent) repairs and keeps the budget fence.

## Seed mode (bootstrap from a checkpoint)

`MAREKVS_RESTORE_MODE=seed` (any node's backup) and `node` (`seed` with
`MAREKVS_SEED_SOURCE=self`) join one node into a live cluster from a backup.
The model: **a seed is an untrusted warm cache.** Nothing from it is served or
sent until a live co-owner has vouched for it, so its age, source and
replication state do not matter for safety, only for how much has to be
fetched.

**Source selection** lists `<cluster>/node-*`, takes each node's newest
complete generation and its sidecar, rejects foreign clusters, other
major.minor versions, unknown capability bits, missing bitmaps, and cuts older
than `MAREKVS_SEED_MAX_AGE_SECS`, then ranks by coverage: the share of the
partitions the joiner will own (`placement::future_owned_by` over the current
membership plus the joiner) set in the sidecar's bitmap. Coverage, then the
node's own backup, then the newest cut. There is no restore id and no
tombstone-age refusal: the verification below makes both unnecessary. Three
download attempts, each from discovery; then start empty.

**Scrub.** `restore.pending` carries `mode = seed` and the source; a
`seed.adopt` file (an operator-copied directory) is the other trigger. In
`Store::open`, before the epoch is read, one transaction deletes every `meta`
key and writes `seed:state` (source, cut, bytes, empty verified bitmap); a new
epoch is minted (`epoch_fresh`, so the budget layer treats the node as new:
slot keys never collide with an earlier incarnation's), the WAL is synced, and
only then is the trigger file removed. A crash in between repeats the
(idempotent) scrub. An incomplete seed marker means an interrupted download:
the directory is wiped and the node starts empty.

**Verify (seed sync).** The replication layer finds `seed:state`, raises
`ring:hw` to wall-clock µs (peers may hold cursors for this node id from its
previous incarnation), marks the data-bearing partitions as held by the join
gate (`join_ready` is false in every view while seed mode is active), and
holds the gc_grace quarantine in mode `Seed`. For each partition the node will
own, with up to `MAREKVS_SEED_SYNC_PARALLEL` in flight and two per donor:

```
joiner ── SeedSyncReq{pid,id} ──────────────► donor (Active co-owner, SEED_SYNC)
       ◄── SeedDigests{after, ranges[≤1024], done} ×n  ranges of 32 records:
                                                   (end key, count, xxh3 digest)
joiner digests the same ranges of its copy; for each run of adjacent
mismatched ranges:
       ── SeedRangeReq{after, upto} ──────────►
       ◄── SeedRangeData{ops, last} ×n            ≤256 records / 1 MiB per chunk
joiner merges the ops, then sheds its own records in (after, upto] the donor
did not send
```

The digest is order-independent over `ae::entry_hash(ikey, hlc, xxh3(value))`
of every record except node-local zset index keys (`Z`). Ranges are small
because churn is uniform: a range survives a fraction `c` of rewritten keys
with probability `(1 - c)^32` (72% at 1%); the first value, 512 records, left
0.6% of ranges matching at 1% churn and the benchmark pulled most of the data
set. A range's end is its
last key (empty for the partition's end), so both sides cut the keyspace at
the donor's boundaries; `after` echoes the previous end and lets the joiner
detect a lost batch. Donors refuse while their own rejoin quarantine is
active or for partitions they do not own, pace scans at
`MAREKVS_SEED_SYNC_RATE_MB`, and serve one attempt per (joiner, partition):
a retry's new id supersedes the running serve, which stops at its next
step, so retries do not stack full-partition scans. Digest batches are
bounded by bytes as well as count, and a record or key too large for a frame
is answered with an `oversized` abort, on which the joiner streams the
partition. Donors are the partition's current `Active` owners (with
`replicas_n = 1` the joiner has no future co-owner; the current owner is the
only copy). The messages
ride the heavy lane; their discriminants are appended after
`ColdProofResponse`, and are only sent to peers advertising `SEED_SYNC`.

**Why tombstones are sound.** A tombstone and the record it deletes share one
ikey, and an expired ondaDB entry still masks older versions below it. For a
key the seed holds live but that was deleted after the cut:

- the donor still holds the tombstone → the range digests differ, the
  tombstone is pulled and merged (newer HLC wins);
- the tombstone has expired on the donor → the donor holds nothing for the
  key, the digests differ (the joiner counts a record the donor lacks), and
  the joiner sheds it.

A record the joiner holds with a newer HLC than the donor's survives the
merge only when the donor has an older live version, i.e. no delete happened
after it. Matching digests mean identical record sets. So after verification
the partition holds exactly what a live owner holds, plus newer versions of
keys the owner also holds live.

**Leaks closed during testing.** Three paths could carry an unverified seed
record out of the node, each found by `tests/seed_cluster.sh noresurrect`:

- *Replication batches.* A joiner is no owner, but peers holding a view from
  this node id's previous incarnation still ship to it, from cursor 0 (the
  scrub removed the cursor) — an old SET can land without the DEL behind it,
  after its partition was verified. Seed mode drops replication batches and
  acks them; anti-entropy heals after `Active`.
- *Anti-entropy pushes and read-through answers.* A quarantined node (seed
  mode or a gc_grace rejoin) only pulls in a Merkle exchange and ignores
  `Fetch`/`FetchCollection`/`Check`, which a peer on a stale view could
  otherwise cache and push to the owners.

**Shedding** goes through `seed::shed_record`, which also removes the zset
member's `Z` index entry. The pre-existing gc_grace rejoin drop used
`del_raw`, leaving the `Z` key dangling (confirmed by a unit test, fixed by
the same helper).

**Verifications age.** A seeding node applies no replication, so a
partition is in sync only as of its verification. `seed:state` stores the
time of each one; a verification older than gc_grace/2 (the joiner's) is
dropped at load (a crash kept the node down) and while seeding, and the
partition is verified again, so a delete the node missed afterwards still
has a live tombstone on the owners for at least gc_grace/2 after the node
goes Active. Streamed partitions are treated as in an ordinary join while the
process runs (the same exposure every long join has; not new here) and are
aged at load like verified ones. A seed whose verification pass cannot fit
in gc_grace/2 keeps re-verifying until `MAREKVS_SEED_DEADLINE_SECS` (2 h)
demotes what is left.

**Fencing.** Every path that ends an attempt (completion, failure, demotion,
rescope, finish) disarms a per-partition fence that the shard job applying
range data checks on the shard thread. Shard jobs run in order, so range data
queued behind a demotion's range delete applies nothing, and a demoted
partition is never left half-filled and mistaken for a streamed one.

**Finish.** With one snapshot of the future-owned set: refuse while any
future-owned partition holds unverified data, a verification went stale, or
a demotion is being retried. Then every partition that has data and that the
node will not own is range-deleted (unconditionally: a seed has no trusted
age); `alive:last` is written as the oldest verification of a future-owned
partition, before `seed:state` is removed, so a crash before the first
heartbeat is judged by the gc_grace rejoin rule from that time; the WAL is
synced and the quarantine lifted. A forced finish (join timeout, deadline,
peer wait) first demotes everything unverified; unowned partitions it could
not purge are excluded from anti-entropy pushes and read-through and purged
again every 30 s, and the quarantine is lifted all the same. A demotion
whose range delete fails keeps the partition held and retries; on a join
timeout the server then exits instead of going Active. A node with no peers
at all (standalone) keeps its seed as is.

## Open points

- Per-backup restore points (copies of each MANIFEST plus reference-counted
  pruning) are not implemented; generations are the granularity.
- Whether a cluster restore should mint a new store epoch (design/13) is
  undecided; the epoch is kept and the grant-fence applied. Seed mode always
  mints one.
- ondaDB requests: per-request deadline, cancellation and progress in the
  checkpoint, multipart or streaming upload (every object is one in-memory
  buffer), parallel and streaming restore (seed downloads are serial), a
  configurable staging directory, and reading expired entries or rebasing
  TTLs on restore (above).
