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
cluster (`node` mode) is refused for now; it will be bootstrap-from-checkpoint's
(plan 02) seed mode with the node's own backup as the source, which already
scrubs `meta`, purges partitions the node no longer owns and syncs in one pass.
`RestoreMode` is the extension point.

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
the override the deleted key comes back; and `MAREKVS_RESTORE_MODE=node` is
refused.

The marker is removed when the node finishes joining, so a crash during the
rejoin re-applies the (idempotent) repairs and keeps the budget fence.

## Open points

- Per-backup restore points (copies of each MANIFEST plus reference-counted
  pruning) are not implemented; generations are the granularity.
- Whether a restore should mint a new store epoch (design/13) is undecided; the
  epoch is kept and the grant-fence applied.
- ondaDB requests: per-request deadline, cancellation and progress in the
  checkpoint, multipart or streaming upload (every object is one in-memory
  buffer), parallel restore, a configurable staging directory, and reading
  expired entries or rebasing TTLs on restore (above).
