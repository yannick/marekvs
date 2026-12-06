---
title: Backup & restore
description: Online per-node backups to S3 or a filesystem, incremental within generations, and restore for one node or the whole cluster.
status: implemented
---

marekvs can copy each node's database to an object store (S3 or anything that
speaks its API) or to a filesystem path, **while the node keeps serving**. A
backup is one consistent cut of the node's ondaDB database, taken with
ondaDB's object-store checkpoint: memtables are sealed at one instant, flushed,
and every live table plus the catalog is uploaded. Writes continue throughout;
they only wait for the seal.

Backups are **per node**. There is no cluster-wide snapshot: each node cuts
its own database, and a restore of every node converges through ordinary
replication and anti-entropy. Use it for disaster recovery (operator mistakes,
lost volumes, more than `N-1` nodes gone) and as a warm seed when replacing a
single node. It is not point-in-time recovery: you restore the latest backup
of a retained generation, not an arbitrary moment.

The design rationale is in
[design/20](https://github.com/yannick/marekvs/blob/main/design/20-backup-restore.md).

## Quick start

```bash
# MinIO or any S3-compatible store; credentials from the standard AWS_* chain.
export MAREKVS_BACKUP_URL=s3://my-bucket/marekvs
export MAREKVS_BACKUP_S3_ENDPOINT=http://minio.storage.svc:9000
export MAREKVS_BACKUP_S3_PATH_STYLE=true
export AWS_ACCESS_KEY_ID=... AWS_SECRET_ACCESS_KEY=...
export MAREKVS_BACKUP_INTERVAL_SECS=3600      # hourly, aligned across nodes

redis-cli -p 6379 BACKUP            # start one now: "gen-20261206T120000Z/3"
redis-cli -p 6379 BACKUP STATUS
redis-cli -p 6379 BACKUP LIST
```

The bucket must already exist; marekvs never creates or probes it.

## Layout and generations

```text
<base>/<cluster>/node-<id>/gen-<yyyymmddThhmmssZ>/
    MANIFEST                 commit marker (ondaDB), written after every table
    cf-data/<id>.klog|.vlog  the data family's tables
    cf-meta/<id>.klog|.vlog  the meta family's tables
    marekvs-backup.json      catalog: cut time, node, epoch, sizes, placement
```

`<base>` is the path of `MAREKVS_BACKUP_URL` and `<cluster>` is
`MAREKVS_CLUSTER`. Backups are grouped into **generations**:

- The first backup of a generation uploads everything. Every later one is
  **incremental**: it uploads only tables the previous backup of the generation
  did not have, then rewrites the MANIFEST with the full table set.
- Only the **latest** backup of a generation is restorable, because each
  MANIFEST replaces the previous one.
- A new generation starts when the current one is older than
  `MAREKVS_BACKUP_FULL_INTERVAL_SECS` (default 7 days), on `BACKUP FULL`, and
  whenever the local backup state (`<data_dir>/backup-state.json`) is missing
  or does not match the database: a different destination, a new store epoch
  (fresh or restored volume), or parent tables whose sizes no longer match.
- Tables that an incremental dropped from the set are deleted once they have
  been unreferenced for `MAREKVS_BACKUP_PRUNE_GRACE_SECS` (default 1 day, and
  never less than one backup interval), so a restore that started from the
  previous MANIFEST can still finish.
- **Retention** keeps the newest `MAREKVS_BACKUP_RETAIN_GENERATIONS`
  generations (default 2; `0` keeps all) and deletes older ones MANIFEST first,
  so a half-deleted generation is never restorable. The current generation is
  never deleted, and neither is a generation without a MANIFEST that is younger
  than one full interval.

## Commands

All are admin commands, node-local, and not write commands: `STATUS`, `LIST`
and `ABORT` work while the disk write stop is engaged.

| Command | Reply |
|---|---|
| `BACKUP` | Starts a backup in the background and returns its id, `<generation>/<sequence>` (sequence 0 is the full backup). |
| `BACKUP FULL` | The same, forcing a new generation. |
| `BACKUP STATUS` | Map: `configured`, `state` (`idle`, `running`, `failed`), `id`, `kind` (`full`, `incremental`), `started_ms`, `objects_done`, `bytes_done`, `bytes_total` (estimate from the tables live at the start, excluding the memtables the cut flushes), `last_success_ms`, `last_error`, `pending_bytes` (what the next backup would upload), `generation`. |
| `BACKUP LIST` | One map per generation in the destination: `generation`, `restorable`, `current`, and from its catalog `sequence`, `kind`, `cut_unix_ms`, `completed_unix_ms`, `objects`, `total_bytes`, `marekvs_version`. |
| `BACKUP ABORT` | Cancels the running backup. It stops once the uploads in flight return; the previous MANIFEST stays restorable. |

Errors: `ERR backup not configured`, `ERR backup already in progress`,
`MISCONF ...` when the disk checks below refuse, and an `ERR` naming the table
when one is larger than `MAREKVS_BACKUP_MAX_OBJECT_BYTES` (objects are
uploaded with a single PUT; S3 caps those at 5 GiB).

`INFO backup` prints the `BACKUP STATUS` fields as `backup_<field>` plus
`backup_restored_timestamp_seconds`.

## Schedule

With `MAREKVS_BACKUP_INTERVAL_SECS > 0` each node starts a backup at every
wall-clock multiple of the interval (`00:00`, `01:00`, ... for hourly). The
ticks are aligned on purpose: every node cuts within clock skew of the others,
which keeps a backup round inside one `gc_grace` window. That is what makes a
whole-cluster restore free of resurrected deletes (see below). A node that is
not `Active` or is in a gc_grace rejoin skips the tick, and so does a node
whose previous backup is still running.

## Disk safety

While a backup uploads, ondaDB **pauses obsolete-file deletion**: tables that
compaction retires are queued instead of unlinked, so disk usage grows with the
write rate for as long as the upload takes. `marekvs_db_deletions_paused` and
`marekvs_db_deletions_queued` show it. marekvs keeps this away from the disk
write stop:

- A backup is refused while the write stop is engaged, and while the disk is
  above `MAREKVS_DISK_LOW_WATER_PCT` with less than twice
  `MAREKVS_DISK_MIN_AVAIL_MB` available.
- A running backup is cancelled when usage reaches
  `MAREKVS_BACKUP_ABORT_DISK_PCT` (default high-water minus 3, so 87%) with
  less than twice `MAREKVS_DISK_MIN_AVAIL_MB` available. Cancelling releases the
  pause and the queued deletions run.

## Restore

Set `MAREKVS_RESTORE_FROM` to `latest` or a generation name and start the node
on an **empty** data directory. Before the store opens, the node downloads the
generation into `<data_dir>/db` and writes `<data_dir>/restore.pending`. The
variable is safe to leave in a StatefulSet template: a node whose data
directory already holds a database ignores it, so only pods with an empty
volume restore.

The restore refuses a generation taken by another node id or another cluster
(from its catalog), one written with ondaDB format features this binary cannot
read, a generation with no MANIFEST, and a `db/` directory that holds files but
no database. An interrupted download leaves the marker and no MANIFEST; the
next start with the variable set wipes the partial download and starts over,
and a start without it refuses to open rather than create an empty database
over the partial one.

On the first boot after a restore the node repairs the replication state the
rollback would otherwise break:

- **`ring:hw`** rises to at least the current wall-clock time in microseconds,
  so the node's replication sequence space starts above every cursor its peers
  still hold. Without this, writes accepted right after the restore would not
  reach the other replicas until the sequence caught up.
- **`alive:last`** is reset to now in `cluster` mode (see below) and set to
  the backup's cut in `node` mode, so the node's absence counts from the
  backup, not from its last heartbeat before the failure.
- **Budgets** (`BG.*`): the boot grant-fence applies as on a fresh volume,
  because grants acked after the backup's cut are missing locally.
- **Node mode, backup older than `gc_grace`**: before the node may go
  `Active`, every partition it does not own in the current view is dropped, so
  stale copies of partitions that moved away cannot be pushed back to their
  owners.

The marker is removed once the node has finished joining.
`marekvs_restored_timestamp_seconds` is non-zero for the rest of that boot.
`MAREKVS_RESTORE_ONLY=true` exits after the download, without serving (an
init container, or a restore onto a volume for inspection).

A restore onto a different node id is not supported. A backup can be restored
only by a marekvs whose ondaDB reads its format, that is the same or a newer
release.

### Runbook: replace one node

1. Give the node a new, empty volume (delete the PVC and the pod).
2. Set `MAREKVS_RESTORE_FROM=latest`, leave `MAREKVS_RESTORE_MODE=node`.
3. Start it. It restores, then rejoins. A backup older than `gc_grace` (the
   common case with the 1 h default) takes the pull-only rejoin: the node syncs
   each home partition against a healthy owner, sheds records only it holds,
   and goes `Active` when done (`marekvs_rejoin_active` goes 1, then 0). A
   younger backup rejoins as a returning member and anti-entropy fills the gap.

Correctness comes from the peers; the backup only saves transfer. With the
default `gc_grace` most node restores take the full-sync path, so compare its
cost with a plain bootstrap from empty before relying on it for speed.

### Runbook: recover the whole cluster

1. Stop every node and give every one an empty volume.
2. Set `MAREKVS_RESTORE_FROM=latest` and `MAREKVS_RESTORE_MODE=cluster` on
   **every** node, and start them together.
3. Each node comes back at its own cut; replication and anti-entropy merge the
   copies. Expect under-replication metrics until anti-entropy converges.
4. Remove `MAREKVS_RESTORE_MODE=cluster` (or the whole restore configuration)
   once the cluster is healthy.

What you get is the merge of the per-node backups. Writes after the oldest
participating cut may or may not survive (they do if another node's later cut
holds them), so the restore point is a window, not an instant. A key deleted
between two nodes' cuts can come back if one backup predates the delete and the
other was taken after the tombstone was purged (`gc_grace` later); aligned
scheduled backups keep a round well inside `gc_grace` so this does not happen.
Restore every node from the same round when you can.

```warning
Never restore a single node in `cluster` mode into a live cluster. Cluster mode
tells the node it is an authority (it skips the gc_grace rejoin), so a node
restored from an old backup can resurrect deletes the rest of the cluster has
already purged.
```

## Configuration

| Variable | Default | Meaning |
|---|---|---|
| `MAREKVS_BACKUP_URL` | unset (feature off) | `s3://bucket[/prefix]` or `file:///absolute/path`. |
| `MAREKVS_BACKUP_S3_ENDPOINT` | `https://s3.<region>.amazonaws.com` | Full endpoint URL. |
| `MAREKVS_BACKUP_S3_REGION` | `us-east-1` | |
| `MAREKVS_BACKUP_S3_PATH_STYLE` | `false` | Path-style addressing; required by MinIO. |
| `MAREKVS_BACKUP_INTERVAL_SECS` | `0` (no schedule) | Period of scheduled backups, aligned to wall-clock multiples. |
| `MAREKVS_BACKUP_FULL_INTERVAL_SECS` | `604800` (7 d) | Age at which a new generation (full backup) starts. |
| `MAREKVS_BACKUP_RETAIN_GENERATIONS` | `2` | Generations kept per node; `0` keeps all. |
| `MAREKVS_BACKUP_UPLOAD_CONCURRENCY` | `4` | Parallel uploads. Each holds one whole table file in memory. |
| `MAREKVS_BACKUP_BPS` | `0` (unlimited) | Upload byte-rate limit. |
| `MAREKVS_BACKUP_ABORT_DISK_PCT` | high-water − 3 | Disk used-percent at which a running backup is cancelled. |
| `MAREKVS_BACKUP_PRUNE_GRACE_SECS` | `86400` | How long an object an incremental dropped is kept (at least one interval). Must exceed your longest restore. |
| `MAREKVS_BACKUP_MAX_OBJECT_BYTES` | `5368709120` (5 GiB) | Refuse to start when a table file is larger. |
| `MAREKVS_RESTORE_FROM` | unset | `latest` or a generation name. Needs `MAREKVS_BACKUP_URL`. |
| `MAREKVS_RESTORE_MODE` | `node` | `node` or `cluster`. |
| `MAREKVS_RESTORE_ONLY` | `false` | Exit after restoring, without serving. |

**Credentials.** marekvs has no secret settings of its own. The S3 client uses
the standard chain: `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY`
(/ `AWS_SESSION_TOKEN`), the shared credentials file, web identity
(`AWS_ROLE_ARN` + `AWS_WEB_IDENTITY_TOKEN_FILE`, for IRSA-style setups), then
instance metadata. Secrets therefore never appear in `CONFIG GET`, `INFO` or
marekvs logs. The node needs Put, Get, List and Delete on its prefix, so a
compromised node can delete its own backups: use bucket versioning or object
lock if that matters. There is no client-side encryption; use the store's
server-side encryption and bucket policy.

**Scratch space.** ondaDB stages each checkpoint's catalog in the system temp
directory, which the `FROM scratch` image does not have. When backups are
configured and `TMPDIR` is unset, the server points it at `<data_dir>/tmp`.

**TLS.** The image carries a CA bundle for `https://` endpoints; plain-`http`
endpoints (an in-cluster MinIO) need none.

**Build.** The `s3` cargo feature (on by default in `marekvs-server`) carries
the S3 client. A `--no-default-features` build accepts only `file://`
destinations and refuses an `s3://` URL at start-up.

## Metrics

| Metric | Type | Meaning |
|---|---|---|
| `marekvs_backup_running` | gauge | 1 while a backup uploads. |
| `marekvs_backup_total{result}` | counter | Finished backups: `ok`, `failed`, `aborted`. |
| `marekvs_backup_last_success_timestamp_seconds` | gauge | Alert when this falls more than a few intervals behind. |
| `marekvs_backup_last_duration_seconds` | gauge | |
| `marekvs_backup_last_uploaded_bytes`, `_objects` | gauge | What the last successful backup uploaded. |
| `marekvs_backup_uploaded_bytes_total` | counter | Including failed and aborted runs. |
| `marekvs_backup_pending_bytes` | gauge | What the next backup would upload (every live byte when it would start a generation). |
| `marekvs_backup_generation_age_seconds` | gauge | |
| `marekvs_db_deletions_paused`, `marekvs_db_deletions_queued` | gauge | ondaDB's deletion pause; non-zero during a backup. |
| `marekvs_restored_timestamp_seconds` | gauge | When this data directory was restored; 0 if it was not restored this boot. |

## Limits

- **Stalled uploads.** The S3 client applies no per-request deadline that we
  could find, so a PUT to a store that stops answering may hold the backup, and
  with it the deletion pause, until the connection fails. `BACKUP ABORT` and the
  disk watchdog take effect only when the stuck request returns. Watch
  `marekvs_backup_running` against your interval.
- **Memory.** Each upload buffers one whole table file:
  `MAREKVS_BACKUP_UPLOAD_CONCURRENCY` × the largest table.
- **Restore is serial**, one object at a time; expect roughly the database size
  divided by single-stream throughput.
- **A failed backup re-uploads** what it had already sent the next time.
- **Each backup flushes both families**, adding one small L0 table each; keep
  the interval at minutes or more.
