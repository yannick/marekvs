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
lost volumes, more than `N-1` nodes gone). Restoring a single node into a
live cluster from its backup (a warm seed) is not supported yet; a replaced
node bootstraps from its peers. It is not point-in-time recovery: you restore the latest backup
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
- Before an incremental, the node checks that its generation still holds the
  MANIFEST and every table of the previous backup. If something else removed
  one (a second writer on the prefix, a bucket lifecycle rule, a
  `backup-state.json` brought back by a volume snapshot), it starts a new
  full generation instead.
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
| `BACKUP ABORT` | Cancels the running backup. It takes effect before the next object, retry or throttled wait; an upload already in flight finishes first (see Limits). The previous MANIFEST stays restorable. |

Errors: `ERR backup not configured`, `ERR backup already in progress`,
`ERR the server is shutting down`, `MISCONF ...` when the disk checks below
refuse, and an `ERR` naming the table when one is larger than
`MAREKVS_BACKUP_MAX_OBJECT_BYTES` (see Memory below).

`INFO backup` prints the `BACKUP STATUS` fields as `backup_<field>` plus
`backup_restored_timestamp_seconds`.

## Schedule

With `MAREKVS_BACKUP_INTERVAL_SECS > 0` each node starts a backup at every
wall-clock multiple of the interval (`00:00`, `01:00`, ... for hourly). The
ticks are aligned on purpose: every node cuts within clock skew of the others,
which keeps the window between the nodes' cuts, where a whole-cluster restore
can lose or resurrect writes, as small as possible (see below). A node that is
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
  less than twice `MAREKVS_DISK_MIN_AVAIL_MB` available. The watchdog samples
  every second; cancelling releases the pause and the queued deletions run,
  once the uploads in flight return.

## Restore

Restore recovers the **whole cluster**: every node is restored together, each
from its own backup. Set `MAREKVS_RESTORE_FROM` to `latest` or a generation
name, `MAREKVS_RESTORE_MODE=cluster` and `MAREKVS_RESTORE_ID` (any name for
this recovery, e.g. the date), and start the node on an **empty** data
directory. Before the store opens, the node downloads the generation into
`<data_dir>/db` and writes `<data_dir>/restore.pending`.

The configuration is safe to leave in place while the cluster recovers:

- A node whose data directory already holds a database ignores it.
- Each node restores **at most once per restore id**: it records the restore
  as `restore-<id>.json` under its prefix in the destination. A pod replaced
  on an empty volume later, with the same configuration, logs that it already
  ran the restore, starts empty and bootstraps from its peers instead of
  restoring an old backup as an authority into the live cluster.
- A node with no restorable backup at all (one added by a scale-up after the
  backups were taken) starts empty, with a warning, and bootstraps from its
  peers.

Use a new id for a new recovery.

`MAREKVS_RESTORE_MODE` has no default. `node` (one node into a live cluster) is
refused at start with "not yet supported": it is planned as
bootstrap-from-checkpoint, which scrubs the replication state, drops
partitions the node no longer owns and syncs against the peers in one pass.

The restore refuses a generation taken by another node id or another cluster
(from its catalog), one written with ondaDB format features this binary cannot
read, one whose cut is too old (next section), a generation with no MANIFEST
or no catalog, a `db/` directory that holds files but no database, and an
interrupted layout migration (`db.migrating/`).

Every read retries with exponential backoff on 5xx, 408, 429 and transport
errors (8 attempts over about two minutes). An interrupted download leaves the
marker and no MANIFEST; the next start with the variables set **resumes** a
download of the same generation, fetching only the table files not yet in
place, and wipes it when the generation changed. A start without the
variables refuses to open rather than create an empty database over the
partial download. A crash after the download finished but before the marker
was marked complete is finished on the next start, with or without the
variables.

### Restore age and deletes

A tombstone is stored with an ondaDB TTL of `gc_grace`, an **absolute**
expiry checked against the wall clock when it is read. A restored tombstone
keeps the expiry it was written with, so it disappears `gc_grace` after the
delete, however recently the backup was taken. Once it has, nothing stops
anti-entropy from copying the deleted record back from a node whose backup was
cut before the delete.

So a key deleted between the earliest and the latest cut of the restored
backups stays deleted only if the tombstone reaches every node (where it gets
a fresh TTL) before it expires. Each node therefore **refuses a backup cut more
than half its `gc_grace` ago** (`gc_grace_secs` in the catalog), leaving the
other half for the restore and for anti-entropy to converge. With the default
`gc_grace` of one hour, that means a backup no more than 30 minutes old.

`MAREKVS_RESTORE_ALLOW_EXPIRED_TOMBSTONES=true` restores an older backup
anyway. Then keys deleted between the earliest and the latest cut of the
restored backups can come back; deletes before the earliest cut, and writes,
are unaffected. If you depend on restoring older backups without that risk,
raise `MAREKVS_GC_GRACE_SECS` so that half of it covers your backup interval
plus the time a recovery takes (it also bounds how long a node may be down
before it must rejoin pull-only; see design/05).

On the first boot after a restore the node repairs the replication state the
rollback would otherwise break:

- **`ring:hw`** rises to at least the current wall-clock time in microseconds,
  so the node's replication sequence space starts above every cursor its peers
  still hold. Without this, writes accepted right after the restore would not
  reach the other replicas until the sequence caught up.
- **`alive:last`** is reset to now, so the nodes do not run the gc_grace
  rejoin (see below).
- **Budgets** (`BG.*`): the boot grant-fence applies as on a fresh volume,
  because grants acked after the backup's cut are missing locally.

The marker is removed once the node has finished joining.
`marekvs_restored_timestamp_seconds` is non-zero for the rest of that boot.
`MAREKVS_RESTORE_ONLY=true` exits after the download, without serving (an
init container, or a restore onto a volume for inspection).

A restore onto a different node id is not supported. A backup can be restored
only by a marekvs whose ondaDB reads its format, that is the same or a newer
release.

### Runbook: recover the whole cluster

1. Stop every node and give every one an empty volume.
2. Set `MAREKVS_RESTORE_FROM=latest`, `MAREKVS_RESTORE_MODE=cluster` and a new
   `MAREKVS_RESTORE_ID` on **every** node, and start them together.
3. Each node comes back at its own cut; replication and anti-entropy merge the
   copies. Expect under-replication metrics until anti-entropy converges.
4. Remove the restore configuration once the cluster has recovered (it is
   harmless until then: see above).

What you get is the merge of the per-node backups. Writes after the oldest
participating cut may or may not survive (they do if another node's later cut
holds them), so the restore point is a window, not an instant. Deletes in that
window survive only within the age limit above. Restore every node from the
same scheduled round when you can: aligned ticks keep the window small.

```warning
Never restore a single node in `cluster` mode into a live cluster. Cluster mode
tells the node it is an authority (it skips the gc_grace rejoin), so a node
restored from an old backup can resurrect deletes the rest of the cluster has
already purged. To replace one node, start it on an empty volume without the
restore variables; it bootstraps from its peers.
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
| `MAREKVS_BACKUP_UPLOAD_CONCURRENCY` | `4` | Parallel uploads, lowered automatically to fit `MAREKVS_BACKUP_MEMORY_BYTES`. |
| `MAREKVS_BACKUP_MEMORY_BYTES` | `536870912` (512 MiB) | Budget for upload buffers: concurrency × largest table stays within it (concurrency never drops below 1). |
| `MAREKVS_BACKUP_BPS` | `0` (unlimited) | Upload byte-rate limit. |
| `MAREKVS_BACKUP_ABORT_DISK_PCT` | high-water − 3 | Disk used-percent at which a running backup is cancelled. |
| `MAREKVS_BACKUP_PRUNE_GRACE_SECS` | `86400` | How long an object an incremental dropped is kept (at least one interval). Must exceed your longest restore. |
| `MAREKVS_BACKUP_MAX_OBJECT_BYTES` | `1073741824` (1 GiB) | Refuse to start when a table file is larger. S3 accepts up to 5 GiB per PUT. |
| `MAREKVS_RESTORE_FROM` | unset | `latest` or a generation name. Needs `MAREKVS_BACKUP_URL`. |
| `MAREKVS_RESTORE_MODE` | unset (required with `MAREKVS_RESTORE_FROM`) | `cluster`. `node` is refused: not yet supported. |
| `MAREKVS_RESTORE_ID` | unset (required with `MAREKVS_RESTORE_FROM`) | Names the recovery, 1-64 of `[A-Za-z0-9._-]`. Each node restores once per id. |
| `MAREKVS_RESTORE_ALLOW_EXPIRED_TOMBSTONES` | `false` | Restore a backup cut more than half its `gc_grace` ago; deletes between the nodes' cuts may come back. |
| `MAREKVS_RESTORE_ONLY` | `false` | Exit after restoring, without serving. |

**Credentials.** marekvs has no secret settings of its own. The S3 client uses
the standard chain: `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY`
(/ `AWS_SESSION_TOKEN`), the shared credentials file, web identity
(`AWS_ROLE_ARN` + `AWS_WEB_IDENTITY_TOKEN_FILE`, for IRSA-style setups), then
instance metadata. Secrets therefore never appear in `CONFIG GET`, `INFO` or
marekvs logs; an endpoint URL with embedded `user:pass@` is shown (and stored
in `backup-state.json`) with the credentials replaced by `***`. The node needs Put, Get, List and Delete on its prefix, so a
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
  with it the deletion pause, until the connection fails. `BACKUP ABORT`,
  shutdown and the disk watchdog stop the run before its next object, retry or
  throttled wait, but cannot interrupt a request in flight. Watch
  `marekvs_backup_running` against your interval.
- **Memory.** ondaDB uploads and restores every table file from one whole
  in-memory buffer (there is no streaming upload). A backup holds at most
  max(`MAREKVS_BACKUP_MEMORY_BYTES`, largest table) of such buffers, the
  largest table being at most `MAREKVS_BACKUP_MAX_OBJECT_BYTES`; a restore
  holds one table at a time. Budget for the HTTP client's own copy of the
  request body on top.
- **Restore is serial**, one object at a time; expect roughly the database size
  divided by single-stream throughput.
- **A failed backup re-uploads** what it had already sent the next time.
- **Each backup flushes both families**, adding one small L0 table each; keep
  the interval at minutes or more.
