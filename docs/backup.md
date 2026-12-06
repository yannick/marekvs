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
lost volumes, more than `N-1` nodes gone). A backup also **seeds** a single
node joining a live cluster (a replaced node, or a scale-up): the node starts
from a backup instead of an empty disk and pulls only what changed since
(see [Seeding a node](#seeding-a-node-from-a-backup)). It is not
point-in-time recovery: you restore the latest backup of a retained
generation, not an arbitrary moment.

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

`MAREKVS_RESTORE_MODE` has no default. `seed` and `node` restore one node
into a **live** cluster instead; they are described in
[Seeding a node](#seeding-a-node-from-a-backup) and need no restore id.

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

## Seeding a node from a backup

A node that joins a live cluster normally starts empty and streams every
partition it will own from its peers (design/06's join gate). In **seed
mode** it first downloads a backup, then checks it against the live cluster
partition by partition and fetches only what differs. Use it to replace a
node whose volume is gone, or to add a node, when streaming the full data set
is the slow part.

```bash
# replace node 2: same node id, empty volume, its own latest backup
MAREKVS_RESTORE_FROM=latest MAREKVS_RESTORE_MODE=node marekvs-server

# add node 3: seed from whichever node's backup covers it best
MAREKVS_RESTORE_FROM=latest MAREKVS_RESTORE_MODE=seed marekvs-server
```

**It needs a live cluster.** A seed is an untrusted cache: the node serves
nothing until a live (`Active`) owner has vouched for every partition it
will own. With no `Active` member it waits `MAREKVS_SEED_PEER_WAIT_SECS`
(forever by default; 10 minutes with the operator), then **drops the seed**
with an error in the log and joins empty. **Restoring a whole cluster is
cluster mode, never seed mode**: if every node of a lost cluster seeds, none
can verify, and they all come up empty (the backups are untouched; restore
them in cluster mode).

What happens, in order:

1. **Choose a source** (seed mode only). The node lists every node's backups
   under the cluster's prefix, takes each node's newest complete generation,
   refuses those from another cluster, another marekvs minor version, with
   capabilities this binary lacks, or cut more than
   `MAREKVS_SEED_MAX_AGE_SECS` ago, and estimates from the sidecar's
   partition bitmap how many of the partitions it will own each one covers.
   The best coverage wins (ties go to its own backup, then the newest cut).
   Below `MAREKVS_SEED_MIN_COVERAGE_PCT` it starts empty and streams.
   `MAREKVS_SEED_SOURCE` pins a node; `node` mode is `seed` with
   `MAREKVS_SEED_SOURCE=self`. Seeding from another node's backup needs read
   access to that node's prefix.
2. **Download**, with plan 01's resume (an interrupted download of the same
   generation fetches only what is missing). A failure retries up to three
   times from discovery and then starts empty; an interrupted download found
   at the next start without a complete marker is wiped and the node starts
   empty. `marekvs_seed_restore_failures_total` counts both.
3. **Scrub.** On open, every node-local key in the `meta` family is deleted
   (replication cursors, `ring:hw`, `alive:last`, join and rejoin state, budget
   escrow, peers) and the node mints a **new store epoch**; `ring:hw` is raised
   to wall-clock µs. The data is now just records.
4. **Verify.** The node holds the join gate. For each partition it will own,
   one of the partition's current `Active` owners (with `MAREKVS_REPLICAS_N=1`
   the only copy) that advertises `SEED_SYNC` sends digests of consecutive
   32-record ranges; the joiner digests the same ranges of its copy, and for
   every range that differs pulls the co-owner's records and drops its own
   records in that range that the co-owner lacks. Matching ranges cost a
   digest, not a copy. Progress is persisted every 5 s with the time of each
   verification, so a restart does not repeat recent work. Writes replicated
   to the node meanwhile are ignored; anti-entropy brings them after the
   join, as for every join.
5. **Finish.** Only when every partition the node will own is in sync,
   checked against one consistent view: partitions it will not own are
   range-deleted, `alive:last` is set to the oldest verification, the seed
   state is removed, and the node goes `Active`.

**Verifications age.** The node applies no replication while it seeds, so a
verified partition is current only as of its verification: a key deleted
afterwards is still live in it, and the owners' tombstone lives `gc_grace`.
A partition verified more than **gc_grace/2** ago, during a long join or
because the node crashed and stayed down, is verified again before the node
serves it, which leaves the tombstones at least gc_grace/2 to reach the node
by anti-entropy. A seed must therefore finish its verification pass within
gc_grace/2 (30 minutes at the default gc_grace of an hour); one that cannot
keeps re-verifying until `MAREKVS_SEED_DEADLINE_SECS` turns it into a stream
join. A crash right after the seed finished is caught by the gc_grace
rejoin rule, measured from the oldest verification.

A partition that cannot be verified is **demoted**: range-deleted and
streamed like an ordinary join. That happens when no co-owner supports seed
sync (`no_donor`: an older binary; upgrade donors first), after
`MAREKVS_SEED_SYNC_RETRIES` failed attempts (`retries`), when a record or
key is too large for a seed message (`oversized`), when
`MAREKVS_JOIN_TIMEOUT_SECS` expires (`timeout`), when
`MAREKVS_SEED_DEADLINE_SECS` expires (`deadline`), or when no member is
`Active` within `MAREKVS_SEED_PEER_WAIT_SECS` (`peer_wait`). If the range
delete of a demotion fails, the partition stays out of service and the
delete is retried; on a join timeout the node then exits rather than go
`Active` with unverified data.

**Deleted keys do not come back.** A seed may hold a key that was deleted
after its cut, and the delete's tombstone may have expired everywhere since
(tombstones live `gc_grace`). Verification compares the seed with what a live
owner holds now, including tombstones still in it, and a key the owner does
not have at all is dropped from the seed. Records unique to the seed are
**forfeited**, including writes its source never shipped before it died: the
same rule as a node rejoining after more than `gc_grace` offline. While it
seeds, the node pushes nothing it holds to its peers and answers no
read-through.

**`seed.adopt`.** A data directory copied from another node (a volume
snapshot, `rsync` of a stopped node) can be adopted without the object store:
write a file `seed.adopt` into the data directory, next to `db/`, containing
the source node id (or `unknown`) and optionally the cut time in Unix ms, and
start the node. It is scrubbed and verified exactly like a download. The file
is removed once the scrub is durable.

**Rollback.** Do not downgrade a node while `marekvs_seed_active` is 1: an
older binary does not know the seed state and would open the join gate on
unverified data. Wipe the volume instead. A finished seed is an ordinary
database.

### Runbook: replace a node

1. Confirm the cluster has `Active` nodes and the node's backups are recent
   (`BACKUP LIST`, `marekvs_backup_last_success_timestamp_seconds`).
2. Start the replacement with the same node id on an empty volume and
   `MAREKVS_RESTORE_FROM=latest MAREKVS_RESTORE_MODE=node`. With the operator,
   set `spec.backup.seed.enabled: true` and delete the pod and its PVC.
3. Watch `marekvs_seed_pending_pids` fall to 0; the node reports ready when it
   is `Active`. `marekvs_seed_demoted_pids_total` says how much was streamed
   instead.

### Runbook: scale up

Set `MAREKVS_RESTORE_FROM=latest MAREKVS_RESTORE_MODE=seed` on the new node
(the operator does it with `spec.backup.seed.enabled`). With `N` nodes a
single backup covers about `RF / N` of the new node's partitions; when that
is below `MAREKVS_SEED_MIN_COVERAGE_PCT` the node logs why and joins by
streaming. Seeding pays off for node replacement and for small clusters.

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
| `MAREKVS_RESTORE_MODE` | unset (required with `MAREKVS_RESTORE_FROM`) | `cluster` (whole-cluster recovery), `seed` (join a live cluster from any node's backup) or `node` (`seed` from this node's own backup). |
| `MAREKVS_RESTORE_ID` | unset (required with `cluster`) | Names the recovery, 1-64 of `[A-Za-z0-9._-]`. Each node restores once per id. Ignored by `seed` and `node`. |
| `MAREKVS_SEED_SOURCE` | `auto` | `seed` mode: `auto` (best coverage), `self`, or a node id. |
| `MAREKVS_SEED_MAX_AGE_SECS` | `86400` | Backups cut longer ago are not used for a seed. An efficiency cut-off, not a safety bound. |
| `MAREKVS_SEED_MIN_COVERAGE_PCT` | `50` | Below this share of the partitions the node will own, start empty instead. |
| `MAREKVS_SEED_SYNC_PARALLEL` | `4` | Partitions verified at once by a seeding node. |
| `MAREKVS_SEED_SYNC_RETRIES` | `3` | Failed verifications before a partition is dropped and streamed. |
| `MAREKVS_SEED_PEER_WAIT_SECS` | `0` (operator: `600`) | How long a seeding node waits for an `Active` member before it drops the seed and joins empty; `0` waits forever (bounded by the deadline). |
| `MAREKVS_SEED_DEADLINE_SECS` | `7200` | How long seed mode may hold the join gate; then every unverified partition is dropped and streamed. `0` = no limit. |
| `MAREKVS_SEED_SYNC_RATE_MB` | `256` | Donor side: scan pacing for seed verification in MiB/s; `0` is unlimited. |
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
| `marekvs_seed_active` | gauge | 1 while seed mode holds the join gate. |
| `marekvs_seed_checkpoint_age_seconds` | gauge | Age of the seed's cut when the node opened it; 0 when unknown or not seeded. |
| `marekvs_seed_restored_bytes` | gauge | Bytes downloaded (or adopted). |
| `marekvs_seed_pending_pids` | gauge | Partitions still to verify; also counted in `marekvs_join_gate_pending_pids`. |
| `marekvs_seed_sync_ranges_total{result}` | counter | Ranges compared: `match` (kept) or `mismatch` (replaced). |
| `marekvs_seed_sync_pulled_records_total`, `_pulled_bytes_total` | counter | Records received for mismatched ranges. |
| `marekvs_seed_shed_records_total` | counter | Seed records dropped because no live co-owner holds them. |
| `marekvs_seed_demoted_pids_total{reason}` | counter | Partitions dropped and streamed instead: `no_donor`, `retries`, `oversized`, `timeout`, `deadline`, `peer_wait`. |
| `marekvs_seed_purged_unowned_pids_total` | counter | Partitions the node will not own, range-deleted when the seed finished. |
| `marekvs_seed_sync_scanned_bytes_total` | counter | Donor side: bytes read to serve seed verification. |
| `marekvs_seed_restore_failures_total` | counter | Seed downloads that failed and were retried or given up. |

`INFO replication` shows `seed_active`, `seed_source_node`, `seed_cut_unix_ms`
and `seed_pending_pids`.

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
