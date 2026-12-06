# Changelog

All notable changes to marekvs, newest first. Each release links to its full
notes, which also cover upgrade steps and rollback. Container images are
published as `ghcr.io/yannick/marekvs:vX.Y.Z`.

New entries go under **Unreleased** in the same pull request as the change.

## Unreleased

Nothing yet.

## 0.5.0 — 2026-12-06

Backups to object storage, seeded node joins, disk reclaim after scale-out,
live column-family tuning, and much more engine telemetry. ondaDB 0.23.0 →
0.23.1, with no on-disk format change: 0.4.0 still opens a directory 0.5.0
has used. [Full release notes](https://marekvs.com/docs/releases/0.5.0/).

### Before you upgrade

- **Features that switch on once every node runs 0.5.0:**
  - cold purge of partitions a node no longer owns;
  - PN-counter HINCRBY on every node;
  - seed donors among higher-id co-owners.

  They were silently off because a mesh connection only exchanged feature
  bits in one direction. On a cluster that has been scaled out, expect
  purges soon after the upgrade.
- **Column-family settings are now applied to existing data directories**
  (`MAREKVS_CF_RECONCILE=apply`, the default).
  - Before upgrading, check `marekvs_db_cf_config_mismatch` on 0.4.0.
  - Directories created by 0.3.0 or 0.3.1 switch periodic compaction from 0
    to 24 h and rewrite most of the store once.
  - `MAREKVS_CF_RECONCILE=report` keeps 0.4.0's behaviour.
- **Kubernetes:**
  - The startup probe moves to `/alive`.
  - Apply the regenerated CRD before the new operator.
  - Set `backup.seed` and `restore` only once every pod runs 0.5.0.

### Added

- **Online backup and restore to S3 or `file://`.** `BACKUP` runs on demand
  or on a schedule, with incrementals, retention, rate and memory limits.
  `MAREKVS_RESTORE_*` restores a whole cluster.
- **Seeded joins.** A new node starts from a backup and verifies each
  partition against a live co-owner, fetching only what differs.
- **Disk reclaim after a partition purge** (`MAREKVS_RECLAIM_*`,
  `DEBUG RECLAIM`), including a disk-pressure trigger.
- **Live column-family tuning** through ondaDB `alter_column_family`:
  - compression (`MAREKVS_COMPRESSION`: `lz4`, `graduated`, `zstd`, `none`
    or a per-level list);
  - periodic compaction;
  - prefix-delta keys;
  - the vlog cache;
  - tombstone-density compaction (`MAREKVS_TOMBSTONE_DENSITY_*`).
- **Read views.** Keyspace walks (`KEYS`, `SCAN`, `RANDOMKEY`, `DBSIZE`,
  `FLUSHALL`) run under bounded snapshots off shard 0. Optional for
  anti-entropy (`MAREKVS_READ_VIEW_AE`).
- **Engine metrics:** block and vlog caches, point reads, compaction
  failures, table syncs, tombstones, the settings in force, and the
  format-upgrade report. Every series is documented in the
  [metrics reference](https://marekvs.com/docs/metrics/).
- **Read profiling**, off by default: `CONFIG SET read-profiling`,
  `DEBUG READPROFILE`, `INFO readprofile`.
- **Storage error metrics:** `marekvs_storage_read_errors_total`,
  `_write_errors_total`, `_writes_fenced_total` and `_fault_replies_total`.

### Changed

- **Storage errors fail the command** with `-IOERR storage read failed: …`
  or `… write failed: …`, and nothing more of that command is written.
  - A read error used to count as a miss.
  - A write error used to be answered `OK`.
- `SET k v GET` on a counter key returns the decimal value.
- `FLUSHALL` deletes nothing if its key walk does not complete.
- Writes during shutdown are refused with `MISCONF server is shutting down`.
- `INFO` with no argument also includes the `backup` and `readprofile`
  sections.
- Point reads go through ondaDB `get_into`: a 100 B GET makes 7 allocations
  instead of 11.

### Fixed

- Cold purge never ran in a real cluster.
- HINCRBY could lose concurrent increments made through any node other than
  the highest id.
- A purge freed no disk.
- The disk guard re-opened writes during shutdown.
- `SCAN` never reached cursor 0 on large keyspaces, and skipped a key at each
  page boundary.
- Anti-entropy roots failed on partitions under steady writes.
- Column-family settings were ignored on existing data directories.
- `LMOVE`, `RPOPLPUSH`, `BLMOVE` and `SMOVE` lost the element when the
  destination had the wrong type.
- A quarantined node could push unverified records.

### Known issues

- Single-op writes top out at about 26–43k ops/s per node: commits serialise
  on an ondaDB lock held across the WAL write
  ([ondaDB #62](https://github.com/yannick/ondadb/issues/62)).
- Bulk replication runs at about 1.5–2k ops/s per replica.
- A streamed join moves about 2.5 MiB/s.

## 0.4.0 — 2026-12-05

ondaDB 0.9.1 → 0.23.0, with a **one-time, one-way on-disk format upgrade**.
Includes everything from 0.3.6, which was merged but never tagged.
[Release on GitHub](https://github.com/yannick/marekvs/releases/tag/v0.4.0).

### Before you upgrade

- **The first start converts the database.**
  - The node rebuilds the database next to the old one, verifies the copy,
    swaps it in, and keeps the old directory as
    `$MAREKVS_DATA_DIR/.db.pre-yolo-<nonce>`. That directory is the only way
    back to 0.3.x.
  - It needs about the database's size again in free space on the same
    volume.
  - The node is not ready until the conversion finishes, so time it against
    the startup probe.
- Upgrade from 0.3.5 or later: the database must already be in
  `$MAREKVS_DATA_DIR/db`.
- Upgrade one node at a time. 0.4.0 and 0.3.x nodes can run in one cluster
  during the rollout.
- Every data directory must start once on 0.4.x before marekvs moves past
  ondaDB 0.27, which drops the old-format readers.

### Added

- `MAREKVS_FORMAT_UPGRADE` (`auto`/`forbid`),
  `MAREKVS_FORMAT_UPGRADE_VERIFY` (`scan`/`counts`) and
  `MAREKVS_FORMAT_UPGRADE_KEEP_BACKUP`.

### Changed

- Compaction reads no longer fill the block cache.
- Compression stays LZ4 on every level: ondaDB's new per-level default is not
  adopted.

### Fixed

From ondaDB 0.20.1 through 0.23.0:

- A deleted key could come back when flush workers published tables out of
  order and a compaction then dropped the tombstone.
- Two compactions could pick the same input tables.
- An expired TTL overwrite could bring back the older value under a held
  snapshot.
- A read could fail with a not-found I/O error when a compaction removed a
  table it had chosen.
- A table written while periodic compaction was first being enabled could
  never be picked by the periodic trigger.

From 0.3.6 (ondaDB 0.9.1):

- Compaction no longer loses data when reading an input table fails.
- A block failure in the middle of a scan is reported instead of ending the
  scan early.
- Compaction outputs never split one key's versions across tables.
- Periodic compaction is bounded per pass.

## 0.3.5 — 2026-09-24

[Release on GitHub](https://github.com/yannick/marekvs/releases/tag/v0.3.5).

### Changed

- **The ondaDB database moves into `$MAREKVS_DATA_DIR/db`.**
  - On first start, a flat 0.3.4 data directory is moved into `db/` by
    same-filesystem renames. Nothing is copied, and a crash during the move
    is finished by the next start.
  - The move refuses to touch a database that another process holds locked,
    or a directory that holds both layouts.
  - This is required before the ondaDB format upgrade in 0.4.0. That upgrade
    swaps the database directory, which fails, or silently leaves the
    volume, when the directory is the volume's mount point.
  - Rolling back to 0.3.4 means moving `db/*` back up one level.
- The website copy now leads with SSD storage, CRDT data types and
  distributed budgets.
