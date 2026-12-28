# Changelog

All notable changes to marekvs, newest first. Each release links to its full
notes, which also cover upgrade steps and rollback. Container images are
published as `ghcr.io/yannick/marekvs:vX.Y.Z`.

New entries go under **Unreleased** in the same pull request as the change.

## Unreleased

## 0.7.1 — 2026-12-28

Commands for monitoring tools: exact key sizes with `MEMORY USAGE`, node phases
with `CLUSTER MEMBERS` and the partition map with `CLUSTER PARTITIONS`. They are
what [marekvs-ui](https://github.com/yannick/marekvs-ui) uses, now described in
the new [Monitoring UI](https://marekvs.com/docs/ui/) page. No storage or
replication change.
[Full release notes](https://marekvs.com/docs/releases/0.7.1/).

### Added

- **`MEMORY USAGE key`** returns the exact bytes stored for a key (its records'
  internal keys and values, before compression). It reads a snapshot, so a large
  collection does not block other commands on its shard. `SAMPLES` is accepted
  for compatibility and ignored.
- **`CLUSTER MEMBERS`** lists every member with its phase (joining, active,
  leaving), and **`CLUSTER PARTITIONS`** the owners of every partition. Both
  are marekvs extensions for monitoring tools.

## 0.7.0 — 2026-12-27

marekvs can now follow a PostgreSQL database. `KEYS` and `SCAN` no longer list
deleted keys, and a joining node can no longer get stuck. ondaDB 0.23.4 → 0.23.6,
with no on-disk format change.
[Full release notes](https://marekvs.com/docs/releases/0.7.0/).

### Added

- **PostgreSQL replication:** marekvs can follow PostgreSQL 17 or newer (19
  recommended) through logical replication. A TOML file (`MAREKVS_PG_CONFIG`)
  names the tables, columns, row filters and key templates; rows become hashes
  or JSON documents. marekvs creates the publication and slot, copies the rows,
  and streams changes; one node does so per source, and another takes over when
  it fails. Replicated keys are read-only for clients, and `on_flush` decides
  whether `FLUSHALL` skips, clears or drops them. New commands `PG.STATUS`,
  `PG.PLAN`, `PG.RESYNC` and `PG.DROP`, an `INFO postgres` section and
  `marekvs_pg_*` metrics.
  [Setup guide](https://marekvs.com/docs/postgresql-setup/) and
  [reference](https://marekvs.com/docs/postgresql/).

### Changed

- **Dependencies:** ondaDB 0.23.4 → 0.23.6, with no on-disk format change.
  0.23.5 sizes the read that opens an object-store table by the table's own
  size class, so small tables no longer read as much as the largest one. 0.23.6
  only changes directory fsyncs on Windows.

### Fixed

- **`KEYS`, `SCAN` and `RANDOMKEY` listed keys that no longer exist.** Hashes,
  sets, lists, sorted sets, streams and JSON documents stayed in the list after
  `DEL`, `FLUSHALL` or expiry, although `EXISTS` and `DBSIZE` were right. Each
  key found is now checked, so `KEYS` over a large keyspace takes longer, and a
  `SCAN` call may return fewer than `COUNT` keys before the end, as in Redis.
- **A joining node could stay unready for good.** When a donor refused a
  partition because it was still joining itself, and a write reached that
  partition before the retry, the partition was never requested again and the
  join never completed.

## 0.6.0 — 2026-12-09

A hardening release: crash and correctness fixes, client and replication
resource limits, large values across the mesh, opt-in mesh authentication,
safer operator scale-downs, and dependency upgrades. ondaDB 0.23.1 → 0.23.4,
with no on-disk format change: 0.5.0 still opens a directory 0.6.0 has used.
[Full release notes](https://marekvs.com/docs/releases/0.6.0/).

### Before you upgrade

- **The rolling upgrade is safe.** Gossip runs on chitchat 0.14, pinned to
  wire protocol V0, which is byte-compatible with 0.9. Mesh authentication
  stays off unless `MAREKVS_CLUSTER_SECRET` is set.
- **Turning on `MAREKVS_CLUSTER_SECRET` is not rolling-safe.** Set it on
  every node at once; see *Securing the mesh* in the replication docs.
- **Messages too large for one frame are fragmented** (feature bit
  `FRAGMENT`). Until every node runs this version, sending such a message to
  an older peer fails at the sender.
- **Kubernetes:** the PodDisruptionBudget is now `maxUnavailable: 1`
  (previously `minAvailable` = replication factor, which let a drain evict
  all but RF pods at once). Re-apply `k8s/pdb.yaml`.
- **New client limits apply by default:**
  - `MAREKVS_MAXCLIENTS`: 10000
  - `MAREKVS_CLIENT_QUERY_BUFFER_LIMIT`: 1 GiB
  - `MAREKVS_PROTO_MAX_BULK_LEN`: 512 MiB
  - `MAREKVS_PUBSUB_OUTPUT_BUFFER_LIMIT`: 32 MiB

  They match Redis' defaults.

### Added

- `EXPIRE`, `PEXPIRE`, `EXPIREAT` and `PEXPIREAT` accept `NX`, `XX`, `GT`
  and `LT`.
- **Mesh peer authentication** (`MAREKVS_CLUSTER_SECRET`): a mutual
  HMAC-SHA256 challenge-response on every mesh connection. Gossip is not
  covered.
- `/undrain` on the metrics port. `/drain` now accepts POST as well as GET,
  and both endpoints can require a bearer token (`MAREKVS_ADMIN_TOKEN`).
- `MAREKVS_REPL_TIMEOUT_SECS` (Redis `repl-timeout`) for `REPLICAOF`
  upstream links.
- Read profile counters for SSTable opens (ondaDB 0.23.2):
  `marekvs_db_read_profile_table_open_requests_total`, `_table_open_bytes_total`
  and `_table_open_overread_bytes_total`, also in `DEBUG READPROFILE` and
  `INFO readprofile`.

### Changed

- **The RESP parser is incremental.** It caps header and inline lines at
  64 KiB. Before `AUTH`, a request may carry at most 10 arguments of at most
  16 KiB each.
- **A slow pub/sub subscriber is disconnected** once its backlog passes the
  limit; publishers never block on it.
- **Accept errors no longer stop the server.**
- **Replication batches are byte-bounded.** Bootstrap batches are cut at 256
  records or 1 MiB. Each stream is pinned to one connection, and streams and
  seed-sync run off the anti-entropy lane.
- **Operator:**
  - A scale-down step waits until the StatefulSet has converged and every
    pod's member count equals the replica count, with a 60 s cooldown. PVC
    reclaim also waits 5 minutes after the last step.
  - Lease expiry is judged on the local monotonic clock.
- `SET NX`/`XX` and `MSETNX` see keys of every type, as in Redis. The forms
  that read the key (`NX`, `XX`, `KEEPTTL`, `MSETNX`) delete the collection
  they replace. Plain `SET`, `SETEX` and `MSET` still only hide one, and
  `DEL`/`GETDEL` of that string now delete the hidden collection too.
- A TTL of 0 or below is an error for `SET`, `SETEX`, `PSETEX`, `GETEX` and
  `PROTO.SET`; `EXAT 0` used to mean no TTL.
- **Dependencies:**
  - Upgraded: mlua 0.12, chitchat 0.14, protox 0.10, pulldown-cmark 0.13,
    toml 1.
  - ondaDB 0.23.4 moves its S3 client to rust-s3 0.39, which clears the
    RustSec advisories against rustls 0.21, rustls-webpki 0.101, quick-xml
    0.32 and lru 0.12. It also picks up 0.23.2–0.23.3: an object-store table
    opens in one read.
  - serde_yaml (unmaintained) is replaced by serde-saphyr.
  - Unused dependencies are dropped.

### Fixed

- **Crashes from client input:**
  - overflowing counters (`DECRBY` with `i64::MIN`);
  - expiry deadlines;
  - `numkeys` arithmetic;
  - `XADD` stream ids;
  - pop counts sizing allocations;
  - `SETRANGE`/`APPEND` past 512 MiB;
  - blocking-command timeouts.
- `RENAME`/`RENAMENX` onto the same key deleted it.
- `SMOVE`/`LMOVE` are atomic on one shard and restore the element when the
  destination has the wrong type.
- `GETEX` turned a PN counter into a plain string.
- `XREAD` returned nothing for an invalid stream ID instead of an error.
- `ZRANGE` family: a negative `LIMIT` offset now returns an empty result.
- `HSCAN`/`SSCAN`/`ZSCAN` options are validated.
- `SRANDMEMBER`/`ZRANDMEMBER`/`HRANDFIELD` counts are range-checked;
  `HRANDFIELD` with a negative count may repeat fields.
- Scripts: keys of movablekeys commands are extracted, and cross-shard calls
  are refused before the job is sent.
- `AUTH`/`HELLO AUTH` compare passwords in constant time.
- **Cluster and replication:**
  - The membership view keeps only the newest generation of a node.
  - A value over about 8 MiB never replicated, and a bootstrap chunk over
    8 MiB was dropped while the partition was marked complete.
  - A failed command in a pipeline could shift the replies after it.
  - The `REPLICAOF` snapshot copy is consistent with the live stream.
  - After a node was paused past the mesh idle timeout (SIGSTOP, a VM
    pause), one of the connections its peer had abandoned in the meantime
    could take over and then drop the link. The node's writes then reached
    that peer only through anti-entropy. A connection that replaces another
    now closes it, so both sides reconnect cleanly. This predates 0.5.0.
- **Operator:** status patches can clear optional fields; the metrics
  parser handles NaN and braces in label values.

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
