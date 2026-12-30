---
title: Metrics reference
description: Every Prometheus series marekvs exports on :9121/metrics, what it means, which engine statistics stand behind the marekvs_db_* family, and suggested alert rules.
---

Every node serves Prometheus text format on `MAREKVS_METRICS_ADDR` (default
`0.0.0.0:9121`) at `/metrics`. All series are per node; aggregate in
Prometheus. Help strings in the scrape say the same as the "Meaning" column
below. The [monitoring UI](../ui/) charts the most useful of them live, without
Prometheus.

## Conventions

- **No labels on `marekvs_db_*`**, except the column-family config family and
  `marekvs_db_format_upgrade_info`. Per-family values describe the `data`
  family; `meta` holds the store epoch and budget slots and is left out.
- **Engine counters exported before ondaDB 0.23 are gauges.**
  `marekvs_db_bloom_skips_total`, `_sst_probes_total`, `_wal_syncs_total`,
  `_range_deletes`, `_range_fragment_cache_builds`, `_range_fragment_cache_hits`,
  `_excised_tables`, `_excised_bytes`, `_periodic_compactions`, `_compactions`
  and `_tombstone_density_compactions` are cumulative since the open but typed
  `gauge`, and only some carry `_total`. They are kept as they are so existing
  queries do not break. `rate()` and `increase()` work on them all the same.
- **Engine counters added since are real counters** named `*_total`, mirrored
  from the engine by delta. The engine's values and the registry both start
  at zero when the process opens the database.
- **Ceilings are exported next to what they bound** (block cache capacity,
  reader budget, compaction-debt high-water) so alerts can be written as
  ratios without hard-coding a deployment's settings.

## Storage engine (`marekvs_db_*`)

Refreshed every 2 seconds by the stats task from ondaDB's `DbStats`,
`CfStats` of `data`, and a few direct accessors.

### Block and value cache

| Metric | Type | Meaning | Question it answers |
|---|---|---|---|
| `marekvs_db_block_cache_bytes` | gauge | Bytes the block cache holds: klog data blocks plus cached vlog values. | Is the cache full? |
| `marekvs_db_block_cache_capacity_bytes` | gauge | `MAREKVS_BLOCK_CACHE_BYTES`. | What does "full" mean here? |
| `marekvs_db_block_cache_hits_total` | counter | Klog data-block hits on foreground reads. | Foreground hit rate, with `_misses_total`. |
| `marekvs_db_block_cache_misses_total` | counter | Klog data-block misses on foreground reads: block reads that reached the page cache or the device. | Same. |
| `marekvs_db_block_cache_evictions_total` | counter | Entries the clock hand evicted to stay under capacity. Explicit removals are not counted. | Is the working set larger than the cache? |
| `marekvs_db_vlog_cache_hits_total`, `_misses_total` | counter | Decoded vlog values (values over 512 B) served from or missed in the block cache. Zero unless `MAREKVS_VLOG_VALUE_CACHE_BYTES` > 0. | Is the value cache earning its share? |
| `marekvs_db_vlog_cache_bytes` | gauge | The part of `_block_cache_bytes` held by values. | How much did values take from klog blocks? |

"Foreground" is decided by the ondaDB IO class of the reading thread. ondaDB's
own flush and compaction neither count nor admit blocks (since ondaDB 0.10).
marekvs's anti-entropy digest scans, expiry scans and bootstrap streaming run
on shard threads, which are foreground: they count, admit and evict. A hit
rate that dips during an anti-entropy round on a cold partition is real cache
pollution, not a counting artifact.

A low hit rate with no evictions is a cold cache after a restart, not a small
one. A small cache shows the bytes pinned at capacity, a miss ratio that stays
high, and evictions tracking misses.

### Reads and filters

| Metric | Type | Meaning | Question it answers |
|---|---|---|---|
| `marekvs_db_point_reads_total` | counter | Point lookups in `data`, each key of a batch counted. Includes reads on the write path (merged writes), replication apply and DEBUG commands, not only client reads. | Denominator for probes per read. |
| `marekvs_db_bloom_skips_total` | gauge | Tables a bloom-filter negative ruled out. | Are filters filtering? |
| `marekvs_db_sst_probes_total` | gauge | Tables actually searched. | Same; `rate(sst_probes) / rate(point_reads)` is tables searched per read. |
| `marekvs_db_l0_files` | gauge | L0 tables in `data`. Each is a candidate for every point read. | Is compaction keeping up? |
| `marekvs_db_reader_resident_bytes` | gauge | Index and bloom bytes held by open SSTable readers. | Reader memory. |
| `marekvs_db_reader_budget_bytes` | gauge | `MAREKVS_MAX_OPEN_READER_BYTES` (0 = byte bound off). | Headroom for the above. |
| `marekvs_db_open_readers` | gauge | SSTable readers open. | |

**The bloom ratio changed meaning in ondaDB 0.10 (marekvs 0.4.0).** A point
read now stops at tables whose newest sequence is older than the version it
already holds, and those tables count as neither a skip nor a probe. So the
skip ratio `skips / (skips + probes)` is low on a workload that mostly reads
keys that exist, and that is healthy. It stays high on a workload dominated by
misses, because a miss still consults every table. The broken-filter signal is
zero skips while probes climb on a miss-heavy workload; a low ratio alone is
not.

### Compaction and tombstones

| Metric | Type | Meaning | Question it answers |
|---|---|---|---|
| `marekvs_db_compaction_debt_bytes` | gauge | Bytes by which `data`'s levels exceed their capacities. | Is ingest outrunning compaction? |
| `marekvs_db_compaction_debt_high_bytes` | gauge | `MAREKVS_COMPACTION_DEBT_HIGH_BYTES`. | Where writes stop. |
| `marekvs_db_compaction_write_stopped` | gauge | 1 while client writes are refused for compaction backlog. | |
| `marekvs_db_compactions` | gauge | Compaction jobs completed in `data` since open. | |
| `marekvs_db_periodic_compactions` | gauge | Subset picked by the age trigger. | Is idle reclamation happening? |
| `marekvs_db_tombstone_density_compactions` | gauge | Subset picked by the tombstone-density trigger. Zero while `MAREKVS_TOMBSTONE_DENSITY_TRIGGER` is 0. | Is the density trigger doing any work? |
| `marekvs_db_compaction_failures_total` | counter | Compaction attempts in `data` that returned an error. The error text is logged at `warn` when this advances. | Are compactions failing? A failing compaction leaves every trigger counter flat, which otherwise looks like having nothing to do. |
| `marekvs_db_tombstones` | gauge | Engine point tombstones in `data` tables. marekvs writes DEL, expiry and CRDT tombstones as puts, so this is mostly sorted-set score-index churn. | |
| `marekvs_db_entries` | gauge | Entries in `data` tables, shadowed versions included. | Denominator: `tombstones / entries` is the density the trigger reads. |
| `marekvs_db_table_syncs_total` | counter | Tables a flush or compaction synced (klog, vlog, directory; once per table). | Are new tables being made durable, and how many tables per second are written? |
| `marekvs_db_wal_syncs_total` | gauge | Physical WAL `sync_data()` calls. Never advances under `SyncMode::None`. | Is the WAL being synced? |

### Range deletes and excise (cold purge)

| Metric | Type | Meaning |
|---|---|---|
| `marekvs_db_range_deletes` | gauge | Range-delete records committed to `data` since open (one per purged partition). |
| `marekvs_db_range_fragments` | gauge | Range-tombstone fragments across `data`'s tables. |
| `marekvs_db_range_memtable_spans`, `_bytes` | gauge | Live range-delete spans held by memtables, and their bytes. |
| `marekvs_db_range_fragment_cache_bytes`, `_retained_bytes` | gauge | Range-fragment snapshot memory, current and including superseded generations. |
| `marekvs_db_range_fragment_cache_builds`, `_hits` | gauge | Snapshot builds and hits across live memtable sets. |
| `marekvs_db_excised_tables`, `_bytes` | gauge | Tables (and their bytes) retired by delete-only excise since open. |

See [disk reclaim](../disk-reclaim/) for how these fit together.

### Space reclamation holds

| Metric | Type | Meaning | Question it answers |
|---|---|---|---|
| `marekvs_db_deletions_paused` | gauge | ondaDB deletion pauses held (a nesting depth, not a flag). A [backup](../backup/) holds one for its whole upload. | Is something holding space reclamation? |
| `marekvs_db_deletions_queued` | gauge | Obsolete table files queued behind the pause; unlinked when the last pause is released. | How much is waiting? |

### Column-family settings

| Metric | Type | Meaning |
|---|---|---|
| `marekvs_db_cf_config{family,field}` | gauge | Numeric column-family settings as persisted (the values in effect). |
| `marekvs_db_cf_config_info{family,field,value}` | gauge | 1 for each non-numeric setting at its persisted value, e.g. `field="compression"`. |
| `marekvs_db_cf_config_mismatch{family,field}` | gauge | 1 where the environment asks for a value the open could not apply (create-only, or refused). |
| `marekvs_db_cf_config_create_only_drift{family}` | gauge | Create-only settings marekvs does not set whose persisted value differs from this build's ondaDB default (informational). |

### Format upgrade (ondaDB 0.9 to epoch 1)

A data directory written by marekvs 0.3.6 or older is converted on its first
open by marekvs 0.4.0 or later. The open that converts stores its report in
the `meta` family (`store:format_upgrade`), and every later open reads it
back, so these series survive restarts.

| Metric | Type | Meaning |
|---|---|---|
| `marekvs_db_format_upgrade_info{verify,resumed}` | gauge | 1 on a node whose database was converted; **absent** otherwise. `verify` is `scan` or `counts`; `resumed` is `true` when the open finished a conversion a crash had interrupted. |
| `marekvs_db_format_upgrade_duration_seconds` | gauge | Wall time of the rebuild, verification and swap. |
| `marekvs_db_format_upgrade_source_bytes` | gauge | Bytes of the 0.9 directory. |
| `marekvs_db_format_upgrade_upgraded_bytes` | gauge | Bytes of the rebuilt directory at the swap. |
| `marekvs_db_format_upgrade_tables`, `_entries` | gauge | Tables and internal entries the conversion wrote. |
| `marekvs_db_format_upgrade_timestamp_seconds` | gauge | Unix time the conversion finished. |
| `marekvs_db_format_upgrade_backup_bytes` | gauge | Bytes under `<data_dir>/.db.pre-yolo-*`, the kept 0.9 directory (`MAREKVS_FORMAT_UPGRADE_KEEP_BACKUP`, default on). Measured by a directory walk at start and every 5 minutes. |

The numeric gauges read 0 on a node that never converted. A node converted by
marekvs 0.4.x, before this report existed, has no stored report: `_info` is absent and the numbers are 0,
but `_backup_bytes` is still correct because it does not depend on the report.

`marekvs_db_total_bytes` does not count the kept backup, which holds about as
many bytes again. Until the backup is deleted, `marekvs_disk_avail_bytes`
drops by roughly twice what `marekvs_db_total_bytes` explains;
`_backup_bytes` is the difference.

A conversion in progress cannot be seen here: the metrics listener binds after
the database has opened, so during the conversion the target is simply down
(`up == 0`).

Rollout queries:

```promql
# Nodes whose conversion was recorded
count(marekvs_db_format_upgrade_info)
# Slowest conversion
max(marekvs_db_format_upgrade_duration_seconds)
# Conversion throughput, bytes per second, for sizing the rest of the fleet
marekvs_db_format_upgrade_source_bytes / (marekvs_db_format_upgrade_duration_seconds > 0)
# Size change of the rebuilt database
marekvs_db_format_upgrade_upgraded_bytes / (marekvs_db_format_upgrade_source_bytes > 0)
# Disk still held by kept backups
sum(marekvs_db_format_upgrade_backup_bytes)
```

### Read profiling (off by default)

ondaDB's database-wide read profile, counted only while profiling is on
(`MAREKVS_READ_PROFILING`, `CONFIG SET read-profiling yes`). See
[read profiling](../performance/#read-profiling) for what each ratio points
at.

| Metric | Type | Meaning |
|---|---|---|
| `marekvs_db_read_profile_enabled` | gauge | 1 while read profiling is on. Alert if it stays on longer than intended. |
| `marekvs_db_read_profile_point_reads_total`, `_multi_get_calls_total`, `_multi_get_keys_total`, `_iterator_ops_total` | counter | Profiled operations: single-key reads, `multi_get` calls and the keys they asked for, iterator seeks and steps. |
| `marekvs_db_read_profile_<field>_total` | counter | One per ondaDB `PerfContext` field: `bloom_probes`, `bloom_negatives`, `memtable_probes`, `sstable_probes`, `index_seeks`, `block_cache_hits`, `block_misses`, `block_read_bytes`, `bytes_decompressed`, `vlog_reads`, `vlog_read_bytes`, `vlog_cache_hits`, `iterator_seeks`, `iterator_steps`, `multiget_blocks_deduped`, `range_sources`, `range_masked`, `multiget_parallel_reads`, `multiget_io_waits`, `table_open_requests`, `table_open_bytes`, `table_open_overread_bytes` (SSTable opens: metadata requests, bytes read, and bytes the tail hint over-read). |

ondaDB zeroes its counters on every enable; these series are mirrored by
delta so they stay monotonic across toggles and resets. They sum both
column families and every kind of engine read (client reads, the read in
merged writes, replication apply, anti-entropy and expiry scans), so divide by
the profiler's own operation counts, not by `marekvs_commands_total`.

### Engine statistics not exported

Checked against ondaDB 0.24.1 and left out on purpose:

- `DbStats::managed_*` (five counters): marekvs does not use managed mode.
- `PerfContext::multiget_parallel_reads`, `multiget_io_waits`: only cold
  blocks on a storage tier that cannot mmap take that path; marekvs runs on
  local storage only. `DEBUG PERFCTX` omits them for the same reason.
- `DB::local_cache_stats()`: `None` without a remote storage tier.
- `DbStats::table_open_*` and `DB::open_stats()` (ondaDB 0.23.2): database-wide
  table-open totals. Not exported yet; the read profile has the same counters
  for profiled reads.
- `ReadResources::stats()`: shared read resources are for read-only opens.
- `DB::visible_seq()`, `discard_seq()`: managed-mode history bounds.
- A block cache entry count: ondaDB does not surface one in `DbStats`, so
  cache pressure is read from bytes, misses and evictions.

## Suggested alert rules

marekvs ships no rule files; these are starting points to copy into your
Prometheus rules. The block cache thresholds in particular need a week of
production data before they are trusted.

| Alert | Expression | For | Severity |
|---|---|---|---|
| Deletions paused for long | `marekvs_db_deletions_paused > 0` | 30m (tune to your longest backup) | warning |
| Deletions queued without a pause | `marekvs_db_deletions_queued > 0 and marekvs_db_deletions_paused == 0` | 5m | warning |
| Paused deletions filling the disk | `marekvs_db_deletions_paused > 0 and marekvs_disk_avail_bytes / marekvs_disk_total_bytes < 0.15` | 5m | critical |
| Block cache undersized | `marekvs_db_block_cache_capacity_bytes > 0 and marekvs_db_block_cache_bytes / marekvs_db_block_cache_capacity_bytes > 0.95 and rate(marekvs_db_block_cache_misses_total[10m]) / (rate(marekvs_db_block_cache_hits_total[10m]) + rate(marekvs_db_block_cache_misses_total[10m])) > 0.5 and rate(marekvs_db_block_cache_evictions_total[10m]) > 0` | 30m | info |
| Compaction failing | `increase(marekvs_db_compaction_failures_total[15m]) > 0` | 0m | warning |
| Pre-upgrade backup retained | `marekvs_db_format_upgrade_backup_bytes > 0` | 7d | info |
| Pre-upgrade backup crowding the disk | `marekvs_db_format_upgrade_backup_bytes > 0 and marekvs_disk_avail_bytes / marekvs_disk_total_bytes < 0.20` | 15m | warning |

The deletion queue drains when the last pause is released, so a queue
without a pause should not persist. The kept pre-upgrade backup is the only
way back to marekvs 0.3.6 and costs a full copy of the old database; delete it
once the rollout is accepted. Alerts for other subsystems are described with
them: [backup](../backup/), [disk reclaim](../disk-reclaim/) and read views in
[consistency](../consistency/).

## Other subsystems

### Commands and clients

| Metric | Type | Meaning |
|---|---|---|
| `marekvs_command_duration_seconds{cmd}` | histogram | Command service time (parse to reply), by command |
| `marekvs_command_errors_total{cmd}` | counter | Commands that replied with an error, by command |
| `marekvs_commands_total{cmd}` | counter | Commands processed, by command |
| `marekvs_connected_clients` | gauge | Currently connected clients |
| `marekvs_connections_accepted_total` | counter | Client TCP connections accepted |
| `marekvs_connections_closed_total` | counter | Client TCP connections closed |
| `marekvs_info{version,node_id}` | gauge | Static build/runtime info (value is 1) |
| `marekvs_net_input_bytes_total` | counter | Bytes read from clients (RESP) |
| `marekvs_net_output_bytes_total` | counter | Bytes written to clients (RESP) |
| `marekvs_uptime_seconds` | gauge | Process uptime |

### Peer mesh and replication

| Metric | Type | Meaning |
|---|---|---|
| `marekvs_fetches_issued_total` | counter | Read-through fetches issued to home replicas |
| `marekvs_fetches_served_total` | counter | Fetch/FetchCollection requests served to peers |
| `marekvs_interest_entries` | gauge | Live (partition, key, subscriber) interest leases held for peers |
| `marekvs_interest_rejected_total` | counter | Interest registrations rejected at MAREKVS_INTEREST_MAX_ENTRIES |
| `marekvs_mesh_conn_timeouts_total` | counter | Mesh connections closed by heartbeat idle timeout |
| `marekvs_mesh_input_bytes_total` | counter | Bytes read from peer mesh connections |
| `marekvs_mesh_output_bytes_total` | counter | Bytes written to peer mesh connections |
| `marekvs_mesh_peers` | gauge | Peer nodes with at least one live mesh connection |
| `marekvs_mesh_peers_forgotten_total` | counter | Departed peers whose dial loops were torn down by peer GC |
| `marekvs_repl_batches_received_total` | counter | Replication batches received from peers |
| `marekvs_repl_batches_sent_total` | counter | Replication batches pushed to peers |
| `marekvs_repl_inflight_bytes` | gauge | Largest per-peer unacked replication window (bytes) |
| `marekvs_repl_ops_applied_total` | counter | Remote ops merged into local storage |
| `marekvs_repl_ops_sent_total` | counter | Replication ops pushed to peers; `ops_sent / batches_sent` is the mean batch fill the linger buys |
| `marekvs_repl_send_failures_total` | counter | Replication batches dropped because the peer's writer queue was full or the peer was absent |
| `marekvs_repl_window_stalls_total` | counter | Pump passes that skipped a peer because its unacked replication window was full |
| `marekvs_ring_bytes` | gauge | Replication ring occupancy (bytes) |
| `marekvs_ring_ops` | gauge | Replication ring occupancy (ops) |
| `marekvs_stream_group_forwards_total{result}` | counter | Consumer-group commands forwarded to the stream's primary home: `ok`, `unreachable` (ran on this node's replica instead — delivery may duplicate), `timeout` (client told `TRYAGAIN`) |
| `marekvs_stream_group_served_total` | counter | Forwarded consumer-group commands run on this node for a peer |

### Anti-entropy, purge and expiry

| Metric | Type | Meaning |
|---|---|---|
| `marekvs_ae_digest_scans_total` | counter | Full partition scans performed to (re)compute a Merkle root (cache misses) |
| `marekvs_ae_repair_ops_total` | counter | Records pushed or pulled by anti-entropy repair |
| `marekvs_ae_rounds_total` | counter | Anti-entropy rounds completed |
| `marekvs_ae_scan_failures_total` | counter | Anti-entropy exchanges abandoned because a partition scan did not complete |
| `marekvs_cold_purge_empty_skips_total` | counter | Complete empty cold-partition probes skipped without issuing range deletes |
| `marekvs_cold_purge_stale_proofs_total` | counter | Cold cleanup attempts rejected due to stale generation or ownership proof |
| `marekvs_cold_purged_partitions_total` | counter | Partitions whose local copy was dropped by cold purge |
| `marekvs_cold_purged_records_total` | counter | Records dropped from partitions this node no longer owns (frozen; see cold_purged_partitions_total) |
| `marekvs_expiry_discovery_partitions_total` | counter | Partition quanta scanned for initial or invalidated discovery |
| `marekvs_expiry_due_partitions_total` | counter | Partition quanta scanned for a known due deadline |
| `marekvs_expiry_iterator_seconds` | histogram | Actual iterator construction and scan quantum duration |
| `marekvs_expiry_iterators_total` | counter | Partition iterators opened for expiry discovery |
| `marekvs_expiry_partitions_completed_total` | counter | Complete generation-stable partition discoveries |
| `marekvs_expiry_passes_total` | counter | Bounded expiry maintenance polls |
| `marekvs_expiry_records_total` | counter | Surfaced records visited by expiry discovery |
| `marekvs_expiry_scan_errors_total` | counter | Failed expiry scans retried without publishing absence |
| `marekvs_expiry_tick_seconds` | histogram | Actual bounded expiry poll duration |
| `marekvs_expiry_tombstones_total` | counter | Successfully committed active-expiry tombstones |
| `marekvs_scan_errors_total` | counter | Storage scans that ended incomplete (a reply or digest would have been short) |
| `marekvs_storage_fault_replies_total` | counter | Command replies replaced by an `IOERR` storage-fault error |
| `marekvs_storage_read_errors_total` | counter | Point reads (`get`, `get_into`, one key of a `multi_get`) that failed with a storage error. Never reported as a miss: the command fails, or the internal job handles it. Alert on any non-zero rate |
| `marekvs_storage_write_errors_total` | counter | Writes the storage engine refused |
| `marekvs_storage_writes_fenced_total` | counter | Writes skipped because their command or job had already hit a storage fault (a read-before-write that failed writes nothing) |

### Cluster, join and rejoin

| Metric | Type | Meaning |
|---|---|---|
| `marekvs_bootstrap_bytes_sent_total` | counter | Payload bytes streamed to joining peers (rate-paced) |
| `marekvs_bootstraps_completed_total` | counter | Partition bootstrap streams completed (BootstrapDone received) |
| `marekvs_cluster_effective_rf_min` | gauge | Minimum effective replication factor across partitions |
| `marekvs_cluster_members` | gauge | Members in the gossip view |
| `marekvs_cluster_owned_partitions` | gauge | Partitions this node homes |
| `marekvs_cluster_underreplicated_partitions` | gauge | Partitions with fewer than N home replicas |
| `marekvs_join_gate_pending_pids` | gauge | Partitions still holding the join gate (bootstrap or rejoin pending) |
| `marekvs_join_gate_timeouts_total` | counter | Times the join gate was overridden by MAREKVS_JOIN_TIMEOUT_SECS |
| `marekvs_rejoin_active` | gauge | 1 while the gc_grace pull-only rejoin is syncing home partitions |
| `marekvs_rejoin_dropped_records_total` | counter | Stale extra records shed during a gc_grace rejoin instead of being served |
| `marekvs_repair_delay_partitions_total` | counter | Gained partitions by repair-delay event, label `event`: `delayed` (gained through a lost owner), `released` (delay over, repair started), `cancelled` (left our ownership first, typically because the owner came back) |
| `marekvs_repair_delayed_partitions` | gauge | Partitions gained through a lost owner whose repair is still delayed |
| `marekvs_repair_streaming_partitions` | gauge | Gained partitions being repaired by a bootstrap stream; their reads stay read-through until it completes |

### Disk

| Metric | Type | Meaning |
|---|---|---|
| `marekvs_db_total_bytes` | gauge | On-disk SSTable bytes reported by the storage engine |
| `marekvs_disk_avail_bytes` | gauge | Available bytes on the filesystem holding the data directory (statvfs `f_bavail`: blocks reserved for root are not available) |
| `marekvs_disk_total_bytes` | gauge | Size of the filesystem holding the data directory (statvfs `f_blocks`) |
| `marekvs_disk_write_stopped` | gauge | 1 while client write commands are refused (disk above high-water) |

Both disk gauges are sampled every 2 s and are absent when statvfs fails.
Used space is `marekvs_disk_total_bytes - marekvs_disk_avail_bytes`: the whole
filesystem, including root-reserved blocks and anything other than marekvs on
the volume. It is the figure the write-stop water marks
(`MAREKVS_DISK_HIGH_WATER_PCT` / `_LOW_WATER_PCT`) compare against, and the one
the [operator](../operator/#disk-fill) sizes on with
`autoscale.targetDiskUsedPercent` and checks before every scale-down step.
Unlike `marekvs_db_total_bytes`, which counts only flushed SSTables, it covers
everything on the volume, including partitions the node gave up but has not
reclaimed yet.

```promql
# used fraction of each node's data volume
1 - marekvs_disk_avail_bytes / marekvs_disk_total_bytes
```

### Reclaim worker

| Metric | Type | Meaning |
|---|---|---|
| `marekvs_reclaim_chunk_seconds_total` | counter | Wall time inside compact_range (the data family's range-lock hold time) |
| `marekvs_reclaim_chunks_total` | counter | compact_range calls completed by the reclaim worker |
| `marekvs_reclaim_cycles_total` | counter | Reclaim cycles and operator sweeps completed |
| `marekvs_reclaim_deferred_backup_total` | counter | Cycles whose compaction was skipped because a backup held the deletion pause |
| `marekvs_reclaim_deferred_debt_seconds_total` | counter | Time the reclaim worker waited on the compaction-debt gate |
| `marekvs_reclaim_deferred_space_total` | counter | Chunks not started because the free-space preflight failed |
| `marekvs_reclaim_dirty_tables` | gauge | data-family tables carrying range-tombstone fragments at the last plan |
| `marekvs_reclaim_excised_tables_total` | counter | Tables unlinked by excise passes the reclaim worker ran |
| `marekvs_reclaim_failures_total` | counter | Flush, excise or compaction calls by the reclaim worker that returned an error |
| `marekvs_reclaim_flushes_total` | counter | Memtable flushes forced by the reclaim worker |
| `marekvs_reclaim_freed_bytes_total` | counter | Decrease in data-family bytes across reclaim cycles (approximate under writes) |
| `marekvs_reclaim_pending_partitions` | gauge | Purged partitions not yet covered by a cycle that left no dirty table |
| `marekvs_reclaim_state` | gauge | Reclaim worker state: 0 idle, 1 flushing, 2 excising, 3 compacting |

### Read views

| Metric | Type | Meaning |
|---|---|---|
| `marekvs_read_view_hold_seconds{purpose}` | histogram | How long read views were held, observed at release, by purpose |
| `marekvs_read_view_oldest_age_seconds` | gauge | Age of the oldest live read view (0 when none); alert when it stays above the hold ceiling |
| `marekvs_read_view_pinned_seq_lag` | gauge | Commits since the oldest live read view's sequence: how far back compaction must keep versions for it (0 when none) |
| `marekvs_read_view_refused_total{reason}` | counter | Read view pins refused (limit, disk, compaction, disabled) |
| `marekvs_read_view_repins_total{purpose}` | counter | Read views dropped and pinned again by a long walk, by purpose |
| `marekvs_read_view_revoked_total{purpose}` | counter | Read views revoked by the watchdog past their deadline, by purpose |
| `marekvs_read_views_live{purpose}` | gauge | Read views (pinned ondaDB snapshots) alive, by purpose |

### PostgreSQL replication

One series per source; see [PostgreSQL replication](../postgresql/).

| Metric | Type | Meaning |
|---|---|---|
| `marekvs_pg_connected{source}` | gauge | 1 while this node streams changes from the source. The sum over all nodes should be 1. |
| `marekvs_pg_lag_bytes{source}` | gauge | WAL written by PostgreSQL but not yet confirmed by marekvs (streaming node only) |
| `marekvs_pg_retained_wal_bytes{source}` | gauge | WAL PostgreSQL keeps on its disk for the slot (streaming node only); alert well below its free space |
| `marekvs_pg_changes_total{source,op}` | counter | Changes received, by `insert`, `update`, `delete`, `truncate` |
| `marekvs_pg_rows_copied_total{source}` | counter | Rows read by full copies |
| `marekvs_pg_errors_total{source}` | counter | Failed sessions and failed row writes; both are retried |
| `marekvs_pg_resyncs_total{source}` | counter | Full copies started |

### Backup, restore and seed

| Metric | Type | Meaning |
|---|---|---|
| `marekvs_backup_generation_age_seconds` | gauge | Age of the current backup generation |
| `marekvs_backup_last_duration_seconds` | gauge | Duration of the last finished backup |
| `marekvs_backup_last_success_timestamp_seconds` | gauge | Unix time the last successful backup finished (0 = none since start) |
| `marekvs_backup_last_uploaded_bytes` | gauge | Bytes the last successful backup uploaded |
| `marekvs_backup_last_uploaded_objects` | gauge | Objects the last successful backup uploaded |
| `marekvs_backup_pending_bytes` | gauge | Table bytes the next backup would upload (all live bytes when it would start a new generation) |
| `marekvs_backup_running` | gauge | 1 while a backup is uploading |
| `marekvs_backup_total{result}` | counter | Backups finished, by result |
| `marekvs_backup_uploaded_bytes_total` | counter | Bytes uploaded by backups, including failed ones |
| `marekvs_restored_timestamp_seconds` | gauge | Unix time this data directory was restored from a backup (0 = not restored) |
| `marekvs_seed_active` | gauge | 1 while seed mode holds the join gate (verifying a checkpoint) |
| `marekvs_seed_checkpoint_age_seconds` | gauge | Age of the seed checkpoint's cut when it was opened (0 = none or unknown) |
| `marekvs_seed_demoted_pids_total{reason}` | counter | Seed partitions dropped and streamed instead, by reason |
| `marekvs_seed_pending_pids` | gauge | Partitions awaiting seed sync (also in marekvs_join_gate_pending_pids) |
| `marekvs_seed_purged_unowned_pids_total` | counter | Checkpoint partitions this node will not own, range-deleted when seed mode ended |
| `marekvs_seed_restore_failures_total` | counter | Seed download attempts that failed (each retried, then the node starts empty) |
| `marekvs_seed_restored_bytes` | gauge | Bytes of the seed checkpoint downloaded or adopted |
| `marekvs_seed_shed_records_total` | counter | Checkpoint records dropped because the co-owner does not hold them |
| `marekvs_seed_sync_pulled_bytes_total` | counter | Payload bytes received for mismatched seed ranges |
| `marekvs_seed_sync_pulled_records_total` | counter | Records received for mismatched seed ranges |
| `marekvs_seed_sync_ranges_total{result}` | counter | Seed sync ranges compared, by result (match, mismatch) |
| `marekvs_seed_sync_scanned_bytes_total` | counter | Donor: bytes read to serve seed sync (digests and ranges) |

### DIFF

| Metric | Type | Meaning |
|---|---|---|
| `marekvs_diff_cache_bytes` | gauge | Conservative semantic cache bytes |
| `marekvs_diff_cache_hits_total` | counter | Semantic tree cache hits |
| `marekvs_diff_inflight_bytes` | gauge | Bytes reserved by DIFF admission |
| `marekvs_diff_inflight_requests` | gauge | Live DIFF admissions |
| `marekvs_diff_operations_total{op,result}` | counter | DIFF operations by verb and result |
| `marekvs_diff_queue_seconds` | histogram | DIFF worker queue wait |
| `marekvs_diff_records_total{kind}` | counter | DIFF scanned records |
| `marekvs_diff_rejections_total{reason}` | counter | DIFF rejections |
| `marekvs_diff_stage_seconds{stage}` | histogram | DIFF stage duration |
