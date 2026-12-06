//! Prometheus metrics registry (design/07 §Observability). One `Metrics`
//! per process, shared by the engine (per-command stats), the server
//! (client connections, RESP throughput), and the replication layer (mesh
//! throughput, ring/cluster gauges — updated by a small stats task).
//!
//! Hot-path cost: one label lookup + atomic add per command, one histogram
//! observe per command, one atomic add per socket read/write.

use prometheus::{
    Counter, Encoder, GaugeVec, Histogram, HistogramOpts, HistogramVec, IntCounter, IntCounterVec,
    IntGauge, IntGaugeVec, Opts, Registry, TextEncoder,
};

/// Latency buckets: 50 µs … 2.5 s (storage ops are µs-class; the long tail
/// captures shard-queue waits and blocking-poll granularity).
const LATENCY_BUCKETS: &[f64] = &[
    0.00005, 0.0001, 0.00025, 0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0,
    2.5,
];

pub struct Metrics {
    pub registry: Registry,

    // --- commands (engine dispatch) ---
    pub commands_total: IntCounterVec,          // {cmd}
    pub command_errors_total: IntCounterVec,    // {cmd}
    pub command_duration_seconds: HistogramVec, // {cmd}

    // --- client connections / RESP traffic (server) ---
    pub connections_accepted_total: IntCounter,
    pub connections_closed_total: IntCounter,
    pub connected_clients: IntGauge,
    pub net_input_bytes_total: IntCounter,
    pub net_output_bytes_total: IntCounter,

    // --- peer mesh traffic (repl) ---
    pub mesh_input_bytes_total: IntCounter,
    pub mesh_output_bytes_total: IntCounter,
    pub mesh_peers: IntGauge,
    pub mesh_conn_timeouts_total: IntCounter,
    /// Peers whose dial loops were torn down after they left the membership
    /// view for longer than MAREKVS_MESH_PEER_GC_SECS (T2-10).
    pub mesh_peers_forgotten_total: IntCounter,
    /// Records dropped by cold purge: this node's local copy of a partition it
    /// no longer owns, released after the delay and the clean-round evidence
    /// (T2-9). Reclaims the disk that every scale event used to strand.
    ///
    /// **Frozen since the purge became a range delete.** A range delete retires
    /// a whole `[pid, pid+1)` interval as one record, so there is no record
    /// count to report without reinstating the scan the range delete exists to
    /// remove. Kept registered so existing dashboards and alerts do not break
    /// on a missing series; `cold_purged_partitions_total` is the live signal
    /// and `marekvs_db_excised_bytes` is the space actually reclaimed.
    pub cold_purged_records_total: IntCounter,
    /// Partitions whose local copy cold purge dropped — the live purge signal.
    pub cold_purged_partitions_total: IntCounter,

    // --- replication (repl) ---
    pub repl_batches_sent_total: IntCounter,
    pub repl_ops_sent_total: IntCounter,
    pub repl_send_failures_total: IntCounter,
    pub repl_window_stalls_total: IntCounter,
    pub repl_inflight_bytes: IntGauge,
    pub repl_batches_received_total: IntCounter,
    pub repl_ops_applied_total: IntCounter,
    pub fetches_served_total: IntCounter,
    pub fetches_issued_total: IntCounter,
    pub ae_rounds_total: IntCounter,
    pub ae_repair_ops_total: IntCounter,
    pub ae_digest_scans_total: IntCounter,
    /// Anti-entropy exchanges abandoned because a partition scan did not
    /// complete. Non-zero means repair rounds are being skipped — the safe
    /// outcome, but convergence stalls until the underlying storage recovers.
    pub ae_scan_failures_total: IntCounter,
    /// Storage scans that ended incomplete, process-wide (mirrors
    /// `store::scan_errors_total`). The alert signal for silently-short reads.
    pub scan_errors_total: IntCounter,

    // --- ondaDB engine internals (design/09 §Storage floor) ---
    /// Resident bytes held by SSTable readers the table cache has open — index
    /// blocks plus bloom filters. Before ondaDB 0.7 this was unbounded and
    /// invisible, and it grew with total stored bytes rather than working set.
    pub db_reader_resident_bytes: IntGauge,
    /// The byte ceiling those readers are held under
    /// (`MAREKVS_MAX_OPEN_READER_BYTES`); `0` means the byte bound is off.
    /// Resident approaching budget means eviction pressure, not a leak.
    pub db_reader_budget_bytes: IntGauge,
    /// SSTable readers currently open.
    pub db_open_readers: IntGauge,
    /// L0 files in the `data` CF. A climbing value means compaction is not
    /// keeping up and reads are probing more tables each level.
    pub db_l0_files: IntGauge,
    /// Bytes by which the `data` CF's levels exceed their capacities — the
    /// backlog compaction still owes (ondaDB ≥0.8 `CfStats::compaction_debt`).
    ///
    /// This is the signal `db_l0_files` cannot give on its own: L0 depth shows
    /// flush outrunning L0→L1, while debt accumulates across *every* level and
    /// is what ondaDB paces and then blocks writers against. A value climbing
    /// towards `marekvs_db_compaction_debt_high_bytes` means ingest is
    /// outrunning compaction and the sustained write rate is lower than
    /// whatever a burst just reported.
    pub db_compaction_debt_bytes: IntGauge,
    /// The debt at which client writes are refused — the guard's high-water
    /// mark (`MAREKVS_COMPACTION_DEBT_HIGH_BYTES`), exported so an alert can be
    /// written as a ratio instead of hardcoding the deployment's threshold.
    pub db_compaction_debt_high_bytes: IntGauge,
    /// 1 while client write commands are refused for compaction backlog.
    pub db_compaction_write_stopped: IntGauge,
    /// Range-delete records committed to the `data` CF, and the durable
    /// fragments they still cost after flush and compaction have clipped them.
    ///
    /// These CF counters cover committed range deletes and catalogued SST
    /// fragments. They exclude live memtable spans; the DB range_memtable
    /// and range_fragment_cache/retained metrics expose that memory separately.
    pub cold_purge_empty_skips_total: IntCounter,
    pub cold_purge_stale_proofs_total: IntCounter,
    pub db_range_memtable_spans: IntGauge,
    pub db_range_memtable_bytes: IntGauge,
    pub db_range_fragment_cache_bytes: IntGauge,
    pub db_range_fragment_retained_bytes: IntGauge,
    pub db_range_fragment_cache_builds: IntGauge,
    pub db_range_fragment_cache_hits: IntGauge,
    pub db_range_deletes: IntGauge,
    pub db_range_fragments: IntGauge,
    /// Tables delete-only excise has retired, and the bytes they held — space
    /// reclaimed **without reading or rewriting** the data, by catalog edit.
    /// This is the real answer to "did the purge give the disk back", which is
    /// why the frozen `cold_purged_records_total` was not worth preserving.
    pub db_excised_tables: IntGauge,
    pub db_excised_bytes: IntGauge,
    /// Compactions the periodic (age) trigger picked rather than a capacity
    /// trigger — the subset of compaction work that exists to reclaim rather
    /// than to reshape.
    ///
    /// This is how idle reclamation becomes visible at all. gc_grace tombstones
    /// and collection elements shadowed by a head tombstone's del_hlc are only
    /// removed by compaction, and a size trigger never fires on a family that
    /// has stopped being written; a flat zero here on an idle node means they
    /// are accumulating.
    pub db_periodic_compactions: IntGauge,
    /// Engine point tombstones (`db.delete`) resident in `data` tables, and
    /// the entries they are a fraction of. marekvs writes DEL, expiry and CRDT
    /// tombstones as puts, so this is almost entirely sorted-set score-index
    /// churn; `tombstones / entries` near zero means the density trigger has
    /// nothing to do on this workload.
    pub db_tombstones: IntGauge,
    pub db_entries: IntGauge,
    /// Compaction jobs completed in `data` (all triggers), and the subset the
    /// tombstone-density trigger picked. Reset at open, like the others.
    pub db_compactions: IntGauge,
    pub db_tombstone_density_compactions: IntGauge,
    /// Column-family settings as PERSISTED (the values in force, after the
    /// open applied what ondaDB can alter), `{family, field}`; and 1 where
    /// the environment still asks for something else: a create-only field,
    /// or a value ondaDB refused.
    pub db_cf_config: GaugeVec,
    pub db_cf_config_mismatch: IntGaugeVec,
    /// Info-style companion for fields without a natural number (`sync_mode`,
    /// `compression`): 1 at `{family, field, value}` with the persisted value.
    pub db_cf_config_info: IntGaugeVec,
    /// `{family}`: how many create-only settings marekvs does not set have a
    /// persisted value other than this build's ondaDB default. Informational:
    /// a directory created under older ondaDB defaults keeps them.
    pub db_cf_config_create_only_drift: IntGaugeVec,
    /// SSTable probes skipped by a bloom-filter negative, and probes actually
    /// issued. The ratio is the direct check that ondaDB 0.7.1's bloom-sizing
    /// fix is live — before it, compacted tables measured **zero** skips.
    pub db_bloom_skips_total: IntGauge,
    pub db_sst_probes_total: IntGauge,
    /// Successful physical WAL `sync_data()` calls. Under `SyncMode::None` this
    /// never advances, which is what makes it a durability assertion rather
    /// than a restatement of config.
    pub db_wal_syncs_total: IntGauge,
    /// Deletion pauses ondaDB currently holds (nesting depth). A backup holds
    /// one for its whole upload; while it does, compaction's retired inputs
    /// are queued instead of unlinked and disk usage grows.
    pub db_deletions_paused: IntGauge,
    /// Obsolete table files queued behind those pauses.
    pub db_deletions_queued: IntGauge,
    pub ring_ops: IntGauge,
    pub ring_bytes: IntGauge,
    pub join_gate_pending_pids: IntGauge,
    pub bootstrap_bytes_sent_total: IntCounter,
    pub rejoin_active: IntGauge,
    pub rejoin_dropped_records_total: IntCounter,
    pub interest_entries: IntGauge,
    pub interest_rejected_total: IntCounter,
    pub bootstraps_completed_total: IntCounter,
    pub join_gate_timeouts_total: IntCounter,

    // --- seed mode (plan 02; joiner unless noted) ---
    pub seed_active: IntGauge,
    pub seed_checkpoint_age_seconds: IntGauge,
    pub seed_restored_bytes: IntGauge,
    pub seed_pending_pids: IntGauge,
    pub seed_sync_ranges_total: IntCounterVec, // {result}
    pub seed_sync_pulled_records_total: IntCounter,
    pub seed_sync_pulled_bytes_total: IntCounter,
    pub seed_shed_records_total: IntCounter,
    pub seed_demoted_pids_total: IntCounterVec, // {reason}
    pub seed_purged_unowned_pids_total: IntCounter,
    /// Donor side.
    pub seed_sync_scanned_bytes_total: IntCounter,
    pub seed_restore_failures_total: IntCounter,

    // --- cluster (repl stats task) ---
    pub cluster_members: IntGauge,
    pub cluster_underreplicated_partitions: IntGauge,
    pub cluster_effective_rf_min: IntGauge,
    pub cluster_owned_partitions: IntGauge,

    // --- disk (repl stats task; also the operator disk-autoscale signal) ---
    pub disk_total_bytes: IntGauge,
    pub disk_avail_bytes: IntGauge,
    pub db_total_bytes: IntGauge,
    pub disk_write_stopped: IntGauge,

    // --- reclaim worker (plan 04; mirrored from store::reclaim atomics) ---
    pub reclaim_state: IntGauge,
    pub reclaim_dirty_tables: IntGauge,
    pub reclaim_pending_partitions: IntGauge,
    pub reclaim_cycles_total: IntCounter,
    pub reclaim_flushes_total: IntCounter,
    pub reclaim_excised_tables_total: IntCounter,
    pub reclaim_chunks_total: IntCounter,
    pub reclaim_chunk_seconds_total: Counter,
    pub reclaim_freed_bytes_total: IntCounter,
    pub reclaim_deferred_space_total: IntCounter,
    pub reclaim_deferred_debt_seconds_total: Counter,
    pub reclaim_deferred_backup_total: IntCounter,
    pub reclaim_failures_total: IntCounter,

    // --- read views (plan 05; set by engine_stats from store::read_view) ---
    pub read_views_live: IntGaugeVec, // {purpose}
    pub read_view_oldest_age_seconds: prometheus::Gauge,
    pub read_view_pinned_seq_lag: IntGauge,

    // --- process ---
    pub uptime_seconds: IntGauge,
    pub info: IntGaugeVec, // {version, node_id} = 1
}

macro_rules! counter {
    ($reg:expr, $name:expr, $help:expr) => {{
        let c = IntCounter::new($name, $help).unwrap();
        $reg.register(Box::new(c.clone())).unwrap();
        c
    }};
}

macro_rules! gauge {
    ($reg:expr, $name:expr, $help:expr) => {{
        let g = IntGauge::new($name, $help).unwrap();
        $reg.register(Box::new(g.clone())).unwrap();
        g
    }};
}

impl Metrics {
    pub fn new(node_id: u16) -> Metrics {
        let registry = Registry::new();

        let commands_total = IntCounterVec::new(
            Opts::new("marekvs_commands_total", "Commands processed, by command"),
            &["cmd"],
        )
        .unwrap();
        registry.register(Box::new(commands_total.clone())).unwrap();

        let command_errors_total = IntCounterVec::new(
            Opts::new(
                "marekvs_command_errors_total",
                "Commands that replied with an error, by command",
            ),
            &["cmd"],
        )
        .unwrap();
        registry
            .register(Box::new(command_errors_total.clone()))
            .unwrap();

        let command_duration_seconds = HistogramVec::new(
            HistogramOpts::new(
                "marekvs_command_duration_seconds",
                "Command service time (parse to reply), by command",
            )
            .buckets(LATENCY_BUCKETS.to_vec()),
            &["cmd"],
        )
        .unwrap();
        registry
            .register(Box::new(command_duration_seconds.clone()))
            .unwrap();

        let info = IntGaugeVec::new(
            Opts::new("marekvs_info", "Static build/runtime info (value is 1)"),
            &["version", "node_id"],
        )
        .unwrap();
        registry.register(Box::new(info.clone())).unwrap();
        info.with_label_values(&[env!("CARGO_PKG_VERSION"), &node_id.to_string()])
            .set(1);

        let db_cf_config = GaugeVec::new(
            Opts::new(
                "marekvs_db_cf_config",
                "Column-family settings as persisted (the values in effect)",
            ),
            &["family", "field"],
        )
        .unwrap();
        registry.register(Box::new(db_cf_config.clone())).unwrap();
        let db_cf_config_mismatch = IntGaugeVec::new(
            Opts::new(
                "marekvs_db_cf_config_mismatch",
                "1 where the environment requests a column-family setting other than the \
                 persisted one and the open could not apply it (create-only, or refused)",
            ),
            &["family", "field"],
        )
        .unwrap();
        registry
            .register(Box::new(db_cf_config_mismatch.clone()))
            .unwrap();
        let db_cf_config_info = IntGaugeVec::new(
            Opts::new(
                "marekvs_db_cf_config_info",
                "1 for each non-numeric column-family setting at its persisted \
                 value (the value in effect), e.g. field=\"compression\",value=\"lz4\"",
            ),
            &["family", "field", "value"],
        )
        .unwrap();
        registry
            .register(Box::new(db_cf_config_info.clone()))
            .unwrap();
        let db_cf_config_create_only_drift = IntGaugeVec::new(
            Opts::new(
                "marekvs_db_cf_config_create_only_drift",
                "Create-only column-family settings marekvs does not set whose persisted \
                 value differs from this build's ondaDB default (informational)",
            ),
            &["family"],
        )
        .unwrap();
        registry
            .register(Box::new(db_cf_config_create_only_drift.clone()))
            .unwrap();

        Metrics {
            commands_total,
            db_cf_config,
            db_cf_config_mismatch,
            db_cf_config_info,
            db_cf_config_create_only_drift,
            command_errors_total,
            command_duration_seconds,

            connections_accepted_total: counter!(
                registry,
                "marekvs_connections_accepted_total",
                "Client TCP connections accepted"
            ),
            connections_closed_total: counter!(
                registry,
                "marekvs_connections_closed_total",
                "Client TCP connections closed"
            ),
            connected_clients: gauge!(
                registry,
                "marekvs_connected_clients",
                "Currently connected clients"
            ),
            net_input_bytes_total: counter!(
                registry,
                "marekvs_net_input_bytes_total",
                "Bytes read from clients (RESP)"
            ),
            net_output_bytes_total: counter!(
                registry,
                "marekvs_net_output_bytes_total",
                "Bytes written to clients (RESP)"
            ),

            mesh_input_bytes_total: counter!(
                registry,
                "marekvs_mesh_input_bytes_total",
                "Bytes read from peer mesh connections"
            ),
            mesh_output_bytes_total: counter!(
                registry,
                "marekvs_mesh_output_bytes_total",
                "Bytes written to peer mesh connections"
            ),
            mesh_peers: gauge!(
                registry,
                "marekvs_mesh_peers",
                "Peer nodes with at least one live mesh connection"
            ),
            mesh_conn_timeouts_total: counter!(
                registry,
                "marekvs_mesh_conn_timeouts_total",
                "Mesh connections closed by heartbeat idle timeout"
            ),

            repl_batches_sent_total: counter!(
                registry,
                "marekvs_repl_batches_sent_total",
                "Replication batches pushed to peers"
            ),
            repl_ops_sent_total: counter!(
                registry,
                "marekvs_repl_ops_sent_total",
                "Replication ops pushed to peers"
            ),
            repl_send_failures_total: counter!(
                registry,
                "marekvs_repl_send_failures_total",
                "Replication batches dropped because the peer's writer queue was full or the peer was absent"
            ),
            repl_window_stalls_total: counter!(
                registry,
                "marekvs_repl_window_stalls_total",
                "Pump passes that skipped a peer because its unacked replication window was full"
            ),
            repl_inflight_bytes: gauge!(
                registry,
                "marekvs_repl_inflight_bytes",
                "Largest per-peer unacked replication window (bytes)"
            ),
            repl_batches_received_total: counter!(
                registry,
                "marekvs_repl_batches_received_total",
                "Replication batches received from peers"
            ),
            repl_ops_applied_total: counter!(
                registry,
                "marekvs_repl_ops_applied_total",
                "Remote ops merged into local storage"
            ),
            fetches_served_total: counter!(
                registry,
                "marekvs_fetches_served_total",
                "Fetch/FetchCollection requests served to peers"
            ),
            fetches_issued_total: counter!(
                registry,
                "marekvs_fetches_issued_total",
                "Read-through fetches issued to home replicas"
            ),
            ae_rounds_total: counter!(
                registry,
                "marekvs_ae_rounds_total",
                "Anti-entropy rounds completed"
            ),
            ae_repair_ops_total: counter!(
                registry,
                "marekvs_ae_repair_ops_total",
                "Records pushed or pulled by anti-entropy repair"
            ),
            ae_digest_scans_total: counter!(
                registry,
                "marekvs_ae_digest_scans_total",
                "Full partition scans performed to (re)compute a Merkle root (cache misses)"
            ),
            mesh_peers_forgotten_total: counter!(
                registry,
                "marekvs_mesh_peers_forgotten_total",
                "Departed peers whose dial loops were torn down by peer GC"
            ),
            cold_purged_records_total: counter!(
                registry,
                "marekvs_cold_purged_records_total",
                "Records dropped from partitions this node no longer owns (frozen; see cold_purged_partitions_total)"
            ),
            cold_purged_partitions_total: counter!(
                registry,
                "marekvs_cold_purged_partitions_total",
                "Partitions whose local copy was dropped by cold purge"
            ),
            ae_scan_failures_total: counter!(
                registry,
                "marekvs_ae_scan_failures_total",
                "Anti-entropy exchanges abandoned because a partition scan did not complete"
            ),
            scan_errors_total: counter!(
                registry,
                "marekvs_scan_errors_total",
                "Storage scans that ended incomplete (a reply or digest would have been short)"
            ),
            db_reader_resident_bytes: gauge!(
                registry,
                "marekvs_db_reader_resident_bytes",
                "Resident bytes (block index + bloom) across open ondaDB SSTable readers"
            ),
            db_reader_budget_bytes: gauge!(
                registry,
                "marekvs_db_reader_budget_bytes",
                "Byte budget for open ondaDB SSTable readers (0 = byte bound disabled)"
            ),
            db_open_readers: gauge!(
                registry,
                "marekvs_db_open_readers",
                "ondaDB SSTable readers currently open"
            ),
            db_l0_files: gauge!(
                registry,
                "marekvs_db_l0_files",
                "L0 SSTable count in the data column family (compaction backlog)"
            ),
            db_compaction_debt_bytes: gauge!(
                registry,
                "marekvs_db_compaction_debt_bytes",
                "Bytes by which the data column family exceeds its level capacities"
            ),
            db_compaction_debt_high_bytes: gauge!(
                registry,
                "marekvs_db_compaction_debt_high_bytes",
                "Compaction debt at which client write commands are refused"
            ),
            db_compaction_write_stopped: gauge!(
                registry,
                "marekvs_db_compaction_write_stopped",
                "1 while client write commands are refused (compaction backlog above high-water)"
            ),
            cold_purge_empty_skips_total: counter!(registry, "marekvs_cold_purge_empty_skips_total", "Complete empty cold-partition probes skipped without issuing range deletes"),
            cold_purge_stale_proofs_total: counter!(registry, "marekvs_cold_purge_stale_proofs_total", "Cold cleanup attempts rejected due to stale generation or ownership proof"),
            db_range_memtable_spans: gauge!(registry, "marekvs_db_range_memtable_spans", "Live range-delete spans retained by memtables"),
            db_range_memtable_bytes: gauge!(registry, "marekvs_db_range_memtable_bytes", "Bytes retained by live memtable range-delete spans"),
            db_range_fragment_cache_bytes: gauge!(registry, "marekvs_db_range_fragment_cache_bytes", "Live current range-fragment snapshot bytes"),
            db_range_fragment_retained_bytes: gauge!(registry, "marekvs_db_range_fragment_retained_bytes", "All live retained range-fragment snapshots including superseded generations"),
            db_range_fragment_cache_builds: gauge!(registry, "marekvs_db_range_fragment_cache_builds", "Range-fragment snapshot builds across currently live memtable sets"),
            db_range_fragment_cache_hits: gauge!(registry, "marekvs_db_range_fragment_cache_hits", "Range-fragment snapshot hits across currently live memtable sets"),
            db_range_deletes: gauge!(
                registry,
                "marekvs_db_range_deletes",
                "Range-delete records committed to the data column family"
            ),
            db_range_fragments: gauge!(
                registry,
                "marekvs_db_range_fragments",
                "Range-tombstone fragments across the data column family's tables"
            ),
            db_excised_tables: gauge!(
                registry,
                "marekvs_db_excised_tables",
                "Tables retired by delete-only excise since the family was opened"
            ),
            db_excised_bytes: gauge!(
                registry,
                "marekvs_db_excised_bytes",
                "Bytes held by tables retired by delete-only excise"
            ),
            db_periodic_compactions: gauge!(
                registry,
                "marekvs_db_periodic_compactions",
                "Compactions picked by the age trigger rather than a capacity trigger"
            ),
            db_tombstones: gauge!(
                registry,
                "marekvs_db_tombstones",
                "Engine point tombstones resident in data-family tables"
            ),
            db_entries: gauge!(
                registry,
                "marekvs_db_entries",
                "Entries in data-family tables, shadowed versions included"
            ),
            db_compactions: gauge!(
                registry,
                "marekvs_db_compactions",
                "Compaction jobs completed in the data family since open"
            ),
            db_tombstone_density_compactions: gauge!(
                registry,
                "marekvs_db_tombstone_density_compactions",
                "Compactions picked by the tombstone-density trigger since open"
            ),
            db_bloom_skips_total: gauge!(
                registry,
                "marekvs_db_bloom_skips_total",
                "SSTable probes skipped by a bloom-filter negative"
            ),
            db_sst_probes_total: gauge!(
                registry,
                "marekvs_db_sst_probes_total",
                "SSTable probes issued"
            ),
            db_wal_syncs_total: gauge!(
                registry,
                "marekvs_db_wal_syncs_total",
                "Successful physical WAL sync_data() calls"
            ),
            db_deletions_paused: gauge!(
                registry,
                "marekvs_db_deletions_paused",
                "Obsolete-file deletion pauses held (backups, checkpoints); nesting depth"
            ),
            db_deletions_queued: gauge!(
                registry,
                "marekvs_db_deletions_queued",
                "Obsolete table files queued behind a deletion pause"
            ),
            ring_ops: gauge!(
                registry,
                "marekvs_ring_ops",
                "Replication ring occupancy (ops)"
            ),
            ring_bytes: gauge!(
                registry,
                "marekvs_ring_bytes",
                "Replication ring occupancy (bytes)"
            ),

            bootstrap_bytes_sent_total: counter!(
                registry,
                "marekvs_bootstrap_bytes_sent_total",
                "Payload bytes streamed to joining peers (rate-paced)"
            ),
            rejoin_active: gauge!(
                registry,
                "marekvs_rejoin_active",
                "1 while the gc_grace pull-only rejoin is syncing home partitions"
            ),
            rejoin_dropped_records_total: counter!(
                registry,
                "marekvs_rejoin_dropped_records_total",
                "Stale extra records shed during a gc_grace rejoin instead of being served"
            ),
            interest_entries: gauge!(
                registry,
                "marekvs_interest_entries",
                "Live (partition, key, subscriber) interest leases held for peers"
            ),
            interest_rejected_total: counter!(
                registry,
                "marekvs_interest_rejected_total",
                "Interest registrations rejected at MAREKVS_INTEREST_MAX_ENTRIES"
            ),
            join_gate_pending_pids: gauge!(
                registry,
                "marekvs_join_gate_pending_pids",
                "Partitions still holding the join gate (bootstrap or rejoin pending)"
            ),
            bootstraps_completed_total: counter!(
                registry,
                "marekvs_bootstraps_completed_total",
                "Partition bootstrap streams completed (BootstrapDone received)"
            ),
            join_gate_timeouts_total: counter!(
                registry,
                "marekvs_join_gate_timeouts_total",
                "Times the join gate was overridden by MAREKVS_JOIN_TIMEOUT_SECS"
            ),
            seed_active: gauge!(
                registry,
                "marekvs_seed_active",
                "1 while seed mode holds the join gate (verifying a checkpoint)"
            ),
            seed_checkpoint_age_seconds: gauge!(
                registry,
                "marekvs_seed_checkpoint_age_seconds",
                "Age of the seed checkpoint's cut when it was opened (0 = none or unknown)"
            ),
            seed_restored_bytes: gauge!(
                registry,
                "marekvs_seed_restored_bytes",
                "Bytes of the seed checkpoint downloaded or adopted"
            ),
            seed_pending_pids: gauge!(
                registry,
                "marekvs_seed_pending_pids",
                "Partitions awaiting seed sync (also in marekvs_join_gate_pending_pids)"
            ),
            seed_sync_ranges_total: {
                let v = IntCounterVec::new(
                    Opts::new(
                        "marekvs_seed_sync_ranges_total",
                        "Seed sync ranges compared, by result (match, mismatch)",
                    ),
                    &["result"],
                )
                .unwrap();
                registry.register(Box::new(v.clone())).unwrap();
                v
            },
            seed_sync_pulled_records_total: counter!(
                registry,
                "marekvs_seed_sync_pulled_records_total",
                "Records received for mismatched seed ranges"
            ),
            seed_sync_pulled_bytes_total: counter!(
                registry,
                "marekvs_seed_sync_pulled_bytes_total",
                "Payload bytes received for mismatched seed ranges"
            ),
            seed_shed_records_total: counter!(
                registry,
                "marekvs_seed_shed_records_total",
                "Checkpoint records dropped because the co-owner does not hold them"
            ),
            seed_demoted_pids_total: {
                let v = IntCounterVec::new(
                    Opts::new(
                        "marekvs_seed_demoted_pids_total",
                        "Seed partitions dropped and streamed instead, by reason",
                    ),
                    &["reason"],
                )
                .unwrap();
                registry.register(Box::new(v.clone())).unwrap();
                v
            },
            seed_purged_unowned_pids_total: counter!(
                registry,
                "marekvs_seed_purged_unowned_pids_total",
                "Checkpoint partitions this node will not own, range-deleted when seed mode ended"
            ),
            seed_sync_scanned_bytes_total: counter!(
                registry,
                "marekvs_seed_sync_scanned_bytes_total",
                "Donor: bytes read to serve seed sync (digests and ranges)"
            ),
            seed_restore_failures_total: counter!(
                registry,
                "marekvs_seed_restore_failures_total",
                "Seed download attempts that failed (each retried, then the node starts empty)"
            ),
            cluster_members: gauge!(
                registry,
                "marekvs_cluster_members",
                "Members in the gossip view"
            ),
            cluster_underreplicated_partitions: gauge!(
                registry,
                "marekvs_cluster_underreplicated_partitions",
                "Partitions with fewer than N home replicas"
            ),
            cluster_effective_rf_min: gauge!(
                registry,
                "marekvs_cluster_effective_rf_min",
                "Minimum effective replication factor across partitions"
            ),
            cluster_owned_partitions: gauge!(
                registry,
                "marekvs_cluster_owned_partitions",
                "Partitions this node homes"
            ),

            disk_total_bytes: gauge!(
                registry,
                "marekvs_disk_total_bytes",
                "Size of the filesystem holding the data directory"
            ),
            disk_avail_bytes: gauge!(
                registry,
                "marekvs_disk_avail_bytes",
                "Available bytes on the filesystem holding the data directory"
            ),
            db_total_bytes: gauge!(
                registry,
                "marekvs_db_total_bytes",
                "On-disk SSTable bytes reported by the storage engine"
            ),
            disk_write_stopped: gauge!(
                registry,
                "marekvs_disk_write_stopped",
                "1 while client write commands are refused (disk above high-water)"
            ),

            reclaim_state: gauge!(
                registry,
                "marekvs_reclaim_state",
                "Reclaim worker state: 0 idle, 1 flushing, 2 excising, 3 compacting"
            ),
            reclaim_dirty_tables: gauge!(
                registry,
                "marekvs_reclaim_dirty_tables",
                "data-family tables carrying range-tombstone fragments at the last plan"
            ),
            reclaim_pending_partitions: gauge!(
                registry,
                "marekvs_reclaim_pending_partitions",
                "Purged partitions not yet covered by a cycle that left no dirty table"
            ),
            reclaim_cycles_total: counter!(
                registry,
                "marekvs_reclaim_cycles_total",
                "Reclaim cycles and operator sweeps completed"
            ),
            reclaim_flushes_total: counter!(
                registry,
                "marekvs_reclaim_flushes_total",
                "Memtable flushes forced by the reclaim worker"
            ),
            reclaim_excised_tables_total: counter!(
                registry,
                "marekvs_reclaim_excised_tables_total",
                "Tables unlinked by excise passes the reclaim worker ran"
            ),
            reclaim_chunks_total: counter!(
                registry,
                "marekvs_reclaim_chunks_total",
                "compact_range calls completed by the reclaim worker"
            ),
            reclaim_chunk_seconds_total: {
                let c = Counter::new(
                    "marekvs_reclaim_chunk_seconds_total",
                    "Wall time inside compact_range (the data family's range-lock hold time)",
                )
                .unwrap();
                registry.register(Box::new(c.clone())).unwrap();
                c
            },
            reclaim_freed_bytes_total: counter!(
                registry,
                "marekvs_reclaim_freed_bytes_total",
                "Decrease in data-family bytes across reclaim cycles (approximate under writes)"
            ),
            reclaim_deferred_space_total: counter!(
                registry,
                "marekvs_reclaim_deferred_space_total",
                "Chunks not started because the free-space preflight failed"
            ),
            reclaim_deferred_debt_seconds_total: {
                let c = Counter::new(
                    "marekvs_reclaim_deferred_debt_seconds_total",
                    "Time the reclaim worker waited on the compaction-debt gate",
                )
                .unwrap();
                registry.register(Box::new(c.clone())).unwrap();
                c
            },
            reclaim_deferred_backup_total: counter!(
                registry,
                "marekvs_reclaim_deferred_backup_total",
                "Cycles whose compaction was skipped because a backup held the deletion pause"
            ),
            reclaim_failures_total: counter!(
                registry,
                "marekvs_reclaim_failures_total",
                "Flush, excise or compaction calls by the reclaim worker that returned an error"
            ),

            read_views_live: {
                let v = IntGaugeVec::new(
                    Opts::new(
                        "marekvs_read_views_live",
                        "Read views (pinned ondaDB snapshots) alive, by purpose",
                    ),
                    &["purpose"],
                )
                .unwrap();
                registry.register(Box::new(v.clone())).unwrap();
                v
            },
            read_view_oldest_age_seconds: {
                let g = prometheus::Gauge::new(
                    "marekvs_read_view_oldest_age_seconds",
                    "Age of the oldest live read view (0 when none); alert when it \
                     stays above the hold ceiling",
                )
                .unwrap();
                registry.register(Box::new(g.clone())).unwrap();
                g
            },
            read_view_pinned_seq_lag: gauge!(
                registry,
                "marekvs_read_view_pinned_seq_lag",
                "Commits since the oldest live read view's sequence: how far back \
                 compaction must keep versions for it (0 when none)"
            ),

            uptime_seconds: gauge!(registry, "marekvs_uptime_seconds", "Process uptime"),
            info,
            registry,
        }
    }

    /// Render the registry in Prometheus text exposition format.
    pub fn render(&self, started_at_ms: u64, clients: i64) -> String {
        self.uptime_seconds
            .set(((crate::store::now_ms() - started_at_ms) / 1000) as i64);
        self.connected_clients.set(clients.max(0));
        let mut buf = Vec::new();
        let encoder = TextEncoder::new();
        if let Err(e) = encoder.encode(&self.registry.gather(), &mut buf) {
            tracing::error!(?e, "metrics encode failed");
        }
        String::from_utf8(buf).unwrap_or_default()
    }

    /// Per-command instrumentation used by `Engine::dispatch`.
    pub fn observe_command(&self, cmd: &str, seconds: f64, errored: bool) {
        let cmd_lower = cmd.to_ascii_lowercase();
        self.commands_total.with_label_values(&[&cmd_lower]).inc();
        if errored {
            self.command_errors_total
                .with_label_values(&[&cmd_lower])
                .inc();
        }
        self.command_duration_seconds
            .with_label_values(&[&cmd_lower])
            .observe(seconds);
    }
}

/// A `Histogram` alias kept public for future direct use.
pub type LatencyHistogram = Histogram;

/// Dedicated DIFF admission, compute and cache measurements.
#[derive(Clone)]
pub struct DiffMetrics {
    pub operations: IntCounterVec,
    pub duration: HistogramVec,
    pub records: IntCounterVec,
    pub inflight_bytes: IntGauge,
    pub inflight_requests: IntGauge,
    pub cache_bytes: IntGauge,
    pub cache_hits: IntCounter,
    pub queue_seconds: Histogram,
    pub rejections: IntCounterVec,
}
impl DiffMetrics {
    pub fn new(registry: &Registry) -> Self {
        let m = Self {
            operations: IntCounterVec::new(
                Opts::new(
                    "marekvs_diff_operations_total",
                    "DIFF operations by verb and result",
                ),
                &["op", "result"],
            )
            .unwrap(),
            duration: HistogramVec::new(
                HistogramOpts::new("marekvs_diff_stage_seconds", "DIFF stage duration"),
                &["stage"],
            )
            .unwrap(),
            records: IntCounterVec::new(
                Opts::new("marekvs_diff_records_total", "DIFF scanned records"),
                &["kind"],
            )
            .unwrap(),
            inflight_bytes: IntGauge::new(
                "marekvs_diff_inflight_bytes",
                "Bytes reserved by DIFF admission",
            )
            .unwrap(),
            inflight_requests: IntGauge::new(
                "marekvs_diff_inflight_requests",
                "Live DIFF admissions",
            )
            .unwrap(),
            cache_bytes: IntGauge::new(
                "marekvs_diff_cache_bytes",
                "Conservative semantic cache bytes",
            )
            .unwrap(),
            cache_hits: IntCounter::new(
                "marekvs_diff_cache_hits_total",
                "Semantic tree cache hits",
            )
            .unwrap(),
            queue_seconds: Histogram::with_opts(HistogramOpts::new(
                "marekvs_diff_queue_seconds",
                "DIFF worker queue wait",
            ))
            .unwrap(),
            rejections: IntCounterVec::new(
                Opts::new("marekvs_diff_rejections_total", "DIFF rejections"),
                &["reason"],
            )
            .unwrap(),
        };
        registry.register(Box::new(m.operations.clone())).unwrap();
        registry.register(Box::new(m.duration.clone())).unwrap();
        registry.register(Box::new(m.records.clone())).unwrap();
        registry
            .register(Box::new(m.inflight_bytes.clone()))
            .unwrap();
        registry
            .register(Box::new(m.inflight_requests.clone()))
            .unwrap();
        registry.register(Box::new(m.cache_bytes.clone())).unwrap();
        registry.register(Box::new(m.cache_hits.clone())).unwrap();
        registry
            .register(Box::new(m.queue_seconds.clone()))
            .unwrap();
        registry.register(Box::new(m.rejections.clone())).unwrap();
        m
    }
}
