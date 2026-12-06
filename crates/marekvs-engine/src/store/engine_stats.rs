//! ondaDB statistics → `marekvs_db_*` series.
//!
//! One place that reads the engine's counters and publishes them, called by
//! the replication layer's 2 s stats task. New engine series belong here, not
//! in the stats task.
//!
//! Two conventions coexist. The series exported before ondaDB 0.23 mirror
//! cumulative engine counters into **gauges** (`marekvs_db_bloom_skips_total`,
//! `marekvs_db_periodic_compactions`, ...); they keep that type and name so no
//! existing query breaks. Cumulative series added since are real
//! **counters** named `*_total`, mirrored by delta with
//! [`mirror_counter`]: the engine's counters and the registry both start at
//! zero with the open, so the two stay equal.

use super::Store;
use crate::metrics::{mirror_counter, Metrics};

/// The values the caller still needs after publishing.
#[derive(Debug, Clone, Copy)]
pub struct EngineStatsSample {
    pub total_bytes: u64,
    /// `data` only: `meta` holds the store epoch and budget slots, so its
    /// levels never approach a capacity worth pacing against.
    pub compaction_debt: u64,
}

pub fn publish_engine_stats(store: &Store, m: &Metrics) -> EngineStatsSample {
    let db = store.db.stats();
    m.db_total_bytes.set(db.total_bytes as i64);
    // store:: keeps the authoritative count on a plain atomic (it is
    // incremented from shard threads, which hold no Metrics handle); mirror
    // the delta into the registry.
    mirror_counter(&m.scan_errors_total, super::scan_errors_total());
    mirror_counter(
        &m.storage_read_errors_total,
        super::fault::read_errors_total(),
    );
    mirror_counter(
        &m.storage_write_errors_total,
        super::fault::write_errors_total(),
    );
    mirror_counter(
        &m.storage_writes_fenced_total,
        super::fault::writes_fenced_total(),
    );
    mirror_counter(
        &m.storage_fault_replies_total,
        super::fault::fault_replies_total(),
    );

    // Resident reader memory is the number that grew to dominate while being
    // invisible before ondaDB 0.7, and bloom_skips/sst_probes is how an
    // operator can see that filters are actually filtering.
    let (resident, budget) = store.db.table_cache_bytes();
    m.db_reader_resident_bytes.set(resident as i64);
    m.db_reader_budget_bytes.set(budget as i64);
    let (open_readers, ..) = store.db.table_cache_stats();
    m.db_open_readers.set(open_readers as i64);
    m.db_wal_syncs_total.set(store.db.wal_sync_count() as i64);
    m.db_l0_files.set(store.data.l0_file_count() as i64);

    let cf = store.data.stats();
    m.db_bloom_skips_total.set(cf.bloom_skips as i64);
    m.db_sst_probes_total.set(cf.sst_probes as i64);
    // Cold-purge reclamation: one purge is one range delete, and excise is
    // what turns the masked interval back into free disk.
    m.db_range_deletes.set(cf.range_deletes as i64);
    m.db_range_fragments.set(cf.range_fragments as i64);
    m.db_range_memtable_spans
        .set(db.range_memtable_spans as i64);
    m.db_range_memtable_bytes
        .set(db.range_memtable_bytes as i64);
    m.db_range_fragment_cache_bytes
        .set(db.range_fragment_cache_bytes as i64);
    m.db_range_fragment_retained_bytes
        .set(db.range_fragment_retained_bytes as i64);
    m.db_range_fragment_cache_builds
        .set(db.range_fragment_cache_builds as i64);
    m.db_range_fragment_cache_hits
        .set(db.range_fragment_cache_hits as i64);
    // Backups hold ondaDB's deletion pause for their whole upload.
    m.db_deletions_paused.set(db.deletions_paused as i64);
    m.db_deletions_queued.set(db.deletions_queued as i64);
    m.db_excised_tables.set(cf.excised_tables as i64);
    m.db_excised_bytes.set(cf.excised_bytes as i64);
    m.db_periodic_compactions
        .set(cf.periodic_compactions as i64);
    m.db_tombstones.set(cf.num_tombstones as i64);
    m.db_entries.set(cf.num_entries as i64);
    m.db_compactions.set(cf.compaction_count as i64);
    m.db_tombstone_density_compactions
        .set(cf.tombstone_density_compactions as i64);

    // Block cache: fill against capacity, foreground hit rate, and churn.
    // Eviction pressure has to be read against bytes and misses; ondaDB does
    // not surface an entry count.
    m.db_block_cache_bytes.set(db.block_cache_bytes);
    m.db_block_cache_capacity_bytes
        .set(store.block_cache_capacity as i64);
    mirror_counter(&m.db_block_cache_hits_total, db.block_cache_hits);
    mirror_counter(&m.db_block_cache_misses_total, db.block_cache_misses);
    mirror_counter(&m.db_block_cache_evictions_total, db.block_cache_evictions);
    m.db_vlog_cache_bytes.set(db.vlog_cache_bytes);
    mirror_counter(&m.db_vlog_cache_hits_total, db.vlog_cache_hits);
    mirror_counter(&m.db_vlog_cache_misses_total, db.vlog_cache_misses);
    mirror_counter(&m.db_point_reads_total, cf.point_reads);
    mirror_counter(&m.db_table_syncs_total, store.db.table_sync_count());
    // A failing compaction leaves every trigger counter flat, which looks the
    // same as having nothing to do; the error text goes to the log, once per
    // tick in which the count advanced.
    if mirror_counter(&m.db_compaction_failures_total, cf.compaction_failures) > 0 {
        tracing::warn!(
            failures = cf.compaction_failures,
            error = cf.last_compaction_error.as_deref().unwrap_or("unknown"),
            "data-family compaction failed"
        );
    }

    // Effective (persisted) column-family config. Fixed for the life of the
    // open; republished each tick so it needs no separate init path.
    for r in &store.cf_config {
        match r.effective_numeric {
            Some(v) => m
                .db_cf_config
                .with_label_values(&[r.family, r.field])
                .set(v),
            None => m
                .db_cf_config_info
                .with_label_values(&[r.family, r.field, &r.effective])
                .set(1),
        }
        m.db_cf_config_mismatch
            .with_label_values(&[r.family, r.field])
            .set(i64::from(r.mismatch()));
    }

    for family in ["data", "meta"] {
        let n = store
            .cf_create_only_drift
            .iter()
            .filter(|d| d.family == family)
            .count();
        m.db_cf_config_create_only_drift
            .with_label_values(&[family])
            .set(n as i64);
    }

    store.read_profile.mirror(store, m);
    publish_reclaim(store, m);
    publish_read_views(store, m);

    EngineStatsSample {
        total_bytes: db.total_bytes,
        compaction_debt: cf.compaction_debt,
    }
}

/// Live read views: count by purpose, oldest age, and how many commits the
/// oldest pin holds compaction back by. ondaDB has no snapshot introspection,
/// so these cover only pins made through [`super::read_view`].
fn publish_read_views(store: &Store, m: &Metrics) {
    use super::read_view::ViewPurpose;
    let stats = store.views.stats(std::time::Instant::now());
    for (i, purpose) in ViewPurpose::ALL.iter().enumerate() {
        m.read_views_live
            .with_label_values(&[purpose.label()])
            .set(stats.live[i] as i64);
    }
    m.read_view_oldest_age_seconds
        .set(stats.oldest_age.as_secs_f64());
    m.read_view_pinned_seq_lag.set(
        stats
            .oldest_seq
            .map_or(0, |seq| store.db.visible_seq().saturating_sub(seq)) as i64,
    );
}

/// Mirror the reclaim worker's atomics. Its counters are monotonic since
/// process start, like the registry's, so only the delta is added.
fn publish_reclaim(store: &Store, m: &Metrics) {
    use std::sync::atomic::Ordering::Relaxed;
    let r = store.reclaim.stats();
    m.reclaim_state.set(r.state.load(Relaxed) as i64);
    m.reclaim_dirty_tables
        .set(r.dirty_tables.load(Relaxed) as i64);
    m.reclaim_pending_partitions
        .set(r.pending_partitions.load(Relaxed) as i64);
    mirror_counter(&m.reclaim_cycles_total, r.cycles_total.load(Relaxed));
    mirror_counter(&m.reclaim_flushes_total, r.flushes_total.load(Relaxed));
    mirror_counter(
        &m.reclaim_excised_tables_total,
        r.excised_tables_total.load(Relaxed),
    );
    mirror_counter(&m.reclaim_chunks_total, r.chunks_total.load(Relaxed));
    mirror_counter(
        &m.reclaim_freed_bytes_total,
        r.freed_bytes_total.load(Relaxed),
    );
    mirror_counter(
        &m.reclaim_deferred_space_total,
        r.deferred_space_total.load(Relaxed),
    );
    mirror_counter(
        &m.reclaim_deferred_backup_total,
        r.deferred_backup_total.load(Relaxed),
    );
    mirror_counter(&m.reclaim_failures_total, r.failures_total.load(Relaxed));
    let mirror_secs = |c: &prometheus::Counter, micros: u64| {
        let v = micros as f64 / 1e6;
        let have = c.get();
        if v > have {
            c.inc_by(v - have);
        }
    };
    mirror_secs(
        &m.reclaim_chunk_seconds_total,
        r.chunk_micros_total.load(Relaxed),
    );
    mirror_secs(
        &m.reclaim_deferred_debt_seconds_total,
        r.deferred_debt_micros_total.load(Relaxed),
    );
}
