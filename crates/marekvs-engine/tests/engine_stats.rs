//! The engine series `publish_engine_stats` adds for ondaDB 0.23 (plan 09):
//! block and vlog cache, point reads, table syncs, compaction failures, and
//! the format-upgrade gauges on a directory that never converted.

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use marekvs_engine::metrics::Metrics;
use marekvs_engine::store::engine_stats::publish_engine_stats;
use marekvs_engine::store::{Store, StoreConfig};

const CACHE: u64 = 1 << 20;

fn open(dir: &Path) -> Arc<Store> {
    // One test in this binary, so setting the process environment is safe.
    std::env::set_var("MAREKVS_BLOCK_CACHE_BYTES", CACHE.to_string());
    let s = Store::open(&StoreConfig {
        data_dir: dir.to_string_lossy().into_owned(),
        node_id: 1,
        shard_threads: 2,
        sync_mode: ondadb::SyncMode::Interval,
    })
    .unwrap();
    std::env::remove_var("MAREKVS_BLOCK_CACHE_BYTES");
    s
}

fn key(i: u32) -> Vec<u8> {
    format!("engine-stats:{i:08}").into_bytes()
}

fn sample(text: &str, name: &str) -> Option<f64> {
    text.lines()
        .find(|l| l.starts_with(name) && l[name.len()..].starts_with(' '))
        .map(|l| l.rsplit(' ').next().unwrap().parse().unwrap())
}

#[test]
fn cache_read_sync_and_upgrade_series_are_published() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(dir.path());
    assert_eq!(store.block_cache_capacity, CACHE);
    assert!(
        store.format_upgrade.is_none(),
        "a fresh directory never converted"
    );

    // ~4 MiB of klog-resident values (under the 512 B vlog threshold) in
    // four flushed tables: four times the cache.
    let value = vec![b'v'; 400];
    for t in 0..4u32 {
        for i in 0..2500u32 {
            store
                .db
                .put(&store.data, &key(t * 2500 + i), &value, Duration::ZERO)
                .unwrap();
        }
        store.db.flush_memtable(&store.data).unwrap();
    }
    // Two passes over every key: the first misses, the second misses again
    // where the cache could not keep the blocks, and hits on what it kept.
    for _ in 0..2 {
        for i in 0..10_000u32 {
            assert_eq!(store.db.get(&store.data, &key(i)).unwrap(), value);
        }
    }
    // Re-read a small hot set so hits are certain.
    for _ in 0..3 {
        for i in 0..50u32 {
            store.db.get(&store.data, &key(i)).unwrap();
        }
    }

    let m = Metrics::new(1);
    m.observe_format_upgrade(store.format_upgrade.as_ref());
    publish_engine_stats(&store, &m);

    assert!(m.db_block_cache_misses_total.get() > 0);
    assert!(m.db_block_cache_hits_total.get() > 0);
    assert!(m.db_block_cache_evictions_total.get() > 0);
    let bytes = m.db_block_cache_bytes.get();
    assert!(bytes > 0 && bytes as u64 <= CACHE, "cache bytes {bytes}");
    assert_eq!(m.db_block_cache_capacity_bytes.get() as u64, CACHE);
    // The vlog value cache is off by default.
    assert_eq!(m.db_vlog_cache_hits_total.get(), 0);
    assert_eq!(m.db_vlog_cache_bytes.get(), 0);
    assert!(m.db_point_reads_total.get() >= 20_000);
    assert!(
        m.db_table_syncs_total.get() >= 4,
        "one sync per flushed table"
    );
    assert_eq!(m.db_compaction_failures_total.get(), 0);
    assert_eq!(m.db_tombstone_density_compactions.get(), 0);

    // Mirrored, not reset: a second pass adds only what happened since.
    let misses = m.db_block_cache_misses_total.get();
    publish_engine_stats(&store, &m);
    assert_eq!(m.db_block_cache_misses_total.get(), misses);
    store.db.get(&store.data, &key(9_999)).unwrap();
    publish_engine_stats(&store, &m);
    assert!(m.db_point_reads_total.get() >= 20_001);

    // Never converted: numeric gauges at 0, no `_info` sample.
    let text = m.render(marekvs_engine::store::now_ms(), 0);
    assert!(!text.contains("marekvs_db_format_upgrade_info{"));
    for name in [
        "marekvs_db_format_upgrade_duration_seconds",
        "marekvs_db_format_upgrade_source_bytes",
        "marekvs_db_format_upgrade_backup_bytes",
    ] {
        assert_eq!(sample(&text, name), Some(0.0), "{name}");
    }
    assert_eq!(
        sample(&text, "marekvs_db_block_cache_capacity_bytes"),
        Some(CACHE as f64)
    );
    assert!(text.contains("# TYPE marekvs_db_block_cache_hits_total counter"));
}
