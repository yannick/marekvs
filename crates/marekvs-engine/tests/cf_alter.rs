//! Reconciling environment knobs onto an existing data directory (ondaDB
//! 0.23.1 `alter_column_family`), for the knobs other test binaries do not
//! already cover: the periodic-compaction interval and prefix-delta keys, and
//! a change ondaDB refuses; the `MAREKVS_CF_RECONCILE=report` escape hatch;
//! and create-only settings that differ only by ondaDB default.
//!
//! Every knob is a process-global variable, so [`open_with`] holds one lock
//! while it sets them, opens, and clears them again.

use std::sync::{Arc, Mutex};

use marekvs_engine::store::{Store, StoreConfig};
use ondadb::SyncMode;

const PERIODIC: &str = "MAREKVS_PERIODIC_COMPACTION_SECS";
const PREFIX: &str = "MAREKVS_PREFIX_DELTA_KEYS";
const VLOG: &str = "MAREKVS_VLOG_VALUE_CACHE_BYTES";
const MODE: &str = "MAREKVS_CF_RECONCILE";

static ENV: Mutex<()> = Mutex::new(());

fn open_with(dir: &tempfile::TempDir, vars: &[(&str, &str)]) -> Arc<Store> {
    let _g = ENV.lock().unwrap_or_else(|e| e.into_inner());
    for v in [PERIODIC, PREFIX, VLOG, MODE] {
        std::env::remove_var(v);
    }
    for (k, v) in vars {
        std::env::set_var(k, v);
    }
    let s = Store::open(&StoreConfig {
        data_dir: dir.path().to_string_lossy().into_owned(),
        node_id: 1,
        shard_threads: 2,
        sync_mode: SyncMode::Interval,
    })
    .unwrap();
    for (k, _) in vars {
        std::env::remove_var(k);
    }
    s
}

fn altered(store: &Store) -> Vec<(&'static str, &'static str, String)> {
    store
        .cf_config
        .iter()
        .filter_map(|r| Some((r.family, r.field, r.altered_from.clone()?)))
        .collect()
}

#[tokio::test]
async fn existing_directory_follows_periodic_and_prefix_delta_knobs() {
    let dir = tempfile::tempdir().unwrap();
    drop(open_with(&dir, &[]));

    // Periodic interval: both families follow the variable.
    let store = open_with(&dir, &[(PERIODIC, "3600")]);
    for cf in ["data", "meta"] {
        let cfg = store.db.column_family_config(cf).unwrap();
        assert_eq!(cfg.periodic_compaction_interval.as_secs(), 3600, "{cf}");
    }
    assert_eq!(
        altered(&store),
        [
            ("data", "periodic_compaction_secs", "86400".to_string()),
            ("meta", "periodic_compaction_secs", "86400".to_string())
        ]
    );
    assert!(store.cf_config.iter().all(|r| !r.mismatch()));
    drop(store);

    // Prefix-delta keys switched on for an existing directory: the open
    // claims the capability first, so ondaDB accepts the alter.
    let store = open_with(&dir, &[(PERIODIC, "3600"), (PREFIX, "1")]);
    assert!(
        store
            .db
            .column_family_config("data")
            .unwrap()
            .enable_prefix_delta_keys
    );
    assert_eq!(
        altered(&store),
        [
            ("data", "prefix_delta_keys", "0".to_string()),
            ("meta", "prefix_delta_keys", "0".to_string())
        ]
    );
    assert!(
        store.cf_config.iter().all(|r| !r.mismatch()),
        "{:?}",
        store.cf_config
    );
    drop(store);

    // And off again, with the interval back to its default: both persist.
    drop(open_with(&dir, &[]));
    let store = open_with(&dir, &[]);
    let cfg = store.db.column_family_config("data").unwrap();
    assert!(!cfg.enable_prefix_delta_keys);
    assert_eq!(cfg.periodic_compaction_interval.as_secs(), 86_400);
    assert!(altered(&store).is_empty(), "{:?}", store.cf_config);
    drop(store);

    // A value ondaDB refuses (a vlog cache limit below the 512 B separation
    // threshold) does not hold back the other changes: they are applied one
    // by one, and the refused one is reported as a mismatch.
    let store = open_with(&dir, &[(PERIODIC, "7200"), (VLOG, "100")]);
    let cfg = store.db.column_family_config("data").unwrap();
    assert_eq!(cfg.periodic_compaction_interval.as_secs(), 7200);
    assert_eq!(cfg.max_cached_vlog_value_bytes, 0);
    let drift: Vec<_> = store
        .cf_config
        .iter()
        .filter(|r| r.mismatch())
        .map(|r| {
            (
                r.family,
                r.field,
                r.requested.as_str(),
                r.effective.as_str(),
            )
        })
        .collect();
    assert_eq!(
        drift,
        [
            ("data", "vlog_value_cache_bytes", "100", "0"),
            ("meta", "vlog_value_cache_bytes", "100", "0")
        ]
    );
}

fn periodic_secs(store: &Store, cf: &str) -> u64 {
    store
        .db
        .column_family_config(cf)
        .unwrap()
        .periodic_compaction_interval
        .as_secs()
}

/// A directory created by marekvs 0.3.0/0.3.1 persisted periodic compaction
/// off (0). With the default `apply` mode the next open switches it on (and
/// so starts rewriting old tables); `report` mode keeps 0.4.0's behaviour:
/// nothing is altered, and the difference is reported.
#[tokio::test]
async fn report_mode_keeps_a_persisted_zero_periodic_interval() {
    let dir = tempfile::tempdir().unwrap();
    drop(open_with(&dir, &[(PERIODIC, "0")]));

    let store = open_with(&dir, &[(MODE, "report")]);
    for cf in ["data", "meta"] {
        assert_eq!(periodic_secs(&store, cf), 0, "{cf}");
    }
    let drift: Vec<_> = store
        .cf_config
        .iter()
        .filter(|r| r.mismatch())
        .map(|r| {
            (
                r.family,
                r.field,
                r.requested.as_str(),
                r.effective.as_str(),
            )
        })
        .collect();
    assert_eq!(
        drift,
        [
            ("data", "periodic_compaction_secs", "86400", "0"),
            ("meta", "periodic_compaction_secs", "86400", "0")
        ]
    );
    assert!(altered(&store).is_empty());
    drop(store);

    let store = open_with(&dir, &[]);
    for cf in ["data", "meta"] {
        assert_eq!(periodic_secs(&store, cf), 86_400, "{cf}");
    }
    assert_eq!(
        altered(&store),
        [
            ("data", "periodic_compaction_secs", "0".to_string()),
            ("meta", "periodic_compaction_secs", "0".to_string())
        ]
    );
    assert!(store.cf_config.iter().all(|r| !r.mismatch()));
}

#[tokio::test]
async fn an_unknown_reconcile_mode_refuses_to_start() {
    let dir = tempfile::tempdir().unwrap();
    let _g = ENV.lock().unwrap_or_else(|e| e.into_inner());
    std::env::set_var(MODE, "aply");
    let r = Store::open(&StoreConfig {
        data_dir: dir.path().to_string_lossy().into_owned(),
        node_id: 1,
        shard_threads: 2,
        sync_mode: SyncMode::Interval,
    });
    std::env::remove_var(MODE);
    let err = format!("{:#}", r.err().expect("a typo must refuse to start"));
    assert!(err.contains(MODE), "{err}");
}

/// The persisted config blobs of both families.
fn configs(store: &Store) -> Vec<Vec<u8>> {
    ["data", "meta"]
        .iter()
        .map(|cf| store.db.column_family_config(cf).unwrap().encode())
        .collect()
}

/// A directory created under other ondaDB defaults (here: a different data
/// block size and L1 base, settings marekvs never sets) is not a mismatch:
/// no knob asked for the new default, so nothing is warned about, the
/// mismatch gauge stays 0, and the open issues no alter. The
/// difference is counted, and logged with the persisted values.
#[tokio::test]
async fn create_only_default_drift_is_not_a_mismatch() {
    let dir = tempfile::tempdir().unwrap();
    {
        // Built the way an older marekvs on older ondaDB defaults would have.
        let db_dir = dir.path().join("db");
        std::fs::create_dir_all(&db_dir).unwrap();
        let db = ondadb::DB::open(ondadb::Options::new(db_dir.to_string_lossy())).unwrap();
        let base = ondadb::ColumnFamilyConfig {
            sync_mode: SyncMode::Interval,
            compression: ondadb::Compression::Lz4,
            compression_per_level: Vec::new(),
            periodic_compaction_interval: std::time::Duration::from_secs(86_400),
            ..ondadb::ColumnFamilyConfig::default()
        };
        let old_defaults = ondadb::ColumnFamilyConfig {
            data_block_size: base.data_block_size * 2,
            l1_base_bytes: base.l1_base_bytes / 2,
            ..base.clone()
        };
        let data = ondadb::ColumnFamilyConfig {
            tombstone_density_trigger: 0.0,
            tombstone_density_min_entries: 0,
            ..old_defaults.clone()
        };
        db.create_column_family("data", data).unwrap();
        db.create_column_family("meta", old_defaults).unwrap();
        db.close().unwrap();
    }
    // The first marekvs open claims format capabilities (a catalog edit of
    // its own); the reopen after it is the one that must write nothing.
    let store = open_with(&dir, &[]);
    assert!(
        store.cf_config.iter().all(|r| !r.mismatch()),
        "{:?}",
        store.cf_config
    );
    assert!(altered(&store).is_empty(), "{:?}", store.cf_config);
    let before = configs(&store);
    drop(store);
    let store = open_with(&dir, &[]);
    assert!(
        store.cf_config.iter().all(|r| !r.mismatch()),
        "{:?}",
        store.cf_config
    );
    assert!(altered(&store).is_empty());

    let mut drift: Vec<_> = store
        .cf_create_only_drift
        .iter()
        .map(|d| (d.family, d.field))
        .collect();
    drift.sort_unstable();
    assert_eq!(
        drift,
        [
            ("data", "data_block_size"),
            ("data", "l1_base_bytes"),
            ("meta", "data_block_size"),
            ("meta", "l1_base_bytes")
        ]
    );
    let d = &store.cf_create_only_drift[0];
    assert_ne!(d.persisted, d.default);
    assert!(
        d.persisted.parse::<u64>().is_ok(),
        "real value, not a placeholder: {d:?}"
    );

    let m = marekvs_engine::metrics::Metrics::new(1);
    marekvs_engine::store::engine_stats::publish_engine_stats(&store, &m);
    assert_eq!(
        m.db_cf_config_create_only_drift
            .with_label_values(&["data"])
            .get(),
        2
    );
    for r in &store.cf_config {
        assert_eq!(
            m.db_cf_config_mismatch
                .with_label_values(&[r.family, r.field])
                .get(),
            0
        );
    }
    // No alter was issued (nothing in `altered`), and the persisted configs
    // are unchanged. (This directory predates the manifest edit log, so its
    // MANIFEST snapshot is rewritten on close regardless and cannot be
    // compared byte for byte; compression_layout.rs does that check on a
    // marekvs-created directory.)
    assert_eq!(configs(&store), before);
}
