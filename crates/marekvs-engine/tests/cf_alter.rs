//! Reconciling environment knobs onto an existing data directory (ondaDB
//! 0.23.1 `alter_column_family`), for the knobs other test binaries do not
//! already cover: the periodic-compaction interval and prefix-delta keys, and
//! a change ondaDB refuses.
//!
//! One test, run sequentially: every knob is a process-global variable.

use std::sync::Arc;

use marekvs_engine::store::{Store, StoreConfig};
use ondadb::SyncMode;

const PERIODIC: &str = "MAREKVS_PERIODIC_COMPACTION_SECS";
const PREFIX: &str = "MAREKVS_PREFIX_DELTA_KEYS";
const VLOG: &str = "MAREKVS_VLOG_VALUE_CACHE_BYTES";

fn open_with(dir: &tempfile::TempDir, vars: &[(&str, &str)]) -> Arc<Store> {
    for v in [PERIODIC, PREFIX, VLOG] {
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
