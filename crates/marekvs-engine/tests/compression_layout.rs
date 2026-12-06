//! `MAREKVS_COMPRESSION`: the `data` family's codec layout (plan 07, stage 1).
//!
//! Each preset is applied to a fresh data directory and persisted; `meta`
//! stays uniform LZ4; values on both the klog path (< 512 B) and the vlog
//! path (>= 512 B) read back after a flush; and an existing directory keeps
//! the layout it was created with, with the drift reported.
//!
//! Every store in this binary is opened through [`open_with`], which holds one
//! lock while it sets the variable, opens and clears it again, so the
//! process-global environment never leaks between tests.

use std::sync::{Arc, Mutex};

use marekvs_engine::cmd::server;
use marekvs_engine::reply::Reply;
use marekvs_engine::store::compression::{CompressionLayout, ENV};
use marekvs_engine::store::{Store, StoreConfig};
use marekvs_engine::Engine;
use ondadb::{Compression, SyncMode};

static ENV_LOCK: Mutex<()> = Mutex::new(());

fn open_with(dir: &tempfile::TempDir, value: Option<&str>) -> anyhow::Result<Arc<Store>> {
    let _g = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    match value {
        Some(v) => std::env::set_var(ENV, v),
        None => std::env::remove_var(ENV),
    }
    let r = Store::open(&StoreConfig {
        data_dir: dir.path().to_string_lossy().into_owned(),
        node_id: 1,
        shard_threads: 2,
        sync_mode: SyncMode::Interval,
    });
    std::env::remove_var(ENV);
    r
}

fn args(parts: &[&[u8]]) -> Vec<Vec<u8>> {
    parts.iter().map(|p| p.to_vec()).collect()
}

async fn cmd(engine: &Arc<Engine>, parts: &[&[u8]]) -> Vec<u8> {
    engine.dispatch_data(false, args(parts)).await
}

/// Compressible, JSON-shaped, deterministic. `len` bytes.
fn value(i: usize, len: usize) -> Vec<u8> {
    let mut v = Vec::with_capacity(len);
    let mut n = 0usize;
    while v.len() < len {
        v.extend_from_slice(
            format!(
                "{{\"id\":{i},\"seq\":{n},\"name\":\"user-{}\",\"active\":{}}},",
                i % 97,
                n.is_multiple_of(2)
            )
            .as_bytes(),
        );
        n += 1;
    }
    v.truncate(len);
    v
}

const KEYS: usize = 2_000;

/// Size of value `i`: a third go to the vlog.
fn len_of(i: usize) -> usize {
    if i.is_multiple_of(3) {
        1_500
    } else {
        200
    }
}

/// Write the corpus, flush it to an L0 table, read every key back, and
/// return the bytes in L0.
async fn load_flush_verify(store: &Arc<Store>) -> u64 {
    let engine = Engine::new(store.clone());
    for i in 0..KEYS {
        let key = format!("k:{i:06}");
        let reply = cmd(&engine, &[b"SET", key.as_bytes(), &value(i, len_of(i))]).await;
        assert_eq!(reply, b"+OK\r\n");
    }
    let s = store.clone();
    tokio::task::spawn_blocking(move || s.db.flush_memtable(&s.data).unwrap())
        .await
        .unwrap();
    for i in 0..KEYS {
        let key = format!("k:{i:06}");
        let v = value(i, len_of(i));
        let mut want = format!("${}\r\n", v.len()).into_bytes();
        want.extend_from_slice(&v);
        want.extend_from_slice(b"\r\n");
        assert_eq!(cmd(&engine, &[b"GET", key.as_bytes()]).await, want, "{key}");
    }
    let levels = store.data.stats().levels;
    assert!(levels[0].0 >= 1, "flush produced no L0 table: {levels:?}");
    levels[0].1
}

#[tokio::test]
async fn each_preset_persists_and_round_trips() {
    let mut l0 = Vec::new();
    for (knob, compression, per_level) in [
        (None, Compression::Lz4, vec![]),
        (
            Some("graduated"),
            Compression::Lz4,
            vec![Compression::None, Compression::Lz4, Compression::Zstd],
        ),
        (
            Some("lz4,lz4,zstd"),
            Compression::Lz4,
            vec![Compression::Lz4, Compression::Lz4, Compression::Zstd],
        ),
        (Some("zstd"), Compression::Zstd, vec![]),
        (Some("none"), Compression::None, vec![]),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let store = open_with(&dir, knob).unwrap();
        let data = store.db.column_family_config("data").unwrap();
        assert_eq!(data.compression, compression, "{knob:?}");
        assert_eq!(data.compression_per_level, per_level, "{knob:?}");
        let meta = store.db.column_family_config("meta").unwrap();
        assert_eq!(meta.compression, Compression::Lz4, "{knob:?}: meta");
        assert!(meta.compression_per_level.is_empty(), "{knob:?}: meta");
        assert!(
            store.cf_config.iter().all(|r| !r.mismatch()),
            "{knob:?}: a fresh store reports no drift: {:?}",
            store.cf_config
        );
        let bytes = load_flush_verify(&store).await;
        println!("{knob:?}: L0 {bytes} bytes");
        l0.push(bytes);
        drop(store);

        // The persisted layout survives a reopen with the same setting.
        let store = open_with(&dir, knob).unwrap();
        assert_eq!(
            store
                .db
                .column_family_config("data")
                .unwrap()
                .compression_per_level,
            per_level
        );
        drop(store);
    }
    // The layout really reaches the writer: a flush writes L0 with entry 0.
    let [lz4, graduated, lz4_lz4_zstd, zstd, none] = l0[..] else {
        unreachable!()
    };
    // Not byte-equal: each value's envelope carries its own HLC timestamp.
    let close = |a: u64, b: u64| a.abs_diff(b) * 50 < a.max(b);
    assert!(
        close(lz4_lz4_zstd, lz4),
        "lz4,lz4,zstd flushes LZ4 like lz4: {lz4_lz4_zstd} vs {lz4}"
    );
    assert!(
        close(graduated, none),
        "graduated flushes raw like none: {graduated} vs {none}"
    );
    assert!(none > lz4, "none {none} <= lz4 {lz4}");
    assert!(zstd < lz4, "zstd {zstd} >= lz4 {lz4}");
}

#[tokio::test]
async fn unknown_value_fails_the_open() {
    let dir = tempfile::tempdir().unwrap();
    let err = open_with(&dir, Some("lz5"))
        .err()
        .expect("lz5 must be refused");
    let msg = format!("{err:#}");
    assert!(msg.contains(ENV) && msg.contains("graduated"), "{msg}");
}

/// Stage 1: ondaDB cannot change an existing family's codec layout, so the
/// persisted one stays in force and the drift is reported in the report and
/// INFO. Flips once ondaDB's alter API lands and `cf_config::reconcile`
/// applies it.
#[tokio::test]
async fn existing_directory_keeps_its_layout_and_reports_the_drift() {
    let dir = tempfile::tempdir().unwrap();
    drop(open_with(&dir, None).unwrap());

    let store = open_with(&dir, Some("graduated")).unwrap();
    let data = store.db.column_family_config("data").unwrap();
    assert_eq!(
        CompressionLayout::of(&data),
        CompressionLayout::default(),
        "the persisted LZ4 layout must win"
    );
    let drift: Vec<_> = store.cf_config.iter().filter(|r| r.mismatch()).collect();
    assert_eq!(
        drift
            .iter()
            .map(|r| (r.family, r.field))
            .collect::<Vec<_>>(),
        [("data", "compression")],
        "{:?}",
        store.cf_config
    );
    assert_eq!(drift[0].requested, "graduated");
    assert_eq!(drift[0].effective, "lz4");
    assert_eq!(drift[0].env, Some(ENV));

    let engine = Engine::new(store.clone());
    let Reply::Bulk(info) = server::info(&engine, &args(&[b"INFO", b"persistence"])).await else {
        panic!("expected INFO bulk");
    };
    let info = String::from_utf8(info).unwrap();
    assert!(info.contains("cf_data_compression:lz4\r\n"), "{info}");
    assert!(
        info.contains("cf_data_compression_requested:graduated\r\n"),
        "{info}"
    );
    assert!(info.contains("cf_meta_compression:lz4\r\n"), "{info}");
    assert!(info.contains("cf_config_mismatches:1\r\n"), "{info}");

    // And in the metrics: the persisted codec as an info gauge, plus the
    // mismatch flag.
    let m = marekvs_engine::metrics::Metrics::new(1);
    marekvs_engine::store::engine_stats::publish_engine_stats(&store, &m);
    assert_eq!(
        m.db_cf_config_info
            .with_label_values(&["data", "compression", "lz4"])
            .get(),
        1
    );
    assert_eq!(
        m.db_cf_config_mismatch
            .with_label_values(&["data", "compression"])
            .get(),
        1
    );
    assert_eq!(
        m.db_cf_config_mismatch
            .with_label_values(&["meta", "compression"])
            .get(),
        0
    );
    drop(engine);
    drop(store);

    // An equivalent spelling of the persisted layout is not drift.
    let store = open_with(&dir, Some("lz4,lz4")).unwrap();
    assert!(
        store.cf_config.iter().all(|r| !r.mismatch()),
        "{:?}",
        store.cf_config
    );
}
