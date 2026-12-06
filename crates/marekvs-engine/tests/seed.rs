//! Plan 02, storage half: a node that starts from a checkpoint. Covers the
//! meta scrub at open (both triggers: a seed-mode download and an
//! operator-placed `seed.adopt`), and seed source selection and download
//! against a `file://` destination holding several nodes' backups.
//!
//! The replication half (verification against a live co-owner) is covered in
//! `marekvs-repl` (`seed` unit tests) and by `tests/seed_cluster.sh`.

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use marekvs_engine::backup::catalog::{ClusterSnapshot, MemberRec};
use marekvs_engine::backup::restore::{
    self, RestoreFrom, RestoreMarker, RestoreMode, RestoreOutcome, RestoreRequest,
};
use marekvs_engine::backup::seed_source::{SeedOptions, SeedSource};
use marekvs_engine::backup::target::Target;
use marekvs_engine::backup::{self as bk, BackupConfig};
use marekvs_engine::seed::{self, SeedState, SEED_STATE_KEY};
use marekvs_engine::store::{Store, StoreConfig};
use marekvs_engine::Engine;

fn open(dir: &Path, node: u16) -> anyhow::Result<Arc<Store>> {
    Store::open(&StoreConfig {
        data_dir: dir.to_string_lossy().into_owned(),
        node_id: node,
        shard_threads: 2,
        ..StoreConfig::default()
    })
}

fn meta_keys(store: &Store) -> BTreeMap<Vec<u8>, Vec<u8>> {
    let txn = store.db.begin();
    let mut it = txn.new_iterator(&store.meta);
    it.seek_to_first();
    let mut out = BTreeMap::new();
    while it.valid() {
        out.insert(it.key().to_vec(), it.value().to_vec());
        it.next();
    }
    out
}

fn data(store: &Store) -> BTreeMap<Vec<u8>, Vec<u8>> {
    let txn = store.db.begin();
    let mut it = txn.new_iterator(&store.data);
    it.seek_to_first();
    let mut out = BTreeMap::new();
    while it.valid() {
        out.insert(it.key().to_vec(), it.value().to_vec());
        it.next();
    }
    out
}

async fn cmd(engine: &Arc<Engine>, parts: &[&str]) -> String {
    let args = parts.iter().map(|p| p.as_bytes().to_vec()).collect();
    String::from_utf8_lossy(&engine.dispatch_data(false, args).await).into_owned()
}

fn close(engine: Arc<Engine>) {
    let store = engine.store.clone();
    drop(engine);
    let deadline = Instant::now() + Duration::from_secs(10);
    while Arc::strong_count(&store) > 1 {
        assert!(Instant::now() < deadline, "store still referenced");
        std::thread::sleep(Duration::from_millis(10));
    }
}

/// Node state every running node accumulates in `meta`.
fn node_state(store: &Store) {
    for (k, v) in [
        (&b"alive:last"[..], &5u64.to_be_bytes()[..]),
        (b"ring:hw", &77u64.to_be_bytes()),
        (b"cur:2", &9u64.to_be_bytes()),
        (b"join:pending", &[0, 1]),
        (b"peers:last", b"10.0.0.2:7946"),
        (b"cold:5", &1u64.to_be_bytes()),
    ] {
        store.db.put(&store.meta, k, v, Duration::ZERO).unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn adopted_seed_is_scrubbed_once_and_gets_a_new_epoch() {
    let dir = tempfile::tempdir().unwrap();
    let (old_epoch, want) = {
        let store = open(dir.path(), 1).unwrap();
        let engine = Engine::new(store);
        cmd(&engine, &["SET", "a", "1"]).await;
        cmd(&engine, &["ZADD", "z", "1", "m"]).await;
        node_state(&engine.store);
        let r = (engine.store.epoch, data(&engine.store));
        close(engine);
        r
    };
    // Epochs are minted from the wall clock in ms.
    std::thread::sleep(Duration::from_millis(5));
    std::fs::write(dir.path().join(seed::ADOPT_FILE), "1 12345\n").unwrap();

    // A crash after the scrub but before the trigger is removed repeats it:
    // simulate by reopening with the trigger put back.
    for round in 0..2 {
        let store = open(dir.path(), 3).unwrap();
        let meta = meta_keys(&store);
        let keys: Vec<&[u8]> = meta.keys().map(|k| k.as_slice()).collect();
        assert_eq!(
            keys,
            vec![SEED_STATE_KEY, &b"store:epoch"[..]],
            "round {round}: meta holds only the seed state and a new epoch"
        );
        assert_ne!(store.epoch, old_epoch, "a new store epoch is minted");
        assert!(store.epoch_fresh, "the budget grant-fence applies");
        assert!(store.restored.is_none(), "a seed is not a cluster restore");
        assert_eq!(data(&store), want, "the data family is untouched");
        let st = seed::read_state(&store.db, &store.meta).unwrap();
        assert_eq!(st.source_node, Some(1));
        assert_eq!(st.cut_unix_ms, 12345);
        assert!(st.verified.is_empty());
        assert!(st.restored_bytes > 0);
        assert!(!dir.path().join(seed::ADOPT_FILE).exists(), "consumed");
        drop(store);
        if round == 0 {
            std::fs::write(dir.path().join(seed::ADOPT_FILE), "1 12345").unwrap();
        }
    }

    // Without a trigger, a restart keeps the seed state (seed mode resumes)
    // and the epoch.
    let store = open(dir.path(), 3).unwrap();
    let epoch = store.epoch;
    assert!(!store.epoch_fresh);
    assert!(seed::read_state(&store.db, &store.meta).is_some());
    drop(store);
    let store = open(dir.path(), 3).unwrap();
    assert_eq!(store.epoch, epoch);
}

#[test]
fn adopt_needs_a_database_and_no_restore_marker() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join(seed::ADOPT_FILE), "unknown").unwrap();
    let err = open(dir.path(), 1).err().unwrap().to_string();
    assert!(err.contains("holds no database"), "{err}");

    let dir = tempfile::tempdir().unwrap();
    drop(open(dir.path(), 1).unwrap());
    std::fs::write(dir.path().join(seed::ADOPT_FILE), "two").unwrap();
    let err = open(dir.path(), 1).err().unwrap().to_string();
    assert!(err.contains("source node"), "{err}");
}

#[test]
fn an_interrupted_seed_download_starts_empty() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("db");
    std::fs::create_dir_all(db.join("cf-data")).unwrap();
    std::fs::write(db.join("cf-data").join("7.klog"), b"partial").unwrap();
    let marker = RestoreMarker {
        format: 1,
        mode: RestoreMode::Seed,
        generation: "gen-20261206T000000Z".into(),
        sequence: Some(0),
        source_cut_unix_ms: Some(1),
        started_unix_ms: 2,
        completed_unix_ms: None,
        restore_id: None,
        source_node: Some(1),
        restored_bytes: None,
    };
    std::fs::write(
        restore::marker_path(dir.path()),
        serde_json::to_vec(&marker).unwrap(),
    )
    .unwrap();
    let store = open(dir.path(), 3).unwrap();
    assert!(data(&store).is_empty());
    assert!(seed::read_state(&store.db, &store.meta).is_none());
    assert!(restore::read_marker(dir.path()).unwrap().is_none());
}

// ---- object-store seed mode ---------------------------------------------

fn backup_config(dest: &Path, node: u16) -> BackupConfig {
    BackupConfig {
        target: Target::File {
            root: dest.to_path_buf(),
        },
        cluster: "test".into(),
        node_id: node,
        interval: Duration::ZERO,
        full_interval: Duration::from_secs(604_800),
        retain_generations: 2,
        upload_concurrency: 4,
        bytes_per_second: 0,
        abort_disk_pct: 100,
        low_water_pct: 100,
        min_avail_bytes: 0,
        disk_poll: Duration::from_millis(100),
        prune_grace: Duration::ZERO,
        max_object_bytes: 5 << 30,
        memory_bytes: 512 << 20,
        restore: None,
    }
}

fn seed_config(dest: &Path, node: u16, opts: SeedOptions) -> BackupConfig {
    BackupConfig {
        restore: Some(RestoreRequest {
            from: RestoreFrom::Latest,
            mode: RestoreMode::Seed,
            id: String::new(),
            seed: Some(opts),
            allow_expired_tombstones: false,
            only: false,
        }),
        ..backup_config(dest, node)
    }
}

fn opts(source: SeedSource) -> SeedOptions {
    SeedOptions {
        source,
        max_age: Duration::from_secs(3600),
        min_coverage_pct: 50,
    }
}

/// Back up node `node` of a 3-node RF 3 cluster that owned `owned`; returns
/// its data.
async fn source_backup(
    dest: &Path,
    node: u16,
    owned: Vec<u16>,
    tag: &str,
) -> BTreeMap<Vec<u8>, Vec<u8>> {
    let dir = tempfile::tempdir().unwrap();
    let store = open(dir.path(), node).unwrap();
    let engine = Engine::new(store);
    engine
        .backup
        .configure(backup_config(dest, node), dir.path());
    engine
        .backup
        .set_cluster_snapshot(Arc::new(move || ClusterSnapshot {
            replicas_n: 3,
            members: (0..3)
                .map(|n| MemberRec {
                    node: n,
                    zone: None,
                    phase: "active".into(),
                })
                .collect(),
            owned_pids: owned.clone(),
            serving: true,
        }));
    for i in 0..50 {
        cmd(&engine, &["SET", &format!("{tag}{i}"), "v"]).await;
    }
    node_state(&engine.store);
    bk::start(&engine, true).expect("backup starts");
    let deadline = Instant::now() + Duration::from_secs(60);
    while engine.backup.is_running() {
        assert!(Instant::now() < deadline);
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let st = engine.backup.status(&engine.store.db, engine.store.epoch);
    assert!(st.last_error.is_empty(), "{}", st.last_error);
    let d = data(&engine.store);
    close(engine);
    d
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn seed_restore_picks_the_best_covering_source() {
    let dest = tempfile::tempdir().unwrap();
    let all: Vec<u16> = (0..marekvs_core::PARTITIONS).collect();
    let half: Vec<u16> = all.iter().copied().filter(|p| p % 2 == 0).collect();
    let tenth: Vec<u16> = all.iter().copied().filter(|p| p % 10 == 0).collect();
    source_backup(dest.path(), 0, tenth, "zero").await;
    let want = source_backup(dest.path(), 1, all.clone(), "one").await;
    source_backup(dest.path(), 2, half, "two").await;

    // Node 3 joining: node 1 held everything, so it covers everything.
    let joiner = tempfile::tempdir().unwrap();
    let cfg = seed_config(dest.path(), 3, opts(SeedSource::Auto));
    match restore::restore_if_requested(&cfg, joiner.path()).unwrap() {
        RestoreOutcome::Restored {
            sidecar,
            failed_attempts,
            ..
        } => {
            assert_eq!(sidecar.unwrap().node_id, 1);
            assert_eq!(failed_attempts, 0);
        }
        o => panic!("{o:?}"),
    }
    let m = restore::read_marker(joiner.path()).unwrap().unwrap();
    assert_eq!(m.mode, RestoreMode::Seed);
    assert_eq!(m.source_node, Some(1));
    assert!(m.restored_bytes.unwrap() > 0);
    // A second start with the same configuration does nothing.
    assert_eq!(
        restore::restore_if_requested(&cfg, joiner.path()).unwrap(),
        RestoreOutcome::Skipped
    );
    let store = open(joiner.path(), 3).unwrap();
    assert_eq!(data(&store), want);
    let st: SeedState = seed::read_state(&store.db, &store.meta).unwrap();
    assert_eq!(st.source_node, Some(1));
    assert!(st.cut_unix_ms > 0);
    let meta = meta_keys(&store);
    assert_eq!(meta.len(), 2, "only seed:state and the new epoch: {meta:?}");
    assert!(restore::read_marker(joiner.path()).unwrap().is_none());
    drop(store);

    // An explicit source is honoured even when another covers more.
    let joiner = tempfile::tempdir().unwrap();
    let mut o = opts(SeedSource::Node(2));
    o.min_coverage_pct = 30; // it held about half
    let cfg = seed_config(dest.path(), 3, o);
    match restore::restore_if_requested(&cfg, joiner.path()).unwrap() {
        RestoreOutcome::Restored { sidecar, .. } => assert_eq!(sidecar.unwrap().node_id, 2),
        o => panic!("{o:?}"),
    }

    // Below the coverage threshold: start empty.
    let joiner = tempfile::tempdir().unwrap();
    let cfg = seed_config(dest.path(), 3, opts(SeedSource::Node(0)));
    assert!(matches!(
        restore::restore_if_requested(&cfg, joiner.path()).unwrap(),
        RestoreOutcome::SeedSkipped { .. }
    ));
    assert!(!joiner.path().join("db").join("MANIFEST").exists());

    // Node mode (`self`): node 3 has no backup of its own.
    let cfg = seed_config(dest.path(), 3, opts(SeedSource::SelfNode));
    assert!(matches!(
        restore::restore_if_requested(&cfg, joiner.path()).unwrap(),
        RestoreOutcome::SeedSkipped { .. }
    ));
    // ... and node 1 replacing itself takes its own.
    let cfg = seed_config(dest.path(), 1, opts(SeedSource::SelfNode));
    match restore::restore_if_requested(&cfg, joiner.path()).unwrap() {
        RestoreOutcome::Restored { sidecar, .. } => assert_eq!(sidecar.unwrap().node_id, 1),
        o => panic!("{o:?}"),
    }

    // Too old for MAREKVS_SEED_MAX_AGE_SECS: start empty.
    let joiner = tempfile::tempdir().unwrap();
    let mut o = opts(SeedSource::Auto);
    o.max_age = Duration::ZERO;
    std::thread::sleep(Duration::from_millis(5));
    let cfg = seed_config(dest.path(), 3, o);
    assert!(matches!(
        restore::restore_if_requested(&cfg, joiner.path()).unwrap(),
        RestoreOutcome::SeedSkipped { .. }
    ));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failing_seed_download_is_retried_then_starts_empty() {
    let dest = tempfile::tempdir().unwrap();
    let all: Vec<u16> = (0..marekvs_core::PARTITIONS).collect();
    source_backup(dest.path(), 1, all, "one").await;
    // Lose every table object of the generation: the MANIFEST still lists
    // them, so every download attempt fails.
    let node = dest.path().join("test").join("node-1");
    let gen = std::fs::read_dir(&node)
        .unwrap()
        .map(|e| e.unwrap().path())
        .find(|p| p.file_name().unwrap().to_string_lossy().starts_with("gen-"))
        .unwrap();
    for cf in ["cf-data", "cf-meta"] {
        let _ = std::fs::remove_dir_all(gen.join(cf));
    }
    let joiner = tempfile::tempdir().unwrap();
    let cfg = seed_config(dest.path(), 3, opts(SeedSource::Auto));
    match restore::restore_if_requested(&cfg, joiner.path()).unwrap() {
        RestoreOutcome::SeedFailed { attempts, .. } => assert_eq!(attempts, 3),
        o => panic!("{o:?}"),
    }
    assert!(restore::read_marker(joiner.path()).unwrap().is_none());
    let store = open(joiner.path(), 3).unwrap();
    assert!(data(&store).is_empty(), "starts empty");
    assert!(seed::read_state(&store.db, &store.meta).is_none());
}
