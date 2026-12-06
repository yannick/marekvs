//! Plan 01: online backups to an object store and restore, end to end in one
//! process against a `file://` destination (ondaDB's `LocalStorage`, the same
//! `Storage` trait the S3 backend implements). The S3 path is exercised by
//! `s3_backup_round_trip`, which runs only when `MAREKVS_TEST_S3_ENDPOINT` is
//! set (see the test for the variables).

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use marekvs_engine::backup::catalog::{self, Sidecar};
use marekvs_engine::backup::restore::{
    self, RestoreFrom, RestoreMode, RestoreOutcome, RestoreRequest,
};
use marekvs_engine::backup::target::{self, Target};
use marekvs_engine::backup::{self as bk, BackupConfig};
use marekvs_engine::store::{Store, StoreConfig};
use marekvs_engine::Engine;

const NODE: u16 = 5;

fn open_store(dir: &Path) -> anyhow::Result<Arc<Store>> {
    Store::open(&StoreConfig {
        data_dir: dir.to_string_lossy().into_owned(),
        node_id: NODE,
        shard_threads: 2,
        ..StoreConfig::default()
    })
}

fn config(dest: &Path) -> BackupConfig {
    BackupConfig {
        target: Target::File {
            root: dest.to_path_buf(),
        },
        cluster: "test".into(),
        node_id: NODE,
        interval: Duration::ZERO,
        full_interval: Duration::from_secs(604_800),
        retain_generations: 2,
        upload_concurrency: 4,
        bytes_per_second: 0,
        abort_disk_pct: 100,
        // Never refuse for disk in these tests: the host's disk usage is not
        // ours to assume. The disk tests override these.
        low_water_pct: 100,
        min_avail_bytes: 0,
        disk_poll: Duration::from_millis(100),
        prune_grace: Duration::ZERO,
        max_object_bytes: 5 << 30,
        restore: None,
    }
}

fn engine_with_backup(data: &Path, cfg: BackupConfig) -> Arc<Engine> {
    let store = open_store(data).unwrap();
    let engine = Engine::new(store);
    engine.backup.configure(cfg, data);
    engine
}

fn args(parts: &[&str]) -> Vec<Vec<u8>> {
    parts.iter().map(|p| p.as_bytes().to_vec()).collect()
}

async fn cmd(engine: &Arc<Engine>, parts: &[&str]) -> String {
    let out = engine.dispatch_data(false, args(parts)).await;
    String::from_utf8_lossy(&out).into_owned()
}

/// Write one key of every data type, under `tag`.
async fn write_all_types(engine: &Arc<Engine>, tag: &str) {
    let k = |t: &str| format!("{tag}:{t}");
    for (c, want) in [
        (vec!["SET", &k("str"), "v"], "+OK"),
        (vec!["SET", &k("big"), &"x".repeat(4096)], "+OK"),
        (vec!["INCRBY", &k("ctr"), "41"], ":41"),
        (vec!["HSET", &k("hash"), "f1", "a", "f2", "b"], ":2"),
        (vec!["RPUSH", &k("list"), "a", "b", "c"], ":3"),
        (vec!["SADD", &k("set"), "x", "y"], ":2"),
        (vec!["ZADD", &k("zset"), "1", "one", "2", "two"], ":2"),
        (vec!["PFADD", &k("hll"), "a", "b"], ":1"),
        (
            vec!["JSON.SET", &k("json"), "$", r#"{"a":[1,2],"b":"c"}"#],
            "+OK",
        ),
        (vec!["SET", &k("ttl"), "t", "EX", "3600"], "+OK"),
    ] {
        let got = cmd(engine, &c).await;
        assert!(got.starts_with(want), "{c:?} -> {got:?}");
    }
    // A deleted key must stay deleted through backup and restore.
    cmd(engine, &["SET", &k("gone"), "x"]).await;
    cmd(engine, &["DEL", &k("gone")]).await;
}

/// What a client can read back for the keys `write_all_types` wrote.
async fn read_all_types(engine: &Arc<Engine>, tag: &str) -> Vec<String> {
    let k = |t: &str| format!("{tag}:{t}");
    let mut out = Vec::new();
    for c in [
        vec!["GET", &k("str")],
        vec!["STRLEN", &k("big")],
        vec!["GET", &k("ctr")],
        vec!["HGETALL", &k("hash")],
        vec!["LRANGE", &k("list"), "0", "-1"],
        vec!["SMEMBERS", &k("set")],
        vec!["ZRANGE", &k("zset"), "0", "-1", "WITHSCORES"],
        vec!["PFCOUNT", &k("hll")],
        vec!["JSON.GET", &k("json"), "$"],
        vec!["EXISTS", &k("ttl")],
        vec!["EXISTS", &k("gone")],
    ] {
        let mut r = cmd(engine, &c).await;
        if c[0] == "SMEMBERS" || c[0] == "HGETALL" {
            // Unordered replies: compare as sorted lines.
            let mut lines: Vec<&str> = r.split("\r\n").collect();
            lines.sort();
            r = lines.join("|");
        }
        out.push(r);
    }
    out
}

/// Every record of the `data` family.
fn dump_data(store: &Store) -> BTreeMap<Vec<u8>, Vec<u8>> {
    let txn = store.db.begin();
    let mut it = txn.new_iterator(&store.data);
    it.seek_to_first();
    let mut out = BTreeMap::new();
    while it.valid() {
        out.insert(it.key().to_vec(), it.value().to_vec());
        it.next();
    }
    assert!(it.err().is_none());
    out
}

async fn wait_idle(engine: &Arc<Engine>) {
    let deadline = Instant::now() + Duration::from_secs(60);
    while engine.backup.is_running() {
        assert!(Instant::now() < deadline, "backup did not finish");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

async fn backup_ok(engine: &Arc<Engine>, full: bool) -> String {
    let id = bk::start(engine, full).expect("backup starts");
    wait_idle(engine).await;
    let st = engine.backup.status(&engine.store.db, engine.store.epoch);
    assert_eq!(st.state, "idle", "backup {id} failed: {}", st.last_error);
    assert!(st.last_error.is_empty(), "warnings: {}", st.last_error);
    id
}

fn node_prefix(dest: &Path) -> PathBuf {
    dest.join("test").join(format!("node-{NODE}"))
}

fn read_sidecar(dest: &Path, gen: &str) -> Sidecar {
    let p = node_prefix(dest).join(gen).join(target::SIDECAR);
    serde_json::from_slice(&std::fs::read(p).unwrap()).unwrap()
}

/// Table files in a generation directory.
fn gen_objects(dest: &Path, gen: &str) -> Vec<String> {
    let mut out = Vec::new();
    for cf in ["cf-data", "cf-meta"] {
        let dir = node_prefix(dest).join(gen).join(cf);
        if let Ok(rd) = std::fs::read_dir(&dir) {
            for e in rd {
                out.push(format!("{cf}/{}", e.unwrap().file_name().to_string_lossy()));
            }
        }
    }
    out.sort();
    out
}

fn restore_cfg(dest: &Path, from: RestoreFrom, mode: RestoreMode) -> BackupConfig {
    BackupConfig {
        restore: Some(RestoreRequest {
            from,
            mode,
            only: false,
        }),
        ..config(dest)
    }
}

/// Drop the engine (and with it the store) so its directory lock is released.
fn close(engine: Arc<Engine>) {
    let store = engine.store.clone();
    drop(engine);
    // The store may still be referenced by finished background tasks for a
    // moment; Store::drop closes the database once the last handle goes.
    let deadline = Instant::now() + Duration::from_secs(10);
    while Arc::strong_count(&store) > 1 {
        assert!(Instant::now() < deadline, "store still referenced");
        std::thread::sleep(Duration::from_millis(10));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn backup_wipe_restore_round_trip() {
    let data = tempfile::tempdir().unwrap();
    let dest = tempfile::tempdir().unwrap();
    let engine = engine_with_backup(data.path(), config(dest.path()));

    // Not running: STATUS is idle, nothing listed yet.
    let st = engine.backup.status(&engine.store.db, engine.store.epoch);
    assert!(st.configured);
    assert_eq!(st.state, "idle");
    assert!(st.pending_bytes > 0 || dump_data(&engine.store).is_empty());

    write_all_types(&engine, "a").await;
    let full = backup_ok(&engine, false).await;
    assert!(full.ends_with("/0"), "{full}");
    let gen = full.split('/').next().unwrap().to_string();
    write_all_types(&engine, "b").await;
    let incr = backup_ok(&engine, false).await;
    assert_eq!(incr, format!("{gen}/1"));

    // The catalog describes the incremental.
    let sc = read_sidecar(dest.path(), &gen);
    assert_eq!(sc.node_id, NODE);
    assert_eq!(sc.cluster, "test");
    assert_eq!(sc.sequence, 1);
    assert_eq!(sc.kind, "incremental");
    assert_eq!(sc.store_epoch, engine.store.epoch);
    assert!(sc.uploaded_bytes < sc.total_bytes + 4096);
    assert!(sc.cut_unix_ms <= sc.completed_unix_ms);
    let state = catalog::load_state(data.path()).unwrap();
    assert_eq!(state.generation, gen);
    assert_eq!(state.sequence, 1);

    // BACKUP LIST sees the generation as current and restorable.
    let listed = bk::list(&engine).await.unwrap();
    assert_eq!(listed.len(), 1);
    assert!(listed[0].info.complete && listed[0].current);
    assert_eq!(listed[0].sidecar.as_ref().unwrap().sequence, 1);

    let want_reads_a = read_all_types(&engine, "a").await;
    let want_reads_b = read_all_types(&engine, "b").await;
    let want_dump = dump_data(&engine.store);
    let epoch = engine.store.epoch;
    close(engine);

    // Restore into an empty data directory.
    let data2 = tempfile::tempdir().unwrap();
    let cfg = restore_cfg(dest.path(), RestoreFrom::Latest, RestoreMode::Cluster);
    match restore::restore_if_requested(&cfg, data2.path()).unwrap() {
        RestoreOutcome::Restored {
            generation,
            sidecar,
        } => {
            assert_eq!(generation, gen);
            assert_eq!(sidecar.unwrap().sequence, 1);
        }
        o => panic!("{o:?}"),
    }
    let store = open_store(data2.path()).unwrap();
    let marker = store.restored.clone().expect("restored store");
    assert_eq!(marker.mode, RestoreMode::Cluster);
    assert_eq!(marker.generation, gen);
    assert_eq!(
        store.epoch, epoch,
        "the store epoch is restored, not re-minted"
    );
    assert!(!store.epoch_fresh);
    assert_eq!(dump_data(&store), want_dump);
    let engine = Engine::new(store);
    assert!(marekvs_engine::cmd::budget::grant_fence_required(&engine));
    assert_eq!(read_all_types(&engine, "a").await, want_reads_a);
    assert_eq!(read_all_types(&engine, "b").await, want_reads_b);
    // The marker outlives the open until the node has finished joining.
    engine.store.clear_restore_marker();
    assert!(restore::read_marker(data2.path()).unwrap().is_none());
    assert!(
        engine.store.restored.is_some(),
        "still restored for this boot"
    );
    close(engine);

    // A second start with the variable still set is a no-op.
    assert_eq!(
        restore::restore_if_requested(&cfg, data2.path()).unwrap(),
        RestoreOutcome::Skipped
    );
    let store = open_store(data2.path()).unwrap();
    assert!(store.restored.is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn incrementals_under_concurrent_writes_and_compaction() {
    let data = tempfile::tempdir().unwrap();
    let dest = tempfile::tempdir().unwrap();
    let engine = engine_with_backup(data.path(), config(dest.path()));
    for i in 0..2000 {
        cmd(&engine, &["SET", &format!("k{i}"), &format!("v{i}")]).await;
    }

    let stop = Arc::new(AtomicBool::new(false));
    let writer = {
        let engine = engine.clone();
        let stop = stop.clone();
        tokio::spawn(async move {
            let mut i = 0u64;
            while !stop.load(Ordering::Relaxed) {
                let k = format!("k{}", i % 3000);
                cmd(&engine, &["SET", &k, &format!("w{i}")]).await;
                if i.is_multiple_of(7) {
                    cmd(&engine, &["DEL", &format!("k{}", (i * 13) % 3000)]).await;
                }
                if i.is_multiple_of(500) {
                    let store = engine.store.clone();
                    tokio::task::spawn_blocking(move || {
                        store.db.flush_memtable(&store.data).unwrap();
                    })
                    .await
                    .unwrap();
                }
                i += 1;
            }
        })
    };

    let mut ids = Vec::new();
    for round in 0..4 {
        tokio::time::sleep(Duration::from_millis(150)).await;
        if round == 2 {
            // Compaction rewrites tables between two backups: the next
            // incremental drops their predecessors from the set.
            let store = engine.store.clone();
            tokio::task::spawn_blocking(move || store.db.compact(&store.data).unwrap())
                .await
                .unwrap();
        }
        if round == 3 {
            stop.store(true, Ordering::Relaxed);
            writer.await.unwrap();
            break;
        }
        ids.push(backup_ok(&engine, false).await);
    }
    // The last backup, with writes stopped, is the restore point.
    ids.push(backup_ok(&engine, false).await);
    let gen = ids[0].split('/').next().unwrap().to_string();
    for (i, id) in ids.iter().enumerate() {
        assert_eq!(*id, format!("{gen}/{i}"));
    }

    // With a zero prune grace, the generation holds exactly the objects its
    // MANIFEST names (nothing unreferenced, nothing missing).
    let state = catalog::load_state(data.path()).unwrap();
    assert!(state.pending_prune.is_empty(), "{:?}", state.pending_prune);
    let mut referenced: Vec<String> = state
        .parent
        .tables
        .iter()
        .flat_map(|t| {
            let mut v = vec![format!("cf-{}/{}.klog", t.cf, t.id)];
            if t.vlog_size > 0 {
                v.push(format!("cf-{}/{}.vlog", t.cf, t.id));
            }
            v
        })
        .collect();
    referenced.sort();
    assert_eq!(gen_objects(dest.path(), &gen), referenced);

    let want = dump_data(&engine.store);
    close(engine);
    let data2 = tempfile::tempdir().unwrap();
    let cfg = restore_cfg(
        dest.path(),
        RestoreFrom::Generation(gen),
        RestoreMode::Cluster,
    );
    restore::restore_if_requested(&cfg, data2.path()).unwrap();
    let store = open_store(data2.path()).unwrap();
    assert_eq!(dump_data(&store), want);
    assert_eq!(store.restored.as_ref().unwrap().mode, RestoreMode::Cluster);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn abort_releases_the_deletion_pause_and_keeps_the_previous_manifest() {
    let data = tempfile::tempdir().unwrap();
    let dest = tempfile::tempdir().unwrap();
    let engine = engine_with_backup(data.path(), config(dest.path()));
    write_all_types(&engine, "a").await;
    let first = backup_ok(&engine, false).await;
    let gen = first.split('/').next().unwrap().to_string();
    let want = dump_data(&engine.store);
    close(engine);

    // Same data directory, now throttled to a crawl so the next backup is
    // still uploading when we look at it.
    let cfg = BackupConfig {
        bytes_per_second: 512,
        ..config(dest.path())
    };
    let engine = engine_with_backup(data.path(), cfg);
    for i in 0..200 {
        cmd(&engine, &["SET", &format!("late{i}"), &"y".repeat(100)]).await;
    }
    let id = bk::start(&engine, false).unwrap();
    assert_eq!(id, format!("{gen}/1"));
    assert_eq!(
        bk::start(&engine, false).unwrap_err(),
        bk::StartError::InProgress
    );
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let s = engine.store.db.stats();
        if s.deletions_paused > 0 {
            break;
        }
        assert!(Instant::now() < deadline, "the backup never held the pause");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(
        engine
            .backup
            .status(&engine.store.db, engine.store.epoch)
            .state,
        "running"
    );
    assert!(engine.backup.abort("test"));
    wait_idle(&engine).await;
    let st = engine.backup.status(&engine.store.db, engine.store.epoch);
    assert_eq!(st.state, "failed");
    assert!(st.last_error.contains("aborted: test"), "{}", st.last_error);
    assert_eq!(
        engine
            .backup
            .metrics
            .total
            .with_label_values(&["aborted"])
            .get(),
        1
    );
    let s = engine.store.db.stats();
    assert_eq!(s.deletions_paused, 0);
    assert_eq!(s.deletions_queued, 0);
    assert!(!engine.backup.abort("again"), "nothing left to abort");
    // The aborted incremental did not advance the local state.
    assert_eq!(catalog::load_state(data.path()).unwrap().sequence, 0);
    close(engine);

    // The previous MANIFEST is intact and restorable.
    let data2 = tempfile::tempdir().unwrap();
    restore::restore_if_requested(
        &restore_cfg(dest.path(), RestoreFrom::Latest, RestoreMode::Cluster),
        data2.path(),
    )
    .unwrap();
    assert_eq!(dump_data(&open_store(data2.path()).unwrap()), want);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn disk_pressure_refuses_and_aborts_backups() {
    let data = tempfile::tempdir().unwrap();
    let dest = tempfile::tempdir().unwrap();
    // Any real disk is "above" 0 % with less than u64::MAX/2 bytes free.
    let refuse = BackupConfig {
        low_water_pct: 0,
        min_avail_bytes: u64::MAX / 4,
        ..config(dest.path())
    };
    let engine = engine_with_backup(data.path(), refuse);
    write_all_types(&engine, "a").await;
    match bk::start(&engine, false) {
        Err(bk::StartError::Disk(m)) => assert!(m.starts_with("MISCONF"), "{m}"),
        r => panic!("{r:?}"),
    }
    // The client-facing write stop refuses backups too.
    engine.write_stopped.store(true, Ordering::Relaxed);
    let reply = cmd(&engine, &["BACKUP"]).await;
    assert!(reply.starts_with("-MISCONF"), "{reply}");
    engine.write_stopped.store(false, Ordering::Relaxed);
    close(engine);

    // Starts (low-water never reached) but the watchdog sees the abort
    // threshold crossed and cancels.
    let abort = BackupConfig {
        abort_disk_pct: 1,
        min_avail_bytes: u64::MAX / 4,
        bytes_per_second: 256,
        ..config(dest.path())
    };
    let engine = engine_with_backup(data.path(), abort);
    bk::start(&engine, false).unwrap();
    wait_idle(&engine).await;
    let st = engine.backup.status(&engine.store.db, engine.store.epoch);
    assert_eq!(st.state, "failed");
    assert!(
        st.last_error.contains("MAREKVS_BACKUP_ABORT_DISK_PCT"),
        "{}",
        st.last_error
    );
    assert!(!engine.write_stopped.load(Ordering::Relaxed));
    assert_eq!(engine.store.db.stats().deletions_paused, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn commands_and_info() {
    let data = tempfile::tempdir().unwrap();
    let dest = tempfile::tempdir().unwrap();
    // Unconfigured.
    let store = open_store(data.path()).unwrap();
    let plain = Engine::new(store);
    assert!(cmd(&plain, &["BACKUP"])
        .await
        .starts_with("-ERR backup not configured"));
    assert!(cmd(&plain, &["BACKUP", "LIST"]).await.starts_with("-ERR"));
    assert!(cmd(&plain, &["BACKUP", "ABORT"])
        .await
        .starts_with("-ERR backup not configured"));
    assert!(cmd(&plain, &["BACKUP", "STATUS"])
        .await
        .contains("configured\r\n$1\r\n0"));
    assert!(cmd(&plain, &["INFO", "backup"])
        .await
        .contains("backup_configured:0"));
    close(plain);

    let engine = engine_with_backup(data.path(), config(dest.path()));
    write_all_types(&engine, "a").await;
    assert!(cmd(&engine, &["BACKUP", "BOGUS"])
        .await
        .starts_with("-ERR syntax"));
    assert!(cmd(&engine, &["BACKUP", "ABORT"])
        .await
        .starts_with("-ERR no backup"));
    let id = cmd(&engine, &["BACKUP"]).await;
    assert!(id.contains("gen-") && id.trim_end().ends_with("/0"), "{id}");
    wait_idle(&engine).await;
    let full = cmd(&engine, &["backup", "full"]).await;
    assert!(
        full.trim_end().ends_with("/0"),
        "FULL starts a new generation: {full}"
    );
    wait_idle(&engine).await;
    let status = cmd(&engine, &["BACKUP", "STATUS"]).await;
    assert!(status.contains("state\r\n$4\r\nidle"), "{status}");
    let list = cmd(&engine, &["BACKUP", "LIST"]).await;
    assert_eq!(list.matches("generation").count(), 2, "{list}");
    let info = cmd(&engine, &["INFO", "backup"]).await;
    assert!(
        info.contains("# Backup") && info.contains("backup_state:idle"),
        "{info}"
    );
    assert!(cmd(&engine, &["INFO"])
        .await
        .contains("backup_last_success_ms:"));
    let metrics = engine.metrics.render(engine.started_at_ms, 0);
    assert!(
        metrics.contains("marekvs_backup_total{result=\"ok\"} 2"),
        "{metrics}"
    );
    assert!(metrics.contains("marekvs_backup_last_uploaded_bytes"));
    assert!(metrics.contains("marekvs_db_deletions_paused"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn retention_and_generation_rollover() {
    let data = tempfile::tempdir().unwrap();
    let dest = tempfile::tempdir().unwrap();
    let engine = engine_with_backup(data.path(), config(dest.path()));
    let mut gens = Vec::new();
    for round in 0..4 {
        write_all_types(&engine, &format!("r{round}")).await;
        let id = backup_ok(&engine, true).await;
        gens.push(id.split('/').next().unwrap().to_string());
    }
    // FULL always takes a strictly newer name, even within one second.
    for w in gens.windows(2) {
        assert!(w[0] < w[1], "{gens:?}");
    }
    let listed: Vec<String> = bk::list(&engine)
        .await
        .unwrap()
        .into_iter()
        .map(|e| e.info.name)
        .collect();
    assert_eq!(listed, gens[2..].to_vec(), "keeps the newest two");
    for old in &gens[..2] {
        assert!(
            !node_prefix(dest.path()).join(old).exists(),
            "{old} not removed"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn restore_refusals_and_retry() {
    let data = tempfile::tempdir().unwrap();
    let dest = tempfile::tempdir().unwrap();
    let engine = engine_with_backup(data.path(), config(dest.path()));
    write_all_types(&engine, "a").await;
    let gen = backup_ok(&engine, false)
        .await
        .split('/')
        .next()
        .unwrap()
        .to_string();
    let want = dump_data(&engine.store);
    close(engine);
    let latest = restore_cfg(dest.path(), RestoreFrom::Latest, RestoreMode::Cluster);

    // Not requested.
    assert_eq!(
        restore::restore_if_requested(&config(dest.path()), data.path()).unwrap(),
        RestoreOutcome::NotRequested
    );
    // A data directory that holds a database is left alone.
    assert_eq!(
        restore::restore_if_requested(&latest, data.path()).unwrap(),
        RestoreOutcome::Skipped
    );
    // Foreign node id.
    let other_node = tempfile::tempdir().unwrap();
    let mut foreign = latest.clone();
    foreign.node_id = NODE + 1;
    // The prefix is per node, so point it at this node's objects explicitly by
    // copying them under the other node's prefix.
    copy_dir(
        &node_prefix(dest.path()),
        &dest.path().join("test").join(format!("node-{}", NODE + 1)),
    );
    let err = restore::restore_if_requested(&foreign, other_node.path()).unwrap_err();
    assert!(format!("{err:#}").contains("another node id"), "{err:#}");
    // Foreign cluster.
    let mut other_cluster = latest.clone();
    other_cluster.cluster = "elsewhere".into();
    copy_dir(&dest.path().join("test"), &dest.path().join("elsewhere"));
    let err = restore::restore_if_requested(&other_cluster, tempfile::tempdir().unwrap().path())
        .unwrap_err();
    assert!(format!("{err:#}").contains("belongs to cluster"), "{err:#}");
    // A generation with no MANIFEST.
    let half = "gen-20200101T000000Z";
    std::fs::create_dir_all(node_prefix(dest.path()).join(half).join("cf-data")).unwrap();
    let err = restore::restore_if_requested(
        &restore_cfg(
            dest.path(),
            RestoreFrom::Generation(half.into()),
            RestoreMode::Cluster,
        ),
        tempfile::tempdir().unwrap().path(),
    )
    .unwrap_err();
    assert!(format!("{err:#}").contains("no MANIFEST"), "{err:#}");
    // ...and `latest` skips it.
    // Non-empty db/ without our marker is refused.
    let junk = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(junk.path().join("db")).unwrap();
    std::fs::write(junk.path().join("db").join("stray"), b"x").unwrap();
    let err = restore::restore_if_requested(&latest, junk.path()).unwrap_err();
    assert!(format!("{err:#}").contains("no restore marker"), "{err:#}");

    // An interrupted restore: marker written, partial download, no MANIFEST.
    let data2 = tempfile::tempdir().unwrap();
    restore::restore_if_requested(&latest, data2.path()).unwrap();
    std::fs::remove_file(data2.path().join("db").join("MANIFEST")).unwrap();
    std::fs::write(
        data2.path().join("db").join("cf-data").join("999.klog"),
        b"partial",
    )
    .unwrap();
    let mut marker = restore::read_marker(data2.path()).unwrap().unwrap();
    marker.completed_unix_ms = None;
    std::fs::write(
        restore::marker_path(data2.path()),
        serde_json::to_vec(&marker).unwrap(),
    )
    .unwrap();
    // Opening it without retrying the restore is refused...
    let err = open_store(data2.path()).err().unwrap();
    assert!(format!("{err:#}").contains("interrupted"), "{err:#}");
    // ...and a retry starts over cleanly.
    match restore::restore_if_requested(&latest, data2.path()).unwrap() {
        RestoreOutcome::Restored { generation, .. } => assert_eq!(generation, gen),
        o => panic!("{o:?}"),
    }
    assert!(!data2
        .path()
        .join("db")
        .join("cf-data")
        .join("999.klog")
        .exists());
    let store = open_store(data2.path()).unwrap();
    assert_eq!(dump_data(&store), want);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn state_from_another_incarnation_starts_a_new_generation() {
    let data = tempfile::tempdir().unwrap();
    let dest = tempfile::tempdir().unwrap();
    let engine = engine_with_backup(data.path(), config(dest.path()));
    write_all_types(&engine, "a").await;
    let first = backup_ok(&engine, false).await;
    let state = catalog::load_state(data.path()).unwrap();
    close(engine);

    // Restore it, then put the old state file back (as if a stale copy had
    // survived): the restored store re-issues table ids the state already
    // used, so the state must not be trusted.
    let data2 = tempfile::tempdir().unwrap();
    restore::restore_if_requested(
        &restore_cfg(dest.path(), RestoreFrom::Latest, RestoreMode::Cluster),
        data2.path(),
    )
    .unwrap();
    assert!(
        catalog::load_state(data2.path()).is_none(),
        "restore drops the state"
    );
    let engine = engine_with_backup(data2.path(), config(dest.path()));
    write_all_types(&engine, "b").await;
    let store = engine.store.clone();
    tokio::task::spawn_blocking(move || store.db.flush_memtable(&store.data).unwrap())
        .await
        .unwrap();
    let mut forged = state.clone();
    forged
        .parent
        .tables
        .iter_mut()
        .for_each(|t| t.klog_size += 1);
    catalog::save_state(data2.path(), &forged).unwrap();
    let second = backup_ok(&engine, false).await;
    assert_ne!(first.split('/').next(), second.split('/').next());
    assert!(second.ends_with("/0"), "{second}");
}

/// Real object store. Run with, for example, a local MinIO:
///
/// ```sh
/// MAREKVS_TEST_S3_ENDPOINT=http://127.0.0.1:9000 MAREKVS_TEST_S3_BUCKET=marekvs \
/// AWS_ACCESS_KEY_ID=minioadmin AWS_SECRET_ACCESS_KEY=minioadmin \
///   cargo test -p marekvs-engine --test backup s3_ -- --nocapture
/// ```
#[cfg(feature = "s3")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s3_backup_round_trip() {
    let (Ok(endpoint), Ok(bucket)) = (
        std::env::var("MAREKVS_TEST_S3_ENDPOINT"),
        std::env::var("MAREKVS_TEST_S3_BUCKET"),
    ) else {
        eprintln!("s3_backup_round_trip: MAREKVS_TEST_S3_ENDPOINT/BUCKET unset; skipped");
        return;
    };
    let base = format!("it-{}", marekvs_engine::store::now_ms());
    let s3 = Target::S3 {
        bucket,
        base,
        endpoint,
        region: "us-east-1".into(),
        path_style: true,
    };
    let data = tempfile::tempdir().unwrap();
    let cfg = BackupConfig {
        target: s3.clone(),
        ..config(Path::new("/unused"))
    };
    let engine = engine_with_backup(data.path(), cfg.clone());
    write_all_types(&engine, "a").await;
    backup_ok(&engine, false).await;
    write_all_types(&engine, "b").await;
    for i in 0..500 {
        cmd(&engine, &["SET", &format!("bulk{i}"), &"z".repeat(2048)]).await;
    }
    let id = backup_ok(&engine, false).await;
    assert!(id.ends_with("/1"));
    let listed = bk::list(&engine).await.unwrap();
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].sidecar.as_ref().unwrap().sequence, 1);
    // A second generation, so retention has something to keep and drop.
    backup_ok(&engine, true).await;
    backup_ok(&engine, true).await;
    assert_eq!(bk::list(&engine).await.unwrap().len(), 2);
    let want = dump_data(&engine.store);
    close(engine);

    let data2 = tempfile::tempdir().unwrap();
    let rcfg = BackupConfig {
        restore: Some(RestoreRequest {
            from: RestoreFrom::Latest,
            mode: RestoreMode::Cluster,
            only: false,
        }),
        ..cfg
    };
    let out = tokio::task::spawn_blocking({
        let p = data2.path().to_path_buf();
        move || restore::restore_if_requested(&rcfg, &p)
    })
    .await
    .unwrap()
    .unwrap();
    assert!(matches!(out, RestoreOutcome::Restored { .. }));
    assert_eq!(dump_data(&open_store(data2.path()).unwrap()), want);
}

fn copy_dir(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).unwrap();
    for e in std::fs::read_dir(from).unwrap() {
        let e = e.unwrap();
        let dst = to.join(e.file_name());
        if e.file_type().unwrap().is_dir() {
            copy_dir(&e.path(), &dst);
        } else {
            std::fs::copy(e.path(), dst).unwrap();
        }
    }
}
