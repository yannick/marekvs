//! Tombstone-density compaction (`MAREKVS_TOMBSTONE_DENSITY_TRIGGER`) and the
//! requested-versus-effective column-family config report.
//!
//! ondaDB counts only engine point deletes as tombstones. marekvs writes DEL,
//! expiry and CRDT tombstones as puts with an engine TTL, so the trigger sees
//! them as live entries; the steady source of point deletes in `data` is the
//! sorted-set score index. Two tests below pin both halves of that.
//!
//! Every test in this binary opens its stores through [`open_with`], which
//! holds one lock while it sets the variables, opens and clears them again.
//! `Store::open` is the only reader and is synchronous, so the process-global
//! environment never leaks between tests (see the flake fixed in 5988044).

use std::io::Write;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use marekvs_engine::cmd::server;
use marekvs_engine::reply::Reply;
use marekvs_engine::store::{Store, StoreConfig};
use marekvs_engine::Engine;
use ondadb::SyncMode;

const TRIGGER: &str = "MAREKVS_TOMBSTONE_DENSITY_TRIGGER";
const MIN_ENTRIES: &str = "MAREKVS_TOMBSTONE_DENSITY_MIN_ENTRIES";

static ENV: Mutex<()> = Mutex::new(());

fn open_with(dir: &tempfile::TempDir, vars: &[(&str, &str)]) -> anyhow::Result<Arc<Store>> {
    captured_logs();
    let _g = ENV.lock().unwrap_or_else(|e| e.into_inner());
    for (k, v) in vars {
        std::env::set_var(k, v);
    }
    let r = Store::open(&StoreConfig {
        data_dir: dir.path().to_string_lossy().into_owned(),
        node_id: 1,
        shard_threads: 2,
        sync_mode: SyncMode::Interval,
    });
    for (k, _) in vars {
        std::env::remove_var(k);
    }
    r
}

fn args(parts: &[&str]) -> Vec<Vec<u8>> {
    parts.iter().map(|p| p.as_bytes().to_vec()).collect()
}

async fn cmd(engine: &Arc<Engine>, parts: &[&str]) -> String {
    String::from_utf8_lossy(&engine.dispatch_data(false, args(parts)).await).into_owned()
}

async fn flush(store: &Arc<Store>) {
    let s = store.clone();
    tokio::task::spawn_blocking(move || s.db.flush_memtable(&s.data).unwrap())
        .await
        .unwrap();
}

#[tokio::test]
async fn trigger_defaults_off_on_both_families() {
    let dir = tempfile::tempdir().unwrap();
    let store = open_with(&dir, &[]).unwrap();
    for cf in ["data", "meta"] {
        let cfg = store.db.column_family_config(cf).unwrap();
        assert_eq!(cfg.tombstone_density_trigger, 0.0, "{cf}");
        assert_eq!(cfg.tombstone_density_min_entries, 0, "{cf}");
    }
    assert!(
        store.cf_config.iter().all(|r| !r.mismatch()),
        "a fresh store with no variables must report no drift: {:?}",
        store.cf_config
    );
}

#[tokio::test]
async fn trigger_is_set_on_data_only_and_survives_reopen() {
    let dir = tempfile::tempdir().unwrap();
    {
        let store = open_with(&dir, &[(TRIGGER, "0.5"), (MIN_ENTRIES, "100")]).unwrap();
        let data = store.db.column_family_config("data").unwrap();
        assert_eq!(data.tombstone_density_trigger, 0.5);
        assert_eq!(data.tombstone_density_min_entries, 100);
        let meta = store.db.column_family_config("meta").unwrap();
        assert_eq!(meta.tombstone_density_trigger, 0.0);
        assert_eq!(meta.tombstone_density_min_entries, 0);
    }
    // Reopen with the variables cleared: the persisted value stays in force,
    // and the report says so (requested 0, effective 0.5).
    let store = open_with(&dir, &[]).unwrap();
    let data = store.db.column_family_config("data").unwrap();
    assert_eq!(data.tombstone_density_trigger, 0.5);
    assert_eq!(data.tombstone_density_min_entries, 100);
    let r = store
        .cf_config
        .iter()
        .find(|r| r.family == "data" && r.field == "tombstone_density_trigger")
        .unwrap();
    assert!(r.mismatch());
    assert_eq!(r.effective, "0.5");
    assert_eq!(r.effective_numeric, Some(0.5));
}

#[tokio::test]
async fn min_entries_defaults_to_4096_when_the_trigger_is_on() {
    let dir = tempfile::tempdir().unwrap();
    let store = open_with(&dir, &[(TRIGGER, "0.3")]).unwrap();
    let data = store.db.column_family_config("data").unwrap();
    assert_eq!(data.tombstone_density_trigger, 0.3);
    assert_eq!(data.tombstone_density_min_entries, 4096);
}

#[tokio::test]
async fn invalid_values_refuse_to_start() {
    for (var, bad, extra) in [
        (TRIGGER, "-1", None),
        (TRIGGER, "nan", None),
        (TRIGGER, "inf", None),
        (TRIGGER, "abc", None),
        (MIN_ENTRIES, "abc", Some((TRIGGER, "0.5"))),
        (MIN_ENTRIES, "-5", Some((TRIGGER, "0.5"))),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let mut vars = vec![(var, bad)];
        vars.extend(extra);
        let err = match open_with(&dir, &vars) {
            Ok(_) => panic!("{var}={bad} must refuse to start"),
            Err(e) => format!("{e:#}"),
        };
        assert!(err.contains(var), "{var}={bad}: error must name it: {err}");
    }
}

/// Every log line of this binary. A thread-scoped subscriber
/// (`tracing::subscriber::with_default`) is not reliable here: tracing caches
/// callsite interest process-wide, and a callsite first reached by another
/// test thread with no subscriber can stay disabled. So one global subscriber
/// captures everything, and the test that reads it filters by values only it
/// produces.
#[derive(Clone)]
struct Captured(Arc<Mutex<Vec<u8>>>);

impl Write for Captured {
    fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(b);
        Ok(b.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

fn captured_logs() -> &'static Captured {
    static LOGS: OnceLock<Captured> = OnceLock::new();
    LOGS.get_or_init(|| {
        let logs = Captured(Arc::new(Mutex::new(Vec::new())));
        let sink = logs.clone();
        tracing_subscriber::fmt()
            .with_writer(move || sink.clone())
            .with_ansi(false)
            .with_max_level(tracing::Level::INFO)
            .init();
        logs
    })
}

/// The plan's "existing family is untouched" case. ondaDB cannot change a
/// family's config after creation, so setting the variable on an existing
/// data directory does nothing; the open must say so, name the persisted
/// value as the one in effect, and report it in INFO and the report.
///
/// Flips once ondaDB gains an alter API and `cf_config::reconcile` applies it.
#[tokio::test]
async fn existing_family_keeps_its_config_and_the_drift_is_reported() {
    let dir = tempfile::tempdir().unwrap();
    drop(open_with(&dir, &[]).unwrap());

    let store = open_with(&dir, &[(TRIGGER, "0.5"), (MIN_ENTRIES, "100")]).unwrap();
    let logs = String::from_utf8(captured_logs().0.lock().unwrap().clone()).unwrap();

    let cfg = store.db.column_family_config("data").unwrap();
    assert_eq!(
        cfg.tombstone_density_trigger, 0.0,
        "persisted value must win"
    );

    let drift: Vec<_> = store.cf_config.iter().filter(|r| r.mismatch()).collect();
    assert_eq!(
        drift
            .iter()
            .map(|r| (r.family, r.field))
            .collect::<Vec<_>>(),
        [
            ("data", "tombstone_density_trigger"),
            ("data", "tombstone_density_min_entries")
        ],
        "{:?}",
        store.cf_config
    );
    assert_eq!(drift[0].requested, "0.5");
    assert_eq!(drift[0].effective, "0");

    // Only this test asks for 0.5/100 over a directory persisted at 0/0.
    let warns: Vec<_> = logs
        .lines()
        .filter(|l| l.contains("WARN") && l.contains("in_effect=0"))
        .filter(|l| l.contains("requested=0.5") || l.contains("requested=100"))
        .collect();
    assert_eq!(warns.len(), 2, "one warning per drifting field:\n{logs}");
    assert!(
        warns[0].contains(TRIGGER) && warns[0].contains("tombstone_density_trigger"),
        "{logs}"
    );
    assert!(
        warns[1].contains(MIN_ENTRIES) && warns[1].contains("tombstone_density_min_entries"),
        "{logs}"
    );

    let engine = Engine::new(store.clone());
    let Reply::Bulk(info) = server::info(&engine, &args(&["INFO", "persistence"])).await else {
        panic!("expected INFO bulk");
    };
    let info = String::from_utf8(info).unwrap();
    assert!(
        info.contains("cf_data_tombstone_density_trigger:0\r\n"),
        "{info}"
    );
    assert!(
        info.contains("cf_data_tombstone_density_trigger_requested:0.5\r\n"),
        "{info}"
    );
    assert!(info.contains("cf_config_mismatches:2\r\n"), "{info}");
    assert!(info.contains("sync_mode:interval\r\n"), "{info}");
}

async fn wait_for(store: &Arc<Store>, what: &str, f: impl Fn(&ondadb::CfStats) -> bool) {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let s = store.data.stats();
        if f(&s) {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for {what}: tombstones={} entries={} density_compactions={} \
             compactions={} flushes={}",
            s.num_tombstones,
            s.num_entries,
            s.tombstone_density_compactions,
            s.compaction_count,
            s.flush_count
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// Score churn is what the trigger is for: every score change deletes the old
/// score-index key. One update writes three entries (member put, index
/// delete, index put) and a flush keeps every version, so a flushed table of
/// pure score churn is one third tombstones — measured, not estimated: the
/// churn flush below holds 12000 tombstones in 36000 entries. A trigger of
/// `0.5` therefore never fires on a flushed churn table; `0.3` does.
#[tokio::test]
async fn trigger_fires_on_zset_score_churn() {
    const MEMBERS: usize = 3000;
    let dir = tempfile::tempdir().unwrap();
    let store = open_with(&dir, &[(TRIGGER, "0.3"), (MIN_ENTRIES, "100")]).unwrap();
    let engine = Engine::new(store.clone());

    for i in 0..MEMBERS {
        cmd(
            &engine,
            &["ZADD", "board", &i.to_string(), &format!("m{i}")],
        )
        .await;
    }
    flush(&store).await;
    for round in 1..=4 {
        for i in 0..MEMBERS {
            let score = (i + round * 10_000).to_string();
            cmd(&engine, &["ZADD", "board", &score, &format!("m{i}")]).await;
        }
    }
    flush(&store).await;
    wait_for(&store, "a density compaction", |s| {
        s.tombstone_density_compactions >= 1
    })
    .await;
    // Bottom-level rewrites drop the tombstones; wait for them to fall well
    // below what the churn flush wrote (3 per member).
    wait_for(&store, "tombstones to be dropped", |s| {
        s.num_tombstones < MEMBERS as u64
    })
    .await;

    // Reads still see the final scores, through the index and the members.
    let last = MEMBERS - 1;
    let score = cmd(&engine, &["ZSCORE", "board", &format!("m{last}")]).await;
    assert!(score.contains(&(last + 40_000).to_string()), "{score:?}");
    let range = cmd(&engine, &["ZRANGE", "board", "0", "1", "WITHSCORES"]).await;
    assert!(
        range.contains("m0") && range.contains("40000") && range.contains("m1"),
        "{range:?}"
    );
    assert_eq!(
        cmd(&engine, &["ZCARD", "board"]).await,
        format!(":{MEMBERS}\r\n")
    );
}

/// The finding behind this feature, pinned: DEL writes a tombstone ENVELOPE
/// as an engine put with a gc_grace TTL, not an engine delete, so it gives
/// ondaDB's trigger nothing to count. If this starts failing, marekvs has
/// changed how it deletes and the trigger's scope (design/09) needs revisiting.
#[tokio::test]
async fn logical_deletes_do_not_fire_the_trigger() {
    const KEYS: usize = 5000;
    let dir = tempfile::tempdir().unwrap();
    let store = open_with(&dir, &[(TRIGGER, "0.5"), (MIN_ENTRIES, "100")]).unwrap();
    let engine = Engine::new(store.clone());

    for i in 0..KEYS {
        cmd(&engine, &["SET", &format!("k{i}"), "v"]).await;
    }
    flush(&store).await;
    for i in 0..KEYS {
        assert_eq!(cmd(&engine, &["DEL", &format!("k{i}")]).await, ":1\r\n");
    }
    flush(&store).await;
    // Give the compaction worker the same chance it gets in the churn test.
    tokio::time::sleep(Duration::from_secs(2)).await;
    let s = store.data.stats();
    assert_eq!(
        s.num_tombstones, 0,
        "DEL must not produce engine tombstones"
    );
    assert_eq!(
        s.tombstone_density_compactions, 0,
        "DEL must not fire the density trigger"
    );
    assert!(
        s.num_entries >= 2 * KEYS as u64,
        "entries={}",
        s.num_entries
    );
}
