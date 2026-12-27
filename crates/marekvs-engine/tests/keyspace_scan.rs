//! Whole-keyspace walks: SCAN cursors, KEYS, DBSIZE, FLUSHALL (plan 05).

use std::collections::HashSet;
use std::sync::Arc;

use marekvs_engine::cmd::{generic, server, string as string_cmd};
use marekvs_engine::reply::Reply;
use marekvs_engine::store::{Store, StoreConfig};
use marekvs_engine::Engine;
use ondadb::SyncMode;

fn engine() -> (tempfile::TempDir, Arc<Engine>) {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(&StoreConfig {
        data_dir: dir.path().to_string_lossy().into_owned(),
        node_id: 1,
        shard_threads: 4,
        sync_mode: SyncMode::Interval,
    })
    .unwrap();
    (dir, Engine::new(store))
}

fn a(parts: &[&[u8]]) -> Vec<Vec<u8>> {
    parts.iter().map(|p| p.to_vec()).collect()
}

async fn populate(e: &Arc<Engine>, n: usize) -> HashSet<Vec<u8>> {
    let mut want = HashSet::new();
    for i in 0..n {
        let k = format!("key:{i:05}");
        string_cmd::set(e, &a(&[b"SET", k.as_bytes(), b"v"])).await;
        want.insert(k.into_bytes());
    }
    want
}

/// Iterate SCAN to cursor 0; returns every key seen and the call count.
async fn scan_all(e: &Arc<Engine>, count: usize) -> (HashSet<Vec<u8>>, usize) {
    let mut cursor = b"0".to_vec();
    let mut got = HashSet::new();
    let mut calls = 0;
    loop {
        calls += 1;
        assert!(calls < 100_000, "SCAN never reached cursor 0");
        let reply = generic::scan(
            e,
            &a(&[b"SCAN", &cursor, b"COUNT", count.to_string().as_bytes()]),
        )
        .await;
        let Reply::Array(parts) = reply else {
            panic!("unexpected reply {reply:?}")
        };
        let (Reply::Bulk(next), Reply::Array(keys)) = (&parts[0], &parts[1]) else {
            panic!("unexpected reply shape")
        };
        for k in keys {
            let Reply::Bulk(k) = k else { panic!() };
            got.insert(k.clone());
        }
        if next == b"0" {
            return (got, calls);
        }
        cursor = next.clone();
    }
}

/// Plan 05 step 0b. More than `COUNT * 64` records before the cursor used to
/// trip the per-call budget inside the already-returned region, hand back an
/// earlier cursor, and never reach 0.
#[tokio::test]
async fn scan_iterates_past_the_record_budget_to_cursor_zero() {
    let (_d, e) = engine();
    let want = populate(&e, 3000).await;
    // COUNT 1 → a 64-record budget per call, far below 3000.
    let (got, calls) = scan_all(&e, 1).await;
    assert_eq!(got, want);
    assert!(calls >= 3000, "{calls} calls");
    let (got, _) = scan_all(&e, 7).await;
    assert_eq!(got, want);
}

/// A collection spans many records; its key must still be returned once the
/// budget stops inside it, and must not be lost at the budget boundary.
#[tokio::test]
async fn scan_returns_collections_split_by_the_budget() {
    let (_d, e) = engine();
    let mut args = a(&[b"HSET", b"big"]);
    for i in 0..500 {
        args.push(format!("f{i}").into_bytes());
        args.push(b"v".to_vec());
    }
    marekvs_engine::cmd::hash::hset(&e, &args, false).await;
    let mut want = populate(&e, 200).await;
    want.insert(b"big".to_vec());
    let (got, _) = scan_all(&e, 1).await;
    assert_eq!(got, want);
}

#[tokio::test]
async fn keys_dbsize_and_flushall_cover_every_shard() {
    let (_d, e) = engine();
    let want = populate(&e, 500).await;
    let Reply::Array(keys) = generic::keys(&e, &a(&[b"KEYS", b"*"])).await else {
        panic!()
    };
    let got: HashSet<Vec<u8>> = keys
        .into_iter()
        .map(|k| match k {
            Reply::Bulk(b) => b,
            other => panic!("{other:?}"),
        })
        .collect();
    assert_eq!(got, want);
    assert!(matches!(server::dbsize(&e).await, Reply::Int(500)));
    server::flushall(&e).await;
    assert!(matches!(server::dbsize(&e).await, Reply::Int(0)));
}

fn keyspace_metric(
    e: &Engine,
    f: impl Fn(&marekvs_engine::store::read_view::ViewMetrics) -> u64,
) -> u64 {
    f(&e.store.views.metrics)
}

async fn keys_set(e: &Arc<Engine>) -> HashSet<Vec<u8>> {
    let Reply::Array(keys) = generic::keys(e, &a(&[b"KEYS", b"*"])).await else {
        panic!()
    };
    keys.into_iter()
        .map(|k| match k {
            Reply::Bulk(b) => b,
            other => panic!("{other:?}"),
        })
        .collect()
}

/// Plan 05 step 4: KEYS, SCAN and DBSIZE enumerate under read views on the
/// blocking pool, so they complete while shard 0 is busy.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn keyspace_walks_do_not_need_shard_zero() {
    let (_d, e) = engine();
    let want = populate(&e, 300).await;
    let (release, wait) = std::sync::mpsc::channel::<()>();
    e.store.spawn_on(0, move |_ctx| {
        let _ = wait.recv_timeout(std::time::Duration::from_secs(60));
    });
    let holds = || {
        keyspace_metric(&e, |m| {
            m.hold_seconds
                .with_label_values(&["keyspace"])
                .get_sample_count()
        })
    };
    let before = holds();
    let timeout = std::time::Duration::from_secs(20);
    let got = tokio::time::timeout(timeout, keys_set(&e))
        .await
        .expect("KEYS waited for shard 0");
    assert_eq!(got, want);
    let (got, _) = tokio::time::timeout(timeout, scan_all(&e, 50))
        .await
        .expect("SCAN waited for shard 0");
    assert_eq!(got, want);
    assert!(holds() > before + 1);
    // No view outlives a call.
    assert_eq!(
        e.store.views.stats(std::time::Instant::now()).live,
        [0, 0, 0]
    );
    release.send(()).unwrap();
    assert!(matches!(server::dbsize(&e).await, Reply::Int(300)));
}

/// A walk longer than half the keyspace deadline re-pins and continues from
/// the same key rather than being revoked; with views off it runs on shard 0.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn long_walks_repin_and_disabled_views_fall_back() {
    use marekvs_engine::store::read_view::ViewConfig;
    let (_d, e) = engine();
    let want = populate(&e, 5000).await;
    e.store.views.set_config(ViewConfig {
        keyspace_hold: std::time::Duration::from_millis(1),
        ..ViewConfig::default()
    });
    assert_eq!(keys_set(&e).await, want);
    let repins = keyspace_metric(&e, |m| {
        m.repins_total.with_label_values(&["keyspace"]).get()
    });
    assert!(
        repins > 0,
        "a 5000-record walk at a 1 ms deadline never re-pinned"
    );
    assert!(matches!(server::dbsize(&e).await, Reply::Int(5000)));

    e.store.views.set_config(ViewConfig {
        enabled: false,
        ..ViewConfig::default()
    });
    let holds = keyspace_metric(&e, |m| {
        m.hold_seconds
            .with_label_values(&["keyspace"])
            .get_sample_count()
    });
    assert_eq!(keys_set(&e).await, want);
    let (got, _) = scan_all(&e, 100).await;
    assert_eq!(got, want);
    server::flushall(&e).await;
    assert!(matches!(server::dbsize(&e).await, Reply::Int(0)));
    assert_eq!(
        keyspace_metric(&e, |m| m
            .hold_seconds
            .with_label_values(&["keyspace"])
            .get_sample_count()),
        holds
    );
}

/// KEYS, SCAN and RANDOMKEY agree with EXISTS. They used to look at element
/// records alone, and listed collections that were deleted or had expired.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn deleted_and_expired_collections_are_not_listed() {
    use marekvs_engine::store::read_view::ViewConfig;
    async fn run(e: &Arc<Engine>, line: &str) -> Reply {
        let (tx, _rx) = tokio::sync::mpsc::unbounded_channel();
        let mut sess = marekvs_engine::Session::new(1, tx);
        let args: Vec<Vec<u8>> = line.split(' ').map(|p| p.as_bytes().to_vec()).collect();
        let name = line.split(' ').next().unwrap();
        let mut out = marekvs_resp::ReplyBuf::new(false);
        let r = marekvs_engine::cmd::dispatch(e, &mut sess, name, args, &mut out).await;
        assert!(!matches!(r, Reply::Err(_)), "{line}: {r:?}");
        r
    }
    let make = [
        "SET str@ v",
        "HSET hash@ f v g w",
        "SADD set@ a b",
        "ZADD zset@ 1 a",
        "RPUSH list@ a b",
        "XADD stream@ * f v",
        "PFADD hll@ a",
        "JSON.SET json@ $ {\"a\":[1]}",
    ];
    let (_d, e) = engine();
    let mut want = HashSet::new();
    for (how, end) in [
        ("live", ""),
        ("del", "DEL "),
        ("expired", "PEXPIRE "),
        ("again", "DEL "),
        ("overwritten", "SET "),
    ] {
        for cmd in make {
            // Known issue: after DEL, PFADD of the same element has no effect
            // (merge_hll_registers keeps the older, deleted register), so
            // EXISTS does not see the key either.
            if how == "again" && cmd.starts_with("PFADD") {
                continue;
            }
            let cmd = cmd.replace('@', &format!(":{how}"));
            let key = cmd.split(' ').nth(1).unwrap().to_owned();
            run(&e, &cmd).await;
            match how {
                "expired" => drop(run(&e, &format!("{end}{key} 1")).await),
                "overwritten" => {
                    run(&e, &format!("{end}{key} v")).await;
                    run(&e, &format!("DEL {key}")).await;
                }
                "live" => {}
                _ => drop(run(&e, &format!("{end}{key}")).await),
            }
            if how == "again" {
                run(&e, &cmd).await;
            }
            if matches!(how, "live" | "again") {
                want.insert(key.into_bytes());
            }
        }
    }
    // Emptied rather than deleted.
    run(&e, "SADD emptied a").await;
    run(&e, "SREM emptied a").await;
    tokio::time::sleep(std::time::Duration::from_millis(20)).await;

    for enabled in [true, false] {
        e.store.views.set_config(ViewConfig {
            enabled,
            ..ViewConfig::default()
        });
        assert_eq!(keys_set(&e).await, want, "KEYS, views {enabled}");
        for count in [1, 7, 1000] {
            assert_eq!(scan_all(&e, count).await.0, want, "SCAN COUNT {count}");
        }
        let Reply::Bulk(k) = run(&e, "RANDOMKEY").await else {
            panic!("no RANDOMKEY")
        };
        assert!(want.contains(&k));
    }
    assert!(matches!(run(&e, "DBSIZE").await, Reply::Int(n) if n == want.len() as i64));
    run(&e, "FLUSHALL").await;
    assert_eq!(keys_set(&e).await, HashSet::new());
    assert!(matches!(run(&e, "RANDOMKEY").await, Reply::Null));
}
