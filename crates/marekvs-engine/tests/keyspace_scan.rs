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
