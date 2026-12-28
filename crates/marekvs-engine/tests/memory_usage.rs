//! MEMORY USAGE: exact stored bytes per key, from snapshots or on-shard.

use std::sync::Arc;

use marekvs_engine::reply::Reply;
use marekvs_engine::store::read_view::ViewConfig;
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

async fn run(e: &Arc<Engine>, args: &[&str]) -> Reply {
    let (tx, _rx) = tokio::sync::mpsc::unbounded_channel();
    let mut sess = marekvs_engine::Session::new(1, tx);
    let argv: Vec<Vec<u8>> = args.iter().map(|p| p.as_bytes().to_vec()).collect();
    let mut out = marekvs_resp::ReplyBuf::new(false);
    marekvs_engine::cmd::dispatch(e, &mut sess, args[0], argv, &mut out).await
}

async fn usage(e: &Arc<Engine>, key: &str) -> Option<i64> {
    match run(e, &["MEMORY", "USAGE", key]).await {
        Reply::Int(n) => Some(n),
        Reply::Null => None,
        r => panic!("MEMORY USAGE {key}: {r:?}"),
    }
}

const TYPES: [(&str, &[&str]); 8] = [
    ("str", &["SET", "str", "hello"]),
    ("hash", &["HSET", "hash", "f", "v", "g", "w"]),
    ("set", &["SADD", "set", "a", "b"]),
    ("zset", &["ZADD", "zset", "1", "a"]),
    ("list", &["RPUSH", "list", "a", "b"]),
    ("stream", &["XADD", "stream", "*", "f", "v"]),
    ("hll", &["PFADD", "hll", "a"]),
    ("json", &["JSON.SET", "json", "$", "{\"a\":[1,2]}"]),
];

#[tokio::test]
async fn every_type_has_a_size_and_missing_keys_have_none() {
    for views in [true, false] {
        let (_d, e) = engine();
        e.store.views.set_config(ViewConfig {
            enabled: views,
            ..ViewConfig::default()
        });
        for (key, make) in TYPES {
            assert_eq!(usage(&e, key).await, None, "{key} before it exists");
            assert!(!matches!(run(&e, make).await, Reply::Err(_)), "{make:?}");
            let n = usage(&e, key)
                .await
                .unwrap_or_else(|| panic!("{key} has no size"));
            assert!(n > key.len() as i64, "{key}: {n} bytes");
        }
        assert_eq!(usage(&e, "nope").await, None);
        run(&e, &["DEL", "hash"]).await;
        assert_eq!(
            usage(&e, "hash").await,
            None,
            "deleted hash (views {views})"
        );
    }
}

#[tokio::test]
async fn size_follows_content_and_views_agree_with_the_shard() {
    let (_d, e) = engine();
    run(&e, &["SET", "s", "x"]).await;
    let small = usage(&e, "s").await.unwrap();
    run(&e, &["SET", "s", &"x".repeat(10_000)]).await;
    let big = usage(&e, "s").await.unwrap();
    assert!(big >= small + 9_999, "{small} -> {big}");

    for i in 0..5_000 {
        run(&e, &["HSET", "h", &format!("field:{i}"), "value"]).await;
    }
    let with_views = usage(&e, "h").await.unwrap();
    assert!(with_views > 5_000 * 10, "{with_views}");
    e.store.views.set_config(ViewConfig {
        enabled: false,
        ..ViewConfig::default()
    });
    assert_eq!(
        usage(&e, "h").await.unwrap(),
        with_views,
        "views and shard differ"
    );
}

#[tokio::test]
async fn a_key_larger_than_one_view_resumes_in_the_next() {
    let (_d, e) = engine();
    for i in 0..20_000 {
        run(&e, &["SADD", "big", &format!("member:{i:06}")]).await;
    }
    let whole = usage(&e, "big").await.unwrap();
    // 20k members outlast the 1 ms on-shard budget, and a 5 ms chunk budget
    // forces several view chunks, each resuming where the last stopped.
    e.store.views.set_config(ViewConfig {
        keyspace_hold: std::time::Duration::from_millis(10),
        ..ViewConfig::default()
    });
    assert_eq!(usage(&e, "big").await.unwrap(), whole);
}

#[tokio::test]
async fn syntax() {
    let (_d, e) = engine();
    run(&e, &["SET", "k", "v"]).await;
    assert!(matches!(
        run(&e, &["MEMORY", "USAGE", "k", "SAMPLES", "0"]).await,
        Reply::Int(_)
    ));
    assert!(matches!(
        run(&e, &["MEMORY", "USAGE", "k", "SAMPLES", "x"]).await,
        Reply::Err(_)
    ));
    assert!(matches!(
        run(&e, &["MEMORY", "USAGE", "k", "BOGUS"]).await,
        Reply::Err(_)
    ));
    assert!(matches!(run(&e, &["MEMORY", "FOO"]).await, Reply::Err(_)));
    assert!(matches!(
        run(&e, &["MEMORY", "HELP"]).await,
        Reply::Array(_)
    ));
}
