//! Regression tests for the engine bug sweep: each test drives the full
//! command dispatcher (the same path a client takes) and asserts the Redis 7
//! reply. A panic anywhere here would abort a release server.

use std::sync::Arc;

use marekvs_engine::reply::Reply;
use marekvs_engine::store::{Store, StoreConfig};
use marekvs_engine::{Engine, Session};
use marekvs_resp::ReplyBuf;

fn engine() -> (tempfile::TempDir, Arc<Engine>) {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(&StoreConfig {
        data_dir: dir.path().to_string_lossy().into_owned(),
        node_id: 7,
        shard_threads: 2,
        ..StoreConfig::default()
    })
    .unwrap();
    (dir, Engine::new(store))
}

/// Run one command through the dispatcher and return its structured reply.
async fn cmd(e: &Arc<Engine>, parts: &[&str]) -> Reply {
    let (tx, _rx) = tokio::sync::mpsc::unbounded_channel();
    let mut sess = Session::new(1, tx);
    sess.authenticated = true;
    let mut out = ReplyBuf::new(false);
    let args: Vec<Vec<u8>> = parts.iter().map(|p| p.as_bytes().to_vec()).collect();
    let name = parts[0].to_uppercase();
    marekvs_engine::cmd::dispatch(e, &mut sess, &name, args, &mut out).await
}

fn err(r: Reply) -> String {
    match r {
        Reply::Err(e) => e,
        other => panic!("expected error, got {other:?}"),
    }
}

fn int(r: Reply) -> i64 {
    match r {
        Reply::Int(n) => n,
        other => panic!("expected Int, got {other:?}"),
    }
}

fn arr_len(r: Reply) -> usize {
    match r {
        Reply::Array(v) => v.len(),
        other => panic!("expected Array, got {other:?}"),
    }
}

// ---- 15: PN counter slot overflow ----------------------------------------

#[tokio::test]
async fn incrby_decrby_overflow_is_checked_before_mutation() {
    let (_d, e) = engine();
    assert_eq!(int(cmd(&e, &["INCRBY", "c", "9223372036854775807"]).await), i64::MAX);
    assert_eq!(
        err(cmd(&e, &["INCR", "c"]).await),
        "ERR increment or decrement would overflow"
    );
    // The failed INCR must not have touched the state.
    assert_eq!(cmd(&e, &["GET", "c"]).await, Reply::Bulk(i64::MAX.to_string().into_bytes()));
    assert_eq!(int(cmd(&e, &["DECRBY", "c", "9223372036854775807"]).await), 0);
    // Cycling pos/neg totals toward 2^64: the u64 slot must refuse, not
    // silently saturate, and the logical value must stay exact throughout.
    let mut refused = false;
    for _ in 0..4 {
        let r = cmd(&e, &["INCRBY", "c", "9223372036854775807"]).await;
        if let Reply::Err(m) = &r {
            assert_eq!(m, "ERR increment or decrement would overflow");
            refused = true;
            break;
        }
        assert_eq!(r, Reply::Int(i64::MAX));
        assert_eq!(int(cmd(&e, &["DECRBY", "c", "9223372036854775807"]).await), 0);
    }
    assert!(refused, "slot saturation must surface as an error");
    assert_eq!(cmd(&e, &["GET", "c"]).await, Reply::Bulk(b"0".to_vec()));
}

// ---- 12: DECRBY i64::MIN ---------------------------------------------------

#[tokio::test]
async fn decrby_i64_min_is_an_error_not_a_wrap() {
    let (_d, e) = engine();
    assert_eq!(
        err(cmd(&e, &["DECRBY", "k", "-9223372036854775808"]).await),
        "ERR decrement would overflow"
    );
    assert_eq!(cmd(&e, &["GET", "k"]).await, Reply::Null);
    // INCRBY by i64::MIN is representable and fine.
    assert_eq!(int(cmd(&e, &["INCRBY", "k", "-9223372036854775808"]).await), i64::MIN);
}
