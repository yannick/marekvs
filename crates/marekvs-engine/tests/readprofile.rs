//! Read profiling (plan 08): `CONFIG SET read-profiling`, `DEBUG READPROFILE`,
//! `INFO readprofile` and the Prometheus mirror. Like `tests/perfctx.rs`,
//! these check that a mechanism fired, never an exact count.

use std::sync::Arc;

use marekvs_engine::cmd::{hash, server, string as string_cmd};
use marekvs_engine::reply::Reply;
use marekvs_engine::store::engine_stats::publish_engine_stats;
use marekvs_engine::store::{Store, StoreConfig};
use marekvs_engine::Engine;
use ondadb::SyncMode;

fn engine() -> (tempfile::TempDir, Arc<Engine>) {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(&StoreConfig {
        data_dir: dir.path().to_string_lossy().into_owned(),
        node_id: 1,
        shard_threads: 2,
        sync_mode: SyncMode::Interval,
    })
    .unwrap();
    (dir, Engine::new(store))
}

fn a(parts: &[&[u8]]) -> Vec<Vec<u8>> {
    parts.iter().map(|p| p.to_vec()).collect()
}

fn counter(reply: &Reply, name: &str) -> i64 {
    let Reply::Array(items) = reply else {
        panic!("DEBUG READPROFILE must reply with an array, got {reply:?}");
    };
    for pair in items.chunks(2) {
        if let [Reply::Bulk(k), Reply::Int(v)] = pair {
            if k == name.as_bytes() {
                return *v;
            }
        }
    }
    panic!("no counter named {name} in {reply:?}");
}

async fn profile(e: &Arc<Engine>) -> Reply {
    server::debug(e, &a(&[b"DEBUG", b"READPROFILE"])).await
}

fn set(e: &Arc<Engine>, v: &str) -> Reply {
    server::config(e, &a(&[b"CONFIG", b"SET", b"read-profiling", v.as_bytes()]))
}

fn get(e: &Arc<Engine>) -> Reply {
    server::config(e, &a(&[b"CONFIG", b"GET", b"read-profiling"]))
}

fn is_err(r: &Reply) -> bool {
    matches!(r, Reply::Err(_))
}

#[tokio::test]
async fn off_by_default_and_counts_nothing() {
    let (_d, e) = engine();
    string_cmd::set(&e, &a(&[b"SET", b"k", b"v"])).await;
    string_cmd::get(&e, &a(&[b"GET", b"k"])).await;
    let r = profile(&e).await;
    assert_eq!(counter(&r, "enabled"), 0);
    assert_eq!(counter(&r, "point_reads"), 0);
    assert_eq!(counter(&r, "memtable_probes"), 0);
    let Reply::Map(pairs) = get(&e) else { panic!() };
    assert_eq!(
        pairs,
        vec![(Reply::bulk_str("read-profiling"), Reply::bulk_str("no"))]
    );
}

#[tokio::test]
async fn point_reads_batches_and_iterators_are_counted() {
    let (_d, e) = engine();
    assert_eq!(set(&e, "yes"), Reply::ok());
    let Reply::Map(pairs) = get(&e) else { panic!() };
    assert_eq!(pairs[0].1, Reply::bulk_str("yes"));

    string_cmd::set(&e, &a(&[b"SET", b"k1", b"v"])).await;
    string_cmd::set(&e, &a(&[b"SET", b"k2", b"v"])).await;
    let before = profile(&e).await;
    string_cmd::get(&e, &a(&[b"GET", b"k1"])).await;
    let r = profile(&e).await;
    assert_eq!(counter(&r, "enabled"), 1);
    assert!(counter(&r, "point_reads") > counter(&before, "point_reads"));
    assert!(counter(&r, "memtable_probes") > 0, "{r:?}");

    string_cmd::mget(&e, &a(&[b"MGET", b"k1", b"k2", b"nope"])).await;
    let r = profile(&e).await;
    assert!(counter(&r, "multi_get_calls") >= 1, "{r:?}");
    assert!(counter(&r, "multi_get_keys") >= 3, "{r:?}");

    let fields: Vec<&[u8]> = vec![b"HSET", b"h", b"a", b"1", b"b", b"2"];
    hash::hset(&e, &a(&fields), false).await;
    let before = counter(&profile(&e).await, "iterator_ops");
    hash::hgetall(&e, &a(&[b"HGETALL", b"h"])).await;
    assert!(counter(&profile(&e).await, "iterator_ops") > before);

    e.store.db.flush_memtable(&e.store.data).unwrap();
    string_cmd::get(&e, &a(&[b"GET", b"k2"])).await;
    let r = profile(&e).await;
    assert!(counter(&r, "bloom_probes") > 0, "{r:?}");
    assert!(counter(&r, "sstable_probes") > 0, "{r:?}");
}

#[tokio::test]
async fn on_while_on_keeps_counters_reset_zeroes_off_freezes() {
    let (_d, e) = engine();
    string_cmd::set(&e, &a(&[b"SET", b"k", b"v"])).await;
    // RESET needs profiling on.
    let r = server::debug(&e, &a(&[b"DEBUG", b"READPROFILE", b"RESET"])).await;
    assert!(is_err(&r), "{r:?}");

    assert_eq!(set(&e, "on"), Reply::ok());
    for _ in 0..5 {
        string_cmd::get(&e, &a(&[b"GET", b"k"])).await;
    }
    let n = counter(&profile(&e).await, "point_reads");
    assert!(n >= 5);
    // A second enable (either spelling) must not zero the window.
    assert_eq!(set(&e, "1"), Reply::ok());
    let r = server::debug(&e, &a(&[b"DEBUG", b"READPROFILE", b"ON"])).await;
    assert_eq!(r, Reply::ok());
    assert!(counter(&profile(&e).await, "point_reads") >= n);

    let r = server::debug(&e, &a(&[b"DEBUG", b"READPROFILE", b"RESET"])).await;
    assert_eq!(r, Reply::ok());
    assert!(counter(&profile(&e).await, "point_reads") < n);

    string_cmd::get(&e, &a(&[b"GET", b"k"])).await;
    assert_eq!(set(&e, "no"), Reply::ok());
    let frozen = profile(&e).await;
    assert_eq!(counter(&frozen, "enabled"), 0);
    assert!(
        counter(&frozen, "point_reads") >= 1,
        "off keeps the counters"
    );
    string_cmd::get(&e, &a(&[b"GET", b"k"])).await;
    assert_eq!(
        counter(&profile(&e).await, "point_reads"),
        counter(&frozen, "point_reads")
    );

    assert!(is_err(&set(&e, "maybe")));
    let r = server::debug(&e, &a(&[b"DEBUG", b"READPROFILE", b"BOGUS"])).await;
    assert!(is_err(&r));
}

#[tokio::test]
async fn perfctx_is_unchanged_by_profiling() {
    let (_d, e) = engine();
    string_cmd::set(&e, &a(&[b"SET", b"k", b"v"])).await;
    let perf = |r: &Reply| {
        (
            counter(r, "memtable_probes"),
            counter(r, "sstable_probes"),
            counter(r, "bloom_probes"),
        )
    };
    let off = server::debug(&e, &a(&[b"DEBUG", b"PERFCTX", b"k"])).await;
    set(&e, "yes");
    let on = server::debug(&e, &a(&[b"DEBUG", b"PERFCTX", b"k"])).await;
    assert_eq!(perf(&off), perf(&on));
    assert!(counter(&profile(&e).await, "point_reads") >= 1);
}

#[tokio::test]
async fn prometheus_mirror_is_monotonic_across_resets() {
    let (_d, e) = engine();
    string_cmd::set(&e, &a(&[b"SET", b"k", b"v"])).await;
    let point_reads = |e: &Arc<Engine>| e.metrics.db_read_profile[0].get();
    set(&e, "yes");
    for _ in 0..10 {
        string_cmd::get(&e, &a(&[b"GET", b"k"])).await;
    }
    publish_engine_stats(&e.store, &e.metrics);
    let first = point_reads(&e);
    assert!(first >= 10);
    assert_eq!(e.metrics.db_read_profile_enabled.get(), 1);

    // Reads after the last tick are mirrored by the reset before zeroing.
    for _ in 0..3 {
        string_cmd::get(&e, &a(&[b"GET", b"k"])).await;
    }
    server::debug(&e, &a(&[b"DEBUG", b"READPROFILE", b"RESET"])).await;
    assert!(point_reads(&e) >= first + 3, "a reset lost counted reads");
    let at_reset = point_reads(&e);
    string_cmd::get(&e, &a(&[b"GET", b"k"])).await;
    publish_engine_stats(&e.store, &e.metrics);
    assert!(point_reads(&e) > at_reset);

    set(&e, "no");
    assert_eq!(e.metrics.db_read_profile_enabled.get(), 0);
    let off = point_reads(&e);
    publish_engine_stats(&e.store, &e.metrics);
    publish_engine_stats(&e.store, &e.metrics);
    assert_eq!(point_reads(&e), off);

    let text = e.metrics.render(marekvs_engine::store::now_ms(), 0);
    assert!(text.contains("# TYPE marekvs_db_read_profile_point_reads_total counter"));
    assert!(text.contains("# TYPE marekvs_db_read_profile_multiget_io_waits_total counter"));
}

#[tokio::test]
async fn info_section_and_sample() {
    let (_d, e) = engine();
    string_cmd::set(&e, &a(&[b"SET", b"k", b"v"])).await;
    let info = |e: &Arc<Engine>, args: &[&[u8]]| {
        let e = e.clone();
        let args = a(args);
        async move {
            match server::info(&e, &args).await {
                Reply::Bulk(b) => String::from_utf8(b).unwrap(),
                r => panic!("{r:?}"),
            }
        }
    };
    let all = info(&e, &[b"INFO"]).await;
    assert!(
        all.contains("# Readprofile\r\nread_profiling:0\r\n"),
        "{all}"
    );
    assert!(all.contains("read_profile_block_cache_hit_rate:0.0000\r\n"));

    // SAMPLE switches on for the window, then off.
    let e2 = e.clone();
    let sampler = tokio::spawn(async move {
        server::debug(&e2, &a(&[b"DEBUG", b"READPROFILE", b"SAMPLE", b"0.3"])).await
    });
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    assert!(e.store.db.read_profiling_enabled());
    // A second sample may not close the first one's window.
    let r = server::debug(&e, &a(&[b"DEBUG", b"READPROFILE", b"SAMPLE", b"1"])).await;
    assert!(is_err(&r), "{r:?}");
    string_cmd::get(&e, &a(&[b"GET", b"k"])).await;
    let r = sampler.await.unwrap();
    assert_eq!(counter(&r, "enabled"), 0);
    assert!(counter(&r, "point_reads") >= 1, "{r:?}");
    assert!(!e.store.db.read_profiling_enabled());

    let only = info(&e, &[b"INFO", b"readprofile"]).await;
    assert!(only.starts_with("# Readprofile\r\n"), "{only}");
    assert!(!only.contains("# Server"));
    assert!(only.contains("read_profile_point_reads:"));
    assert!(only.contains("read_profile_tables_considered_per_key:"));
}
