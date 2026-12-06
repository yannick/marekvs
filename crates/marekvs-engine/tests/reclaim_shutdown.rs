//! `Store::close` while the reclaim worker is inside `compact_range` (plan 04).
//!
//! ondaDB's `close` neither waits for nor interrupts a compaction running on a
//! caller's thread, and goes on to release the family's resources, so the
//! store must wait for the call first. The IO limiter is what makes the call
//! long enough to catch; it is read from the environment at open, which is
//! why this is the only test in its binary.

use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use marekvs_core::ikey::Pid;
use marekvs_engine::store::reclaim::{State, Sweep};
use marekvs_engine::store::{CloseError, Store, StoreConfig};
use ondadb::SyncMode;

fn open(dir: &Path) -> Arc<Store> {
    Store::open(&StoreConfig {
        data_dir: dir.to_string_lossy().into_owned(),
        node_id: 1,
        shard_threads: 2,
        sync_mode: SyncMode::Interval,
    })
    .unwrap()
}

fn key(pid: Pid, i: u32) -> Vec<u8> {
    let mut k = pid.to_be_bytes().to_vec();
    k.push(b's');
    k.extend_from_slice(format!("k{i:06}").as_bytes());
    k
}

fn value(pid: Pid, i: u32) -> Vec<u8> {
    let mut x = (((pid as u64) << 32) | i as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
    (0..16 << 10)
        .map(|_| {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            x as u8
        })
        .collect()
}

const PIDS: std::ops::Range<Pid> = 400..424;
const N: u32 = 64; // 24 pids x 64 x 16 KiB = 24 MiB

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn close_waits_for_an_in_flight_compaction() {
    let dir = tempfile::tempdir().unwrap();
    // Unthrottled setup: data at the bottom.
    {
        let store = open(dir.path());
        for pid in PIDS {
            store
                .run(pid, move |ctx| {
                    for i in 0..N {
                        ctx.db
                            .put(&ctx.data, &key(pid, i), &value(pid, i), Duration::ZERO)
                            .unwrap();
                    }
                })
                .await;
        }
        store.db.flush_memtable(&store.data).unwrap();
        store
            .db
            .compact_range(
                &store.data,
                std::ops::Bound::Unbounded,
                std::ops::Bound::Unbounded,
            )
            .unwrap();
        store.close(Duration::from_secs(30)).unwrap();
    }

    // Throttled: a forced full sweep now takes seconds.
    std::env::set_var("MAREKVS_BACKGROUND_IO_BPS", (4u64 << 20).to_string());
    let store = open(dir.path());
    store
        .reclaim
        .request_sweep(Sweep::All { force: true })
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(30);
    while !(store.reclaim.in_call() && store.reclaim.status().state == State::Compacting) {
        assert!(
            Instant::now() < deadline,
            "the sweep never started compacting"
        );
        std::thread::sleep(Duration::from_millis(5));
    }

    // A budget shorter than the call: the database is left open.
    let started = Instant::now();
    match store.close(Duration::from_millis(100)) {
        Err(CloseError::ReclaimBusy(_)) => {}
        other => panic!("expected ReclaimBusy, got {other:?}"),
    }
    assert!(started.elapsed() < Duration::from_secs(2));
    assert!(store.reclaim.in_call(), "the call must still be running");
    // Still usable: nothing was released under the compaction.
    assert!(store.db.get(&store.data, &key(400, 0)).is_ok());

    // A budget that fits: close returns only after the call finished.
    store.close(Duration::from_secs(120)).unwrap();
    assert!(!store.reclaim.in_call());
    let waited = started.elapsed();
    assert!(waited >= Duration::from_millis(500), "closed in {waited:?}");
    drop(store);

    std::env::remove_var("MAREKVS_BACKGROUND_IO_BPS");
    let store = open(dir.path());
    for pid in PIDS {
        for i in 0..N {
            let got = store
                .run(pid, move |ctx| ctx.db.get(&ctx.data, &key(pid, i)).ok())
                .await;
            assert_eq!(got, Some(value(pid, i)), "pid {pid} key {i}");
        }
    }
}
