//! Reclaiming disk after a partition purge (plan 04): the reclaim worker's
//! flush + excise + chunked `compact_range` against a real store.
//!
//! Keys are written raw into chosen partitions (`[pid be][tag][name]`) so each
//! test controls which partitions share an SSTable. Values are incompressible
//! so on-disk sizes track what was written.

use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use marekvs_core::ikey::Pid;
use marekvs_engine::store::reclaim::{ReclaimMode, ReclaimRequest, Sweep};
use marekvs_engine::store::{delete_partition_range, Store, StoreConfig};
use ondadb::SyncMode;

fn store(dir: &Path) -> Arc<Store> {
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

/// Deterministic, incompressible bytes.
fn noise(seed: u64, len: usize) -> Vec<u8> {
    let mut x = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
    (0..len)
        .map(|_| {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            x as u8
        })
        .collect()
}

const VAL: usize = 16 << 10;

/// `n` values of `VAL` bytes into each of `pids`, written on the owning shard.
async fn fill(store: &Arc<Store>, pids: &[Pid], n: u32) {
    for &pid in pids {
        store
            .run(pid, move |ctx| {
                for i in 0..n {
                    ctx.db
                        .put(
                            &ctx.data,
                            &key(pid, i),
                            &noise(((pid as u64) << 32) | i as u64, VAL),
                            Duration::ZERO,
                        )
                        .unwrap();
                }
            })
            .await;
    }
}

async fn read(store: &Arc<Store>, pid: Pid, i: u32) -> Option<Vec<u8>> {
    store
        .run(pid, move |ctx| match ctx.db.get(&ctx.data, &key(pid, i)) {
            Ok(v) => Some(v),
            Err(ondadb::OndaError::NotFound) => None,
            Err(e) => panic!("get failed: {e:?}"),
        })
        .await
}

async fn assert_intact(store: &Arc<Store>, pid: Pid, n: u32) {
    for i in 0..n {
        let v = read(store, pid, i).await;
        assert_eq!(
            v.as_deref(),
            Some(&noise(((pid as u64) << 32) | i as u64, VAL)[..]),
            "pid {pid} key {i}"
        );
    }
}

async fn assert_gone(store: &Arc<Store>, pid: Pid, n: u32) {
    for i in 0..n {
        assert!(read(store, pid, i).await.is_none(), "pid {pid} key {i}");
    }
}

async fn purge(store: &Arc<Store>, pid: Pid) {
    store
        .run(pid, move |ctx| delete_partition_range(ctx, pid))
        .await
        .unwrap();
}

fn flush(store: &Store) {
    store.db.flush_memtable(&store.data).unwrap();
}

/// Catalogued bytes of the `data` family.
fn data_bytes(store: &Store) -> u64 {
    store.data.stats().levels.iter().map(|(_, b)| *b).sum()
}

/// Bytes of SSTable files actually on disk (what a purge must give back).
fn disk_bytes(dir: &Path) -> u64 {
    fn walk(p: &Path) -> u64 {
        let Ok(rd) = std::fs::read_dir(p) else {
            return 0;
        };
        rd.flatten()
            .map(|e| {
                let path = e.path();
                match e.metadata() {
                    Ok(m) if m.is_dir() => walk(&path),
                    Ok(m) => m.len(),
                    Err(_) => 0,
                }
            })
            .sum()
    }
    walk(dir)
}

/// Run one operator cycle (threshold waived) and return its report.
fn run_cycle(store: &Store) -> marekvs_engine::store::reclaim::CycleReport {
    let before = store.reclaim.status().cycles_total;
    store.reclaim.request(ReclaimRequest::operator());
    store
        .reclaim
        .wait_for_cycles(before + 1, Duration::from_secs(60))
        .expect("reclaim cycle did not finish")
}

fn run_sweep(store: &Store, sweep: Sweep) -> marekvs_engine::store::reclaim::CycleReport {
    let before = store.reclaim.status().cycles_total;
    store.reclaim.request_sweep(sweep).unwrap();
    store
        .reclaim
        .wait_for_cycles(before + 1, Duration::from_secs(120))
        .expect("reclaim sweep did not finish")
}

fn dirty_tables_in(store: &Store, pid: Pid) -> usize {
    let lo = pid.to_be_bytes().to_vec();
    let hi = (pid + 1).to_be_bytes().to_vec();
    store
        .data
        .table_metadata()
        .iter()
        .flatten()
        .filter(|t| t.range_count > 0)
        .filter(|t| {
            let s = t.range_min_key.clone().unwrap_or_default();
            let e = t.range_max_key.clone().unwrap_or_default();
            s < hi && e > lo
        })
        .count()
}

/// Wait until obsolete files are actually unlinked (deletion is asynchronous).
fn wait_disk_below(dir: &Path, limit: u64) -> u64 {
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let now = disk_bytes(dir);
        if now <= limit || Instant::now() >= deadline {
            return now;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
}

/// The regression this plan fixes. The old purge sequence — range delete,
/// then `excise_covered` straight away — freed nothing, because the tombstone
/// was still in the memtable and excise only trusts durable fragments. The
/// reclaim cycle flushes first, and the table holding only the purged
/// partition is unlinked: the bytes come back on disk, neighbours untouched.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn purge_then_cycle_actually_frees_disk() {
    let dir = tempfile::tempdir().unwrap();
    let store = store(dir.path());
    // pid 42 alone in one table (~8 MiB), pid 43 alone in another.
    fill(&store, &[42], 512).await;
    flush(&store);
    fill(&store, &[43], 64).await;
    flush(&store);
    let disk_before = disk_bytes(dir.path());
    let bytes_before = data_bytes(&store);
    assert!(bytes_before >= 8 << 20, "{bytes_before}");

    // The old sequence: nothing excised, nothing freed.
    purge(&store, 42).await;
    let excised = store.db.excise_covered(&store.data).unwrap();
    assert_eq!(excised, 0, "excise cannot see a memtable tombstone");
    assert!(data_bytes(&store) >= bytes_before);

    let report = run_cycle(&store);
    assert!(report.flushed, "{report:?}");
    // Excise ran in the cycle, or ondaDB's own compaction pre-pass got there
    // first (a flush of a fragment wakes it); either way the table is gone.
    let freed = bytes_before.saturating_sub(data_bytes(&store));
    assert!(freed >= 7 << 20, "freed only {freed} of {bytes_before}");
    let disk_after = wait_disk_below(dir.path(), disk_before - (7 << 20));
    assert!(
        disk_after + (7 << 20) <= disk_before,
        "disk {disk_before} -> {disk_after}"
    );
    assert!(store.data.stats().excised_tables >= 1);
    assert_gone(&store, 42, 512).await;
    assert_intact(&store, 43, 64).await;
    // Mirrored into the metrics.
    let m = marekvs_engine::metrics::Metrics::new(1);
    marekvs_engine::store::engine_stats::publish_engine_stats(&store, &m);
    assert!(m.reclaim_cycles_total.get() >= 1);
    assert!(m.reclaim_flushes_total.get() >= 1);
}

/// A run of adjacent partitions purged one range delete each: the fragments'
/// union covers the table, so excise drops it in mode `excise`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn adjacent_run_is_excised_and_neighbours_survive() {
    let dir = tempfile::tempdir().unwrap();
    let store = store(dir.path());
    let run: Vec<Pid> = (100..120).collect();
    fill(&store, &run, 32).await;
    flush(&store);
    fill(&store, &[99, 120], 16).await;
    flush(&store);
    let before = data_bytes(&store);
    for &pid in &run {
        purge(&store, pid).await;
    }
    store.reclaim.request(ReclaimRequest {
        trigger: marekvs_engine::store::reclaim::Trigger::Purge,
        purged: run.len() as u64,
        partitions_with_data: Some(2),
    });
    store
        .reclaim
        .wait_for_cycles(1, Duration::from_secs(60))
        .unwrap();
    let freed = before.saturating_sub(data_bytes(&store));
    assert!(freed >= 9 << 20, "freed {freed} of {before}");
    for &pid in &run {
        assert_gone(&store, pid, 32).await;
    }
    assert_intact(&store, 99, 16).await;
    assert_intact(&store, 120, 16).await;
}

/// One small partition sharing every table with its neighbours. Excise can
/// never drop a table that also holds live data; mode `compact` rewrites the
/// chunk and the partition's bytes go.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn isolated_partition_needs_compact_mode() {
    let dir = tempfile::tempdir().unwrap();
    let store = store(dir.path());
    fill(&store, &[10, 11, 12], 128).await;
    flush(&store);
    let before = data_bytes(&store);
    purge(&store, 11).await;

    let r = run_cycle(&store);
    assert_eq!(r.compaction_skipped, Some("mode"), "{r:?}");
    assert!(
        before.saturating_sub(data_bytes(&store)) < 1 << 20,
        "excise must not free a shared table"
    );
    assert!(dirty_tables_in(&store, 11) > 0, "fragment must be durable");

    store.reclaim.configure(|c| c.mode = ReclaimMode::Compact);
    let r = run_cycle(&store);
    assert!(r.chunks_done >= 1, "{r:?}");
    let freed = before.saturating_sub(data_bytes(&store));
    // pid 11 is a third of the data (~2 MiB).
    assert!(freed >= (before / 3) * 8 / 10, "freed {freed} of {before}");
    assert_eq!(dirty_tables_in(&store, 11), 0);
    assert_eq!(store.reclaim.status().pending_partitions, 0);
    assert_gone(&store, 11, 128).await;
    assert_intact(&store, 10, 128).await;
    assert_intact(&store, 12, 128).await;
}

/// A reader opened before the purge pins the retention floor: the cycle
/// rewrites and frees nothing, and the catalog-derived dirty set keeps the
/// work alive for the next cycle, which frees it once the reader is gone.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn snapshot_pin_defers_then_a_later_cycle_frees() {
    let dir = tempfile::tempdir().unwrap();
    let store = store(dir.path());
    store.reclaim.configure(|c| c.mode = ReclaimMode::Compact);
    fill(&store, &[20, 21, 22], 128).await;
    flush(&store);
    let before = data_bytes(&store);
    let mut txn = store.db.begin();
    purge(&store, 21).await;

    let r = run_cycle(&store);
    assert!(r.compaction_skipped.is_none(), "{r:?}");
    let pinned = before.saturating_sub(data_bytes(&store));
    assert!(pinned < 1 << 20, "a pinned cycle freed {pinned}");
    assert!(
        dirty_tables_in(&store, 21) > 0,
        "work must not be forgotten"
    );
    // The pinned reader still sees the purged data.
    assert!(txn.get(&store.data, &key(21, 0)).is_ok());
    drop(txn);

    run_cycle(&store);
    let freed = before.saturating_sub(data_bytes(&store));
    assert!(freed >= (before / 3) * 8 / 10, "freed {freed} of {before}");
    assert_eq!(dirty_tables_in(&store, 21), 0);
}

fn nearly_full(_: &Path) -> Option<(u64, u64)> {
    Some((100 << 30, 1 << 20))
}

/// Not enough free space for the next chunk's temporary output: no
/// `compact_range` call, a deferral is counted, and excise still runs.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn preflight_defers_compaction_on_a_full_disk() {
    let dir = tempfile::tempdir().unwrap();
    let store = store(dir.path());
    store.reclaim.configure(|c| {
        c.mode = ReclaimMode::Compact;
        c.fs_usage = nearly_full;
    });
    // One table wholly pid 30 (excisable) and one shared table (needs
    // compaction).
    fill(&store, &[30], 128).await;
    flush(&store);
    fill(&store, &[31, 32, 33], 64).await;
    flush(&store);
    purge(&store, 30).await;
    purge(&store, 32).await;
    let r = run_cycle(&store);
    assert_eq!(r.compaction_skipped, Some("space"), "{r:?}");
    assert_eq!(r.chunks_done, 0);
    assert_eq!(
        store
            .reclaim
            .stats()
            .chunks_total
            .load(std::sync::atomic::Ordering::Relaxed),
        0
    );
    assert_eq!(store.reclaim.status().deferred_space_total, 1);
    // The pid-30 table went by excise (the cycle's, or ondaDB's own pre-pass
    // that the flush of a fragment wakes; the cycle's call gives way to it).
    assert!(
        r.freed_bytes >= (2 << 20) * 9 / 10,
        "excise must still run: {r:?}"
    );
    assert!(dirty_tables_in(&store, 32) > 0);
    assert_gone(&store, 32, 64).await;
    assert_intact(&store, 31, 64).await;
}

/// Records written into a partition after its purge (ownership came back)
/// sit above the tombstone and survive every reclaim step.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn records_written_after_the_purge_survive_compaction() {
    let dir = tempfile::tempdir().unwrap();
    let store = store(dir.path());
    store.reclaim.configure(|c| c.mode = ReclaimMode::Compact);
    fill(&store, &[50, 51], 64).await;
    flush(&store);
    purge(&store, 50).await;
    fill(&store, &[50], 8).await; // keys 0..8 rewritten with the same values
    let r = run_cycle(&store);
    assert!(r.chunks_done >= 1, "{r:?}");
    assert_intact(&store, 50, 8).await;
    for i in 8..64 {
        assert!(read(&store, 50, i).await.is_none());
    }
    assert_intact(&store, 51, 64).await;
}

/// Writers on every shard while a full sweep compacts: every acknowledged
/// write reads back, nothing in the purged partition comes back.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_writes_during_a_sweep_are_not_lost() {
    let dir = tempfile::tempdir().unwrap();
    let store = store(dir.path());
    store.reclaim.configure(|c| {
        c.mode = ReclaimMode::Compact;
        c.chunk_bytes = 1 << 20; // several chunks
    });
    // ~40 MiB: more than two 16 MiB bottom tables, so several chunks.
    let pids: Vec<Pid> = (200..240).collect();
    fill(&store, &pids, 64).await;
    flush(&store);
    // Below L0, so the planner has a bottom level to cut into chunks.
    store
        .db
        .compact_range(
            &store.data,
            std::ops::Bound::Unbounded,
            std::ops::Bound::Unbounded,
        )
        .unwrap();
    purge(&store, 205).await;

    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let writer = {
        let store = store.clone();
        let stop = stop.clone();
        tokio::spawn(async move {
            let mut n = 0u32;
            while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                let pid = 300 + (n % 8) as Pid;
                let i = n;
                store
                    .run(pid, move |ctx| {
                        ctx.db
                            .put(&ctx.data, &key(pid, i), &i.to_be_bytes(), Duration::ZERO)
                            .unwrap()
                    })
                    .await;
                n += 1;
                if n.is_multiple_of(64) {
                    tokio::task::yield_now().await;
                }
            }
            n
        })
    };
    let store2 = store.clone();
    let r = tokio::task::spawn_blocking(move || run_sweep(&store2, Sweep::All { force: false }))
        .await
        .unwrap();
    stop.store(true, std::sync::atomic::Ordering::Relaxed);
    let written = writer.await.unwrap();
    assert!(r.chunks_done >= 2, "{r:?}");
    assert!(written > 0);
    for i in 0..written {
        let pid = 300 + (i % 8) as Pid;
        let got = read(&store, pid, i).await;
        assert_eq!(got.as_deref(), Some(&i.to_be_bytes()[..]), "write {i} lost");
    }
    assert_eq!(marekvs_engine::store::scan_errors_total(), 0);
    assert_gone(&store, 205, 64).await;
    for &pid in pids.iter().filter(|&&p| p != 205) {
        assert_intact(&store, pid, 64).await;
    }
}

/// `RANGE` compacts the named partitions whether or not they are dirty, and
/// plans only inside them.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn range_sweep_compacts_only_its_partitions() {
    let dir = tempfile::tempdir().unwrap();
    let store = store(dir.path());
    // Not flushed: a sweep must flush first, or compact_range would never
    // see these records.
    fill(&store, &[60, 61, 62, 63], 32).await;
    let r = run_sweep(&store, Sweep::Range { lo: 61, hi: 62 });
    assert!(r.flushed, "{r:?}");
    assert!(store.data.stats().levels.iter().map(|l| l.1).sum::<u64>() > 0);
    assert_eq!(r.chunks_planned, 1, "{r:?}");
    assert_eq!(r.chunks_done, 1, "{r:?}");
    assert!(r.kind.starts_with("range:61-62"), "{r:?}");
    for pid in [60, 61, 62, 63] {
        assert_intact(&store, pid, 32).await;
    }
}

/// Mode `off` does nothing automatically; it is today's behaviour minus the
/// ineffective eager excise.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mode_off_ignores_purge_requests() {
    let dir = tempfile::tempdir().unwrap();
    let store = store(dir.path());
    store.reclaim.configure(|c| c.mode = ReclaimMode::Off);
    fill(&store, &[70], 64).await;
    flush(&store);
    purge(&store, 70).await;
    store.reclaim.request(ReclaimRequest {
        trigger: marekvs_engine::store::reclaim::Trigger::Purge,
        purged: 1,
        partitions_with_data: Some(1),
    });
    let r = store
        .reclaim
        .wait_for_cycles(1, Duration::from_secs(30))
        .unwrap();
    assert!(!r.flushed);
    assert_eq!(r.compaction_skipped, Some("mode"));
    assert_eq!(
        store
            .reclaim
            .stats()
            .flushes_total
            .load(std::sync::atomic::Ordering::Relaxed),
        0
    );
}

/// The disk-pressure trigger fires on the upward crossing, then only every
/// `retry` while there is still something to reclaim.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pressure_trigger_fires_on_crossing_and_retries() {
    let dir = tempfile::tempdir().unwrap();
    let store = store(dir.path());
    store.reclaim.configure(|c| {
        c.pressure_pct = 80;
        c.retry = Duration::from_secs(300);
    });
    let r = &store.reclaim;
    let t0 = Instant::now();
    assert!(!r.on_disk_sample(79, t0));
    assert!(r.on_disk_sample(80, t0), "upward crossing");
    assert!(!r.on_disk_sample(85, t0 + Duration::from_secs(10)));
    // Retry interval passed, but nothing is dirty or pending: no request.
    assert!(!r.on_disk_sample(85, t0 + Duration::from_secs(400)));
    r.request(ReclaimRequest {
        trigger: marekvs_engine::store::reclaim::Trigger::Purge,
        purged: 1,
        partitions_with_data: None,
    });
    // pending > 0 now (until a cycle finds no dirty table).
    store
        .reclaim
        .stats()
        .pending_partitions
        .store(1, std::sync::atomic::Ordering::Relaxed);
    assert!(r.on_disk_sample(85, t0 + Duration::from_secs(800)));
    // Hovering at the threshold (84 <-> 85) does not re-arm the crossing.
    assert!(!r.on_disk_sample(84, t0 + Duration::from_secs(801)));
    assert!(!r.on_disk_sample(85, t0 + Duration::from_secs(803)));
    // Well below (more than 2 points), then above again: a new crossing,
    // but not sooner than a minute after the last request.
    assert!(!r.on_disk_sample(50, t0 + Duration::from_secs(805)));
    assert!(!r.on_disk_sample(90, t0 + Duration::from_secs(807)));
    // The held-back crossing fires once the spacing has passed, while usage
    // simply stays above.
    assert!(!r.on_disk_sample(90, t0 + Duration::from_secs(830)));
    assert!(r.on_disk_sample(90, t0 + Duration::from_secs(861)));
    assert!(!r.on_disk_sample(90, t0 + Duration::from_secs(863)));
    // Disabled.
    store.reclaim.configure(|c| c.pressure_pct = 0);
    assert!(!r.on_disk_sample(50, t0));
    assert!(!r.on_disk_sample(99, t0 + Duration::from_secs(2000)));
}

/// `Store::close` stops the worker and closes the database; after it no
/// reclaim call can start, and the store reopens with its data.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn close_stops_the_worker_and_reopens_cleanly() {
    let dir = tempfile::tempdir().unwrap();
    {
        let store = store(dir.path());
        fill(&store, &[80, 81], 32).await;
        purge(&store, 80).await;
        store.close(Duration::from_secs(30)).unwrap();
        assert!(!store.reclaim.in_call());
        // Requests after close are accepted and never run.
        store.reclaim.request(ReclaimRequest::operator());
        std::thread::sleep(Duration::from_millis(200));
        assert_eq!(store.reclaim.status().cycles_total, 0);
        // Idempotent.
        store.close(Duration::from_secs(1)).unwrap();
    }
    let store = store(dir.path());
    assert_gone(&store, 80, 32).await;
    assert_intact(&store, 81, 32).await;
}

fn args(parts: &[&str]) -> Vec<Vec<u8>> {
    parts.iter().map(|p| p.as_bytes().to_vec()).collect()
}

async fn cmd(engine: &Arc<marekvs_engine::Engine>, parts: &[&str]) -> String {
    let out = engine.dispatch_data(false, args(parts)).await;
    String::from_utf8_lossy(&out).into_owned()
}

/// `DEBUG RECLAIM` parses its arguments, queues work, reports status, and
/// works while client writes are refused.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn debug_reclaim_commands() {
    let dir = tempfile::tempdir().unwrap();
    let engine = marekvs_engine::Engine::new(store(dir.path()));
    let status = cmd(&engine, &["DEBUG", "RECLAIM", "STATUS"]).await;
    assert!(status.contains("mode\r\n$6\r\nexcise"), "{status}");
    assert!(status.contains("state\r\n$4\r\nidle"), "{status}");

    for bad in [
        vec!["DEBUG", "RECLAIM"],
        vec!["DEBUG", "RECLAIM", "NOPE"],
        vec!["DEBUG", "RECLAIM", "RANGE", "5"],
        vec!["DEBUG", "RECLAIM", "RANGE", "9", "5"],
        vec!["DEBUG", "RECLAIM", "RANGE", "0", "4096"],
        vec!["DEBUG", "RECLAIM", "RANGE", "-1", "3"],
        vec!["DEBUG", "RECLAIM", "ALL", "NOW"],
        vec!["DEBUG", "RECLAIM", "STATUS", "x"],
    ] {
        let r = cmd(&engine, &bad).await;
        assert!(r.starts_with("-ERR"), "{bad:?} -> {r}");
    }

    // Refused client writes do not refuse DEBUG RECLAIM.
    engine
        .write_stopped
        .store(true, std::sync::atomic::Ordering::Relaxed);
    assert_eq!(cmd(&engine, &["DEBUG", "RECLAIM", "RUN"]).await, "+OK\r\n");
    engine
        .store
        .reclaim
        .wait_for_cycles(1, Duration::from_secs(30))
        .unwrap();
    assert_eq!(
        cmd(&engine, &["DEBUG", "RECLAIM", "RANGE", "0", "4095"]).await,
        "+OK\r\n"
    );
    assert_eq!(
        cmd(&engine, &["debug", "reclaim", "all", "force"]).await,
        "+OK\r\n"
    );
    engine
        .store
        .reclaim
        .wait_for_cycles(3, Duration::from_secs(60))
        .unwrap();
    let status = cmd(&engine, &["DEBUG", "RECLAIM", "STATUS"]).await;
    assert!(status.contains("cycles_total\r\n$1\r\n3"), "{status}");
    assert!(status.contains("last_kind\r\n$9\r\nall:force"), "{status}");
}

/// A shutdown's write refusal is its own flag: the disk guard clearing
/// `write_stopped` (as it does every 2 s below low water) must not reopen
/// client writes while storage is closing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shutdown_write_refusal_survives_the_disk_guard() {
    use std::sync::atomic::Ordering::Relaxed;
    let dir = tempfile::tempdir().unwrap();
    let engine = marekvs_engine::Engine::new(store(dir.path()));
    assert_eq!(cmd(&engine, &["SET", "k", "v"]).await, "+OK\r\n");
    engine.shutting_down.store(true, Relaxed);
    // What the disk guard does on a healthy disk.
    engine.write_stopped.store(false, Relaxed);
    let r = cmd(&engine, &["SET", "k", "w"]).await;
    assert!(r.starts_with("-MISCONF server is shutting down"), "{r}");
    // Reads still work.
    assert_eq!(cmd(&engine, &["GET", "k"]).await, "$1\r\nv\r\n");
}
