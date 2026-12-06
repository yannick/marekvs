//! Reclaim benchmark (plan 04, "Benchmarks"). Ignored by default; run with
//!
//! ```text
//! MAREKVS_BENCH_DIR=/path/with/space MAREKVS_BENCH_STORE_MB=2048 \
//!   cargo test --release -p marekvs-engine --test reclaim_bench -- --ignored --nocapture
//! ```
//!
//! Loads one store of 400 B incompressible records spread evenly over all
//! 4096 partitions, then for each purge fraction (scattered partitions, as
//! placement would choose them) and each mode (`off`, `excise`, `compact`)
//! clones the loaded directory, purges, sends the one request a cold-purge
//! sweep would, and measures: time to the end of the cycle, catalogued and
//! on-disk bytes freed, bytes the process wrote (macOS `proc_pid_rusage`),
//! peak compaction debt and L0 depth, the largest on-disk growth during the
//! cycle against the estimator's prediction, and put latency under a steady
//! background writer. Then the cost of one `DEBUG RECLAIM RANGE p p`.
//!
//! Directory clones use APFS `clonefile` (`cp -c`) when available, so a
//! scenario costs only the blocks it rewrites.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use marekvs_core::ikey::Pid;
use marekvs_engine::store::reclaim::{
    estimate_peak_bytes, plan_chunks, ReclaimMode, ReclaimRequest, Sweep, Trigger, PID_END,
};
use marekvs_engine::store::{delete_partition_range, Store, StoreConfig};

const VAL: usize = 400;

fn env_u64(name: &str, default: u64) -> u64 {
    std::env::var(name)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

fn open(dir: &Path) -> Arc<Store> {
    Store::open(&StoreConfig {
        data_dir: dir.to_string_lossy().into_owned(),
        node_id: 1,
        shard_threads: 4,
        sync_mode: ondadb::SyncMode::Interval,
    })
    .unwrap()
}

fn key(pid: Pid, i: u64) -> Vec<u8> {
    let mut k = pid.to_be_bytes().to_vec();
    k.push(b's');
    k.extend_from_slice(&i.to_be_bytes());
    k
}

fn fill_value(seed: u64, buf: &mut [u8]) {
    let mut x = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
    for b in buf.iter_mut() {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        *b = x as u8;
    }
}

fn data_bytes(store: &Store) -> u64 {
    store.data.stats().levels.iter().map(|(_, b)| *b).sum()
}

fn disk_bytes(dir: &Path) -> u64 {
    fn walk(p: &Path) -> u64 {
        let Ok(rd) = std::fs::read_dir(p) else {
            return 0;
        };
        rd.flatten()
            .map(|e| match e.metadata() {
                Ok(m) if m.is_dir() => walk(&e.path()),
                Ok(m) => m.len(),
                Err(_) => 0,
            })
            .sum()
    }
    walk(dir)
}

#[cfg(target_os = "macos")]
fn process_bytes_written() -> u64 {
    let mut info: libc::rusage_info_v2 = unsafe { std::mem::zeroed() };
    let rc = unsafe {
        libc::proc_pid_rusage(
            std::process::id() as i32,
            libc::RUSAGE_INFO_V2,
            &mut info as *mut _ as *mut libc::rusage_info_t,
        )
    };
    if rc == 0 {
        info.ri_diskio_byteswritten
    } else {
        0
    }
}

#[cfg(not(target_os = "macos"))]
fn process_bytes_written() -> u64 {
    0
}

fn clone_dir(from: &Path, to: &Path) {
    let _ = std::fs::remove_dir_all(to);
    let ok = std::process::Command::new("cp")
        .arg("-c")
        .arg("-R")
        .arg(from)
        .arg(to)
        .status()
        .map(|s| s.success())
        .unwrap_or(false);
    if !ok {
        let s = std::process::Command::new("cp")
            .arg("-R")
            .arg(from)
            .arg(to)
            .status()
            .unwrap();
        assert!(s.success());
    }
}

/// Wait for background compaction to settle. ondaDB's debt estimate need not
/// reach zero at rest, so settle on "L0 empty and debt unchanged for 2 s".
fn wait_quiet(store: &Store) {
    let deadline = Instant::now() + Duration::from_secs(300);
    let mut last = u64::MAX;
    let mut stable_since = Instant::now();
    while Instant::now() < deadline {
        let debt = store.data.stats().compaction_debt;
        if debt != last {
            last = debt;
            stable_since = Instant::now();
        }
        if store.data.l0_file_count() == 0 && stable_since.elapsed() >= Duration::from_secs(2) {
            return;
        }
        std::thread::sleep(Duration::from_millis(200));
    }
}

async fn load(dir: &Path, store_mb: u64) {
    let store = open(dir);
    let records = (store_mb << 20) / VAL as u64;
    let per_pid = records / PID_END as u64;
    let started = Instant::now();
    let mut tasks = Vec::new();
    for pid in 0..PID_END as Pid {
        let s = store.clone();
        tasks.push(tokio::spawn(async move {
            s.run(pid, move |ctx| {
                let mut buf = vec![0u8; VAL];
                for i in 0..per_pid {
                    fill_value(((pid as u64) << 40) | i, &mut buf);
                    ctx.db
                        .put(&ctx.data, &key(pid, i), &buf, Duration::ZERO)
                        .unwrap();
                }
            })
            .await
        }));
        if tasks.len() >= 64 {
            for t in tasks.drain(..) {
                t.await.unwrap();
            }
        }
    }
    for t in tasks {
        t.await.unwrap();
    }
    store.db.flush_memtable(&store.data).unwrap();
    // Settle into a steady LSM shape: everything at the bottom.
    store
        .db
        .compact_range(
            &store.data,
            std::ops::Bound::Unbounded,
            std::ops::Bound::Unbounded,
        )
        .unwrap();
    wait_quiet(&store);
    let levels: Vec<(usize, u64)> = store.data.stats().levels;
    eprintln!(
        "loaded {} records ({} per pid) in {:.1}s: data {} MiB, levels {:?}",
        per_pid * PID_END as u64,
        per_pid,
        started.elapsed().as_secs_f64(),
        data_bytes(&store) >> 20,
        levels
    );
    store.close(Duration::from_secs(60)).unwrap();
}

/// Scattered pids, as placement would choose them: a fixed pseudo-random
/// permutation's first `n`.
fn scattered(n: usize) -> Vec<Pid> {
    let mut pids: Vec<Pid> = (0..PID_END as Pid).collect();
    let mut x = 0x2545_F491_4F6C_DD1Du64;
    for i in (1..pids.len()).rev() {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        pids.swap(i, (x % (i as u64 + 1)) as usize);
    }
    pids.truncate(n);
    pids.sort_unstable();
    pids
}

fn pct(sorted: &[u64], p: f64) -> u64 {
    if sorted.is_empty() {
        return 0;
    }
    sorted[((sorted.len() as f64 - 1.0) * p).round() as usize]
}

struct Writer {
    stop: Arc<AtomicBool>,
    lat: Arc<parking_lot::Mutex<Vec<u64>>>,
    handle: Option<tokio::task::JoinHandle<()>>,
}

/// Steady background puts (`rate` per second) into partitions that are never
/// purged, recording each put's latency in microseconds.
fn start_writer(store: &Arc<Store>, rate: u64, avoid: &[Pid]) -> Writer {
    let stop = Arc::new(AtomicBool::new(false));
    let lat = Arc::new(parking_lot::Mutex::new(Vec::new()));
    let targets: Vec<Pid> = (0..PID_END as Pid)
        .filter(|p| avoid.binary_search(p).is_err())
        .collect();
    let (s, st, l) = (store.clone(), stop.clone(), lat.clone());
    let n = Arc::new(AtomicU64::new(0));
    let handle = tokio::spawn(async move {
        let period = Duration::from_secs_f64(1.0 / rate as f64);
        let mut next = Instant::now();
        while !st.load(Ordering::Relaxed) {
            let i = n.fetch_add(1, Ordering::Relaxed);
            let pid = targets[(i as usize * 7919) % targets.len()];
            let t0 = Instant::now();
            s.run(pid, move |ctx| {
                let mut buf = vec![0u8; VAL];
                fill_value(i ^ 0xABCD, &mut buf);
                ctx.db
                    .put(&ctx.data, &key(pid, 1 << 40 | i), &buf, Duration::ZERO)
                    .unwrap();
            })
            .await;
            l.lock().push(t0.elapsed().as_micros() as u64);
            next += period;
            let now = Instant::now();
            if next > now {
                tokio::time::sleep(next - now).await;
            } else {
                next = now;
            }
        }
    });
    Writer {
        stop,
        lat,
        handle: Some(handle),
    }
}

impl Writer {
    async fn finish(mut self) -> Vec<u64> {
        self.stop.store(true, Ordering::Relaxed);
        if let Some(h) = self.handle.take() {
            h.await.unwrap();
        }
        let mut v = std::mem::take(&mut *self.lat.lock());
        v.sort_unstable();
        v
    }
}

#[allow(clippy::too_many_arguments)]
async fn scenario(
    base: &Path,
    work: &Path,
    store_mb: u64,
    mode: ReclaimMode,
    frac_pct: u64,
    waive: bool,
    rate: u64,
    observe: Duration,
) {
    clone_dir(base, work);
    let store = open(work);
    store.reclaim.configure(|c| c.mode = mode);
    let pids = scattered((PID_END as u64 * frac_pct / 100) as usize);
    let before_data = data_bytes(&store);
    let before_disk = disk_bytes(work);

    // Baseline latency, no reclaim.
    let w = start_writer(&store, rate, &pids);
    tokio::time::sleep(Duration::from_secs(3)).await;
    let base_lat = w.finish().await;

    for &pid in &pids {
        store
            .run(pid, move |ctx| delete_partition_range(ctx, pid))
            .await
            .unwrap();
    }
    // Make the tombstones durable before predicting, as the worker's own
    // flush does before it plans: the estimate must see the fragment table.
    store.db.flush_memtable(&store.data).unwrap();
    let predicted = {
        let levels = store.data.table_metadata();
        plan_chunks(&levels, 1 << 30, 0, PID_END)
            .iter()
            .map(|c| estimate_peak_bytes(&levels, c))
            .max()
            .unwrap_or(0)
    };

    let w = start_writer(&store, rate, &pids);
    let wrote0 = process_bytes_written();
    let t0 = Instant::now();
    let cycles0 = store.reclaim.status().cycles_total;
    if waive {
        store.reclaim.request(ReclaimRequest {
            trigger: Trigger::Purge,
            purged: pids.len() as u64,
            partitions_with_data: Some(PID_END as u64 - pids.len() as u64),
        });
        store.reclaim.request(ReclaimRequest::operator());
    } else {
        store.reclaim.request(ReclaimRequest {
            trigger: Trigger::Purge,
            purged: pids.len() as u64,
            partitions_with_data: Some(PID_END as u64 - pids.len() as u64),
        });
    }
    // Sample while the cycle runs.
    let (mut peak_debt, mut peak_l0, mut peak_disk) = (0u64, 0usize, before_disk);
    let done_at = loop {
        peak_debt = peak_debt.max(store.data.stats().compaction_debt);
        peak_l0 = peak_l0.max(store.data.l0_file_count());
        peak_disk = peak_disk.max(disk_bytes(work));
        if store.reclaim.status().cycles_total > cycles0 && !store.reclaim.in_call() {
            break t0.elapsed();
        }
        if t0.elapsed() > Duration::from_secs(3600) {
            panic!("cycle did not finish");
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    };
    let cycle_lat = w.finish().await;
    let report = store.reclaim.status().last.unwrap();
    // Observe for a while after the cycle: what ordinary background work
    // (or nothing) does with the rest.
    tokio::time::sleep(observe).await;
    let wrote = process_bytes_written().saturating_sub(wrote0);
    let after_data = data_bytes(&store);
    let after_disk = disk_bytes(work);
    let dead = before_data * frac_pct / 100;
    let freed_data = before_data.saturating_sub(after_data);
    let mib = |b: u64| b as f64 / (1u64 << 20) as f64;
    eprintln!(
        "RESULT store={store_mb}MiB mode={} frac={frac_pct}% waive={waive} purged={} cycle={:.2}s chunks={}/{} \
         skipped={:?} dead~{:.0}MiB freed_data={:.0}MiB ({:.0}% of dead) disk {:.0}->{:.0}MiB \
         written={:.0}MiB w/f={} peak_debt={:.0}MiB peak_l0={} disk_growth={:.0}MiB predicted_peak={:.0}MiB \
         put_us p50/p99/p999 base={}/{}/{} cycle={}/{}/{}",
        mode.as_str(),
        pids.len(),
        done_at.as_secs_f64(),
        report.chunks_done,
        report.chunks_planned,
        report.compaction_skipped,
        mib(dead),
        mib(freed_data),
        (freed_data * 100).checked_div(dead).unwrap_or(0),
        mib(before_disk),
        mib(after_disk),
        mib(wrote),
        if freed_data > 0 {
            format!("{:.1}", wrote as f64 / freed_data as f64)
        } else {
            "inf".into()
        },
        mib(peak_debt),
        peak_l0,
        mib(peak_disk.saturating_sub(before_disk)),
        mib(predicted),
        pct(&base_lat, 0.5),
        pct(&base_lat, 0.99),
        pct(&base_lat, 0.999),
        pct(&cycle_lat, 0.5),
        pct(&cycle_lat, 0.99),
        pct(&cycle_lat, 0.999),
    );
    store.close(Duration::from_secs(600)).unwrap();
    drop(store);
    let _ = std::fs::remove_dir_all(work);
}

async fn range_cost(base: &Path, work: &Path, store_mb: u64, pid: Pid) {
    clone_dir(base, work);
    let store = open(work);
    let wrote0 = process_bytes_written();
    let t0 = Instant::now();
    store
        .reclaim
        .request_sweep(Sweep::Range { lo: pid, hi: pid })
        .unwrap();
    let r = store
        .reclaim
        .wait_for_cycles(1, Duration::from_secs(3600))
        .unwrap();
    let took = t0.elapsed();
    let wrote = process_bytes_written().saturating_sub(wrote0);
    eprintln!(
        "RESULT store={store_mb}MiB range {pid}-{pid}: {:.2}s, chunks {}, wrote {:.0} MiB for a partition of ~{:.2} MiB",
        took.as_secs_f64(),
        r.chunks_done,
        wrote as f64 / (1u64 << 20) as f64,
        data_bytes(&store) as f64 / PID_END as f64 / (1u64 << 20) as f64
    );
    store.close(Duration::from_secs(600)).unwrap();
    drop(store);
    let _ = std::fs::remove_dir_all(work);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore]
async fn reclaim_benchmark() {
    let root = PathBuf::from(
        std::env::var("MAREKVS_BENCH_DIR")
            .unwrap_or_else(|_| std::env::temp_dir().to_string_lossy().into()),
    )
    .join(format!("marekvs-reclaim-bench-{}", std::process::id()));
    let store_mb = env_u64("MAREKVS_BENCH_STORE_MB", 1024);
    let rate = env_u64("MAREKVS_BENCH_WRITE_RATE", 2000);
    let observe = Duration::from_secs(env_u64("MAREKVS_BENCH_OBSERVE_SECS", 10));
    let fracs: Vec<u64> = std::env::var("MAREKVS_BENCH_FRACS")
        .unwrap_or_else(|_| "2,10,25".into())
        .split(',')
        .filter_map(|s| s.trim().parse().ok())
        .collect();
    std::fs::create_dir_all(&root).unwrap();
    let base = root.join("base");
    let work = root.join("work");
    load(&base, store_mb).await;
    for &frac in &fracs {
        for mode in [ReclaimMode::Off, ReclaimMode::Excise, ReclaimMode::Compact] {
            scenario(&base, &work, store_mb, mode, frac, false, rate, observe).await;
        }
        // At or below the 10% default threshold a purge cycle may not compact;
        // show what an operator RUN costs there.
        if frac <= 10 {
            scenario(
                &base,
                &work,
                store_mb,
                ReclaimMode::Compact,
                frac,
                true,
                rate,
                observe,
            )
            .await;
        }
    }
    range_cost(&base, &work, store_mb, 2048).await;
    let _ = std::fs::remove_dir_all(&root);
}
