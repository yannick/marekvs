//! Sorted-set score-churn benchmark for `MAREKVS_TOMBSTONE_DENSITY_TRIGGER`
//! (plan 03, step 4). Single node, in process, fresh data directory per run.
//!
//! Every score change deletes the old score-index key (`cmd/zset.rs`), the
//! only steady source of engine point deletes in the `data` family, so this is
//! the one workload the density trigger can help. Writers issue ZINCRBY at a
//! fixed total rate; one reader issues `ZRANGEBYSCORE key <x> +inf LIMIT 0 100`
//! at `READS_PER_SEC` (default 20) and records its latency.
//!
//! ```text
//! MAREKVS_TOMBSTONE_DENSITY_TRIGGER=0.5 \
//!   cargo run --release -p marekvs-engine --example zset_score_churn -- \
//!   ZSETS MEMBERS OPS_PER_SEC SECONDS [WRITERS]
//! ```
//!
//! Prints one `key=value` summary line. Results and methodology are in
//! `docs/investigations/2026-12-06-tombstone-density.md`.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use marekvs_engine::store::{Store, StoreConfig};
use marekvs_engine::Engine;

fn cpu_seconds() -> f64 {
    let mut usage = std::mem::MaybeUninit::<libc::rusage>::uninit();
    // SAFETY: getrusage initializes the correctly sized output on success.
    assert_eq!(
        unsafe { libc::getrusage(libc::RUSAGE_SELF, usage.as_mut_ptr()) },
        0
    );
    let u = unsafe { usage.assume_init() };
    u.ru_utime.tv_sec as f64
        + u.ru_stime.tv_sec as f64
        + (u.ru_utime.tv_usec + u.ru_stime.tv_usec) as f64 / 1_000_000.0
}

/// Bytes this process has written to storage devices: the write-amplification
/// numerator. `None` where the platform has no per-process counter.
#[cfg(target_os = "macos")]
fn disk_bytes_written() -> Option<u64> {
    let mut info = std::mem::MaybeUninit::<libc::rusage_info_v2>::uninit();
    // SAFETY: the buffer is a correctly sized rusage_info_v2 for flavor V2.
    let rc = unsafe {
        libc::proc_pid_rusage(
            libc::getpid(),
            libc::RUSAGE_INFO_V2,
            info.as_mut_ptr() as *mut libc::rusage_info_t,
        )
    };
    (rc == 0).then(|| unsafe { info.assume_init() }.ri_diskio_byteswritten)
}

#[cfg(target_os = "linux")]
fn disk_bytes_written() -> Option<u64> {
    let io = std::fs::read_to_string("/proc/self/io").ok()?;
    io.lines()
        .find_map(|l| l.strip_prefix("write_bytes: "))
        .and_then(|v| v.trim().parse().ok())
}

#[cfg(not(any(target_os = "macos", target_os = "linux")))]
fn disk_bytes_written() -> Option<u64> {
    None
}

/// xorshift64*: deterministic per task, no dependency.
struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        self.0.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }
    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
}

fn args(parts: &[&str]) -> Vec<Vec<u8>> {
    parts.iter().map(|p| p.as_bytes().to_vec()).collect()
}

fn pct(sorted: &[u64], p: f64) -> u64 {
    if sorted.is_empty() {
        return 0;
    }
    sorted[((sorted.len() - 1) as f64 * p).round() as usize]
}

#[tokio::main(flavor = "multi_thread", worker_threads = 4)]
async fn main() {
    let a: Vec<u64> = std::env::args()
        .skip(1)
        .map(|s| s.parse().unwrap())
        .collect();
    assert!(
        a.len() == 4 || a.len() == 5,
        "usage: zset_score_churn ZSETS MEMBERS OPS_PER_SEC SECONDS [WRITERS]"
    );
    let (zsets, members, rate, seconds) = (a[0], a[1], a[2], a[3]);
    let writers = a.get(4).copied().unwrap_or(4);
    let trigger = std::env::var("MAREKVS_TOMBSTONE_DENSITY_TRIGGER").unwrap_or_default();
    // The reader is paced too: ZRANGEBYSCORE walks the whole score index
    // (cmd/zset.rs `scored_members`, LIMIT is applied afterwards), so an
    // unpaced reader occupies shard threads and caps the writers' rate.
    let reads_per_sec: u64 = std::env::var("READS_PER_SEC")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(20);

    let dir =
        tempfile::tempdir_in(std::env::var("BENCH_DIR").unwrap_or_else(|_| ".".into())).unwrap();
    let store = Store::open(&StoreConfig {
        data_dir: dir.path().to_string_lossy().into_owned(),
        node_id: 1,
        shard_threads: 4,
        ..StoreConfig::default()
    })
    .unwrap();
    let engine = Engine::new(store.clone());

    // Load: every member at an initial score equal to its index.
    for z in 0..zsets {
        let key = format!("board{z}");
        let mut i = 0;
        while i < members {
            let mut cmd = vec!["ZADD".to_string(), key.clone()];
            for m in i..(i + 500).min(members) {
                cmd.push(m.to_string());
                cmd.push(format!("member:{m:08}"));
            }
            let parts: Vec<&str> = cmd.iter().map(String::as_str).collect();
            engine.dispatch_data(false, args(&parts)).await;
            i += 500;
        }
    }
    {
        let s = store.clone();
        tokio::task::spawn_blocking(move || s.db.flush_memtable(&s.data).unwrap())
            .await
            .unwrap();
    }
    let loaded_bytes = store.db.stats().total_bytes;

    let stop = Arc::new(AtomicBool::new(false));
    let (cpu0, disk0) = (cpu_seconds(), disk_bytes_written());
    let start = Instant::now();

    let mut tasks = Vec::new();
    let per_writer = rate / writers;
    for w in 0..writers {
        let engine = engine.clone();
        let stop = stop.clone();
        tasks.push(tokio::spawn(async move {
            let mut rng = Rng(0x9E37_79B9_7F4A_7C15 ^ (w + 1));
            let mut tick = tokio::time::interval(Duration::from_millis(10));
            tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Burst);
            let per_tick = (per_writer / 100).max(1);
            let mut ops = 0u64;
            while !stop.load(Ordering::Relaxed) {
                tick.tick().await;
                for _ in 0..per_tick {
                    let key = format!("board{}", rng.below(zsets));
                    let member = format!("member:{:08}", rng.below(members));
                    let delta = (1 + rng.below(100)).to_string();
                    engine
                        .dispatch_data(false, args(&["ZINCRBY", &key, &delta, &member]))
                        .await;
                    ops += 1;
                }
            }
            ops
        }));
    }
    let reader = {
        let engine = engine.clone();
        let stop = stop.clone();
        tokio::spawn(async move {
            let mut rng = Rng(0xD1B5_4A32_D192_ED03);
            let mut lat = Vec::new();
            let mut tick =
                tokio::time::interval(Duration::from_secs_f64(1.0 / reads_per_sec.max(1) as f64));
            tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            while !stop.load(Ordering::Relaxed) {
                tick.tick().await;
                let key = format!("board{}", rng.below(zsets));
                let min = rng.below(members).to_string();
                let t = Instant::now();
                engine
                    .dispatch_data(
                        false,
                        args(&["ZRANGEBYSCORE", &key, &min, "+inf", "LIMIT", "0", "100"]),
                    )
                    .await;
                lat.push(t.elapsed().as_micros() as u64);
            }
            lat
        })
    };

    // Sample space and density every second; integrate total_bytes.
    let mut byte_seconds = 0f64;
    let mut max_density = 0f64;
    let mut density_sum = 0f64;
    let mut samples = 0u64;
    while start.elapsed() < Duration::from_secs(seconds) {
        tokio::time::sleep(Duration::from_secs(1)).await;
        let total = store.db.stats().total_bytes as f64;
        byte_seconds += total;
        let cf = store.data.stats();
        if cf.num_entries > 0 {
            let d = cf.num_tombstones as f64 / cf.num_entries as f64;
            max_density = max_density.max(d);
            density_sum += d;
            samples += 1;
        }
    }
    stop.store(true, Ordering::Relaxed);
    let mut ops = 0;
    for t in tasks {
        ops += t.await.unwrap();
    }
    let mut lat = reader.await.unwrap();
    let elapsed = start.elapsed().as_secs_f64();
    let (cpu1, disk1) = (cpu_seconds(), disk_bytes_written());
    let at_stop = store.data.stats();

    // Quiesce: does density work keep going once writes stop (plan risk 4)?
    tokio::time::sleep(Duration::from_secs(10)).await;
    let quiet = store.data.stats();
    let end_bytes = store.db.stats().total_bytes;

    lat.sort_unstable();
    println!(
        "trigger={} zsets={zsets} members={members} target_rate={rate} ops={ops} \
         achieved_rate={:.0} secs={elapsed:.1} reads={} read_p50_us={} read_p99_us={} \
         read_p999_us={} loaded_bytes={loaded_bytes} end_bytes={end_bytes} \
         mean_bytes={:.0} tombstones={} entries={} mean_density={:.3} max_density={:.3} \
         flushes={} compactions={} density_compactions={} periodic_compactions={} \
         density_compactions_after_quiesce={} compactions_after_quiesce={} cpu_s={:.1} \
         disk_bytes_written={} l0_files={}",
        if trigger.is_empty() { "0" } else { &trigger },
        ops as f64 / elapsed,
        lat.len(),
        pct(&lat, 0.50),
        pct(&lat, 0.99),
        pct(&lat, 0.999),
        byte_seconds / seconds as f64,
        at_stop.num_tombstones,
        at_stop.num_entries,
        if samples > 0 {
            density_sum / samples as f64
        } else {
            0.0
        },
        max_density,
        at_stop.flush_count,
        at_stop.compaction_count,
        at_stop.tombstone_density_compactions,
        at_stop.periodic_compactions,
        quiet.tombstone_density_compactions,
        quiet.compaction_count,
        cpu1 - cpu0,
        match (disk0, disk1) {
            (Some(a), Some(b)) => (b - a).to_string(),
            _ => "n/a".to_string(),
        },
        store.data.l0_file_count(),
    );
}
