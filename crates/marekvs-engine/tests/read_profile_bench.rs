//! Read-profiling overhead, in process (plan 08 step 5). Ignored by default:
//!
//! ```text
//! cargo test --release -p marekvs-engine --test read_profile_bench -- --ignored --nocapture
//! ```
//!
//! One warm database, both arms in one process, arm order alternating per
//! trial (ondaDB's measurement rules). Every shard thread runs the workload at
//! once through `Store::run`, so the profiler's shared atomics see the real
//! cross-thread contention. Three workloads:
//!
//! - `hot`: point reads of a small set that sits in the block cache — the
//!   cheapest read, so the worst relative case;
//! - `cold`: uniform point reads over a data set many times the block cache;
//! - `scan`: seek plus 100 `next` calls from a random key (the iterator path,
//!   which pays a profiler `Arc` clone per step).
//!
//! Reports p50 throughput per arm over the trials, the min..max spread, and
//! the p50 delta. A delta inside the spread is a non-result.
//!
//! Variables: `RP_BENCH_SHARDS` (default `2 8 16`), `RP_BENCH_TRIALS`
//! (default 5), `RP_BENCH_KEYS` (default 400000), `RP_BENCH_OPS` (point reads
//! per shard per trial, default 200000; scans are a tenth of that).

use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use marekvs_engine::store::{Store, StoreConfig};

fn env_u64(name: &str, default: u64) -> u64 {
    std::env::var(name)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

fn open(dir: &Path, shards: usize) -> Arc<Store> {
    // One test in this binary, so setting the process environment is safe.
    std::env::set_var("MAREKVS_BLOCK_CACHE_BYTES", (8u64 << 20).to_string());
    let s = Store::open(&StoreConfig {
        data_dir: dir.to_string_lossy().into_owned(),
        node_id: 1,
        shard_threads: shards,
        sync_mode: ondadb::SyncMode::None,
    })
    .unwrap();
    std::env::remove_var("MAREKVS_BLOCK_CACHE_BYTES");
    s
}

fn key(i: u64) -> Vec<u8> {
    format!(
        "rp:{:010}",
        i.wrapping_mul(0x9E37_79B9_7F4A_7C15) % 10_000_000_000
    )
    .into_bytes()
}

fn mix(mut x: u64) -> u64 {
    x = x.wrapping_add(0x9E37_79B9_7F4A_7C15);
    x = (x ^ (x >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    x ^ (x >> 31)
}

#[derive(Clone, Copy, Debug)]
enum Load {
    Hot,
    Cold,
    Scan,
}

/// Run `load` on every shard at once; returns operations per second.
async fn trial(store: &Arc<Store>, load: Load, keys: u64, ops: u64, seed: u64) -> f64 {
    let shards = store.shard_count();
    let t0 = Instant::now();
    let mut jobs = Vec::new();
    for shard in 0..shards {
        let store = store.clone();
        jobs.push(tokio::spawn(async move {
            store
                .run(shard as u16, move |ctx| {
                    let mut r = seed ^ (shard as u64) << 32;
                    let mut done = 0u64;
                    match load {
                        Load::Hot | Load::Cold => {
                            let span = if matches!(load, Load::Hot) {
                                1_000
                            } else {
                                keys
                            };
                            for _ in 0..ops {
                                r = mix(r);
                                let k = key(r % span);
                                std::hint::black_box(ctx.db.get(&ctx.data, &k).is_ok());
                                done += 1;
                            }
                        }
                        Load::Scan => {
                            for _ in 0..ops / 10 {
                                r = mix(r);
                                let txn = ctx.db.begin();
                                let mut it = txn.new_iterator(&ctx.data);
                                it.seek(&key(r % keys));
                                let mut n = 0;
                                while it.valid() && n < 100 {
                                    std::hint::black_box(it.key());
                                    it.next();
                                    n += 1;
                                }
                                done += 1;
                            }
                        }
                    }
                    done
                })
                .await
        }));
    }
    let mut total = 0;
    for j in jobs {
        total += j.await.unwrap();
    }
    total as f64 / t0.elapsed().as_secs_f64()
}

fn p50(v: &mut [f64]) -> f64 {
    v.sort_by(|a, b| a.partial_cmp(b).unwrap());
    v[v.len() / 2]
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore]
async fn read_profiling_overhead() {
    let shard_sets: Vec<usize> = std::env::var("RP_BENCH_SHARDS")
        .unwrap_or_else(|_| "2 8 16".into())
        .split_whitespace()
        .map(|s| s.parse().unwrap())
        .collect();
    let trials = env_u64("RP_BENCH_TRIALS", 5);
    let keys = env_u64("RP_BENCH_KEYS", 400_000);
    let ops = env_u64("RP_BENCH_OPS", 200_000);
    println!(
        "{:<6} {:<5} {:>12} {:>21} {:>12} {:>21} {:>8}",
        "shards", "load", "off p50/s", "off spread", "on p50/s", "on spread", "delta"
    );
    for shards in shard_sets {
        let dir = tempfile::tempdir().unwrap();
        let store = open(dir.path(), shards);
        // ~100 B values, flushed in chunks so the data spans several tables
        // and many times the 8 MiB block cache.
        let value = vec![b'v'; 100];
        for i in 0..keys {
            store
                .db
                .put(&store.data, &key(i), &value, Duration::ZERO)
                .unwrap();
            if (i + 1) % 100_000 == 0 {
                store.db.flush_memtable(&store.data).unwrap();
            }
        }
        store.db.flush_memtable(&store.data).unwrap();
        // Let compaction settle so it does not run under one arm only.
        tokio::time::sleep(Duration::from_secs(3)).await;
        for load in [Load::Hot, Load::Cold, Load::Scan] {
            // Warm-up, both arms.
            trial(&store, load, keys, ops / 4, 1).await;
            let (mut off, mut on) = (Vec::new(), Vec::new());
            for t in 0..trials {
                let order = if t % 2 == 0 {
                    [false, true]
                } else {
                    [true, false]
                };
                for arm in order {
                    store.db.enable_read_profiling(arm);
                    let rate = trial(&store, load, keys, ops, 100 + t).await;
                    store.db.enable_read_profiling(false);
                    if arm {
                        on.push(rate)
                    } else {
                        off.push(rate)
                    }
                }
            }
            let spread = |v: &[f64]| {
                let lo = v.iter().cloned().fold(f64::INFINITY, f64::min);
                let hi = v.iter().cloned().fold(0.0, f64::max);
                format!("{lo:.0}..{hi:.0}")
            };
            let (so, sn) = (spread(&off), spread(&on));
            let (po, pn) = (p50(&mut off), p50(&mut on));
            println!(
                "{:<6} {:<5} {:>12.0} {:>21} {:>12.0} {:>21} {:>7.1}%",
                shards,
                format!("{load:?}").to_lowercase(),
                po,
                so,
                pn,
                sn,
                (pn - po) / po * 100.0
            );
        }
        let _ = store.close(Duration::from_secs(30));
    }
}
