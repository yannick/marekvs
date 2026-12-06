//! Compression-layout benchmark (plan 07 step 3). Ignored by default; run with
//!
//! ```text
//! COMP_BENCH_MIB=1024 COMP_BENCH_REPS=3 \
//!   cargo test --release -p marekvs-engine --test compression_bench -- --ignored --nocapture
//! ```
//!
//! For each repetition, corpus and arm (arm order rotates per repetition) it
//! loads a fresh store at the storage layer in 128-record transactions (the
//! shape of `put_many_lww`) with marekvs's real internal keys and envelopes,
//! waits for compaction to go quiet, and reports:
//!
//! - on-disk bytes after the drain and the per-level layout (to confirm the
//!   data reached L2, where the graduated layouts switch to Zstd);
//! - load rate (MiB/s of logical key+value bytes) and drain time;
//! - process CPU seconds (user + system, all threads: load, flush and
//!   compaction) per GiB ingested;
//! - write amplification: bytes the process wrote (macOS `proc_pid_rusage`;
//!   0 elsewhere) over logical bytes;
//! - point-read rate and p50/p99 over `COMP_BENCH_READS` uniform random keys
//!   on `COMP_BENCH_THREADS` threads, after a reopen, twice with the same
//!   keys: `miss` (fresh block cache, the data set is far larger than the
//!   keys read, so nearly every klog block is a miss) and `warm` (the same
//!   keys again, block cache sized above the data set), plus read CPU per op.
//!
//! The OS page cache is NOT dropped (that needs root on macOS), so `miss`
//! measures block decode cost — decompression and parse — on a block-cache
//! miss, not device latency. A real cold read adds I/O, where the smaller
//! Zstd files are at an advantage; this harness cannot show that.
//!
//! Variables: `COMP_BENCH_ARMS` (space separated, default
//! `lz4 graduated lz4,lz4,zstd zstd none`), `COMP_BENCH_CORPORA` (default
//! `json vlog hash random`), `COMP_BENCH_MIB` (logical MiB per run, default
//! 512), `COMP_BENCH_REPS` (default 1), `COMP_BENCH_READS` (default 200000),
//! `COMP_BENCH_THREADS` (default 4), `COMP_BENCH_DIR` (parent of the data
//! directories; default the system temp dir). Each run's directory is deleted
//! before the next starts.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use marekvs_core::envelope::{Envelope, RecordType};
use marekvs_core::ikey;
use marekvs_engine::store::{Store, StoreConfig};

fn env_or(name: &str, default: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| default.to_string())
}

fn env_u64(name: &str, default: u64) -> u64 {
    std::env::var(name)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

fn open(dir: &Path, arm: &str, block_cache: u64) -> Arc<Store> {
    // One test in this binary, so setting the process environment is safe.
    std::env::set_var("MAREKVS_COMPRESSION", arm);
    std::env::set_var("MAREKVS_BLOCK_CACHE_BYTES", block_cache.to_string());
    let s = Store::open(&StoreConfig {
        data_dir: dir.to_string_lossy().into_owned(),
        node_id: 1,
        shard_threads: 4,
        sync_mode: ondadb::SyncMode::Interval,
    })
    .unwrap();
    std::env::remove_var("MAREKVS_COMPRESSION");
    std::env::remove_var("MAREKVS_BLOCK_CACHE_BYTES");
    s
}

// ---------------------------------------------------------------- corpora

/// SplitMix64: deterministic, cheap, good enough for corpus generation.
fn mix(mut x: u64) -> u64 {
    x = x.wrapping_add(0x9E37_79B9_7F4A_7C15);
    x = (x ^ (x >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    x ^ (x >> 31)
}

struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = mix(self.0);
        self.0
    }
    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
    /// Skewed index in `0..n`: small indices are much more likely, roughly
    /// like word frequencies in text.
    fn skewed(&mut self, n: u64) -> u64 {
        let u = (self.next() >> 11) as f64 / (1u64 << 53) as f64;
        ((u * u * u) * n as f64) as u64
    }
}

/// A fixed vocabulary of 4096 pseudo-words, 3 to 10 letters.
fn vocabulary() -> Vec<String> {
    let mut r = Rng(42);
    (0..4096)
        .map(|_| {
            let len = 3 + r.below(8) as usize;
            (0..len)
                .map(|_| (b'a' + r.below(26) as u8) as char)
                .collect()
        })
        .collect()
}

#[derive(Clone, Copy, Debug)]
enum Corpus {
    /// 150-250 B JSON-shaped string values: klog blocks only.
    Json,
    /// 1-4 KiB compressible text: the vlog path, per-value compression.
    Vlog,
    /// Hashes of 200 short fields with small values: key-redundant.
    Hash,
    /// 256-1024 B random bytes: the negative control.
    Random,
}

impl Corpus {
    fn parse(s: &str) -> Corpus {
        match s {
            "json" => Corpus::Json,
            "vlog" => Corpus::Vlog,
            "hash" => Corpus::Hash,
            "random" => Corpus::Random,
            _ => panic!("unknown corpus {s}"),
        }
    }
}

struct Gen {
    corpus: Corpus,
    words: Vec<String>,
}

const HASH_FIELDS: u64 = 200;

impl Gen {
    fn words(&self, r: &mut Rng, out: &mut String, n: usize) {
        for i in 0..n {
            if i > 0 {
                out.push(' ');
            }
            out.push_str(&self.words[r.skewed(self.words.len() as u64) as usize]);
        }
    }

    /// Internal key and payload of record `i`.
    fn record(&self, i: u64) -> (Vec<u8>, Vec<u8>) {
        let mut r = Rng(i ^ 0xC0FF_EE00);
        match self.corpus {
            Corpus::Json => {
                let target = 150 + r.below(101) as usize;
                let mut s = format!(
                    "{{\"id\":{i},\"user\":\"{}\",\"email\":\"{}@{}.com\",\"age\":{},\
                     \"active\":{},\"score\":{}.{:02},\"tags\":[",
                    self.words[r.skewed(4096) as usize],
                    self.words[r.skewed(4096) as usize],
                    self.words[r.below(32) as usize],
                    18 + r.below(60),
                    r.below(2) == 0,
                    r.below(1000),
                    r.below(100),
                );
                for t in 0..3 {
                    if t > 0 {
                        s.push(',');
                    }
                    s.push('"');
                    s.push_str(&self.words[r.skewed(64) as usize]);
                    s.push('"');
                }
                s.push_str("],\"bio\":\"");
                while s.len() < target {
                    self.words(&mut r, &mut s, 1);
                    s.push(' ');
                }
                s.truncate(target - 2);
                s.push_str("\"}");
                let k = ikey::string_key(format!("user:{i:010}").as_bytes());
                (k, s.into_bytes())
            }
            Corpus::Vlog => {
                let target = 1024 + r.below(3073) as usize;
                let mut s = String::with_capacity(target + 16);
                while s.len() < target {
                    s.push_str(&format!(
                        "{} [{}] {}: ",
                        1_700_000_000 + r.below(10_000_000),
                        ["INFO", "WARN", "DEBUG", "ERROR"][r.below(4) as usize],
                        self.words[r.below(48) as usize]
                    ));
                    let n = 4 + r.below(12) as usize;
                    self.words(&mut r, &mut s, n);
                    s.push('\n');
                }
                s.truncate(target);
                let k = ikey::string_key(format!("doc:{i:010}").as_bytes());
                (k, s.into_bytes())
            }
            Corpus::Hash => {
                let h = i / HASH_FIELDS;
                let f = i % HASH_FIELDS;
                let field = format!("attr_{}_{f:03}", self.words[(f % 37) as usize]);
                let v = match f % 4 {
                    0 => r.below(100_000).to_string(),
                    1 => self.words[r.skewed(4096) as usize].clone(),
                    2 => format!("{}", r.below(2) == 0),
                    _ => format!("2026-{:02}-{:02}", 1 + r.below(12), 1 + r.below(28)),
                };
                let k =
                    ikey::hash_field_key(format!("session:{h:08}").as_bytes(), field.as_bytes());
                (k, v.into_bytes())
            }
            Corpus::Random => {
                let len = 256 + r.below(769) as usize;
                let mut v = Vec::with_capacity(len + 8);
                while v.len() < len {
                    v.extend_from_slice(&r.next().to_le_bytes());
                }
                v.truncate(len);
                let k = ikey::string_key(format!("blob:{i:010}").as_bytes());
                (k, v)
            }
        }
    }

    fn rtype(&self) -> RecordType {
        match self.corpus {
            Corpus::Hash => RecordType::HashField,
            _ => RecordType::String,
        }
    }
}

// ---------------------------------------------------------------- process stats

fn cpu_secs() -> f64 {
    let mut ru: libc::rusage = unsafe { std::mem::zeroed() };
    unsafe { libc::getrusage(libc::RUSAGE_SELF, &mut ru) };
    let t = |tv: libc::timeval| tv.tv_sec as f64 + tv.tv_usec as f64 / 1e6;
    t(ru.ru_utime) + t(ru.ru_stime)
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

fn dir_bytes(dir: &Path) -> u64 {
    let mut total = 0;
    let mut stack = vec![dir.to_path_buf()];
    while let Some(d) = stack.pop() {
        let Ok(entries) = std::fs::read_dir(&d) else {
            continue;
        };
        for e in entries.flatten() {
            let Ok(ft) = e.file_type() else { continue };
            if ft.is_dir() {
                stack.push(e.path());
            } else if let Ok(m) = e.metadata() {
                total += m.len();
            }
        }
    }
    total
}

// ---------------------------------------------------------------- phases

struct Load {
    records: u64,
    logical: u64,
    load_s: f64,
    drain_s: f64,
    cpu_s: f64,
    written: u64,
}

/// Records per load transaction, like an MSET (`put_many_lww`). Single puts
/// are bound by per-commit overhead at a few MiB/s, which hides the codec.
const BATCH: u64 = 128;

fn load(store: &Arc<Store>, gen: &Arc<Gen>, target: u64, threads: u64) -> Load {
    // Records are numbered; thread t writes every `threads`-th one. marekvs
    // keys hash to a partition prefix, so insertion order is random over the
    // key space either way.
    let avg = {
        let n = 2000;
        (0..n)
            .map(|i| {
                let (k, v) = gen.record(i);
                (k.len() + v.len() + 20) as u64
            })
            .sum::<u64>()
            / n
    };
    let records = target / avg;
    let cpu0 = cpu_secs();
    let w0 = process_bytes_written();
    let t0 = Instant::now();
    let logical: u64 = (0..threads)
        .map(|t| {
            let store = store.clone();
            let gen = gen.clone();
            std::thread::spawn(move || {
                let mut bytes = 0u64;
                let mut i = t;
                let mut hlc = 1u64 << 40;
                while i < records {
                    let mut txn = store.db.begin();
                    for _ in 0..BATCH {
                        if i >= records {
                            break;
                        }
                        let (k, payload) = gen.record(i);
                        hlc += 1;
                        let v = Envelope::new(gen.rtype(), hlc, 1).encode_with(&payload);
                        bytes += (k.len() + v.len()) as u64;
                        txn.put(&store.data, &k, &v, Duration::ZERO).unwrap();
                        i += threads;
                    }
                    txn.commit().unwrap();
                }
                bytes
            })
        })
        .collect::<Vec<_>>()
        .into_iter()
        .map(|h| h.join().unwrap())
        .sum();
    let load_s = t0.elapsed().as_secs_f64();
    let t1 = Instant::now();
    store.db.flush_memtable(&store.data).unwrap();
    let mut quiet = 0;
    while quiet < 4 {
        std::thread::sleep(Duration::from_millis(250));
        let s = store.data.stats();
        if s.compaction_debt == 0 && s.memtable_entries == 0 {
            quiet += 1;
        } else {
            quiet = 0;
        }
    }
    Load {
        records,
        logical,
        load_s,
        drain_s: t1.elapsed().as_secs_f64() - 1.0,
        cpu_s: cpu_secs() - cpu0,
        written: process_bytes_written() - w0,
    }
}

struct Reads {
    ops_s: f64,
    p50_us: f64,
    p99_us: f64,
    cpu_us_per_op: f64,
}

fn read_pass(store: &Arc<Store>, gen: &Arc<Gen>, keys: &Arc<Vec<u64>>, threads: u64) -> Reads {
    let cpu0 = cpu_secs();
    let t0 = Instant::now();
    let mut lat: Vec<u32> = (0..threads)
        .map(|t| {
            let store = store.clone();
            let gen = gen.clone();
            let keys = keys.clone();
            std::thread::spawn(move || {
                let mut lat = Vec::with_capacity(keys.len() / threads as usize + 1);
                for &i in keys.iter().skip(t as usize).step_by(threads as usize) {
                    let (k, _) = gen.record(i);
                    let s = Instant::now();
                    let v = store.db.get(&store.data, &k).unwrap();
                    lat.push(s.elapsed().as_nanos() as u32);
                    std::hint::black_box(v);
                }
                lat
            })
        })
        .collect::<Vec<_>>()
        .into_iter()
        .flat_map(|h| h.join().unwrap())
        .collect();
    let wall = t0.elapsed().as_secs_f64();
    let cpu = cpu_secs() - cpu0;
    lat.sort_unstable();
    let pct = |p: f64| lat[((lat.len() as f64 * p) as usize).min(lat.len() - 1)] as f64 / 1e3;
    Reads {
        ops_s: lat.len() as f64 / wall,
        p50_us: pct(0.50),
        p99_us: pct(0.99),
        cpu_us_per_op: cpu * 1e6 / lat.len() as f64,
    }
}

fn run(parent: &Path, corpus: Corpus, arm: &str, rep: u64, gen: &Arc<Gen>) {
    let target = env_u64("COMP_BENCH_MIB", 512) << 20;
    let threads = env_u64("COMP_BENCH_THREADS", 4);
    let n_reads = env_u64("COMP_BENCH_READS", 200_000);
    let dir: PathBuf = parent.join(format!("comp-bench-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();

    let store = open(&dir, arm, 64 << 20);
    let l = load(&store, gen, target, threads);
    let levels = store.data.stats().levels;
    drop(store);
    let disk = dir_bytes(&dir);

    // Read phase: a reopen, block cache well above the decompressed data set.
    let store = open(&dir, arm, (l.logical * 2).max(256 << 20));
    let mut r = Rng(0xBEEF ^ rep);
    let keys: Arc<Vec<u64>> = Arc::new((0..n_reads).map(|_| r.below(l.records)).collect());
    let miss = read_pass(&store, gen, &keys, threads);
    let warm = read_pass(&store, gen, &keys, threads);
    drop(store);
    let _ = std::fs::remove_dir_all(&dir);

    let gib = l.logical as f64 / (1u64 << 30) as f64;
    let lv: Vec<String> = levels
        .iter()
        .enumerate()
        .filter(|(_, (n, _))| *n > 0)
        .map(|(i, (n, b))| format!("L{i}:{n}f/{}M", b >> 20))
        .collect();
    // CSV, one line per run; grep for "csv," to collect.
    println!(
        "csv,{rep},{corpus:?},{arm},{},{},{disk},{:.1},{:.1},{:.1},{:.2},{:.0},{:.1},{:.1},{:.2},{:.0},{:.1},{:.1},{:.2},{}",
        l.records,
        l.logical,
        l.logical as f64 / (1 << 20) as f64 / l.load_s,
        l.drain_s,
        l.cpu_s / gib,
        if l.written == 0 { 0.0 } else { l.written as f64 / l.logical as f64 },
        miss.ops_s,
        miss.p50_us,
        miss.p99_us,
        miss.cpu_us_per_op,
        warm.ops_s,
        warm.p50_us,
        warm.p99_us,
        warm.cpu_us_per_op,
        lv.join(" "),
    );
}

#[test]
#[ignore = "benchmark; see the module docs"]
fn compression_layouts() {
    let arms: Vec<String> = env_or("COMP_BENCH_ARMS", "lz4 graduated lz4,lz4,zstd zstd none")
        .split_whitespace()
        .map(str::to_string)
        .collect();
    let corpora: Vec<Corpus> = env_or("COMP_BENCH_CORPORA", "json vlog hash random")
        .split_whitespace()
        .map(Corpus::parse)
        .collect();
    let reps = env_u64("COMP_BENCH_REPS", 1);
    let parent = PathBuf::from(env_or(
        "COMP_BENCH_DIR",
        &std::env::temp_dir().to_string_lossy(),
    ));
    let words = vocabulary();
    println!(
        "csv,rep,corpus,arm,records,logical_bytes,disk_bytes,load_mib_s,drain_s,cpu_s_per_gib,\
         write_amp,miss_ops_s,miss_p50_us,miss_p99_us,miss_cpu_us_op,warm_ops_s,warm_p50_us,\
         warm_p99_us,warm_cpu_us_op,levels"
    );
    for rep in 0..reps {
        for &corpus in &corpora {
            let gen = Arc::new(Gen {
                corpus,
                words: words.clone(),
            });
            // Rotate the arm order each repetition so no arm always runs
            // first (cold machine) or last (warm, fragmented page cache).
            for k in 0..arms.len() {
                let arm = &arms[(k + rep as usize) % arms.len()];
                run(&parent, corpus, arm, rep, &gen);
            }
        }
    }
}
