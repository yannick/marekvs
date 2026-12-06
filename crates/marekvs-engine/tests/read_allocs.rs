//! Heap allocations on the point-read path (plan 06, "get_into on the hot read
//! path").
//!
//! The binary installs a counting global allocator, so allocation counts are
//! asserted rather than assumed. Two counters:
//!
//! * a thread-local one, read inside a `run_key` closure. The closure runs on
//!   the shard thread and nothing else runs there while it does, so the count
//!   is exact: the store helper plus whatever ondaDB allocates for the read.
//! * a process-wide one, for a whole command through `Engine::dispatch`. That
//!   path crosses the tokio thread and a shard thread, so other threads can add
//!   noise; the minimum over many runs filters it out.
//!
//! The bounds are upper bounds: an ondaDB release that allocates less must not
//! fail this test, one that allocates more should be looked at. Run with
//! `--nocapture` to see the table.
//!
//! The ignored `read_path_bench` at the bottom times the same commands; run it
//! in release:
//!
//! ```text
//! cargo test --release -p marekvs-engine --test read_allocs -- --ignored --nocapture
//! ```

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use marekvs_core::envelope::head;
use marekvs_core::ikey;
use marekvs_engine::cmd::{generic, hash, string as string_cmd};
use marekvs_engine::reply::Reply;
use marekvs_engine::store::{self, ShardCtx, Store, StoreConfig};
use marekvs_engine::{Engine, Session};
use marekvs_resp::ReplyBuf;
use ondadb::SyncMode;

struct Counting;

thread_local! {
    static ALLOCS: Cell<u64> = const { Cell::new(0) };
}
static GLOBAL_ALLOCS: AtomicU64 = AtomicU64::new(0);

fn bump() {
    // `try_with`: the allocator also runs while thread locals are torn down.
    let _ = ALLOCS.try_with(|c| c.set(c.get() + 1));
    GLOBAL_ALLOCS.fetch_add(1, Ordering::Relaxed);
}

unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        bump();
        unsafe { System.alloc(layout) }
    }
    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        bump();
        unsafe { System.alloc_zeroed(layout) }
    }
    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) }
    }
    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        bump();
        unsafe { System.realloc(ptr, layout, new_size) }
    }
}

#[global_allocator]
static GLOBAL: Counting = Counting;

fn local_allocs() -> u64 {
    ALLOCS.with(Cell::get)
}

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

/// Allocations of the second of two calls of `f` on `key`'s shard thread. The
/// first call warms the block cache and any reusable buffer, so the second is
/// the steady state a hot key sees.
async fn shard_allocs<T: 'static>(
    store: &Arc<Store>,
    key: &[u8],
    f: impl Fn(&ShardCtx) -> T + Send + 'static,
) -> u64 {
    store
        .run_key(key, move |ctx| {
            std::hint::black_box(f(ctx));
            let before = local_allocs();
            let r = f(ctx);
            let n = local_allocs() - before;
            std::hint::black_box(r);
            n
        })
        .await
}

/// Process-wide allocations of one command through `Engine::dispatch`, the
/// minimum over `runs` (other threads only ever add to a run's count). The
/// reply buffer is drained after every command the way the server drains it.
async fn dispatch_allocs(e: &Arc<Engine>, args: &[Vec<u8>], runs: usize) -> u64 {
    let (tx, _rx) = tokio::sync::mpsc::unbounded_channel();
    let mut sess = Session::new(1, tx);
    let mut out = ReplyBuf::new(false);
    let mut best = u64::MAX;
    for _ in 0..runs {
        let cmd = args.to_vec();
        let before = GLOBAL_ALLOCS.load(Ordering::Relaxed);
        e.dispatch(&mut sess, cmd, &mut out).await;
        flush(&mut out);
        let n = GLOBAL_ALLOCS.load(Ordering::Relaxed) - before;
        best = best.min(n);
    }
    best
}

/// What `serve_client` does with the reply buffer after writing it out.
fn flush(out: &mut ReplyBuf) {
    std::hint::black_box(out.as_slice());
    out.reset(marekvs_resp::REPLY_RETAIN_BYTES);
}

async fn flush_memtable(store: &Arc<Store>) {
    for shard in 0..store.shard_count() {
        store
            .run(shard as u16, |ctx| {
                ctx.db.flush_memtable(&ctx.data).unwrap();
            })
            .await;
    }
}

/// Keys and values every measurement reads. `_100` values sit inline in the
/// klog once flushed; `_1k` values are past the 512-byte vlog threshold.
async fn load(e: &Arc<Engine>) {
    for (key, len) in [(&b"s100"[..], 100usize), (b"s1k", 1024)] {
        let v = vec![b'x'; len];
        string_cmd::set(e, &a(&[b"SET", key, &v])).await;
    }
    for (key, len) in [(&b"h100"[..], 100usize), (b"h1k", 1024)] {
        let v = vec![b'y'; len];
        hash::hset(e, &a(&[b"HSET", key, b"f", &v]), false).await;
    }
}

/// One row of the table: what was read, where it lived, and its count.
struct Row {
    what: &'static str,
    tier: &'static str,
    got: u64,
    max: u64,
}

async fn measure(e: &Arc<Engine>, tier: &'static str, max: &[u64; 14]) -> Vec<Row> {
    let s = &e.store;
    let mut rows = Vec::new();
    let mut push = |what: &'static str, got: u64| {
        let i = rows.len();
        rows.push(Row {
            what,
            tier,
            got,
            max: max[i],
        });
    };
    for (what, key) in [("read_lww 100 B", &b"s100"[..]), ("read_lww 1 KiB", b"s1k")] {
        let ik = ikey::string_key(key);
        push(
            what,
            shard_allocs(s, key, move |ctx| store::read_lww(ctx, &ik, 0)).await,
        );
    }
    for (what, key) in [("get_head hash", &b"h100"[..])] {
        let k = key.to_vec();
        push(
            what,
            shard_allocs(s, key, move |ctx| store::get_head(ctx, &k)).await,
        );
    }
    for (what, key) in [("check_type hash", &b"h100"[..])] {
        let k = key.to_vec();
        push(
            what,
            shard_allocs(s, key, move |ctx| {
                store::check_type(ctx, &k, head::CTYPE_HASH)
            })
            .await,
        );
    }
    for (what, key) in [("check_type string", &b"s100"[..])] {
        let k = key.to_vec();
        push(
            what,
            shard_allocs(s, key, move |ctx| store::check_type(ctx, &k, b's')).await,
        );
    }
    for (what, key) in [
        ("read_element 100 B", &b"h100"[..]),
        ("read_element 1 KiB", b"h1k"),
    ] {
        let ik = ikey::hash_field_key(key, b"f");
        push(
            what,
            shard_allocs(s, key, move |ctx| store::read_element(ctx, &ik, 0)).await,
        );
    }
    for (what, key) in [("key_type string", &b"s100"[..])] {
        let k = key.to_vec();
        push(
            what,
            shard_allocs(s, key, move |ctx| store::key_type(ctx, &k)).await,
        );
    }
    {
        // Four hits of one key: a batch has no per-key allocations of its own
        // beyond the results.
        let ik = ikey::string_key(b"s100");
        push(
            "read_lww_batch 4 x 100 B",
            shard_allocs(s, b"s100", move |ctx| {
                store::read_lww_batch(ctx, &[ik.clone(), ik.clone(), ik.clone(), ik.clone()], 0)
            })
            .await,
        );
    }
    let cmds: [(&'static str, Vec<Vec<u8>>); 5] = [
        ("GET 100 B (dispatch)", a(&[b"GET", b"s100"])),
        ("GET 1 KiB (dispatch)", a(&[b"GET", b"s1k"])),
        ("STRLEN (dispatch)", a(&[b"STRLEN", b"s100"])),
        ("EXISTS (dispatch)", a(&[b"EXISTS", b"s100"])),
        ("HGET 100 B (dispatch)", a(&[b"HGET", b"h100", b"f"])),
    ];
    for (what, args) in cmds {
        push(what, dispatch_allocs(e, &args, 200).await);
    }
    rows
}

/// The dispatch rows drain the reply buffer the way the server does
/// (`as_slice`, then `reset`), so they include the buffer's regrowth when the
/// server does.
///
/// Upper bounds, in the order `measure` pushes its rows. The memtable counts
/// include one allocation per memtable probe inside ondaDB (the crossbeam
/// memtable builds an owned probe key); the 1 KiB flushed counts include the
/// vlog frame ondaDB allocates for a separated value.
// `was` is the count before plan 06 (ondaDB `get` plus a payload copy).
#[rustfmt::skip]
const MEMTABLE_MAX: [u64; 14] = [
    2, 2,   // read_lww 100 B, 1 KiB          was 3, 3
    2,      // get_head                        was 3
    4, 2,   // check_type hash, string         was 5, 2
    4, 4,   // read_element 100 B, 1 KiB       was 5, 5
    2,      // key_type                        was 3
    15,     // read_lww_batch 4 keys           was 22
    8, 8,   // GET 100 B, 1 KiB                was 12, 12
    7, 7,   // STRLEN, EXISTS                  was 10, 9
    15,     // HGET                            was 20
];
#[rustfmt::skip]
const FLUSHED_MAX: [u64; 14] = [
    1, 4,   // was 2, 5
    1,      // was 2
    3, 2,   // was 4, 2
    3, 6,   // was 4, 7
    1,      // was 2
    11,     // was 18
    7, 10,  // was 11, 14
    6, 6,   // was 9, 8
    13,     // was 18
];

#[tokio::test]
async fn point_read_allocations_stay_within_bounds() {
    let (_d, e) = engine();
    load(&e).await;

    let mut rows = measure(&e, "memtable", &MEMTABLE_MAX).await;
    flush_memtable(&e.store).await;
    rows.extend(measure(&e, "flushed", &FLUSHED_MAX).await);

    println!("{:<24} {:<9} {:>6} {:>6}", "read", "tier", "allocs", "max");
    for r in &rows {
        println!("{:<24} {:<9} {:>6} {:>6}", r.what, r.tier, r.got, r.max);
    }
    for r in &rows {
        assert!(
            r.got <= r.max,
            "{} ({}): {} allocations, bound {}",
            r.what,
            r.tier,
            r.got,
            r.max
        );
    }
}

/// GET still returns the value after the measurements above: a sanity check
/// that the counting allocator does not change behaviour.
#[tokio::test]
async fn counted_reads_still_return_values() {
    let (_d, e) = engine();
    load(&e).await;
    let r = string_cmd::get(&e, &a(&[b"GET", b"s100"])).await;
    assert!(matches!(r, Reply::Bulk(v) if v == vec![b'x'; 100]));
    let r = generic::exists(&e, &a(&[b"EXISTS", b"s100", b"h100", b"nope"])).await;
    assert!(matches!(r, Reply::Int(2)));
}

/// Time GET, STRLEN, EXISTS and HGET through `Engine::dispatch`, without a
/// socket, at 100 B, 1 KiB and 64 KiB values, memtable-resident and flushed
/// with a warm block cache. One simulated connection issues the commands one
/// after another, so each includes a shard round trip.
///
/// Ignored by default: it is a measurement, not an assertion. Run it in
/// release (see the module docs). `MAREKVS_BENCH_ITERS` overrides the
/// per-arm iteration count (default 100000; a 64 KiB arm runs a tenth).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore]
async fn read_path_bench() {
    let iters: usize = std::env::var("MAREKVS_BENCH_ITERS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(100_000);
    let (_d, e) = engine();
    let sizes: [(&str, usize); 3] = [("100B", 100), ("1KiB", 1024), ("64KiB", 64 * 1024)];
    for (name, len) in sizes {
        let v = vec![b'v'; len];
        let sk = format!("s:{name}").into_bytes();
        let hk = format!("h:{name}").into_bytes();
        string_cmd::set(&e, &a(&[b"SET", &sk, &v])).await;
        hash::hset(&e, &a(&[b"HSET", &hk, b"f", &v]), false).await;
    }
    println!(
        "{:<8} {:<6} {:<9} {:>10} {:>12}",
        "cmd", "size", "tier", "ns/op", "allocs/op"
    );
    for tier in ["memtable", "flushed"] {
        if tier == "flushed" {
            flush_memtable(&e.store).await;
        }
        for (name, len) in sizes {
            let sk = format!("s:{name}").into_bytes();
            let hk = format!("h:{name}").into_bytes();
            let n = if len > 4096 { iters / 10 } else { iters };
            let arms: [(&str, Vec<Vec<u8>>); 4] = [
                ("GET", vec![b"GET".to_vec(), sk.clone()]),
                ("STRLEN", vec![b"STRLEN".to_vec(), sk.clone()]),
                ("EXISTS", vec![b"EXISTS".to_vec(), sk.clone()]),
                ("HGET", vec![b"HGET".to_vec(), hk.clone(), b"f".to_vec()]),
            ];
            for (cmd, args) in arms {
                let (tx, _rx) = tokio::sync::mpsc::unbounded_channel();
                let mut sess = Session::new(1, tx);
                let mut out = ReplyBuf::new(false);
                for _ in 0..n / 10 {
                    e.dispatch(&mut sess, args.clone(), &mut out).await;
                    flush(&mut out);
                }
                let a0 = GLOBAL_ALLOCS.load(Ordering::Relaxed);
                let t0 = std::time::Instant::now();
                for _ in 0..n {
                    e.dispatch(&mut sess, args.clone(), &mut out).await;
                    flush(&mut out);
                }
                let dt = t0.elapsed();
                let allocs = GLOBAL_ALLOCS.load(Ordering::Relaxed) - a0;
                println!(
                    "{:<8} {:<6} {:<9} {:>10.0} {:>12.1}",
                    cmd,
                    name,
                    tier,
                    dt.as_nanos() as f64 / n as f64,
                    allocs as f64 / n as f64
                );
            }
        }
    }
}

/// The store read helpers alone, timed in a loop inside one shard job: no
/// shard round trip, no reply, so the difference between two builds is the
/// read path itself. Ignored by default, like `read_path_bench`.
#[tokio::test]
#[ignore]
async fn shard_read_bench() {
    let iters: usize = std::env::var("MAREKVS_BENCH_ITERS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(100_000)
        * 10;
    let (_d, e) = engine();
    let sizes: [(&str, usize); 3] = [("100B", 100), ("1KiB", 1024), ("64KiB", 64 * 1024)];
    for (name, len) in sizes {
        let v = vec![b'v'; len];
        let sk = format!("s:{name}").into_bytes();
        let hk = format!("h:{name}").into_bytes();
        string_cmd::set(&e, &a(&[b"SET", &sk, &v])).await;
        hash::hset(&e, &a(&[b"HSET", &hk, b"f", &v]), false).await;
    }
    println!(
        "{:<12} {:<6} {:<9} {:>8}",
        "helper", "size", "tier", "ns/op"
    );
    for tier in ["memtable", "flushed"] {
        if tier == "flushed" {
            flush_memtable(&e.store).await;
        }
        for (name, len) in sizes {
            let n = if len > 4096 { iters / 10 } else { iters };
            let sk = format!("s:{name}").into_bytes();
            let hk = format!("h:{name}").into_bytes();
            type Helper = Box<dyn Fn(&ShardCtx) + Send>;
            let arms: Vec<(&str, &[u8], Helper)> = vec![
                ("read_lww", &sk, {
                    let ik = ikey::string_key(&sk);
                    Box::new(move |ctx| {
                        std::hint::black_box(store::read_lww(ctx, &ik, 0));
                    })
                }),
                ("read_element", &hk, {
                    let ik = ikey::hash_field_key(&hk, b"f");
                    Box::new(move |ctx| {
                        std::hint::black_box(store::read_element(ctx, &ik, 0));
                    })
                }),
                ("check_type", &hk, {
                    let k = hk.clone();
                    Box::new(move |ctx| {
                        let _ = std::hint::black_box(store::check_type(ctx, &k, head::CTYPE_HASH));
                    })
                }),
                ("key_type", &sk, {
                    let k = sk.clone();
                    Box::new(move |ctx| {
                        std::hint::black_box(store::key_type(ctx, &k));
                    })
                }),
            ];
            for (helper, key, f) in arms {
                let ns = e
                    .store
                    .run_key(key, move |ctx| {
                        for _ in 0..n / 10 {
                            f(ctx);
                        }
                        let t0 = std::time::Instant::now();
                        for _ in 0..n {
                            f(ctx);
                        }
                        t0.elapsed().as_nanos() as f64 / n as f64
                    })
                    .await;
                println!("{helper:<12} {name:<6} {tier:<9} {ns:>8.0}");
            }
        }
    }
}
