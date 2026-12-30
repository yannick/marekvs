//! Reply bytes of the point-read commands, and the shard scratch buffer they
//! share (plan 06).
//!
//! `reply_transcript` runs a fixed matrix of read commands over keys in every
//! state a read can find (plain, counter, large, expired, deleted, wrong type,
//! missing), in RESP2 and RESP3, on their own, inside MULTI/EXEC and from
//! Lua, and checks the exact reply bytes. Commands alternate between a large
//! and a small value so a scratch buffer that kept bytes from one read would
//! show them in the next reply.
//!
//! `MAREKVS_REPLY_DUMP=<path>` also writes the whole transcript to a file, so
//! two builds can be compared byte for byte.

use std::fmt::Write as _;
use std::sync::Arc;

use marekvs_core::envelope::{Envelope, RecordType};
use marekvs_engine::store::{self, put_raw, Store, StoreConfig, SCRATCH_RETAIN_BYTES};
use marekvs_engine::{Engine, Session};
use marekvs_resp::ReplyBuf;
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

/// A large value: past the scratch retention cap, and patterned so a stray
/// byte of it is recognisable.
fn big() -> Vec<u8> {
    (0..SCRATCH_RETAIN_BYTES + 4096)
        .map(|i| b'A' + (i % 26) as u8)
        .collect()
}

/// A value under the cap but longer than the small ones.
fn medium() -> Vec<u8> {
    vec![b'm'; 700]
}

async fn run(e: &Arc<Engine>, sess: &mut Session, args: Vec<Vec<u8>>) -> Vec<u8> {
    let mut out = ReplyBuf::new(sess.resp3);
    e.dispatch(sess, args, &mut out).await;
    out.take()
}

async fn load(e: &Arc<Engine>) {
    let (tx, _rx) = tokio::sync::mpsc::unbounded_channel();
    let mut s = Session::new(9, tx);
    let big = big();
    let medium = medium();
    for cmd in [
        a(&[b"SET", b"big", &big]),
        a(&[b"SET", b"med", &medium]),
        a(&[b"SET", b"small", b"hi"]),
        a(&[b"SET", b"empty", b""]),
        a(&[b"INCRBY", b"ctr", b"12345"]),
        a(&[b"SET", b"gone", b"soon", b"PX", b"1"]),
        a(&[b"SET", b"dead", b"x"]),
        a(&[b"DEL", b"dead"]),
        a(&[b"HSET", b"h", b"f", &medium, b"g", b"ok"]),
        a(&[b"HINCRBY", b"h", b"n", b"7"]),
        a(&[b"SADD", b"set", b"m"]),
        a(&[b"SET", b"ttl", b"v"]),
        a(&[b"PEXPIREAT", b"ttl", b"4102444800000"]),
    ] {
        run(e, &mut s, cmd).await;
    }
    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
}

/// The read commands, ordered so that large and small values alternate.
fn matrix() -> Vec<Vec<Vec<u8>>> {
    let mut m = Vec::new();
    for key in [
        &b"big"[..],
        b"small",
        b"med",
        b"empty",
        b"big",
        b"ctr",
        b"gone",
        b"dead",
        b"h",
        b"missing",
        b"ttl",
    ] {
        m.push(a(&[b"GET", key]));
        m.push(a(&[b"STRLEN", key]));
        m.push(a(&[b"GETRANGE", key, b"0", b"3"]));
        m.push(a(&[b"GETRANGE", key, b"-3", b"-1"]));
        m.push(a(&[b"SUBSTR", key, b"5", b"2"]));
        m.push(a(&[b"EXISTS", key]));
        m.push(a(&[b"TYPE", key]));
        m.push(a(&[b"EXPIRETIME", key]));
        m.push(a(&[b"PEXPIRETIME", key]));
        m.push(a(&[b"HGET", key, b"f"]));
        m.push(a(&[b"HGET", key, b"g"]));
        m.push(a(&[b"HGET", key, b"n"]));
        m.push(a(&[b"HSTRLEN", key, b"f"]));
    }
    m.push(a(&[
        b"MGET", b"big", b"small", b"ctr", b"gone", b"dead", b"h", b"missing", b"med",
    ]));
    m.push(a(&[b"HMGET", b"h", b"f", b"g", b"n", b"x"]));
    m
}

/// Writes that read before writing; each runs on a key of its own so the
/// transcript does not depend on order.
fn write_matrix() -> Vec<Vec<Vec<u8>>> {
    vec![
        a(&[b"SETNX", b"small", b"no"]),
        a(&[b"SETNX", b"ctr", b"no"]),
        // The old value of a counter is its decimal, as GET shows it.
        a(&[b"SET", b"ctr", b"reset", b"GET"]),
        a(&[b"GET", b"ctr"]),
        a(&[b"SETNX", b"dead", b"yes"]),
        a(&[b"MSETNX", b"big", b"no", b"fresh", b"no"]),
        a(&[b"SET", b"med", b"no", b"NX"]),
        a(&[b"SET", b"med", b"no", b"NX", b"GET"]),
        a(&[b"SET", b"gone", b"back", b"XX"]),
        a(&[b"SET", b"ttl", b"v2", b"KEEPTTL"]),
        a(&[b"PEXPIRETIME", b"ttl"]),
        a(&[b"SET", b"small", b"new", b"GET"]),
        a(&[b"SET", b"h", b"x", b"GET"]),
        a(&[b"GET", b"small"]),
        a(&[b"SETRANGE", b"empty", b"2", b"ab"]),
        a(&[b"GET", b"empty"]),
    ]
}

/// FNV-1a, so an elided long reply is still compared whole.
fn fnv(b: &[u8]) -> u64 {
    b.iter().fold(0xcbf2_9ce4_8422_2325, |h, &c| {
        (h ^ u64::from(c)).wrapping_mul(0x0000_0100_0000_01b3)
    })
}

fn quote(b: &[u8]) -> String {
    let mut s = String::new();
    for &c in b {
        if c.is_ascii_graphic() || c == b' ' {
            s.push(c as char);
        } else {
            let _ = write!(s, "\\x{c:02x}");
        }
    }
    s
}

/// One line per command: the command, then its exact reply.
async fn transcript(resp3: bool) -> String {
    let (_d, e) = engine();
    load(&e).await;
    let (tx, _rx) = tokio::sync::mpsc::unbounded_channel();
    let mut sess = Session::new(1, tx);
    sess.resp3 = resp3;
    let mut t = String::new();
    let line = |t: &mut String, tag: &str, cmd: &[Vec<u8>], reply: &[u8]| {
        let c: Vec<String> = cmd.iter().map(|p| quote(&p[..p.len().min(16)])).collect();
        let r = if reply.len() > 200 {
            format!(
                "{}..[{} bytes, fnv {:016x}]..{}",
                quote(&reply[..40]),
                reply.len(),
                fnv(reply),
                quote(&reply[reply.len() - 40..])
            )
        } else {
            quote(reply)
        };
        let _ = writeln!(t, "{tag} {} => {r}", c.join(" "));
    };

    // Each command on its own.
    for cmd in matrix() {
        let reply = run(&e, &mut sess, cmd.clone()).await;
        line(&mut t, "plain", &cmd, &reply);
    }
    // The same commands queued in one MULTI/EXEC.
    run(&e, &mut sess, a(&[b"MULTI"])).await;
    for cmd in matrix() {
        run(&e, &mut sess, cmd).await;
    }
    let reply = run(&e, &mut sess, a(&[b"EXEC"])).await;
    line(&mut t, "exec", &[b"EXEC".to_vec()], &reply);
    // The same commands from Lua, one script each.
    for cmd in matrix() {
        let key = cmd[1].clone();
        let mut script = String::from("return redis.call(");
        for (i, p) in cmd.iter().enumerate() {
            if i > 0 {
                script.push_str(", ");
            }
            if i == 1 {
                script.push_str("KEYS[1]");
            } else {
                let _ = write!(script, "'{}'", std::str::from_utf8(p).unwrap());
            }
        }
        script.push(')');
        let args = vec![b"EVAL".to_vec(), script.into_bytes(), b"1".to_vec(), key];
        let reply = run(&e, &mut sess, args).await;
        line(&mut t, "lua", &cmd, &reply);
    }
    for cmd in write_matrix() {
        let reply = run(&e, &mut sess, cmd.clone()).await;
        line(&mut t, "write", &cmd, &reply);
    }
    t
}

#[tokio::test]
async fn reply_transcript() {
    let mut all = String::new();
    for resp3 in [false, true] {
        let t = transcript(resp3).await;
        let _ = writeln!(all, "## resp3={resp3}");
        all.push_str(&t);
    }
    if let Ok(path) = std::env::var("MAREKVS_REPLY_DUMP") {
        std::fs::write(path, &all).unwrap();
    }

    let has = |needle: &str| {
        assert!(all.contains(needle), "transcript lacks {needle:?}:\n{all}");
    };
    let big = big();
    let n = big.len();
    // Large value, then the small one, then the counter: each reply exact.
    let frame = 1 + n.to_string().len() + 2 + n + 2;
    has(&format!("plain GET big => ${n}\\x0d\\x0aABCDEFGHIJ"));
    has(&format!(
        "plain GET big => ${n}\\x0d\\x0aABCDEFGHIJKLMNOPQRSTUVWXYZABCDE..[{frame} bytes, fnv"
    ));
    has("plain GET small => $2\\x0d\\x0ahi\\x0d\\x0a");
    has("plain GET ctr => $5\\x0d\\x0a12345\\x0d\\x0a");
    has(&format!("plain STRLEN big => :{n}\\x0d\\x0a"));
    has("plain STRLEN small => :2\\x0d\\x0a");
    has("plain STRLEN ctr => :5\\x0d\\x0a");
    has("plain STRLEN gone => :0\\x0d\\x0a");
    has("plain GETRANGE big 0 3 => $4\\x0d\\x0aABCD\\x0d\\x0a");
    has("plain GETRANGE small -3 -1 => $2\\x0d\\x0ahi\\x0d\\x0a");
    has("plain GETRANGE ctr 0 3 => $4\\x0d\\x0a1234\\x0d\\x0a");
    has("plain GETRANGE h 0 3 => -WRONGTYPE");
    has("plain GET med => $700\\x0d\\x0ammmm");
    has("plain HGET h g => $2\\x0d\\x0aok\\x0d\\x0a");
    has("plain HGET h n => $1\\x0d\\x0a7\\x0d\\x0a");
    has("plain EXPIRETIME ttl => :4102444800\\x0d\\x0a");
    has("write PEXPIRETIME ttl => :4102444800000\\x0d\\x0a");
    has("write SET small new GET => $2\\x0d\\x0ahi\\x0d\\x0a");
    has("write SET ctr reset GET => $5\\x0d\\x0a12345\\x0d\\x0a");
    has("write GET ctr => $5\\x0d\\x0areset\\x0d\\x0a");
    has("write SET med no NX GET => $700\\x0d\\x0ammmm");
    has("write SETNX dead yes => :1\\x0d\\x0a");
    has("write GET empty => $4\\x0d\\x0a\\x00\\x00ab\\x0d\\x0a");
    // RESP2 and RESP3 nulls.
    has("plain GET missing => $-1\\x0d\\x0a");
    has("plain GET gone => _\\x0d\\x0a");
    // The large value never bleeds into a later reply: no reply but the
    // ones for `big` carries its pattern.
    for l in all.lines() {
        if l.contains("ABCDEFGHIJKLMNOPQRSTUVWXYZ") {
            assert!(
                l.contains(" big") || l.starts_with("exec") || l.contains("MGET"),
                "large value leaked into: {l}"
            );
        }
    }
}

/// A point read nested inside `with_raw` finds an empty buffer and reads its
/// own record; both reads see exactly their own bytes, and the buffer is
/// empty again afterwards.
#[tokio::test]
async fn nested_scratch_reads() {
    let (_d, e) = engine();
    let (k1, k2) = (b"\x00\x01nest-a".to_vec(), b"\x00\x01nest-b".to_vec());
    let (k1c, k2c) = (k1.clone(), k2.clone());
    e.store
        .run(1, move |ctx| {
            put_raw(ctx, &k1c, b"outer-longer-value");
            put_raw(ctx, &k2c, b"inner");
            let (outer, inner) = store::with_raw(ctx, &k1c, |raw| {
                let inner = store::with_raw(ctx, &k2c, |raw| raw.map(<[u8]>::to_vec)).unwrap();
                (raw.map(<[u8]>::to_vec), inner)
            })
            .unwrap();
            assert_eq!(outer.as_deref(), Some(&b"outer-longer-value"[..]));
            assert_eq!(inner.as_deref(), Some(&b"inner"[..]));
            assert!(ctx.scratch.borrow().is_empty());
            // Long, then short, then a miss: each sees only its own record.
            let got = store::with_raw(ctx, &k2c, |raw| raw.map(<[u8]>::to_vec)).unwrap();
            assert_eq!(got.as_deref(), Some(&b"inner"[..]));
            let miss = store::with_raw(ctx, b"\x00\x01absent", |raw| raw.map(<[u8]>::to_vec));
            assert_eq!(miss.unwrap(), None);
            assert!(ctx.scratch.borrow().is_empty());
        })
        .await;
}

/// A value larger than the retention cap is read whole, and the shard keeps
/// no buffer for it afterwards; a small read keeps its (bounded) buffer.
#[tokio::test]
async fn scratch_is_released_past_the_cap() {
    let (_d, e) = engine();
    e.store
        .run(1, move |ctx| {
            let k = b"\x00\x01large".to_vec();
            let v = Envelope::new(RecordType::String, 1, 1).encode_with(&big());
            put_raw(ctx, &k, &v);
            let n = store::with_raw(ctx, &k, |raw| raw.map(<[u8]>::len)).unwrap();
            assert_eq!(n, Some(v.len()));
            assert_eq!(ctx.scratch.borrow().capacity(), 0);

            let k = b"\x00\x01small".to_vec();
            put_raw(ctx, &k, b"tiny");
            store::with_raw(ctx, &k, |raw| assert_eq!(raw, Some(&b"tiny"[..]))).unwrap();
            let cap = ctx.scratch.borrow().capacity();
            assert!(cap > 0 && cap <= SCRATCH_RETAIN_BYTES, "capacity {cap}");
            assert!(ctx.scratch.borrow().is_empty());
        })
        .await;
}

/// A storage error reaches the caller as `Err`, without calling `f`, and
/// leaves the buffer empty; the compatibility wrapper still reports a miss.
///
/// The error comes from a table whose data blocks were overwritten on disk
/// while the store was closed.
#[tokio::test]
async fn scratch_read_errors_propagate() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = StoreConfig {
        data_dir: dir.path().to_string_lossy().into_owned(),
        node_id: 1,
        shard_threads: 2,
        sync_mode: SyncMode::Interval,
    };
    let k = b"\x00\x01k".to_vec();
    {
        let s = Store::open(&cfg).unwrap();
        let kc = k.clone();
        s.run(1, move |ctx| {
            let rec = marekvs_core::envelope::Envelope::new(
                marekvs_core::envelope::RecordType::String,
                1,
                1,
            )
            .encode_with(&noise());
            put_raw(ctx, &kc, &rec);
            ctx.db.flush_memtable(&ctx.data).unwrap();
        })
        .await;
        s.close(std::time::Duration::from_secs(5)).unwrap();
    }
    let mut hit = 0;
    for entry in walk(dir.path()) {
        // The record is flushed; without its log it can only come from the
        // table.
        if entry.parent().is_some_and(|p| p.ends_with("cf-data"))
            && entry
                .file_name()
                .is_some_and(|n| n.to_string_lossy().starts_with("wal-"))
        {
            std::fs::remove_file(&entry).unwrap();
            continue;
        }
        if entry.extension().is_some_and(|x| x == "klog")
            && entry.parent().is_some_and(|p| p.ends_with("cf-data"))
        {
            let mut bytes = std::fs::read(&entry).unwrap();
            // Flip one byte inside the stored value (incompressible, so it
            // is stored verbatim); the block checksum must catch it.
            let v = noise();
            let Some(at) = bytes.windows(v.len()).position(|w| w == v.as_slice()) else {
                continue;
            };
            bytes[at + v.len() / 2] ^= 0xff;
            std::fs::write(&entry, bytes).unwrap();
            hit += 1;
        }
    }
    assert!(hit > 0, "no table file found: {:?}", walk(dir.path()));
    // Tables are opened lazily: the store opens, the read fails.
    let s = Store::open(&cfg).unwrap();
    s.run(1, move |ctx| {
        let mut called = false;
        let r = store::with_raw(ctx, &k, |raw| {
            called = true;
            raw.map(<[u8]>::len)
        });
        assert!(r.is_err(), "a corrupt table must fail the read, got {r:?}");
        assert!(!called);
        assert!(ctx.scratch.borrow().is_empty());
        assert!(store::read_envelope(ctx, &k, 0).is_err());
        assert!(store::with_lww(ctx, &k, 0, |_, p| p.len()).is_err());
        // The value-returning helpers record the fault in the job's scope
        // (plan 10: an error is never a miss), which fences its writes.
        assert!(!store::fault::job_failed());
        assert_eq!(
            store::fault_on_error(store::read_envelope(ctx, &k, 0)),
            None
        );
        assert!(store::fault::job_failed());
        assert!(store::read_lww(ctx, &k, 0).is_none());
    })
    .await;
}

/// 200 incompressible bytes.
fn noise() -> Vec<u8> {
    let mut x: u64 = 0x9E37_79B9_7F4A_7C15;
    (0..200)
        .map(|_| {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            x as u8
        })
        .collect()
}

fn walk(dir: &std::path::Path) -> Vec<std::path::PathBuf> {
    let mut out = Vec::new();
    for e in std::fs::read_dir(dir).unwrap().flatten() {
        let p = e.path();
        if p.is_dir() {
            out.extend(walk(&p));
        } else {
            out.push(p);
        }
    }
    out
}
