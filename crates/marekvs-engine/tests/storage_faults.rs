//! Storage errors fail the command; they never read as "absent" (plan 10,
//! phase 1).
//!
//! Most tests arm the store's read-fault injector (`Store::faults`), which
//! fails every point read of an internal key containing a chosen user key
//! with an `Io` error, as a failing disk or an unreachable tier would. One
//! test corrupts a table on disk instead, so the whole path is also exercised
//! with a real ondaDB error.
//!
//! What is checked: the reply is an `IOERR` error for every data type, inside
//! MULTI/EXEC and from Lua; a read-before-write that failed writes nothing;
//! a blocking pop stops waiting; internal callers see the error.

use std::future::Future as _;
use std::sync::Arc;
use std::time::Duration;

use marekvs_core::envelope::{Envelope, RecordType};
use marekvs_core::ikey;
use marekvs_engine::store::{self, fault, put_raw, Store, StoreConfig};
use marekvs_engine::{Engine, Session};
use marekvs_resp::ReplyBuf;
use ondadb::SyncMode;

fn cfg(dir: &tempfile::TempDir) -> StoreConfig {
    StoreConfig {
        data_dir: dir.path().to_string_lossy().into_owned(),
        node_id: 1,
        shard_threads: 2,
        sync_mode: SyncMode::Interval,
    }
}

fn engine() -> (tempfile::TempDir, Arc<Engine>) {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(&cfg(&dir)).unwrap();
    (dir, Engine::new(store))
}

fn session() -> Session {
    let (tx, _rx) = tokio::sync::mpsc::unbounded_channel();
    let mut s = Session::new(7, tx);
    s.authenticated = true;
    s
}

fn a(parts: &[&[u8]]) -> Vec<Vec<u8>> {
    parts.iter().map(|p| p.to_vec()).collect()
}

async fn run(e: &Arc<Engine>, sess: &mut Session, args: &[&[u8]]) -> String {
    let mut out = ReplyBuf::new(false);
    e.dispatch(sess, a(args), &mut out).await;
    String::from_utf8_lossy(&out.take()).into_owned()
}

fn assert_ioerr(reply: &str, what: &str) {
    assert!(
        reply.starts_with("-IOERR"),
        "{what}: expected an IOERR reply, got {reply:?}"
    );
}

fn assert_not_err(reply: &str, what: &str) {
    assert!(
        !reply.starts_with('-'),
        "{what}: unexpected error {reply:?}"
    );
}

/// Every data type's reads: an injected point-read fault is an error reply,
/// and the same reads answer normally once the fault clears.
#[tokio::test]
async fn reads_of_every_type_fail_instead_of_missing() {
    let (_d, e) = engine();
    let mut s = session();
    for cmd in [
        &[&b"SET"[..], b"fk:str", b"v"][..],
        &[b"HSET", b"fk:hash", b"f", b"v"],
        &[b"SADD", b"fk:set", b"m"],
        &[b"ZADD", b"fk:zset", b"1", b"m"],
        &[b"RPUSH", b"fk:list", b"a", b"b"],
        &[b"XADD", b"fk:stream", b"*", b"f", b"v"],
        &[b"PFADD", b"fk:hll", b"x"],
        &[b"JSON.SET", b"fk:json", b"$", b"{\"a\":1}"],
    ] {
        assert_not_err(&run(&e, &mut s, cmd).await, "setup");
    }
    let reads: &[&[&[u8]]] = &[
        &[b"GET", b"fk:str"],
        &[b"STRLEN", b"fk:str"],
        &[b"EXISTS", b"fk:str"],
        &[b"TYPE", b"fk:str"],
        &[b"TTL", b"fk:str"],
        &[b"MGET", b"fk:str", b"fk:str"],
        &[b"HGET", b"fk:hash", b"f"],
        &[b"HLEN", b"fk:hash"],
        &[b"HGETALL", b"fk:hash"],
        &[b"SISMEMBER", b"fk:set", b"m"],
        &[b"SMEMBERS", b"fk:set"],
        &[b"ZSCORE", b"fk:zset", b"m"],
        &[b"ZRANGE", b"fk:zset", b"0", b"-1"],
        &[b"LRANGE", b"fk:list", b"0", b"-1"],
        &[b"LLEN", b"fk:list"],
        &[b"XLEN", b"fk:stream"],
        &[b"PFCOUNT", b"fk:hll"],
        &[b"JSON.GET", b"fk:json", b"$"],
        &[b"EXISTS", b"fk:hash", b"fk:set", b"fk:zset", b"fk:list"],
    ];
    let mut healthy = Vec::new();
    for r in reads {
        let reply = run(&e, &mut s, r).await;
        assert_not_err(&reply, "healthy read");
        healthy.push(reply);
    }
    let errors_before = fault::read_errors_total();
    e.store.faults.fail_reads_matching(b"fk:");
    for r in reads {
        let what = String::from_utf8_lossy(&r.concat()).into_owned();
        let reply = run(&e, &mut s, r).await;
        assert_ioerr(&reply, &what);
        assert!(reply.contains("read failed"), "{what}: {reply:?}");
    }
    assert!(fault::read_errors_total() > errors_before);
    e.store.faults.clear();
    for (r, want) in reads.iter().zip(&healthy) {
        assert_eq!(&run(&e, &mut s, r).await, want, "after clear");
    }
}

/// Read-before-write commands: a failed read fails the command and writes
/// nothing. Each case runs against a key in a known state and checks that
/// state is unchanged once the fault clears.
#[tokio::test]
async fn failed_read_before_write_writes_nothing() {
    let (_d, e) = engine();
    let mut s = session();
    // (setup, faulted command, check, expected check reply)
    type Case<'a> = (Vec<&'a [&'a [u8]]>, &'a [&'a [u8]], &'a [&'a [u8]], &'a str);
    let cases: Vec<Case> = vec![
        (
            vec![&[b"SET", b"w:s1", b"old"]],
            &[b"SET", b"w:s1", b"new", b"NX"],
            &[b"GET", b"w:s1"],
            "$3\r\nold\r\n",
        ),
        (
            vec![],
            &[b"SET", b"w:s2", b"new", b"NX"],
            &[b"EXISTS", b"w:s2"],
            ":0\r\n",
        ),
        (
            vec![],
            &[b"SET", b"w:s3", b"new", b"XX"],
            &[b"EXISTS", b"w:s3"],
            ":0\r\n",
        ),
        (
            vec![&[b"SET", b"w:s4", b"old"]],
            &[b"SET", b"w:s4", b"new", b"GET"],
            &[b"GET", b"w:s4"],
            "$3\r\nold\r\n",
        ),
        (
            vec![&[b"SET", b"w:s6", b"old"]],
            &[b"SETNX", b"w:s6", b"new"],
            &[b"GET", b"w:s6"],
            "$3\r\nold\r\n",
        ),
        (
            vec![&[b"SET", b"w:s7", b"old"]],
            &[b"GETSET", b"w:s7", b"new"],
            &[b"GET", b"w:s7"],
            "$3\r\nold\r\n",
        ),
        (
            vec![&[b"SET", b"w:i1", b"41"]],
            &[b"INCR", b"w:i1"],
            &[b"GET", b"w:i1"],
            "$2\r\n41\r\n",
        ),
        (
            vec![],
            &[b"INCRBY", b"w:i2", b"5"],
            &[b"EXISTS", b"w:i2"],
            ":0\r\n",
        ),
        (
            vec![&[b"SET", b"w:a1", b"ab"]],
            &[b"APPEND", b"w:a1", b"cd"],
            &[b"GET", b"w:a1"],
            "$2\r\nab\r\n",
        ),
        (
            vec![&[b"SET", b"w:r1", b"abcd"]],
            &[b"SETRANGE", b"w:r1", b"1", b"ZZ"],
            &[b"GET", b"w:r1"],
            "$4\r\nabcd\r\n",
        ),
        (
            vec![&[b"SET", b"w:e1", b"v"]],
            &[b"EXPIRE", b"w:e1", b"100"],
            &[b"TTL", b"w:e1"],
            ":-1\r\n",
        ),
        (
            vec![&[b"SET", b"w:d1", b"v"]],
            &[b"GETDEL", b"w:d1"],
            &[b"GET", b"w:d1"],
            "$1\r\nv\r\n",
        ),
        (
            vec![&[b"HSET", b"w:h1", b"f", b"1"]],
            &[b"HINCRBY", b"w:h1", b"f", b"5"],
            &[b"HGET", b"w:h1", b"f"],
            "$1\r\n1\r\n",
        ),
        (
            vec![&[b"HSET", b"w:h2", b"f", b"old"]],
            &[b"HSETNX", b"w:h2", b"g", b"new"],
            &[b"HLEN", b"w:h2"],
            ":1\r\n",
        ),
        (
            vec![&[b"HSET", b"w:h3", b"f", b"old"]],
            &[b"HSET", b"w:h3", b"f", b"new"],
            &[b"HGET", b"w:h3", b"f"],
            "$3\r\nold\r\n",
        ),
        (
            vec![],
            &[b"HSET", b"w:h4", b"f", b"new"],
            &[b"EXISTS", b"w:h4"],
            ":0\r\n",
        ),
        (
            vec![&[b"SADD", b"w:t1", b"a"]],
            &[b"SADD", b"w:t1", b"b"],
            &[b"SCARD", b"w:t1"],
            ":1\r\n",
        ),
        (
            vec![&[b"SADD", b"w:t2", b"a"]],
            &[b"SREM", b"w:t2", b"a"],
            &[b"SCARD", b"w:t2"],
            ":1\r\n",
        ),
        (
            vec![&[b"ZADD", b"w:z1", b"1", b"m"]],
            &[b"ZINCRBY", b"w:z1", b"5", b"m"],
            &[b"ZSCORE", b"w:z1", b"m"],
            "$1\r\n1\r\n",
        ),
        (
            vec![&[b"ZADD", b"w:z2", b"1", b"m"]],
            &[b"ZADD", b"w:z2", b"2", b"n"],
            &[b"ZCARD", b"w:z2"],
            ":1\r\n",
        ),
        (
            vec![&[b"RPUSH", b"w:l1", b"a"]],
            &[b"RPUSH", b"w:l1", b"b"],
            &[b"LLEN", b"w:l1"],
            ":1\r\n",
        ),
        (
            vec![&[b"RPUSH", b"w:l2", b"a"]],
            &[b"LPOP", b"w:l2"],
            &[b"LLEN", b"w:l2"],
            ":1\r\n",
        ),
        (
            vec![&[b"SET", b"w:x1", b"v"]],
            &[b"DEL", b"w:x1"],
            &[b"GET", b"w:x1"],
            "$1\r\nv\r\n",
        ),
        (
            vec![&[b"SET", b"w:n1", b"v"]],
            &[b"RENAME", b"w:n1", b"w:n1b"],
            &[b"GET", b"w:n1"],
            "$1\r\nv\r\n",
        ),
        (
            vec![&[b"PFADD", b"w:p1", b"x"]],
            &[b"PFADD", b"w:p1", b"y"],
            &[b"PFCOUNT", b"w:p1"],
            ":1\r\n",
        ),
        (
            vec![&[b"JSON.SET", b"w:j1", b"$", b"{\"a\":1}"]],
            &[b"JSON.NUMINCRBY", b"w:j1", b"$.a", b"5"],
            &[b"JSON.GET", b"w:j1", b"$.a"],
            "$3\r\n[1]\r\n",
        ),
    ];
    for (setup, cmd, check, want) in cases {
        for c in setup {
            assert_not_err(&run(&e, &mut s, c).await, "setup");
        }
        let what = String::from_utf8_lossy(&cmd.join(&b' ')).into_owned();
        let key = cmd[1];
        e.store.faults.fail_reads_matching(key);
        assert_ioerr(&run(&e, &mut s, cmd).await, &what);
        e.store.faults.clear();
        assert_eq!(run(&e, &mut s, check).await, want, "{what} wrote");
    }
    // RENAME must not have created the destination either.
    assert_eq!(run(&e, &mut s, &[b"EXISTS", b"w:n1b"]).await, ":0\r\n");
    // A plain SET reads nothing (a blind LWW write), so a read fault does not
    // stop it.
    e.store.faults.fail_reads_matching(b"w:blind");
    assert_eq!(
        run(&e, &mut s, &[b"SET", b"w:blind", b"v"]).await,
        "+OK\r\n"
    );
    e.store.faults.clear();
    assert_eq!(run(&e, &mut s, &[b"GET", b"w:blind"]).await, "$1\r\nv\r\n");
}

/// A multi-key read-before-write whose failing read is on one key writes no
/// key, including keys on other shards.
#[tokio::test]
async fn msetnx_with_one_failed_read_writes_no_key() {
    let (_d, e) = engine();
    let mut s = session();
    // Enough keys to land on both shards.
    let keys: Vec<Vec<u8>> = (0..8).map(|i| format!("m:{i}").into_bytes()).collect();
    let mut cmd: Vec<&[u8]> = vec![b"MSETNX"];
    for k in &keys {
        cmd.push(k);
        cmd.push(b"v");
    }
    e.store.faults.fail_reads_matching(b"m:7");
    assert_ioerr(&run(&e, &mut s, &cmd).await, "MSETNX");
    e.store.faults.clear();
    for k in &keys {
        assert_eq!(
            run(&e, &mut s, &[b"EXISTS", k]).await,
            ":0\r\n",
            "{} was written",
            String::from_utf8_lossy(k)
        );
    }
}

/// Inside MULTI/EXEC the failing command gets its own error reply; the other
/// queued commands run.
#[tokio::test]
async fn exec_reports_the_failed_command() {
    let (_d, e) = engine();
    let mut s = session();
    run(&e, &mut s, &[b"SET", b"x:bad", b"1"]).await;
    e.store.faults.fail_reads_matching(b"x:bad");
    assert_eq!(run(&e, &mut s, &[b"MULTI"]).await, "+OK\r\n");
    for c in [
        &[&b"SET"[..], b"x:ok1", b"a"][..],
        &[b"INCR", b"x:bad"],
        &[b"GET", b"x:bad"],
        &[b"SET", b"x:ok2", b"b"],
    ] {
        assert_eq!(run(&e, &mut s, c).await, "+QUEUED\r\n");
    }
    let reply = run(&e, &mut s, &[b"EXEC"]).await;
    let lines: Vec<&str> = reply.split("\r\n").collect();
    assert_eq!(lines[0], "*4", "{reply:?}");
    assert_eq!(lines[1], "+OK", "{reply:?}");
    assert!(lines[2].starts_with("-IOERR"), "{reply:?}");
    assert!(lines[3].starts_with("-IOERR"), "{reply:?}");
    assert_eq!(lines[4], "+OK", "{reply:?}");
    e.store.faults.clear();
    assert_eq!(run(&e, &mut s, &[b"GET", b"x:bad"]).await, "$1\r\n1\r\n");
    assert_eq!(run(&e, &mut s, &[b"GET", b"x:ok2"]).await, "$1\r\nb\r\n");
}

/// From Lua, `redis.call` raises the error (the script fails, its later
/// writes do not run); `redis.pcall` returns it as an error value.
#[tokio::test]
async fn lua_sees_the_error() {
    let (_d, e) = engine();
    let mut s = session();
    run(&e, &mut s, &[b"SET", b"{l}bad", b"1"]).await;
    e.store.faults.fail_reads_matching(b"{l}bad");
    let script = b"redis.call('INCR', KEYS[1]); redis.call('SET', KEYS[2], 'after'); return 1";
    let reply = run(&e, &mut s, &[b"EVAL", script, b"2", b"{l}bad", b"{l}other"]).await;
    assert!(
        reply.starts_with("-") && reply.contains("IOERR"),
        "{reply:?}"
    );
    let script = b"local r = redis.pcall('GET', KEYS[1]); return r";
    let reply = run(&e, &mut s, &[b"EVAL", script, b"1", b"{l}bad"]).await;
    assert!(reply.starts_with("-IOERR"), "{reply:?}");
    e.store.faults.clear();
    assert_eq!(run(&e, &mut s, &[b"GET", b"{l}bad"]).await, "$1\r\n1\r\n");
    assert_eq!(run(&e, &mut s, &[b"EXISTS", b"{l}other"]).await, ":0\r\n");
}

/// A blocking pop whose read fails returns the error at once instead of
/// polling an apparently empty list until its timeout.
#[tokio::test]
async fn blocking_pop_stops_on_fault() {
    let (_d, e) = engine();
    let mut s = session();
    run(&e, &mut s, &[b"RPUSH", b"b:list", b"a"]).await;
    e.store.faults.fail_reads_matching(b"b:list");
    let started = std::time::Instant::now();
    let reply = tokio::time::timeout(
        Duration::from_secs(5),
        run(&e, &mut s, &[b"BLPOP", b"b:list", b"30"]),
    )
    .await
    .expect("BLPOP kept waiting after a storage fault");
    assert_ioerr(&reply, "BLPOP");
    assert!(started.elapsed() < Duration::from_secs(2));
    e.store.faults.clear();
    assert_eq!(run(&e, &mut s, &[b"LLEN", b"b:list"]).await, ":1\r\n");
}

/// Internal callers: the Result helpers return the error and record nothing;
/// the value helpers record it in the job's scope, which fences the job's
/// writes. A job that saw no fault is unaffected by another job's fault.
#[tokio::test]
async fn internal_jobs_see_the_error_and_write_nothing() {
    let (_d, e) = engine();
    let s = e.store.clone();
    let k = ikey::string_key(b"i:key");
    let rec = Envelope::new(RecordType::String, 1, 1).encode_with(b"v");
    s.faults.fail_reads_matching(b"i:key");
    let (k1, r1) = (k.clone(), rec.clone());
    let pid = marekvs_core::pid_of(b"i:key");
    s.run(pid, move |ctx| {
        assert!(store::try_get_raw(ctx, &k1).is_err());
        assert!(store::try_write_merged(ctx, &k1, &r1).is_err());
        assert!(!fault::job_failed(), "Result helpers must not record");
        assert_eq!(store::get_raw(ctx, &k1), None);
        assert!(fault::job_failed());
        // Fenced: neither a blind put nor a merge lands.
        put_raw(ctx, &k1, &r1);
        assert!(!store::write_merged(ctx, &k1, &r1));
    })
    .await;
    s.faults.clear();
    let k2 = k.clone();
    s.run(pid, move |ctx| {
        assert!(!fault::job_failed(), "a new job starts with a clean scope");
        assert_eq!(store::get_raw(ctx, &k2), None, "a fenced write landed");
    })
    .await;
}

/// A real storage error from ondaDB: a table corrupted on disk. GET and
/// EXISTS fail, and a SET NX on the key writes nothing (a write would land in
/// the memtable, and GET would then answer from it without touching the
/// corrupt table).
#[tokio::test]
async fn corrupt_table_fails_commands() {
    let dir = tempfile::tempdir().unwrap();
    let value = noise();
    {
        let s = Store::open(&cfg(&dir)).unwrap();
        let k = ikey::string_key(b"ck");
        let v = value.clone();
        s.run(marekvs_core::pid_of(b"ck"), move |ctx| {
            let rec = Envelope::new(RecordType::String, 1, 1).encode_with(&v);
            put_raw(ctx, &k, &rec);
            ctx.db.flush_memtable(&ctx.data).unwrap();
        })
        .await;
        s.close(Duration::from_secs(5)).unwrap();
    }
    let mut hit = 0;
    for entry in walk(dir.path()) {
        let in_data = entry.parent().is_some_and(|p| p.ends_with("cf-data"));
        if in_data
            && entry
                .file_name()
                .is_some_and(|n| n.to_string_lossy().starts_with("wal-"))
        {
            std::fs::remove_file(&entry).unwrap();
            continue;
        }
        if in_data && entry.extension().is_some_and(|x| x == "klog") {
            let mut bytes = std::fs::read(&entry).unwrap();
            let Some(at) = bytes
                .windows(value.len())
                .position(|w| w == value.as_slice())
            else {
                continue;
            };
            bytes[at + value.len() / 2] ^= 0xff;
            std::fs::write(&entry, bytes).unwrap();
            hit += 1;
        }
    }
    assert!(hit > 0, "no table file held the value");
    let e = Engine::new(Store::open(&cfg(&dir)).unwrap());
    let mut s = session();
    assert_ioerr(&run(&e, &mut s, &[b"GET", b"ck"]).await, "GET");
    assert_ioerr(&run(&e, &mut s, &[b"EXISTS", b"ck"]).await, "EXISTS");
    assert_ioerr(
        &run(&e, &mut s, &[b"SET", b"ck", b"new", b"NX"]).await,
        "SET NX",
    );
    assert_ioerr(&run(&e, &mut s, &[b"GET", b"ck"]).await, "GET after SET NX");
    // Other keys are unaffected.
    assert_eq!(run(&e, &mut s, &[b"SET", b"other", b"1"]).await, "+OK\r\n");
    assert_eq!(run(&e, &mut s, &[b"GET", b"other"]).await, "$1\r\n1\r\n");
}

/// LMOVE, RPOPLPUSH, BLMOVE and SMOVE validate the destination before they
/// pop: a fault (or WRONGTYPE) on dst fails the command while the element is
/// still in src, instead of losing it between the pop and the push.
#[tokio::test]
async fn moves_check_the_destination_before_popping() {
    let (_d, e) = engine();
    let mut s = session();
    type Case<'a> = (
        &'a [&'a [u8]],
        &'a [&'a [u8]],
        &'a [u8],
        &'a [&'a [u8]],
        &'a str,
    );
    let cases: Vec<Case> = vec![
        (
            &[b"RPUSH", b"mv:l1", b"a"],
            &[b"LMOVE", b"mv:l1", b"mv:d1", b"LEFT", b"RIGHT"],
            b"mv:d1",
            &[b"LLEN", b"mv:l1"],
            ":1\r\n",
        ),
        (
            &[b"RPUSH", b"mv:l2", b"a"],
            &[b"RPOPLPUSH", b"mv:l2", b"mv:d2"],
            b"mv:d2",
            &[b"LLEN", b"mv:l2"],
            ":1\r\n",
        ),
        (
            &[b"RPUSH", b"mv:l3", b"a"],
            &[b"BLMOVE", b"mv:l3", b"mv:d3", b"LEFT", b"RIGHT", b"1"],
            b"mv:d3",
            &[b"LLEN", b"mv:l3"],
            ":1\r\n",
        ),
        (
            &[b"SADD", b"mv:s1", b"m"],
            &[b"SMOVE", b"mv:s1", b"mv:d4", b"m"],
            b"mv:d4",
            &[b"SISMEMBER", b"mv:s1", b"m"],
            ":1\r\n",
        ),
    ];
    for (setup, cmd, dst, check, want) in cases {
        let what = String::from_utf8_lossy(&cmd.join(&b' ')).into_owned();
        assert_not_err(&run(&e, &mut s, setup).await, "setup");
        // A storage fault on the destination.
        e.store.faults.fail_reads_matching(dst);
        assert_ioerr(&run(&e, &mut s, cmd).await, &what);
        e.store.faults.clear();
        assert_eq!(
            run(&e, &mut s, check).await,
            want,
            "{what} lost the element"
        );
        assert_eq!(run(&e, &mut s, &[b"EXISTS", dst]).await, ":0\r\n", "{what}");
        // A destination of the wrong type: WRONGTYPE, nothing moved.
        run(&e, &mut s, &[b"SET", dst, b"str"]).await;
        let reply = run(&e, &mut s, cmd).await;
        assert!(reply.starts_with("-WRONGTYPE"), "{what}: {reply:?}");
        assert_eq!(
            run(&e, &mut s, check).await,
            want,
            "{what} lost the element"
        );
        run(&e, &mut s, &[b"DEL", dst]).await;
    }
    // Redis order: an empty source answers nil / 0 before dst's type counts.
    run(&e, &mut s, &[b"SET", b"mv:str", b"x"]).await;
    assert_eq!(
        run(
            &e,
            &mut s,
            &[b"LMOVE", b"mv:none", b"mv:str", b"LEFT", b"LEFT"]
        )
        .await,
        "$-1\r\n"
    );
    assert_eq!(
        run(&e, &mut s, &[b"SMOVE", b"mv:none", b"mv:str", b"m"]).await,
        ":0\r\n"
    );
}

/// A read-through prefetch that faults fails EVAL before the script runs,
/// so none of its writes land.
#[tokio::test]
async fn eval_fails_when_its_prefetch_faulted() {
    struct FaultingFetch(Arc<Store>);
    impl marekvs_engine::ReadThrough for FaultingFetch {
        fn fetch<'a>(
            &'a self,
            userkey: &'a [u8],
        ) -> std::pin::Pin<Box<dyn std::future::Future<Output = bool> + Send + 'a>> {
            // What a fetch's apply does: a shard job in the command's task
            // that reads the local record (here: a faulted read).
            Box::pin(async move {
                let k = ikey::string_key(userkey);
                self.0
                    .run_key(userkey, move |ctx| store::get_raw(ctx, &k).is_some())
                    .await
            })
        }
    }
    let (_d, e) = engine();
    let mut s = session();
    e.set_read_through(Arc::new(FaultingFetch(e.store.clone())));
    e.store.faults.fail_reads_matching(b"{p}a");
    let script = b"redis.call('SET', KEYS[2], 'x'); return 1";
    let reply = run(&e, &mut s, &[b"EVAL", script, b"2", b"{p}a", b"{p}b"]).await;
    assert_ioerr(&reply, "EVAL after a faulted prefetch");
    e.store.faults.clear();
    assert_eq!(run(&e, &mut s, &[b"EXISTS", b"{p}b"]).await, ":0\r\n");
}

/// A job nested inline inside a failed job (a redis.call inside a faulted
/// EVAL job) starts fenced, even though it runs in a command scope of its
/// own.
#[tokio::test]
async fn inline_jobs_inherit_the_enclosing_jobs_fault() {
    let (_d, e) = engine();
    let st = e.store.clone();
    let pid = marekvs_core::pid_of(b"n:key");
    let k = ikey::string_key(b"n:key");
    let rec = Envelope::new(RecordType::String, 1, 1).encode_with(b"v");
    let (st2, k2, r2) = (st.clone(), k.clone(), rec.clone());
    let fault = st
        .run(pid, move |_ctx| {
            fault::record("test", &"injected");
            let fut = fault::scoped(st2.run(pid, move |ctx| {
                put_raw(ctx, &k2, &r2);
            }));
            let mut fut = std::pin::pin!(fut);
            let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
            match fut.as_mut().poll(&mut cx) {
                std::task::Poll::Ready(((), fault)) => fault,
                std::task::Poll::Pending => panic!("inline run suspended"),
            }
        })
        .await;
    assert!(
        fault.is_some(),
        "the nested job must report the inherited fault"
    );
    let k3 = k.clone();
    assert_eq!(st.run(pid, move |ctx| store::get_raw(ctx, &k3)).await, None);
}

/// A future spawned by a command that has already faulted starts fenced.
#[tokio::test]
async fn inherited_scopes_start_failed() {
    let ((), outer) = fault::scoped(async {
        assert!(!fault::command_failed());
        let (inner_failed, _) = fault::inherit(async { fault::command_failed() }).await;
        assert!(!inner_failed);
        fault::report(Some("earlier".into()));
        let (inner_failed, fault) = tokio::spawn(fault::inherit(async { fault::command_failed() }))
            .await
            .unwrap();
        assert!(inner_failed);
        assert!(fault.is_some());
    })
    .await;
    assert!(outer.is_some());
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
