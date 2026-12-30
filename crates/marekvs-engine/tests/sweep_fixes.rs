//! Regression tests for the engine bug sweep: each test drives the full
//! command dispatcher (the same path a client takes) and asserts the Redis 7
//! reply. A panic anywhere here would abort a release server.

use std::future::Future;
use std::sync::Arc;

use marekvs_engine::reply::Reply;
use marekvs_engine::store::{Store, StoreConfig};
use marekvs_engine::{Engine, Session};
use marekvs_resp::ReplyBuf;

fn engine() -> (tempfile::TempDir, Arc<Engine>) {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(&StoreConfig {
        data_dir: dir.path().to_string_lossy().into_owned(),
        node_id: 7,
        shard_threads: 2,
        ..StoreConfig::default()
    })
    .unwrap();
    (dir, Engine::new(store))
}

/// Run one command through the dispatcher and return its structured reply.
async fn cmd(e: &Arc<Engine>, parts: &[&str]) -> Reply {
    let (tx, _rx) = tokio::sync::mpsc::unbounded_channel();
    let mut sess = Session::new(1, tx);
    sess.authenticated = true;
    let mut out = ReplyBuf::new(false);
    let args: Vec<Vec<u8>> = parts.iter().map(|p| p.as_bytes().to_vec()).collect();
    let name = parts[0].to_uppercase();
    marekvs_engine::cmd::dispatch(e, &mut sess, &name, args, &mut out).await
}

fn err(r: Reply) -> String {
    match r {
        Reply::Err(e) => e,
        other => panic!("expected error, got {other:?}"),
    }
}

fn int(r: Reply) -> i64 {
    match r {
        Reply::Int(n) => n,
        other => panic!("expected Int, got {other:?}"),
    }
}

fn arr_len(r: Reply) -> usize {
    match r {
        Reply::Array(v) => v.len(),
        // XREAD: a map in RESP3, `[key, entries]` pairs in RESP2.
        Reply::PairMap(v) => v.len(),
        other => panic!("expected Array, got {other:?}"),
    }
}

// ---- 15: PN counter slot overflow ----------------------------------------

#[tokio::test]
async fn incrby_decrby_overflow_is_checked_before_mutation() {
    let (_d, e) = engine();
    assert_eq!(
        int(cmd(&e, &["INCRBY", "c", "9223372036854775807"]).await),
        i64::MAX
    );
    assert_eq!(
        err(cmd(&e, &["INCR", "c"]).await),
        "ERR increment or decrement would overflow"
    );
    // The failed INCR must not have touched the state.
    assert_eq!(
        cmd(&e, &["GET", "c"]).await,
        Reply::Bulk(i64::MAX.to_string().into_bytes())
    );
    assert_eq!(
        int(cmd(&e, &["DECRBY", "c", "9223372036854775807"]).await),
        0
    );
    // Cycling pos/neg totals toward 2^64: the u64 slot must refuse, not
    // silently saturate, and the logical value must stay exact throughout.
    let mut refused = false;
    for _ in 0..4 {
        let r = cmd(&e, &["INCRBY", "c", "9223372036854775807"]).await;
        if let Reply::Err(m) = &r {
            assert_eq!(m, "ERR increment or decrement would overflow");
            refused = true;
            break;
        }
        assert_eq!(r, Reply::Int(i64::MAX));
        assert_eq!(
            int(cmd(&e, &["DECRBY", "c", "9223372036854775807"]).await),
            0
        );
    }
    assert!(refused, "slot saturation must surface as an error");
    assert_eq!(cmd(&e, &["GET", "c"]).await, Reply::Bulk(b"0".to_vec()));
}

// ---- 12: DECRBY i64::MIN ---------------------------------------------------

#[tokio::test]
async fn decrby_i64_min_is_an_error_not_a_wrap() {
    let (_d, e) = engine();
    assert_eq!(
        err(cmd(&e, &["DECRBY", "k", "-9223372036854775808"]).await),
        "ERR decrement would overflow"
    );
    assert_eq!(cmd(&e, &["GET", "k"]).await, Reply::Null);
    // INCRBY by i64::MIN is representable and fine.
    assert_eq!(
        int(cmd(&e, &["INCRBY", "k", "-9223372036854775808"]).await),
        i64::MIN
    );
}

// ---- 10/11: expiry deadlines ---------------------------------------------

const MAXI: &str = "9223372036854775807";

#[tokio::test]
async fn ttl_arguments_that_overflow_or_are_not_positive_are_rejected() {
    let (_d, e) = engine();
    let bad = |c: &str| format!("ERR invalid expire time in '{c}' command");
    for (args, name) in [
        (vec!["SET", "k", "v", "EX", MAXI], "set"),
        (vec!["SET", "k", "v", "PX", MAXI], "set"),
        (vec!["SET", "k", "v", "EXAT", MAXI], "set"),
        (vec!["SET", "k", "v", "EX", "0"], "set"),
        (vec!["SET", "k", "v", "PX", "0"], "set"),
        (vec!["SET", "k", "v", "EXAT", "0"], "set"),
        (vec!["SET", "k", "v", "PXAT", "0"], "set"),
        (vec!["SET", "k", "v", "EX", "-5"], "set"),
        (vec!["SETEX", "k", MAXI, "v"], "setex"),
        (vec!["SETEX", "k", "0", "v"], "setex"),
        (vec!["SETEX", "k", "-1", "v"], "setex"),
        (vec!["PSETEX", "k", MAXI, "v"], "psetex"),
        (vec!["PSETEX", "k", "0", "v"], "psetex"),
        (vec!["GETEX", "k", "EX", MAXI], "getex"),
        (vec!["GETEX", "k", "EX", "0"], "getex"),
        (vec!["GETEX", "k", "EXAT", "0"], "getex"),
        (vec!["GETEX", "k", "PX", "-1"], "getex"),
    ] {
        assert_eq!(err(cmd(&e, &args).await), bad(name), "{args:?}");
    }
    // A rejected SET must not have written anything.
    assert_eq!(cmd(&e, &["GET", "k"]).await, Reply::Null);

    cmd(&e, &["SET", "k", "v"]).await;
    for (args, name) in [
        (vec!["EXPIRE", "k", MAXI], "expire"),
        (vec!["PEXPIRE", "k", MAXI], "pexpire"),
        (vec!["EXPIREAT", "k", MAXI], "expireat"),
        (vec!["EXPIRE", "k", "-9223372036854775808"], "expire"),
    ] {
        assert_eq!(err(cmd(&e, &args).await), bad(name), "{args:?}");
    }
    assert_eq!(
        int(cmd(&e, &["TTL", "k"]).await),
        -1,
        "key must keep no TTL"
    );

    cmd(&e, &["HSET", "h", "f", "1"]).await;
    for args in [
        vec!["HEXPIRE", "h", MAXI, "FIELDS", "1", "f"],
        vec!["HPEXPIRE", "h", MAXI, "FIELDS", "1", "f"],
        vec!["HEXPIREAT", "h", MAXI, "FIELDS", "1", "f"],
    ] {
        let m = err(cmd(&e, &args).await);
        assert!(
            m.starts_with("ERR invalid expire time in '"),
            "{args:?}: {m}"
        );
    }
    assert_eq!(
        err(cmd(&e, &["EXPIREMEMBER", "h", "f", MAXI]).await),
        bad("expiremember")
    );
}

#[tokio::test]
async fn absolute_deadline_zero_never_means_persist() {
    let (_d, e) = engine();
    cmd(&e, &["SET", "k", "v", "EX", "100"]).await;
    // EXPIREAT 0 / negative is "in the past": the key is deleted, not persisted.
    assert_eq!(int(cmd(&e, &["EXPIREAT", "k", "0"]).await), 1);
    assert_eq!(cmd(&e, &["GET", "k"]).await, Reply::Null);

    cmd(&e, &["HSET", "h", "f", "1", "g", "2"]).await;
    cmd(&e, &["HEXPIRE", "h", "100", "FIELDS", "1", "f"]).await;
    // HEXPIREAT 0 on a field with a TTL must delete it (2), not clear its TTL.
    assert_eq!(
        cmd(&e, &["HEXPIREAT", "h", "0", "FIELDS", "1", "f"]).await,
        Reply::Array(vec![Reply::Int(2)])
    );
    assert_eq!(cmd(&e, &["HEXISTS", "h", "f"]).await, Reply::Int(0));
    // Valid TTLs still work.
    assert_eq!(cmd(&e, &["SET", "a", "v", "EX", "100"]).await, Reply::ok());
    let ttl = int(cmd(&e, &["TTL", "a"]).await);
    assert!((99..=100).contains(&ttl), "ttl {ttl}");
    assert_eq!(int(cmd(&e, &["EXPIRE", "a", "50"]).await), 1);
}

// ---- 9: EXPIRE NX/XX/GT/LT -------------------------------------------------

#[tokio::test]
async fn expire_honours_nx_xx_gt_lt() {
    let (_d, e) = engine();
    // missing key
    assert_eq!(int(cmd(&e, &["EXPIRE", "nokey", "10", "NX"]).await), 0);

    cmd(&e, &["SET", "k", "v"]).await;
    // no TTL: XX fails, GT fails (no TTL == infinite), LT and NX pass.
    assert_eq!(int(cmd(&e, &["EXPIRE", "k", "100", "XX"]).await), 0);
    assert_eq!(int(cmd(&e, &["EXPIRE", "k", "100", "GT"]).await), 0);
    assert_eq!(int(cmd(&e, &["TTL", "k"]).await), -1);
    assert_eq!(int(cmd(&e, &["EXPIRE", "k", "100", "NX"]).await), 1);
    // now has a TTL: NX fails.
    assert_eq!(int(cmd(&e, &["EXPIRE", "k", "200", "NX"]).await), 0);
    assert_eq!(int(cmd(&e, &["EXPIRE", "k", "200", "GT"]).await), 1);
    assert_eq!(int(cmd(&e, &["EXPIRE", "k", "150", "GT"]).await), 0);
    assert_eq!(int(cmd(&e, &["EXPIRE", "k", "150", "LT"]).await), 1);
    assert_eq!(int(cmd(&e, &["EXPIRE", "k", "300", "LT"]).await), 0);
    assert_eq!(int(cmd(&e, &["PEXPIRE", "k", "100000", "XX"]).await), 1);
    let ttl = int(cmd(&e, &["TTL", "k"]).await);
    assert!((99..=100).contains(&ttl), "ttl {ttl}");
    // LT on a key without TTL sets it.
    cmd(&e, &["SET", "j", "v"]).await;
    assert_eq!(int(cmd(&e, &["EXPIRE", "j", "50", "LT"]).await), 1);
    // Combined options: GT + XX is fine.
    assert_eq!(int(cmd(&e, &["EXPIRE", "j", "80", "XX", "GT"]).await), 1);
    // A passing condition with a past time deletes the key.
    assert_eq!(int(cmd(&e, &["EXPIREAT", "j", "1", "XX"]).await), 1);
    assert_eq!(int(cmd(&e, &["EXISTS", "j"]).await), 0);
    // A failing condition does not delete, even with a past time.
    assert_eq!(int(cmd(&e, &["EXPIREAT", "k", "1", "NX"]).await), 0);
    assert_eq!(int(cmd(&e, &["EXISTS", "k"]).await), 1);

    // Errors.
    let nx_msg = "ERR NX and XX, GT or LT options at the same time are not compatible";
    assert_eq!(
        err(cmd(&e, &["EXPIRE", "k", "10", "NX", "XX"]).await),
        nx_msg
    );
    assert_eq!(
        err(cmd(&e, &["EXPIRE", "k", "10", "NX", "GT"]).await),
        nx_msg
    );
    assert_eq!(
        err(cmd(&e, &["EXPIRE", "k", "10", "LT", "NX"]).await),
        nx_msg
    );
    assert_eq!(
        err(cmd(&e, &["EXPIRE", "k", "10", "GT", "LT"]).await),
        "ERR GT and LT options at the same time are not compatible"
    );
    assert_eq!(
        err(cmd(&e, &["EXPIRE", "k", "10", "BOGUS"]).await),
        "ERR Unsupported option BOGUS"
    );
    // Errors leave the TTL untouched.
    assert!(int(cmd(&e, &["TTL", "k"]).await) > 0);
}

// ---- 8: SET NX/XX/MSETNX see keys of any type ---------------------------------

#[tokio::test]
async fn set_nx_xx_and_msetnx_treat_any_type_as_existing() {
    let (_d, e) = engine();
    cmd(&e, &["HSET", "h", "f", "1"]).await;
    cmd(&e, &["RPUSH", "l", "a"]).await;
    // NX on a hash: refused, hash untouched.
    assert_eq!(cmd(&e, &["SET", "h", "x", "NX"]).await, Reply::Null);
    assert_eq!(cmd(&e, &["TYPE", "h"]).await, Reply::Simple("hash"));
    assert_eq!(int(cmd(&e, &["SETNX", "l", "x"]).await), 0);
    assert_eq!(int(cmd(&e, &["MSETNX", "fresh", "1", "h", "2"]).await), 0);
    assert_eq!(int(cmd(&e, &["EXISTS", "fresh"]).await), 0);
    // XX on a missing key: refused; on a hash: allowed and replaces it.
    assert_eq!(cmd(&e, &["SET", "nokey", "x", "XX"]).await, Reply::Null);
    assert_eq!(cmd(&e, &["SET", "h", "x", "XX"]).await, Reply::ok());
    assert_eq!(cmd(&e, &["GET", "h"]).await, Reply::Bulk(b"x".to_vec()));
    assert_eq!(cmd(&e, &["TYPE", "h"]).await, Reply::Simple("string"));
    // The old hash is gone for good, not shadowed: DEL leaves nothing behind.
    // (SET XX read the key and deleted the hash; a blind plain SET leaves it
    // shadowed and DEL cleans it up, covered below.)
    assert_eq!(int(cmd(&e, &["DEL", "h"]).await), 1);
    assert_eq!(int(cmd(&e, &["EXISTS", "h"]).await), 0);
    assert_eq!(cmd(&e, &["HGETALL", "h"]).await, Reply::Map(vec![]));
    // A plain SET is blind (no reads), so it only shadows a collection; deleting
    // the string must not resurrect it.
    cmd(&e, &["HSET", "h2", "f", "1"]).await;
    assert_eq!(cmd(&e, &["SET", "h2", "x"]).await, Reply::ok());
    assert_eq!(cmd(&e, &["GETDEL", "h2"]).await, Reply::Bulk(b"x".to_vec()));
    assert_eq!(int(cmd(&e, &["EXISTS", "h2"]).await), 0);
    assert_eq!(cmd(&e, &["HGETALL", "h2"]).await, Reply::Map(vec![]));
    // Plain SET over a list replaces it too.
    assert_eq!(cmd(&e, &["SET", "l", "s"]).await, Reply::ok());
    assert_eq!(int(cmd(&e, &["DEL", "l"]).await), 1);
    assert_eq!(int(cmd(&e, &["EXISTS", "l"]).await), 0);
    assert_eq!(int(cmd(&e, &["LLEN", "l"]).await), 0);
    // SET GET over a non-string is WRONGTYPE and must not clobber it.
    cmd(&e, &["SADD", "s", "m"]).await;
    assert!(err(cmd(&e, &["SET", "s", "v", "GET"]).await).starts_with("WRONGTYPE"));
    assert_eq!(int(cmd(&e, &["SCARD", "s"]).await), 1);
}

// ---- 4: string size cap -----------------------------------------------------

#[tokio::test]
async fn setrange_refuses_to_grow_past_512mb_without_allocating() {
    let (_d, e) = engine();
    let too_big = "ERR string exceeds maximum allowed size (proto-max-bulk-len)";
    // offset + len = 536870913 > 512 MiB; must be refused before any resize.
    assert_eq!(
        err(cmd(&e, &["SETRANGE", "k", "536870912", "x"]).await),
        too_big
    );
    assert_eq!(err(cmd(&e, &["SETRANGE", "k", MAXI, "x"]).await), too_big);
    assert_eq!(int(cmd(&e, &["EXISTS", "k"]).await), 0);
    // An empty patch never grows anything, whatever the offset.
    assert_eq!(int(cmd(&e, &["SETRANGE", "k", MAXI, ""]).await), 0);
    // Small writes still work and zero-pad.
    assert_eq!(int(cmd(&e, &["SETRANGE", "k", "3", "ab"]).await), 5);
    assert_eq!(
        cmd(&e, &["GET", "k"]).await,
        Reply::Bulk(b"\0\0\0ab".to_vec())
    );
}

// ---- 1: numkeys overflow ----------------------------------------------------

#[tokio::test]
async fn numkeys_larger_than_the_arguments_is_an_error_not_a_panic() {
    let (_d, e) = engine();
    cmd(&e, &["ZADD", "z", "1", "a"]).await;
    let huge = "18446744073709551615";
    for args in [
        vec!["ZUNION", huge, "z"],
        vec!["ZINTER", huge, "z"],
        vec!["ZDIFF", huge, "z"],
        vec!["ZUNIONSTORE", "d", huge, "z"],
        vec!["ZINTERSTORE", "d", huge, "z"],
        vec!["ZDIFFSTORE", "d", huge, "z"],
        vec!["ZINTERCARD", huge, "z"],
        vec!["ZMPOP", huge, "z", "MIN"],
        vec!["BZMPOP", "0.01", huge, "z", "MIN"],
        vec!["LMPOP", huge, "l", "LEFT"],
        vec!["LMPOP", MAXI, "l", "LEFT"],
        vec!["BLMPOP", "0.01", huge, "l", "LEFT"],
        vec!["SINTERCARD", huge, "s"],
        vec!["ZUNION", "5", "z"],
        vec!["EVAL", "return 1", MAXI],
    ] {
        let m = err(cmd(&e, &args).await);
        assert!(m.starts_with("ERR "), "{args:?}: {m}");
    }
    // Sane forms still work.
    assert_eq!(arr_len(cmd(&e, &["ZUNION", "1", "z"]).await), 1);
}

// ---- 2: pop COUNT must not pre-allocate the client's number -----------------

#[tokio::test]
async fn pop_with_huge_count_does_not_allocate_or_panic() {
    let (_d, e) = engine();
    for count in [MAXI, "4611686018427387904", "1152921504606846976"] {
        // Missing key: no allocation of `count` slots either.
        assert_eq!(cmd(&e, &["LPOP", "nol", count]).await, Reply::NullArray);
        assert_eq!(cmd(&e, &["RPOP", "nol", count]).await, Reply::NullArray);
        assert_eq!(arr_len(cmd(&e, &["ZPOPMIN", "noz", count]).await), 0);
        assert_eq!(arr_len(cmd(&e, &["ZPOPMAX", "noz", count]).await), 0);
        assert_eq!(
            cmd(&e, &["LMPOP", "1", "nol", "LEFT", "COUNT", count]).await,
            Reply::NullArray
        );
        assert_eq!(
            cmd(&e, &["ZMPOP", "1", "noz", "MIN", "COUNT", count]).await,
            Reply::NullArray
        );
        assert_eq!(
            cmd(&e, &["BLMPOP", "0.01", "1", "nol", "LEFT", "COUNT", count]).await,
            Reply::NullArray
        );
        assert_eq!(
            cmd(&e, &["BZMPOP", "0.01", "1", "noz", "MIN", "COUNT", count]).await,
            Reply::NullArray
        );
    }
    // Existing keys: every element comes back, the count is just an upper bound.
    cmd(&e, &["RPUSH", "l", "a", "b", "c"]).await;
    assert_eq!(arr_len(cmd(&e, &["LPOP", "l", MAXI]).await), 3);
    cmd(&e, &["RPUSH", "l", "a", "b", "c"]).await;
    assert_eq!(
        arr_len(cmd(&e, &["LMPOP", "1", "l", "RIGHT", "COUNT", MAXI]).await),
        2
    );
    cmd(&e, &["ZADD", "z", "1", "a", "2", "b"]).await;
    assert_eq!(arr_len(cmd(&e, &["ZPOPMAX", "z", MAXI]).await), 4);
    cmd(&e, &["ZADD", "z", "1", "a", "2", "b"]).await;
    assert_eq!(
        arr_len(cmd(&e, &["ZMPOP", "1", "z", "MAX", "COUNT", MAXI]).await),
        2
    );
}

// ---- 3 / 14: SRANDMEMBER / ZRANDMEMBER / HRANDFIELD counts ---------------------

#[tokio::test]
async fn random_member_counts_are_range_checked() {
    let (_d, e) = engine();
    cmd(&e, &["SADD", "s", "a", "b"]).await;
    cmd(&e, &["ZADD", "z", "1", "a", "2", "b"]).await;
    cmd(&e, &["HSET", "h", "a", "1", "b", "2"]).await;
    let min = "-9223372036854775808";
    let out_of_range = "ERR value is out of range";
    // i64::MIN panicked (abs overflow); huge negatives allocated without bound.
    for args in [
        vec!["SRANDMEMBER", "s", min],
        vec!["SRANDMEMBER", "s", "-9223372036854775807"],
        vec!["SRANDMEMBER", "s", "-4611686018427387904"],
        vec!["ZRANDMEMBER", "z", min],
        vec!["ZRANDMEMBER", "z", "-4611686018427387904"],
        vec!["ZRANDMEMBER", "z", MAXI],
        vec!["ZRANDMEMBER", "z", min, "WITHSCORES"],
        vec!["HRANDFIELD", "h", min],
        vec!["HRANDFIELD", "h", "-4611686018427387904"],
        vec!["HRANDFIELD", "h", MAXI],
    ] {
        assert_eq!(err(cmd(&e, &args).await), out_of_range, "{args:?}");
    }
    // Missing keys obey the same range check.
    assert_eq!(
        err(cmd(&e, &["SRANDMEMBER", "nokey", min]).await),
        out_of_range
    );
    // Non-integer count is an error, not "no count".
    for args in [
        vec!["SRANDMEMBER", "s", "x"],
        vec!["ZRANDMEMBER", "z", "x"],
        vec!["HRANDFIELD", "h", "1.5"],
    ] {
        assert_eq!(
            err(cmd(&e, &args).await),
            "ERR value is not an integer or out of range",
            "{args:?}"
        );
    }
    // Valid forms.
    assert_eq!(arr_len(cmd(&e, &["SRANDMEMBER", "s", "-5"]).await), 5);
    assert_eq!(arr_len(cmd(&e, &["SRANDMEMBER", "s", "10"]).await), 2);
    assert_eq!(arr_len(cmd(&e, &["SRANDMEMBER", "s", MAXI]).await), 2);
    assert_eq!(arr_len(cmd(&e, &["ZRANDMEMBER", "z", "-5"]).await), 5);
    assert_eq!(
        arr_len(cmd(&e, &["ZRANDMEMBER", "z", "-5", "WITHSCORES"]).await),
        10
    );
    assert_eq!(arr_len(cmd(&e, &["ZRANDMEMBER", "z", "10"]).await), 2);
}

#[tokio::test]
async fn hrandfield_negative_count_repeats_and_returns_abs_count() {
    let (_d, e) = engine();
    cmd(&e, &["HSET", "h", "a", "1", "b", "2"]).await;
    assert_eq!(arr_len(cmd(&e, &["HRANDFIELD", "h", "-7"]).await), 7);
    assert_eq!(
        arr_len(cmd(&e, &["HRANDFIELD", "h", "-7", "WITHVALUES"]).await),
        14
    );
    // Positive counts are distinct and capped at the hash size.
    assert_eq!(arr_len(cmd(&e, &["HRANDFIELD", "h", "7"]).await), 2);
    assert_eq!(
        arr_len(cmd(&e, &["HRANDFIELD", "h", "7", "WITHVALUES"]).await),
        4
    );
    assert_eq!(arr_len(cmd(&e, &["HRANDFIELD", "h", "0"]).await), 0);
    assert_eq!(
        err(cmd(&e, &["HRANDFIELD", "h", "2", "BOGUS"]).await),
        "ERR syntax error"
    );
    assert_eq!(arr_len(cmd(&e, &["HRANDFIELD", "nokey", "-3"]).await), 0);
    assert_eq!(cmd(&e, &["HRANDFIELD", "nokey"]).await, Reply::Null);
}

// ---- 5: timeouts -------------------------------------------------------------

#[tokio::test]
async fn blocking_and_debug_sleep_timeouts_are_validated() {
    let (_d, e) = engine();
    let cases: &[(&str, &str)] = &[
        ("-1", "ERR timeout is negative"),
        ("-0.5", "ERR timeout is negative"),
        ("inf", "ERR timeout is out of range"),
        ("+inf", "ERR timeout is out of range"),
        ("1e300", "ERR timeout is out of range"),
        ("18446744073709551616", "ERR timeout is out of range"),
        ("abc", "ERR timeout is not a float or out of range"),
        ("nan", "ERR timeout is not a float or out of range"),
        ("", "ERR timeout is not a float or out of range"),
    ];
    for (t, want) in cases {
        for args in [
            vec!["BLPOP", "k", t],
            vec!["BRPOP", "k", t],
            vec!["BLMOVE", "a", "b", "LEFT", "RIGHT", t],
            vec!["BRPOPLPUSH", "a", "b", t],
            vec!["BLMPOP", t, "1", "k", "LEFT"],
            vec!["BZPOPMIN", "k", t],
            vec!["BZPOPMAX", "k", t],
            vec!["BZMPOP", t, "1", "k", "MIN"],
        ] {
            assert_eq!(err(cmd(&e, &args).await), *want, "{args:?}");
        }
        if !t.is_empty() {
            assert_eq!(
                err(cmd(&e, &["DEBUG", "SLEEP", t]).await),
                *want,
                "DEBUG SLEEP {t}"
            );
        }
    }
    // Valid timeouts still work and time out normally.
    assert_eq!(cmd(&e, &["BLPOP", "k", "0.01"]).await, Reply::NullArray);
    assert_eq!(cmd(&e, &["DEBUG", "SLEEP", "0"]).await, Reply::ok());
    assert_eq!(cmd(&e, &["DEBUG", "SLEEP", "0.01"]).await, Reply::ok());
}

// ---- 6: RENAME onto itself ---------------------------------------------------

#[tokio::test]
async fn rename_same_key_keeps_it() {
    let (_d, e) = engine();
    cmd(&e, &["SET", "k", "v"]).await;
    cmd(&e, &["HSET", "h", "f", "1"]).await;
    assert_eq!(cmd(&e, &["RENAME", "k", "k"]).await, Reply::ok());
    assert_eq!(cmd(&e, &["GET", "k"]).await, Reply::Bulk(b"v".to_vec()));
    assert_eq!(int(cmd(&e, &["RENAMENX", "k", "k"]).await), 0);
    assert_eq!(cmd(&e, &["GET", "k"]).await, Reply::Bulk(b"v".to_vec()));
    assert_eq!(cmd(&e, &["RENAME", "h", "h"]).await, Reply::ok());
    assert_eq!(
        cmd(&e, &["HGET", "h", "f"]).await,
        Reply::Bulk(b"1".to_vec())
    );
    // Missing key is still an error, same key or not.
    assert_eq!(
        err(cmd(&e, &["RENAME", "nokey", "nokey"]).await),
        "ERR no such key"
    );
    assert_eq!(
        err(cmd(&e, &["RENAMENX", "nokey", "nokey"]).await),
        "ERR no such key"
    );
}

// ---- 13: XADD id overflow ---------------------------------------------------------

#[tokio::test]
async fn xadd_id_increment_never_wraps() {
    let (_d, e) = engine();
    let max = "18446744073709551615";
    let smaller =
        "ERR The ID specified in XADD is equal or smaller than the target stream top item";
    // ms-* when the last seq of that ms is u64::MAX: nothing fits.
    assert_eq!(
        cmd(&e, &["XADD", "s", &format!("7-{max}"), "f", "v"]).await,
        Reply::Bulk(format!("7-{max}").into_bytes())
    );
    assert_eq!(err(cmd(&e, &["XADD", "s", "7-*", "f", "v"]).await), smaller);
    assert_eq!(int(cmd(&e, &["XLEN", "s"]).await), 1);
    // `*` just moves on to the current time; the stream is not exhausted.
    assert!(matches!(
        cmd(&e, &["XADD", "s", "*", "f", "v"]).await,
        Reply::Bulk(_)
    ));
    // Last id MAX-MAX: nothing can follow, with `*`, `ms-*` or an explicit id.
    let id = format!("{max}-{max}");
    assert_eq!(
        cmd(&e, &["XADD", "t", &id, "f", "v"]).await,
        Reply::Bulk(id.clone().into_bytes())
    );
    assert_eq!(
        err(cmd(&e, &["XADD", "t", "*", "f", "v"]).await),
        "ERR The stream has exhausted the last possible ID, unable to add more items"
    );
    assert_eq!(
        err(cmd(&e, &["XADD", "t", &format!("{max}-*"), "f", "v"]).await),
        smaller
    );
    assert_eq!(int(cmd(&e, &["XLEN", "t"]).await), 1);
    // 0-* on an empty stream is 0-1, never the invalid 0-0.
    assert_eq!(
        cmd(&e, &["XADD", "u", "0-*", "f", "v"]).await,
        Reply::Bulk(b"0-1".to_vec())
    );
}

// ---- 7: scripts and movable keys / cross-shard refusal ---------------------------------

/// Two keys that live on different shards of the 2-shard test store.
fn keys_on_different_shards(e: &Arc<Engine>) -> (String, String) {
    let shard = |k: &str| e.store.shard_of(marekvs_core::pid_of(k.as_bytes()));
    let a = "a0".to_string();
    for i in 1..1000 {
        let b = format!("b{i}");
        if shard(&b) != shard(&a) {
            return (a, b);
        }
    }
    panic!("no two keys on different shards");
}

#[tokio::test]
async fn script_cannot_touch_undeclared_keys_through_movable_key_commands() {
    let (_d, e) = engine();
    let (a, b) = keys_on_different_shards(&e);
    cmd(&e, &["RPUSH", &b, "1", "2", "3"]).await;
    // Every command below names `b` through numkeys/STREAMS, not a fixed
    // position; `b` is not in KEYS, so none may run.
    let scripts = [
        format!("return redis.call('LMPOP','1','{b}','LEFT')"),
        format!("return redis.call('ZMPOP','1','{b}','MIN')"),
        format!("return redis.call('ZUNIONSTORE','{a}','1','{b}')"),
        format!("return redis.call('ZUNION','1','{b}')"),
        format!("return redis.call('ZINTERCARD','1','{b}')"),
        format!("return redis.call('SINTERCARD','1','{b}')"),
        format!("return redis.call('XREAD','COUNT','1','STREAMS','{b}','0')"),
        // Declared destination, undeclared source of a 2-key ZUNIONSTORE.
        format!("return redis.call('ZUNIONSTORE',KEYS[1],'2',KEYS[1],'{b}')"),
    ];
    for s in &scripts {
        let r = cmd(&e, &["EVAL", s, "1", &a]).await;
        let m = err(r);
        assert!(m.contains("undeclared key"), "{s}: {m}");
    }
    // Nothing was popped or stored.
    assert_eq!(int(cmd(&e, &["LLEN", &b]).await), 3);
    assert_eq!(int(cmd(&e, &["EXISTS", &a]).await), 0);
    // Declared movable keys work, on the same shard.
    cmd(&e, &["RPUSH", "{t}l", "x", "y"]).await;
    let r = cmd(
        &e,
        &[
            "EVAL",
            "return redis.call('LMPOP','1',KEYS[1],'LEFT')",
            "1",
            "{t}l",
        ],
    )
    .await;
    assert_eq!(arr_len(r), 2);
    cmd(&e, &["ZADD", "{t}z", "1", "m"]).await;
    let r = cmd(
        &e,
        &[
            "EVAL",
            "return redis.call('ZUNIONSTORE',KEYS[2],'1',KEYS[1])",
            "2",
            "{t}z",
            "{t}d",
        ],
    )
    .await;
    assert_eq!(r, Reply::Int(1));
}

#[tokio::test]
async fn no_suspend_scope_refuses_cross_shard_jobs_before_sending_them() {
    use std::sync::atomic::{AtomicBool, Ordering};
    let (_d, e) = engine();
    let (_, b) = keys_on_different_shards(&e);
    let ran = Arc::new(AtomicBool::new(false));
    let flag = ran.clone();
    // The test thread is not a shard thread, so this run would go through the
    // queue. Inside a no-suspend scope it must stay Pending WITHOUT sending.
    {
        let _scope = marekvs_engine::store::forbid_suspend();
        let mut fut = Box::pin(e.store.run_key(b.as_bytes(), move |_| {
            flag.store(true, Ordering::SeqCst);
        }));
        let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
        assert!(fut.as_mut().poll(&mut cx).is_pending());
    }
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    assert!(
        !ran.load(Ordering::SeqCst),
        "the job was sent before the refusal"
    );
    // Outside the scope the same call runs normally.
    let flag = ran.clone();
    e.store
        .run_key(b.as_bytes(), move |_| flag.store(true, Ordering::SeqCst))
        .await;
    assert!(ran.load(Ordering::SeqCst));
}

// ---- 16: SMOVE / LMOVE with a wrong-typed destination --------------------------------

#[tokio::test]
async fn smove_and_lmove_never_lose_the_element_on_a_wrongtype_destination() {
    let (_d, e) = engine();
    let (a, b) = keys_on_different_shards(&e);
    // Same-shard pair via a shared hash tag, cross-shard pair from above.
    for (src, dst) in [("{x}src", "{x}dst"), (a.as_str(), b.as_str())] {
        // SMOVE
        cmd(&e, &["DEL", src]).await;
        cmd(&e, &["DEL", dst]).await;
        cmd(&e, &["SADD", src, "m", "n"]).await;
        cmd(&e, &["SET", dst, "str"]).await;
        assert!(err(cmd(&e, &["SMOVE", src, dst, "m"]).await).starts_with("WRONGTYPE"));
        assert_eq!(
            int(cmd(&e, &["SISMEMBER", src, "m"]).await),
            1,
            "{src}->{dst}"
        );
        assert_eq!(int(cmd(&e, &["SCARD", src]).await), 2);
        cmd(&e, &["DEL", dst]).await;
        assert_eq!(int(cmd(&e, &["SMOVE", src, dst, "m"]).await), 1);
        assert_eq!(int(cmd(&e, &["SISMEMBER", dst, "m"]).await), 1);
        assert_eq!(int(cmd(&e, &["SISMEMBER", src, "m"]).await), 0);
        // A missing source answers 0 before the destination's type is looked at.
        cmd(&e, &["DEL", src]).await;
        cmd(&e, &["SET", dst, "str"]).await;
        assert_eq!(int(cmd(&e, &["SMOVE", src, dst, "m"]).await), 0);

        // LMOVE
        cmd(&e, &["DEL", src]).await;
        cmd(&e, &["DEL", dst]).await;
        cmd(&e, &["RPUSH", src, "1", "2", "3"]).await;
        cmd(&e, &["SET", dst, "str"]).await;
        assert!(err(cmd(&e, &["LMOVE", src, dst, "LEFT", "RIGHT"]).await).starts_with("WRONGTYPE"));
        assert!(err(cmd(&e, &["RPOPLPUSH", src, dst]).await).starts_with("WRONGTYPE"));
        assert_eq!(int(cmd(&e, &["LLEN", src]).await), 3, "{src}->{dst}");
        cmd(&e, &["DEL", dst]).await;
        assert_eq!(
            cmd(&e, &["LMOVE", src, dst, "LEFT", "RIGHT"]).await,
            Reply::Bulk(b"1".to_vec())
        );
        assert_eq!(
            cmd(&e, &["LRANGE", dst, "0", "-1"]).await,
            Reply::Array(vec![Reply::Bulk(b"1".to_vec())])
        );
        assert_eq!(int(cmd(&e, &["LLEN", src]).await), 2);
        // Empty source wins over a bad destination (nil).
        cmd(&e, &["DEL", src]).await;
        cmd(&e, &["SET", dst, "str"]).await;
        assert_eq!(
            cmd(&e, &["LMOVE", src, dst, "LEFT", "LEFT"]).await,
            Reply::Null
        );
    }
}

// ---- 17: AUTH / HELLO AUTH ---------------------------------------------------------

#[tokio::test]
async fn auth_and_hello_auth_accept_exactly_the_password() {
    let (_d, e) = engine();
    *e.requirepass.write() = "hunter2".to_string();
    let run = |args: &'static [&'static str]| {
        let e = e.clone();
        async move {
            let (tx, _rx) = tokio::sync::mpsc::unbounded_channel();
            let mut sess = Session::new(9, tx);
            sess.authenticated = false;
            let mut out = ReplyBuf::new(false);
            let name = args[0].to_uppercase();
            let v = args.iter().map(|a| a.as_bytes().to_vec()).collect();
            let r = marekvs_engine::cmd::dispatch(&e, &mut sess, &name, v, &mut out).await;
            (r, sess.authenticated)
        }
    };
    assert_eq!(run(&["AUTH", "hunter2"]).await, (Reply::ok(), true));
    assert_eq!(
        run(&["AUTH", "someone", "hunter2"]).await,
        (Reply::ok(), true)
    );
    for bad in ["hunter3", "hunter", "hunter22", "Hunter2", ""] {
        let args: &'static [&'static str] = Box::leak(Box::new([
            "AUTH",
            Box::leak(bad.to_string().into_boxed_str()),
        ]));
        let (r, authed) = run(args).await;
        assert!(err(r).starts_with("WRONGPASS"), "{bad:?}");
        assert!(!authed);
    }
    let (r, authed) = run(&["HELLO", "3", "AUTH", "u", "hunter2"]).await;
    assert!(matches!(r, Reply::Map(_)));
    assert!(authed);
    let (r, authed) = run(&["HELLO", "3", "AUTH", "u", "nope"]).await;
    assert!(err(r).starts_with("WRONGPASS"));
    assert!(!authed);
}

// ---- 18: lower-priority items -------------------------------------------------------

#[tokio::test]
async fn zrange_limit_with_negative_offset_is_empty() {
    let (_d, e) = engine();
    cmd(&e, &["ZADD", "z", "1", "a", "2", "b", "3", "c"]).await;
    for args in [
        vec![
            "ZRANGE", "z", "-inf", "+inf", "BYSCORE", "LIMIT", "-1", "10",
        ],
        vec!["ZRANGE", "z", "-", "+", "BYLEX", "LIMIT", "-1", "10"],
        vec!["ZRANGEBYSCORE", "z", "-inf", "+inf", "LIMIT", "-1", "10"],
        vec!["ZREVRANGEBYSCORE", "z", "+inf", "-inf", "LIMIT", "-1", "10"],
        vec!["ZRANGEBYLEX", "z", "-", "+", "LIMIT", "-1", "10"],
    ] {
        assert_eq!(arr_len(cmd(&e, &args).await), 0, "{args:?}");
    }
    // Offset 0 and a negative COUNT (= all) still work.
    assert_eq!(
        arr_len(
            cmd(
                &e,
                &["ZRANGE", "z", "-inf", "+inf", "BYSCORE", "LIMIT", "1", "-1"]
            )
            .await
        ),
        2
    );
}

#[tokio::test]
async fn xread_rejects_invalid_ids() {
    let (_d, e) = engine();
    cmd(&e, &["XADD", "s", "1-1", "f", "v"]).await;
    let bad = "ERR Invalid stream ID specified as stream command argument";
    assert_eq!(
        err(cmd(&e, &["XREAD", "STREAMS", "s", "garbage"]).await),
        bad
    );
    assert_eq!(err(cmd(&e, &["XREAD", "STREAMS", "s", "1-x"]).await), bad);
    // Validated before anything is read: a good stream before a bad id still errors.
    assert_eq!(
        err(cmd(&e, &["XREAD", "STREAMS", "s", "s", "0", "nope"]).await),
        bad
    );
    assert_eq!(arr_len(cmd(&e, &["XREAD", "STREAMS", "s", "0"]).await), 1);
    assert_eq!(
        cmd(&e, &["XREAD", "STREAMS", "s", "$"]).await,
        Reply::NullArray
    );
}

#[tokio::test]
async fn scan_family_validates_count_and_match() {
    let (_d, e) = engine();
    cmd(&e, &["HSET", "h", "a", "1", "b", "2"]).await;
    cmd(&e, &["SADD", "s", "a", "b"]).await;
    cmd(&e, &["ZADD", "z", "1", "a", "2", "b"]).await;
    for k in ["HSCAN", "SSCAN", "ZSCAN"] {
        let key = k[..1].to_lowercase();
        assert_eq!(
            err(cmd(&e, &[k, &key, "0", "COUNT", "x"]).await),
            "ERR value is not an integer or out of range",
            "{k}"
        );
        assert_eq!(
            err(cmd(&e, &[k, &key, "0", "COUNT", "0"]).await),
            "ERR syntax error",
            "{k}"
        );
        assert_eq!(
            err(cmd(&e, &[k, &key, "0", "COUNT"]).await),
            "ERR syntax error",
            "{k}"
        );
        assert_eq!(
            err(cmd(&e, &[k, &key, "0", "MATCH"]).await),
            "ERR syntax error",
            "{k}"
        );
        assert_eq!(
            err(cmd(&e, &[k, &key, "x"]).await),
            "ERR invalid cursor",
            "{k}"
        );
        // A valid COUNT is only a hint: one pass returns everything, cursor 0.
        match cmd(&e, &[k, &key, "0", "COUNT", "1"]).await {
            Reply::Array(v) => {
                assert_eq!(v[0], Reply::Bulk(b"0".to_vec()), "{k}");
                assert_eq!(
                    arr_len(v[1].clone()),
                    if k == "SSCAN" { 2 } else { 4 },
                    "{k}"
                );
            }
            other => panic!("{k}: {other:?}"),
        }
    }
}

#[tokio::test]
async fn getex_keeps_a_counter_a_counter() {
    use marekvs_core::envelope::{Envelope, RecordType};
    let (_d, e) = engine();
    cmd(&e, &["INCRBY", "c", "5"]).await;
    assert_eq!(
        cmd(&e, &["GETEX", "c", "EX", "100"]).await,
        Reply::Bulk(b"5".to_vec())
    );
    let ttl = int(cmd(&e, &["TTL", "c"]).await);
    assert!((99..=100).contains(&ttl), "ttl {ttl}");
    let rtype = e
        .store
        .run_key(b"c", |ctx| {
            marekvs_engine::store::get_raw(ctx, &marekvs_core::ikey::string_key(b"c"))
                .and_then(|raw| Envelope::decode(&raw).map(|(env, _)| env.rtype()))
        })
        .await;
    assert_eq!(
        rtype,
        Some(RecordType::Counter),
        "GETEX flattened the PN counter"
    );
    // And PERSIST too; the value and further increments are intact.
    assert_eq!(
        cmd(&e, &["GETEX", "c", "PERSIST"]).await,
        Reply::Bulk(b"5".to_vec())
    );
    assert_eq!(int(cmd(&e, &["TTL", "c"]).await), -1);
    assert_eq!(int(cmd(&e, &["INCR", "c"]).await), 6);
    // Plain strings are unaffected.
    cmd(&e, &["SET", "p", "v"]).await;
    assert_eq!(
        cmd(&e, &["GETEX", "p", "PX", "50000"]).await,
        Reply::Bulk(b"v".to_vec())
    );
    assert!(int(cmd(&e, &["PTTL", "p"]).await) > 0);
    // GETEX on a missing key replies nil and creates nothing.
    assert_eq!(cmd(&e, &["GETEX", "nokey", "EX", "10"]).await, Reply::Null);
    assert_eq!(int(cmd(&e, &["EXISTS", "nokey"]).await), 0);
}

// ---- stream scan cursor ---------------------------------------------------

/// Reads start past the trimmed front of a stream. An entry another node wrote
/// there must still be found, and ids stay monotonic past a deleted tail.
#[tokio::test]
async fn stream_cursor_rewinds_for_an_older_remote_entry() {
    use marekvs_core::envelope::{Envelope, RecordType};
    let (_d, e) = engine();
    for id in ["1-1", "2-1", "3-1", "4-1"] {
        cmd(&e, &["XADD", "s", "MAXLEN", "2", id, "f", "v"]).await;
    }
    assert_eq!(int(cmd(&e, &["XLEN", "s"]).await), 2);
    e.store
        .run_key(b"s", |ctx| {
            let have = marekvs_engine::store::get_raw(
                ctx,
                &marekvs_core::ikey::stream_entry_key(b"s", 4, 1),
            )
            .unwrap();
            let (_, pay) = Envelope::decode(&have).unwrap();
            let rec = Envelope::new(RecordType::StreamEntry, ctx.hlc.now(), 9).encode_with(pay);
            let k = marekvs_core::ikey::stream_entry_key(b"s", 1, 9);
            assert!(marekvs_engine::store::write_merged(ctx, &k, &rec));
        })
        .await;
    assert_eq!(int(cmd(&e, &["XLEN", "s"]).await), 3);
    assert_eq!(arr_len(cmd(&e, &["XRANGE", "s", "-", "+"]).await), 3);
    // Everything deleted: empty, but the last id is remembered.
    for id in ["1-9", "3-1", "4-1"] {
        assert_eq!(int(cmd(&e, &["XDEL", "s", id]).await), 1);
    }
    assert_eq!(int(cmd(&e, &["XLEN", "s"]).await), 0);
    err(cmd(&e, &["XADD", "s", "4-1", "f", "v"]).await);
    cmd(&e, &["XADD", "s", "4-2", "f", "v"]).await;
    assert_eq!(int(cmd(&e, &["XLEN", "s"]).await), 1);
}
