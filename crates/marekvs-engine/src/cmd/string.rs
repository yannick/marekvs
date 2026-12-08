//! String family (design/03). Every mutation is a fresh-HLC LWW record fed
//! through `write_merged`; read-modify-write commands are atomic because a
//! key's shard thread serializes them.
//!
//! v1.1: INCR/DECR/INCRBY/DECRBY are PN counters (marekvs_core::counter) —
//! concurrent increments on different nodes all survive; an explicit SET (or
//! DEL) resets. Reads materialize counter records into decimal strings, so
//! every other string command sees an ordinary value.

use std::sync::Arc;

use crate::cmd::generic::clear_collection_under_string;
use crate::cmd::{eq_ignore_case, fmt_f64, invalid_expire, parse_f64, parse_i64, set_ttl_deadline};
use crate::reply::Reply;
use crate::store::{
    check_type, fault_on_error, key_type, new_lww, new_tombstone, now_ms, read_envelope, read_lww,
    with_lww, write_merged, ShardCtx,
};
use crate::Engine;
use marekvs_core::counter::CounterState;
use marekvs_core::envelope::{Envelope, RecordType};
use marekvs_core::ikey;
use std::borrow::Cow;

/// Materialized read of a string key: counter records render as decimal.
///
/// Fast path first: a live string record shadows collections (`key_type`
/// checks strings before heads), so the type gate is only consulted on a
/// string miss — hot GET/INCR cost one point read instead of three
/// (profiling: the eager gate was the top marekvs cost under load).
fn read_string(ctx: &ShardCtx, key: &[u8]) -> Result<Option<Vec<u8>>, ()> {
    with_string(ctx, key, |v| v.into_owned())
}

/// Borrowing form of [`read_string`]: `f` sees the materialized value, which
/// for a plain string is the payload still in the shard's scratch buffer.
/// `Ok(None)` is a miss, `Err(())` WRONGTYPE, exactly as for `read_string`.
fn with_string<T>(
    ctx: &ShardCtx,
    key: &[u8],
    f: impl FnOnce(Cow<'_, [u8]>) -> T,
) -> Result<Option<T>, ()> {
    let hit = fault_on_error(with_lww(ctx, &ikey::string_key(key), 0, |env, payload| {
        materialize_borrowed(env.rtype(), payload).map(f)
    }));
    if let Some(v) = hit {
        // A record that decodes but does not materialize (a corrupt counter)
        // is a miss, as it always was: no type gate behind it.
        return Ok(v);
    }
    check_type(ctx, key, b's')?; // miss: WRONGTYPE if a collection holds the key
    Ok(None)
}

/// Render a decoded string record: counters become their decimal fold.
///
/// Shared by the single and batched read paths so there is exactly one place
/// that knows a `Counter` record is not its own payload.
fn materialize_string(rtype: RecordType, payload: Vec<u8>) -> Option<Vec<u8>> {
    if rtype == RecordType::Counter {
        materialize_borrowed(rtype, &payload).map(Cow::into_owned)
    } else {
        Some(payload)
    }
}

/// [`materialize_string`] over a borrowed payload: a plain string stays
/// borrowed, a counter becomes its decimal fold.
fn materialize_borrowed(rtype: RecordType, payload: &[u8]) -> Option<Cow<'_, [u8]>> {
    if rtype == RecordType::Counter {
        CounterState::decode(payload)
            .and_then(|st| Some(Cow::Owned(st.value()?.to_string().into_bytes())))
    } else {
        Some(Cow::Borrowed(payload))
    }
}

/// [`read_string`] for many keys at once, resolved in one ondaDB pass.
///
/// No `check_type` fallback, and that is not an omission: `read_string`
/// consults it only to turn a miss into WRONGTYPE, and MGET has always reported
/// a wrong-type key as nil (matching Redis). Every miss is nil here whatever
/// caused it, so the type gate would be a per-key read whose result is
/// discarded — which is the opposite of the point of batching.
fn read_strings_batch(ctx: &ShardCtx, keys: &[Vec<u8>]) -> Vec<Option<Vec<u8>>> {
    let ikeys: Vec<Vec<u8>> = keys.iter().map(|k| ikey::string_key(k)).collect();
    crate::store::read_lww_batch(ctx, &ikeys, 0)
        .into_iter()
        .map(|slot| slot.and_then(|(env, payload)| materialize_string(env.rtype(), payload)))
        .collect()
}

fn write_string(ctx: &ShardCtx, key: &[u8], value: &[u8], ttl_deadline_ms: u64) {
    let rec = new_lww(ctx, RecordType::String, value, ttl_deadline_ms);
    // Blind put: a fresh local LWW record always wins the merge (HLC
    // monotonicity + the receive rule), so write_merged's read is waste.
    crate::store::put_raw(ctx, &ikey::string_key(key), &rec);
}

fn current_ttl_deadline(ctx: &ShardCtx, key: &[u8]) -> u64 {
    fault_on_error(read_envelope(ctx, &ikey::string_key(key), 0))
        .map_or(0, |env| env.ttl_deadline_ms)
}

pub async fn get(engine: &Arc<Engine>, args: &[Vec<u8>]) -> Reply {
    if args.len() != 2 {
        return Reply::wrong_args("get");
    }
    let key = args[1].clone();
    engine.ensure_local(&key).await;
    engine
        .store
        .run_key(&args[1], move |ctx| match read_string(ctx, &key) {
            Err(()) => Reply::wrongtype(),
            Ok(Some(v)) => Reply::Bulk(v),
            Ok(None) => Reply::Null,
        })
        .await
}

/// `EX|PX|EXAT|PXAT` -> (ms per unit, absolute).
pub(crate) fn ttl_option(a: &[u8]) -> Option<(u64, bool)> {
    if eq_ignore_case(a, "EX") {
        Some((1000, false))
    } else if eq_ignore_case(a, "PX") {
        Some((1, false))
    } else if eq_ignore_case(a, "EXAT") {
        Some((1000, true))
    } else if eq_ignore_case(a, "PXAT") {
        Some((1, true))
    } else {
        None
    }
}

pub async fn set(engine: &Arc<Engine>, args: &[Vec<u8>]) -> Reply {
    if let Err(reply) = crate::cmd::diff::keys::guard(args.get(1).map(Vec::as_slice)) {
        return reply;
    }
    if args.len() < 3 {
        return Reply::wrong_args("set");
    }
    let key = args[1].clone();
    let value = args[2].clone();

    let mut nx = false;
    let mut xx = false;
    let mut keepttl = false;
    let mut get_old = false;
    let mut ttl: Option<u64> = None; // absolute deadline ms
    let now = now_ms();

    let mut i = 3;
    while i < args.len() {
        let a = &args[i];
        if eq_ignore_case(a, "NX") {
            nx = true;
        } else if eq_ignore_case(a, "XX") {
            xx = true;
        } else if eq_ignore_case(a, "KEEPTTL") {
            keepttl = true;
        } else if eq_ignore_case(a, "GET") {
            get_old = true;
        } else if let Some((mult, absolute)) = ttl_option(a) {
            let Some(raw) = args.get(i + 1) else {
                return Reply::syntax();
            };
            let Some(n) = parse_i64(raw) else {
                return Reply::not_int();
            };
            let Some(d) = set_ttl_deadline(n, mult, absolute, now) else {
                return invalid_expire("set");
            };
            ttl = Some(d);
            i += 1;
        } else {
            return Reply::syntax();
        }
        i += 1;
    }
    if nx && xx {
        return Reply::syntax();
    }

    // The plain form is a blind write (fire-and-forget path); only the
    // old-value-dependent flags need the cluster-remote record fetched.
    if nx || xx || keepttl || get_old {
        engine.ensure_local(&key).await;
    }
    engine
        .store
        .run_key(&args[1], move |ctx| {
            // SET overwrites any type in Redis. NX/XX therefore ask "does the
            // key exist as ANY type" (key_type), and the write below deletes a
            // collection it replaces (a string record alone would only shadow
            // it). SET ... GET is the exception: it is WRONGTYPE on non-strings.
            if get_old && check_type(ctx, &key, b's').is_err() {
                return Reply::wrongtype();
            }
            // Only SET ... GET needs the old value; KEEPTTL needs the live
            // TTL, whichever type carries it. Both are read without more
            // work than they need.
            let ik = ikey::string_key(&key);
            let old: Option<(Envelope, Option<Vec<u8>>)> = if get_old {
                read_lww(ctx, &ik, 0).map(|(env, v)| (env, materialize_string(env.rtype(), v)))
            } else {
                None
            };
            let old_reply = |old: Option<(Envelope, Option<Vec<u8>>)>| {
                old.and_then(|(_, v)| v).map_or(Reply::Null, Reply::Bulk)
            };
            if nx || xx {
                let exists = key_type(ctx, &key).is_some();
                if (nx && exists) || (xx && !exists) {
                    return if get_old { old_reply(old) } else { Reply::Null };
                }
            }
            let deadline = if keepttl {
                crate::cmd::generic::ttl_envelope(ctx, &key).map_or(0, |env| env.ttl_deadline_ms)
            } else {
                ttl.unwrap_or(0)
            };
            // A flagged SET has already read the key, so it can afford to
            // delete the collection it replaces. The plain form stays blind
            // (no reads at all, see storage_faults.rs): the string merely
            // shadows the collection and DEL/GETDEL of the string clean it up.
            if nx || xx || keepttl {
                clear_collection_under_string(ctx, &key);
            }
            write_string(ctx, &key, &value, deadline);
            if get_old {
                old_reply(old)
            } else {
                Reply::ok()
            }
        })
        .await
}

pub async fn setnx(engine: &Arc<Engine>, args: &[Vec<u8>]) -> Reply {
    if let Err(reply) = crate::cmd::diff::keys::guard(args.get(1).map(Vec::as_slice)) {
        return reply;
    }
    if args.len() != 3 {
        return Reply::wrong_args("setnx");
    }
    let (key, value) = (args[1].clone(), args[2].clone());
    engine.ensure_local(&key).await;
    engine
        .store
        .run_key(&args[1], move |ctx| {
            if check_type(ctx, &key, b's').is_err() {
                return Reply::Int(0);
            }
            if fault_on_error(read_envelope(ctx, &ikey::string_key(&key), 0)).is_some() {
                return Reply::Int(0);
            }
            write_string(ctx, &key, &value, 0);
            Reply::Int(1)
        })
        .await
}

pub async fn setex(engine: &Arc<Engine>, args: &[Vec<u8>], mult: u64) -> Reply {
    if let Err(reply) = crate::cmd::diff::keys::guard(args.get(1).map(Vec::as_slice)) {
        return reply;
    }
    if args.len() != 4 {
        return Reply::wrong_args("setex");
    }
    let Some(secs) = parse_i64(&args[2]) else {
        return Reply::not_int();
    };
    let Some(deadline) = set_ttl_deadline(secs, mult, false, now_ms()) else {
        return invalid_expire(if mult == 1000 { "setex" } else { "psetex" });
    };
    let (key, value) = (args[1].clone(), args[3].clone());
    engine
        .store
        .run_key(&args[1], move |ctx| {
            write_string(ctx, &key, &value, deadline);
            Reply::ok()
        })
        .await
}

pub async fn getset(engine: &Arc<Engine>, args: &[Vec<u8>]) -> Reply {
    if let Err(reply) = crate::cmd::diff::keys::guard(args.get(1).map(Vec::as_slice)) {
        return reply;
    }
    if args.len() != 3 {
        return Reply::wrong_args("getset");
    }
    let (key, value) = (args[1].clone(), args[2].clone());
    engine.ensure_local(&key).await;
    engine
        .store
        .run_key(&args[1], move |ctx| match read_string(ctx, &key) {
            Err(()) => Reply::wrongtype(),
            Ok(old) => {
                write_string(ctx, &key, &value, 0);
                old.map_or(Reply::Null, Reply::Bulk)
            }
        })
        .await
}

pub async fn getdel(engine: &Arc<Engine>, args: &[Vec<u8>]) -> Reply {
    if let Err(reply) = crate::cmd::diff::keys::guard(args.get(1).map(Vec::as_slice)) {
        return reply;
    }
    if args.len() != 2 {
        return Reply::wrong_args("getdel");
    }
    let key = args[1].clone();
    engine.ensure_local(&key).await;
    engine
        .store
        .run_key(&args[1], move |ctx| match read_string(ctx, &key) {
            Err(()) => Reply::wrongtype(),
            Ok(Some(v)) => {
                let tomb = new_tombstone(ctx, RecordType::String);
                write_merged(ctx, &ikey::string_key(&key), &tomb);
                clear_collection_under_string(ctx, &key);
                Reply::Bulk(v)
            }
            Ok(None) => Reply::Null,
        })
        .await
}

pub async fn getex(engine: &Arc<Engine>, args: &[Vec<u8>]) -> Reply {
    if let Err(reply) = crate::cmd::diff::keys::guard(args.get(1).map(Vec::as_slice)) {
        return reply;
    }
    if args.len() < 2 {
        return Reply::wrong_args("getex");
    }
    let key = args[1].clone();
    let now = now_ms();
    let mut new_deadline: Option<u64> = None; // None = leave, Some(0) = persist
    let mut i = 2;
    while i < args.len() {
        let a = &args[i];
        if eq_ignore_case(a, "PERSIST") {
            new_deadline = Some(0);
        } else if let Some((mult, absolute)) = ttl_option(a) {
            let Some(raw) = args.get(i + 1) else {
                return Reply::syntax();
            };
            let Some(n) = parse_i64(raw) else {
                return Reply::not_int();
            };
            let Some(d) = set_ttl_deadline(n, mult, absolute, now) else {
                return invalid_expire("getex");
            };
            new_deadline = Some(d);
            i += 1;
        } else {
            return Reply::syntax();
        }
        i += 1;
    }
    engine.ensure_local(&key).await;
    engine
        .store
        .run_key(&args[1], move |ctx| match read_string(ctx, &key) {
            Err(()) => Reply::wrongtype(),
            Ok(Some(v)) => {
                if let Some(d) = new_deadline {
                    // The EXPIRE/PERSIST path: it re-stamps the record in
                    // place, so a PN counter stays a counter (rewriting it as
                    // a plain string would drop its per-node slots).
                    crate::cmd::generic::set_deadline(ctx, &key, d);
                }
                Reply::Bulk(v)
            }
            Ok(None) => Reply::Null,
        })
        .await
}

/// Redis `proto-max-bulk-len` default: no string may grow past 512 MiB.
pub const MAX_STRING_LEN: usize = 512 * 1024 * 1024;

/// `ERR string exceeds maximum allowed size (proto-max-bulk-len)` unless a
/// string of `len` bytes is allowed. `None` (arithmetic overflow) is too big.
fn check_string_len(len: Option<usize>) -> Result<usize, Reply> {
    match len {
        Some(n) if n <= MAX_STRING_LEN => Ok(n),
        _ => Err(Reply::err(
            "ERR string exceeds maximum allowed size (proto-max-bulk-len)",
        )),
    }
}

pub async fn append(engine: &Arc<Engine>, args: &[Vec<u8>]) -> Reply {
    if let Err(reply) = crate::cmd::diff::keys::guard(args.get(1).map(Vec::as_slice)) {
        return reply;
    }
    if args.len() != 3 {
        return Reply::wrong_args("append");
    }
    let (key, suffix) = (args[1].clone(), args[2].clone());
    engine.ensure_local(&key).await;
    engine
        .store
        .run_key(&args[1], move |ctx| match read_string(ctx, &key) {
            Err(()) => Reply::wrongtype(),
            Ok(old) => {
                let keep_ttl = current_ttl_deadline(ctx, &key);
                let mut v = old.unwrap_or_default();
                if let Err(r) = check_string_len(v.len().checked_add(suffix.len())) {
                    return r;
                }
                v.extend_from_slice(&suffix);
                let len = v.len();
                write_string(ctx, &key, &v, keep_ttl);
                Reply::Int(len as i64)
            }
        })
        .await
}

pub async fn strlen(engine: &Arc<Engine>, args: &[Vec<u8>]) -> Reply {
    if args.len() != 2 {
        return Reply::wrong_args("strlen");
    }
    let key = args[1].clone();
    engine.ensure_local(&key).await;
    engine
        .store
        .run_key(&args[1], move |ctx| {
            match with_string(ctx, &key, |v| v.len()) {
                Err(()) => Reply::wrongtype(),
                Ok(n) => Reply::Int(n.map_or(0, |n| n as i64)),
            }
        })
        .await
}

pub async fn incrby_cmd(
    engine: &Arc<Engine>,
    args: &[Vec<u8>],
    sign: i64,
    takes_arg: bool,
) -> Reply {
    if let Err(reply) = crate::cmd::diff::keys::guard(args.get(1).map(Vec::as_slice)) {
        return reply;
    }
    let want = if takes_arg { 3 } else { 2 };
    if args.len() != want {
        return Reply::wrong_args("incr");
    }
    let raw = if takes_arg {
        match parse_i64(&args[2]) {
            Some(d) => d,
            None => return Reply::not_int(),
        }
    } else {
        1
    };
    // `-i64::MIN` is not representable (DECRBY k -9223372036854775808).
    let Some(delta) = raw.checked_mul(sign) else {
        return Reply::err("ERR decrement would overflow");
    };
    let key = args[1].clone();
    // The fold below needs the current record: without it a cluster-remote
    // plain string would be re-based at 0 and its value lost on merge.
    engine.ensure_local(&key).await;
    engine
        .store
        .run_key(&args[1], move |ctx| {
            // PN counter (design/02 v1.1): fold the current record into a
            // counter state, bump our own slot, write the joined record.
            // Fast path: an existing live string/counter shadows collections,
            // so the type gate only runs on a miss (1 read hot, not 4).
            let existing = read_lww(ctx, &ikey::string_key(&key), 0);
            if existing.is_none() && check_type(ctx, &key, b's').is_err() {
                return Reply::wrongtype();
            }
            let mut state = match &existing {
                None => CounterState::on_base(0, 0, 0),
                Some((env, payload)) if env.rtype() == RecordType::Counter => {
                    match CounterState::decode(payload) {
                        Some(st) => st,
                        None => return Reply::not_int(),
                    }
                }
                Some((env, payload)) => {
                    // Plain string: it becomes this counter's base register,
                    // keyed by ITS version — concurrent INCRs on other nodes
                    // that read the same string produce the same base and
                    // join instead of racing.
                    let parsed: i64 = match std::str::from_utf8(payload)
                        .ok()
                        .and_then(|s| s.trim().parse().ok())
                    {
                        Some(n) => n,
                        None => return Reply::not_int(),
                    };
                    CounterState::on_base(env.hlc, env.origin, parsed)
                }
            };
            // Checked before any slot is touched; nothing is written on error.
            if state.try_bump(ctx.node_id, delta).is_err() {
                return Reply::err("ERR increment or decrement would overflow");
            }
            let Some(new) = state.value() else {
                return Reply::err("ERR increment or decrement would overflow");
            };
            let keep_ttl = existing.map_or(0, |(env, _)| env.ttl_deadline_ms);
            let env =
                Envelope::new(RecordType::Counter, ctx.hlc.now(), ctx.node_id).with_ttl(keep_ttl);
            write_merged(
                ctx,
                &ikey::string_key(&key),
                &env.encode_with(&state.encode()),
            );
            Reply::Int(new)
        })
        .await
}

pub async fn incrbyfloat(engine: &Arc<Engine>, args: &[Vec<u8>]) -> Reply {
    if let Err(reply) = crate::cmd::diff::keys::guard(args.get(1).map(Vec::as_slice)) {
        return reply;
    }
    if args.len() != 3 {
        return Reply::wrong_args("incrbyfloat");
    }
    let Some(delta) = parse_f64(&args[2]) else {
        return Reply::not_float();
    };
    let key = args[1].clone();
    engine.ensure_local(&key).await;
    engine
        .store
        .run_key(&args[1], move |ctx| match read_string(ctx, &key) {
            Err(()) => Reply::wrongtype(),
            Ok(old) => {
                let cur: f64 = match &old {
                    None => 0.0,
                    Some(v) => match std::str::from_utf8(v).ok().and_then(|s| s.parse().ok()) {
                        Some(n) => n,
                        None => return Reply::not_float(),
                    },
                };
                let new = cur + delta;
                if new.is_nan() || new.is_infinite() {
                    return Reply::err("ERR increment would produce NaN or Infinity");
                }
                let s = fmt_f64(new);
                let keep_ttl = current_ttl_deadline(ctx, &key);
                write_string(ctx, &key, s.as_bytes(), keep_ttl);
                Reply::Bulk(s.into_bytes())
            }
        })
        .await
}

pub async fn mget(engine: &Arc<Engine>, args: &[Vec<u8>]) -> Reply {
    if args.len() < 2 {
        return Reply::wrong_args("mget");
    }
    // Group keys by shard: one job per shard reads all of that shard's
    // keys (read-through fetch still runs per key beforehand for
    // cluster-remote keys).
    for keyarg in &args[1..] {
        engine.ensure_local(keyarg).await;
    }
    /// Per-shard read plan: representative pid + (reply index, user key).
    type ReadPlan = (marekvs_core::ikey::Pid, Vec<(usize, Vec<u8>)>);
    let mut per_shard: std::collections::HashMap<usize, ReadPlan> =
        std::collections::HashMap::new();
    for (i, keyarg) in args[1..].iter().enumerate() {
        let pid = marekvs_core::pid_of(keyarg);
        let shard = engine.store.shard_of(pid);
        per_shard
            .entry(shard)
            .or_insert_with(|| (pid, Vec::new()))
            .1
            .push((i, keyarg.clone()));
    }
    let mut tasks = tokio::task::JoinSet::new();
    for (_, (pid, keys)) in per_shard {
        let engine = engine.clone();
        tasks.spawn(crate::store::fault::inherit(async move {
            engine
                .store
                .run(pid, move |ctx| {
                    // One batched pass per shard instead of one point read per
                    // key: ondaDB resolves them under a single snapshot and
                    // pays one block fetch and one decompression per distinct
                    // block, however many of the shard's keys land in it.
                    let (indices, userkeys): (Vec<usize>, Vec<Vec<u8>>) = keys.into_iter().unzip();
                    let values = read_strings_batch(ctx, &userkeys);
                    indices
                        .into_iter()
                        .zip(values)
                        .map(|(i, v)| (i, v.map_or(Reply::Null, Reply::Bulk)))
                        .collect::<Vec<_>>()
                })
                .await
        }));
    }
    let mut replies = vec![Reply::Null; args.len() - 1];
    while let Some(Ok((chunk, fault))) = tasks.join_next().await {
        crate::store::fault::report(fault);
        for (i, r) in chunk {
            replies[i] = r;
        }
    }
    Reply::Array(replies)
}

pub async fn mset(engine: &Arc<Engine>, args: &[Vec<u8>]) -> Reply {
    if let Err(reply) =
        crate::cmd::diff::keys::guard(args.iter().skip(1).step_by(2).map(Vec::as_slice))
    {
        return reply;
    }
    if args.len() < 3 || args.len().is_multiple_of(2) {
        return Reply::wrong_args("mset");
    }
    // Group pairs by shard: ONE job and ONE ondadb transaction per shard
    // (one WAL group-commit frame) instead of a full write round-trip per
    // key — MSET(10) previously cost exactly 10× a single SET.
    /// Per-shard write plan: representative pid + (key, value) pairs.
    type WritePlan = (marekvs_core::ikey::Pid, Vec<(Vec<u8>, Vec<u8>)>);
    let mut per_shard: std::collections::HashMap<usize, WritePlan> =
        std::collections::HashMap::new();
    for pair in args[1..].chunks(2) {
        let pid = marekvs_core::pid_of(&pair[0]);
        let shard = engine.store.shard_of(pid);
        per_shard
            .entry(shard)
            .or_insert_with(|| (pid, Vec::new()))
            .1
            .push((pair[0].clone(), pair[1].clone()));
    }
    let mut tasks = tokio::task::JoinSet::new();
    for (_, (pid, pairs)) in per_shard {
        let engine = engine.clone();
        tasks.spawn(crate::store::fault::inherit(async move {
            engine
                .store
                .run(pid, move |ctx| {
                    let items: Vec<(Vec<u8>, Vec<u8>)> = pairs
                        .iter()
                        .map(|(k, v)| {
                            (
                                ikey::string_key(k),
                                crate::store::new_lww(ctx, RecordType::String, v, 0),
                            )
                        })
                        .collect();
                    crate::store::put_many_lww(ctx, &items);
                })
                .await;
        }));
    }
    while let Some(done) = tasks.join_next().await {
        if let Ok(((), fault)) = done {
            crate::store::fault::report(fault);
        }
    }
    Reply::ok()
}

pub async fn msetnx(engine: &Arc<Engine>, args: &[Vec<u8>]) -> Reply {
    if let Err(reply) =
        crate::cmd::diff::keys::guard(args.iter().skip(1).step_by(2).map(Vec::as_slice))
    {
        return reply;
    }
    if args.len() < 3 || args.len().is_multiple_of(2) {
        return Reply::wrong_args("msetnx");
    }
    // Check-then-set; atomic per shard only (documented cross-shard caveat).
    for pair in args[1..].chunks(2) {
        engine.ensure_local(&pair[0]).await;
        let key = pair[0].clone();
        let exists = engine
            .store
            .run_key(&pair[0], move |ctx| key_type(ctx, &key).is_some())
            .await;
        if exists {
            return Reply::Int(0);
        }
    }
    for pair in args[1..].chunks(2) {
        let (key, value) = (pair[0].clone(), pair[1].clone());
        engine
            .store
            .run_key(&pair[0], move |ctx| {
                clear_collection_under_string(ctx, &key);
                write_string(ctx, &key, &value, 0);
            })
            .await;
    }
    Reply::Int(1)
}

pub async fn setrange(engine: &Arc<Engine>, args: &[Vec<u8>]) -> Reply {
    if let Err(reply) = crate::cmd::diff::keys::guard(args.get(1).map(Vec::as_slice)) {
        return reply;
    }
    if args.len() != 4 {
        return Reply::wrong_args("setrange");
    }
    let Some(offset) = parse_i64(&args[2]) else {
        return Reply::not_int();
    };
    if offset < 0 {
        return Reply::err("ERR offset is out of range");
    }
    let offset = usize::try_from(offset).unwrap_or(usize::MAX);
    let (key, patch) = (args[1].clone(), args[3].clone());
    engine.ensure_local(&key).await;
    engine
        .store
        .run_key(&args[1], move |ctx| match read_string(ctx, &key) {
            Err(()) => Reply::wrongtype(),
            Ok(old) => {
                let mut v = old.unwrap_or_default();
                if patch.is_empty() {
                    return Reply::Int(v.len() as i64);
                }
                // Checked BEFORE the resize: a hostile offset must not allocate.
                let end = match check_string_len(offset.checked_add(patch.len())) {
                    Ok(end) => end,
                    Err(r) => return r,
                };
                if v.len() < end {
                    v.resize(end, 0);
                }
                v[offset..end].copy_from_slice(&patch);
                let len = v.len();
                let keep_ttl = current_ttl_deadline(ctx, &key);
                write_string(ctx, &key, &v, keep_ttl);
                Reply::Int(len as i64)
            }
        })
        .await
}

pub async fn getrange(engine: &Arc<Engine>, args: &[Vec<u8>]) -> Reply {
    if args.len() != 4 {
        return Reply::wrong_args("getrange");
    }
    let (Some(start), Some(end)) = (parse_i64(&args[2]), parse_i64(&args[3])) else {
        return Reply::not_int();
    };
    let key = args[1].clone();
    engine.ensure_local(&key).await;
    engine
        .store
        .run_key(&args[1], move |ctx| {
            // Copies only the requested slice out of the scratch buffer.
            let slice = |v: Cow<'_, [u8]>| {
                let len = v.len() as i64;
                let mut s = if start < 0 {
                    (len + start).max(0)
                } else {
                    start.min(len)
                };
                let mut e = if end < 0 { len + end } else { end };
                e = e.min(len - 1);
                if s > e || len == 0 {
                    return Vec::new();
                }
                s = s.max(0);
                v[s as usize..=(e as usize)].to_vec()
            };
            match with_string(ctx, &key, slice) {
                Err(()) => Reply::wrongtype(),
                Ok(v) => Reply::Bulk(v.unwrap_or_default()),
            }
        })
        .await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn string_length_cap_is_512_mib_inclusive() {
        assert_eq!(check_string_len(Some(MAX_STRING_LEN)), Ok(MAX_STRING_LEN));
        assert!(check_string_len(Some(MAX_STRING_LEN + 1)).is_err());
        assert!(check_string_len(None).is_err());
    }
}
