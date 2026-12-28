//! Command dispatch: one match arm per command, grouped in family modules

pub mod budget;
pub mod cluster;
pub mod command_docs;
pub mod diff;
pub mod generic;
pub mod hash;
pub mod hll;
pub mod json;
pub mod list;
pub mod proto;
pub mod pubsub;
pub mod script;
pub mod server;
pub mod set;
pub mod stream;
pub mod string;
pub mod xgroup;
pub mod zset;

use std::sync::Arc;

use crate::reply::Reply;
use crate::{Engine, Session};
use marekvs_resp::ReplyBuf;

pub async fn dispatch(
    engine: &Arc<Engine>,
    sess: &mut Session,
    name: &str,
    args: Vec<Vec<u8>>,
    out: &mut ReplyBuf,
) -> Reply {
    let started = std::time::Instant::now();
    // Every command runs in its own storage-fault scope (store::fault): a
    // point read or scan that failed while serving it has already fenced its
    // remaining writes, and here its reply becomes an error instead of an
    // answer computed from a read that never happened. Covers the EXEC loop
    // (each queued command is its own scope) and Lua (each redis.call is).
    let internal = sess.internal;
    let (reply, faults) = crate::store::fault::scoped(
        diff::keys::INTERNAL.scope(internal, dispatch_inner(engine, sess, name, args, out)),
    )
    .await;
    let reply = match faults {
        Some(detail) => Reply::err(crate::store::fault::ioerr_reply_text(&detail)),
        None => reply,
    };
    if name.starts_with("DIFF.") && command_docs::find(name).is_some() {
        let result = if matches!(reply, Reply::Err(_)) {
            "error"
        } else {
            "ok"
        };
        engine
            .diff
            .metrics
            .operations
            .with_label_values(&[name, result])
            .inc();
        engine
            .diff
            .metrics
            .duration
            .with_label_values(&["command"])
            .observe(started.elapsed().as_secs_f64());
    }
    reply
}

async fn dispatch_inner(
    engine: &Arc<Engine>,
    sess: &mut Session,
    name: &str,
    args: Vec<Vec<u8>>,
    out: &mut ReplyBuf,
) -> Reply {
    if !sess.internal {
        if let Err(reply) = diff::keys::guard_command(name, &args) {
            return reply;
        }
        if let Err(reply) = engine.mirror.check_write(name, &args) {
            return reply;
        }
    }
    // Write-stop guards: refuse client writes cleanly rather than let the
    // storage engine fail or block in a way the client cannot read.
    //
    //   - disk:      ondadb hitting ENOSPC mid-compaction wedges the node.
    //   - compaction: past `hard_pending_compaction_bytes` ondaDB blocks the
    //                 commit — on a shard thread, which head-of-line blocks
    //                 every key on that shard (see Engine::compaction_stopped).
    //
    // Sits here so it also covers the EXEC loop; internal sessions (REPLICAOF
    // apply) are exempt — refusing merges would silently diverge a follower.
    if !sess.internal && Engine::is_write_command(name) {
        use std::sync::atomic::Ordering::Relaxed;
        if engine.shutting_down.load(Relaxed) {
            return Reply::err("MISCONF server is shutting down; write commands are rejected");
        }
        if engine.write_stopped.load(Relaxed) {
            return Reply::err(
                "MISCONF disk usage above high-water mark; write commands are rejected \
                 until space is freed (see marekvs_disk_* metrics)",
            );
        }
        if engine.compaction_stopped.load(Relaxed) {
            return Reply::err(
                "MISCONF compaction backlog above high-water mark; write commands are \
                 rejected until compaction catches up (see \
                 marekvs_db_compaction_debt_bytes)",
            );
        }
    }
    // Fence against silently-short reads. ondaDB ≥0.7 bounds open SSTable
    // readers, so a reader is re-opened on the read path and can fail there;
    // `new_iterator` cannot return a Result, so the failure surfaces only as an
    // iterator that is *invalid* — which a `while it.valid()` walk cannot
    // distinguish from a legitimately empty range. The scan primitives record
    // every such failure (store::ScanIncomplete), and this fence turns one that
    // happened while serving a command into a clean error rather than a reply
    // computed from a partial view of the data.
    //
    // The counter is process-wide, so a *concurrent* command's failure can trip
    // this one too. That false positive is deliberate: under a storage fault, a
    // spurious error the client retries is strictly better than a short reply it
    // believes is complete. Placed here so it also covers the EXEC loop.
    let scan_errors_before = crate::store::scan_errors_total();
    let reply = match name {
        // --- connection / server ---
        "PING" => server::ping(&args),
        "ECHO" => server::echo(&args),
        "HELLO" => server::hello(engine, sess, &args, out),
        "AUTH" => server::auth(engine, sess, &args),
        "QUIT" => {
            sess.should_close = true;
            Reply::ok()
        }
        "RESET" => server::reset(engine, sess),
        "SELECT" => server::select(&args),
        "CLIENT" => server::client(sess, &args),
        "COMMAND" => server::command_cmd(&args),
        "CONFIG" => server::config(engine, &args),
        "INFO" => server::info(engine, &args).await,
        "DBSIZE" => server::dbsize(engine).await,
        "FLUSHALL" | "FLUSHDB" => server::flushall(engine).await,
        "TIME" => server::time(),
        "REPLICAOF" | "SLAVEOF" => server::replicaof(engine, &args),
        "PG.STATUS" | "PG.PLAN" | "PG.RESYNC" | "PG.DROP" => match engine.mirror.ctl() {
            Some(ctl) => ctl.command(args).await,
            None => Reply::err(
                "ERR PostgreSQL replication is not configured on this node (MAREKVS_PG_CONFIG)",
            ),
        },
        "SHUTDOWN" => {
            sess.should_close = true;
            // `process::exit` runs no destructors, so `Store::drop` — and with
            // it `db.close()` — would never run. Close explicitly, exactly as
            // the SIGTERM path does, or the memtable goes unflushed and the
            // next open pays a WAL replay for a shutdown the operator asked
            // for politely. `DB::close` is idempotent and takes `&self`.
            // A running backup holds ondaDB's deletion pause and uploads from
            // the database being closed: cancel it first (bounded).
            engine
                .shutting_down
                .store(true, std::sync::atomic::Ordering::Relaxed);
            engine
                .backup
                .shutdown(std::time::Duration::from_secs(10))
                .await;
            // Store::close waits for an in-flight reclaim call first; ondaDB's
            // close would otherwise release resources a compact_range is using.
            let store = engine.store.clone();
            // Half the budget for an in-flight reclaim call, the rest for
            // db.close(), as on SIGTERM.
            let timeout = crate::store::close_timeout() / 2;
            match tokio::task::spawn_blocking(move || store.close(timeout)).await {
                Ok(Ok(())) => {}
                Ok(Err(e)) => {
                    tracing::error!(%e, "storage close failed on SHUTDOWN; exiting anyway")
                }
                Err(e) => tracing::error!(%e, "storage close task panicked on SHUTDOWN"),
            }
            std::process::exit(0)
        }
        "DEBUG" => server::debug(engine, &args).await,
        "BACKUP" => server::backup(engine, &args).await,

        // --- cluster topology, read-only (design/15) ---
        "CLUSTER" => cluster::cluster(engine, sess, &args),
        "READONLY" | "READWRITE" | "ASKING" => cluster::mark_cluster_client(engine, sess),

        // --- budgets (BG.*, design/13) ---
        "BG.CREATE" => budget::create(engine, &args).await,
        "BG.TOPUP" => budget::topup(engine, &args).await,
        "BG.RESERVE" => budget::reserve(engine, &args).await,
        "BG.COMMIT" => budget::commit(engine, &args).await,
        "BG.RELEASE" => budget::release(engine, &args).await,
        "BG.DRAW" => budget::draw(engine, &args).await,
        "BG.INFO" => budget::info(engine, &args).await,
        "BG.RECLAIM" => budget::reclaim(engine, &args).await,

        "DIFF.SNAPSHOT" => diff::snapshot::snapshot(engine, &args).await,
        "DIFF.FORK" => diff::fork::fork(engine, &args).await,
        "DIFF.COMPARE" => diff::compare::compare(engine, &args).await,
        "DIFF.HASH" => diff::compare::hash(engine, &args).await,
        "DIFF.STATS" => diff::compare::stats(engine, &args),
        "DIFF.IMPORT" => diff::import::import(engine, &args).await,
        "DIFF.DECIDE" => diff::decide::decide(engine, &args).await,
        "DIFF.DECISIONS" => diff::decide::decisions(engine, &args).await,
        "DIFF.APPLY" => diff::apply::apply(engine, &args).await,
        "DIFF.MERGE3" => diff::apply::merge3(engine, &args).await,
        // --- JSON documents (JSON.*, design/16) ---
        "JSON.SET" => json::set(engine, &args).await,
        "JSON.GET" => json::get(engine, &args).await,
        "JSON.MGET" => json::mget(engine, &args).await,
        "JSON.MSET" => json::mset(engine, &args).await,
        "JSON.DEL" | "JSON.FORGET" => json::del(engine, &args).await,
        "JSON.TYPE" => json::type_cmd(engine, &args).await,
        "JSON.NUMINCRBY" => json::numop(engine, &args, false).await,
        "JSON.NUMMULTBY" => json::numop(engine, &args, true).await,
        "JSON.STRAPPEND" => json::strappend(engine, &args).await,
        "JSON.STRLEN" => json::strlen(engine, &args).await,
        "JSON.ARRAPPEND" => json::arrappend(engine, &args).await,
        "JSON.ARRINDEX" => json::arrindex(engine, &args).await,
        "JSON.ARRINSERT" => json::arrinsert(engine, &args).await,
        "JSON.ARRLEN" => json::arrlen(engine, &args).await,
        "JSON.ARRPOP" => json::arrpop(engine, &args).await,
        "JSON.ARRTRIM" => json::arrtrim(engine, &args).await,
        "JSON.OBJKEYS" => json::objkeys(engine, &args).await,
        "JSON.OBJLEN" => json::objlen(engine, &args).await,
        "JSON.TOGGLE" => json::toggle(engine, &args).await,
        "JSON.CLEAR" => json::clear(engine, &args).await,
        "JSON.MERGE" => json::merge(engine, &args).await,
        "JSON.RESP" => json::resp(engine, &args).await,
        "JSON.DEBUG" => json::debug(engine, &args).await,
        // --- protobuf registry + typed values (PROTO.*, design/17) ---
        "PROTO.SCHEMA" => proto::schema(engine, &args).await,
        "PROTO.BIND" => proto::bind(engine, &args).await,
        "PROTO.UNBIND" => proto::unbind(engine, &args).await,
        "PROTO.BINDINGS" => proto::bindings_cmd(engine, &args).await,
        "PROTO.SET" => proto::set(engine, &args).await,
        "PROTO.GET" => proto::get(engine, &args).await,
        "PROTO.INFO" => proto::info(engine, &args).await,
        "PROTO.GETJSON" => proto::getjson(engine, &args).await,
        "PROTO.SETJSON" => proto::setjson(engine, &args).await,
        "PROTO.GETFIELD" => proto::getfield(engine, &args).await,
        "PROTO.SETFIELD" => proto::setfield(engine, &args).await,
        "PROTO.CLEARFIELD" => proto::clearfield(engine, &args).await,
        "PROTO.HSET" => proto::hset(engine, &args).await,
        "PROTO.SADD" => proto::sadd(engine, &args).await,
        "PROTO.HGETJSON" => proto::hgetjson(engine, &args).await,
        "PROTO.HGETFIELD" => proto::hgetfield(engine, &args).await,

        // --- generic / keyspace ---
        "DEL" | "UNLINK" => generic::del(engine, &args).await,
        "EXISTS" => generic::exists(engine, &args).await,
        "TYPE" => generic::type_cmd(engine, &args).await,
        "TTL" if args.len() == 3 => generic::member_ttl(engine, &args, false).await,
        "TTL" => generic::ttl(engine, &args, false).await,
        "PTTL" if args.len() == 3 => generic::member_ttl(engine, &args, true).await,
        "PTTL" => generic::ttl(engine, &args, true).await,
        "EXPIREMEMBER" => generic::expiremember(engine, &args, 1000, false).await,
        "EXPIREMEMBERAT" => generic::expiremember(engine, &args, 1000, true).await,
        "PEXPIREMEMBERAT" => generic::expiremember(engine, &args, 1, true).await,
        "EXPIRE" => generic::expire(engine, &args, 1000, false).await,
        "PEXPIRE" => generic::expire(engine, &args, 1, false).await,
        "EXPIREAT" => generic::expire(engine, &args, 1000, true).await,
        "PEXPIREAT" => generic::expire(engine, &args, 1, true).await,
        "EXPIRETIME" => generic::expiretime(engine, &args, false).await,
        "PEXPIRETIME" => generic::expiretime(engine, &args, true).await,
        "PERSIST" => generic::persist(engine, &args).await,
        "KEYS" => generic::keys(engine, &args).await,
        "SCAN" => generic::scan(engine, &args).await,
        "RANDOMKEY" => generic::randomkey(engine).await,
        "RENAME" => generic::rename(engine, &args, false).await,
        "RENAMENX" => generic::rename(engine, &args, true).await,
        "COPY" => generic::copy(engine, &args).await,
        "OBJECT" => generic::object(engine, &args).await,
        "MEMORY" => generic::memory(engine, &args).await,
        "TOUCH" => generic::exists(engine, &args).await,

        // --- strings ---
        "GET" => string::get(engine, &args).await,
        "SET" => string::set(engine, &args).await,
        "SETNX" => string::setnx(engine, &args).await,
        "SETEX" => string::setex(engine, &args, 1000).await,
        "PSETEX" => string::setex(engine, &args, 1).await,
        "GETSET" => string::getset(engine, &args).await,
        "GETDEL" => string::getdel(engine, &args).await,
        "GETEX" => string::getex(engine, &args).await,
        "APPEND" => string::append(engine, &args).await,
        "STRLEN" => string::strlen(engine, &args).await,
        "INCR" => string::incrby_cmd(engine, &args, 1, false).await,
        "DECR" => string::incrby_cmd(engine, &args, -1, false).await,
        "INCRBY" => string::incrby_cmd(engine, &args, 1, true).await,
        "DECRBY" => string::incrby_cmd(engine, &args, -1, true).await,
        "INCRBYFLOAT" => string::incrbyfloat(engine, &args).await,
        "MGET" => string::mget(engine, &args).await,
        "MSET" => string::mset(engine, &args).await,
        "MSETNX" => string::msetnx(engine, &args).await,
        "SETRANGE" => string::setrange(engine, &args).await,
        "GETRANGE" | "SUBSTR" => string::getrange(engine, &args).await,

        // --- hashes ---
        "HSET" | "HMSET" => hash::hset(engine, &args, name == "HMSET").await,
        "HSETNX" => hash::hsetnx(engine, &args).await,
        "HGET" => hash::hget(engine, &args).await,
        "HMGET" => hash::hmget(engine, &args).await,
        "HGETALL" => hash::hgetall(engine, &args).await,
        "HDEL" => hash::hdel(engine, &args).await,
        "HGETDEL" => hash::hgetdel(engine, &args).await,
        "HEXPIRE" => hash::hexpire(engine, &args, 1000, false).await,
        "HPEXPIRE" => hash::hexpire(engine, &args, 1, false).await,
        "HEXPIREAT" => hash::hexpire(engine, &args, 1000, true).await,
        "HPEXPIREAT" => hash::hexpire(engine, &args, 1, true).await,
        "HTTL" => hash::httl(engine, &args, false, false).await,
        "HPTTL" => hash::httl(engine, &args, true, false).await,
        "HEXPIRETIME" => hash::httl(engine, &args, false, true).await,
        "HPEXPIRETIME" => hash::httl(engine, &args, true, true).await,
        "HPERSIST" => hash::hpersist(engine, &args).await,
        "HGETEX" => hash::hgetex(engine, &args).await,
        "HSETEX" => hash::hsetex(engine, &args).await,
        "HEXISTS" => hash::hexists(engine, &args).await,
        "HLEN" => hash::hlen(engine, &args).await,
        "HKEYS" => hash::hkeys(engine, &args, true).await,
        "HVALS" => hash::hkeys(engine, &args, false).await,
        "HSTRLEN" => hash::hstrlen(engine, &args).await,
        "HINCRBY" => hash::hincrby(engine, &args).await,
        "HINCRBYFLOAT" => hash::hincrbyfloat(engine, &args).await,
        "HRANDFIELD" => hash::hrandfield(engine, &args).await,
        "HSCAN" => hash::hscan(engine, &args).await,

        // --- sets ---
        "SADD" => set::sadd(engine, &args).await,
        "SREM" => set::srem(engine, &args).await,
        "SCARD" => set::scard(engine, &args).await,
        "SISMEMBER" => set::sismember(engine, &args).await,
        "SMISMEMBER" => set::smismember(engine, &args).await,
        "SMEMBERS" => set::smembers(engine, &args).await,
        "SPOP" => set::spop(engine, &args).await,
        "SRANDMEMBER" => set::srandmember(engine, &args).await,
        "SSCAN" => set::sscan(engine, &args).await,
        "SMOVE" => set::smove(engine, &args).await,
        "SUNION" => set::setop(engine, &args, set::SetOp::Union, false).await,
        "SINTER" => set::setop(engine, &args, set::SetOp::Inter, false).await,
        "SDIFF" => set::setop(engine, &args, set::SetOp::Diff, false).await,
        "SUNIONSTORE" => set::setop(engine, &args, set::SetOp::Union, true).await,
        "SINTERSTORE" => set::setop(engine, &args, set::SetOp::Inter, true).await,
        "SDIFFSTORE" => set::setop(engine, &args, set::SetOp::Diff, true).await,
        "SINTERCARD" => set::sintercard(engine, &args).await,

        // --- sorted sets ---
        "ZADD" => zset::zadd(engine, &args).await,
        "ZSCORE" => zset::zscore(engine, &args).await,
        "ZMSCORE" => zset::zmscore(engine, &args).await,
        "ZCARD" => zset::zcard(engine, &args).await,
        "ZINCRBY" => zset::zincrby(engine, &args).await,
        "ZREM" => zset::zrem(engine, &args).await,
        "ZRANGE" => zset::zrange(engine, &args).await,
        "ZRANGEBYSCORE" => zset::zrangebyscore(engine, &args, false).await,
        "ZREVRANGEBYSCORE" => zset::zrangebyscore(engine, &args, true).await,
        "ZREVRANGE" => zset::zrevrange(engine, &args).await,
        "ZRANK" => zset::zrank(engine, &args, false).await,
        "ZREVRANK" => zset::zrank(engine, &args, true).await,
        "ZCOUNT" => zset::zcount(engine, &args).await,
        "ZLEXCOUNT" => zset::zlexcount(engine, &args).await,
        "ZPOPMIN" => zset::zpop(engine, &args, false).await,
        "ZPOPMAX" => zset::zpop(engine, &args, true).await,
        "BZPOPMIN" => zset::bzpop(engine, &args, false).await,
        "BZPOPMAX" => zset::bzpop(engine, &args, true).await,
        "ZMPOP" => zset::zmpop(engine, &args).await,
        "BZMPOP" => zset::bzmpop(engine, &args).await,
        "ZRANDMEMBER" => zset::zrandmember(engine, &args).await,
        "ZRANGESTORE" => zset::zrangestore(engine, &args).await,
        "ZRANGEBYLEX" => zset::zrangebylex(engine, &args, false).await,
        "ZREVRANGEBYLEX" => zset::zrangebylex(engine, &args, true).await,
        "ZREMRANGEBYSCORE" => zset::zremrangebyscore(engine, &args).await,
        "ZREMRANGEBYRANK" => zset::zremrangebyrank(engine, &args).await,
        "ZREMRANGEBYLEX" => zset::zremrangebylex(engine, &args).await,
        "ZUNION" => zset::zsetop(engine, &args, zset::ZSetOp::Union, false).await,
        "ZINTER" => zset::zsetop(engine, &args, zset::ZSetOp::Inter, false).await,
        "ZDIFF" => zset::zsetop(engine, &args, zset::ZSetOp::Diff, false).await,
        "ZUNIONSTORE" => zset::zsetop(engine, &args, zset::ZSetOp::Union, true).await,
        "ZINTERSTORE" => zset::zsetop(engine, &args, zset::ZSetOp::Inter, true).await,
        "ZDIFFSTORE" => zset::zsetop(engine, &args, zset::ZSetOp::Diff, true).await,
        "ZINTERCARD" => zset::zintercard(engine, &args).await,
        "ZSCAN" => zset::zscan(engine, &args).await,

        // --- lists ---
        "LPUSH" => list::push(engine, &args, true, false).await,
        "RPUSH" => list::push(engine, &args, false, false).await,
        "LPUSHX" => list::push(engine, &args, true, true).await,
        "RPUSHX" => list::push(engine, &args, false, true).await,
        "LPOP" => list::pop(engine, &args, true).await,
        "RPOP" => list::pop(engine, &args, false).await,
        "LLEN" => list::llen(engine, &args).await,
        "LRANGE" => list::lrange(engine, &args).await,
        "LINDEX" => list::lindex(engine, &args).await,
        "LSET" => list::lset(engine, &args).await,
        "LREM" => list::lrem(engine, &args).await,
        "LTRIM" => list::ltrim(engine, &args).await,
        "LINSERT" => list::linsert(engine, &args).await,
        "LPOS" => list::lpos(engine, &args).await,
        "LMOVE" => list::lmove(engine, &args).await,
        "RPOPLPUSH" => list::rpoplpush(engine, &args).await,
        "LMPOP" => list::lmpop(engine, &args).await,
        "BLPOP" => list::bpop(engine, &args, true).await,
        "BRPOP" => list::bpop(engine, &args, false).await,
        "BLMOVE" => list::blmove(engine, &args).await,
        "BRPOPLPUSH" => list::brpoplpush(engine, &args).await,
        "BLMPOP" => list::blmpop(engine, &args).await,

        // --- streams ---
        "XADD" => stream::xadd(engine, &args).await,
        "XLEN" => stream::xlen(engine, &args).await,
        "XRANGE" => stream::xrange(engine, &args, false).await,
        "XREVRANGE" => stream::xrange(engine, &args, true).await,
        "XREAD" => stream::xread(engine, &args).await,
        "XDEL" => stream::xdel(engine, &args).await,
        "XTRIM" => stream::xtrim(engine, &args).await,
        "XSETID" => stream::xsetid(engine, &args).await,
        "XINFO" => stream::xinfo(engine, &args).await,
        "XGROUP" => xgroup::xgroup(engine, &args).await,
        "XREADGROUP" => xgroup::xreadgroup(engine, &args).await,
        "XACK" => xgroup::xack(engine, &args).await,
        "XPENDING" => xgroup::xpending(engine, &args).await,
        "XCLAIM" => xgroup::xclaim(engine, &args).await,
        "XAUTOCLAIM" => xgroup::xautoclaim(engine, &args).await,

        // --- Lua scripting (design/11) ---
        "EVAL" => script::eval(engine, &args).await,
        "EVALSHA" => script::evalsha(engine, &args).await,
        "SCRIPT" => script::script_cmd(engine, &args).await,

        // --- HyperLogLog ---
        "PFADD" => hll::pfadd(engine, &args).await,
        "PFCOUNT" => hll::pfcount(engine, &args).await,
        "PFMERGE" => hll::pfmerge(engine, &args).await,

        // --- pub/sub ---
        "SUBSCRIBE" => pubsub::subscribe(engine, sess, &args, out),
        "UNSUBSCRIBE" => pubsub::unsubscribe(engine, sess, &args, out),
        "PSUBSCRIBE" => pubsub::psubscribe(engine, sess, &args, out),
        "PUNSUBSCRIBE" => pubsub::punsubscribe(engine, sess, &args, out),
        "PUBLISH" => pubsub::publish(engine, &args),
        "PUBSUB" => pubsub::pubsub_cmd(engine, &args),

        _ => Reply::err(format!(
            "ERR unknown command '{}'",
            String::from_utf8_lossy(&args[0])
        )),
    };
    if crate::store::scan_errors_total() != scan_errors_before {
        // A write may already have been applied; the client must retry to learn
        // the outcome, which is the same contract as a connection drop.
        return Reply::err(
            "MISCONF a storage scan did not complete, so this reply would be \
             based on a partial view of the data; retry (see \
             marekvs_scan_errors_total)",
        );
    }
    reply
}

// ---------------------------------------------------------------------------
// shared argument helpers
// ---------------------------------------------------------------------------

pub fn parse_i64(b: &[u8]) -> Option<i64> {
    std::str::from_utf8(b).ok()?.parse().ok()
}

/// Resolve a client TTL argument (`n` seconds/milliseconds, relative to `now`
/// or an absolute unix time) to an absolute deadline in ms, with every step
/// checked. `None` = the value does not fit (Redis: "invalid expire time").
///
/// The result is clamped to >= 1: deadline 0 is the internal "no TTL"
/// sentinel and must never come out of an arithmetic path (an absolute time
/// <= 0 is "long past", which the callers turn into an immediate expiry).
/// Bounded by `i64::MAX` like Redis, so PEXPIRETIME's `as i64` stays exact.
pub fn expire_deadline(n: i64, mult: u64, absolute: bool, now: u64) -> Option<u64> {
    let ms = n.checked_mul(i64::try_from(mult).ok()?)?;
    let at = if absolute {
        ms
    } else {
        ms.checked_add(i64::try_from(now).ok()?)?
    };
    Some(at.max(1) as u64)
}

/// [`expire_deadline`] for commands that *set* a TTL together with a value
/// (SET/SETEX/GETEX/PROTO.SET...): Redis rejects `n <= 0` outright there
/// instead of treating it as an instant expiry.
pub fn set_ttl_deadline(n: i64, mult: u64, absolute: bool, now: u64) -> Option<u64> {
    if n <= 0 {
        return None;
    }
    expire_deadline(n, mult, absolute, now)
}

/// Validated options of HSCAN / SSCAN / ZSCAN: `key cursor [MATCH p]
/// [COUNT n] [NOVALUES]`.
pub struct ScanOpts {
    pub pattern: Option<Vec<u8>>,
    pub novalues: bool,
}

/// Parse the tail of a collection scan. The cursor must be an unsigned
/// integer (`ERR invalid cursor`), COUNT a positive integer (`ERR value is not
/// an integer or out of range` / `ERR syntax error`), MATCH and COUNT need
/// their argument, and NOVALUES is only accepted when `allow_novalues`.
///
/// These scans are single-pass by design (design/03, v1): every call returns
/// the whole collection with cursor 0, so COUNT is validated as the hint it is
/// in Redis but does not page.
pub fn parse_scan_opts(args: &[Vec<u8>], allow_novalues: bool) -> Result<ScanOpts, Reply> {
    if parse_u64(&args[2]).is_none() {
        return Err(Reply::err("ERR invalid cursor"));
    }
    let mut o = ScanOpts {
        pattern: None,
        novalues: false,
    };
    let mut i = 3;
    while i < args.len() {
        if eq_ignore_case(&args[i], "MATCH") {
            o.pattern = Some(args.get(i + 1).ok_or_else(Reply::syntax)?.clone());
            i += 2;
        } else if eq_ignore_case(&args[i], "COUNT") {
            let n =
                parse_i64(args.get(i + 1).ok_or_else(Reply::syntax)?).ok_or_else(Reply::not_int)?;
            if n < 1 {
                return Err(Reply::syntax());
            }
            i += 2;
        } else if allow_novalues && eq_ignore_case(&args[i], "NOVALUES") {
            o.novalues = true;
            i += 1;
        } else {
            return Err(Reply::syntax());
        }
    }
    Ok(o)
}

/// Constant-time byte-string equality for secrets (AUTH passwords).
///
/// `==` on slices returns at the first differing byte, which lets a remote
/// client recover a password one byte at a time from response timing. This
/// always walks `max(a.len(), b.len())` bytes and folds every difference (the
/// lengths included) into one accumulator, so the time depends on the lengths
/// only, never on where the inputs differ. `black_box` keeps the optimizer
/// from turning the loop back into an early exit.
pub fn ct_eq(a: &[u8], b: &[u8]) -> bool {
    let mut diff = a.len() ^ b.len();
    for i in 0..a.len().max(b.len()) {
        let x = a.get(i).copied().unwrap_or(0);
        let y = b.get(i).copied().unwrap_or(0);
        diff |= usize::from(x ^ y);
    }
    std::hint::black_box(diff) == 0
}

/// Upper bound for `Vec::with_capacity` fed by a client-chosen count (COUNT
/// of LPOP/ZPOPMIN/SRANDMEMBER...). The collection may hold far fewer
/// elements than asked for, and `with_capacity(usize::MAX)` is a
/// capacity-overflow panic, so reserve at most a page and let the vector grow
/// to the real size.
pub fn bounded_capacity(requested: usize) -> usize {
    requested.min(1024)
}

/// Longest timeout accepted, in seconds (100 years). Redis allows up to
/// `LLONG_MAX` ms, but `Instant::now() + timeout` panics when it overflows,
/// and nobody waits longer than a century.
const MAX_TIMEOUT_SECS: f64 = 100.0 * 365.0 * 86_400.0;

/// Parse a timeout in (fractional) seconds, as BLPOP & co. and DEBUG SLEEP
/// take it, with Redis' three distinct failures:
/// `ERR timeout is not a float or out of range` (also NaN),
/// `ERR timeout is negative`, `ERR timeout is out of range` (inf, huge).
/// `Duration::from_secs_f64` panics on exactly those inputs, so the checked
/// constructor is used.
pub fn parse_timeout(b: &[u8]) -> Result<std::time::Duration, Reply> {
    let secs =
        parse_f64(b).ok_or_else(|| Reply::err("ERR timeout is not a float or out of range"))?;
    if secs < 0.0 {
        return Err(Reply::err("ERR timeout is negative"));
    }
    if secs > MAX_TIMEOUT_SECS {
        return Err(Reply::err("ERR timeout is out of range"));
    }
    std::time::Duration::try_from_secs_f64(secs)
        .map_err(|_| Reply::err("ERR timeout is out of range"))
}

/// [`parse_timeout`] for blocking commands, where `0` means block forever
/// (`None`).
pub fn parse_block_timeout(b: &[u8]) -> Result<Option<std::time::Duration>, Reply> {
    parse_timeout(b).map(|d| (!d.is_zero()).then_some(d))
}

/// Largest reply a negative (repeats allowed) random-member count may ask
/// for. Redis has no cap and simply runs out of memory; here the reply is
/// built in one allocation on a shard thread, so refuse absurd sizes with the
/// same "out of range" error instead.
const MAX_REPEATING_REPLY: u64 = 1 << 24;

/// Parse the COUNT of SRANDMEMBER / ZRANDMEMBER / HRANDFIELD.
///
/// A non-integer is `ERR value is not an integer or out of range`. `limit` is
/// the largest accepted magnitude (Redis: `LONG_MAX` for SRANDMEMBER,
/// `LONG_MAX/2` for ZRANDMEMBER and HRANDFIELD), anything beyond it replies
/// `ERR value is out of range`; `i64::MIN` is always out (it has no absolute
/// value). A negative count asks for that many items *with repeats*, so its
/// reply size is not bounded by the collection and gets [`MAX_REPEATING_REPLY`].
pub fn parse_rand_count(b: &[u8], limit: i64) -> Result<i64, Reply> {
    let n = parse_i64(b).ok_or_else(Reply::not_int)?;
    let mag = n.unsigned_abs();
    let out_of_range = mag > limit as u64 || (n < 0 && mag > MAX_REPEATING_REPLY);
    if out_of_range {
        return Err(Reply::err("ERR value is out of range"));
    }
    Ok(n)
}

/// Validate a client `numkeys` against the arguments actually present.
/// `Some(n)` when `n` keys starting at `args[first]` fit in `len` arguments;
/// `None` when they do not, including when the sum would overflow `usize`
/// (`numkeys` is client-chosen up to `u64::MAX`, and `first + numkeys` on the
/// raw value panics a release server).
pub fn numkeys_fit(numkeys: u64, first: usize, len: usize) -> Option<usize> {
    let n = usize::try_from(numkeys).ok()?;
    (first.checked_add(n)? <= len).then_some(n)
}

/// `ERR invalid expire time in '<cmd>' command`.
pub fn invalid_expire(cmd: &str) -> Reply {
    Reply::Err(format!(
        "ERR invalid expire time in '{}' command",
        cmd.to_lowercase()
    ))
}

pub fn parse_u64(b: &[u8]) -> Option<u64> {
    std::str::from_utf8(b).ok()?.parse().ok()
}

pub fn parse_f64(b: &[u8]) -> Option<f64> {
    let s = std::str::from_utf8(b).ok()?.trim();
    match s.to_ascii_lowercase().as_str() {
        "inf" | "+inf" | "infinity" | "+infinity" => Some(f64::INFINITY),
        "-inf" | "-infinity" => Some(f64::NEG_INFINITY),
        _ => {
            let f: f64 = s.parse().ok()?;
            if f.is_nan() {
                None
            } else {
                Some(f)
            }
        }
    }
}

pub fn eq_ignore_case(b: &[u8], s: &str) -> bool {
    b.eq_ignore_ascii_case(s.as_bytes())
}

/// Format a float the way Redis does (no trailing .0 on integral values).
pub fn fmt_f64(f: f64) -> String {
    if f == f.trunc() && f.abs() < 1e17 && f.is_finite() {
        format!("{}", f as i64)
    } else if f == f64::INFINITY {
        "inf".into()
    } else if f == f64::NEG_INFINITY {
        "-inf".into()
    } else {
        format!("{f}")
    }
}

/// Normalize a possibly-negative index against a length, Redis style.
pub fn norm_index(idx: i64, len: usize) -> i64 {
    if idx < 0 {
        idx + len as i64
    } else {
        idx
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ct_eq_matches_slice_equality() {
        assert!(ct_eq(b"", b""));
        assert!(ct_eq(b"hunter2", b"hunter2"));
        assert!(!ct_eq(b"hunter2", b"hunter3"));
        assert!(!ct_eq(b"hunter2", b"Hunter2"));
        // A prefix, a superstring and a NUL-padded value are all different.
        assert!(!ct_eq(b"hunter", b"hunter2"));
        assert!(!ct_eq(b"hunter2", b"hunter"));
        assert!(!ct_eq(b"hunter2", b"hunter2\0"));
        assert!(!ct_eq(b"", b"\0"));
    }
}
