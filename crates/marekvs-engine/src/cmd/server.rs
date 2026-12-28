//! Server/connection management family.

use std::sync::Arc;

use crate::cmd::{eq_ignore_case, parse_u64};
use crate::reply::Reply;
use crate::store::now_ms;
use crate::{Engine, Session};
use marekvs_resp::ReplyBuf;

pub fn ping(args: &[Vec<u8>]) -> Reply {
    match args.len() {
        1 => Reply::Simple("PONG"),
        2 => Reply::Bulk(args[1].clone()),
        _ => Reply::wrong_args("ping"),
    }
}

pub fn echo(args: &[Vec<u8>]) -> Reply {
    if args.len() != 2 {
        return Reply::wrong_args("echo");
    }
    Reply::Bulk(args[1].clone())
}

pub fn hello(
    engine: &Arc<Engine>,
    sess: &mut Session,
    args: &[Vec<u8>],
    out: &mut ReplyBuf,
) -> Reply {
    let mut i = 1;
    if let Some(ver) = args.get(1) {
        match parse_u64(ver) {
            Some(2) => sess.resp3 = false,
            Some(3) => sess.resp3 = true,
            _ => return Reply::err("NOPROTO unsupported protocol version"),
        }
        i = 2;
    }
    while i < args.len() {
        if eq_ignore_case(&args[i], "AUTH") {
            let (Some(_user), Some(pass)) = (args.get(i + 1), args.get(i + 2)) else {
                return Reply::syntax();
            };
            let rp = engine.requirepass.read();
            if !rp.is_empty() && !crate::cmd::ct_eq(pass, rp.as_bytes()) {
                return Reply::err("WRONGPASS invalid username-password pair or user is disabled.");
            }
            drop(rp);
            sess.authenticated = true;
            i += 3;
        } else if eq_ignore_case(&args[i], "SETNAME") {
            if let Some(name) = args.get(i + 1) {
                sess.name = String::from_utf8_lossy(name).into_owned();
            }
            i += 2;
        } else {
            return Reply::syntax();
        }
    }
    if !engine.requirepass.read().is_empty() && !sess.authenticated {
        return Reply::err("NOAUTH HELLO must be called with the client already authenticated");
    }
    out.resp3 = sess.resp3;
    Reply::Map(vec![
        (Reply::bulk_str("server"), Reply::bulk_str("marekvs")),
        (
            Reply::bulk_str("version"),
            Reply::bulk_str(env!("CARGO_PKG_VERSION")),
        ),
        (
            Reply::bulk_str("proto"),
            Reply::Int(if sess.resp3 { 3 } else { 2 }),
        ),
        (Reply::bulk_str("id"), Reply::Int(sess.id as i64)),
        (Reply::bulk_str("mode"), Reply::bulk_str("cluster")),
        (Reply::bulk_str("role"), Reply::bulk_str("master")),
        (Reply::bulk_str("modules"), Reply::Array(vec![])),
    ])
}

pub fn auth(engine: &Arc<Engine>, sess: &mut Session, args: &[Vec<u8>]) -> Reply {
    let pass = match args.len() {
        2 => &args[1],
        3 => &args[2], // AUTH user pass
        _ => return Reply::wrong_args("auth"),
    };
    let rp = engine.requirepass.read();
    if rp.is_empty() {
        return Reply::err("ERR Client sent AUTH, but no password is set.");
    }
    if crate::cmd::ct_eq(pass, rp.as_bytes()) {
        sess.authenticated = true;
        Reply::ok()
    } else {
        Reply::err("WRONGPASS invalid username-password pair or user is disabled.")
    }
}

pub fn reset(engine: &Arc<Engine>, sess: &mut Session) -> Reply {
    engine.pubsub.drop_session(sess.id, &sess.subs, &sess.psubs);
    sess.subs.clear();
    sess.psubs.clear();
    sess.resp3 = false;
    sess.authenticated = engine.requirepass.read().is_empty();
    sess.cluster_client = false;
    Reply::Simple("RESET")
}

pub fn select(args: &[Vec<u8>]) -> Reply {
    match args.get(1).and_then(|b| parse_u64(b)) {
        Some(0) => Reply::ok(),
        Some(_) => Reply::err("ERR DB index is out of range (marekvs is single-database)"),
        None => Reply::not_int(),
    }
}

pub fn client(sess: &mut Session, args: &[Vec<u8>]) -> Reply {
    if args.len() < 2 {
        return Reply::wrong_args("client");
    }
    let sub = String::from_utf8_lossy(&args[1]).to_uppercase();
    match sub.as_str() {
        "ID" => Reply::Int(sess.id as i64),
        "GETNAME" => Reply::Bulk(sess.name.clone().into_bytes()),
        "SETNAME" => {
            if let Some(name) = args.get(2) {
                sess.name = String::from_utf8_lossy(name).into_owned();
                Reply::ok()
            } else {
                Reply::wrong_args("client")
            }
        }
        "INFO" => Reply::Bulk(
            format!(
                "id={} name={} resp={}",
                sess.id,
                sess.name,
                if sess.resp3 { 3 } else { 2 }
            )
            .into_bytes(),
        ),
        "LIST" => Reply::Bulk(
            format!(
                "id={} name={} resp={}\n",
                sess.id,
                sess.name,
                if sess.resp3 { 3 } else { 2 }
            )
            .into_bytes(),
        ),
        "NO-EVICT" | "NO-TOUCH" | "SETINFO" => Reply::ok(),
        _ => Reply::err(format!("ERR CLIENT subcommand '{sub}' not supported")),
    }
}

/// `COMMAND` and its subcommands, driven by the static [`command_docs`] table.
/// redis-cli 7+/8 fetches `COMMAND DOCS` at connect to build tab-completion and
/// inline hints, and `COMMAND INFO`/`COUNT` back HELP and other tooling.
pub fn command_cmd(args: &[Vec<u8>]) -> Reply {
    use crate::cmd::command_docs;

    // Bare COMMAND → INFO for every command.
    if args.len() < 2 {
        return Reply::Array(
            command_docs::all()
                .iter()
                .map(command_docs::info_entry)
                .collect(),
        );
    }
    let sub = String::from_utf8_lossy(&args[1]).to_uppercase();
    match sub.as_str() {
        "COUNT" => Reply::Int(command_docs::all().len() as i64),
        "LIST" => Reply::Array(
            command_docs::all()
                .iter()
                .map(|d| Reply::bulk_str(d.name))
                .collect(),
        ),
        "INFO" => {
            // No names → all; otherwise one entry per name (unknown → null).
            let entries: Vec<Reply> = if args.len() == 2 {
                command_docs::all()
                    .iter()
                    .map(command_docs::info_entry)
                    .collect()
            } else {
                args[2..]
                    .iter()
                    .map(|n| {
                        let name = String::from_utf8_lossy(n);
                        match command_docs::find(&name) {
                            Some(d) => command_docs::info_entry(d),
                            None => Reply::NullArray,
                        }
                    })
                    .collect()
            };
            Reply::Array(entries)
        }
        "DOCS" => {
            let pairs: Vec<(Reply, Reply)> = if args.len() == 2 {
                command_docs::all()
                    .iter()
                    .map(|d| (Reply::bulk_str(d.name), command_docs::docs_value(d)))
                    .collect()
            } else {
                args[2..]
                    .iter()
                    .filter_map(|n| {
                        let name = String::from_utf8_lossy(n);
                        command_docs::find(&name)
                            .map(|d| (Reply::bulk_str(d.name), command_docs::docs_value(d)))
                    })
                    .collect()
            };
            Reply::Map(pairs)
        }
        "GETKEYS" | "GETKEYSANDFLAGS" => {
            if args.len() < 3 {
                return Reply::err("ERR Unknown subcommand or wrong number of arguments");
            }
            command_docs::getkeys(&args[2..])
        }
        _ => Reply::err(format!(
            "ERR Unknown COMMAND subcommand or wrong number of arguments for '{sub}'"
        )),
    }
}

/// Map a Redis loglevel to tracing directives; anything else is passed
/// through verbatim as a tracing `EnvFilter` spec (so
/// `CONFIG SET loglevel debug,chitchat=warn` works too).
fn loglevel_to_filter(level: &str) -> String {
    match level.to_ascii_lowercase().as_str() {
        "nothing" => "off".into(),
        "warning" => "warn".into(),
        "notice" => "info".into(),
        "verbose" => "debug".into(),
        "debug" => "trace".into(),
        other => other.into(),
    }
}

/// `yes`/`no`, `on`/`off`, `1`/`0`, case-insensitive.
pub(crate) fn parse_switch(v: &str) -> Option<bool> {
    match v.trim().to_ascii_lowercase().as_str() {
        "yes" | "on" | "1" => Some(true),
        "no" | "off" | "0" => Some(false),
        _ => None,
    }
}

pub fn config(engine: &Arc<Engine>, args: &[Vec<u8>]) -> Reply {
    if args.len() < 2 {
        return Reply::wrong_args("config");
    }
    let sub = String::from_utf8_lossy(&args[1]).to_uppercase();
    match sub.as_str() {
        "GET" => {
            // Live values for the runtime-settable knobs, sane statics for
            // common client probes; unknown → empty map.
            let limit = engine
                .script_time_limit_ms
                .load(std::sync::atomic::Ordering::Relaxed)
                .to_string();
            let known: &[(&str, String)] = &[
                ("maxmemory", "0".into()),
                ("maxmemory-policy", "noeviction".into()),
                ("appendonly", "no".into()),
                ("save", String::new()),
                ("databases", "1".into()),
                ("requirepass", engine.requirepass.read().clone()),
                ("lua-time-limit", limit.clone()),
                ("busy-reply-threshold", limit),
                ("loglevel", engine.log_filter.read().clone()),
                (
                    "cluster-redirects",
                    if engine
                        .cluster_redirects
                        .load(std::sync::atomic::Ordering::Relaxed)
                    {
                        "yes"
                    } else {
                        "no"
                    }
                    .into(),
                ),
                (
                    "read-profiling",
                    if engine.store.db.read_profiling_enabled() {
                        "yes"
                    } else {
                        "no"
                    }
                    .into(),
                ),
                (
                    "budget-default-ttl-ms",
                    engine
                        .budget_default_ttl_ms
                        .load(std::sync::atomic::Ordering::Relaxed)
                        .to_string(),
                ),
                (
                    "budget-max-ttl-ms",
                    engine
                        .budget_max_ttl_ms
                        .load(std::sync::atomic::Ordering::Relaxed)
                        .to_string(),
                ),
                (
                    "budget-reclaim-grace-ms",
                    engine
                        .budget_reclaim_grace_ms
                        .load(std::sync::atomic::Ordering::Relaxed)
                        .to_string(),
                ),
            ];
            let mut pairs = Vec::new();
            for pat in &args[2..] {
                let p = String::from_utf8_lossy(pat).to_lowercase();
                for (k, v) in known {
                    if crate::pubsub::glob_match(p.as_bytes(), k.as_bytes()) {
                        pairs.push((Reply::bulk_str(*k), Reply::bulk_str(v.clone())));
                    }
                }
            }
            Reply::Map(pairs)
        }
        "SET" => {
            // CONFIG SET param value [param value ...] (Redis 7 form).
            // Known keys apply live; unknown keys are accepted and ignored
            // (config is env-driven — this keeps redis-benchmark & friends
            // working). Runtime changes are ephemeral: the env is the source
            // of truth again after a restart.
            if args.len() < 4 || !args.len().is_multiple_of(2) {
                return Reply::wrong_args("config|set");
            }
            for kv in args[2..].chunks(2) {
                let key = String::from_utf8_lossy(&kv[0]).to_lowercase();
                let val = String::from_utf8_lossy(&kv[1]).into_owned();
                match key.as_str() {
                    "requirepass" => *engine.requirepass.write() = val,
                    "lua-time-limit" | "busy-reply-threshold" => match val.parse::<u64>() {
                        Ok(ms) => engine
                            .script_time_limit_ms
                            .store(ms, std::sync::atomic::Ordering::Relaxed),
                        Err(_) => {
                            return Reply::err(format!(
                                "ERR CONFIG SET failed - argument couldn't be parsed into an integer for '{key}'"
                            ))
                        }
                    },
                    "budget-default-ttl-ms" | "budget-max-ttl-ms" | "budget-reclaim-grace-ms" => {
                        match val.parse::<u64>() {
                            Ok(ms) if ms > 0 => {
                                let slot = match key.as_str() {
                                    "budget-default-ttl-ms" => &engine.budget_default_ttl_ms,
                                    "budget-max-ttl-ms" => &engine.budget_max_ttl_ms,
                                    _ => &engine.budget_reclaim_grace_ms,
                                };
                                slot.store(ms, std::sync::atomic::Ordering::Relaxed);
                            }
                            _ => {
                                return Reply::err(format!(
                                    "ERR CONFIG SET failed - argument couldn't be parsed into a positive integer for '{key}'"
                                ))
                            }
                        }
                    }
                    "cluster-redirects" => {
                        let Some(on) = parse_switch(&val) else {
                            return Reply::err(format!(
                                "ERR CONFIG SET failed - argument must be 'yes' or 'no' for '{key}'"
                            ));
                        };
                        engine
                            .cluster_redirects
                            .store(on, std::sync::atomic::Ordering::Relaxed);
                    }
                    "read-profiling" => {
                        let Some(on) = parse_switch(&val) else {
                            return Reply::err(format!(
                                "ERR CONFIG SET failed - argument must be 'yes' or 'no' for '{key}'"
                            ));
                        };
                        engine
                            .store
                            .read_profile
                            .set_enabled(&engine.store, &engine.metrics, on);
                    }
                    "loglevel" => {
                        let spec = loglevel_to_filter(&val);
                        let hook = engine.log_reload.read().clone();
                        let Some(hook) = hook else {
                            return Reply::err(
                                "ERR loglevel is not reloadable in this build (no tracing hook installed)",
                            );
                        };
                        if let Err(e) = hook(&spec) {
                            return Reply::err(format!("ERR CONFIG SET loglevel failed - {e}"));
                        }
                        *engine.log_filter.write() = spec;
                    }
                    _ => {} // accepted, ignored (env-driven config)
                }
            }
            Reply::ok()
        }
        "RESETSTAT" | "REWRITE" => Reply::ok(),
        _ => Reply::err(format!("ERR CONFIG subcommand '{sub}' not supported")),
    }
}

/// INFO [section ...] — Redis-shaped sections with real values (the first
/// cut hardcoded tcp_port/clients and buried cluster stats in the
/// replication section). Sections: server, clients, persistence (with the
/// column-family settings in effect), readprofile,
/// replication, cluster, backup, keyspace; no args / "all" / "default" /
/// "everything" = all of them.
pub async fn info(engine: &Arc<Engine>, args: &[Vec<u8>]) -> Reply {
    let wanted: Vec<String> = args[1..]
        .iter()
        .map(|a| String::from_utf8_lossy(a).to_lowercase())
        .filter(|s| !matches!(s.as_str(), "all" | "default" | "everything"))
        .collect();
    let want = |s: &str| wanted.is_empty() || wanted.iter().any(|w| w == s);
    let mut out = String::new();

    if want("server") {
        let uptime = (now_ms() - engine.started_at_ms) / 1000;
        out.push_str(&format!(
            "# Server\r\nredis_version:7.4.0\r\nredis_mode:cluster\r\nserver_name:marekvs\r\n\
             marekvs_version:{}\r\nrun_id:{}\r\ntcp_port:{}\r\nuptime_in_seconds:{}\r\n\
             uptime_in_days:{}\r\nnode_id:{}\r\n\r\n",
            env!("CARGO_PKG_VERSION"),
            engine.run_id,
            engine.tcp_port.load(std::sync::atomic::Ordering::Relaxed),
            uptime,
            uptime / 86_400,
            engine.store.node_id,
        ));
    }
    if want("clients") {
        out.push_str(&format!(
            "# Clients\r\nconnected_clients:{}\r\nblocked_clients:0\r\n\r\n",
            engine
                .clients
                .load(std::sync::atomic::Ordering::Relaxed)
                .max(0),
        ));
    }
    if want("persistence") {
        out.push_str(&persistence_info(&engine.store));
    }
    if want("readprofile") {
        out.push_str(&read_profile_info(&engine.store));
    }
    if want("replication") {
        // When following an upstream Redis master (REPLICAOF) we report
        // role:slave and the link details; marekvs stays writable (AP), so
        // slave_read_only is always 0.
        let up = engine.replicaof_info();
        let role = if up.active { "slave" } else { "master" };
        let extra = engine
            .replication_info
            .read()
            .as_ref()
            .map(|f| f())
            .unwrap_or_default();
        out.push_str(&format!(
            "# Replication\r\nrole:{}\r\n{}connected_slaves:0\r\n{}\r\n",
            role, up.lines, extra,
        ));
    }
    if want("cluster") {
        let cluster = engine
            .cluster_info
            .read()
            .as_ref()
            .map(|f| f())
            .unwrap_or_else(|| "cluster_enabled:0\r\n".to_string());
        out.push_str(&format!("# Cluster\r\n{cluster}\r\n"));
    }
    if want("postgres") {
        if let Some(ctl) = engine.mirror.ctl() {
            out.push_str(&format!("# Postgres\r\n{}\r\n", ctl.info()));
        }
    }
    if want("backup") {
        out.push_str(&backup_info(engine));
    }
    if want("keyspace") {
        let stats = match keyspace_stats(engine).await {
            Ok(stats) => stats,
            Err(e) => return crate::cmd::generic::scan_incomplete_reply(&e),
        };
        out.push_str("# Keyspace\r\n");
        if stats.keys > 0 {
            out.push_str(&format!(
                "db0:keys={},expires={},avg_ttl={}\r\n",
                stats.keys,
                stats.expires,
                stats.avg_ttl_ms()
            ));
        }
        out.push_str("\r\n");
    }
    Reply::Bulk(out.into_bytes())
}

/// `# Readprofile`: the engine's read-profiling counters since the last
/// enable or reset (not the Prometheus mirror, so `DEBUG READPROFILE RESET`
/// gives a clean window), then the derived ratios.
fn read_profile_info(store: &crate::store::Store) -> String {
    use crate::store::read_profile;
    let stats = store.db.read_stats();
    let mut out = format!(
        "# Readprofile\r\nread_profiling:{}\r\n",
        u8::from(store.db.read_profiling_enabled())
    );
    for (name, v) in read_profile::NAMES
        .iter()
        .zip(read_profile::flatten(&stats))
    {
        out.push_str(&format!("read_profile_{name}:{v}\r\n"));
    }
    for (name, v) in read_profile::ratios(&stats) {
        out.push_str(&format!("read_profile_{name}:{v:.4}\r\n"));
    }
    out.push_str("\r\n");
    out
}

/// `# Persistence`. Column-family settings are the PERSISTED values, the ones
/// in force. The open alters the ones ondaDB can change on a live family, so
/// only create-only fields (or a change ondaDB refused) can differ from what
/// the environment asks for. Each such field also gets a `_requested` line,
/// and `cf_config_mismatches` counts them.
fn persistence_info(store: &crate::store::Store) -> String {
    let sync_mode = store
        .cf_config
        .iter()
        .find(|r| r.family == "data" && r.field == "sync_mode")
        .map_or("unknown", |r| r.effective.as_str());
    let mut out = format!(
        "# Persistence\r\nloading:0\r\npersistence_engine:ondadb\r\nsync_mode:{sync_mode}\r\n"
    );
    let mut mismatches = 0;
    for r in &store.cf_config {
        out.push_str(&format!("cf_{}_{}:{}\r\n", r.family, r.field, r.effective));
        if r.mismatch() {
            mismatches += 1;
            out.push_str(&format!(
                "cf_{}_{}_requested:{}\r\n",
                r.family, r.field, r.requested
            ));
        }
    }
    out.push_str(&format!("cf_config_mismatches:{mismatches}\r\n"));
    out.push_str(&format!(
        "cf_create_only_drift:{}\r\n\r\n",
        store.cf_create_only_drift.len()
    ));
    out
}

/// An observed aggregate across shards, not a global read snapshot.
#[derive(Default)]
struct KeyspaceStats {
    keys: u64,
    expires: u64,
    remaining_ttl_ms: u128,
}

impl KeyspaceStats {
    fn avg_ttl_ms(&self) -> u64 {
        self.remaining_ttl_ms
            .checked_div(self.expires as u128)
            .unwrap_or(0) as u64
    }
}

/// Enumerate candidates once, then inspect visibility and key-level deadlines
/// on each key's owning shard. Member deadlines and shadowed physical records
/// are not logical key expirations. This scan is explicit command work only.
async fn keyspace_stats(
    engine: &Arc<Engine>,
) -> Result<KeyspaceStats, crate::store::ScanIncomplete> {
    let shard_count = engine.store.shard_count();
    // Phase 1 enumerates off shard 0 under read views (see
    // store::read_view::walk_keyspace); phase 2 checks each key on its shard.
    let (_, groups) = crate::store::read_view::walk_keyspace(
        &engine.store,
        Vec::new(),
        (
            std::collections::HashSet::<Vec<u8>>::new(),
            vec![Vec::<Vec<u8>>::new(); shard_count],
        ),
        move |(seen, groups), k, _| {
            if let Some(p) = marekvs_core::ikey::parse(k) {
                if p.tag != b'Z' && p.userkey.first() != Some(&0) && seen.insert(p.userkey.to_vec())
                {
                    let shard = p.pid as usize % groups.len();
                    groups[shard].push(p.userkey.to_vec());
                }
            }
            true
        },
    )
    .await?;
    let mut total = KeyspaceStats::default();
    for (shard, keys) in groups.into_iter().enumerate() {
        if keys.is_empty() {
            continue;
        }
        let stats = engine
            .store
            .run(shard as u16, move |ctx| {
                let mut stats = KeyspaceStats::default();
                let now = crate::store::now_ms();
                for key in keys {
                    if let Some(env) = crate::cmd::generic::ttl_envelope(ctx, &key) {
                        stats.keys += 1;
                        if env.ttl_deadline_ms > now {
                            stats.expires += 1;
                            stats.remaining_ttl_ms += (env.ttl_deadline_ms - now) as u128;
                        }
                    }
                }
                stats
            })
            .await;
        total.keys += stats.keys;
        total.expires += stats.expires;
        total.remaining_ttl_ms += stats.remaining_ttl_ms;
    }
    Ok(total)
}

/// REPLICAOF host port | REPLICAOF NO ONE (SLAVEOF alias). Reply is immediate;
/// the actual sync/stream work happens in the background task installed via
/// [`Engine::set_replicaof`].
pub fn replicaof(engine: &Arc<Engine>, args: &[Vec<u8>]) -> Reply {
    if args.len() != 3 {
        return Reply::wrong_args("replicaof");
    }
    let Some(ctl) = engine.replicaof.read().clone() else {
        return Reply::err("ERR upstream replication is not enabled on this node");
    };
    if eq_ignore_case(&args[1], "NO") && eq_ignore_case(&args[2], "ONE") {
        ctl.stop();
        return Reply::ok();
    }
    let host = String::from_utf8_lossy(&args[1]).into_owned();
    let Some(port) = parse_u64(&args[2]).filter(|p| *p > 0 && *p <= u16::MAX as u64) else {
        return Reply::err("ERR Invalid master port");
    };
    ctl.replicaof(host, port as u16);
    Reply::ok()
}

pub async fn dbsize(engine: &Arc<Engine>) -> Reply {
    match keyspace_stats(engine).await {
        Ok(stats) => Reply::Int(stats.keys.min(i64::MAX as u64) as i64),
        Err(e) => crate::cmd::generic::scan_incomplete_reply(&e),
    }
}

pub async fn flushall(engine: &Arc<Engine>) -> Reply {
    // Mirrored keys belong to their source: the walk below leaves them alone
    // and the source's `on_flush` decides (crate::mirror).
    let rules = engine.mirror.rules();
    // Tombstone every visible key (replicates like any delete).
    // Deletions must run on each key's own shard.
    let walked = crate::store::read_view::walk_keyspace(
        &engine.store,
        Vec::new(),
        (Vec::<Vec<u8>>::new(), None::<Vec<u8>>),
        |(keys, last), k, _| {
            if let Some(p) = marekvs_core::ikey::parse(k) {
                if p.tag != b'Z'
                    && p.userkey.first() != Some(&0)
                    && last.as_deref() != Some(p.userkey)
                {
                    *last = Some(p.userkey.to_vec());
                    keys.push(p.userkey.to_vec());
                }
            }
            true
        },
    )
    .await;
    let keys = match walked {
        Ok((keys, _)) => keys,
        // Deleting what a partial enumeration found and replying OK would
        // claim a flush that did not happen.
        Err(e) => return crate::cmd::generic::scan_incomplete_reply(&e),
    };
    for key in keys {
        if crate::mirror::rule_for(&rules, &key).is_some() {
            continue;
        }
        let k = key.clone();
        engine
            .store
            .run_key(&key, move |ctx| {
                crate::cmd::generic::del_key(ctx, &k);
            })
            .await;
    }
    let mut hit: Vec<(String, crate::mirror::OnFlush)> = Vec::new();
    for r in rules.iter() {
        if r.on_flush != crate::mirror::OnFlush::Skip && !hit.iter().any(|(s, _)| *s == r.source) {
            hit.push((r.source.clone(), r.on_flush));
        }
    }
    if let Some(ctl) = engine.mirror.ctl().filter(|_| !hit.is_empty()) {
        if let Err(e) = ctl.flushed(hit).await {
            return Reply::err(format!(
                "ERR other keys were flushed, but the PostgreSQL-replicated ones were not: {e}"
            ));
        }
    }
    Reply::ok()
}

pub fn time() -> Reply {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap();
    Reply::Array(vec![
        Reply::bulk_str(now.as_secs().to_string()),
        Reply::bulk_str(now.subsec_micros().to_string()),
    ])
}

pub async fn debug(engine: &Arc<Engine>, args: &[Vec<u8>]) -> Reply {
    // DEBUG PERFCTX <key> [<key>...]: ondaDB read-path counters (0.9.0 feature
    // 0.10) for reading those keys, so a latency claim can be attributed to a
    // MECHANISM instead of inferred from wall time. One key reads through the
    // point path, several through the batched one — which is also how
    // `multiget_blocks_deduped` becomes observable, i.e. whether a batch's keys
    // actually shared blocks.
    //
    // The scope must open on the shard thread: PerfContext is thread-affine and
    // counts into whatever scope is open on the thread doing the work.
    //
    // `multiget_parallel_reads` and `multiget_io_waits` (ondaDB 0.10) are not
    // printed on purpose: they count only cold blocks on a storage tier that
    // cannot mmap, and marekvs runs local storage only, so both are always 0.
    if args.len() >= 3 && eq_ignore_case(&args[1], "PERFCTX") {
        let keys: Vec<Vec<u8>> = args[2..].to_vec();
        for k in &keys {
            engine.ensure_local(k).await;
        }
        return engine
            .store
            .run_key(&args[2], move |ctx| {
                let ikeys: Vec<Vec<u8>> = keys
                    .iter()
                    .map(|k| marekvs_core::ikey::string_key(k))
                    .collect();
                let scope = ondadb::perf::enter();
                if ikeys.len() == 1 {
                    let _ = crate::store::read_lww(ctx, &ikeys[0], 0);
                } else {
                    let _ = crate::store::read_lww_batch(ctx, &ikeys, 0);
                }
                let p = scope.finish();
                let mut out = Vec::new();
                let mut kv = |name: &str, v: u64| {
                    out.push(Reply::Bulk(name.as_bytes().to_vec()));
                    out.push(Reply::Int(v as i64));
                };
                kv("keys", ikeys.len() as u64);
                kv("bloom_probes", p.bloom_probes);
                kv("bloom_negatives", p.bloom_negatives);
                kv("memtable_probes", p.memtable_probes);
                kv("sstable_probes", p.sstable_probes);
                kv("index_seeks", p.index_seeks);
                kv("block_cache_hits", p.block_cache_hits);
                kv("block_misses", p.block_misses);
                kv("block_read_bytes", p.block_read_bytes);
                kv("bytes_decompressed", p.bytes_decompressed);
                kv("vlog_reads", p.vlog_reads);
                kv("vlog_cache_hits", p.vlog_cache_hits);
                kv("multiget_blocks_deduped", p.multiget_blocks_deduped);
                Reply::Array(out)
            })
            .await;
    }
    // DEBUG COUNTERSTATE <key> <field>: the same for a counter-valued hash
    // field (T2-12). Reports every live dot separately AND the fold, because
    // the whole point is that the visible number is the fold — a per-dot view
    // is how you see which node contributed what.
    if args.len() == 4 && eq_ignore_case(&args[1], "COUNTERSTATE") {
        let (key, field) = (args[2].clone(), args[3].clone());
        return engine
            .store
            .run_key(&args[2], move |ctx| {
                let ik = marekvs_core::ikey::hash_field_key(&key, &field);
                let Some(raw) = crate::store::get_raw(ctx, &ik) else {
                    return Reply::Null;
                };
                let Some((env, pay)) = marekvs_core::envelope::Envelope::decode(&raw) else {
                    return Reply::err("ERR undecodable record");
                };
                if env.rtype() != marekvs_core::envelope::RecordType::CounterField {
                    return Reply::err("ERR not a counter field");
                }
                let Some(st) = marekvs_core::merge::ElementState::decode(pay) else {
                    return Reply::err("ERR undecodable element");
                };
                let mut out = format!(
                    "hlc={} origin={} dots={}",
                    env.hlc,
                    env.origin,
                    st.live.len()
                );
                for (dot, v) in &st.live {
                    out.push_str(&format!(" [n{}@{}", dot.origin, dot.hlc));
                    match marekvs_core::counter::CounterState::decode(v) {
                        Some(c) => {
                            out.push_str(&format!(
                                " base=({},{},{})",
                                c.base_hlc, c.base_origin, c.base
                            ));
                            for (node, pos, neg) in &c.slots {
                                out.push_str(&format!(" n{node}:+{pos}-{neg}"));
                            }
                        }
                        None => out.push_str(" opaque"),
                    }
                    out.push(']');
                }
                match marekvs_core::merge::counter_field_value(pay) {
                    Some(v) => out.push_str(&format!(" value={v}")),
                    None => out.push_str(" value=none"),
                }
                Reply::Bulk(out.into_bytes())
            })
            .await;
    }
    // DEBUG COUNTERSTATE <key>: raw PN state — base(hlc,origin,val) + slots.
    // Reads strictly locally (no read-through) so divergence is observable.
    if args.len() == 3 && eq_ignore_case(&args[1], "COUNTERSTATE") {
        let key = args[2].clone();
        return engine
            .store
            .run_key(&args[2], move |ctx| {
                match crate::store::read_lww(ctx, &marekvs_core::ikey::string_key(&key), 0) {
                    Some((env, payload))
                        if env.rtype() == marekvs_core::envelope::RecordType::Counter =>
                    {
                        match marekvs_core::counter::CounterState::decode(&payload) {
                            Some(st) => {
                                let mut out = format!(
                                    "hlc={} origin={} base=({},{},{})",
                                    env.hlc, env.origin, st.base_hlc, st.base_origin, st.base
                                );
                                for (node, pos, neg) in &st.slots {
                                    out.push_str(&format!(" n{node}:+{pos}-{neg}"));
                                }
                                Reply::Bulk(out.into_bytes())
                            }
                            None => Reply::err("ERR undecodable counter payload"),
                        }
                    }
                    Some(_) => Reply::err("ERR not a counter record"),
                    None => Reply::Null,
                }
            })
            .await;
    }
    if args.len() >= 2 && eq_ignore_case(&args[1], "READPROFILE") {
        return debug_read_profile(engine, &args[2..]).await;
    }
    if args.len() >= 2 && eq_ignore_case(&args[1], "RECLAIM") {
        return debug_reclaim(engine, &args[2..]);
    }
    if args.len() >= 2 && eq_ignore_case(&args[1], "SLEEP") {
        if let Some(arg) = args.get(2) {
            return match crate::cmd::parse_timeout(arg) {
                Ok(d) => {
                    tokio::time::sleep(d).await;
                    Reply::ok()
                }
                Err(r) => r,
            };
        }
    }
    Reply::ok()
}

/// `DEBUG READPROFILE [GET | RESET | ON | OFF | SAMPLE <seconds>]` (plan 08):
/// database-wide read-path counters, the workload-level companion of
/// `DEBUG PERFCTX`. The reply has `PERFCTX`'s flat `[name, value, ...]`
/// shape: `enabled`, the four operation counts, then every `PerfContext`
/// field under its ondaDB name. No shard hop: the counters are atomics on the
/// shared database.
///
/// `ON` and `OFF` are `CONFIG SET read-profiling`; `ON` while on keeps the
/// counters. `RESET` zeroes them and needs profiling on. `SAMPLE` profiles
/// for the given seconds (at most 300), switches off, and replies with that
/// window; it refuses while profiling is already on, so it never closes a
/// window somebody else opened.
async fn debug_read_profile(engine: &Arc<Engine>, args: &[Vec<u8>]) -> Reply {
    let profile = &engine.store.read_profile;
    let (store, metrics) = (&engine.store, &engine.metrics);
    let reply = |stats: &ondadb::ReadStats, enabled: bool| {
        let mut out = vec![Reply::bulk_str("enabled"), Reply::Int(i64::from(enabled))];
        let fields = crate::store::read_profile::flatten(stats);
        for (name, v) in crate::store::read_profile::NAMES.iter().zip(fields) {
            out.push(Reply::bulk_str(*name));
            out.push(Reply::Int(v.min(i64::MAX as u64) as i64));
        }
        Reply::Array(out)
    };
    let sub = args
        .first()
        .map(|a| String::from_utf8_lossy(a).to_uppercase())
        .unwrap_or_else(|| "GET".into());
    match (sub.as_str(), args.len()) {
        ("GET", 0 | 1) => reply(&store.db.read_stats(), store.db.read_profiling_enabled()),
        ("ON", 1) => {
            profile.set_enabled(store, metrics, true);
            Reply::ok()
        }
        ("OFF", 1) => {
            profile.set_enabled(store, metrics, false);
            Reply::ok()
        }
        ("RESET", 1) => {
            if profile.reset(store, metrics) {
                Reply::ok()
            } else {
                Reply::err("ERR read profiling is off (enabling it starts from zero)")
            }
        }
        ("SAMPLE", 2) => {
            let Some(secs) = std::str::from_utf8(&args[1])
                .ok()
                .and_then(|s| s.parse::<f64>().ok())
                .filter(|s| *s > 0.0 && *s <= 300.0)
            else {
                return Reply::err("ERR SAMPLE wants a number of seconds in (0, 300]");
            };
            match profile
                .sample(store, metrics, std::time::Duration::from_secs_f64(secs))
                .await
            {
                Some(stats) => reply(&stats, false),
                None => Reply::err(
                    "ERR read profiling is already on; read it with DEBUG READPROFILE GET",
                ),
            }
        }
        _ => Reply::err("ERR DEBUG READPROFILE [GET | RESET | ON | OFF | SAMPLE <seconds>]"),
    }
}

/// `DEBUG RECLAIM STATUS | RUN | RANGE <pid-lo> <pid-hi> | ALL [FORCE]`
/// (plan 04): the node-local reclaim worker (`store::reclaim`). Never
/// replicated, and not a write command, so it works while the node answers
/// `MISCONF`. Everything but `STATUS` only queues work and returns `+OK`;
/// progress is in `STATUS` and the `marekvs_reclaim_*` metrics.
fn debug_reclaim(engine: &Arc<Engine>, args: &[Vec<u8>]) -> Reply {
    use crate::store::reclaim::{ReclaimRequest, Sweep, PID_END};
    let reclaim = &engine.store.reclaim;
    let sub = args
        .first()
        .map(|a| String::from_utf8_lossy(a).to_ascii_uppercase());
    let pid = |raw: &[u8]| -> Option<u16> {
        std::str::from_utf8(raw)
            .ok()?
            .parse::<u32>()
            .ok()
            .filter(|&p| p < PID_END)
            .map(|p| p as u16)
    };
    match (sub.as_deref(), args.len()) {
        (Some("STATUS"), 1) => {
            let mut out = Vec::new();
            for (k, v) in reclaim.status().fields() {
                out.push(Reply::Bulk(k.as_bytes().to_vec()));
                out.push(Reply::Bulk(v.into_bytes()));
            }
            Reply::Array(out)
        }
        (Some("RUN"), 1) => {
            reclaim.request(ReclaimRequest::operator());
            Reply::ok()
        }
        (Some("RANGE"), 3) => {
            let (Some(lo), Some(hi)) = (pid(&args[1]), pid(&args[2])) else {
                return Reply::err(format!(
                    "ERR partition ids must be integers in 0..{}",
                    PID_END - 1
                ));
            };
            if lo > hi {
                return Reply::err("ERR pid-lo must not be above pid-hi");
            }
            match reclaim.request_sweep(Sweep::Range { lo, hi }) {
                Ok(()) => Reply::ok(),
                Err(e) => Reply::err(format!("ERR {e}")),
            }
        }
        (Some("ALL"), 1) | (Some("ALL"), 2) => {
            let force = match args.get(1) {
                None => false,
                Some(a) if eq_ignore_case(a, "FORCE") => true,
                Some(_) => return Reply::err("ERR syntax error: DEBUG RECLAIM ALL [FORCE]"),
            };
            match reclaim.request_sweep(Sweep::All { force }) {
                Ok(()) => Reply::ok(),
                Err(e) => Reply::err(format!("ERR {e}")),
            }
        }
        _ => Reply::err(
            "ERR syntax error: DEBUG RECLAIM STATUS | RUN | RANGE <pid-lo> <pid-hi> | ALL [FORCE]",
        ),
    }
}

/// `BACKUP [FULL] | STATUS | LIST | ABORT` (plan 01): node-local online
/// backups to the object store configured by `MAREKVS_BACKUP_URL`.
pub async fn backup(engine: &Arc<Engine>, args: &[Vec<u8>]) -> Reply {
    let sub = args
        .get(1)
        .map(|a| String::from_utf8_lossy(a).to_ascii_uppercase());
    match (sub.as_deref(), args.len()) {
        (None, 1) | (Some("FULL"), 2) => match crate::backup::start(engine, sub.is_some()) {
            Ok(id) => Reply::Bulk(id.into_bytes()),
            Err(e) => Reply::err(e.to_string()),
        },
        (Some("STATUS"), 2) => {
            let st = engine.backup.status(&engine.store.db, engine.store.epoch);
            Reply::Map(
                st.fields()
                    .into_iter()
                    .map(|(k, v)| {
                        (
                            Reply::Bulk(k.as_bytes().to_vec()),
                            Reply::Bulk(v.into_bytes()),
                        )
                    })
                    .collect(),
            )
        }
        (Some("ABORT"), 2) => {
            if engine.backup.config().is_none() {
                return Reply::err(crate::backup::StartError::NotConfigured.to_string());
            }
            if engine.backup.abort("BACKUP ABORT") {
                Reply::ok()
            } else {
                Reply::err("ERR no backup in progress")
            }
        }
        (Some("LIST"), 2) => match crate::backup::list(engine).await {
            Ok(entries) => Reply::Array(
                entries
                    .into_iter()
                    .map(|e| {
                        let mut kv: Vec<(&str, String)> = vec![
                            ("generation", e.info.name.clone()),
                            ("restorable", u8::from(e.info.complete).to_string()),
                            ("current", u8::from(e.current).to_string()),
                        ];
                        if let Some(s) = &e.sidecar {
                            kv.extend([
                                ("sequence", s.sequence.to_string()),
                                ("kind", s.kind.clone()),
                                ("cut_unix_ms", s.cut_unix_ms.to_string()),
                                ("completed_unix_ms", s.completed_unix_ms.to_string()),
                                ("objects", s.objects.to_string()),
                                ("total_bytes", s.total_bytes.to_string()),
                                ("marekvs_version", s.marekvs_version.clone()),
                            ]);
                        }
                        Reply::Map(
                            kv.into_iter()
                                .map(|(k, v)| {
                                    (
                                        Reply::Bulk(k.as_bytes().to_vec()),
                                        Reply::Bulk(v.into_bytes()),
                                    )
                                })
                                .collect(),
                        )
                    })
                    .collect(),
            ),
            Err(e) => Reply::err(format!("ERR {e:#}")),
        },
        _ => Reply::err(
            "ERR syntax error: BACKUP [FULL] | BACKUP STATUS | BACKUP LIST | BACKUP ABORT",
        ),
    }
}

/// `INFO backup` lines.
pub(crate) fn backup_info(engine: &Arc<Engine>) -> String {
    let st = engine.backup.status(&engine.store.db, engine.store.epoch);
    let mut out = String::from("# Backup\r\n");
    for (k, v) in st.fields() {
        // INFO values are single-line; error texts may carry anything.
        let v: String = v
            .chars()
            .map(|c| if c == '\r' || c == '\n' { ' ' } else { c })
            .collect();
        out.push_str(&format!("backup_{k}:{v}\r\n"));
    }
    out.push_str(&format!(
        "backup_restored_timestamp_seconds:{}\r\n\r\n",
        engine.backup.metrics.restored_timestamp_seconds.get()
    ));
    out
}
