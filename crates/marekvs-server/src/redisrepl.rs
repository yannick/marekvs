//! Upstream-Redis replication (`REPLICAOF`): make this marekvs node copy from
//! and continuously follow a **normal Redis master**. This is the live
//! migration path — point marekvs at Redis, it seeds its data and then streams
//! every subsequent write off the master's replication link.
//!
//! Two concurrent phases (design note in the accompanying report):
//!
//! 1. **Streaming** — connect and handshake as a replica (`PING` → `REPLCONF
//!    listening-port` → `REPLCONF capa eof capa psync2` → `PSYNC ? -1`). The
//!    master answers `+FULLRESYNC <replid> <offset>` and ships an RDB snapshot
//!    which we **discard** (we only find its end — both the `$<len>` disk form
//!    and the diskless `$EOF:<mark>` form, see [`RdbSink`]). The link then
//!    becomes a continuous RESP command stream that we apply by driving the
//!    engine's normal [`Engine::dispatch`] — so every write gets proper
//!    envelopes/HLC/cluster replication for free. We track the byte offset and
//!    answer `REPLCONF GETACK *` with `REPLCONF ACK <offset>` (plus an
//!    unsolicited ACK every second) so the master keeps us.
//! 2. **Snapshot copy** — in parallel, a `SCAN`-based copier over a second
//!    ordinary client connection walks every key and installs it locally.
//!    The copy is fuzzy (taken key by key while the master keeps writing), so
//!    each key is read together with the master's replication offset `Y` in a
//!    single `MULTI`/`EXEC`, and installed as a *replacement* under the same
//!    lock the stream applier holds while applying a command ([`CopySync`]):
//!
//!    * stream commands on that key with end offset `<= Y` are already part
//!      of the copied state and are skipped (no double `RPUSH`/`INCR`);
//!    * if the stream already applied a command on the key with end offset
//!      `> Y`, the copy is stale and is re-read (no rollback, no resurrection
//!      of a key the stream deleted).
//!
//!    Known gap: commands whose keys cannot be derived from the static key
//!    spec (`EVAL`, `ZUNIONSTORE`'s `numkeys`, ...) are applied without
//!    this bookkeeping, so such a command landing in a key's copy window can
//!    still be applied twice.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicU8, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use marekvs_engine::pubsub::PubMessage;
use marekvs_engine::{Engine, ReplicaOfCtl, ReplicaOfInfo, Session};
use marekvs_resp::{ReplyBuf, RespParser};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

/// Default `repl-timeout` (Redis default 60 s): a master that sends nothing
/// for this long is considered dead and the link is re-established.
const DEFAULT_REPL_TIMEOUT: Duration = Duration::from_secs(60);

/// Longest single protocol line accepted from the master.
const MAX_LINE: usize = 64 * 1024;

/// Deepest reply nesting accepted from the master.
const MAX_DEPTH: usize = 32;

/// Largest bulk reply accepted from the master (Redis `proto-max-bulk-len`).
const MAX_BULK_REPLY: usize = 512 * 1024 * 1024;

/// How often the copier re-reads a key the stream keeps writing before
/// leaving that key to the stream.
const MAX_KEY_ATTEMPTS: usize = 5;

/// `MAREKVS_REPL_TIMEOUT_SECS` (default 60; `0` is rejected as invalid).
fn repl_timeout_from_env() -> Duration {
    match std::env::var("MAREKVS_REPL_TIMEOUT_SECS") {
        Ok(v) => match v.trim().parse::<u64>() {
            Ok(n) if n > 0 => Duration::from_secs(n),
            _ => {
                tracing::warn!(
                    value = v,
                    "MAREKVS_REPL_TIMEOUT_SECS must be a positive integer; using 60"
                );
                DEFAULT_REPL_TIMEOUT
            }
        },
        Err(_) => DEFAULT_REPL_TIMEOUT,
    }
}

// ---------------------------------------------------------------------------
// Link status (INFO replication)
// ---------------------------------------------------------------------------

const LINK_NONE: u8 = 0;
const LINK_CONNECT: u8 = 1;
const LINK_CONNECTING: u8 = 2;
const LINK_SYNC: u8 = 3;
const LINK_CONNECTED: u8 = 4;
const LINK_DOWN: u8 = 5;

fn link_str(v: u8) -> &'static str {
    match v {
        LINK_CONNECT => "connect",
        LINK_CONNECTING => "connecting",
        LINK_SYNC => "sync",
        LINK_CONNECTED => "connected",
        LINK_DOWN => "down",
        _ => "none",
    }
}

// ---------------------------------------------------------------------------
// Public handle + control surface
// ---------------------------------------------------------------------------

struct Shared {
    /// Bumped on every start/stop; a running task whose generation no longer
    /// matches must exit. This is our cancellation primitive.
    generation: AtomicU64,
    link: AtomicU8,
    /// Replication offset: bytes of the master's command stream consumed.
    offset: AtomicU64,
    /// Desired master, or `None` when not following.
    target: Mutex<Option<(String, u16)>>,
    /// Log the "ignoring SELECT n>0" warning only once.
    select_warned: AtomicBool,
    /// Idle limit for every read/connect against the master.
    timeout: Duration,
}

/// Server-side implementation of the engine's [`ReplicaOfCtl`] hook.
pub struct RedisRepl {
    engine: Arc<Engine>,
    /// Port we advertise to the master as our `REPLCONF listening-port`.
    listening_port: u16,
    shared: Arc<Shared>,
}

impl RedisRepl {
    pub fn new(engine: Arc<Engine>, listening_port: u16) -> Arc<RedisRepl> {
        Arc::new(RedisRepl {
            engine,
            listening_port,
            shared: Arc::new(Shared {
                generation: AtomicU64::new(0),
                link: AtomicU8::new(LINK_NONE),
                offset: AtomicU64::new(0),
                target: Mutex::new(None),
                select_warned: AtomicBool::new(false),
                timeout: repl_timeout_from_env(),
            }),
        })
    }
}

impl ReplicaOfCtl for RedisRepl {
    fn replicaof(&self, host: String, port: u16) {
        // Bump generation first so any in-flight task stops, then install the
        // new target and spawn a fresh follower loop.
        let gen = self.shared.generation.fetch_add(1, Ordering::SeqCst) + 1;
        *self.shared.target.lock().unwrap() = Some((host.clone(), port));
        self.shared.offset.store(0, Ordering::SeqCst);
        self.shared.link.store(LINK_CONNECT, Ordering::SeqCst);
        self.shared.select_warned.store(false, Ordering::SeqCst);
        tracing::info!(%host, port, gen, "REPLICAOF: following upstream Redis master");
        let engine = self.engine.clone();
        let shared = self.shared.clone();
        let listening_port = self.listening_port;
        tokio::spawn(async move {
            follow_loop(engine, shared, host, port, listening_port, gen).await;
        });
    }

    fn stop(&self) {
        self.shared.generation.fetch_add(1, Ordering::SeqCst);
        *self.shared.target.lock().unwrap() = None;
        self.shared.link.store(LINK_NONE, Ordering::SeqCst);
        tracing::info!("REPLICAOF NO ONE: stopped following upstream master");
    }

    fn info(&self) -> ReplicaOfInfo {
        let target = self.shared.target.lock().unwrap().clone();
        match target {
            None => ReplicaOfInfo::default(),
            Some((host, port)) => {
                let link = link_str(self.shared.link.load(Ordering::SeqCst));
                let offset = self.shared.offset.load(Ordering::SeqCst);
                let lines = format!(
                    "master_host:{host}\r\nmaster_port:{port}\r\n\
                     master_link_status:{link}\r\nmaster_sync_in_progress:{}\r\n\
                     slave_read_only:0\r\nslave_repl_offset:{offset}\r\n\
                     master_repl_offset:{offset}\r\n",
                    u8::from(self.shared.link.load(Ordering::SeqCst) == LINK_SYNC),
                );
                ReplicaOfInfo {
                    active: true,
                    lines,
                }
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Follower loop: connect, sync, stream, reconnect with backoff.
// ---------------------------------------------------------------------------

fn cancelled(shared: &Shared, gen: u64) -> bool {
    shared.generation.load(Ordering::SeqCst) != gen
}

async fn follow_loop(
    engine: Arc<Engine>,
    shared: Arc<Shared>,
    host: String,
    port: u16,
    listening_port: u16,
    gen: u64,
) {
    let mut backoff = Duration::from_millis(200);
    let max_backoff = Duration::from_secs(5);
    loop {
        if cancelled(&shared, gen) {
            return;
        }
        shared.link.store(LINK_CONNECTING, Ordering::SeqCst);
        match sync_once(&engine, &shared, &host, port, listening_port, gen).await {
            Ok(()) => {
                if cancelled(&shared, gen) {
                    return;
                }
                tracing::warn!(%host, port, "upstream replication stream closed; reconnecting");
                backoff = Duration::from_millis(200);
            }
            Err(e) => {
                if cancelled(&shared, gen) {
                    return;
                }
                tracing::warn!(%host, port, error = %e, "upstream replication error; retrying");
            }
        }
        shared.link.store(LINK_DOWN, Ordering::SeqCst);
        // Cancellable backoff: wake early if generation changes.
        let deadline = tokio::time::Instant::now() + backoff;
        while tokio::time::Instant::now() < deadline {
            if cancelled(&shared, gen) {
                return;
            }
            tokio::time::sleep(Duration::from_millis(100).min(backoff)).await;
        }
        backoff = (backoff * 2).min(max_backoff);
    }
}

/// Aborts the wrapped task when dropped, so a copier never outlives the sync
/// attempt (reconnect, `REPLICAOF NO ONE`, error) that spawned it.
struct AbortOnDrop(tokio::task::JoinHandle<()>);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

async fn sync_once(
    engine: &Arc<Engine>,
    shared: &Arc<Shared>,
    host: &str,
    port: u16,
    listening_port: u16,
    gen: u64,
) -> anyhow::Result<()> {
    let mut conn = Conn::connect(host, port, shared.timeout).await?;

    // --- replica handshake ---
    conn.send(&encode(&[b"PING"])).await?;
    let _ = conn.read_line().await?; // +PONG (or -NOAUTH/-ERR, tolerated)

    let lp = listening_port.to_string();
    conn.send(&encode(&[b"REPLCONF", b"listening-port", lp.as_bytes()]))
        .await?;
    let _ = conn.read_line().await?;
    conn.send(&encode(&[b"REPLCONF", b"capa", b"eof", b"capa", b"psync2"]))
        .await?;
    let _ = conn.read_line().await?;

    conn.send(&encode(&[b"PSYNC", b"?", b"-1"])).await?;
    // The master emits `\n` keepalive newlines while it forks to produce the
    // snapshot, before the actual `+FULLRESYNC <replid> <offset>` line.
    let line = loop {
        let l = conn.read_line().await?;
        if !l.is_empty() {
            break l;
        }
    };
    let init_offset = parse_fullresync(&line)?;
    shared.offset.store(init_offset, Ordering::SeqCst);
    shared.link.store(LINK_SYNC, Ordering::SeqCst);
    tracing::info!(%host, port, init_offset, "FULLRESYNC accepted; discarding RDB preamble");

    // --- consume & discard the RDB snapshot ---
    conn.consume_rdb().await?;
    shared.link.store(LINK_CONNECTED, Ordering::SeqCst);
    tracing::info!(%host, port, "RDB consumed; live stream established");

    // --- kick off the parallel SCAN snapshot copy on a second connection ---
    let sync = Arc::new(CopySync::default());
    let _copier = {
        let engine = engine.clone();
        let shared = shared.clone();
        let sync = sync.clone();
        let host = host.to_string();
        AbortOnDrop(tokio::spawn(async move {
            match snapshot_copy(&engine, &shared, &sync, &host, port, gen).await {
                Ok(n) => tracing::info!(keys = n, "upstream snapshot copy complete"),
                Err(e) => tracing::warn!(error = %e, "upstream snapshot copy failed"),
            }
        }))
    };

    // --- apply the live command stream ---
    let (stream, leftover) = conn.into_parts();
    stream_loop(engine, shared, &sync, gen, stream, leftover).await
}

/// Drive the post-RDB command stream: apply writes, track offset, send ACKs.
async fn stream_loop(
    engine: &Arc<Engine>,
    shared: &Arc<Shared>,
    sync: &CopySync,
    gen: u64,
    stream: TcpStream,
    leftover: Vec<u8>,
) -> anyhow::Result<()> {
    let (mut rd, mut wr) = stream.into_split();
    let mut parser = RespParser::new();
    parser.feed(&leftover);
    let mut sess = apply_session();
    let mut ack = tokio::time::interval(Duration::from_secs(1));
    ack.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut buf = vec![0u8; 64 * 1024];
    // The master pings every 10 s by default, so silence means a dead link
    // (half-open TCP after a master crash or a network partition).
    let mut last_rx = tokio::time::Instant::now();

    loop {
        // Drain every complete command currently buffered.
        loop {
            if cancelled(shared, gen) {
                return Ok(());
            }
            let before = parser.buffered();
            match parser.next_command() {
                Ok(Some(args)) => {
                    // Byte offset advances by exactly what this command (and any
                    // transparently-skipped empty frames) consumed.
                    let consumed = (before - parser.buffered()) as u64;
                    let offset = shared.offset.fetch_add(consumed, Ordering::SeqCst) + consumed;
                    apply_stream_cmd(engine, shared, sync, &mut sess, args, offset, &mut wr)
                        .await?;
                }
                Ok(None) => break,
                Err(e) => anyhow::bail!("replication stream protocol error: {e}"),
            }
        }

        tokio::select! {
            r = rd.read(&mut buf) => {
                let n = r?;
                if n == 0 {
                    return Ok(()); // master closed the link
                }
                last_rx = tokio::time::Instant::now();
                parser.feed(&buf[..n]);
            }
            _ = ack.tick() => {
                if last_rx.elapsed() > shared.timeout {
                    anyhow::bail!(
                        "no data from master for {:?} (repl-timeout); dropping link",
                        shared.timeout
                    );
                }
                let off = shared.offset.load(Ordering::SeqCst).to_string();
                tokio::time::timeout(
                    shared.timeout,
                    wr.write_all(&encode(&[b"REPLCONF", b"ACK", off.as_bytes()])),
                )
                .await
                .map_err(|_| anyhow::anyhow!("timed out writing ACK to master"))??;
            }
        }
    }
}

/// Apply (or answer) one command from the master's replication stream.
async fn apply_stream_cmd(
    engine: &Arc<Engine>,
    shared: &Shared,
    sync: &CopySync,
    sess: &mut Session,
    args: Vec<Vec<u8>>,
    offset: u64,
    wr: &mut (impl AsyncWriteExt + Unpin),
) -> anyhow::Result<()> {
    if args.is_empty() {
        return Ok(());
    }
    let name = String::from_utf8_lossy(&args[0]).to_ascii_uppercase();
    match name.as_str() {
        // Keepalive from the master — offset already accounted, nothing to do.
        "PING" => {}
        // The master polls for our position; answer immediately or it drops us.
        "REPLCONF" => {
            if args
                .get(1)
                .is_some_and(|s| s.eq_ignore_ascii_case(b"GETACK"))
            {
                let off = offset.to_string();
                tokio::time::timeout(
                    shared.timeout,
                    wr.write_all(&encode(&[b"REPLCONF", b"ACK", off.as_bytes()])),
                )
                .await
                .map_err(|_| anyhow::anyhow!("timed out writing ACK to master"))??;
            }
        }
        // Single logical DB: accept SELECT 0, ignore anything else (log once).
        "SELECT" => {
            let db = args
                .get(1)
                .and_then(|b| std::str::from_utf8(b).ok())
                .and_then(|s| s.parse::<u64>().ok());
            if db != Some(0) && !shared.select_warned.swap(true, Ordering::Relaxed) {
                tracing::warn!(
                    ?db,
                    "upstream stream selected a non-zero DB; applying all keys to DB 0"
                );
            }
        }
        // Everything else is a real write. Drive it through normal dispatch so
        // it gets envelopes/HLC/cluster replication for free. This also
        // transparently handles MULTI/EXEC batches the master may send.
        _ => sync.apply_stream_write(engine, sess, args, offset).await,
    }
    Ok(())
}

/// A throwaway session used to apply replicated writes. Its push channel is
/// wired to a dropped receiver: applied commands are writes and never push to
/// this session, so nothing is ever sent.
fn apply_session() -> Session {
    let (tx, rx) = tokio::sync::mpsc::unbounded_channel::<PubMessage>();
    drop(rx);
    let mut sess = Session::new(0, tx);
    sess.authenticated = true;
    // Exempt from client guards (disk write-stop): refusing upstream applies
    // would silently diverge this follower from its master.
    sess.internal = true;
    sess
}

// ---------------------------------------------------------------------------
// Phase 2: SCAN-based snapshot copier (second ordinary client connection).
// ---------------------------------------------------------------------------

/// Coordination between the live stream applier and the snapshot copier. See
/// the module docs for the protocol.
#[derive(Default)]
pub(crate) struct CopySync {
    state: tokio::sync::Mutex<SyncState>,
}

#[derive(Default)]
struct SyncState {
    /// Keys the copier installed from a snapshot taken at master offset `Y`:
    /// stream commands on them with end offset `<= Y` are already reflected
    /// and must not be applied again.
    skip: HashMap<Vec<u8>, u64>,
    /// While the copier reads a key: end offset of the last stream command
    /// applied to each key since the read began.
    watch: Option<HashMap<Vec<u8>, u64>>,
    /// `skip` is purged of obsolete entries when it grows past this.
    purge_at: usize,
}

/// Keys a stream command writes, from the static command table. Commands
/// without a fixed key spec (EVAL, numkeys-style, ...) yield none.
fn stream_keys(args: &[Vec<u8>]) -> Vec<Vec<u8>> {
    let Some(name) = args.first().and_then(|n| std::str::from_utf8(n).ok()) else {
        return Vec::new();
    };
    let Some(doc) = marekvs_engine::cmd::command_docs::find(name) else {
        return Vec::new();
    };
    marekvs_engine::cmd::command_docs::extract_keys(doc, args)
        .into_iter()
        .map(<[u8]>::to_vec)
        .collect()
}

impl CopySync {
    /// Apply one write from the master's stream; `end` is the stream offset
    /// just after this command.
    async fn apply_stream_write(
        &self,
        engine: &Arc<Engine>,
        sess: &mut Session,
        args: Vec<Vec<u8>>,
        end: u64,
    ) {
        let mut st = self.state.lock().await;
        // Table lookups only while the copier has something outstanding.
        if !st.skip.is_empty() || st.watch.is_some() {
            let keys = stream_keys(&args);
            if !keys.is_empty()
                && keys
                    .iter()
                    .all(|k| st.skip.get(k).is_some_and(|&y| y >= end))
            {
                return; // already part of the installed snapshot
            }
            if let Some(w) = st.watch.as_mut() {
                for k in keys {
                    w.insert(k, end);
                }
            }
        }
        // Held across the apply: the copier must not install a snapshot
        // between "decided to apply" and "applied".
        apply(engine, sess, args).await;
        if st.skip.len() >= st.purge_at.max(64) {
            // Entries at or below `end` can never match a later command.
            st.skip.retain(|_, y| *y > end);
            st.purge_at = st.skip.len() * 2;
        }
    }

    /// Start observing stream writes (before the copier reads a key).
    async fn begin_watch(&self) {
        self.state.lock().await.watch = Some(HashMap::new());
    }

    async fn end_watch(&self) {
        self.state.lock().await.watch = None;
    }

    /// Install `snap` for `key` unless the stream applied a newer command to
    /// it since [`begin_watch`](Self::begin_watch). Returns `false` when the
    /// snapshot is stale and the key must be re-read.
    async fn install(
        &self,
        engine: &Arc<Engine>,
        sess: &mut Session,
        key: &[u8],
        snap: &KeySnap,
    ) -> bool {
        let mut st = self.state.lock().await;
        let newer = st
            .watch
            .as_ref()
            .and_then(|w| w.get(key))
            .is_some_and(|&e| e > snap.offset);
        if newer {
            if let Some(w) = st.watch.as_mut() {
                w.clear();
            }
            return false;
        }
        replace_key(engine, sess, key, snap).await;
        st.skip.insert(key.to_vec(), snap.offset);
        true
    }
}

async fn snapshot_copy(
    engine: &Arc<Engine>,
    shared: &Shared,
    sync: &CopySync,
    host: &str,
    port: u16,
    gen: u64,
) -> anyhow::Result<u64> {
    let mut conn = Conn::connect(host, port, shared.timeout).await?;
    let mut sess = apply_session();
    let mut cursor = b"0".to_vec();
    let mut total = 0u64;
    loop {
        if cancelled(shared, gen) {
            return Ok(total);
        }
        conn.send(&encode(&[b"SCAN", &cursor, b"COUNT", b"500"]))
            .await?;
        let (next, keys) = parse_scan(conn.read_value().await?)?;
        for key in keys {
            if cancelled(shared, gen) {
                return Ok(total);
            }
            if copy_key(engine, sync, &mut conn, &mut sess, &key).await? {
                total += 1;
            }
        }
        if next == b"0" {
            return Ok(total);
        }
        cursor = next;
    }
}

/// One key's value at a known master offset.
#[derive(Debug, Clone, PartialEq, Eq)]
struct KeySnap {
    /// Master replication offset at which `value` was read.
    offset: u64,
    value: KeyVal,
    /// Remaining TTL in ms (`<= 0` = none).
    pttl: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum KeyVal {
    Absent,
    Str(Vec<u8>),
    Hash(Vec<Vec<u8>>),
    Set(Vec<Vec<u8>>),
    /// `member, score, member, score ...`
    ZSet(Vec<Vec<u8>>),
    List(Vec<Vec<u8>>),
    Stream(Val),
    Unsupported,
}

/// `master_repl_offset:<n>` out of an `INFO replication` reply.
fn parse_master_offset(info: &[u8]) -> Option<u64> {
    std::str::from_utf8(info)
        .ok()?
        .lines()
        .find_map(|l| l.trim().strip_prefix("master_repl_offset:"))
        .and_then(|v| v.trim().parse().ok())
}

/// Read `key` and the master's replication offset in one `MULTI`/`EXEC`, so
/// the two are mutually consistent.
async fn read_key_snapshot(conn: &mut Conn, key: &[u8]) -> anyhow::Result<KeySnap> {
    for _ in 0..3 {
        conn.send(&encode(&[b"TYPE", key])).await?;
        let ty = conn.read_value().await?.into_string().unwrap_or_default();
        let read: Option<Vec<&[u8]>> = match ty.as_str() {
            "string" => Some(vec![b"GET", key]),
            "hash" => Some(vec![b"HGETALL", key]),
            "set" => Some(vec![b"SMEMBERS", key]),
            "zset" => Some(vec![b"ZRANGE", key, b"0", b"-1", b"WITHSCORES"]),
            "list" => Some(vec![b"LRANGE", key, b"0", b"-1"]),
            "stream" => Some(vec![b"XRANGE", key, b"-", b"+"]),
            _ => None,
        };
        let mut req = encode(&[b"MULTI"]);
        req.extend(encode(&[b"TYPE", key]));
        req.extend(encode(&[b"PTTL", key]));
        if let Some(r) = &read {
            req.extend(encode(r));
        }
        req.extend(encode(&[b"INFO", b"replication"]));
        req.extend(encode(&[b"EXEC"]));
        conn.send(&req).await?;
        let queued = 3 + usize::from(read.is_some());
        for _ in 0..=queued {
            // +OK for MULTI, +QUEUED for each command.
            if let Val::Error(e) = conn.read_value().await? {
                anyhow::bail!(
                    "upstream refused snapshot read: {}",
                    String::from_utf8_lossy(&e)
                );
            }
        }
        let Val::Array(Some(mut results)) = conn.read_value().await? else {
            anyhow::bail!("upstream aborted the snapshot transaction");
        };
        if results.len() != queued {
            anyhow::bail!("unexpected EXEC reply length {}", results.len());
        }
        let info = results.pop().and_then(Val::into_bulk).unwrap_or_default();
        let Some(offset) = parse_master_offset(&info) else {
            anyhow::bail!("upstream INFO replication has no master_repl_offset");
        };
        let data = if read.is_some() { results.pop() } else { None };
        let pttl = results.pop().and_then(|v| v.as_int()).unwrap_or(-1);
        let ty2 = results.pop().and_then(Val::into_string).unwrap_or_default();
        if ty2 != ty {
            continue; // the key changed type between TYPE and MULTI; re-read
        }
        let data = data.unwrap_or(Val::Bulk(None));
        if let Val::Error(e) = &data {
            anyhow::bail!(
                "upstream read of key failed: {}",
                String::from_utf8_lossy(e)
            );
        }
        let value = match ty.as_str() {
            "string" => data.into_bulk().map_or(KeyVal::Absent, KeyVal::Str),
            "hash" => nonempty(data.into_flat(), KeyVal::Hash),
            "set" => nonempty(data.into_flat(), KeyVal::Set),
            "zset" => {
                let flat = data.into_flat();
                if flat.len() < 2 {
                    KeyVal::Absent
                } else {
                    KeyVal::ZSet(flat)
                }
            }
            "list" => nonempty(data.into_flat(), KeyVal::List),
            "stream" => KeyVal::Stream(data),
            "none" => KeyVal::Absent,
            _ => KeyVal::Unsupported,
        };
        return Ok(KeySnap {
            offset,
            value,
            pttl,
        });
    }
    anyhow::bail!("key kept changing type while being read")
}

fn nonempty(v: Vec<Vec<u8>>, f: fn(Vec<Vec<u8>>) -> KeyVal) -> KeyVal {
    if v.is_empty() {
        KeyVal::Absent
    } else {
        f(v)
    }
}

/// Copy a single key from the master into the local store, retrying while the
/// live stream keeps overtaking the snapshot. Returns whether a value was
/// installed (missing, unsupported or stream-owned keys are not counted).
async fn copy_key(
    engine: &Arc<Engine>,
    sync: &CopySync,
    conn: &mut Conn,
    sess: &mut Session,
    key: &[u8],
) -> anyhow::Result<bool> {
    for _ in 0..MAX_KEY_ATTEMPTS {
        sync.begin_watch().await;
        let snap = match read_key_snapshot(conn, key).await {
            Ok(s) => s,
            Err(e) => {
                sync.end_watch().await;
                return Err(e);
            }
        };
        let installed = sync.install(engine, sess, key, &snap).await;
        sync.end_watch().await;
        if installed {
            return Ok(!matches!(snap.value, KeyVal::Absent | KeyVal::Unsupported));
        }
    }
    // A key the stream rewrites faster than we can read it: the stream's
    // writes keep it current.
    tracing::debug!(
        key = %String::from_utf8_lossy(key),
        "snapshot copy left a hot key to the live stream"
    );
    Ok(false)
}

/// Whether `key` exists in the local store.
async fn local_exists(engine: &Arc<Engine>, sess: &mut Session, key: &[u8]) -> bool {
    let mut out = ReplyBuf::new(false);
    engine
        .dispatch(sess, vec![b"EXISTS".to_vec(), key.to_vec()], &mut out)
        .await;
    out.as_slice() != b":0\r\n"
}

/// Make the local `key` equal `snap` (replacing whatever the stream built on
/// top of a missing base). Only deletes when something is there to delete.
async fn replace_key(engine: &Arc<Engine>, sess: &mut Session, key: &[u8], snap: &KeySnap) {
    let is_str = matches!(snap.value, KeyVal::Str(_));
    if matches!(snap.value, KeyVal::Unsupported) {
        return;
    }
    if !is_str && local_exists(engine, sess, key).await {
        apply(engine, sess, vec![b"DEL".to_vec(), key.to_vec()]).await;
    }
    let k = key.to_vec();
    let applied = match &snap.value {
        KeyVal::Absent | KeyVal::Unsupported => false,
        KeyVal::Str(v) => {
            apply(engine, sess, vec![b"SET".to_vec(), k, v.clone()]).await;
            true
        }
        KeyVal::Hash(flat) => {
            let mut a = vec![b"HSET".to_vec(), k];
            a.extend(flat.iter().cloned());
            apply(engine, sess, a).await;
            true
        }
        KeyVal::Set(members) => {
            let mut a = vec![b"SADD".to_vec(), k];
            a.extend(members.iter().cloned());
            apply(engine, sess, a).await;
            true
        }
        KeyVal::ZSet(flat) => {
            // Reply is member,score,member,score …; ZADD wants score member.
            let mut a = vec![b"ZADD".to_vec(), k];
            for pair in flat.as_chunks::<2>().0 {
                a.push(pair[1].clone());
                a.push(pair[0].clone());
            }
            apply(engine, sess, a).await;
            true
        }
        KeyVal::List(items) => {
            let mut a = vec![b"RPUSH".to_vec(), k];
            a.extend(items.iter().cloned());
            apply(engine, sess, a).await;
            true
        }
        KeyVal::Stream(entries) => copy_stream(engine, sess, key, entries.clone()).await,
    };
    if applied && snap.pttl > 0 {
        apply(
            engine,
            sess,
            vec![
                b"PEXPIRE".to_vec(),
                key.to_vec(),
                snap.pttl.to_string().into_bytes(),
            ],
        )
        .await;
    }
}

/// Replay an XRANGE reply as XADDs preserving ids. Returns whether anything was
/// applied.
async fn copy_stream(engine: &Arc<Engine>, sess: &mut Session, key: &[u8], entries: Val) -> bool {
    let Val::Array(Some(items)) = entries else {
        return false;
    };
    let mut any = false;
    for item in items {
        // Each entry: [id, [field, value, …]].
        let Val::Array(Some(pair)) = item else {
            continue;
        };
        if pair.len() != 2 {
            continue;
        }
        let Some(id) = pair[0].clone().into_bulk() else {
            continue;
        };
        let fields = pair[1].clone().into_flat();
        if fields.is_empty() {
            continue;
        }
        let mut a = vec![b"XADD".to_vec(), key.to_vec(), id];
        a.extend(fields);
        apply(engine, sess, a).await;
        any = true;
    }
    any
}

/// Apply a locally-built command through the engine, discarding the reply.
async fn apply(engine: &Arc<Engine>, sess: &mut Session, args: Vec<Vec<u8>>) {
    let mut out = ReplyBuf::new(false);
    engine.dispatch(sess, args, &mut out).await;
}

fn parse_scan(v: Val) -> anyhow::Result<(Vec<u8>, Vec<Vec<u8>>)> {
    let Val::Array(Some(mut top)) = v else {
        anyhow::bail!("SCAN: expected array reply");
    };
    if top.len() != 2 {
        anyhow::bail!("SCAN: expected [cursor, keys]");
    }
    let keys = top.pop().unwrap().into_flat();
    let cursor = top
        .pop()
        .unwrap()
        .into_bulk()
        .ok_or_else(|| anyhow::anyhow!("SCAN: missing cursor"))?;
    Ok((cursor, keys))
}

// ---------------------------------------------------------------------------
// RESP request encoding + FULLRESYNC parsing
// ---------------------------------------------------------------------------

/// Encode a command as a RESP multi-bulk array.
fn encode(args: &[&[u8]]) -> Vec<u8> {
    let mut b = Vec::with_capacity(16);
    b.extend_from_slice(format!("*{}\r\n", args.len()).as_bytes());
    for a in args {
        b.extend_from_slice(format!("${}\r\n", a.len()).as_bytes());
        b.extend_from_slice(a);
        b.extend_from_slice(b"\r\n");
    }
    b
}

/// Parse `+FULLRESYNC <replid> <offset>` → the starting offset.
fn parse_fullresync(line: &[u8]) -> anyhow::Result<u64> {
    let s = std::str::from_utf8(line)?.trim();
    let s = s.strip_prefix('+').unwrap_or(s);
    let mut it = s.split_ascii_whitespace();
    match it.next() {
        Some("FULLRESYNC") => {}
        other => anyhow::bail!("expected FULLRESYNC, got {other:?} (line: {s:?})"),
    }
    let _replid = it.next();
    let off = it
        .next()
        .and_then(|o| o.parse::<u64>().ok())
        .ok_or_else(|| anyhow::anyhow!("FULLRESYNC missing offset: {s:?}"))?;
    Ok(off)
}

// ---------------------------------------------------------------------------
// RDB preamble consumer (unit-tested)
// ---------------------------------------------------------------------------

/// Result of feeding a chunk to [`RdbSink`].
#[derive(Debug, PartialEq, Eq)]
pub enum FeedOutcome {
    /// The whole chunk belonged to the RDB; feed more.
    NeedMore,
    /// The RDB ended within this chunk; `consumed` bytes belonged to it and the
    /// caller's leftover (the start of the command stream) begins at `consumed`.
    Done { consumed: usize },
}

#[derive(Debug)]
enum RdbState {
    /// Reading the `$…\r\n` header (skipping pre-header keepalive newlines).
    Header,
    /// Disk RDB: `remaining` raw bytes follow, with no trailing CRLF.
    Bulk { remaining: usize },
    /// Diskless RDB: read until the 40-byte `mark` appears; `carry` holds the
    /// tail bytes retained across chunk boundaries for split-mark detection.
    Eof { mark: Vec<u8>, carry: Vec<u8> },
    /// RDB fully consumed.
    Done,
}

/// Incremental consumer that finds and discards the RDB snapshot the master
/// sends after `+FULLRESYNC`, handling both the `$<len>\r\n<bytes>` disk form
/// and the diskless `$EOF:<40-byte-mark>\r\n…<mark>` form, across arbitrary
/// chunk boundaries.
#[derive(Debug)]
pub struct RdbSink {
    state: RdbState,
    hdr: Vec<u8>,
}

impl RdbSink {
    pub fn new() -> Self {
        RdbSink {
            state: RdbState::Header,
            hdr: Vec::new(),
        }
    }

    /// Feed the next chunk of bytes received from the master.
    pub fn feed(&mut self, data: &[u8]) -> Result<FeedOutcome, String> {
        let mut i = 0;
        loop {
            match std::mem::replace(&mut self.state, RdbState::Done) {
                RdbState::Header => {
                    while i < data.len() {
                        let b = data[i];
                        i += 1;
                        // Skip CR/LF keepalives the master emits while forking,
                        // before the actual `$` header begins.
                        if self.hdr.is_empty() && (b == b'\n' || b == b'\r') {
                            continue;
                        }
                        self.hdr.push(b);
                        if self.hdr.len() > MAX_LINE {
                            return Err("RDB header line too long".into());
                        }
                        if self.hdr.ends_with(b"\r\n") {
                            let line = self.hdr[..self.hdr.len() - 2].to_vec();
                            self.hdr.clear();
                            if line.first() != Some(&b'$') {
                                return Err(format!("bad RDB bulk header: {line:?}"));
                            }
                            let body = &line[1..];
                            if let Some(mark) = body.strip_prefix(b"EOF:") {
                                if mark.is_empty() {
                                    return Err("empty diskless EOF mark".into());
                                }
                                self.state = RdbState::Eof {
                                    mark: mark.to_vec(),
                                    carry: Vec::new(),
                                };
                            } else {
                                self.state = RdbState::Bulk {
                                    remaining: parse_len(body)?,
                                };
                            }
                            break;
                        }
                    }
                    if matches!(self.state, RdbState::Done) {
                        // Header not complete and chunk exhausted.
                        self.state = RdbState::Header;
                        return Ok(FeedOutcome::NeedMore);
                    }
                    // New state established; loop to process the rest of `data`.
                }
                RdbState::Bulk { mut remaining } => {
                    let take = remaining.min(data.len() - i);
                    remaining -= take;
                    i += take;
                    if remaining == 0 {
                        self.state = RdbState::Done;
                        return Ok(FeedOutcome::Done { consumed: i });
                    }
                    self.state = RdbState::Bulk { remaining };
                    return Ok(FeedOutcome::NeedMore);
                }
                RdbState::Eof { mark, mut carry } => {
                    let carry_len = carry.len();
                    carry.extend_from_slice(&data[i..]);
                    if let Some(pos) = find_sub(&carry, &mark) {
                        let consumed_in_data = (pos + mark.len()) - carry_len;
                        i += consumed_in_data;
                        self.state = RdbState::Done;
                        return Ok(FeedOutcome::Done { consumed: i });
                    }
                    // Retain the last mark.len()-1 bytes so a mark split across
                    // this and the next chunk is still detected.
                    let keep = mark.len().saturating_sub(1);
                    let start = carry.len().saturating_sub(keep);
                    let new_carry = carry[start..].to_vec();
                    self.state = RdbState::Eof {
                        mark,
                        carry: new_carry,
                    };
                    return Ok(FeedOutcome::NeedMore);
                }
                RdbState::Done => {
                    self.state = RdbState::Done;
                    return Ok(FeedOutcome::Done { consumed: i });
                }
            }
        }
    }
}

impl Default for RdbSink {
    fn default() -> Self {
        Self::new()
    }
}

fn parse_len(body: &[u8]) -> Result<usize, String> {
    let s = std::str::from_utf8(body).map_err(|_| "non-utf8 RDB length".to_string())?;
    s.trim()
        .parse::<usize>()
        .map_err(|_| format!("bad RDB length: {s:?}"))
}

/// Naive substring search (`needle` is a 40-byte random mark — collisions are
/// negligible, and payloads are discarded so speed is not critical).
fn find_sub(hay: &[u8], needle: &[u8]) -> Option<usize> {
    if needle.is_empty() || hay.len() < needle.len() {
        return None;
    }
    (0..=hay.len() - needle.len()).find(|&i| &hay[i..i + needle.len()] == needle)
}

// ---------------------------------------------------------------------------
// Minimal buffered RESP client connection (handshake + copier + streaming)
// ---------------------------------------------------------------------------

/// A parsed RESP reply value.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Val {
    Simple(Vec<u8>),
    Error(Vec<u8>),
    Int(i64),
    Bulk(Option<Vec<u8>>),
    Array(Option<Vec<Val>>),
}

impl Val {
    fn into_bulk(self) -> Option<Vec<u8>> {
        match self {
            Val::Bulk(b) => b,
            Val::Simple(s) => Some(s),
            _ => None,
        }
    }
    fn into_string(self) -> Option<String> {
        self.into_bulk()
            .map(|b| String::from_utf8_lossy(&b).into_owned())
    }
    fn as_int(&self) -> Option<i64> {
        match self {
            Val::Int(i) => Some(*i),
            Val::Bulk(Some(b)) | Val::Simple(b) => std::str::from_utf8(b).ok()?.parse().ok(),
            _ => None,
        }
    }
    /// Flatten an array of bulk strings (map/set/list replies) into raw bytes.
    fn into_flat(self) -> Vec<Vec<u8>> {
        match self {
            Val::Array(Some(items)) => items.into_iter().filter_map(|v| v.into_bulk()).collect(),
            _ => Vec::new(),
        }
    }
}

struct Conn {
    stream: TcpStream,
    buf: Vec<u8>,
    pos: usize,
    /// Idle limit applied to each connect, read and write.
    timeout: Duration,
    /// Resumable reply parser (state of the reply in flight).
    reader: ValueReader,
}

/// Run `fut` under `limit`, mapping expiry to an error naming `what`.
async fn within<T>(
    limit: Duration,
    what: &str,
    fut: impl std::future::Future<Output = std::io::Result<T>>,
) -> anyhow::Result<T> {
    match tokio::time::timeout(limit, fut).await {
        Ok(r) => Ok(r?),
        Err(_) => anyhow::bail!("timed out after {limit:?} {what} (repl-timeout)"),
    }
}

impl Conn {
    async fn connect(host: &str, port: u16, timeout: Duration) -> anyhow::Result<Conn> {
        let stream = within(
            timeout,
            "connecting to master",
            TcpStream::connect((host, port)),
        )
        .await?;
        stream.set_nodelay(true).ok();
        Ok(Conn {
            stream,
            buf: Vec::with_capacity(64 * 1024),
            pos: 0,
            timeout,
            reader: ValueReader::default(),
        })
    }

    async fn send(&mut self, bytes: &[u8]) -> anyhow::Result<()> {
        within(
            self.timeout,
            "writing to master",
            self.stream.write_all(bytes),
        )
        .await
    }

    /// Read more bytes from the socket, compacting already-consumed bytes first.
    async fn fill(&mut self) -> anyhow::Result<usize> {
        if self.pos > 0 {
            self.buf.drain(0..self.pos);
            self.pos = 0;
        }
        // Straight into the buffer's spare capacity: no stack or temporary
        // buffer (the 64 KiB array this replaced bloated every future that
        // awaited a read).
        self.buf.reserve(64 * 1024);
        within(
            self.timeout,
            "waiting for master",
            self.stream.read_buf(&mut self.buf),
        )
        .await
    }

    /// Read one CRLF-terminated line (returned without the CRLF).
    async fn read_line(&mut self) -> anyhow::Result<Vec<u8>> {
        let mut scanned = 0;
        loop {
            let avail = &self.buf[self.pos..];
            if let Some(rel) = avail[scanned..].iter().position(|&b| b == b'\n') {
                let nl = scanned + rel;
                let mut end = nl;
                if end > 0 && avail[end - 1] == b'\r' {
                    end -= 1;
                }
                let line = avail[..end].to_vec();
                self.pos += nl + 1;
                return Ok(line);
            }
            anyhow::ensure!(
                avail.len() <= MAX_LINE,
                "line from master exceeds {MAX_LINE} bytes"
            );
            scanned = avail.len();
            if self.fill().await? == 0 {
                anyhow::bail!("connection closed while reading line");
            }
            // `fill` compacted the buffer: `pos` is 0 and `scanned` still
            // indexes the same bytes.
        }
    }

    /// Consume and discard the RDB snapshot that follows `+FULLRESYNC`.
    async fn consume_rdb(&mut self) -> anyhow::Result<()> {
        let mut sink = RdbSink::new();
        loop {
            let avail = &self.buf[self.pos..];
            if !avail.is_empty() {
                match sink.feed(avail).map_err(|e| anyhow::anyhow!(e))? {
                    FeedOutcome::Done { consumed } => {
                        self.pos += consumed;
                        return Ok(());
                    }
                    FeedOutcome::NeedMore => {
                        self.pos = self.buf.len();
                    }
                }
            }
            if self.fill().await? == 0 {
                anyhow::bail!("connection closed during RDB transfer");
            }
        }
    }

    /// Read one complete RESP reply value. Parsing resumes where the previous
    /// read stopped, so a large reply costs linear work however it is split.
    async fn read_value(&mut self) -> anyhow::Result<Val> {
        loop {
            if let Some(val) = self.reader.advance(&self.buf, &mut self.pos)? {
                return Ok(val);
            }
            if self.fill().await? == 0 {
                anyhow::bail!("connection closed while reading reply");
            }
        }
    }

    fn into_parts(self) -> (TcpStream, Vec<u8>) {
        let leftover = self.buf[self.pos..].to_vec();
        (self.stream, leftover)
    }
}

/// An aggregate reply being assembled.
#[derive(Debug)]
struct Frame {
    remaining: usize,
    items: Vec<Val>,
}

/// Resumable RESP reply parser.
///
/// [`advance`](Self::advance) consumes whole protocol elements from the front
/// of a buffer and remembers the aggregates it is in the middle of, so a
/// reply split across many reads is parsed once, not once per read. Nesting is
/// capped at [`MAX_DEPTH`], lines at [`MAX_LINE`], bulks at [`MAX_BULK_REPLY`],
/// and nothing is allocated from a master-supplied count up front.
#[derive(Debug, Default)]
struct ValueReader {
    stack: Vec<Frame>,
    /// Payload length of a bulk whose `$len` header was already consumed.
    bulk: Option<usize>,
}

impl ValueReader {
    /// Consume from `data[*pos..]`. `Ok(Some(v))` when a top-level value
    /// completed; `Ok(None)` when more bytes are needed (`*pos` then marks
    /// the resume point).
    fn advance(&mut self, data: &[u8], pos: &mut usize) -> anyhow::Result<Option<Val>> {
        loop {
            let val = if let Some(len) = self.bulk {
                if data.len() < *pos + len + 2 {
                    return Ok(None);
                }
                let payload = data[*pos..*pos + len].to_vec();
                *pos += len + 2;
                self.bulk = None;
                Val::Bulk(Some(payload))
            } else {
                let Some(nl) = data[*pos..].iter().position(|&b| b == b'\n') else {
                    anyhow::ensure!(
                        data.len() - *pos <= MAX_LINE,
                        "reply line from master exceeds {MAX_LINE} bytes"
                    );
                    return Ok(None);
                };
                anyhow::ensure!(
                    nl <= MAX_LINE,
                    "reply line from master exceeds {MAX_LINE} bytes"
                );
                let mut end = nl;
                if end > 0 && data[*pos + end - 1] == b'\r' {
                    end -= 1;
                }
                let line = &data[*pos..*pos + end];
                let header_len = nl + 1;
                let Some((&kind, body)) = line.split_first() else {
                    anyhow::bail!("empty RESP frame");
                };
                match kind {
                    b'+' => {
                        *pos += header_len;
                        Val::Simple(body.to_vec())
                    }
                    b'-' => {
                        *pos += header_len;
                        Val::Error(body.to_vec())
                    }
                    b':' => {
                        let n = std::str::from_utf8(body)?.trim().parse::<i64>()?;
                        *pos += header_len;
                        Val::Int(n)
                    }
                    b'$' => {
                        let len = std::str::from_utf8(body)?.trim().parse::<i64>()?;
                        *pos += header_len;
                        if len < 0 {
                            Val::Bulk(None)
                        } else {
                            let len = usize::try_from(len)?;
                            anyhow::ensure!(len <= MAX_BULK_REPLY, "bulk reply of {len} bytes");
                            self.bulk = Some(len);
                            continue;
                        }
                    }
                    b'*' | b'~' | b'>' | b'%' => {
                        let n = std::str::from_utf8(body)?.trim().parse::<i64>()?;
                        *pos += header_len;
                        if n < 0 {
                            Val::Array(None)
                        } else {
                            let n = usize::try_from(n)?;
                            // RESP3 map: %N carries 2N elements.
                            let count = if kind == b'%' {
                                n.checked_mul(2)
                                    .ok_or_else(|| anyhow::anyhow!("map length overflow"))?
                            } else {
                                n
                            };
                            if count == 0 {
                                Val::Array(Some(Vec::new()))
                            } else {
                                anyhow::ensure!(
                                    self.stack.len() < MAX_DEPTH,
                                    "reply nesting deeper than {MAX_DEPTH}"
                                );
                                self.stack.push(Frame {
                                    remaining: count,
                                    // Capacity from the master's count is
                                    // capped; the Vec grows with real data.
                                    items: Vec::with_capacity(count.min(1024)),
                                });
                                continue;
                            }
                        }
                    }
                    other => anyhow::bail!("unexpected RESP type byte: {:?}", other as char),
                }
            };
            // A value completed: hand it to the enclosing aggregate(s).
            let mut done = val;
            loop {
                let Some(top) = self.stack.last_mut() else {
                    return Ok(Some(done));
                };
                top.items.push(done);
                top.remaining -= 1;
                if top.remaining > 0 {
                    break;
                }
                let frame = self.stack.pop().expect("frame was just borrowed");
                done = Val::Array(Some(frame.items));
            }
        }
    }
}

/// Parse one RESP reply from the front of `data`.
///
/// `Ok(Some((val, consumed)))` on a complete value, `Ok(None)` if more bytes
/// are needed, `Err` on a malformed frame.
#[cfg(test)]
fn parse_value(data: &[u8]) -> anyhow::Result<Option<(Val, usize)>> {
    let mut reader = ValueReader::default();
    let mut pos = 0;
    Ok(reader.advance(data, &mut pos)?.map(|v| (v, pos)))
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    // ---- RDB preamble framing ----

    fn drive(chunks: &[&[u8]]) -> (usize, Vec<u8>) {
        // Feed chunk by chunk; return (total RDB bytes consumed, leftover bytes).
        let mut sink = RdbSink::new();
        let mut consumed_total = 0;
        let mut leftover = Vec::new();
        for chunk in chunks {
            match sink.feed(chunk).unwrap() {
                FeedOutcome::NeedMore => consumed_total += chunk.len(),
                FeedOutcome::Done { consumed } => {
                    consumed_total += consumed;
                    leftover.extend_from_slice(&chunk[consumed..]);
                    // Anything after Done in later chunks is pure leftover.
                }
            }
        }
        (consumed_total, leftover)
    }

    #[test]
    fn rdb_disk_form_single_chunk() {
        // $5\r\nHELLO  (no trailing CRLF) then the command stream begins.
        let mut input = b"$5\r\nHELLO".to_vec();
        input.extend_from_slice(b"*1\r\n$4\r\nPING\r\n");
        let (consumed, leftover) = drive(&[&input]);
        assert_eq!(consumed, 9); // "$5\r\n" (4) + "HELLO" (5)
        assert_eq!(leftover, b"*1\r\n$4\r\nPING\r\n");
    }

    #[test]
    fn rdb_disk_form_chunked() {
        // Header and payload split across many small chunks.
        let chunks: &[&[u8]] = &[b"$", b"10\r", b"\n0123", b"456789", b"LEFT"];
        let (_consumed, leftover) = drive(chunks);
        assert_eq!(leftover, b"LEFT");
    }

    #[test]
    fn rdb_disk_form_leading_newlines() {
        // Master emits keepalive newlines before the header while forking.
        let input = b"\n\n$3\r\nabcTAIL";
        let (_c, leftover) = drive(&[input]);
        assert_eq!(leftover, b"TAIL");
    }

    #[test]
    fn rdb_diskless_eof_form() {
        let mark = b"1234567890abcdef1234567890abcdef12345678"; // 40 bytes
        let mut input = Vec::new();
        input.extend_from_slice(b"$EOF:");
        input.extend_from_slice(mark);
        input.extend_from_slice(b"\r\n");
        input.extend_from_slice(b"<rdb-payload-bytes>");
        input.extend_from_slice(mark);
        input.extend_from_slice(b"*1\r\n$4\r\nPING\r\n");
        let (_c, leftover) = drive(&[&input]);
        assert_eq!(leftover, b"*1\r\n$4\r\nPING\r\n");
    }

    #[test]
    fn rdb_diskless_mark_split_across_chunks() {
        let mark = b"AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"; // 40 'A'
        let mut header = Vec::new();
        header.extend_from_slice(b"$EOF:");
        header.extend_from_slice(mark);
        header.extend_from_slice(b"\r\n");
        // payload then the mark, but split the mark down the middle.
        let payload = b"some-payload";
        let mut c1 = header.clone();
        c1.extend_from_slice(payload);
        c1.extend_from_slice(&mark[..20]);
        let mut c2 = Vec::new();
        c2.extend_from_slice(&mark[20..]);
        c2.extend_from_slice(b"AFTER");
        let (_c, leftover) = drive(&[&c1, &c2]);
        assert_eq!(leftover, b"AFTER");
    }

    // ---- ACK offset accounting ----
    //
    // The stream applier advances the replication offset by the exact byte
    // length each RespParser command consumed (measured via `buffered()`
    // deltas). This validates that accounting against known frame sizes.

    #[test]
    fn ack_offset_accounting_matches_bytes() {
        let ping = b"*1\r\n$4\r\nPING\r\n".to_vec();
        let set = b"*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$1\r\nv\r\n".to_vec();
        let getack = b"*3\r\n$8\r\nREPLCONF\r\n$6\r\nGETACK\r\n$1\r\n*\r\n".to_vec();
        let mut stream = Vec::new();
        stream.extend_from_slice(&ping);
        stream.extend_from_slice(&set);
        stream.extend_from_slice(&getack);

        let mut parser = RespParser::new();
        parser.feed(&stream);
        let mut offset = 0u64;
        let mut sizes = Vec::new();
        loop {
            let before = parser.buffered();
            match parser.next_command().unwrap() {
                Some(_args) => {
                    let consumed = before - parser.buffered();
                    sizes.push(consumed);
                    offset += consumed as u64;
                }
                None => break,
            }
        }
        assert_eq!(sizes, vec![ping.len(), set.len(), getack.len()]);
        assert_eq!(offset as usize, stream.len());
    }

    // ---- RESP reply parsing ----

    #[test]
    fn parse_scan_reply() {
        // *2\r\n $1 "0" \r\n *2\r\n $1 a \r\n $1 b \r\n
        let data = b"*2\r\n$1\r\n0\r\n*2\r\n$1\r\na\r\n$1\r\nb\r\n";
        let (v, used) = parse_value(data).unwrap().unwrap();
        assert_eq!(used, data.len());
        let (cursor, keys) = parse_scan(v).unwrap();
        assert_eq!(cursor, b"0");
        assert_eq!(keys, vec![b"a".to_vec(), b"b".to_vec()]);
    }

    #[test]
    fn parse_value_incomplete_is_none() {
        assert_eq!(parse_value(b"$5\r\nHEL").unwrap(), None);
        assert_eq!(parse_value(b"*2\r\n$1\r\na\r\n").unwrap(), None);
    }

    #[test]
    fn parse_value_null_and_int() {
        assert_eq!(parse_value(b"$-1\r\n").unwrap().unwrap().0, Val::Bulk(None));
        assert_eq!(parse_value(b":42\r\n").unwrap().unwrap().0, Val::Int(42));
    }

    #[test]
    fn fullresync_offset() {
        let off =
            parse_fullresync(b"+FULLRESYNC 8371b4fb1155b71f4a04d3e1bc3e18c4a990aeeb 1234").unwrap();
        assert_eq!(off, 1234);
    }

    // ---- reply reader: limits and incremental parsing ----

    fn read_chunked(data: &[u8], size: usize) -> anyhow::Result<Option<(Val, usize)>> {
        let mut r = ValueReader::default();
        let mut buf = Vec::new();
        let mut pos = 0;
        for chunk in data.chunks(size) {
            buf.extend_from_slice(chunk);
            if let Some(v) = r.advance(&buf, &mut pos)? {
                return Ok(Some((v, pos)));
            }
        }
        Ok(None)
    }

    #[test]
    fn reader_gives_same_result_for_every_chunk_size() {
        let data: &[u8] = b"*3\r\n$3\r\nfoo\r\n*2\r\n:7\r\n+OK\r\n%1\r\n$1\r\nk\r\n$-1\r\n";
        let whole = parse_value(data).unwrap().unwrap();
        assert_eq!(whole.1, data.len());
        for size in 1..=data.len() {
            assert_eq!(read_chunked(data, size).unwrap().unwrap(), whole, "{size}");
        }
    }

    #[test]
    fn reader_rejects_deep_nesting() {
        let mut data = Vec::new();
        for _ in 0..(MAX_DEPTH + 5) {
            data.extend_from_slice(b"*1\r\n");
        }
        data.extend_from_slice(b":1\r\n");
        assert!(parse_value(&data).is_err());
        // The limit is on depth, not on a legal reply of that depth.
        let mut ok = Vec::new();
        for _ in 0..MAX_DEPTH {
            ok.extend_from_slice(b"*1\r\n");
        }
        ok.extend_from_slice(b":1\r\n");
        assert!(parse_value(&ok).unwrap().is_some());
    }

    #[test]
    fn reader_does_not_trust_master_counts() {
        // A count of 2^40 must not allocate 2^40 slots (it would abort).
        let r = parse_value(b"*1099511627776\r\n:1\r\n").unwrap();
        assert!(r.is_none());
        assert!(parse_value(b"%4611686018427387904\r\n").unwrap().is_none());
        // Absurd bulk lengths are refused instead of waited for.
        assert!(parse_value(b"$99999999999\r\n").is_err());
        assert!(parse_value(&vec![b'+'; MAX_LINE + 10]).is_err());
    }

    #[test]
    fn reader_is_linear_on_large_replies() {
        // 100k elements in 5-byte pieces: re-parsing from the start on every
        // read would be ~10^10 element visits.
        let n = 100_000;
        let mut data = format!("*{n}\r\n").into_bytes();
        for _ in 0..n {
            data.extend_from_slice(b":1\r\n");
        }
        let started = std::time::Instant::now();
        let (v, used) = read_chunked(&data, 5).unwrap().unwrap();
        assert_eq!(used, data.len());
        assert!(matches!(v, Val::Array(Some(items)) if items.len() == n));
        assert!(started.elapsed() < Duration::from_secs(10));
    }

    #[test]
    fn rdb_header_without_crlf_is_bounded() {
        let mut sink = RdbSink::new();
        let junk = vec![b'$'; MAX_LINE + 2];
        assert!(sink.feed(&junk).is_err());
    }

    // ---- repl-timeout ----

    #[tokio::test]
    async fn silent_master_times_out() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        // Accepts and then says nothing, like a half-open master.
        let _held = tokio::spawn(async move {
            let (sock, _) = listener.accept().await.unwrap();
            tokio::time::sleep(Duration::from_secs(30)).await;
            drop(sock);
        });
        let started = std::time::Instant::now();
        let mut conn = Conn::connect("127.0.0.1", port, Duration::from_millis(200))
            .await
            .unwrap();
        let e = conn.read_line().await.unwrap_err().to_string();
        assert!(e.contains("timed out"), "{e}");
        assert!(conn.read_value().await.is_err());
        assert!(conn.consume_rdb().await.is_err());
        assert!(started.elapsed() < Duration::from_secs(5));
    }

    #[tokio::test]
    async fn endless_line_is_cut_off() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let chunk = vec![b'x'; 16 * 1024];
            while sock.write_all(&chunk).await.is_ok() {}
        });
        let mut conn = Conn::connect("127.0.0.1", port, Duration::from_secs(5))
            .await
            .unwrap();
        assert!(conn.read_line().await.is_err());
    }

    // ---- snapshot copy vs live stream ----

    fn cmd(parts: &[&str]) -> Vec<Vec<u8>> {
        parts.iter().map(|p| p.as_bytes().to_vec()).collect()
    }

    async fn local(engine: &Arc<Engine>, parts: &[&str]) -> String {
        let mut sess = apply_session();
        let mut out = ReplyBuf::new(false);
        engine.dispatch(&mut sess, cmd(parts), &mut out).await;
        String::from_utf8_lossy(out.as_slice()).into_owned()
    }

    fn list_snap(offset: u64, items: &[&str]) -> KeySnap {
        KeySnap {
            offset,
            value: KeyVal::List(items.iter().map(|i| i.as_bytes().to_vec()).collect()),
            pttl: -1,
        }
    }

    #[tokio::test]
    async fn lagging_stream_does_not_duplicate_list_elements() {
        // Master: list [a,b], then `RPUSH l c` (stream bytes end at offset
        // 100). The copier reads [a,b,c] at offset 100 before the stream
        // applier gets to the RPUSH.
        let (engine, _d) = crate::testutil::test_engine("dup");
        let sync = CopySync::default();
        let mut sess = apply_session();

        sync.begin_watch().await;
        assert!(
            sync.install(&engine, &mut sess, b"l", &list_snap(100, &["a", "b", "c"]))
                .await
        );
        sync.end_watch().await;

        sync.apply_stream_write(&engine, &mut sess, cmd(&["RPUSH", "l", "c"]), 100)
            .await;
        // A later write is not covered by the snapshot and does apply.
        sync.apply_stream_write(&engine, &mut sess, cmd(&["RPUSH", "l", "d"]), 120)
            .await;
        let got = local(&engine, &["LRANGE", "l", "0", "-1"]).await;
        assert_eq!(got, "*4\r\n$1\r\na\r\n$1\r\nb\r\n$1\r\nc\r\n$1\r\nd\r\n");
    }

    #[tokio::test]
    async fn stream_write_after_snapshot_forces_a_reread() {
        // The copier read `l` at offset 100; before it could install, the
        // stream applied a command ending at 130. Installing the old
        // snapshot would roll that back.
        let (engine, _d) = crate::testutil::test_engine("stale");
        let sync = CopySync::default();
        let mut sess = apply_session();

        sync.begin_watch().await;
        sync.apply_stream_write(&engine, &mut sess, cmd(&["RPUSH", "l", "x"]), 130)
            .await;
        let installed = sync
            .install(&engine, &mut sess, b"l", &list_snap(100, &["a", "b"]))
            .await;
        assert!(!installed, "stale snapshot must be rejected");
        assert_eq!(
            local(&engine, &["LRANGE", "l", "0", "-1"]).await,
            "*1\r\n$1\r\nx\r\n"
        );

        // Re-read at offset 130 (covers the RPUSH) installs and supplies the base.
        assert!(
            sync.install(&engine, &mut sess, b"l", &list_snap(130, &["a", "b", "x"]))
                .await
        );
        sync.end_watch().await;
        assert_eq!(
            local(&engine, &["LRANGE", "l", "0", "-1"]).await,
            "*3\r\n$1\r\na\r\n$1\r\nb\r\n$1\r\nx\r\n"
        );
    }

    #[tokio::test]
    async fn deleted_key_is_not_resurrected() {
        // Copier read `k` = v at offset 100; the stream then applied
        // `DEL k` (ends at 110) before the install.
        let (engine, _d) = crate::testutil::test_engine("resurrect");
        let sync = CopySync::default();
        let mut sess = apply_session();
        local(&engine, &["SET", "k", "v"]).await;

        sync.begin_watch().await;
        sync.apply_stream_write(&engine, &mut sess, cmd(&["DEL", "k"]), 110)
            .await;
        let snap = KeySnap {
            offset: 100,
            value: KeyVal::Str(b"v".to_vec()),
            pttl: -1,
        };
        assert!(!sync.install(&engine, &mut sess, b"k", &snap).await);
        sync.end_watch().await;
        assert_eq!(local(&engine, &["EXISTS", "k"]).await, ":0\r\n");
    }

    #[tokio::test]
    async fn snapshot_replaces_stale_local_state() {
        // Reconnect: local copy of `h` has a field the master has since
        // deleted; the installed snapshot must not keep it.
        let (engine, _d) = crate::testutil::test_engine("replace");
        let sync = CopySync::default();
        let mut sess = apply_session();
        local(&engine, &["HSET", "h", "old", "1", "keep", "2"]).await;
        let snap = KeySnap {
            offset: 50,
            value: KeyVal::Hash(vec![b"keep".to_vec(), b"2".to_vec()]),
            pttl: -1,
        };
        sync.begin_watch().await;
        assert!(sync.install(&engine, &mut sess, b"h", &snap).await);
        sync.end_watch().await;
        assert_eq!(local(&engine, &["HLEN", "h"]).await, ":1\r\n");
    }

    #[test]
    fn master_offset_is_parsed_from_info() {
        let info =
            b"# Replication\r\nrole:master\r\nmaster_repl_offset:4242\r\nrepl_backlog_active:1\r\n";
        assert_eq!(parse_master_offset(info), Some(4242));
        assert_eq!(parse_master_offset(b"role:master\r\n"), None);
    }

    #[tokio::test]
    async fn dropping_the_guard_aborts_the_copier() {
        let flag = Arc::new(AtomicBool::new(false));
        struct SetOnDrop(Arc<AtomicBool>);
        impl Drop for SetOnDrop {
            fn drop(&mut self) {
                self.0.store(true, Ordering::SeqCst);
            }
        }
        let f = flag.clone();
        let guard = AbortOnDrop(tokio::spawn(async move {
            let _s = SetOnDrop(f);
            std::future::pending::<()>().await;
        }));
        tokio::task::yield_now().await;
        drop(guard);
        for _ in 0..50 {
            if flag.load(Ordering::SeqCst) {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("copier task was not aborted");
    }
}
