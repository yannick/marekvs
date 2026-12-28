//! RESP client front end: accept loop, per-connection limits, command
//! pipelining/batching and pub/sub push delivery.
//!
//! Every limit mirrors a Redis setting of the same meaning (see
//! [`ClientLimits`]) and is configured through a `MAREKVS_*` env var.

use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use marekvs_engine::pubsub::PubMessage;
use marekvs_engine::{Engine, Session};
use marekvs_resp::{ParserLimits, ReplyBuf, RespParser, REPLY_RETAIN_BYTES};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, Notify};

/// Per-connection and per-server resource limits.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ClientLimits {
    /// `MAREKVS_MAXCLIENTS` (Redis `maxclients`, default 10000). Connections
    /// beyond it are answered `-ERR max number of clients reached` and closed.
    pub maxclients: usize,
    /// `MAREKVS_CLIENT_QUERY_BUFFER_LIMIT` bytes (Redis
    /// `client-query-buffer-limit`, default 1 GiB).
    pub query_buffer_limit: usize,
    /// `MAREKVS_PROTO_MAX_BULK_LEN` bytes (Redis `proto-max-bulk-len`,
    /// default 512 MiB).
    pub proto_max_bulk_len: usize,
    /// `MAREKVS_PUBSUB_OUTPUT_BUFFER_LIMIT` bytes (Redis
    /// `client-output-buffer-limit pubsub` hard limit, default 32 MiB): a
    /// subscriber whose undelivered messages exceed it is disconnected.
    pub pubsub_buffer_limit: usize,
}

impl Default for ClientLimits {
    fn default() -> Self {
        ClientLimits {
            maxclients: 10_000,
            query_buffer_limit: marekvs_resp::DEFAULT_QUERY_BUF_LIMIT,
            proto_max_bulk_len: marekvs_resp::MAX_BULK,
            pubsub_buffer_limit: 32 * 1024 * 1024,
        }
    }
}

fn env_parse(key: &str, default: usize) -> anyhow::Result<usize> {
    match std::env::var(key) {
        Ok(v) => v
            .trim()
            .parse()
            .map_err(|e| anyhow::anyhow!("{key} must be a non-negative integer: {e}")),
        Err(_) => Ok(default),
    }
}

impl ClientLimits {
    /// Read the limits from the environment, falling back to the defaults.
    pub fn from_env() -> anyhow::Result<Self> {
        let d = Self::default();
        let l = ClientLimits {
            maxclients: env_parse("MAREKVS_MAXCLIENTS", d.maxclients)?,
            query_buffer_limit: env_parse(
                "MAREKVS_CLIENT_QUERY_BUFFER_LIMIT",
                d.query_buffer_limit,
            )?,
            proto_max_bulk_len: env_parse("MAREKVS_PROTO_MAX_BULK_LEN", d.proto_max_bulk_len)?,
            pubsub_buffer_limit: env_parse(
                "MAREKVS_PUBSUB_OUTPUT_BUFFER_LIMIT",
                d.pubsub_buffer_limit,
            )?,
        };
        anyhow::ensure!(l.maxclients > 0, "MAREKVS_MAXCLIENTS must be > 0");
        Ok(l)
    }

    fn parser_limits(&self) -> ParserLimits {
        ParserLimits {
            max_bulk: self.proto_max_bulk_len,
            max_query_buf: self.query_buffer_limit,
            ..ParserLimits::default()
        }
    }
}

/// `accept()` that never fails: errors (EMFILE, ECONNABORTED, ...) are logged
/// and retried after a short pause instead of ending the server.
pub async fn accept_retry(listener: &TcpListener, what: &str) -> (TcpStream, SocketAddr) {
    loop {
        match listener.accept().await {
            Ok(x) => return x,
            Err(e) => {
                tracing::warn!(?e, listener = what, "accept failed; backing off");
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        }
    }
}

/// Accept RESP clients forever.
pub async fn serve(
    listener: TcpListener,
    engine: Arc<Engine>,
    limits: ClientLimits,
) -> anyhow::Result<()> {
    let session_ids = Arc::new(AtomicU64::new(1));
    loop {
        let (mut socket, addr) = accept_retry(&listener, "resp").await;
        // Count before spawning so the limit cannot be overshot by a burst of
        // accepts racing their own tasks.
        let before = engine.clients.fetch_add(1, Ordering::Relaxed);
        if before >= limits.maxclients as i64 {
            engine.clients.fetch_sub(1, Ordering::Relaxed);
            tokio::spawn(async move {
                let _ = tokio::time::timeout(
                    Duration::from_secs(1),
                    socket.write_all(b"-ERR max number of clients reached\r\n"),
                )
                .await;
            });
            continue;
        }
        let engine = engine.clone();
        let id = session_ids.fetch_add(1, Ordering::Relaxed);
        tokio::spawn(async move {
            engine.metrics.connections_accepted_total.inc();
            if let Err(e) = serve_client(engine.clone(), socket, id, limits).await {
                tracing::debug!(%addr, ?e, "client connection ended");
            }
            engine.clients.fetch_sub(1, Ordering::Relaxed);
            engine.metrics.connections_closed_total.inc();
        });
    }
}

/// Batchable = parallel-safe data command (see `Engine::parallel_safe`).
fn is_batchable(args: &[Vec<u8>]) -> bool {
    let Some(name) = args.first() else {
        return false;
    };
    // Uppercase without allocating for the common already-upper case.
    if name.len() > 16 {
        return false;
    }
    let mut upper = [0u8; 16];
    for (i, b) in name.iter().enumerate() {
        upper[i] = b.to_ascii_uppercase();
    }
    let Ok(name) = std::str::from_utf8(&upper[..name.len()]) else {
        return false;
    };
    Engine::parallel_safe(name)
}

/// Write everything in `out` to the client and empty it, keeping its
/// allocation for the next write unless it grew past `max_retain`.
async fn write_reply(
    engine: &Engine,
    socket: &mut TcpStream,
    out: &mut ReplyBuf,
    max_retain: usize,
) -> std::io::Result<()> {
    engine
        .metrics
        .net_output_bytes_total
        .inc_by(out.len() as u64);
    socket.write_all(out.as_slice()).await?;
    out.reset(max_retain);
    Ok(())
}

// ---------------------------------------------------------------------------
// Pub/sub delivery with a bounded backlog
// ---------------------------------------------------------------------------

/// Approximate heap cost of one queued push message.
fn push_cost(m: &PubMessage) -> usize {
    m.channel.len() + m.payload.len() + m.pattern.as_ref().map_or(0, Vec::len) + 96
}

/// Receiving side of a subscriber's bounded backlog.
struct PushQueue {
    rx: mpsc::UnboundedReceiver<PubMessage>,
    queued: Arc<AtomicUsize>,
    overflowed: Arc<Notify>,
}

impl PushQueue {
    /// Next message, accounted out of the backlog.
    async fn recv(&mut self) -> Option<PubMessage> {
        let m = self.rx.recv().await?;
        self.queued.fetch_sub(push_cost(&m), Ordering::Relaxed);
        Some(m)
    }
}

/// Start draining the engine's push channel into a byte-accounted backlog.
///
/// The engine publishes through an unbounded channel (a publisher must never
/// block on a slow subscriber), so the bound is enforced by a task that moves
/// messages out of that channel as fast as they arrive — independent of how
/// slowly the connection writes to its socket — and gives up when the backlog
/// exceeds `limit`. Giving up drops the engine-side receiver (further
/// publishes to this subscriber fail fast) and wakes the connection, which
/// closes. Memory per slow subscriber is thus bounded by `limit` plus what
/// arrives between two scheduler turns of this task.
fn start_push_relay(
    mut raw: mpsc::UnboundedReceiver<PubMessage>,
    limit: usize,
) -> (PushQueue, tokio::task::JoinHandle<()>) {
    let (tx, rx) = mpsc::unbounded_channel();
    let queued = Arc::new(AtomicUsize::new(0));
    let overflowed = Arc::new(Notify::new());
    let q = queued.clone();
    let o = overflowed.clone();
    let task = tokio::spawn(async move {
        while let Some(m) = raw.recv().await {
            let cost = push_cost(&m);
            if q.fetch_add(cost, Ordering::Relaxed) + cost > limit {
                // notify_one stores a permit: the wakeup is not lost if the
                // connection is busy writing right now.
                o.notify_one();
                return;
            }
            if tx.send(m).is_err() {
                return;
            }
        }
    });
    (
        PushQueue {
            rx,
            queued,
            overflowed,
        },
        task,
    )
}

/// `recv` on an optional queue; pends forever while there is none.
async fn recv_push(q: &mut Option<PushQueue>) -> Option<PubMessage> {
    match q {
        Some(q) => q.recv().await,
        None => std::future::pending().await,
    }
}

async fn overflow_wait(n: &Option<Arc<Notify>>) {
    match n {
        Some(n) => n.notified().await,
        None => std::future::pending().await,
    }
}

// ---------------------------------------------------------------------------
// Batched dispatch
// ---------------------------------------------------------------------------

const INTERNAL_ERR: &[u8] = b"-ERR internal error\r\n";

/// Run `batch` concurrently and return exactly one reply per command, in
/// order. A task that fails (panics or is cancelled) yields an error reply for
/// its own slot and never disturbs the others, so replies stay aligned with
/// requests.
async fn run_batch<F, Fut>(batch: Vec<Vec<Vec<u8>>>, f: F) -> Vec<Vec<u8>>
where
    F: Fn(Vec<Vec<u8>>) -> Fut,
    Fut: std::future::Future<Output = Vec<u8>> + Send + 'static,
{
    let n = batch.len();
    let mut tasks = tokio::task::JoinSet::new();
    for (i, cmd) in batch.into_iter().enumerate() {
        let fut = f(cmd);
        tasks.spawn(async move { (i, fut.await) });
    }
    let mut replies: Vec<Option<Vec<u8>>> = vec![None; n];
    while let Some(res) = tasks.join_next().await {
        match res {
            Ok((i, bytes)) => replies[i] = Some(bytes),
            // The failed task's slot stays None -> error reply below; keep
            // draining so the other commands' replies are not lost.
            Err(e) => tracing::error!(?e, "batched command task failed"),
        }
    }
    replies
        .into_iter()
        .map(|r| r.unwrap_or_else(|| INTERNAL_ERR.to_vec()))
        .collect()
}

// ---------------------------------------------------------------------------
// Connection
// ---------------------------------------------------------------------------

async fn serve_client(
    engine: Arc<Engine>,
    mut socket: TcpStream,
    id: u64,
    limits: ClientLimits,
) -> anyhow::Result<()> {
    socket.set_nodelay(true)?;
    let (push_tx, raw_push_rx) = mpsc::unbounded_channel();
    let mut raw_push_rx = Some(raw_push_rx);
    let mut push: Option<PushQueue> = None;
    let mut overflow: Option<Arc<Notify>> = None;
    let mut relay_task: Option<tokio::task::JoinHandle<()>> = None;
    let mut sess = Session::new(id, push_tx);
    sess.authenticated = engine.requirepass.read().is_empty();
    let mut parser = RespParser::with_limits(limits.parser_limits());
    let mut out = ReplyBuf::new(false);
    let mut buf = vec![0u8; 64 * 1024];

    let result = async {
        loop {
            tokio::select! {
                n = socket.read(&mut buf) => {
                    let n = n?;
                    if n == 0 {
                        break;
                    }
                    engine.metrics.net_input_bytes_total.inc_by(n as u64);
                    parser.feed(&buf[..n]);
                    // Rounds of: parse every complete command, then run them.
                    // Draining first lets pipelined batches fan out across
                    // shards (the pipeline-16 gap in bench/). Until the
                    // connection is authenticated only one command is parsed
                    // per round, because the pre-auth size caps must stop
                    // applying right after AUTH succeeds, not after the whole
                    // pipeline was parsed.
                    loop {
                        parser.set_restricted(!sess.authenticated);
                        let mut pending: std::collections::VecDeque<Vec<Vec<u8>>> =
                            std::collections::VecDeque::new();
                        loop {
                            match parser.next_command() {
                                Ok(Some(args)) => {
                                    pending.push_back(args);
                                    if !sess.authenticated {
                                        break;
                                    }
                                }
                                Ok(None) => break,
                                Err(e) => {
                                    out.error(&format!("ERR Protocol error: {e}"));
                                    write_reply(&engine, &mut socket, &mut out, REPLY_RETAIN_BYTES)
                                        .await?;
                                    return Ok(());
                                }
                            }
                        }
                        if pending.is_empty() {
                            break;
                        }
                        while let Some(args) = pending.pop_front() {
                            out.resp3 = sess.resp3;
                            let batchable = sess.authenticated
                                && sess.multi.is_none()
                                && sess.sub_count() == 0
                                && !pending.is_empty()
                                && is_batchable(&args);
                            if !batchable {
                                engine.dispatch(&mut sess, args, &mut out).await;
                                if sess.should_close {
                                    write_reply(&engine, &mut socket, &mut out, REPLY_RETAIN_BYTES)
                                        .await?;
                                    return Ok(());
                                }
                                continue;
                            }
                            // Greedy batch: consecutive parallel-safe commands whose
                            // argument sets are pairwise disjoint (same-key commands
                            // stay ordered by cutting the batch — per-key ordering
                            // and read-your-writes are preserved).
                            let mut batch = vec![args];
                            let mut seen: std::collections::HashSet<Vec<u8>> =
                                batch[0][1..].iter().cloned().collect();
                            while let Some(next) = pending.front() {
                                if !is_batchable(next)
                                    || next[1..].iter().any(|a| seen.contains(a))
                                {
                                    break;
                                }
                                seen.extend(next[1..].iter().cloned());
                                batch.push(pending.pop_front().unwrap());
                            }
                            if batch.len() == 1 {
                                engine.dispatch(&mut sess, batch.pop().unwrap(), &mut out).await;
                                continue;
                            }
                            let resp3 = sess.resp3;
                            // Batched commands run on throwaway sessions;
                            // carry the flag so they get MOVED like the rest.
                            let cluster_client = sess.cluster_client;
                            let eng = engine.clone();
                            let replies =
                                run_batch(batch, move |cmd| {
                                    let eng = eng.clone();
                                    async move {
                                        eng.dispatch_data_as(resp3, cluster_client, cmd).await
                                    }
                                })
                                .await;
                            for r in replies {
                                out.extend_raw(&r);
                            }
                        }
                        // A SUBSCRIBE in this round: from now on drain the
                        // engine's channel into a bounded backlog.
                        if push.is_none() && sess.sub_count() > 0 {
                            if let Some(raw) = raw_push_rx.take() {
                                let (q, t) = start_push_relay(raw, limits.pubsub_buffer_limit);
                                overflow = Some(q.overflowed.clone());
                                push = Some(q);
                                relay_task = Some(t);
                            }
                        }
                    }
                    if !out.is_empty() {
                        write_reply(&engine, &mut socket, &mut out, REPLY_RETAIN_BYTES).await?;
                    }
                }
                Some(msg) = recv_push(&mut push) => {
                    // Built per message and not retained: most connections never
                    // subscribe, and an idle one should not pin a second buffer.
                    let mut frame = ReplyBuf::new(sess.resp3);
                    match &msg.pattern {
                        None => {
                            frame.push(3);
                            frame.bulk_str("message");
                            frame.bulk(&msg.channel);
                            frame.bulk(&msg.payload);
                        }
                        Some(pat) => {
                            frame.push(4);
                            frame.bulk_str("pmessage");
                            frame.bulk(pat);
                            frame.bulk(&msg.channel);
                            frame.bulk(&msg.payload);
                        }
                    }
                    write_reply(&engine, &mut socket, &mut frame, 0).await?;
                }
                () = overflow_wait(&overflow) => {
                    tracing::warn!(
                        id,
                        limit = limits.pubsub_buffer_limit,
                        "closing slow pub/sub subscriber: output buffer limit reached"
                    );
                    return Ok(());
                }
            }
        }
        Ok::<(), anyhow::Error>(())
    }
    .await;

    if let Some(t) = relay_task {
        t.abort();
    }
    engine.pubsub.drop_session(sess.id, &sess.subs, &sess.psubs);
    result
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::testutil::test_engine;
    use tokio::io::AsyncReadExt;

    async fn start(engine: Arc<Engine>, limits: ClientLimits) -> SocketAddr {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(serve(listener, engine, limits));
        addr
    }

    /// Read until EOF (or error) and return everything received.
    async fn read_to_close(s: &mut TcpStream) -> String {
        let mut all = Vec::new();
        let mut buf = [0u8; 4096];
        let r = tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                match s.read(&mut buf).await {
                    Ok(0) | Err(_) => break,
                    Ok(n) => all.extend_from_slice(&buf[..n]),
                }
            }
        })
        .await;
        assert!(r.is_ok(), "connection was not closed");
        String::from_utf8_lossy(&all).into_owned()
    }

    async fn read_some(s: &mut TcpStream) -> String {
        let mut buf = [0u8; 4096];
        let n = tokio::time::timeout(Duration::from_secs(10), s.read(&mut buf))
            .await
            .unwrap()
            .unwrap();
        String::from_utf8_lossy(&buf[..n]).into_owned()
    }

    #[tokio::test]
    async fn unauthenticated_giant_bulk_is_refused_and_closed() {
        let (engine, _d) = test_engine("preauth");
        *engine.requirepass.write() = "secret".into();
        let addr = start(engine, ClientLimits::default()).await;
        let mut c = TcpStream::connect(addr).await.unwrap();
        c.write_all(b"*1\r\n$536870000\r\n").await.unwrap();
        let reply = read_to_close(&mut c).await;
        assert_eq!(
            reply,
            "-ERR Protocol error: unauthenticated bulk length\r\n"
        );
    }

    #[tokio::test]
    async fn caps_lift_after_auth_within_one_pipeline() {
        let (engine, _d) = test_engine("authpipe");
        *engine.requirepass.write() = "secret".into();
        let addr = start(engine, ClientLimits::default()).await;
        let mut c = TcpStream::connect(addr).await.unwrap();
        // AUTH followed (same write) by a 13-element MSET, which the
        // pre-auth cap of 10 would reject.
        let mut req = b"*2\r\n$4\r\nAUTH\r\n$6\r\nsecret\r\n*13\r\n$4\r\nMSET\r\n".to_vec();
        for _ in 0..12 {
            req.extend_from_slice(b"$1\r\na\r\n");
        }
        c.write_all(&req).await.unwrap();
        let mut got = String::new();
        while got.matches("+OK\r\n").count() < 2 && !got.contains("-ERR") {
            got.push_str(&read_some(&mut c).await);
        }
        assert_eq!(got, "+OK\r\n+OK\r\n");
    }

    #[tokio::test]
    async fn inline_without_newline_is_refused_and_closed() {
        let (engine, _d) = test_engine("inline");
        let addr = start(engine, ClientLimits::default()).await;
        let mut c = TcpStream::connect(addr).await.unwrap();
        c.write_all(&vec![b'x'; 70 * 1024]).await.unwrap();
        let reply = read_to_close(&mut c).await;
        assert_eq!(reply, "-ERR Protocol error: too big inline request\r\n");
    }

    #[tokio::test]
    async fn query_buffer_limit_closes_connection() {
        let (engine, _d) = test_engine("qbuf");
        let limits = ClientLimits {
            query_buffer_limit: 100_000,
            ..ClientLimits::default()
        };
        let addr = start(engine, limits).await;
        let mut c = TcpStream::connect(addr).await.unwrap();
        c.write_all(b"*1\r\n$10000000\r\n").await.unwrap();
        // Dribble payload until the server cuts us off.
        let chunk = vec![b'z'; 50_000];
        for _ in 0..10 {
            if c.write_all(&chunk).await.is_err() {
                break;
            }
        }
        let reply = read_to_close(&mut c).await;
        assert_eq!(
            reply,
            "-ERR Protocol error: client query buffer limit exceeded\r\n"
        );
    }

    #[tokio::test]
    async fn maxclients_rejects_extra_connections() {
        let (engine, _d) = test_engine("maxclients");
        let limits = ClientLimits {
            maxclients: 1,
            ..ClientLimits::default()
        };
        let addr = start(engine.clone(), limits).await;
        let mut first = TcpStream::connect(addr).await.unwrap();
        first.write_all(b"PING\r\n").await.unwrap();
        assert_eq!(read_some(&mut first).await, "+PONG\r\n");

        let mut second = TcpStream::connect(addr).await.unwrap();
        assert_eq!(
            read_to_close(&mut second).await,
            "-ERR max number of clients reached\r\n"
        );
        assert_eq!(engine.clients.load(Ordering::Relaxed), 1);

        // A slot frees up when the first client leaves.
        drop(first);
        for _ in 0..100 {
            if engine.clients.load(Ordering::Relaxed) == 0 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let mut third = TcpStream::connect(addr).await.unwrap();
        third.write_all(b"PING\r\n").await.unwrap();
        assert_eq!(read_some(&mut third).await, "+PONG\r\n");
    }

    #[tokio::test]
    async fn slow_subscriber_is_disconnected_and_publisher_never_blocks() {
        let (engine, _d) = test_engine("pubsub");
        let limits = ClientLimits {
            pubsub_buffer_limit: 512 * 1024,
            ..ClientLimits::default()
        };
        let addr = start(engine.clone(), limits).await;
        let mut sub = TcpStream::connect(addr).await.unwrap();
        sub.write_all(b"SUBSCRIBE news\r\n").await.unwrap();
        let ack = read_some(&mut sub).await;
        assert!(ack.contains("subscribe"), "{ack}");

        // The subscriber stops reading. Publish far more than the socket
        // buffers plus the backlog limit can hold; publishing is synchronous
        // and must finish promptly.
        let payload = vec![b'p'; 64 * 1024];
        let started = std::time::Instant::now();
        for _ in 0..400 {
            engine.pubsub.publish(b"news", &payload);
            tokio::task::yield_now().await;
        }
        assert!(started.elapsed() < Duration::from_secs(5));

        // Server dropped us: draining what was already in flight ends in EOF.
        let _ = read_to_close(&mut sub).await;
        for _ in 0..100 {
            if engine.pubsub.numsub(b"news") == 0 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert_eq!(engine.pubsub.numsub(b"news"), 0);
    }

    #[tokio::test]
    async fn pubsub_delivers_within_limit() {
        let (engine, _d) = test_engine("pubsub-ok");
        let addr = start(engine.clone(), ClientLimits::default()).await;
        let mut sub = TcpStream::connect(addr).await.unwrap();
        sub.write_all(b"SUBSCRIBE c\r\n").await.unwrap();
        let _ = read_some(&mut sub).await;
        engine.pubsub.publish(b"c", b"hello");
        let msg = read_some(&mut sub).await;
        assert!(msg.contains("message") && msg.contains("hello"), "{msg}");
    }

    #[tokio::test]
    async fn pipelined_commands_of_a_cluster_client_are_redirected() {
        let (engine, _d) = test_engine("moved");
        engine.set_cluster_topology(Arc::new(|| marekvs_engine::Topology {
            self_id: 7,
            epoch: 1,
            nodes: Vec::new(),
            pid_owners: Vec::new(),
        }));
        // This node owns nothing: every key belongs to 10.0.0.9:7000.
        let target: SocketAddr = "10.0.0.9:7000".parse().unwrap();
        engine.set_cluster_route(Arc::new(move |_| Some(target)));
        let addr = start(engine, ClientLimits::default()).await;

        // Batchable GETs on distinct keys fan out across shards on throwaway
        // sessions: each must still get MOVED, in order.
        let keys = ["a", "b", "c", "d"];
        let mut pipeline = String::new();
        for k in keys {
            pipeline.push_str(&format!("GET {k}\r\n"));
        }
        let mut want = String::new();
        for k in keys {
            let slot = marekvs_core::slot_of(k.as_bytes());
            want.push_str(&format!("-MOVED {slot} 10.0.0.9:7000\r\n"));
        }

        let mut plain = TcpStream::connect(addr).await.unwrap();
        plain.write_all(pipeline.as_bytes()).await.unwrap();
        let mut got = String::new();
        while got.matches("\r\n").count() < keys.len() {
            got.push_str(&read_some(&mut plain).await);
        }
        assert_eq!(got, "$-1\r\n".repeat(keys.len()), "plain client");

        let mut c = TcpStream::connect(addr).await.unwrap();
        c.write_all(b"READONLY\r\n").await.unwrap();
        assert_eq!(read_some(&mut c).await, "+OK\r\n");
        c.write_all(pipeline.as_bytes()).await.unwrap();
        let mut got = String::new();
        while got.len() < want.len() {
            got.push_str(&read_some(&mut c).await);
        }
        assert_eq!(got, want, "cluster client");
    }

    #[tokio::test]
    async fn failed_batch_task_keeps_replies_aligned() {
        let batch: Vec<Vec<Vec<u8>>> = (0..5).map(|i| vec![vec![b'0' + i]]).collect();
        let replies = run_batch(batch, |cmd| async move {
            if cmd[0][0] == b'2' {
                panic!("boom");
            }
            tokio::time::sleep(Duration::from_millis(5 * u64::from(4 - (cmd[0][0] - b'0')))).await;
            cmd[0].clone()
        })
        .await;
        assert_eq!(
            replies,
            vec![
                b"0".to_vec(),
                b"1".to_vec(),
                INTERNAL_ERR.to_vec(),
                b"3".to_vec(),
                b"4".to_vec()
            ]
        );
    }
}
