//! Peer mesh: two TCP connections (ctl + bulk) per pair, dialed by the lower
//! NodeId (design/04 §Transport). Incoming frames are funneled to the
//! ReplEngine through one mpsc channel; outgoing frames go through per-peer
//! bounded writer queues (backpressure).
//!
//! Liveness is application-level: every connection pings its peer each
//! `MAREKVS_MESH_PING_INTERVAL_MS` and closes after
//! `MAREKVS_MESH_IDLE_TIMEOUT_MS` without inbound bytes. TCP alone cannot
//! detect a wedged-but-open connection (conntrack blackhole — the chaos
//! harness creates exactly these), and gossip phi-accrual detects dead
//! *nodes*, not dead *connections*.

use std::collections::{HashMap, HashSet};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::sync::OnceLock;
use std::time::Duration;

use crate::auth::{self, ClusterSecret, Exchange, Role};
use marekvs_core::NodeId;
use marekvs_proto::{
    decode, encode, encode_any, features, fragment_frames, ConnKind, Encoded, PeerMsg, ProtoError,
    Reassembler,
};
use parking_lot::RwLock;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, Notify};

const WRITER_QUEUE: usize = 4096;

/// Largest frame accepted before a peer is identified/authenticated. The
/// handshake messages are tens of bytes; anything bigger is hostile or broken,
/// and must not make us buffer up to MAX_FRAME for a stranger.
const HANDSHAKE_MAX_FRAME: usize = 1024;

/// Whole-handshake deadline (slow-loris bound; per-read timeouts alone let a
/// trickling client hold a task for as long as it likes).
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);

fn env_ms(name: &str, default_ms: u64) -> Duration {
    let ms = std::env::var(name)
        .ok()
        .and_then(|v| v.parse::<u64>().ok())
        .filter(|&v| v > 0)
        .unwrap_or(default_ms);
    Duration::from_millis(ms)
}

fn ping_interval() -> Duration {
    static V: OnceLock<Duration> = OnceLock::new();
    *V.get_or_init(|| env_ms("MAREKVS_MESH_PING_INTERVAL_MS", 1000))
}

fn idle_timeout() -> Duration {
    static V: OnceLock<Duration> = OnceLock::new();
    *V.get_or_init(|| env_ms("MAREKVS_MESH_IDLE_TIMEOUT_MS", 3000))
}

/// One unit in a connection's writer queue. Messages are encoded by the
/// SENDER, before they are queued, so an unencodable message is an error the
/// caller sees — the writer task used to log and `continue`, silently losing
/// the message (and, for a bootstrap chunk, the records in it).
#[derive(Debug)]
pub enum Outbound {
    /// A complete frame, at most `MAX_FRAME`.
    Frame(Vec<u8>),
    /// An encoded message body above `MAX_FRAME`; the writer splits it into
    /// fragment frames. Only queued for peers announcing `features::FRAGMENT`.
    Big(Vec<u8>),
}

/// Why a message was not queued.
#[derive(Debug, thiserror::Error)]
pub enum SendError {
    #[error("no live connection to the peer")]
    NoPeer,
    #[error("peer writer queue is full")]
    QueueFull,
    #[error("connection closed")]
    Closed,
    #[error("message exceeds MAX_FRAME and the peer does not announce fragment support")]
    Unsupported,
    #[error("cannot encode message: {0}")]
    Encode(#[from] ProtoError),
}

/// Control-plane frames (Hello/Ping/Pong) are tiny and always encodable.
fn control_frame(msg: &PeerMsg) -> Outbound {
    Outbound::Frame(encode(msg).expect("control frame fits MAX_FRAME"))
}

/// Per-peer sender slots. A slot is `Some` only while its connection's
/// reader/writer pumps are alive — `connected_peers` and `send_*` must never
/// see a ghost handle for a dead connection.
#[derive(Clone, Default)]
pub struct PeerHandle {
    pub ctl: Option<mpsc::Sender<Outbound>>,
    pub bulk: Option<mpsc::Sender<Outbound>>,
}

pub struct Mesh {
    pub node_id: NodeId,
    /// (bytes in, bytes out) counters from the engine's metrics registry.
    pub traffic: Option<(prometheus::IntCounter, prometheus::IntCounter)>,
    /// Connections closed by heartbeat idle timeout.
    pub conn_timeouts: Option<prometheus::IntCounter>,
    peers: RwLock<HashMap<NodeId, PeerHandle>>,
    /// Current dial target per peer. A restarted peer can come back on a
    /// NEW address (no static IPs / no DNS — chaos finding on Apple
    /// containers); reconnect loops check this slot each iteration and exit
    /// when superseded, and maintain_peer for the new address takes over.
    dial_addrs: parking_lot::Mutex<HashMap<NodeId, SocketAddr>>,
    /// Peers deliberately forgotten by [`forget_peer`]: their dial loops exit
    /// instead of retrying until process exit. A node that reappears in the
    /// view clears its mark in `maintain_peer`, so this is a suppression, not
    /// a tombstone — the apple-container pattern (same id, new address) still
    /// reconnects.
    forgotten: parking_lot::Mutex<HashSet<NodeId>>,
    /// What each peer announced in its Hello: `(proto, features)`. Senders
    /// consult this before emitting anything a peer might not merge (P0).
    caps: parking_lot::Mutex<HashMap<NodeId, (u16, u32)>>,
    /// (peer, msg) stream consumed by the ReplEngine — latency-sensitive
    /// lane (Repl/Ack/Fetch/Check/Interest/Publish).
    pub incoming_tx: mpsc::Sender<(NodeId, PeerMsg)>,
    /// Heavy-work lane: anti-entropy + bootstrap messages. Digest scans and
    /// partition streams must never head-of-line-block read-through
    /// fetches on the latency lane (chaos join_empty_reads: post-join AE
    /// bursts starved fetches into their 300 ms timeout → nil reads).
    pub ae_tx: mpsc::Sender<(NodeId, PeerMsg)>,
    /// Peers connected/disconnected notifications (peer, connected). Fired
    /// on ctl-slot transitions only: bulk connects would trigger redundant
    /// ResumeFrom / interest churn.
    pub events_tx: mpsc::UnboundedSender<(NodeId, bool)>,
    /// Droppable heavy-lane messages discarded because the lane was full.
    pub lane_drops: AtomicU64,
    /// Shared cluster secret (`MAREKVS_CLUSTER_SECRET`); `None` = open mesh.
    secret: Option<ClusterSecret>,
    /// Connections refused because the peer failed authentication.
    pub auth_failures: AtomicU64,
    /// The connection currently holding each `(peer, kind)` slot: its id and
    /// the signal that closes it. Registering a new connection closes the one
    /// it replaces; see [`Mesh::run_connection`].
    live: parking_lot::Mutex<HashMap<(NodeId, bool), LiveConn>>,
    next_conn_id: AtomicU64,
}

/// The connection holding a `(peer, kind)` slot: its id and its close signal.
type LiveConn = (u64, Arc<Notify>);

/// `live` key for a connection kind (`ConnKind` is not `Hash`).
fn is_ctl(kind: ConnKind) -> bool {
    kind == ConnKind::Ctl
}

/// How the reader hands a message to the engine.
#[derive(Debug, PartialEq, Eq, Clone, Copy)]
enum Lane {
    /// Latency lane (Repl/Ack/Fetch/...): the reader waits for room, which
    /// is the backpressure that keeps the sender's flow window honest.
    Latency,
    /// Heavy lane, message the sender re-issues on its next round (Merkle
    /// roots, digests, repairs, bootstrap requests): when the lane is full it
    /// is DROPPED rather than parking the reader. A reader parked on a full
    /// lane stops draining its whole connection — on ctl that starves
    /// Repl/Ack/Fetch — and two nodes parked on each other deadlock.
    HeavyDroppable,
    /// Heavy lane, position-sensitive stream (bootstrap chunks and their
    /// Done, seed-sync data): loss would leave a gap behind a "complete"
    /// marker, so the reader waits. These ride the bulk connection only,
    /// which carries nothing latency-sensitive.
    HeavyOrdered,
}

fn lane_of(msg: &PeerMsg) -> Lane {
    match msg {
        PeerMsg::BootstrapChunk { .. }
        | PeerMsg::BootstrapDone { .. }
        | PeerMsg::SeedSyncReq { .. }
        | PeerMsg::SeedDigests { .. }
        | PeerMsg::SeedRangeReq { .. }
        | PeerMsg::SeedRangeData { .. }
        | PeerMsg::SeedSyncAbort { .. } => Lane::HeavyOrdered,
        PeerMsg::MerkleRoot { .. }
        | PeerMsg::MerkleRootMatch { .. }
        | PeerMsg::ColdProofRequest { .. }
        | PeerMsg::ColdProofResponse { .. }
        | PeerMsg::MerkleBuckets { .. }
        | PeerMsg::BucketKeys { .. }
        | PeerMsg::RepairOps { .. }
        | PeerMsg::RequestKeys { .. }
        | PeerMsg::BootstrapReq { .. } => Lane::HeavyDroppable,
        _ => Lane::Latency,
    }
}

/// Rate-limited warning for messages that can never be sent (not transient).
fn warn_unsendable(node: NodeId, e: &SendError) {
    static LAST_SECS: AtomicU64 = AtomicU64::new(0);
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_secs());
    if LAST_SECS.swap(now, Ordering::Relaxed) != now {
        tracing::warn!(peer = node, error = %e, "message dropped at the sender");
    }
}

/// One bulk connection pinned for the lifetime of a stream; see
/// [`Mesh::bulk_stream`].
pub struct BulkStream {
    mesh: Arc<Mesh>,
    peer: NodeId,
    tx: mpsc::Sender<Outbound>,
}

impl BulkStream {
    /// Queue `msg` on the pinned connection. `Err` means the stream is
    /// broken: the message is NOT delivered and neither will later ones be.
    pub async fn send(&self, msg: &PeerMsg) -> Result<(), SendError> {
        let out = self.mesh.prepare(self.peer, msg)?;
        self.tx.send(out).await.map_err(|_| SendError::Closed)
    }
}

impl Mesh {
    /// Mesh using the secret from `MAREKVS_CLUSTER_SECRET`, if set.
    pub fn new(
        node_id: NodeId,
        incoming_tx: mpsc::Sender<(NodeId, PeerMsg)>,
        ae_tx: mpsc::Sender<(NodeId, PeerMsg)>,
        events_tx: mpsc::UnboundedSender<(NodeId, bool)>,
        traffic: Option<(prometheus::IntCounter, prometheus::IntCounter)>,
        conn_timeouts: Option<prometheus::IntCounter>,
    ) -> Arc<Mesh> {
        Self::with_secret(
            node_id,
            incoming_tx,
            ae_tx,
            events_tx,
            traffic,
            conn_timeouts,
            ClusterSecret::from_env(),
        )
    }

    pub fn with_secret(
        node_id: NodeId,
        incoming_tx: mpsc::Sender<(NodeId, PeerMsg)>,
        ae_tx: mpsc::Sender<(NodeId, PeerMsg)>,
        events_tx: mpsc::UnboundedSender<(NodeId, bool)>,
        traffic: Option<(prometheus::IntCounter, prometheus::IntCounter)>,
        conn_timeouts: Option<prometheus::IntCounter>,
        secret: Option<ClusterSecret>,
    ) -> Arc<Mesh> {
        Arc::new(Mesh {
            secret,
            auth_failures: AtomicU64::new(0),
            node_id,
            traffic,
            conn_timeouts,
            peers: RwLock::new(HashMap::new()),
            dial_addrs: parking_lot::Mutex::new(HashMap::new()),
            forgotten: parking_lot::Mutex::new(HashSet::new()),
            caps: parking_lot::Mutex::new(HashMap::new()),
            incoming_tx,
            ae_tx,
            events_tx,
            lane_drops: AtomicU64::new(0),
            live: parking_lot::Mutex::new(HashMap::new()),
            next_conn_id: AtomicU64::new(1),
        })
    }

    /// True when peers must prove knowledge of the cluster secret.
    pub fn auth_enabled(&self) -> bool {
        self.secret.is_some()
    }

    pub fn peer(&self, node: NodeId) -> Option<PeerHandle> {
        self.peers.read().get(&node).cloned()
    }

    /// Peers with a live ctl connection (the lane replication rides on).
    pub fn connected_peers(&self) -> Vec<NodeId> {
        self.peers
            .read()
            .iter()
            .filter(|(_, h)| h.ctl.is_some())
            .map(|(n, _)| *n)
            .collect()
    }

    /// Encode `msg` for `node`. Oversize messages (one record with a
    /// multi-MiB value) are fragmented, but only toward peers that announced
    /// support; anything else is an error here, at the sender.
    fn prepare(&self, node: NodeId, msg: &PeerMsg) -> Result<Outbound, SendError> {
        match encode_any(msg)? {
            Encoded::Frame(f) => Ok(Outbound::Frame(f)),
            Encoded::Oversize(body) => {
                if self
                    .peer_features(node)
                    .is_some_and(|f| f & features::FRAGMENT != 0)
                {
                    Ok(Outbound::Big(body))
                } else {
                    Err(SendError::Unsupported)
                }
            }
        }
    }

    /// Queue `msg` on the ctl connection without waiting.
    pub fn try_send_ctl(&self, node: NodeId, msg: &PeerMsg) -> Result<(), SendError> {
        let tx = self
            .peer(node)
            .and_then(|h| h.ctl)
            .ok_or(SendError::NoPeer)?;
        tx.try_send(self.prepare(node, msg)?).map_err(|e| match e {
            mpsc::error::TrySendError::Full(_) => SendError::QueueFull,
            mpsc::error::TrySendError::Closed(_) => SendError::Closed,
        })
    }

    /// Best-effort ctl send; false when the peer is absent, its queue full,
    /// or the message cannot be encoded (logged: that one never succeeds).
    pub fn send_ctl(&self, node: NodeId, msg: PeerMsg) -> bool {
        match self.try_send_ctl(node, &msg) {
            Ok(()) => true,
            Err(e @ (SendError::Encode(_) | SendError::Unsupported)) => {
                warn_unsendable(node, &e);
                false
            }
            Err(_) => false,
        }
    }

    /// Queue `msg` on the bulk connection, waiting for queue space.
    pub async fn try_send_bulk(&self, node: NodeId, msg: &PeerMsg) -> Result<(), SendError> {
        let tx = self
            .peer(node)
            .and_then(|h| h.bulk)
            .ok_or(SendError::NoPeer)?;
        tx.send(self.prepare(node, msg)?)
            .await
            .map_err(|_| SendError::Closed)
    }

    pub async fn send_bulk(&self, node: NodeId, msg: PeerMsg) -> bool {
        match self.try_send_bulk(node, &msg).await {
            Ok(()) => true,
            Err(e @ (SendError::Encode(_) | SendError::Unsupported)) => {
                warn_unsendable(node, &e);
                false
            }
            Err(_) => false,
        }
    }

    /// Pin the peer's CURRENT bulk connection for a multi-message stream.
    ///
    /// A stream must not hop connections: when the bulk connection dies its
    /// writer is aborted with chunks still queued, and chunks sent after the
    /// reconnect would reach the peer behind a hole. The returned handle holds
    /// that one connection's queue, so once the connection is gone every
    /// later send fails and the caller abandons the stream (no Done).
    pub fn bulk_stream(self: &Arc<Self>, node: NodeId) -> Option<BulkStream> {
        let tx = self.peer(node)?.bulk?;
        Some(BulkStream {
            mesh: self.clone(),
            peer: node,
            tx,
        })
    }

    pub fn broadcast_ctl(&self, msg: &PeerMsg) {
        for (&node, h) in self.peers.read().iter() {
            if let Some(tx) = &h.ctl {
                if let Ok(out) = self.prepare(node, msg) {
                    let _ = tx.try_send(out);
                }
            }
        }
    }

    /// Accept loop for the mesh listener.
    pub async fn run_listener(self: Arc<Self>, listener: TcpListener) {
        loop {
            match listener.accept().await {
                Ok((stream, _)) => {
                    let mesh = self.clone();
                    tokio::spawn(async move {
                        if let Err(e) = mesh.handle_inbound(stream).await {
                            tracing::debug!(?e, "inbound peer connection ended");
                        }
                    });
                }
                Err(e) => {
                    tracing::warn!(?e, "mesh accept failed");
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
            }
        }
    }

    async fn handle_inbound(self: &Arc<Self>, mut stream: TcpStream) -> anyhow::Result<()> {
        stream.set_nodelay(true)?;
        let mut buf = Vec::with_capacity(256);
        // Bounded: a connection that never sends a Hello (or never finishes
        // authenticating) must not hold the task forever.
        let handshake = tokio::time::timeout(
            HANDSHAKE_TIMEOUT,
            self.accept_handshake(&mut stream, &mut buf),
        )
        .await
        .map_err(|_| anyhow::anyhow!("handshake timed out"))?;
        let (peer, kind) = match handshake {
            Ok(v) => v,
            Err(e) => {
                if self.secret.is_some() {
                    self.auth_failures.fetch_add(1, Ordering::Relaxed);
                    tracing::warn!(error = %e, "refused inbound mesh connection");
                }
                return Err(e);
            }
        };
        tracing::info!(peer, ?kind, "peer connected (inbound)");
        // Answer with our own Hello. Only the dialer used to say Hello, so
        // the dialing side (always the lower node id) never learned the
        // acceptor's feature bits: `peer_features` stayed `None` there, and
        // every feature-gated exchange that needs both directions — cold
        // proofs, which a requester sends only to a peer it knows supports
        // them and a responder answers only for a requester it knows
        // supports them — could never complete. Older peers forward an
        // unexpected Hello to the engine, which ignores it.
        //
        // With a secret the Hello was already answered inside the handshake.
        self.run_connection(peer, kind, stream, buf, self.secret.is_none())
            .await
    }

    /// First frame must be `Hello`; with a cluster secret the exchange then
    /// authenticates the dialer (and proves ourselves to it) before anything
    /// is registered or forwarded. Capabilities are recorded only after the
    /// peer authenticated, so a stranger cannot rewrite what we believe about
    /// a real node id.
    async fn accept_handshake(
        &self,
        stream: &mut TcpStream,
        buf: &mut Vec<u8>,
    ) -> anyhow::Result<(NodeId, ConnKind)> {
        let PeerMsg::Hello {
            node: peer,
            kind,
            proto,
            features,
        } = read_msg(stream, buf, HANDSHAKE_MAX_FRAME).await?
        else {
            anyhow::bail!("expected Hello");
        };
        let Some(secret) = &self.secret else {
            self.note_peer_caps(peer, proto, features);
            return Ok((peer, kind));
        };
        let PeerMsg::AuthChallenge {
            nonce: dialer_nonce,
        } = read_msg(stream, buf, HANDSHAKE_MAX_FRAME).await?
        else {
            anyhow::bail!("peer {peer} did not authenticate (cluster secret is required)");
        };
        let x = Exchange {
            dialer: peer,
            acceptor: self.node_id,
            kind,
            dialer_nonce,
            acceptor_nonce: auth::nonce(),
        };
        let mut out = encode(&PeerMsg::Hello {
            node: self.node_id,
            kind,
            proto: marekvs_proto::PROTO_VERSION,
            features: marekvs_proto::features::ALL,
        })?;
        out.extend(encode(&PeerMsg::AuthChallenge {
            nonce: x.acceptor_nonce,
        })?);
        out.extend(encode(&PeerMsg::AuthProof {
            mac: secret.proof(Role::Acceptor, &x),
        })?);
        stream.write_all(&out).await?;
        let PeerMsg::AuthProof { mac } = read_msg(stream, buf, HANDSHAKE_MAX_FRAME).await? else {
            anyhow::bail!("peer {peer} sent no proof");
        };
        if !secret.verify(Role::Dialer, &x, &mac) {
            anyhow::bail!("peer {peer} failed authentication (wrong cluster secret?)");
        }
        self.note_peer_caps(peer, proto, features);
        Ok((peer, kind))
    }

    /// Dialer half of the authenticated handshake. Returns the bytes read
    /// past the handshake, to seed the connection's read buffer.
    async fn dial_handshake(
        &self,
        stream: &mut TcpStream,
        peer: NodeId,
        kind: ConnKind,
        secret: &ClusterSecret,
    ) -> anyhow::Result<Vec<u8>> {
        let dialer_nonce = auth::nonce();
        let mut out = encode(&PeerMsg::Hello {
            node: self.node_id,
            kind,
            proto: marekvs_proto::PROTO_VERSION,
            features: marekvs_proto::features::ALL,
        })?;
        out.extend(encode(&PeerMsg::AuthChallenge {
            nonce: dialer_nonce,
        })?);
        stream.write_all(&out).await?;
        let mut buf = Vec::new();
        let PeerMsg::Hello {
            node,
            proto,
            features,
            ..
        } = read_msg(stream, &mut buf, HANDSHAKE_MAX_FRAME).await?
        else {
            anyhow::bail!("expected Hello (is the cluster secret set on node {peer}?)");
        };
        if node != peer {
            anyhow::bail!("dialed node {peer} but node {node} answered");
        }
        let PeerMsg::AuthChallenge {
            nonce: acceptor_nonce,
        } = read_msg(stream, &mut buf, HANDSHAKE_MAX_FRAME).await?
        else {
            anyhow::bail!("node {peer} sent no challenge");
        };
        let PeerMsg::AuthProof { mac } = read_msg(stream, &mut buf, HANDSHAKE_MAX_FRAME).await?
        else {
            anyhow::bail!("node {peer} sent no proof");
        };
        let x = Exchange {
            dialer: self.node_id,
            acceptor: peer,
            kind,
            dialer_nonce,
            acceptor_nonce,
        };
        if !secret.verify(Role::Acceptor, &x, &mac) {
            anyhow::bail!("node {peer} failed authentication (wrong cluster secret?)");
        }
        stream
            .write_all(&encode(&PeerMsg::AuthProof {
                mac: secret.proof(Role::Dialer, &x),
            })?)
            .await?;
        self.note_peer_caps(peer, proto, features);
        Ok(buf)
    }

    /// Dial loop: keep ctl+bulk connections to `peer` alive while it stays in
    /// the membership view. Only called for peers with id > self (lower dials).
    pub async fn maintain_peer(self: Arc<Self>, peer: NodeId, addr: SocketAddr) {
        // A peer we had forgotten is back in the view: un-forget it before
        // spawning, or the new dial loops would exit on their first iteration.
        self.forgotten.lock().remove(&peer);
        // Supersede any reconnect loops dialing an older address.
        self.dial_addrs.lock().insert(peer, addr);
        for kind in [ConnKind::Ctl, ConnKind::Bulk] {
            let mesh = self.clone();
            tokio::spawn(async move {
                let mut backoff = Duration::from_millis(100);
                loop {
                    if mesh.dial_addrs.lock().get(&peer) != Some(&addr) {
                        tracing::info!(peer, %addr, "dial loop superseded by new address");
                        return;
                    }
                    match TcpStream::connect(addr).await {
                        Ok(mut stream) => {
                            backoff = Duration::from_millis(100);
                            let _ = stream.set_nodelay(true);
                            let established: Option<Vec<u8>> = match &mesh.secret {
                                None => {
                                    let hello = encode(&PeerMsg::Hello {
                                        node: mesh.node_id,
                                        kind,
                                        proto: marekvs_proto::PROTO_VERSION,
                                        features: marekvs_proto::features::ALL,
                                    })
                                    .expect("encode hello");
                                    stream.write_all(&hello).await.is_ok().then(Vec::new)
                                }
                                Some(secret) => match tokio::time::timeout(
                                    HANDSHAKE_TIMEOUT,
                                    mesh.dial_handshake(&mut stream, peer, kind, secret),
                                )
                                .await
                                {
                                    Ok(Ok(rest)) => Some(rest),
                                    Ok(Err(e)) => {
                                        mesh.auth_failures.fetch_add(1, Ordering::Relaxed);
                                        tracing::warn!(peer, error = %e, "mesh handshake failed");
                                        None
                                    }
                                    Err(_) => {
                                        mesh.auth_failures.fetch_add(1, Ordering::Relaxed);
                                        tracing::warn!(peer, "mesh handshake timed out");
                                        None
                                    }
                                },
                            };
                            if let Some(preread) = established {
                                let _ = mesh
                                    .run_connection(peer, kind, stream, preread, false)
                                    .await;
                            }
                            // What this side knows of the peer's features
                            // came from the Hello the peer answered on this
                            // connection. The process behind the next one
                            // may be a different build, and one that never
                            // answers Hello (a downgrade) must not inherit
                            // the old bits, or it would be sent messages it
                            // cannot decode. Ctl only: bulk reconnects alone
                            // while ctl stays up to the same process.
                            if kind == ConnKind::Ctl {
                                mesh.caps.lock().remove(&peer);
                            }
                        }
                        Err(e) => {
                            tracing::debug!(peer, ?e, "dial failed");
                        }
                    }
                    // Stop redialing once the peer left the mesh registry on
                    // purpose (engine deregisters via `drop_peer`).
                    if mesh.dropped(peer) {
                        return;
                    }
                    tokio::time::sleep(backoff).await;
                    backoff = (backoff * 2).min(Duration::from_secs(5));
                }
            });
        }
    }

    fn note_peer_caps(&self, peer: NodeId, proto: u16, features: u32) {
        let prev = self.caps.lock().insert(peer, (proto, features));
        if prev != Some((proto, features)) {
            tracing::info!(peer, proto, features, "peer capabilities");
        }
    }

    /// Feature bits `peer` announced, or `None` if it has not said Hello yet.
    pub fn peer_features(&self, peer: NodeId) -> Option<u32> {
        self.caps.lock().get(&peer).map(|(_, f)| *f)
    }

    /// True when **every** currently connected peer announces `bit`.
    ///
    /// Conservative by construction: a peer that has connected but not yet
    /// said Hello counts as lacking the feature, so a capability can only be
    /// used once the whole mesh has demonstrably agreed to it.
    pub fn all_peers_support(&self, bit: u32) -> bool {
        let caps = self.caps.lock();
        self.connected_peers()
            .iter()
            .all(|p| caps.get(p).is_some_and(|(_, f)| f & bit != 0))
    }

    fn dropped(&self, peer: NodeId) -> bool {
        self.forgotten.lock().contains(&peer)
    }

    /// Stop maintaining connections to `peer` (T2-10).
    ///
    /// Called by the view watcher once a node has been absent from the
    /// membership view for longer than the GC grace. Without this, a departed
    /// node's two dial loops retry forever: a long-lived cluster that has
    /// scaled up and down accumulates one pair per node it has ever seen,
    /// each logging a failed dial every 5 s.
    ///
    /// Marking comes first so a dial loop currently sleeping in backoff sees
    /// the mark on its next iteration and exits. Dropping the handles stops
    /// `connected_peers`/`send_*` from routing to a peer that is gone.
    ///
    /// This is reversible on purpose: if the node comes back — including on a
    /// new address, which is the norm under Apple containers — the view
    /// watcher calls `maintain_peer` again, which clears the mark.
    pub fn forget_peer(&self, peer: NodeId) {
        self.forgotten.lock().insert(peer);
        self.dial_addrs.lock().remove(&peer);
        let had_conn = self.peers.write().remove(&peer).is_some();
        self.caps.lock().remove(&peer);
        // Let the engine tear down cursors/interest exactly as it would for a
        // disconnect, so a later reappearance re-inits via ResumeFrom.
        if had_conn {
            let _ = self.events_tx.send((peer, false));
        }
        tracing::info!(peer, had_conn, "peer forgotten: dial loops stop");
    }

    /// Peers this mesh has deliberately stopped dialing.
    pub fn forgotten_peers(&self) -> Vec<NodeId> {
        let mut v: Vec<NodeId> = self.forgotten.lock().iter().copied().collect();
        v.sort_unstable();
        v
    }

    /// Shared read/write pump for one established connection.
    async fn run_connection(
        self: &Arc<Self>,
        peer: NodeId,
        kind: ConnKind,
        stream: TcpStream,
        preread: Vec<u8>,
        reply_hello: bool,
    ) -> anyhow::Result<()> {
        let (mut rd, mut wr) = stream.into_split();
        let (tx, mut rx) = mpsc::channel::<Outbound>(WRITER_QUEUE);
        if reply_hello {
            // First frame on the fresh queue, so it precedes everything else.
            let _ = tx.try_send(control_frame(&PeerMsg::Hello {
                node: self.node_id,
                kind,
                proto: marekvs_proto::PROTO_VERSION,
                features: marekvs_proto::features::ALL,
            }));
        }

        // Register handle (ctl and bulk arrive on separate calls).
        //
        // One live connection per (peer, kind): the one registered last wins
        // the slot, and the connection it replaces is CLOSED rather than left
        // running unregistered. A node frozen for longer than the idle
        // timeout (SIGSTOP, a VM pause, a long GC-like stall) finds a backlog
        // of connections its peer dialed in the meantime and has already
        // abandoned. It accepts them all at once on thaw, in no particular
        // order. If an abandoned one registered after the live one, it took
        // the slot, hit EOF and cleared it: this side then had no connection
        // to the peer while the peer still held a healthy one, so nobody
        // redialed and this node's writes reached that peer only through
        // anti-entropy (chaos freeze_thaw). Closing the superseded connection
        // makes the peer see EOF and redial, and the fresh pair runs the
        // usual ResumeFrom exchange, which rewinds both replication cursors
        // over whatever the dead connections swallowed.
        let conn_id = self.next_conn_id.fetch_add(1, Ordering::Relaxed);
        let closer = Arc::new(Notify::new());
        {
            let mut peers = self.peers.write();
            let entry = peers.entry(peer).or_default();
            match kind {
                ConnKind::Ctl => entry.ctl = Some(tx.clone()),
                ConnKind::Bulk => entry.bulk = Some(tx.clone()),
            }
            let prev = self
                .live
                .lock()
                .insert((peer, is_ctl(kind)), (conn_id, closer.clone()));
            if let Some((prev_id, prev_closer)) = prev {
                // notify_one stores a permit, so a reader that is not waiting
                // right now still sees it on its next read.
                prev_closer.notify_one();
                tracing::info!(
                    peer,
                    ?kind,
                    conn = conn_id,
                    superseded = prev_id,
                    "mesh connection replaces an older one; closing the older"
                );
            }
        }
        if kind == ConnKind::Ctl {
            let _ = self.events_tx.send((peer, true));
        }

        let out_counter = self.traffic.as_ref().map(|(_, o)| o.clone());
        let writer = tokio::spawn(async move {
            let mut next_fragment_id = 0u64;
            while let Some(out) = rx.recv().await {
                // Frames are encoded by the sender, so nothing is dropped
                // here: a write error ends the connection.
                match out {
                    Outbound::Frame(frame) => {
                        if let Some(c) = &out_counter {
                            c.inc_by(frame.len() as u64);
                        }
                        if wr.write_all(&frame).await.is_err() {
                            return;
                        }
                    }
                    Outbound::Big(body) => {
                        next_fragment_id += 1;
                        for frame in fragment_frames(next_fragment_id, &body) {
                            if let Some(c) = &out_counter {
                                c.inc_by(frame.len() as u64);
                            }
                            if wr.write_all(&frame).await.is_err() {
                                return;
                            }
                        }
                    }
                }
            }
        });

        // Heartbeat: ping on our own cadence; the PEER's idle timeout is what
        // this feeds. try_send drop-on-full is fine — a full queue means real
        // traffic is flowing (which resets the peer's clock just as well) or
        // the writer is wedged (which the peer's timeout catches).
        let pinger = {
            let tx = tx.clone();
            tokio::spawn(async move {
                let mut nonce: u64 = 0;
                let mut tick = tokio::time::interval(ping_interval());
                tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
                loop {
                    tick.tick().await;
                    nonce = nonce.wrapping_add(1);
                    let _ = tx.try_send(control_frame(&PeerMsg::Ping { nonce }));
                }
            })
        };

        // Reader loop on this task. Any inbound bytes (data, Ping, Pong)
        // count as liveness; a silent connection is closed after the idle
        // timeout so the dial loop + ResumeFrom machinery can rebuild it.
        let mut buf = preread;
        let mut chunk = vec![0u8; 64 * 1024];
        let mut reassembly = Reassembler::default();
        let result: anyhow::Result<()> = loop {
            match decode(&buf) {
                Ok(Some((msg, consumed))) => {
                    buf.drain(..consumed);
                    let msg = match msg {
                        PeerMsg::Fragment { id, last, data } => {
                            match reassembly.push(id, last, data) {
                                Ok(Some(whole)) => whole,
                                Ok(None) => continue,
                                Err(e) => break Err(e.into()),
                            }
                        }
                        other => other,
                    };
                    // Liveness frames are answered on THIS connection (a bulk
                    // conn's ping answered on ctl would leave the bulk read
                    // side idle) and never forwarded to the engine.
                    match msg {
                        PeerMsg::Ping { nonce } => {
                            let _ = tx.try_send(control_frame(&PeerMsg::Pong { nonce }));
                        }
                        PeerMsg::Pong { .. } => {}
                        // Handshake messages are consumed before a
                        // connection is registered; a stray one (a peer
                        // with a secret dialing a node without) is ignored.
                        PeerMsg::AuthChallenge { .. } | PeerMsg::AuthProof { .. } => {}
                        // The acceptor's answering Hello: the dialer learns
                        // the peer's capabilities here.
                        PeerMsg::Hello {
                            node,
                            proto,
                            features,
                            ..
                        } if node == peer => {
                            self.note_peer_caps(node, proto, features);
                        }
                        msg => match lane_of(&msg) {
                            Lane::Latency => {
                                if self.incoming_tx.send((peer, msg)).await.is_err() {
                                    break Ok(());
                                }
                            }
                            Lane::HeavyOrdered => {
                                if self.ae_tx.send((peer, msg)).await.is_err() {
                                    break Ok(());
                                }
                            }
                            Lane::HeavyDroppable => match self.ae_tx.try_send((peer, msg)) {
                                Ok(()) => {}
                                Err(mpsc::error::TrySendError::Full(_)) => {
                                    let n = self.lane_drops.fetch_add(1, Ordering::Relaxed) + 1;
                                    if n.is_power_of_two() {
                                        tracing::warn!(
                                            peer,
                                            dropped_total = n,
                                            "heavy lane full: dropped an anti-entropy \
                                             message (re-sent next round)"
                                        );
                                    }
                                }
                                Err(mpsc::error::TrySendError::Closed(_)) => break Ok(()),
                            },
                        },
                    }
                    continue;
                }
                Ok(None) => {}
                Err(e) => break Err(e.into()),
            }
            let read = tokio::select! {
                biased;
                _ = closer.notified() => {
                    tracing::info!(peer, ?kind, conn = conn_id, "mesh connection superseded; closing");
                    break Ok(());
                }
                r = tokio::time::timeout(idle_timeout(), rd.read(&mut chunk)) => r,
            };
            let n = match read {
                Ok(io) => io?,
                Err(_) => {
                    if let Some(c) = &self.conn_timeouts {
                        c.inc();
                    }
                    tracing::warn!(peer, ?kind, "mesh connection idle timeout; closing");
                    break Err(anyhow::anyhow!("idle timeout"));
                }
            };
            if n == 0 {
                break Ok(());
            }
            if let Some((i, _)) = &self.traffic {
                i.inc_by(n as u64);
            }
            buf.extend_from_slice(&chunk[..n]);
        };

        writer.abort();
        pinger.abort();

        // Deregister OUR slot only — a reconnect may already have replaced
        // it with a fresh sender, which must survive.
        let cleared_ctl = {
            let mut peers = self.peers.write();
            {
                let mut live = self.live.lock();
                if live
                    .get(&(peer, is_ctl(kind)))
                    .is_some_and(|(id, _)| *id == conn_id)
                {
                    live.remove(&(peer, is_ctl(kind)));
                }
            }
            let mut cleared = false;
            if let Some(entry) = peers.get_mut(&peer) {
                let slot = match kind {
                    ConnKind::Ctl => &mut entry.ctl,
                    ConnKind::Bulk => &mut entry.bulk,
                };
                if slot.as_ref().is_some_and(|s| s.same_channel(&tx)) {
                    *slot = None;
                    cleared = kind == ConnKind::Ctl;
                }
                if entry.ctl.is_none() && entry.bulk.is_none() {
                    peers.remove(&peer);
                }
            }
            cleared
        };
        if cleared_ctl {
            let _ = self.events_tx.send((peer, false));
        }
        tracing::info!(peer, ?kind, "peer connection closed");
        result
    }
}

/// Read exactly one message from `stream`, refusing any frame whose declared
/// length exceeds `max_frame` BEFORE buffering it. Leftover bytes stay in
/// `buf`. Each read is bounded by the idle timeout.
async fn read_msg(
    stream: &mut TcpStream,
    buf: &mut Vec<u8>,
    max_frame: usize,
) -> anyhow::Result<PeerMsg> {
    loop {
        if buf.len() >= 4 {
            let declared = u32::from_le_bytes(buf[..4].try_into().expect("4 bytes")) as usize;
            if declared > max_frame {
                anyhow::bail!("handshake frame of {declared} bytes exceeds {max_frame}");
            }
        }
        if let Some((msg, consumed)) = decode(buf)? {
            buf.drain(..consumed);
            return Ok(msg);
        }
        let mut chunk = [0u8; 1024];
        let n = tokio::time::timeout(idle_timeout(), stream.read(&mut chunk))
            .await
            .map_err(|_| anyhow::anyhow!("timed out in handshake"))??;
        if n == 0 {
            anyhow::bail!("closed during handshake");
        }
        buf.extend_from_slice(&chunk[..n]);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn mesh() -> Arc<Mesh> {
        let (incoming_tx, _rx1) = mpsc::channel(8);
        let (ae_tx, _rx2) = mpsc::channel(8);
        let (events_tx, _rx3) = mpsc::unbounded_channel();
        Mesh::new(1, incoming_tx, ae_tx, events_tx, None, None)
    }

    /// A forgotten peer's dial loops must see the mark and exit; a peer that
    /// comes back must be dialable again, or a node that briefly left the view
    /// would be unreachable for the rest of the process's life.
    #[tokio::test]
    async fn forget_peer_suppresses_dialing_until_the_peer_returns() {
        let m = mesh();
        assert!(!m.dropped(7), "a peer starts dialable");

        m.forget_peer(7);
        assert!(m.dropped(7), "forgotten peer must stop its dial loops");
        assert_eq!(m.forgotten_peers(), vec![7]);

        // Reappearance: the view watcher re-dials, which un-forgets.
        let addr: SocketAddr = "127.0.0.1:1".parse().unwrap();
        m.clone().maintain_peer(7, addr).await;
        assert!(
            !m.dropped(7),
            "a peer back in the view must be dialable again"
        );
        assert!(m.forgotten_peers().is_empty());
    }

    /// Both ends of a connection learn each other's feature bits: the
    /// acceptor from the dialer's Hello, the dialer from the acceptor's
    /// answering Hello. Before the answer, the dialer (the lower node id)
    /// never knew its peers' features, so cold-partition proofs, gated on
    /// both sides knowing the other supports them, never completed and no
    /// partition was ever cold-purged.
    #[tokio::test]
    async fn dialer_and_acceptor_both_learn_peer_features() {
        let mk = |id| {
            let (incoming_tx, rx1) = mpsc::channel(64);
            let (ae_tx, rx2) = mpsc::channel(64);
            let (events_tx, rx3) = mpsc::unbounded_channel();
            (
                Mesh::new(id, incoming_tx, ae_tx, events_tx, None, None),
                (rx1, rx2, rx3),
            )
        };
        let (low, _keep_low) = mk(1);
        let (high, _keep_high) = mk(2);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(high.clone().run_listener(listener));
        low.clone().maintain_peer(2, addr).await;
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        while low.peer_features(2).is_none() || high.peer_features(1).is_none() {
            assert!(
                tokio::time::Instant::now() < deadline,
                "dialer knows {:?}, acceptor knows {:?}",
                low.peer_features(2),
                high.peer_features(1)
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(low.peer_features(2), Some(marekvs_proto::features::ALL));
        assert_eq!(high.peer_features(1), Some(marekvs_proto::features::ALL));
    }

    /// A peer that answered Hello, then comes back as a build that does not
    /// (a downgrade), must lose the feature bits it announced before.
    #[tokio::test]
    async fn dialer_forgets_features_of_a_peer_that_no_longer_answers_hello() {
        let (incoming_tx, _rx1) = mpsc::channel(64);
        let (ae_tx, _rx2) = mpsc::channel(64);
        let (events_tx, _rx3) = mpsc::unbounded_channel();
        let low = Mesh::new(1, incoming_tx, ae_tx, events_tx, None, None);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        // Fake peer 2: the first two connections (ctl + bulk) answer Hello
        // and close after a moment; every later one stays silent, like a
        // pre-fix build.
        tokio::spawn(async move {
            let mut n = 0u32;
            loop {
                let (mut stream, _) = listener.accept().await.unwrap();
                n += 1;
                let answer = n <= 2;
                tokio::spawn(async move {
                    let mut buf = [0u8; 256];
                    let _ = stream.read(&mut buf).await;
                    if answer {
                        let hello = encode(&PeerMsg::Hello {
                            node: 2,
                            kind: ConnKind::Ctl,
                            proto: marekvs_proto::PROTO_VERSION,
                            features: marekvs_proto::features::ALL,
                        })
                        .unwrap();
                        let _ = stream.write_all(&hello).await;
                        tokio::time::sleep(Duration::from_millis(300)).await;
                    } else {
                        tokio::time::sleep(Duration::from_secs(30)).await;
                    }
                });
            }
        });
        low.clone().maintain_peer(2, addr).await;
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        while low.peer_features(2).is_none() {
            assert!(tokio::time::Instant::now() < deadline, "never learned");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        while low.peer_features(2).is_some() {
            assert!(
                tokio::time::Instant::now() < deadline,
                "stale features kept for a peer that no longer answers Hello"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        // Reconnected (silently) and still not trusted.
        tokio::time::sleep(Duration::from_millis(500)).await;
        assert_eq!(low.peer_features(2), None);
        low.forget_peer(2);
    }

    type Rx = (
        mpsc::Receiver<(NodeId, PeerMsg)>,
        mpsc::Receiver<(NodeId, PeerMsg)>,
        mpsc::UnboundedReceiver<(NodeId, bool)>,
    );

    /// A connected `(dialer 1, acceptor 2)` pair with the given lane sizes.
    async fn pair(ae_cap: usize) -> (Arc<Mesh>, Arc<Mesh>, Rx, Rx) {
        let mk = |id, ae_cap| {
            let (incoming_tx, rx1) = mpsc::channel(64);
            let (ae_tx, rx2) = mpsc::channel(ae_cap);
            let (events_tx, rx3) = mpsc::unbounded_channel();
            (
                Mesh::new(id, incoming_tx, ae_tx, events_tx, None, None),
                (rx1, rx2, rx3),
            )
        };
        let (low, low_rx) = mk(1, 64);
        let (high, high_rx) = mk(2, ae_cap);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(high.clone().run_listener(listener));
        low.clone().maintain_peer(2, addr).await;
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        while low.peer_features(2).is_none()
            || high.peer_features(1).is_none()
            || low
                .peer(2)
                .is_none_or(|h| h.ctl.is_none() || h.bulk.is_none())
        {
            assert!(tokio::time::Instant::now() < deadline, "no connection");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        (low, high, low_rx, high_rx)
    }

    fn big_repl(bytes: usize) -> PeerMsg {
        PeerMsg::Repl(marekvs_proto::ReplBatch {
            origin: 1,
            first_seq: 1,
            last_seq: 1,
            ops: vec![marekvs_proto::ReplOp {
                ikey: vec![1, 2, 3],
                value: (0..bytes).map(|i| (i % 253) as u8).collect(),
            }],
            implicit_sub: false,
        })
    }

    /// A message above MAX_FRAME used to be dropped by the writer task after
    /// a `continue` — no error anywhere. It now crosses the mesh intact, on
    /// both connections, as fragments.
    #[tokio::test]
    async fn oversize_message_crosses_the_mesh_on_ctl_and_bulk() {
        let (low, _high, _low_rx, (mut high_in, _high_ae, _ev)) = pair(64).await;
        let msg = big_repl(marekvs_proto::MAX_FRAME + 123_456);
        low.try_send_ctl(2, &msg).expect("ctl send");
        let (from, got) = tokio::time::timeout(Duration::from_secs(20), high_in.recv())
            .await
            .expect("timeout")
            .expect("closed");
        assert_eq!((from, &got), (1, &msg));
        // A normal message right behind it still arrives, in order.
        low.try_send_ctl(2, &PeerMsg::AckSeq { origin: 1, seq: 5 })
            .unwrap();
        let (_, next) = high_in.recv().await.unwrap();
        assert_eq!(next, PeerMsg::AckSeq { origin: 1, seq: 5 });
        low.try_send_bulk(2, &msg).await.expect("bulk send");
        let (_, got) = tokio::time::timeout(Duration::from_secs(20), high_in.recv())
            .await
            .expect("timeout")
            .expect("closed");
        assert_eq!(got, msg);
    }

    /// Toward a peer that never announced fragment support an oversize
    /// message must fail AT THE SENDER, not vanish in the writer.
    #[tokio::test]
    async fn oversize_message_to_old_peer_is_an_error_not_a_silent_drop() {
        let m = mesh();
        let (tx, mut rx) = mpsc::channel(4);
        m.peers.write().insert(
            7,
            PeerHandle {
                ctl: Some(tx.clone()),
                bulk: Some(tx),
            },
        );
        m.note_peer_caps(7, 2, features::ALL & !features::FRAGMENT);
        let msg = big_repl(marekvs_proto::MAX_FRAME + 1);
        assert!(matches!(
            m.try_send_ctl(7, &msg),
            Err(SendError::Unsupported)
        ));
        assert!(!m.send_ctl(7, msg.clone()));
        assert!(matches!(
            m.try_send_bulk(7, &msg).await,
            Err(SendError::Unsupported)
        ));
        assert!(rx.try_recv().is_err(), "nothing may be queued");
        // With the capability announced, an ordinary message still queues.
        m.note_peer_caps(7, 2, features::ALL);
        assert!(m.try_send_ctl(7, &big_repl(1024)).is_ok());
    }

    /// chaos freeze_thaw: a node frozen past the idle timeout accepts, on
    /// thaw, every connection its peer dialed and then abandoned meanwhile.
    /// An abandoned one that registers AFTER the live one takes the slot,
    /// dies, and clears it. Before the fix this side then had no connection
    /// to the peer while the peer kept its healthy one and never redialed, so
    /// nothing could be sent to it again. Now the superseded (live)
    /// connection is closed, the peer redials, and traffic flows.
    #[tokio::test]
    async fn abandoned_connection_registered_last_does_not_orphan_the_peer() {
        let mk = |id| {
            let (incoming_tx, rx1) = mpsc::channel(64);
            let (ae_tx, rx2) = mpsc::channel(64);
            let (events_tx, rx3) = mpsc::unbounded_channel();
            (
                Mesh::with_secret(id, incoming_tx, ae_tx, events_tx, None, None, None),
                (rx1, rx2, rx3),
            )
        };
        let (low, (mut low_in, _low_ae, _low_ev)) = mk(1);
        let (high, _keep_high) = mk(2);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(high.clone().run_listener(listener));
        low.clone().maintain_peer(2, addr).await;

        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        while !high.connected_peers().contains(&1) || !low.connected_peers().contains(&2) {
            assert!(tokio::time::Instant::now() < deadline, "never connected");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }

        // The abandoned dial: a Hello from "node 1" on a fresh ctl connection,
        // registered after the live one, then gone.
        let mut dead = TcpStream::connect(addr).await.unwrap();
        let hello = encode(&PeerMsg::Hello {
            node: 1,
            kind: ConnKind::Ctl,
            proto: marekvs_proto::PROTO_VERSION,
            features: features::ALL,
        })
        .unwrap();
        dead.write_all(&hello).await.unwrap();
        // Wait until it holds the slot, then let it die.
        let before = high.live.lock().get(&(1, true)).map(|(id, _)| *id);
        while high.live.lock().get(&(1, true)).map(|(id, _)| *id) == before {
            assert!(
                tokio::time::Instant::now() < deadline,
                "abandoned conn never registered"
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        drop(dead);

        // Node 2 must be able to reach node 1 again, and node 1 must get it.
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        let mut seq = 0u64;
        loop {
            assert!(
                tokio::time::Instant::now() < deadline,
                "node 2 never reached node 1 again (connected: {:?})",
                high.connected_peers()
            );
            seq += 1;
            let _ = high.try_send_ctl(1, &PeerMsg::AckSeq { origin: 2, seq });
            match tokio::time::timeout(Duration::from_millis(100), low_in.recv()).await {
                Ok(Some((2, PeerMsg::AckSeq { .. }))) => break,
                Ok(Some(_)) | Err(_) => {}
                Ok(None) => panic!("incoming lane closed"),
            }
        }
    }

    /// A pinned bulk stream must not follow the peer to a new connection.
    #[tokio::test]
    async fn bulk_stream_dies_with_its_connection() {
        let m = mesh();
        let (tx, rx) = mpsc::channel(4);
        m.peers.write().insert(
            7,
            PeerHandle {
                ctl: None,
                bulk: Some(tx),
            },
        );
        m.note_peer_caps(7, 2, features::ALL);
        let stream = m.bulk_stream(7).unwrap();
        stream
            .send(&PeerMsg::AckSeq { origin: 1, seq: 1 })
            .await
            .unwrap();
        // The connection dies (writer aborted: receiver dropped) and a
        // reconnect installs a fresh queue under the same peer id.
        drop(rx);
        let (tx2, mut rx2) = mpsc::channel(4);
        m.peers.write().get_mut(&7).unwrap().bulk = Some(tx2);
        assert!(matches!(
            stream.send(&PeerMsg::AckSeq { origin: 1, seq: 2 }).await,
            Err(SendError::Closed)
        ));
        assert!(
            rx2.try_recv().is_err(),
            "must not leak onto the new connection"
        );
    }

    /// A full heavy lane must not park the connection's reader: Repl/Ack
    /// behind a burst of anti-entropy messages still gets through.
    #[tokio::test]
    async fn full_heavy_lane_does_not_stall_the_latency_lane() {
        let (low, high, _low_rx, (mut high_in, mut high_ae, _ev)) = pair(2).await;
        for pid in 0..200u16 {
            low.send_ctl(2, PeerMsg::MerkleRoot { pid, root: 1 });
        }
        let ack = PeerMsg::AckSeq { origin: 1, seq: 9 };
        // Retry the send: the ctl writer queue itself is bounded.
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        while !low.send_ctl(2, ack.clone()) {
            assert!(tokio::time::Instant::now() < deadline);
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        let (_, got) = tokio::time::timeout(Duration::from_secs(10), high_in.recv())
            .await
            .expect("latency lane stalled behind a full heavy lane")
            .unwrap();
        assert_eq!(got, ack);
        assert!(high.lane_drops.load(Ordering::Relaxed) > 0);
        assert!(high_ae.try_recv().is_ok(), "the lane keeps what fits");
    }

    fn secured(id: NodeId, secret: Option<&str>) -> (Arc<Mesh>, Rx) {
        let (incoming_tx, rx1) = mpsc::channel(64);
        let (ae_tx, rx2) = mpsc::channel(64);
        let (events_tx, rx3) = mpsc::unbounded_channel();
        (
            Mesh::with_secret(
                id,
                incoming_tx,
                ae_tx,
                events_tx,
                None,
                None,
                secret.and_then(|s| ClusterSecret::new(s.as_bytes())),
            ),
            (rx1, rx2, rx3),
        )
    }

    /// Node 1 dials node 2 (listening) with the given secrets.
    async fn dial_pair(
        low: Option<&str>,
        high: Option<&str>,
    ) -> (Arc<Mesh>, Arc<Mesh>, Rx, Rx, SocketAddr) {
        let (low, low_rx) = secured(1, low);
        let (high, high_rx) = secured(2, high);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(high.clone().run_listener(listener));
        low.clone().maintain_peer(2, addr).await;
        (low, high, low_rx, high_rx, addr)
    }

    /// Matching secrets: both connections authenticate, capabilities are
    /// learned on both sides, and traffic flows both ways.
    #[tokio::test]
    async fn matching_secrets_authenticate_and_traffic_flows() {
        let (low, high, mut low_rx, mut high_rx, _) =
            dial_pair(Some("s3cret"), Some("s3cret")).await;
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        while low
            .peer(2)
            .is_none_or(|h| h.ctl.is_none() || h.bulk.is_none())
            || high
                .peer(1)
                .is_none_or(|h| h.ctl.is_none() || h.bulk.is_none())
            || low.peer_features(2).is_none()
            || high.peer_features(1).is_none()
        {
            assert!(tokio::time::Instant::now() < deadline, "never connected");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let ack = PeerMsg::AckSeq { origin: 1, seq: 3 };
        assert!(low.send_ctl(2, ack.clone()));
        assert_eq!(high_rx.0.recv().await.unwrap(), (1, ack.clone()));
        assert!(high.send_ctl(1, ack.clone()));
        assert_eq!(low_rx.0.recv().await.unwrap(), (2, ack));
        assert_eq!(low.auth_failures.load(Ordering::Relaxed), 0);
        assert_eq!(high.auth_failures.load(Ordering::Relaxed), 0);
    }

    /// A different secret, or none on either side, must never produce a
    /// registered connection.
    #[tokio::test]
    async fn mismatched_or_missing_secrets_never_connect() {
        for (low, high) in [
            (Some("right"), Some("wrong")),
            (Some("right"), None),
            (None, Some("right")),
        ] {
            let (lo, hi, _lrx, mut hrx, _) = dial_pair(low, high).await;
            tokio::time::sleep(Duration::from_millis(700)).await;
            assert!(lo.peer(2).is_none(), "dialer registered ({low:?},{high:?})");
            assert!(
                hi.peer(1).is_none(),
                "acceptor registered ({low:?},{high:?})"
            );
            // A secured side records nothing about a peer that failed to
            // authenticate (an open node trusts whoever says Hello).
            if low.is_some() {
                assert_eq!(lo.peer_features(2), None, "({low:?},{high:?})");
            }
            if high.is_some() {
                assert_eq!(hi.peer_features(1), None, "({low:?},{high:?})");
            }
            assert!(hrx.0.try_recv().is_err() && hrx.1.try_recv().is_err());
        }
    }

    /// The attack: a stranger says `Hello` as node 1 and injects a write.
    /// With a secret configured, nothing may reach the engine and the
    /// claimed identity must not be registered.
    #[tokio::test]
    async fn unauthenticated_hello_cannot_inject_messages() {
        let (high, mut high_rx) = secured(2, Some("s3cret"));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(high.clone().run_listener(listener));

        let mut sock = TcpStream::connect(addr).await.unwrap();
        let mut bytes = encode(&PeerMsg::Hello {
            node: 1,
            kind: ConnKind::Ctl,
            proto: marekvs_proto::PROTO_VERSION,
            features: marekvs_proto::features::ALL,
        })
        .unwrap();
        bytes.extend(encode(&big_repl(64)).unwrap());
        sock.write_all(&bytes).await.unwrap();
        // The acceptor closes on us without registering anything.
        let mut sink = Vec::new();
        let _ = tokio::time::timeout(Duration::from_secs(15), sock.read_to_end(&mut sink)).await;
        assert!(high.peer(1).is_none());
        assert_eq!(
            high.peer_features(1),
            None,
            "caps of an unauthenticated peer"
        );
        assert!(
            high_rx.0.try_recv().is_err(),
            "injected message reached the engine"
        );
        assert!(high.auth_failures.load(Ordering::Relaxed) >= 1);
    }

    /// A stranger must not be able to make us buffer a huge first frame.
    #[tokio::test]
    async fn oversized_first_frame_is_refused_without_buffering_it() {
        let (high, _rx) = secured(2, None);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(high.clone().run_listener(listener));
        let mut sock = TcpStream::connect(addr).await.unwrap();
        sock.write_all(&(5_000_000u32).to_le_bytes()).await.unwrap();
        let mut sink = Vec::new();
        let r = tokio::time::timeout(Duration::from_secs(5), sock.read_to_end(&mut sink)).await;
        assert!(r.is_ok(), "connection should be closed promptly");
    }

    /// Forgetting is per-peer: it must not disturb other peers' dial state.
    #[tokio::test]
    async fn forget_peer_is_scoped_to_one_peer() {
        let m = mesh();
        m.forget_peer(3);
        m.forget_peer(9);
        assert_eq!(m.forgotten_peers(), vec![3, 9]);
        assert!(!m.dropped(4));
    }
}
