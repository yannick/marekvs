//! marekvs-repl — asynchronous replication (design/04) and anti-entropy
//! (design/05): commit-hook → ring → per-peer fan-out, interest-based
//! read-through with leases, Merkle repair, partition bootstrap.

pub mod ae;
pub mod auth;
pub mod mesh;
mod repair_delay;
pub mod ring;
pub mod seed;
mod seed_join;

use std::collections::{HashMap, HashSet, VecDeque};
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use marekvs_cluster::{Cluster, NodePhase};
use marekvs_core::envelope::Envelope;
use marekvs_core::ikey::{self, Pid};
use marekvs_core::NodeId;
use marekvs_engine::store::{self, disk_min_avail_bytes, disk_water_marks, Store};
use marekvs_engine::{
    BudgetErr, BudgetGrant, BudgetPeer, Engine, ForwardErr, GroupRouter, ReadThrough,
};
use marekvs_proto::{BudgetErrKind, BudgetGrantWire, BudgetTokenId, PeerMsg, ReplBatch, ReplOp};
use mesh::Mesh;
use parking_lot::Mutex;
use ring::Ring;
use tokio::net::TcpListener;
use tokio::sync::{mpsc, oneshot};

pub const INTEREST_LEASE: Duration = Duration::from_secs(60);
pub const FETCH_TIMEOUT: Duration = Duration::from_millis(300);
pub const AE_ROUND: Duration = Duration::from_secs(5);
const BATCH_MAX_OPS: usize = 256;
/// Payload-byte cap per ReplBatch, comfortably under proto MAX_FRAME (8 MiB):
/// oversized frames fail encode in the writer task and are dropped silently.
const BATCH_MAX_BYTES: usize = 1024 * 1024;

/// Records per bootstrap chunk. A chunk is ALSO cut at `BATCH_MAX_BYTES`
/// (a record that would cross it opens the next chunk): a count-only bound let 256
/// large records exceed MAX_FRAME, and the frame vanished.
const BOOTSTRAP_CHUNK_OPS: usize = 256;

/// Default of [`bootstrap_max_streams`].
const BOOTSTRAP_MAX_STREAMS_DEFAULT: usize = 8;

/// Partition streams (and seed-sync serves) a donor runs concurrently. Each
/// is its own task; the rest wait for a slot instead of occupying the AE lane.
/// Streams read their partition on the shard in bounded chunks and pin no read
/// view, so this limit is independent of `MAREKVS_READ_VIEW_MAX_LIVE`.
/// `MAREKVS_BOOTSTRAP_MAX_STREAMS`.
fn bootstrap_max_streams() -> usize {
    static V: OnceLock<usize> = OnceLock::new();
    *V.get_or_init(|| {
        std::env::var("MAREKVS_BOOTSTRAP_MAX_STREAMS")
            .ok()
            .and_then(|v| v.parse::<usize>().ok())
            .filter(|&n| n > 0)
            .unwrap_or(BOOTSTRAP_MAX_STREAMS_DEFAULT)
    })
}

/// How long the sender lets a replication batch fill after a ring notify
/// before it pumps (a full batch is sent at once). `MAREKVS_REPL_LINGER_US`,
/// default 2000 µs, `0` = pump on every notify.
fn repl_linger() -> Duration {
    static V: OnceLock<Duration> = OnceLock::new();
    *V.get_or_init(|| {
        Duration::from_micros(
            std::env::var("MAREKVS_REPL_LINGER_US")
                .ok()
                .and_then(|v| v.parse::<u64>().ok())
                .unwrap_or(2000),
        )
    })
}

/// Idle pump tick: retries stalled windows and deferred entries without a
/// new write.
const SENDER_TICK: Duration = Duration::from_millis(50);

/// Resolution of tokio's timer wheel.
const TIMER_TICK: Duration = Duration::from_millis(1);

/// Wait until `full()` holds (re-checked on every ring notify) or `linger`
/// has passed, whichever comes first. `0` returns at once.
async fn linger_until(ring: &Ring, linger: Duration, full: impl Fn() -> bool) {
    if linger.is_zero() {
        return;
    }
    // tokio timers fire on a 1 ms tick and round a deadline UP to the next
    // one, so a timer armed at the deadline itself waits up to a tick longer
    // than the linger. Arm it a tick early: the wait is then at most the
    // linger plus the OS wake latency (measured on macOS: a 2 ms linger waits
    // 2.5 ms p50 this way, 3.8 ms when armed at the deadline).
    let now = tokio::time::Instant::now();
    let deadline = (now + linger)
        .checked_sub(TIMER_TICK)
        .filter(|d| *d > now)
        .unwrap_or(now + linger);
    loop {
        // Registered before the check: a push between check and await wakes it.
        let notified = ring.notify.notified();
        let mut notified = std::pin::pin!(notified);
        notified.as_mut().enable();
        if full() {
            return;
        }
        tokio::select! {
            _ = notified => {}
            _ = tokio::time::sleep_until(deadline) => return,
        }
    }
}

/// Split `ops` into messages of at most `max_bytes` payload each. A single
/// record above the bound travels alone (the mesh fragments it); it is never
/// merged into a batch that would then exceed what one frame can carry.
fn split_ops_by_bytes(ops: Vec<ReplOp>, max_bytes: usize) -> Vec<Vec<ReplOp>> {
    let mut out: Vec<Vec<ReplOp>> = Vec::new();
    let mut cur: Vec<ReplOp> = Vec::new();
    let mut cur_bytes = 0usize;
    for op in ops {
        let n = op.ikey.len() + op.value.len();
        if !cur.is_empty() && cur_bytes + n > max_bytes {
            out.push(std::mem::take(&mut cur));
            cur_bytes = 0;
        }
        cur_bytes += n;
        cur.push(op);
    }
    if !cur.is_empty() {
        out.push(cur);
    }
    out
}
/// Seq-space jump applied on restart: must exceed ops accepted between two
/// high-water persists (1s apart) with generous margin.
const RING_SEQ_RESTART_JUMP: u64 = 1_000_000;

type InterestMap = HashMap<Pid, HashMap<Vec<u8>, HashMap<NodeId, Instant>>>;

/// Hard cap on interest-map entries. Design/04 defaults table: 1 M.
fn interest_max_entries() -> usize {
    static V: OnceLock<usize> = OnceLock::new();
    *V.get_or_init(|| {
        std::env::var("MAREKVS_INTEREST_MAX_ENTRIES")
            .ok()
            .and_then(|v| v.parse::<usize>().ok())
            .filter(|&v| v > 0)
            .unwrap_or(1_000_000)
    })
}

/// The interest map behind a strict mutation API so the live (pid, key,
/// node) leaf count can never drift — the count enforces the hard cap that
/// keeps a redis-cli scanning unique keys through non-home nodes from
/// inflating this table without limit (an OOM you can cause from a client).
///
/// Policy at cap: REJECT new registrations, always allow refreshing an
/// existing leaf. Rejection is correct in the AP model: the subscriber's
/// 60 s lease already bounds staleness and interest pushes only shrink it —
/// a rejected registration degrades that key to worst-case-lease staleness
/// with zero memory growth. (Evict-oldest would need an order structure
/// that is itself unbounded under the scan-storm being defended against.)
struct Interest {
    map: InterestMap,
    total: usize,
    max: usize,
}

impl Interest {
    fn new(max: usize) -> Interest {
        Interest {
            map: HashMap::new(),
            total: 0,
            max,
        }
    }

    /// Register or refresh a lease; false = at cap, registration rejected.
    fn register(&mut self, pid: Pid, userkey: &[u8], node: NodeId, exp: Instant) -> bool {
        if let Some(slot) = self
            .map
            .get_mut(&pid)
            .and_then(|keys| keys.get_mut(userkey))
            .and_then(|subs| subs.get_mut(&node))
        {
            *slot = exp; // refresh never grows the map
            return true;
        }
        if self.total >= self.max {
            return false;
        }
        self.map
            .entry(pid)
            .or_default()
            .entry(userkey.to_vec())
            .or_default()
            .insert(node, exp);
        self.total += 1;
        true
    }

    fn subs(&self, pid: Pid, userkey: &[u8]) -> Option<&HashMap<NodeId, Instant>> {
        self.map.get(&pid).and_then(|keys| keys.get(userkey))
    }

    /// Drop every lease held by `node` (its connection died).
    fn remove_peer(&mut self, node: NodeId) {
        let total = &mut self.total;
        self.map.retain(|_, keys| {
            keys.retain(|_, subs| {
                if subs.remove(&node).is_some() {
                    *total -= 1;
                }
                !subs.is_empty()
            });
            !keys.is_empty()
        });
    }

    /// Drop expired leases (called once per AE round).
    fn gc(&mut self, now: Instant) {
        let total = &mut self.total;
        self.map.retain(|_, keys| {
            keys.retain(|_, subs| {
                subs.retain(|_, exp| {
                    let live = *exp > now;
                    if !live {
                        *total -= 1;
                    }
                    live
                });
                !subs.is_empty()
            });
            !keys.is_empty()
        });
    }
}

/// Warn (once per stall) after a peer's window has been full this long.
const STALL_WARN: Duration = Duration::from_secs(5);

/// Re-request a pending bootstrap with no chunk progress after this long.
const BOOTSTRAP_RETRY: Duration = Duration::from_secs(5);
/// An all-Joining cohort (nobody Active anywhere) is treated as a cluster
/// cold start once this much time has passed since ReplEngine start — there
/// is no data to pull, everyone may flip Active. Distinguishes cold start
/// from "gossip has not yet delivered the peers' Active state".
const COLD_START_SETTLE: Duration = Duration::from_secs(6);
/// Meta key holding the pids with unfinished bootstraps (u16 BE, packed).
/// Survives a crash mid-bootstrap: those pids are re-requested at boot even
/// though locally non-empty (chunks are merge-idempotent).
const JOIN_PENDING_KEY: &[u8] = b"join:pending";
/// Meta key: wall-ms heartbeat proving this node was recently alive.
/// Written only while Active/Leaving — a crash mid-rejoin must keep
/// measuring downtime from the PRE-death timestamp or the restart would
/// skip the rejoin.
const ALIVE_LAST_KEY: &[u8] = b"alive:last";
/// Meta key: the replication ring's persisted high-water sequence.
const RING_HW_KEY: &[u8] = b"ring:hw";

/// gc_grace pull-only rejoin (assessment Tier-1 #3, Cassandra's oldest
/// rule): a node down longer than gc_grace may hold live records whose
/// delete-tombstones were already purged cluster-wide. Rejoining as an
/// authority would resurrect those deletes. Instead the node stays Joining
/// (via the join gate), pull-syncs each home partition against a healthy
/// owner through the ordinary Merkle machinery, and DROPS the stale extras
/// only it holds (the sync source's RequestKeys enumerates exactly those)
/// rather than serving them. Completion = MerkleRootMatch per partition.
struct RejoinState {
    active: bool,
    /// Why the node is quarantined. `Seed`: started from a checkpoint (plan
    /// 02); it shares the quarantine (no stranded-record AE, never serves
    /// `RequestKeys`, no cold purge) but not the Merkle driver — seed sync
    /// (`seed_join`) verifies its partitions instead.
    mode: RejoinMode,
    /// Scope resolved (requires a view with ≥1 Active other member).
    scoped: bool,
    unsynced: HashSet<Pid>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RejoinMode {
    /// Down longer than gc_grace.
    Outage,
    /// Started from a checkpoint.
    Seed,
}

/// Rollback repairs for a data directory restored from a backup (plan 01),
/// applied before the ring high-water mark and the liveness heartbeat are
/// read.
///
/// - `ring:hw` rises to at least wall-clock microseconds. The restored value
///   is the backup's; restarting the ring just above it would put this node's
///   sequence space below the cursors its peers still hold from before the
///   failure, and the pump would ship nothing until the sequence passed them.
///   Microseconds are far above any real op count and stay monotonic across
///   repeated restores.
/// - `alive:last` is set to now: every node was restored together
///   (`cluster` mode, the only one so far), so the cohort must not run the
///   gc_grace pull-only rejoin, in which the first node to go Active becomes
///   the sync source and the others drop whatever it lacks. A restore of one
///   node into a live cluster needs the opposite (plan 02's seed mode).
///
/// Idempotent: the marker stays until the node has finished joining, and a
/// restart before then applies the same repairs again.
async fn apply_restore_repairs(store: &Arc<Store>) {
    let Some(marker) = store.restored.clone() else {
        return;
    };
    let result = store
        .run(
            0,
            move |ctx| -> Result<(u64, u64, u64), ondadb::OndaError> {
                let restored_hw = match ctx.db.get(&ctx.meta, RING_HW_KEY) {
                    Ok(v) if v.len() == 8 => u64::from_be_bytes(v.as_slice().try_into().unwrap()),
                    _ => 0,
                };
                let now = store::now_ms();
                let hw = restored_hw.max(now.saturating_mul(1000));
                ctx.db
                    .put(&ctx.meta, RING_HW_KEY, &hw.to_be_bytes(), Duration::ZERO)?;
                ctx.db.put(
                    &ctx.meta,
                    ALIVE_LAST_KEY,
                    &now.to_be_bytes(),
                    Duration::ZERO,
                )?;
                Ok((restored_hw, hw, now))
            },
        )
        .await;
    // Durable before anything is replicated from the new sequence space.
    // Synced off the shard thread (see the alive:last heartbeat).
    let db = store.db.clone();
    let synced = tokio::task::spawn_blocking(move || db.sync_wal()).await;
    match (result, synced) {
        (Ok((from, to, alive)), Ok(Ok(()))) => tracing::warn!(
            generation = marker.generation,
            mode = marker.mode.as_str(),
            ring_hw_restored = from,
            ring_hw = to,
            alive_last = alive,
            "applied restore repairs"
        ),
        (r, s) => panic!(
            "cannot apply the restore repairs to the meta family ({r:?}, {s:?}); refusing \
             to start replication from a rolled-back sequence space"
        ),
    }
}

/// Join-gate state (design/06 §Join): a node holds phase Joining — invisible
/// to HRW placement, /ready 503, RESP not yet listening — until every
/// future-owned partition is bootstrapped, instead of the v1 fixed 2 s sleep
/// that let scale-ups serve empty reads cluster-wide.
#[derive(Default)]
struct JoinGate {
    /// pid → (last BootstrapReq send time, re-request attempts). Attempts
    /// drive exponential backoff: a donor streams its request queue
    /// SEQUENTIALLY, so "no chunk yet" usually means "still queued", not
    /// "lost" — naive fixed-interval retries were measured re-streaming
    /// every partition ~6x during a 100k-key join.
    bootstrap_pending: HashMap<Pid, (Instant, u32)>,
    bootstrap_done: HashSet<Pid>,
    /// pid → last BootstrapChunk arrival (progress signal for retries).
    last_chunk_at: HashMap<Pid, Instant>,
    /// Unfinished bootstraps from a previous incarnation (JOIN_PENDING_KEY):
    /// re-requested even though locally non-empty.
    resume_pids: HashSet<Pid>,
    /// Monotonic count of BootstrapChunks applied; retry sweeps compare it
    /// to `last_sweep_applied` — ANY forward progress defers re-requests.
    /// (Wall-clock staleness checks failed here: duplicate streams flooded
    /// the apply queue, made progress LOOK stale, and re-requested more.)
    chunks_applied: u64,
    last_sweep_applied: u64,
    /// Partitions the gc_grace rejoin still has to full-sync (item #3);
    /// holds the gate exactly like pending bootstraps.
    rejoin_pending: HashSet<Pid>,
    /// A bootstrap sweep completed against a view containing ≥1 Active other
    /// member — required before the gate may open in a populated cluster
    /// (closes the race where the gate is polled before the first sweep).
    swept_active_view: bool,
}

/// Pure gate predicate (unit-tested):
/// - seed mode (plan 02) holds the gate until it has ended: verified every
///   partition the node will own, or dropped the unverified ones — whatever
///   the view, so a seeded node never serves its checkpoint unverified, even
///   as a sole survivor
/// - anything pending (bootstrap or rejoin) → not ready
/// - a rejoin that has not resolved its scope yet holds the gate whenever
///   Active others exist (the scope may still turn out non-empty); with no
///   Active others the sole-survivor rules below apply
/// - Active others exist → ready only after a sweep against such a view
/// - only Joining others exist → cold start, ready after the settle window
/// - alone → ready
#[allow(clippy::too_many_arguments)] // one predicate over the whole gate state
fn join_ready(
    seed_active: bool,
    pending: usize,
    rejoin: usize,
    rejoin_unscoped: bool,
    swept_active_view: bool,
    active_others: bool,
    any_others: bool,
    cold_settled: bool,
) -> bool {
    if seed_active || pending > 0 || rejoin > 0 {
        return false;
    }
    if active_others {
        return swept_active_view && !rejoin_unscoped;
    }
    if any_others {
        return cold_settled;
    }
    true
}

/// Compaction-debt write-stop thresholds in bytes: (high, low), with the same
/// hysteresis as [`disk_water_marks`] so the guard cannot flap.
///
/// Both sit **below** ondaDB's `hard_pending_compaction_bytes` (default 8 GiB)
/// on purpose. Reaching that ceiling is not an error — it is ondaDB blocking
/// the commit until a compaction finishes — but the block happens on a shard
/// thread and so stalls every key on that shard behind it, with no timeout
/// anywhere in `Store::run`. Refusing the write one step earlier turns an
/// unbounded, unexplained stall into a MISCONF the client can retry and an
/// operator can see. `0` for high disables the guard, leaving ondaDB's own
/// pacing as the only backpressure.
fn compaction_debt_water_marks() -> (u64, u64) {
    static V: OnceLock<(u64, u64)> = OnceLock::new();
    *V.get_or_init(|| {
        let bytes = |name: &str| std::env::var(name).ok().and_then(|v| v.parse::<u64>().ok());
        resolve_debt_water_marks(
            bytes("MAREKVS_COMPACTION_DEBT_HIGH_BYTES"),
            bytes("MAREKVS_COMPACTION_DEBT_LOW_BYTES"),
        )
    })
}

/// The rule behind [`compaction_debt_water_marks`], split out so the clamp is
/// testable without the process environment. Defaults are 6 GiB / 4 GiB.
fn resolve_debt_water_marks(high: Option<u64>, low: Option<u64>) -> (u64, u64) {
    let high = high.unwrap_or(6 << 30);
    if high == 0 {
        return (0, 0); // guard disabled
    }
    // Resume well below the stop so a single compaction completing cannot flap
    // the guard. Clamped under `high` however it is configured: a low-water set
    // at or above high-water would release the guard on the very tick that
    // engaged it, which reads as "the guard is working" while it does nothing.
    (high, low.unwrap_or(4 << 30).min(high - 1))
}

/// Messages taken off an incoming lane at once, so that a peer's bucket
/// messages for one partition can be answered together.
const INCOMING_BATCH: usize = 256;

/// One incoming message, or a run of bucket messages answered by one scan.
#[derive(Debug)]
enum Incoming {
    Msg(PeerMsg),
    /// `BucketKeys` of one partition.
    Keys {
        pid: Pid,
        no_backfill: bool,
        buckets: Vec<(u8, Vec<ae::BucketEntry>)>,
    },
    /// `RequestKeys` of one partition.
    Request {
        pid: Pid,
        buckets: Vec<(u8, Vec<u64>)>,
    },
}

/// Drain `batch`, joining each peer's consecutive `BucketKeys` (and
/// `RequestKeys`) for one partition. A peer sends one message per differing
/// bucket, and each used to cost a scan of the whole partition: up to 256 scans
/// to repair one partition, every round for a partition under steady writes.
///
/// A peer's own messages keep their order; only messages of other peers may be
/// overtaken, and the lanes promise nothing across peers.
fn coalesce_buckets(batch: &mut Vec<(NodeId, PeerMsg)>) -> Vec<(NodeId, Incoming)> {
    let mut out: Vec<(NodeId, Incoming)> = Vec::with_capacity(batch.len());
    let mut last: HashMap<NodeId, usize> = HashMap::new();
    for (peer, msg) in batch.drain(..) {
        let prev = last.get(&peer).map(|i| &mut out[*i].1);
        let next = match (msg, prev) {
            (
                PeerMsg::BucketKeys {
                    pid,
                    bucket,
                    entries,
                    no_backfill,
                },
                Some(Incoming::Keys {
                    pid: p,
                    no_backfill: n,
                    buckets,
                }),
            ) if *p == pid && *n == no_backfill => {
                buckets.push((bucket, entries));
                continue;
            }
            (
                PeerMsg::RequestKeys {
                    pid,
                    bucket,
                    ikey_hashes,
                },
                Some(Incoming::Request { pid: p, buckets }),
            ) if *p == pid => {
                buckets.push((bucket, ikey_hashes));
                continue;
            }
            (
                PeerMsg::BucketKeys {
                    pid,
                    bucket,
                    entries,
                    no_backfill,
                },
                _,
            ) => Incoming::Keys {
                pid,
                no_backfill,
                buckets: vec![(bucket, entries)],
            },
            (
                PeerMsg::RequestKeys {
                    pid,
                    bucket,
                    ikey_hashes,
                },
                _,
            ) => Incoming::Request {
                pid,
                buckets: vec![(bucket, ikey_hashes)],
            },
            (msg, _) => Incoming::Msg(msg),
        };
        last.insert(peer, out.len());
        out.push((peer, next));
    }
    out
}

/// Refresh even clean cached AE roots this often: ondadb's TTL backstop
/// purges expired records/tombstones WITHOUT a commit hook, so a purely
/// dirty-driven cache could hold a stale root forever on a quiescent pid.
const AE_ROOT_CACHE_TTL: Duration = Duration::from_secs(600);

/// Cap on owned pids probed per AE round (0 = all): bounds per-round CPU/IO
/// on huge ownership sets; a rotating cursor still covers everything.
fn ae_partitions_per_round() -> usize {
    static V: OnceLock<usize> = OnceLock::new();
    *V.get_or_init(|| {
        std::env::var("MAREKVS_AE_PARTITIONS_PER_ROUND")
            .ok()
            .and_then(|v| v.parse::<usize>().ok())
            .unwrap_or(0)
    })
}

/// Bootstrap stream pacing in bytes/s (design/06 defaults table: 64 MiB/s);
/// MAREKVS_BOOTSTRAP_RATE_MB, 0 = unlimited.
fn bootstrap_rate_bytes_per_sec() -> u64 {
    static V: OnceLock<u64> = OnceLock::new();
    *V.get_or_init(|| {
        std::env::var("MAREKVS_BOOTSTRAP_RATE_MB")
            .ok()
            .and_then(|v| v.parse::<u64>().ok())
            .unwrap_or(64)
            .saturating_mul(1024 * 1024)
    })
}

// ---------------------------------------------------------------------------
// cold purge after ownership loss (T2-9)
// ---------------------------------------------------------------------------

/// `meta` key holding the ms timestamp at which this node stopped owning `pid`.
pub(crate) fn cold_marker_key(pid: Pid) -> Vec<u8> {
    format!("cold:{pid}").into_bytes()
}

/// `meta` key counting clean stranded-AE exchanges for `pid` since the marker.
fn cold_ae_key(pid: Pid) -> Vec<u8> {
    format!("cold_ae:{pid}").into_bytes()
}

/// Nonces contain a fresh OS-random boot identifier and an incrementing
/// sequence. No timestamp, reset generation, or restarted connection can
/// accidentally turn a delayed response into proof for a newer request.
#[derive(Clone, Copy, Debug)]
struct PendingColdProof {
    peer: NodeId,
    nonce: [u8; 24],
    root: u64,
    generation: u64,
    view_epoch: u64,
}
struct ColdProofRequests {
    boot: Option<[u8; 16]>,
    sequence: u64,
    pending: HashMap<Pid, PendingColdProof>,
}
impl ColdProofRequests {
    fn new() -> Self {
        use std::io::Read;
        let mut boot = [0u8; 16];
        let random =
            std::fs::File::open("/dev/urandom").and_then(|mut file| file.read_exact(&mut boot));
        if let Err(error) = &random {
            tracing::warn!(%error, "cold proof disabled: cannot obtain unique boot nonce");
        }
        Self {
            boot: random.ok().map(|_| boot),
            sequence: 0,
            pending: HashMap::new(),
        }
    }
    fn issue(
        &mut self,
        pid: Pid,
        peer: NodeId,
        root: u64,
        generation: u64,
        view_epoch: u64,
    ) -> Option<[u8; 24]> {
        let boot = self.boot?;
        self.sequence = self.sequence.checked_add(1)?;
        let mut nonce = [0u8; 24];
        nonce[..16].copy_from_slice(&boot);
        nonce[16..].copy_from_slice(&self.sequence.to_be_bytes());
        self.pending.insert(
            pid,
            PendingColdProof {
                peer,
                nonce,
                root,
                generation,
                view_epoch,
            },
        );
        Some(nonce)
    }
    fn take(&mut self, pid: Pid, peer: NodeId, nonce: [u8; 24]) -> Option<PendingColdProof> {
        if !self
            .pending
            .get(&pid)
            .is_some_and(|pending| pending.peer == peer && pending.nonce == nonce)
        {
            return None;
        }
        self.pending.remove(&pid)
    }
}
fn supports_cold_proof(features: Option<u32>) -> bool {
    features.is_some_and(|bits| bits & marekvs_proto::features::COLD_PROOF != 0)
}
fn valid_message_partition(msg: &PeerMsg) -> bool {
    let pid = match msg {
        PeerMsg::InterestRenew { pid, .. }
        | PeerMsg::MerkleRoot { pid, .. }
        | PeerMsg::MerkleRootMatch { pid }
        | PeerMsg::MerkleBuckets { pid, .. }
        | PeerMsg::BucketKeys { pid, .. }
        | PeerMsg::RepairOps { pid, .. }
        | PeerMsg::RequestKeys { pid, .. }
        | PeerMsg::BootstrapReq { pid }
        | PeerMsg::BootstrapChunk { pid, .. }
        | PeerMsg::BootstrapDone { pid, .. }
        | PeerMsg::ColdProofRequest { pid, .. }
        | PeerMsg::ColdProofResponse { pid, .. }
        | PeerMsg::SeedSyncReq { pid, .. }
        | PeerMsg::SeedDigests { pid, .. }
        | PeerMsg::SeedRangeReq { pid, .. }
        | PeerMsg::SeedRangeData { pid, .. }
        | PeerMsg::SeedSyncAbort { pid, .. } => *pid,
        _ => return true,
    };
    (pid as usize) < marekvs_core::PARTITIONS as usize
}

/// Runtime-only proof: generations restart at zero, so clean rounds must not
/// survive restart. The persisted ownership-loss age is separate.
#[derive(Debug, Clone, Copy)]
struct ColdEvidence {
    generation: u64,
    view_epoch: u64,
    rounds: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PurgeOutcome {
    Purged,
    Empty,
    StaleEvidence,
    Ineligible,
}

/// Whether `node` is Active **in `view`**. Not `Cluster::phase()`: that local
/// mirror flips the moment `set_phase` runs, while the view (and so
/// ownership) catches up only on the next gossip rebuild. A Joining member
/// owns no partition in the view, so in that window every partition the
/// node is bootstrapping still looks un-owned.
fn active_in_view(view: &marekvs_cluster::View, node: NodeId) -> bool {
    view.members
        .iter()
        .any(|m| m.node == node && m.phase == NodePhase::Active)
}

/// Placement half of the cold-purge eligibility check, against one view
/// snapshot. Only a node that is itself Active in the view purges: a
/// Joining node owns nothing in the view (it would see every partition it
/// is bootstrapping as cold), and a Leaving one has nothing to gain. The
/// owners must be a full `n` set, all Active, and must not include `node`.
fn cold_purge_eligible(view: &marekvs_cluster::View, pid: Pid, n: usize, node: NodeId) -> bool {
    if !active_in_view(view, node) {
        return false;
    }
    let owners = view.owners(pid, n);
    !owners.contains(&node)
        && owners.len() >= n
        && owners.iter().all(|owner| active_in_view(view, *owner))
}

#[allow(clippy::too_many_arguments)] // one purge = one fully-specified eligibility check
fn purge_if_eligible(
    ctx: &store::ShardCtx,
    pid: Pid,
    now_ms: u64,
    delay_ms: u64,
    need_rounds: u64,
    view_epoch: u64,
    eligible: bool,
    evidence: Option<&mut ColdEvidence>,
) -> anyhow::Result<PurgeOutcome> {
    if !eligible {
        return Ok(PurgeOutcome::Ineligible);
    }
    let marked = match ctx.db.get(&ctx.meta, &cold_marker_key(pid)) {
        Ok(v) if v.len() == 8 => u64::from_be_bytes(v.as_slice().try_into().unwrap()),
        Ok(_) | Err(ondadb::OndaError::NotFound) => return Ok(PurgeOutcome::Ineligible),
        Err(e) => return Err(e.into()),
    };
    if now_ms.saturating_sub(marked) < delay_ms {
        return Ok(PurgeOutcome::Ineligible);
    }
    // Proving emptiness is safe even without AE evidence; no deletion occurs.
    // Keeping this ahead of proof validation also makes repeated empty checks
    // cheap after a successful purge has correctly cleared its clean rounds.
    if !store::partition_has_data(ctx, pid)? {
        return Ok(PurgeOutcome::Empty);
    }
    let Some(proof) = evidence else {
        return Ok(PurgeOutcome::StaleEvidence);
    };
    if proof.generation != ctx.maintenance.generation(pid) || proof.view_epoch != view_epoch {
        return Ok(PurgeOutcome::StaleEvidence);
    }
    if proof.rounds < need_rounds {
        return Ok(PurgeOutcome::Ineligible);
    }
    store::delete_partition_range(ctx, pid)?;
    proof.rounds = 0;
    Ok(PurgeOutcome::Purged)
}

/// How long a partition must sit un-owned before its data may be purged.
///
/// Generous by default: the data on an ex-owner is exactly what stranded-record
/// AE uses as its last-copy safety net, so the cost of waiting is disk and the
/// cost of being hasty is deleting the only copy of an unshipped write.
fn cold_purge_delay() -> Duration {
    static V: OnceLock<Duration> = OnceLock::new();
    *V.get_or_init(|| {
        Duration::from_secs(
            std::env::var("MAREKVS_COLD_PURGE_SECS")
                .ok()
                .and_then(|v| v.parse::<u64>().ok())
                .filter(|&v| v > 0)
                .unwrap_or(900),
        )
    })
}

/// Clean stranded-AE exchanges required before a cold partition may be purged.
/// Each one is positive evidence that a current owner already holds everything
/// we hold for that pid.
fn cold_purge_clean_rounds() -> u64 {
    static V: OnceLock<u64> = OnceLock::new();
    *V.get_or_init(|| {
        std::env::var("MAREKVS_COLD_PURGE_CLEAN_ROUNDS")
            .ok()
            .and_then(|v| v.parse::<u64>().ok())
            .filter(|&v| v > 0)
            .unwrap_or(3)
    })
}

/// How long a node must be absent from the membership view before its dial
/// loops are torn down (T2-10). Chitchat's own dead-node grace is an hour;
/// this is our shorter, independent timer, kept generous enough that a rolling
/// restart or a brief gossip partition never trips it.
fn mesh_peer_gc_grace() -> Duration {
    static V: OnceLock<Duration> = OnceLock::new();
    *V.get_or_init(|| {
        Duration::from_secs(
            std::env::var("MAREKVS_MESH_PEER_GC_SECS")
                .ok()
                .and_then(|v| v.parse::<u64>().ok())
                .filter(|&v| v > 0)
                .unwrap_or(300),
        )
    })
}

/// Per-peer unacked send window (bytes). Design/05 defaults table: 4 MiB.
fn repl_window_bytes() -> usize {
    static V: OnceLock<usize> = OnceLock::new();
    *V.get_or_init(|| {
        std::env::var("MAREKVS_REPL_WINDOW_BYTES")
            .ok()
            .and_then(|v| v.parse::<usize>().ok())
            .filter(|&v| v > 0)
            .unwrap_or(4 * 1024 * 1024)
    })
}

/// Per-peer replication flow state. The ring is the retransmit buffer:
/// `sent` advances only on a send that actually entered the writer queue,
/// and a full unacked window stalls THIS peer's lane only — the entries
/// stay in the ring and are re-read once acks drain the window. A peer
/// that outruns the ring entirely hits the existing gap→anti-entropy path.
#[derive(Debug)]
struct PeerFlow {
    /// Ring cursor: highest seq shipped to this peer.
    sent: u64,
    /// Highest seq the peer has acked (AckSeq carries ReplBatch.last_seq).
    acked: u64,
    /// (batch last_seq, batch bytes) awaiting ack, oldest first.
    inflight: VecDeque<(u64, usize)>,
    inflight_bytes: usize,
    stalled_since: Option<Instant>,
    stall_warned: bool,
    /// The connection died with sends unacknowledged: they may be lost, until
    /// the peer's ResumeFrom replaces this flow.
    unsure: bool,
}

impl PeerFlow {
    fn at(seq: u64) -> PeerFlow {
        PeerFlow {
            sent: seq,
            acked: seq,
            inflight: VecDeque::new(),
            inflight_bytes: 0,
            stalled_since: None,
            stall_warned: false,
            unsure: false,
        }
    }

    fn window_full(&self, window: usize) -> bool {
        self.inflight_bytes >= window
    }

    /// Everything this peer should get up to `seq` has been applied by it.
    fn delivered(&self, seq: u64) -> bool {
        self.acked >= seq || (self.sent >= seq && self.inflight.is_empty() && !self.unsure)
    }

    fn on_send(&mut self, last_seq: u64, bytes: usize) {
        self.sent = last_seq;
        self.inflight.push_back((last_seq, bytes));
        self.inflight_bytes += bytes;
    }

    fn on_ack(&mut self, seq: u64) {
        // A stale ack from before a ResumeFrom rewind must not run ahead of
        // the rewound cursor.
        let seq = seq.min(self.sent);
        if seq > self.acked {
            self.acked = seq;
        }
        while let Some(&(s, b)) = self.inflight.front() {
            if s <= self.acked {
                self.inflight_bytes -= b;
                self.inflight.pop_front();
            } else {
                break;
            }
        }
        self.stalled_since = None;
        self.stall_warned = false;
    }

    /// Connection died: nothing previously queued can be acked anymore. The
    /// cursor stays — the peer's ResumeFrom on reconnect is authoritative.
    fn clear_inflight(&mut self) {
        self.unsure |= !self.inflight.is_empty();
        self.inflight.clear();
        self.inflight_bytes = 0;
        self.stalled_since = None;
        self.stall_warned = false;
    }
}

pub struct ReplEngine {
    pub store: Arc<Store>,
    pub engine: Arc<Engine>,
    pub cluster: Arc<Cluster>,
    pub mesh: Arc<Mesh>,
    pub ring: Arc<Ring>,
    /// Home side: who is interested in which key (design/04 §Interest).
    interest: Mutex<Interest>,
    /// Subscriber side: freshness leases per user key.
    leases: Mutex<HashMap<Vec<u8>, Instant>>,
    /// In-flight fetch/check requests.
    pending: Mutex<HashMap<u64, oneshot::Sender<PeerMsg>>>,
    next_req: AtomicU64,
    /// Every cluster member has been seen announcing
    /// `features::STREAM_GROUPS` (see [`GroupRouter::writable`]). Sticky: a
    /// member that later becomes unreachable was already upgraded.
    groups_proven: std::sync::atomic::AtomicBool,
    /// Per-peer flow state into OUR ring (cursor + unacked send window;
    /// reset by ResumeFrom).
    flows: Mutex<HashMap<NodeId, PeerFlow>>,
    /// When a peer last skipped ring entries, so that only anti-entropy brings
    /// them (see `replicated_through`).
    last_ring_gap: Mutex<Option<Instant>>,
    /// Join gate: bootstrap/rejoin completion tracking (design/06 §Join).
    gate: Mutex<JoinGate>,
    /// gc_grace pull-only rejoin state (Tier-1 #3).
    rejoin: Mutex<RejoinState>,
    /// Donor-side bootstrap dedup: (peer, pid) → last stream start. A
    /// duplicate BootstrapReq within the window is dropped — retry-happy
    /// joiners cannot amplify streams at the source (measured 9x
    /// re-streaming feedback loops before this existed).
    streams_served: Mutex<HashMap<(NodeId, Pid), Instant>>,
    /// Concurrency cap for [`Self::stream_partition`] tasks.
    stream_slots: Arc<tokio::sync::Semaphore>,
    /// Joiner: seed mode (plan 02); inactive unless the store was seeded.
    seed: Mutex<seed_join::SeedRun>,
    /// Wakes the seed driver early (an attempt finished or failed).
    seed_kick: tokio::sync::Notify,
    /// Donor: seed-sync attempt being served per (peer, pid), for dedup.
    seed_served: Mutex<seed::Served>,
    /// AE root cache: pid → (root, computed_at). Entries are invalidated by
    /// the commit hook's dirty set; quiescent partitions cost NO scan per
    /// round (previously the whole keyspace was re-hashed every ~5 s —
    /// linear I/O in data size, Tier-2 #7).
    ae_roots: Mutex<HashMap<Pid, (u64, u64, Instant)>>,
    cold_evidence: Arc<Mutex<HashMap<Pid, ColdEvidence>>>,
    cold_requests: Arc<Mutex<ColdProofRequests>>,
    /// Pids written since their root was last computed (set by the commit
    /// hook on every committed op, including AE repairs and rejoin drops).
    ae_dirty: Arc<Mutex<HashSet<Pid>>>,
    /// This process is a healthy member returning within gc_grace: skip
    /// bootstrapping locally-empty partitions (see ReplEngine::start).
    returning_member: bool,
    /// Crash-repair delay for partitions gained through a lost owner (see
    /// [`repair_delay`]).
    repair: Mutex<repair_delay::RepairDelays>,
    /// Lock-free mirror of `repair`: partitions not yet repaired after a
    /// gain, which are neither served locally nor offered as a source.
    repair_bits: repair_delay::PidBits,
    repair_cfg: repair_delay::SharedDelayConfig,
    /// Sender linger in µs ([`repl_linger`]); a field so tests can vary it.
    linger_us: AtomicU64,
    started: Instant,
}

impl ReplEngine {
    /// Wire everything and spawn the background tasks. `mesh_listener` is the
    /// bound peer-mesh TCP listener.
    pub async fn start(
        store: Arc<Store>,
        engine: Arc<Engine>,
        cluster: Arc<Cluster>,
        mesh_listener: TcpListener,
        standalone_cfg: bool,
    ) -> Arc<ReplEngine> {
        let (incoming_tx, incoming_rx) = mpsc::channel(8192);
        let (ae_tx, ae_rx) = mpsc::channel(8192);
        let (events_tx, events_rx) = mpsc::unbounded_channel();
        let mesh = Mesh::new(
            store.node_id,
            incoming_tx,
            ae_tx,
            events_tx,
            Some((
                engine.metrics.mesh_input_bytes_total.clone(),
                engine.metrics.mesh_output_bytes_total.clone(),
            )),
            Some(engine.metrics.mesh_conn_timeouts_total.clone()),
        );
        if mesh.auth_enabled() {
            tracing::info!("mesh peer authentication enabled ({})", auth::SECRET_ENV);
        } else {
            tracing::warn!(
                "mesh peer authentication is OFF: any host that can reach the mesh \
                 port can inject writes as any node. Set {} (identical on every node) \
                 and restrict the mesh port with a network policy",
                auth::SECRET_ENV
            );
        }
        // A restored data directory is a rollback: repair the replication
        // state it carries before anything below reads it.
        apply_restore_repairs(&store).await;
        // Seed mode (plan 02): `Store::open` scrubbed `meta` and left
        // `seed:state`. Probe which partitions hold checkpoint data before
        // anything can write.
        let seed_run = {
            let state = store
                .run(0, |ctx| {
                    marekvs_engine::seed::read_state(&ctx.db, &ctx.meta)
                })
                .await;
            match state {
                None => seed_join::SeedRun::inactive(),
                Some(_) if standalone_cfg => {
                    // A configured single node has nobody to verify against:
                    // its checkpoint is all the data there is (a restore).
                    tracing::warn!(
                        "seed on a standalone node: nothing to verify against; the \
                         checkpoint is served as it is"
                    );
                    store
                        .run(0, |ctx| {
                            let _ = ctx
                                .db
                                .delete(&ctx.meta, marekvs_engine::seed::SEED_STATE_KEY);
                        })
                        .await;
                    seed_join::SeedRun::inactive()
                }
                Some(state) => {
                    // The restored ring high-water mark was scrubbed; peers may
                    // still hold cursors for this node id from an earlier
                    // incarnation, so restart the sequence space above any of
                    // them (wall-clock µs, as the cluster restore does).
                    let hw = store::now_ms().saturating_mul(1000);
                    store
                        .run(0, move |ctx| {
                            let cur = match ctx.db.get(&ctx.meta, RING_HW_KEY) {
                                Ok(v) if v.len() == 8 => {
                                    u64::from_be_bytes(v.as_slice().try_into().unwrap())
                                }
                                _ => 0,
                            };
                            let _ = ctx.db.put(
                                &ctx.meta,
                                RING_HW_KEY,
                                &cur.max(hw).to_be_bytes(),
                                Duration::ZERO,
                            );
                        })
                        .await;
                    let data = seed_join::probe_data_pids(&store).await;
                    let m = &engine.metrics;
                    m.seed_active.set(1);
                    m.seed_restored_bytes.set(state.restored_bytes as i64);
                    m.seed_checkpoint_age_seconds.set(if state.cut_unix_ms > 0 {
                        (state.restored_unix_ms.saturating_sub(state.cut_unix_ms) / 1000) as i64
                    } else {
                        0
                    });
                    tracing::warn!(
                        source_node = ?state.source_node,
                        cut_unix_ms = state.cut_unix_ms,
                        checkpoint_pids = data.len(),
                        verified = state.verified.len(),
                        "seed mode: holding the join gate until every partition this node \
                         will own is verified against a live co-owner"
                    );
                    let persisted = state.verified.len();
                    let run = seed_join::SeedRun::load(state, data, store::now_ms());
                    if run.verified.len() < persisted {
                        tracing::warn!(
                            stale = persisted - run.verified.len(),
                            "seed: partitions synced more than gc_grace/2 ago (the node was \
                             down) are verified again"
                        );
                    }
                    run
                }
            }
        };
        let seeding = seed_run.active;
        // Resume the ring seq space ABOVE anything consumers may have seen
        // from a previous incarnation (see Ring::new_starting_at). The jump
        // covers ops pushed after the last high-water persist.
        let ring_hw = {
            let store = store.clone();
            store
                .run(0, |ctx| match ctx.db.get(&ctx.meta, RING_HW_KEY) {
                    Ok(v) if v.len() == 8 => u64::from_be_bytes(v.as_slice().try_into().unwrap()),
                    _ => 0,
                })
                .await
        };
        let ring = Ring::new_starting_at(ring_hw + RING_SEQ_RESTART_JUMP);
        ring.standalone_cfg
            .store(standalone_cfg, std::sync::atomic::Ordering::Relaxed);

        let ae_dirty: Arc<Mutex<HashSet<Pid>>> = Arc::new(Mutex::new(HashSet::new()));

        // Bootstraps left unfinished by a previous incarnation: re-request
        // them even though their partitions are locally non-empty.
        let resume_pids: HashSet<Pid> = {
            let store = store.clone();
            store
                .run(0, |ctx| match ctx.db.get(&ctx.meta, JOIN_PENDING_KEY) {
                    Ok(v) => v
                        .chunks(2)
                        .filter(|c| c.len() == 2)
                        .map(|c| u16::from_be_bytes([c[0], c[1]]))
                        .collect(),
                    _ => HashSet::new(),
                })
                .await
        };
        if !resume_pids.is_empty() {
            tracing::info!(
                pids = resume_pids.len(),
                "resuming bootstraps unfinished at last shutdown"
            );
        }

        // gc_grace rejoin detection: down longer than the tombstone
        // retention → our home partitions may resurrect purged deletes;
        // enter pull-only sync (Tier-1 #3).
        let alive_last = {
            let store = store.clone();
            store
                .run(0, |ctx| match ctx.db.get(&ctx.meta, ALIVE_LAST_KEY) {
                    Ok(v) if v.len() == 8 => u64::from_be_bytes(v.as_slice().try_into().unwrap()),
                    _ => 0,
                })
                .await
        };
        let down_ms = store::now_ms().saturating_sub(alive_last);
        let rejoin_needed =
            !standalone_cfg && alive_last > 0 && down_ms > store::gc_grace().as_millis() as u64;
        // Returning member: was Active (has alive:last) and back within
        // gc_grace. Its data is durable and it was caught up when it left,
        // so its locally-EMPTY partitions are legitimately empty — it must
        // NOT re-bootstrap them (that walks the whole keyspace one empty
        // round-trip at a time; a near-empty cluster made a graceful
        // restart take ~30 s+ and blow the readiness window). Any drift
        // during the brief absence is healed by the ring resume + AE. A
        // fresh/wiped node (no alive:last) still bootstraps, since ITS
        // empty partitions may hold data on donors.
        let returning_member = !standalone_cfg && alive_last > 0 && !rejoin_needed;
        if rejoin_needed {
            tracing::warn!(
                down_secs = down_ms / 1000,
                gc_grace_secs = store::gc_grace().as_secs(),
                "down longer than gc_grace: entering pull-only rejoin — home \
                 partitions sync (and shed stale extras) before serving"
            );
            engine.metrics.rejoin_active.set(1);
        } else if returning_member {
            tracing::info!(
                down_secs = down_ms / 1000,
                "returning member within gc_grace: fast rejoin (data present, \
                 empty partitions not re-bootstrapped; drift healed by AE)"
            );
        }

        let repl = Arc::new(ReplEngine {
            store: store.clone(),
            engine: engine.clone(),
            cluster: cluster.clone(),
            mesh: mesh.clone(),
            ring: ring.clone(),
            interest: Mutex::new(Interest::new(interest_max_entries())),
            leases: Mutex::new(HashMap::new()),
            pending: Mutex::new(HashMap::new()),
            groups_proven: std::sync::atomic::AtomicBool::new(false),
            next_req: AtomicU64::new(1),
            flows: Mutex::new(HashMap::new()),
            last_ring_gap: Mutex::new(None),
            gate: Mutex::new(JoinGate {
                resume_pids,
                ..JoinGate::default()
            }),
            rejoin: Mutex::new(RejoinState {
                active: rejoin_needed || seeding,
                mode: if seeding {
                    RejoinMode::Seed
                } else {
                    RejoinMode::Outage
                },
                scoped: false,
                unsynced: HashSet::new(),
            }),
            streams_served: Mutex::new(HashMap::new()),
            stream_slots: Arc::new(tokio::sync::Semaphore::new(bootstrap_max_streams())),
            seed: Mutex::new(seed_run),
            seed_kick: tokio::sync::Notify::new(),
            seed_served: Mutex::new(seed::Served::default()),
            ae_roots: Mutex::new(HashMap::new()),
            cold_evidence: Arc::new(Mutex::new(HashMap::new())),
            cold_requests: Arc::new(Mutex::new(ColdProofRequests::new())),
            ae_dirty: ae_dirty.clone(),
            returning_member,
            repair: Mutex::new(repair_delay::RepairDelays::default()),
            repair_bits: repair_delay::PidBits::new(),
            repair_cfg: repair_delay::SharedDelayConfig::new(repair_delay::DelayConfig::from_env()),
            linger_us: AtomicU64::new(repl_linger().as_micros() as u64),
            started: Instant::now(),
        });

        // 1. Commit hook: every committed batch enters the ring (skip the
        //    node-local zset score index, tag 'Z').
        {
            let ring = ring.clone();
            let self_node = store.node_id;
            let ae_dirty = ae_dirty.clone();
            store.set_commit_hook(Some(Arc::new(
                move |_seq: u64, ops: &[ondadb::CommitOp]| {
                    // AE root-cache invalidation FIRST — every committed op
                    // (client write, repair, bootstrap chunk, rejoin drop, sweep
                    // tombstone) makes its pid's cached root stale, including
                    // ops the early-returns below skip.
                    {
                        let mut dirty = ae_dirty.lock();
                        for op in ops {
                            if let Some(p) = ikey::parse(&op.key) {
                                dirty.insert(p.pid);
                            }
                        }
                    }
                    // Node-local maintenance writes (rejoin extras deletion)
                    // must not enter the ring.
                    if store::commit_hook_suppressed() {
                        return;
                    }
                    // Configured-standalone with no discovered members → nobody
                    // will ever read the ring; skip the per-record clones. See
                    // Ring::buffering_needed for why this must NOT be gated on
                    // runtime connectivity.
                    if !ring.buffering_needed() {
                        return;
                    }
                    // Attribution comes from the COMMIT CONTEXT (which batch is
                    // being applied on this shard thread), not the record
                    // envelope: merged CRDT records carry the version winner's
                    // origin, which misattributes local commits under clock
                    // skew (see store::set_apply_origin).
                    let origin = marekvs_engine::store::current_apply_origin().unwrap_or(self_node);
                    let mut out: Vec<ReplOp> = Vec::new();
                    for op in ops {
                        if matches!(ikey::parse(&op.key), Some(p) if p.tag == b'Z') {
                            continue;
                        }
                        out.push(ReplOp {
                            ikey: op.key.clone(),
                            value: op.value.clone(),
                        });
                    }
                    if !out.is_empty() {
                        // ondaDB's `seq` is deliberately NOT forwarded: the hook
                        // does not run in commit-seq order (see Ring::push), and
                        // the ring's own counter is what readers assume is sorted.
                        ring.push(origin, out);
                    }
                },
            )));
        }

        // 2. Mesh listener + dialers driven by membership view.
        tokio::spawn(mesh.clone().run_listener(mesh_listener));
        repl.clone().spawn_view_watcher();

        // 3. Incoming message pump.
        repl.clone().spawn_incoming(incoming_rx);
        // Separate pump for the heavy AE/bootstrap lane: digest scans and
        // partition streams must not head-of-line-block fetches.
        repl.clone().spawn_incoming(ae_rx);

        // 4. Peer (re)connect events: send ResumeFrom on connect.
        repl.clone().spawn_peer_events(events_rx);

        // 5. Sender loop: drain the ring to peers.
        repl.clone().spawn_sender();
        repl.clone().spawn_ring_hw();

        // 6. Anti-entropy rounds.
        repl.clone().spawn_ae();
        // 6a. Delayed crash repair of gained partitions.
        repl.clone().spawn_repair_delay();

        // 6b. Join-gate bootstrap retry tick.
        repl.clone().spawn_join_retry();
        repl.clone().spawn_cold_purge();

        // 6c. gc_grace rejoin driver (exits immediately when not needed).
        if rejoin_needed {
            repl.clone().spawn_rejoin();
        }
        // 6d. Seed sync driver (plan 02).
        if seeding {
            repl.clone().spawn_seed_sync();
        }

        // 7. Pub/sub cluster fan-out.
        {
            let mesh = mesh.clone();
            engine
                .pubsub
                .set_cluster_hook(Box::new(move |channel, payload| {
                    mesh.broadcast_ctl(&PeerMsg::Publish {
                        channel: channel.to_vec(),
                        payload: payload.to_vec(),
                    });
                }));
        }

        // 8. Read-through hook for the engine.
        engine.set_read_through(repl.clone());

        // 8b. Budget hooks (design/13): peer surface for forwarded grants /
        //     issuer-routed closes, and the manual ring-publish half of the
        //     durable-before-publish pipeline. Manual pushes allocate local
        //     seqs (Ring::push with None) — safe because ondaDB commit seqs
        //     always run at or ahead of ring-local seqs, so ordering never
        //     inverts for resuming cursors.
        engine.set_budget_peer(repl.clone());
        // 8c. Consumer-group commands run on the stream's primary home.
        engine.set_group_router(repl.clone());
        {
            let ring = ring.clone();
            let self_node = store.node_id;
            engine.set_budget_publish(Arc::new(move |ops: Vec<(Vec<u8>, Vec<u8>)>| {
                if !ring.buffering_needed() {
                    return;
                }
                let repl_ops: Vec<ReplOp> = ops
                    .into_iter()
                    .map(|(ikey, value)| ReplOp { ikey, value })
                    .collect();
                if !repl_ops.is_empty() {
                    ring.push(self_node, repl_ops);
                }
            }));
        }

        // 9. Metrics stats task: ring/cluster/mesh gauges every 2 s.
        repl.clone().spawn_stats();

        repl
    }

    fn spawn_stats(self: Arc<Self>) {
        tokio::spawn(async move {
            let mut fs_warned = false;
            let alive_every = store::gc_grace().div_f32(4.0).min(Duration::from_secs(30));
            let mut alive_at: Option<Instant> = None;
            let mut pass: u64 = 0;
            loop {
                tokio::time::sleep(Duration::from_secs(2)).await;
                let m = &self.engine.metrics;
                // Read-view watchdog: revoke any view past its deadline before
                // the gauges below are published.
                self.store.views.sweep(Instant::now());
                self.update_disk_guard(&mut fs_warned);
                // The kept pre-conversion database: at start, then every 5
                // minutes. A directory walk (two files per 0.9 table), so off
                // the executor.
                if pass.is_multiple_of(150) {
                    let dir = self.store.data_dir.clone();
                    if let Ok(bytes) = tokio::task::spawn_blocking(move || {
                        store::format_upgrade::pre_upgrade_backup_bytes(&dir)
                    })
                    .await
                    {
                        m.db_format_upgrade_backup_bytes.set(bytes as i64);
                    }
                }
                pass += 1;
                self.update_counter_field_gate();
                // alive:last heartbeat — only while Active/Leaving: a crash
                // mid-rejoin must keep measuring downtime from the PRE-death
                // timestamp, or a restart during rejoin would skip it.
                if matches!(self.cluster.phase(), NodePhase::Active | NodePhase::Leaving)
                    && alive_at.is_none_or(|t| t.elapsed() >= alive_every)
                {
                    alive_at = Some(Instant::now());
                    let now = store::now_ms();
                    self.store
                        .run(0, move |ctx| {
                            let _ = ctx.db.put(
                                &ctx.meta,
                                ALIVE_LAST_KEY,
                                &now.to_be_bytes(),
                                Duration::ZERO,
                            );
                        })
                        .await;
                    // MUST be durable: with interval fsync, a crash shortly
                    // after going Active destroys the only heartbeat — the
                    // restart then measures no downtime and SKIPS the
                    // gc_grace rejoin, re-opening the delete-resurrection
                    // window. Synced OFF the shard thread: sync_wal inside
                    // a shard closure wedged the shard (observed: total
                    // process silence right after the first heartbeat).
                    let db = self.store.db.clone();
                    let _ = tokio::task::spawn_blocking(move || db.sync_wal()).await;
                }
                let (ops, bytes) = self.ring.occupancy();
                m.ring_ops.set(ops as i64);
                m.ring_bytes.set(bytes as i64);
                m.mesh_peers.set(self.mesh.connected_peers().len() as i64);
                m.repl_inflight_bytes.set(
                    self.flows
                        .lock()
                        .values()
                        .map(|f| f.inflight_bytes)
                        .max()
                        .unwrap_or(0) as i64,
                );
                let seed_pending = self.seed_pending_count();
                m.seed_pending_pids.set(seed_pending as i64);
                m.join_gate_pending_pids.set({
                    let g = self.gate.lock();
                    (g.bootstrap_pending.len() + g.rejoin_pending.len() + seed_pending) as i64
                });
                m.interest_entries.set(self.interest.lock().total as i64);
                let stats = self.cluster.cluster_stats();
                m.cluster_members.set(stats.members as i64);
                m.cluster_underreplicated_partitions
                    .set(stats.underreplicated_partitions as i64);
                m.cluster_effective_rf_min
                    .set(stats.effective_rf_min as i64);
                m.cluster_owned_partitions
                    .set(self.cluster.owned_pids().len() as i64);
            }
        });
    }

    /// Disk gauges + write-stop hysteresis (design item #6): stop client
    /// writes at MAREKVS_DISK_HIGH_WATER_PCT used, resume at
    /// MAREKVS_DISK_LOW_WATER_PCT — disk-full is THE unrecoverable LSM
    /// failure (ondadb write errors wedge the node mid-compaction), so it
    /// must become a clean MISCONF error instead. Replication/AE keep
    /// applying (refusing merges = divergence); statvfs failure fails OPEN
    /// with one log line — the gauges going absent is the alert.
    fn update_disk_guard(&self, fs_warned: &mut bool) {
        let m = &self.engine.metrics;
        let sample = store::engine_stats::publish_engine_stats(&self.store, m);
        self.engine
            .backup
            .refresh_gauges(&self.store.db, self.store.epoch);
        self.update_compaction_guard(sample.compaction_debt);
        let Some((total, avail)) = store::fs_usage(&self.store.data_dir) else {
            if !*fs_warned {
                *fs_warned = true;
                tracing::warn!(dir = %self.store.data_dir.display(), "statvfs failed; disk guard inactive");
            }
            return;
        };
        m.disk_total_bytes.set(total as i64);
        m.disk_avail_bytes.set(avail as i64);
        if total == 0 {
            return;
        }
        let used_pct = ((total - avail.min(total)) * 100 / total) as u8;
        // Disk pressure asks the reclaim worker for a cycle (flush + excise,
        // and compaction in mode `compact` when the preflight allows it).
        self.store.reclaim.on_disk_sample(used_pct, Instant::now());
        let stopped = self
            .engine
            .write_stopped
            .load(std::sync::atomic::Ordering::Relaxed);
        let (high, low) = disk_water_marks();
        if !stopped && used_pct >= high && avail < disk_min_avail_bytes() {
            self.engine
                .write_stopped
                .store(true, std::sync::atomic::Ordering::Relaxed);
            m.disk_write_stopped.set(1);
            tracing::error!(
                used_pct,
                high,
                "disk above high-water mark: refusing client write commands"
            );
        } else if stopped && (used_pct <= low || avail >= 2 * disk_min_avail_bytes()) {
            self.engine
                .write_stopped
                .store(false, std::sync::atomic::Ordering::Relaxed);
            m.disk_write_stopped.set(0);
            tracing::info!(
                used_pct,
                low,
                "disk back below low-water mark: accepting writes"
            );
        }
    }

    /// Publish the compaction backlog and stop client writes before ondaDB's
    /// hard pacing ceiling blocks a shard thread (see
    /// [`compaction_debt_water_marks`] and `Engine::compaction_stopped`).
    ///
    /// Deliberately asymmetric in the same way the disk guard is: only client
    /// writes are refused. Replication, anti-entropy and bootstrap apply
    /// through `apply_op_from`, which bypasses `cmd::dispatch` — refusing a
    /// merge is divergence, and a follower must converge even while it is
    /// telling its own clients to back off.
    fn update_compaction_guard(&self, debt: u64) {
        let m = &self.engine.metrics;
        m.db_compaction_debt_bytes.set(debt as i64);
        let (high, low) = compaction_debt_water_marks();
        m.db_compaction_debt_high_bytes.set(high as i64);
        if high == 0 {
            return; // guard disabled; the gauge is still published
        }
        let stopped = self
            .engine
            .compaction_stopped
            .load(std::sync::atomic::Ordering::Relaxed);
        if !stopped && debt >= high {
            self.engine
                .compaction_stopped
                .store(true, std::sync::atomic::Ordering::Relaxed);
            m.db_compaction_write_stopped.set(1);
            tracing::error!(
                debt_bytes = debt,
                high_bytes = high,
                "compaction backlog above high-water mark: refusing client write commands"
            );
        } else if stopped && debt <= low {
            self.engine
                .compaction_stopped
                .store(false, std::sync::atomic::Ordering::Relaxed);
            m.db_compaction_write_stopped.set(0);
            tracing::info!(
                debt_bytes = debt,
                low_bytes = low,
                "compaction backlog back below low-water mark: accepting writes"
            );
        }
    }

    /// Quarantine (design/05 §gc_grace rejoin, plan 02 seed mode): the
    /// node's data may be stale past gc_grace, so nothing it holds may reach
    /// another node until its partitions are verified — not via `RequestKeys`,
    /// not as an anti-entropy push, not as a read-through answer.
    fn quarantined(&self) -> bool {
        self.rejoin.lock().active
    }

    fn req_id(&self) -> u64 {
        self.next_req.fetch_add(1, Ordering::Relaxed)
    }

    fn pseudo_rand(&self) -> u64 {
        // xxh3 of a monotonic value: good enough for peer picking/jitter.
        xxhash_rust::xxh3::xxh3_64(&store::now_ms().to_le_bytes())
            ^ self.next_req.fetch_add(1, Ordering::Relaxed)
    }

    // ------------------------------------------------------------------
    // background tasks
    // ------------------------------------------------------------------

    // ------------------------------------------------------------------
    // crash-repair delay (repair_delay.rs)
    // ------------------------------------------------------------------

    /// Partition gained through a lost owner and not repaired yet (delayed,
    /// or its repair stream still in flight). Lock-free.
    fn gained_unrepaired(&self, pid: Pid) -> bool {
        self.repair_bits.get(pid)
    }

    /// Repair-delay state of `pid` on this node: (delayed, not yet repaired).
    /// Test and diagnostics hook, not a stable API.
    #[doc(hidden)]
    pub fn repair_state(&self, pid: Pid) -> (bool, bool) {
        (
            self.repair.lock().is_delayed(pid),
            self.gained_unrepaired(pid),
        )
    }

    /// Whether this node believes `node` may still be delaying its gain of
    /// `pid`. Test and diagnostics hook, not a stable API.
    #[doc(hidden)]
    pub fn peer_repair_delayed(&self, pid: Pid, node: NodeId) -> bool {
        self.repair.lock().peer_delayed(pid, node, Instant::now())
    }

    /// Replace the repair delay on a running engine (tests).
    #[doc(hidden)]
    pub fn set_repair_delay(&self, delay: Duration, jitter: Duration) {
        self.repair_cfg
            .set(repair_delay::DelayConfig { delay, jitter });
    }

    /// Replace the sender linger on a running engine (tests, benchmarks).
    #[doc(hidden)]
    pub fn set_repl_linger(&self, linger: Duration) {
        self.linger_us
            .store(linger.as_micros() as u64, Ordering::Relaxed);
    }

    /// `items` with owners that may still be delaying a gained `pid` moved
    /// to the end (order otherwise kept). Survivors answer; they do not.
    fn settled_first<T>(&self, pid: Pid, mut items: Vec<T>, node: impl Fn(&T) -> NodeId) -> Vec<T> {
        if !self.repair_cfg.get().enabled() {
            return items;
        }
        let now = Instant::now();
        let d = self.repair.lock();
        items.sort_by_key(|i| d.peer_delayed(pid, node(i), now));
        items
    }

    /// Bootstrap / repair source for `pid`: the first owner in rank order
    /// that is neither this node nor still delaying its own gain of `pid`
    /// (falling back to such an owner when no other exists).
    fn repair_source(&self, pid: Pid, view: &marekvs_cluster::View) -> Option<NodeId> {
        let self_id = self.store.node_id;
        let others: Vec<NodeId> = view
            .owners(pid, self.cluster.replicas_n)
            .into_iter()
            .filter(|o| *o != self_id)
            .collect();
        self.settled_first(pid, others, |o| *o).first().copied()
    }

    /// Anti-entropy peer for `pid`: a random other owner, avoiding owners
    /// still delaying their gain of `pid` while a settled one exists.
    fn ae_peer(&self, pid: Pid, others: &[NodeId]) -> Option<NodeId> {
        if others.is_empty() {
            return None;
        }
        let settled: Vec<NodeId> = if self.repair_cfg.get().enabled() {
            let now = Instant::now();
            let d = self.repair.lock();
            others
                .iter()
                .copied()
                .filter(|o| !d.peer_delayed(pid, *o, now))
                .collect()
        } else {
            Vec::new()
        };
        let pool = if settled.is_empty() { others } else { &settled };
        Some(pool[(self.pseudo_rand() % pool.len() as u64) as usize])
    }

    fn repair_jitter(&self, pid: Pid) -> Duration {
        let max = self.repair_cfg.get().jitter.as_millis() as u64;
        if max == 0 {
            return Duration::ZERO;
        }
        let mut seed = [0u8; 20];
        seed[..2].copy_from_slice(&self.store.node_id.to_le_bytes());
        seed[2..4].copy_from_slice(&pid.to_le_bytes());
        seed[4..12].copy_from_slice(&store::now_ms().to_le_bytes());
        seed[12..20].copy_from_slice(&self.next_req.fetch_add(1, Ordering::Relaxed).to_le_bytes());
        Duration::from_millis(xxhash_rust::xxh3::xxh3_64(&seed) % (max + 1))
    }

    fn publish_repair(&self, d: &repair_delay::RepairDelays) {
        d.publish(&self.repair_bits);
        let m = &self.engine.metrics;
        m.repair_delayed_partitions.set(d.delayed_count() as i64);
        m.repair_streaming_partitions
            .set(d.repairing_count() as i64);
    }

    /// Fold the CURRENT view into the repair-delay state. The view is read
    /// under the state lock, so whoever calls this, transitions are observed
    /// in order and never against an older view. Called on every view change
    /// (spawn_repair_delay) and first thing by the paths that must see a gain
    /// as delayed (AE round, bootstrap sweep).
    fn sync_repair_delays(&self) {
        let mut d = self.repair.lock();
        let view = self.cluster.view();
        let out = d.observe(
            &view,
            self.cluster.replicas_n,
            self.store.node_id,
            Instant::now(),
            self.repair_cfg.get(),
            |pid| self.repair_jitter(pid),
        );
        let m = &self.engine.metrics.repair_delay_partitions_total;
        if !out.delayed.is_empty() {
            m.with_label_values(&["delayed"])
                .inc_by(out.delayed.len() as u64);
            tracing::info!(
                partitions = out.delayed.len(),
                delay_ms = self.repair_cfg.get().delay.as_millis() as u64,
                jitter_ms = self.repair_cfg.get().jitter.as_millis() as u64,
                "gained partitions through a lost owner: repair delayed"
            );
        }
        if !out.cancelled.is_empty() {
            m.with_label_values(&["cancelled"])
                .inc_by(out.cancelled.len() as u64);
            tracing::info!(
                partitions = out.cancelled.len(),
                "gained partitions left our ownership before repair: delay cancelled"
            );
        }
        self.publish_repair(&d);
    }

    /// Release delayed partitions as they fall due and start their repair.
    fn spawn_repair_delay(self: Arc<Self>) {
        tokio::spawn(async move {
            let mut watch = self.cluster.watch();
            self.sync_repair_delays();
            loop {
                let wait = self
                    .repair
                    .lock()
                    .next_due()
                    .map_or(Duration::from_secs(1), |at| {
                        at.saturating_duration_since(Instant::now())
                    })
                    .clamp(Duration::from_millis(10), Duration::from_secs(1));
                tokio::select! {
                    changed = watch.changed() => {
                        if changed.is_err() {
                            return;
                        }
                        // Promptly, not behind the view watcher's slower work.
                        self.sync_repair_delays();
                        continue;
                    }
                    _ = tokio::time::sleep(wait) => {}
                }
                let due = {
                    let mut d = self.repair.lock();
                    let due = d.take_due(Instant::now());
                    if !due.is_empty() {
                        self.publish_repair(&d);
                    }
                    due
                };
                if due.is_empty() {
                    continue;
                }
                self.engine
                    .metrics
                    .repair_delay_partitions_total
                    .with_label_values(&["released"])
                    .inc_by(due.len() as u64);
                tracing::info!(partitions = due.len(), "repair delay over: repairing");
                for pid in due {
                    self.start_gained_repair(pid).await;
                }
            }
        });
    }

    /// Repair a gained partition whose delay ran out (it arrives here still
    /// unserved, see `RepairDelays::take_due`): stream it from a surviving
    /// owner when we hold nothing for it, else start a Merkle exchange now
    /// (and every AE round after, as for any owned partition) and serve it
    /// locally again.
    async fn start_gained_repair(&self, pid: Pid) {
        let release = || {
            let mut d = self.repair.lock();
            d.release(pid);
            self.publish_repair(&d);
        };
        let view = self.cluster.view();
        let n = self.cluster.replicas_n;
        let self_id = self.store.node_id;
        let source = if view.is_owner(pid, n, self_id) {
            self.repair_source(pid, &view)
        } else {
            None
        };
        let Some(source) = source else {
            // Not ours any more, or no other owner to repair from.
            release();
            return;
        };
        let probe = self
            .store
            .run(pid, move |ctx| store::partition_has_data(ctx, pid))
            .await;
        // An unreadable partition is streamed: merges make that safe even
        // over data we do hold.
        let has_data = match probe {
            Ok(v) => v,
            Err(_) => {
                self.engine.metrics.scan_errors_total.inc();
                false
            }
        };
        if has_data {
            release();
            match self.partition_root_cached(pid).await {
                Ok(root) => {
                    self.mesh
                        .send_ctl(source, PeerMsg::MerkleRoot { pid, root });
                }
                // The next AE round probes it again.
                Err(_) => self.engine.metrics.ae_scan_failures_total.inc(),
            }
            return;
        }
        {
            // An earlier stream of this pid (our own join) must not count:
            // the pending entry also makes the retry sweep re-request it.
            let mut g = self.gate.lock();
            g.bootstrap_done.remove(&pid);
            g.bootstrap_pending.insert(pid, (Instant::now(), 0));
        }
        self.persist_join_pending().await;
        self.mesh
            .send_bulk(source, PeerMsg::BootstrapReq { pid })
            .await;
    }

    /// A bootstrap stream completed; if it was a gained partition's repair,
    /// the partition is served locally again.
    fn repair_stream_done(&self, pid: Pid) {
        let mut d = self.repair.lock();
        if d.repaired(pid) {
            self.publish_repair(&d);
        }
    }

    fn spawn_view_watcher(self: Arc<Self>) {
        tokio::spawn(async move {
            let mut watch = self.cluster.watch();
            let mut dialed: HashMap<NodeId, std::net::SocketAddr> = HashMap::new();
            // First time each dialed peer was seen missing from the view.
            // Cleared the moment it reappears, so a flapping node never
            // accumulates towards the grace.
            let mut absent_since: HashMap<NodeId, Instant> = HashMap::new();
            loop {
                let view = self.cluster.view();
                self.ring
                    .members
                    .store(view.members.len(), std::sync::atomic::Ordering::Relaxed);
                // --- peer GC (T2-10) ---
                // Departed nodes are otherwise redialed until process exit.
                // Gossip's own dead-node grace is an hour; this timer is ours
                // and starts at first absence from the view.
                let present: HashSet<NodeId> = view.members.iter().map(|m| m.node).collect();
                let grace = mesh_peer_gc_grace();
                let mut forget: Vec<NodeId> = Vec::new();
                for peer in dialed.keys().copied() {
                    if present.contains(&peer) {
                        absent_since.remove(&peer);
                    } else {
                        let first = *absent_since.entry(peer).or_insert_with(Instant::now);
                        if first.elapsed() >= grace {
                            forget.push(peer);
                        }
                    }
                }
                for peer in forget {
                    self.mesh.forget_peer(peer);
                    // Drop the replication state that only made sense while
                    // the peer existed. A reappearance re-inits the cursor via
                    // ResumeFrom on reconnect.
                    self.flows.lock().remove(&peer);
                    self.interest.lock().remove_peer(peer);
                    dialed.remove(&peer);
                    absent_since.remove(&peer);
                    self.engine.metrics.mesh_peers_forgotten_total.inc();
                }
                self.track_ownership_loss().await;
                for m in &view.members {
                    // Lower id dials (design/04 §Transport). Re-dial when a
                    // restarted peer gossips a NEW mesh address — the old
                    // reconnect loops dial a dead IP forever otherwise
                    // (chaos finding: mesh-orphaned node on Apple
                    // containers, where every restart changes the IP).
                    if m.node > self.store.node_id && dialed.get(&m.node) != Some(&m.mesh_addr) {
                        dialed.insert(m.node, m.mesh_addr);
                        self.mesh.clone().maintain_peer(m.node, m.mesh_addr).await;
                    }
                }
                self.request_bootstraps(&view).await;
                if watch.changed().await.is_err() {
                    return;
                }
            }
        });
    }

    /// For newly-owned, locally-empty partitions ask an existing owner for a
    /// bootstrap stream (design/06 §Join). Tracks every request in the join
    /// gate and re-requests stalled ones (donor died mid-stream, bulk conn
    /// not up yet at the first view change) — callers re-run this on view
    /// changes and on the 2 s retry tick.
    async fn request_bootstraps(&self, view: &marekvs_cluster::View) {
        // A partition gained through a lost owner is delayed, not requested.
        self.sync_repair_delays();
        let self_id = self.store.node_id;
        let mut changed = false;
        let mut re_requests = 0usize;
        // Global progress signal: if ANY chunk was applied since the last
        // sweep, the donor pipeline is alive and merely working through its
        // SEQUENTIAL queue — re-requesting queued pids only duplicates
        // streams (measured up to 9x amplification, a runaway feedback
        // loop). Monotonic counter compare, deliberately NOT wall-clock:
        // a flooded apply queue makes wall-clock progress look stale.
        let pipe_active = {
            let mut g = self.gate.lock();
            let advanced = g.chunks_applied != g.last_sweep_applied;
            g.last_sweep_applied = g.chunks_applied;
            advanced
        };
        let future: HashSet<Pid> = self.cluster.future_owned_pids().into_iter().collect();
        // Prune pending entries for pids that left future-ownership: early
        // partial-view sweeps can request nearly EVERY pid (2 candidates →
        // self is in the top-2 of all of them); the wrongly-picked donors
        // refuse, the view completes, ownership shrinks — and without this
        // the refused orphans stayed pending forever and the gate never
        // opened (flaky cold-start/rejoin stalls).
        {
            let mut g = self.gate.lock();
            let before = g.bootstrap_pending.len() + g.resume_pids.len();
            g.bootstrap_pending.retain(|pid, _| future.contains(pid));
            g.resume_pids.retain(|pid| future.contains(pid));
            if g.bootstrap_pending.len() + g.resume_pids.len() != before {
                changed = true;
            }
        }
        for pid in future.iter().copied() {
            let (skip, resume, requested, attempts) = {
                let now = Instant::now();
                let g = self.gate.lock();
                // Done pids are never re-requested: nothing empties a
                // partition today (no cold purge), so done-and-empty cannot
                // occur; revisit when cold_purge lands.
                let entry = g.bootstrap_pending.get(&pid);
                let attempts = entry.map(|(_, a)| *a).unwrap_or(0);
                // Capped backoff (5/10/20 s): early attempts often hit
                // refusing donors while gossip is still delivering members;
                // punitive exponential tiers stalled joins for minutes.
                let backoff = BOOTSTRAP_RETRY * 2u32.saturating_pow(attempts.min(2));
                let awaiting_req = entry.is_some_and(|(t, _)| now.duration_since(*t) < backoff);
                let progressing = g
                    .last_chunk_at
                    .get(&pid)
                    .is_some_and(|t| now.duration_since(*t) < BOOTSTRAP_RETRY);
                let skip = g.bootstrap_done.contains(&pid)
                    || awaiting_req
                    || progressing
                    || (pipe_active && entry.is_some())
                    // Rejoin-scoped pids are being Merkle-synced by the
                    // rejoin driver; bootstrap-streaming them too would
                    // re-copy data the node already has.
                    || g.rejoin_pending.contains(&pid)
                    // Seed partitions are verified by seed sync, or demoted
                    // (emptied) and then streamed.
                    || self.seed_holds(pid)
                    // Gained through a lost owner: repaired when the delay
                    // ends (spawn_repair_delay), unless the owner is back.
                    || self.repair.lock().is_delayed(pid);
                let next_attempts = if entry.is_some() { attempts + 1 } else { 0 };
                (
                    skip,
                    g.resume_pids.contains(&pid),
                    entry.is_some(),
                    next_attempts,
                )
            };
            if skip {
                continue;
            }
            // Cap re-requests per sweep: the donor's stream queue is
            // sequential — flooding it with duplicates only slows the join.
            if attempts > 0 {
                re_requests += 1;
                if re_requests > 256 {
                    continue;
                }
            }
            let Some(source) = self.repair_source(pid, view) else {
                continue;
            };
            let probe = self
                .store
                .run(pid, move |ctx| {
                    let mut any = false;
                    store::scan_prefix(ctx, &ikey::partition_prefix(pid), |_, _| {
                        any = true;
                        false
                    })?;
                    Ok::<bool, store::ScanIncomplete>(!any)
                })
                .await;
            // "Empty" decides whether this partition is bootstrapped at all, so
            // a failed probe must not answer it. Re-evaluate next round.
            let Ok(empty) = probe else {
                self.engine.metrics.scan_errors_total.inc();
                continue;
            };
            // A returning member does NOT bootstrap its empty partitions
            // (they were empty when it left; AE heals any drift). Only fresh
            // nodes pull empty partitions, and only interrupted joins resume.
            // A request the donor refused or lost stays open even when writes
            // have since landed in the partition: they are not its history,
            // and nothing else would clear the pending entry.
            if (empty && !self.returning_member) || resume || requested {
                self.gate
                    .lock()
                    .bootstrap_pending
                    .insert(pid, (Instant::now(), attempts));
                changed = true;
                self.mesh
                    .send_bulk(source, PeerMsg::BootstrapReq { pid })
                    .await;
            }
        }
        let active_others = view
            .members
            .iter()
            .any(|m| m.node != self_id && m.phase == NodePhase::Active);
        if active_others {
            self.gate.lock().swept_active_view = true;
        }
        if changed {
            self.persist_join_pending().await;
        }
    }

    /// Persist the set of pids with unfinished bootstraps (crash resume).
    async fn persist_join_pending(&self) {
        let bytes: Vec<u8> = {
            let g = self.gate.lock();
            let mut pids: Vec<Pid> = g
                .bootstrap_pending
                .keys()
                .chain(g.resume_pids.iter())
                .copied()
                .collect();
            pids.sort_unstable();
            pids.dedup();
            pids.iter().flat_map(|p| p.to_be_bytes()).collect()
        };
        self.store
            .run(0, move |ctx| {
                let _ = ctx
                    .db
                    .put(&ctx.meta, JOIN_PENDING_KEY, &bytes, Duration::ZERO);
            })
            .await;
    }

    /// Evaluate the join gate against the current view (see `join_ready`).
    fn join_gate_ready(&self) -> bool {
        let view = self.cluster.view();
        let self_id = self.store.node_id;
        let (pending, rejoin, swept) = {
            let g = self.gate.lock();
            (
                g.bootstrap_pending.len(),
                g.rejoin_pending.len(),
                g.swept_active_view,
            )
        };
        let rejoin_unscoped = {
            let r = self.rejoin.lock();
            r.active && r.mode == RejoinMode::Outage && !r.scoped
        };
        let active_others = view
            .members
            .iter()
            .any(|m| m.node != self_id && m.phase == NodePhase::Active);
        let any_others = view.members.iter().any(|m| m.node != self_id);
        join_ready(
            self.seed_active(),
            pending,
            rejoin,
            rejoin_unscoped,
            swept,
            active_others,
            any_others,
            self.started.elapsed() >= COLD_START_SETTLE,
        )
    }

    /// Hold until every future-owned partition is bootstrapped (and, after a
    /// gc_grace outage, re-synced). `timeout: None` waits forever — the safe
    /// default: a node that cannot finish must stay Joining (unready) rather
    /// than serve empty reads. Returns false on timeout.
    pub async fn wait_join_ready(&self, timeout: Option<Duration>) -> bool {
        let deadline = timeout.map(|t| Instant::now() + t);
        loop {
            if self.join_gate_ready() {
                return true;
            }
            if deadline.is_some_and(|d| Instant::now() >= d) {
                return false;
            }
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
    }

    /// Called once the node reaches Active: the join is complete, so clear
    /// the crash-resume marker. `join:pending` (and its in-memory resume
    /// set) exist ONLY to finish a join interrupted mid-bootstrap; a node
    /// that reached Active owns its data and any LATER restart is a healthy
    /// returning member that recovers via ring resume + anti-entropy, not a
    /// re-bootstrap. Leaving stale entries made a graceful restart
    /// force-re-request partitions it already held — which the donor-side
    /// stream dedup then refused, hanging the join (chaos bank scenario).
    pub async fn mark_join_complete(&self) {
        {
            let mut g = self.gate.lock();
            g.resume_pids.clear();
            g.bootstrap_pending.clear();
        }
        self.store
            .run(0, |ctx| {
                let _ = ctx.db.delete(&ctx.meta, JOIN_PENDING_KEY);
            })
            .await;
        // A restored node has now rejoined: its repairs are applied and its
        // rejoin (if any) finished, so a later restart is an ordinary one.
        self.store.clear_restore_marker();
    }

    // NOTE: writes committed on donors between a pid's bootstrap scan and
    // this node turning Active are consumed past the donors' cursors (we
    // were not an owner yet) and are healed by the REGULAR AE rounds within
    // ~15 s — bounded staleness on writes-during-join, within the AP
    // contract. An eager "probe every bootstrapped pid at Active" kick was
    // tried and reverted: thousands of simultaneous MerkleRoot probes force
    // cold digest scans on the donors, whose sequential incoming pumps then
    // starve read-through fetches into their 300 ms timeout — turning the
    // join moment into exactly the empty-reads window the gate exists to
    // close (chaos: join_empty_reads, 254/792 nil with the kick in place).

    /// gc_grace rejoin driver: resolve the sync scope once a view with
    /// Active others exists, then probe each unsynced home partition with an
    /// ordinary MerkleRoot every round — the reactive AE machinery pulls
    /// what we lack, and RequestKeys enumerates the stale extras we shed.
    /// MerkleRootMatch per pid marks completion. Exits when done.
    fn spawn_rejoin(self: Arc<Self>) {
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(AE_ROUND).await;
                if !self.rejoin.lock().active {
                    return;
                }
                let view = self.cluster.view();
                let self_id = self.store.node_id;
                let active_others = view
                    .members
                    .iter()
                    .any(|m| m.node != self_id && m.phase == NodePhase::Active);
                if !self.rejoin.lock().scoped {
                    if !active_others {
                        // Sole survivor: the join gate's cold/alone rules let
                        // the node go Active with nobody to sync from — and
                        // there is no other copy to protect. Stand down.
                        if self.cluster.phase() == NodePhase::Active {
                            tracing::warn!(
                                "gc_grace rejoin: Active with no Active peers \
                                 (sole survivor) — pull-only sync skipped"
                            );
                            self.finish_rejoin();
                            return;
                        }
                        continue;
                    }
                    let future_owned = self.cluster.future_owned_pids();
                    // Scope: home partitions with local data need a full
                    // sync; empty ones take the normal bootstrap gate.
                    let mut unsynced: HashSet<Pid> = HashSet::new();
                    for pid in future_owned {
                        // Err = we could not read the partition. Scope it in:
                        // syncing a partition that turns out to be empty costs
                        // one round, while skipping one that holds data leaves
                        // it permanently unsynced.
                        match self.partition_root_cached(pid).await {
                            Ok(0) => {}
                            Ok(_) | Err(_) => {
                                unsynced.insert(pid);
                            }
                        }
                    }
                    self.gate.lock().rejoin_pending = unsynced.clone();
                    let empty = unsynced.is_empty();
                    {
                        let mut r = self.rejoin.lock();
                        r.unsynced = unsynced;
                        r.scoped = true;
                    }
                    tracing::info!(
                        pids = self.gate.lock().rejoin_pending.len(),
                        "gc_grace rejoin: pull-only sync scoped"
                    );
                    if empty {
                        self.finish_rejoin();
                        return;
                    }
                }
                let pids: Vec<Pid> = self.rejoin.lock().unsynced.iter().copied().collect();
                for pid in pids {
                    // Sync against the pid's CO-OWNER (self-included
                    // placement): the peer that held the data alongside us
                    // before the outage. Syncing against a current-view
                    // owner is WRONG — with us excluded, that set includes
                    // a node that became owner at our crash and may still
                    // be empty (re-replication in progress); its Merkle
                    // want-set is "everything" and the extras-drop would
                    // destroy our valid copy.
                    let co: Vec<NodeId> = self
                        .cluster
                        .future_co_owners(pid)
                        .into_iter()
                        .filter(|o| {
                            view.members
                                .iter()
                                .any(|m| m.node == *o && m.phase == NodePhase::Active)
                        })
                        .collect();
                    if co.is_empty() {
                        // Co-owner down: hold this pid; the driver retries
                        // every round, and the sole-survivor/timeout paths
                        // bound the overall wait.
                        continue;
                    }
                    let peer = co[(self.pseudo_rand() % co.len() as u64) as usize];
                    let Ok(root) = self.partition_root_cached(pid).await else {
                        // Never complete a rejoin pid on a failed scan: that
                        // would declare it synced on the strength of a digest
                        // we never computed. Retry next round.
                        self.engine.metrics.ae_scan_failures_total.inc();
                        continue;
                    };
                    if root == 0 {
                        // Drained empty (all extras dropped, nothing pulled
                        // yet counts as synced-empty for placement purposes).
                        self.complete_rejoin_pid(pid);
                        continue;
                    }
                    self.mesh.send_ctl(peer, PeerMsg::MerkleRoot { pid, root });
                }
            }
        });
    }

    fn finish_rejoin(&self) {
        {
            let mut r = self.rejoin.lock();
            r.active = false;
            r.unsynced.clear();
        }
        self.gate.lock().rejoin_pending.clear();
        self.engine.metrics.rejoin_active.set(0);
        tracing::info!("gc_grace rejoin complete");
    }

    /// Enable counter-valued hash fields only once the whole cluster can read
    /// them (T2-12).
    ///
    /// Stricter than "every connected peer announces the bit": every non-self
    /// member of the current **view** must be connected *and* announce it. A
    /// peer that is in the view but unreachable is exactly the case that would
    /// otherwise slip through — we would start writing counters while it is
    /// partitioned, and it would serve their raw payload to clients on heal.
    ///
    /// This is still a heuristic, not a cluster-wide epoch: a node that is
    /// gone from the view entirely (past the failure detector) cannot be
    /// consulted. The operational rule is the usual one — upgrade every node,
    /// and the feature turns itself on.
    fn update_counter_field_gate(&self) {
        let view = self.cluster.view();
        let connected: HashSet<NodeId> = self.mesh.connected_peers().into_iter().collect();
        let ok = view
            .members
            .iter()
            .filter(|m| m.node != self.store.node_id)
            .all(|m| {
                connected.contains(&m.node)
                    && self
                        .mesh
                        .peer_features(m.node)
                        .is_some_and(|f| f & marekvs_proto::features::COUNTER_FIELD != 0)
            });
        let was = self
            .engine
            .counter_fields
            .swap(ok, std::sync::atomic::Ordering::Relaxed);
        if was != ok {
            tracing::info!(
                enabled = ok,
                "counter-valued hash fields (HINCRBY PN semantics) toggled"
            );
        }
    }

    // -----------------------------------------------------------------
    // cold purge after ownership loss (T2-9)
    // -----------------------------------------------------------------

    /// Stamp partitions this node just stopped owning, and un-stamp ones it
    /// owns again.
    ///
    /// The marker is persisted in `meta` rather than held in memory because the
    /// purge delay must survive restarts — an ex-owner that bounces every few
    /// minutes would otherwise reset its clock forever and never reclaim the
    /// disk, which is the leak this exists to close.
    async fn track_ownership_loss(&self) {
        for pid in 0..marekvs_core::PARTITIONS as Pid {
            let cluster = self.cluster.clone();
            let evidence = self.cold_evidence.clone();
            self.store
                .run(pid, move |ctx| {
                    cluster.with_view(|view| {
                        // Not Active in the view: it owns nothing there, so
                        // every partition would be stamped cold, bootstrap
                        // targets included. Leave the markers alone.
                        if !active_in_view(view, cluster.self_id) {
                            return;
                        }
                        let key = cold_marker_key(pid);
                        let marked = match ctx.db.get(&ctx.meta, &key) {
                            Ok(v) => v.len() == 8,
                            Err(ondadb::OndaError::NotFound) => false,
                            Err(e) => {
                                tracing::warn!(pid, ?e, "cold marker read failed");
                                return;
                            }
                        };
                        if view.is_owner(pid, cluster.replicas_n, cluster.self_id) {
                            evidence.lock().remove(&pid);
                            if marked {
                                let _ = ctx.db.delete(&ctx.meta, &key);
                            }
                            let _ = ctx.db.delete(&ctx.meta, &cold_ae_key(pid));
                        } else if !marked {
                            evidence.lock().remove(&pid);
                            let _ = ctx.db.put(
                                &ctx.meta,
                                &key,
                                &store::now_ms().to_be_bytes(),
                                Duration::ZERO,
                            );
                            let _ = ctx.db.delete(&ctx.meta, &cold_ae_key(pid));
                        }
                    })
                })
                .await;
        }
    }

    async fn offer_cold_proof(&self, pid: Pid, peer: NodeId) {
        if !supports_cold_proof(self.mesh.peer_features(peer)) {
            return;
        }
        let epoch = self.cluster.view().epoch;
        let Ok((root, generation)) = self.partition_root_snapshot(pid).await else {
            return;
        };
        if root == 0 {
            return;
        }
        let cluster = self.cluster.clone();
        let requests = self.cold_requests.clone();
        let nonce = self
            .store
            .run(pid, move |ctx| {
                cluster.with_view(|view| {
                    if view.epoch != epoch
                        || !active_in_view(view, cluster.self_id)
                        || ctx.maintenance.generation(pid) != generation
                        || view.is_owner(pid, cluster.replicas_n, cluster.self_id)
                        || !view.owners(pid, cluster.replicas_n).contains(&peer)
                        || !view.members.iter().any(|m| {
                            m.node == peer && m.phase == marekvs_cluster::NodePhase::Active
                        })
                    {
                        return None;
                    }
                    requests.lock().issue(pid, peer, root, generation, epoch)
                })
            })
            .await;
        if let Some(nonce) = nonce {
            self.mesh
                .send_ctl(peer, PeerMsg::ColdProofRequest { pid, nonce });
        }
    }

    /// Only a consumed nonce-correlated proof can reach this path. Recheck
    /// its send-time generation/epoch on the owning shard before counting.
    async fn note_clean_cold_round(
        &self,
        pid: Pid,
        peer: NodeId,
        generation: u64,
        view_epoch: u64,
    ) {
        let cluster = self.cluster.clone();
        let evidence = self.cold_evidence.clone();
        self.store.run(pid, move |ctx| cluster.with_view(|view| {
            if view.epoch != view_epoch || ctx.maintenance.generation(pid) != generation
                || !active_in_view(view, cluster.self_id)
                || view.is_owner(pid, cluster.replicas_n, cluster.self_id)
                || !view.owners(pid, cluster.replicas_n).contains(&peer)
                || !view.members.iter().any(|m| m.node == peer && m.phase == marekvs_cluster::NodePhase::Active)
                || !matches!(ctx.db.get(&ctx.meta, &cold_marker_key(pid)), Ok(v) if v.len() == 8) { return; }
            let mut entries = evidence.lock();
            let proof = entries.entry(pid).or_insert(ColdEvidence { generation, view_epoch, rounds: 0 });
            if proof.generation != generation || proof.view_epoch != view_epoch {
                *proof = ColdEvidence { generation, view_epoch, rounds: 0 };
            }
            proof.rounds = proof.rounds.saturating_add(1);
        })).await;
    }

    /// Slow reclaim loop: drop the local copy of partitions this node has not
    /// owned for a while and that a healthy set of owners provably holds.
    ///
    /// Every condition is a fence against deleting a last copy, which is the
    /// only way this can go wrong:
    ///
    /// * the marker must be older than [`cold_purge_delay`];
    /// * at least [`cold_purge_clean_rounds`] stranded-AE exchanges must have
    ///   come back **matched** since the marker — direct evidence an owner has
    ///   our bytes, not merely time passing;
    /// * the current view must show a full `replicas_n` set of **Active**
    ///   owners, so we never purge into a degraded cluster;
    /// * no rejoin may be in progress — a rejoining node is quarantined and its
    ///   view of ownership is deliberately not trusted (T1-3).
    fn spawn_cold_purge(self: Arc<Self>) {
        tokio::spawn(async move {
            let mut tick = tokio::time::interval(Duration::from_secs(60));
            tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                tick.tick().await;
                let mut purged = 0u64;
                for pid in 0..marekvs_core::PARTITIONS as Pid {
                    match self.purge_partition(pid).await {
                        Ok(PurgeOutcome::Purged) => {
                            purged += 1;
                            self.engine.metrics.cold_purged_partitions_total.inc()
                        }
                        Ok(PurgeOutcome::Empty) => {
                            self.engine.metrics.cold_purge_empty_skips_total.inc()
                        }
                        Ok(PurgeOutcome::StaleEvidence) => {
                            self.engine.metrics.cold_purge_stale_proofs_total.inc()
                        }
                        Ok(PurgeOutcome::Ineligible) => {}
                        Err(e) => tracing::warn!(pid, error = %e, "cold purge incomplete"),
                    }
                }
                if purged > 0 {
                    // One reclaim request per sweep: 300 partitions purged in
                    // one tick are one flush, one excise and one plan.
                    let with_data = self.partitions_with_data().await;
                    self.store.reclaim.request(store::reclaim::ReclaimRequest {
                        trigger: store::reclaim::Trigger::Purge,
                        purged,
                        partitions_with_data: Some(with_data),
                    });
                }
            }
        });
    }

    /// Partitions holding live data on this node (a purged one reads as
    /// empty), for the reclaim worker's dead-bytes estimate. One bounded seek per partition, run only after a sweep that
    /// purged something; a failed probe counts as non-empty.
    pub(crate) async fn partitions_with_data(&self) -> u64 {
        let mut n = 0u64;
        for pid in 0..marekvs_core::PARTITIONS as Pid {
            let has = self
                .store
                .run(pid, move |ctx| {
                    store::partition_has_data(ctx, pid).unwrap_or(true)
                })
                .await;
            n += u64::from(has);
        }
        n
    }

    async fn purge_partition(self: &Arc<Self>, pid: Pid) -> anyhow::Result<PurgeOutcome> {
        let repl = self.clone();
        let outcome = self
            .store
            .run(pid, move |ctx| {
                // Hold placement stable throughout proof, probe and commit. The
                // shard excludes all audited same-partition production writers,
                // including the visible-before-postcommit-observer window.
                repl.cluster.with_view(|view| {
                    let rejoin = repl.rejoin.lock();
                    let eligible = !rejoin.active
                        && cold_purge_eligible(
                            view,
                            pid,
                            repl.cluster.replicas_n,
                            repl.store.node_id,
                        );
                    let mut evidence = repl.cold_evidence.lock();
                    purge_if_eligible(
                        ctx,
                        pid,
                        store::now_ms(),
                        cold_purge_delay().as_millis() as u64,
                        cold_purge_clean_rounds(),
                        view.epoch,
                        eligible,
                        evidence.get_mut(&pid),
                    )
                })
            })
            .await?;
        // Disk is reclaimed by the store's reclaim worker, once per sweep
        // (`spawn_cold_purge`). An excise here would be a no-op: the range
        // tombstone is still in the memtable, and excise only trusts durable
        // fragments.
        Ok(outcome)
    }

    fn complete_rejoin_pid(&self, pid: Pid) {
        let done = {
            let mut r = self.rejoin.lock();
            if !r.active || r.mode != RejoinMode::Outage {
                return;
            }
            r.unsynced.remove(&pid);
            tracing::debug!(pid, remaining = r.unsynced.len(), "rejoin pid synced");
            r.scoped && r.unsynced.is_empty()
        };
        self.gate.lock().rejoin_pending.remove(&pid);
        if done {
            self.finish_rejoin();
        }
    }

    /// Retry tick for the join gate: re-run the bootstrap sweep while
    /// anything is pending, so a dead donor or a not-yet-dialed bulk conn
    /// cannot stall the join forever.
    fn spawn_join_retry(self: Arc<Self>) {
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(Duration::from_secs(2)).await;
                let idle = {
                    let g = self.gate.lock();
                    g.bootstrap_pending.is_empty() && g.resume_pids.is_empty()
                };
                if idle {
                    continue;
                }
                let view = self.cluster.view();
                self.request_bootstraps(&view).await;
            }
        });
    }

    fn spawn_peer_events(self: Arc<Self>, mut rx: mpsc::UnboundedReceiver<(NodeId, bool)>) {
        tokio::spawn(async move {
            while let Some((peer, connected)) = rx.recv().await {
                if connected {
                    // Tell the peer where we are in THEIR sequence stream.
                    let seq = self.applied_seq(peer).await;
                    self.mesh.send_ctl(
                        peer,
                        PeerMsg::ResumeFrom {
                            origin: self.store.node_id,
                            seq,
                        },
                    );
                } else {
                    // Their leases die with the connection (design/04).
                    self.interest.lock().remove_peer(peer);
                    // Nothing queued on the dead connection can be acked; a
                    // vanished peer must not hold its window full forever.
                    if let Some(flow) = self.flows.lock().get_mut(&peer) {
                        flow.clear_inflight();
                    }
                    self.seed_peer_down(peer).await;
                }
            }
        });
    }

    /// Periodically persist the ring high-water mark so a restart can resume
    /// the seq space above every consumer cursor (paired with the restart
    /// jump in ReplEngine::start).
    fn spawn_ring_hw(self: Arc<Self>) {
        tokio::spawn(async move {
            let mut persisted = 0u64;
            loop {
                tokio::time::sleep(Duration::from_secs(1)).await;
                let last = self.ring.last_seq();
                if last != persisted {
                    persisted = last;
                    self.store
                        .run(0, move |ctx| {
                            let _ = ctx.db.put(
                                &ctx.meta,
                                RING_HW_KEY,
                                &last.to_be_bytes(),
                                Duration::ZERO,
                            );
                        })
                        .await;
                }
            }
        });
    }

    fn spawn_sender(self: Arc<Self>) {
        tokio::spawn(async move {
            // Registered before each pump, so a push that lands while the pump
            // runs wakes the next one (`notify_waiters` stores no permit; the
            // old loop slept until the next write or tick in that case).
            let notify = &self.ring.notify;
            let mut notified = std::pin::pin!(notify.notified());
            notified.as_mut().enable();
            loop {
                let woken = tokio::select! {
                    _ = notified.as_mut() => true,
                    _ = tokio::time::sleep(SENDER_TICK) => false,
                };
                if woken {
                    self.linger().await;
                }
                notified.set(notify.notified());
                notified.as_mut().enable();
                self.pump_peers();
            }
        });
    }

    /// After a ring notify, give the batch up to the linger to fill: return
    /// as soon as every connected peer has a full pump's worth of entries
    /// waiting, or when the linger runs out. `MAREKVS_REPL_LINGER_US`.
    async fn linger(&self) {
        let linger = Duration::from_micros(self.linger_us.load(Ordering::Relaxed));
        linger_until(&self.ring, linger, || self.batch_full()).await;
    }

    /// Every connected peer has at least one full batch (BATCH_MAX_OPS ring
    /// entries or BATCH_MAX_BYTES) past its cursor, so waiting longer cannot
    /// make the next frame any fuller. A peer without a flow yet starts at
    /// the ring head and has nothing to wait for.
    fn batch_full(&self) -> bool {
        let peers = self.mesh.connected_peers();
        if peers.is_empty() {
            return true;
        }
        let cursor = {
            let flows = self.flows.lock();
            peers
                .iter()
                .filter_map(|p| flows.get(p).map(|f| f.sent))
                .max()
        };
        match cursor {
            None => true,
            Some(c) => self.ring.backlog_reaches(c, BATCH_MAX_OPS, BATCH_MAX_BYTES),
        }
    }

    /// Drain new ring entries to every connected peer under the fan-out rule.
    fn pump_peers(&self) {
        let peers = self.mesh.connected_peers();
        if peers.is_empty() {
            return;
        }
        let view = self.cluster.view();
        let n = self.cluster.replicas_n;
        let last = self.ring.last_seq();
        let window = repl_window_bytes();
        for peer in peers {
            // Window gate + cursor snapshot. A full window = unacked bytes in
            // flight to a slow peer: stall THIS lane only, others unaffected.
            let cursor = {
                let mut flows = self.flows.lock();
                let flow = flows.entry(peer).or_insert_with(|| {
                    // Older entries are not re-sent on this path.
                    *self.last_ring_gap.lock() = Some(Instant::now());
                    PeerFlow::at(last)
                });
                if flow.window_full(window) {
                    // Count every skipped pass: trickling acks reset the
                    // stall clock below, so a duration-gated counter would
                    // stay 0 under exactly the slow-peer condition it
                    // exists to expose. The 5 s rule gates the LOG only.
                    self.engine.metrics.repl_window_stalls_total.inc();
                    match flow.stalled_since {
                        None => flow.stalled_since = Some(Instant::now()),
                        Some(t) if !flow.stall_warned && t.elapsed() >= STALL_WARN => {
                            flow.stall_warned = true;
                            tracing::warn!(
                                peer,
                                inflight_bytes = flow.inflight_bytes,
                                acked = flow.acked,
                                sent = flow.sent,
                                "replication window full for >{STALL_WARN:?}: peer slow or not acking"
                            );
                        }
                        _ => {}
                    }
                    continue;
                }
                flow.sent
            };
            if cursor >= last {
                continue;
            }
            let (entries, gap) = self.ring.read_after(cursor, BATCH_MAX_OPS);
            if gap {
                tracing::warn!(peer, cursor, "ring gap for peer; relying on anti-entropy");
                *self.last_ring_gap.lock() = Some(Instant::now());
                if entries.is_empty() {
                    // The whole stretch after the cursor is gone (e.g. the
                    // ring restarted far above it after a restore raised
                    // ring:hw): skip it, so the gap is reported once rather
                    // than on every pump until the next local write.
                    let mut flows = self.flows.lock();
                    if let Some(flow) = flows.get_mut(&peer) {
                        if flow.sent == cursor {
                            flow.sent = last;
                        }
                    }
                }
            }
            if entries.is_empty() {
                continue;
            }
            let first_seq = entries.first().unwrap().seq;
            let interest = self.interest.lock();
            // Walk entries, deciding per entry whether it goes to `peer`.
            // CRITICAL: an entry whose partition has an EMPTY owner set means
            // the membership view has not converged (e.g. peers still gossiped
            // as Joining right after boot) — advancing the cursor past it
            // would drop the push permanently and demote convergence to
            // anti-entropy latency. Defer instead: stop here, keep the cursor
            // before this entry, retry on the next pump with a fresher view.
            let mut ops: Vec<ReplOp> = Vec::new();
            let mut new_cursor = cursor;
            let mut batch_bytes: usize = 0;
            for e in entries {
                let Some(p) = ikey::parse(&e.op.ikey) else {
                    new_cursor = e.seq;
                    continue;
                };
                let owners = view.owners(p.pid, n);
                if owners.is_empty() || (owners.len() == 1 && owners[0] == self.store.node_id) {
                    let others = view.members.iter().any(|m| m.node != self.store.node_id);
                    if others {
                        // Members exist but none placement-eligible yet:
                        // unconverged view → defer this entry.
                        break;
                    }
                    // Genuinely alone: nothing to push, safe to advance.
                    new_cursor = e.seq;
                    continue;
                }
                new_cursor = e.seq;
                let is_h1 = view.h1(p.pid, n) == Some(self.store.node_id);
                // homes: only ops we originated
                let mut send = e.origin == self.store.node_id
                    && owners.contains(&peer)
                    && peer != self.store.node_id;
                // interest fan-out: only H1 forwards, never back to origin
                if !send && is_h1 && e.origin != peer && !owners.contains(&peer) {
                    if let Some(subs) = interest.subs(p.pid, p.userkey) {
                        if subs.get(&peer).is_some_and(|exp| *exp > Instant::now()) {
                            send = true;
                        }
                    }
                }
                if send {
                    batch_bytes += e.op.ikey.len() + e.op.value.len();
                    ops.push(e.op);
                    // Byte cap: a 256-op batch of large values can exceed
                    // MAX_FRAME (8 MiB); encode then fails in the writer task
                    // and the frame is dropped SILENTLY — a hole even the ack
                    // window cannot see (later cumulative acks cover it).
                    // Stop the batch here; the next pump continues after it.
                    if batch_bytes >= BATCH_MAX_BYTES {
                        break;
                    }
                }
            }
            drop(interest);
            if ops.is_empty() {
                // Nothing for this peer in the covered stretch: advance the
                // cursor freely — nothing is in flight, the window is
                // untouched, so filtered-only streams never stall.
                let mut flows = self.flows.lock();
                if let Some(flow) = flows.get_mut(&peer) {
                    if flow.sent == cursor {
                        flow.sent = new_cursor;
                    }
                }
                tracing::debug!(peer, cursor, new_cursor, "pump: entries filtered to zero");
                continue;
            }
            tracing::debug!(peer, n = ops.len(), "pump: sending ReplBatch");
            let op_count = ops.len() as u64;
            let sent_ok = self.mesh.send_ctl(
                peer,
                PeerMsg::Repl(ReplBatch {
                    origin: self.store.node_id,
                    first_seq,
                    last_seq: new_cursor,
                    ops,
                    implicit_sub: false,
                }),
            );
            let mut flows = self.flows.lock();
            let Some(flow) = flows.get_mut(&peer) else {
                continue;
            };
            if sent_ok {
                // Advance only if no ResumeFrom rewound the cursor while we
                // were sending — a rewind is authoritative and the ring will
                // re-serve (merges are idempotent, double delivery is safe).
                if flow.sent == cursor {
                    flow.on_send(new_cursor, batch_bytes);
                }
                self.engine.metrics.repl_batches_sent_total.inc();
                self.engine.metrics.repl_ops_sent_total.inc_by(op_count);
            } else {
                // Writer queue full or peer gone: the cursor did NOT move, so
                // the ring re-serves this stretch on the next pump. This was
                // previously a silent drop demoted to anti-entropy latency.
                self.engine.metrics.repl_send_failures_total.inc();
            }
        }
    }

    /// Max unshipped-or-unacked ring backlog across connected peers
    /// (0 = fully drained). The SIGTERM drain polls this so a leaving node
    /// does not exit with acked-but-unshipped writes only it holds; counting
    /// in-flight batches makes "drained" mean the peer APPLIED them, not
    /// merely that they entered a writer queue.
    pub fn pending_backlog(&self) -> u64 {
        let last = self.ring.last_seq();
        let flows = self.flows.lock();
        self.mesh
            .connected_peers()
            .iter()
            .map(|p| match flows.get(p) {
                Some(f) => last.saturating_sub(f.sent) + u64::from(!f.inflight.is_empty()),
                None => 0,
            })
            .max()
            .unwrap_or(0)
    }

    /// Newest replication-ring sequence number. Every write committed on this
    /// node before the call has a number at or below it.
    pub fn ring_seq(&self) -> u64 {
        self.ring.last_seq()
    }

    /// Peers with a live mesh connection.
    pub fn connected_peers(&self) -> Vec<NodeId> {
        self.mesh.connected_peers()
    }

    /// Whether everything up to ring sequence `seq` is also held by another
    /// home replica, so an external source may forget it. Conservative: every
    /// connected peer must have acknowledged that stretch, and every partition
    /// with another home must have one connected. Writes a peer missed because
    /// the ring overran reach it by anti-entropy, whose published bound is
    /// 15 s; nothing is confirmed for twice that after a gap.
    pub fn replicated_through(&self, seq: u64) -> bool {
        const GAP_HOLD: Duration = Duration::from_secs(30);
        if self
            .last_ring_gap
            .lock()
            .is_some_and(|at| at.elapsed() < GAP_HOLD)
        {
            return false;
        }
        let peers = self.mesh.connected_peers();
        {
            let flows = self.flows.lock();
            if !peers
                .iter()
                .all(|p| flows.get(p).is_some_and(|f| f.delivered(seq)))
            {
                return false;
            }
        }
        let view = self.cluster.view();
        (0..marekvs_core::PARTITIONS).all(|pid| {
            let owners = view.owners(pid, self.cluster.replicas_n);
            let mut others = owners
                .iter()
                .filter(|o| **o != self.store.node_id)
                .peekable();
            others.peek().is_none() || others.any(|o| peers.contains(o))
        })
    }

    fn spawn_ae(self: Arc<Self>) {
        tokio::spawn(async move {
            let mut round = 0u64;
            loop {
                let jitter = self.pseudo_rand() % 2000;
                tokio::time::sleep(AE_ROUND + Duration::from_millis(jitter)).await;
                self.gc_interest();
                self.engine.metrics.ae_rounds_total.inc();
                round = round.wrapping_add(1);
                self.sync_repair_delays();
                let owned = self.cluster.owned_pids();
                let view = self.cluster.view();
                let n = self.cluster.replicas_n;
                // Optional per-round cap on huge ownership sets: a rotating
                // window still covers every pid across successive rounds.
                let cap = ae_partitions_per_round();
                let probe: Vec<Pid> = if cap > 0 && owned.len() > cap {
                    let start = (round as usize).wrapping_mul(cap) % owned.len();
                    owned
                        .iter()
                        .cycle()
                        .skip(start)
                        .take(cap)
                        .copied()
                        .collect()
                } else {
                    owned.clone()
                };
                for pid in probe {
                    // Gained through a lost owner: its repair (this exchange)
                    // is what the delay defers. Offered push-only below.
                    if self.repair.lock().is_delayed(pid) {
                        continue;
                    }
                    let owners = view.owners(pid, n);
                    let others: Vec<NodeId> = owners
                        .into_iter()
                        .filter(|o| *o != self.store.node_id)
                        .collect();
                    let Some(peer) = self.ae_peer(pid, &others) else {
                        continue;
                    };
                    // Offering a root we could not compute would advertise an
                    // empty partition and invite the peer to "repair" us.
                    let Ok(root) = self.partition_root_cached(pid).await else {
                        self.engine.metrics.ae_scan_failures_total.inc();
                        continue;
                    };
                    self.mesh.send_ctl(peer, PeerMsg::MerkleRoot { pid, root });
                }
                // Stranded-record AE (chaos findings): every few rounds, also
                // exchange roots for pids we hold data for but do NOT own.
                // Owners-only AE has a structural blind spot — when unshipped
                // ring entries die with a crashed process, the owners AGREE
                // with each other and the origin's copy is invisible forever.
                // The exchange is push-only (no_backfill) so a non-owner
                // never accumulates partition data it merely offered to.
                if round.is_multiple_of(3) && !self.rejoin.lock().active {
                    let owned_set: std::collections::HashSet<Pid> = owned.iter().copied().collect();
                    for pid in 0..marekvs_core::PARTITIONS as Pid {
                        // A delayed gained partition is treated like stranded
                        // data: what we hold (writes taken as an owner) is
                        // offered to a settled owner, nothing is pulled.
                        let delayed = self.repair.lock().is_delayed(pid);
                        if owned_set.contains(&pid) && !delayed {
                            continue;
                        }
                        let mut owners = view.owners(pid, n);
                        owners.retain(|o| *o != self.store.node_id);
                        if owners.is_empty() {
                            continue;
                        }
                        let Ok(root) = self.partition_root_cached(pid).await else {
                            self.engine.metrics.ae_scan_failures_total.inc();
                            continue;
                        };
                        if root == 0 {
                            continue; // no local data for this pid
                        }
                        let Some(peer) = self.ae_peer(pid, &owners) else {
                            continue;
                        };
                        self.mesh.send_ctl(peer, PeerMsg::MerkleRoot { pid, root });
                        if !delayed {
                            self.offer_cold_proof(pid, peer).await;
                        }
                    }
                }
            }
        });
    }

    fn gc_interest(&self) {
        self.interest.lock().gc(Instant::now());
    }

    /// Cached partition Merkle root: recompute (one partition scan) only
    /// when the pid was written since the last compute, or the entry aged
    /// past AE_ROOT_CACHE_TTL (ondadb's TTL purge bypasses the commit
    /// hook). Quiescent partitions cost no I/O per AE round — previously
    /// the full keyspace was re-hashed every ~5 s.
    async fn partition_root_cached(&self, pid: Pid) -> ae::AeResult<u64> {
        self.partition_root_snapshot(pid)
            .await
            .map(|(root, _)| root)
    }

    async fn partition_root_snapshot(&self, pid: Pid) -> ae::AeResult<(u64, u64)> {
        self.partition_root_full(pid)
            .await
            .map(|(root, generation, _)| (root, generation))
    }

    /// [`partition_root_snapshot`](Self::partition_root_snapshot), plus the
    /// bucket digests when this call computed the root (a cache hit has
    /// none), so a responder can reuse them instead of scanning again.
    async fn partition_root_full(&self, pid: Pid) -> ae::AeResult<(u64, u64, Option<Vec<u64>>)> {
        if !self.ae_dirty.lock().contains(&pid) {
            if let Some((root, generation, at)) = self.ae_roots.lock().get(&pid) {
                if *generation == self.store.partition_generation(pid)
                    && at.elapsed() < AE_ROOT_CACHE_TTL
                {
                    return Ok((*root, *generation, None));
                }
            }
        }
        self.partition_root_scan(pid)
            .await
            .map(|(root, generation, digests)| (root, generation, Some(digests)))
    }

    fn cache_root(&self, pid: Pid, root: u64, generation: u64) {
        self.ae_roots
            .lock()
            .insert(pid, (root, generation, Instant::now()));
    }

    /// Compute the root by a scan, whatever is cached, and cache it.
    async fn partition_root_scan(&self, pid: Pid) -> ae::AeResult<(u64, u64, Vec<u64>)> {
        // Clear BEFORE scanning: writes landing mid-scan re-mark the pid,
        // so an invalidation can never be lost (worst case: one extra scan).
        self.ae_dirty.lock().remove(&pid);
        // The generation comes from the scan job itself, so the pair is exact
        // however busy the partition is. (It used to be read off-shard before
        // and after the job, and any commit in between failed the round: a
        // partition under steady writes could go without a root for as long
        // as the writes lasted.) A root for a generation that has since moved
        // on is still cached; the lookup above simply will not use it.
        let (root, generation, digests) =
            match ae::bucket_digests_at_generation(&self.store, pid).await {
                Ok((digests, generation)) => (ae::root_of(&digests), generation, digests),
                Err(e) => {
                    // A root computed from a partial scan must never be cached: it
                    // would be trusted for AE_ROOT_CACHE_TTL and, for a scan that
                    // failed early, it is exactly the "partition is empty"
                    // sentinel. Re-mark the pid so the next round rescans it.
                    self.ae_dirty.lock().insert(pid);
                    return Err(e);
                }
            };
        self.cache_root(pid, root, generation);
        self.engine.metrics.ae_digest_scans_total.inc();
        Ok((root, generation, digests))
    }

    // ------------------------------------------------------------------
    // incoming messages
    // ------------------------------------------------------------------

    fn spawn_incoming(self: Arc<Self>, mut rx: mpsc::Receiver<(NodeId, PeerMsg)>) {
        tokio::spawn(async move {
            let mut batch = Vec::with_capacity(INCOMING_BATCH);
            while rx.recv_many(&mut batch, INCOMING_BATCH).await > 0 {
                for (peer, msg) in coalesce_buckets(&mut batch) {
                    self.handle(peer, msg).await;
                }
            }
        });
    }

    async fn handle(self: &Arc<Self>, peer: NodeId, msg: Incoming) {
        match msg {
            Incoming::Msg(msg) => self.handle_msg(peer, msg).await,
            Incoming::Keys { pid, .. } | Incoming::Request { pid, .. }
                if pid >= marekvs_core::PARTITIONS as Pid =>
            {
                tracing::warn!(peer, "ignoring peer message with invalid partition");
            }
            Incoming::Keys {
                pid,
                no_backfill,
                buckets,
            } => {
                self.handle_bucket_keys(peer, pid, buckets, no_backfill)
                    .await
            }
            Incoming::Request { pid, buckets } => {
                self.handle_request_keys(peer, pid, buckets).await
            }
        }
    }

    /// Compare a peer's entries for the differing buckets of `pid` with ours:
    /// push what we hold newer, request what it does.
    async fn handle_bucket_keys(
        &self,
        peer: NodeId,
        pid: Pid,
        buckets: Vec<(u8, Vec<ae::BucketEntry>)>,
        no_backfill: bool,
    ) {
        // Stranded exchange: never GROW the non-owner's cache, but DO refresh
        // records it already holds (it offered them). A stale non-owner cache
        // otherwise serves lease-valid stale reads for up to the 60 s lease —
        // e.g. a delete it missed while ownership flapped through a partition
        // (chaos: partition_no_resurrect).
        let offered: Option<HashSet<u64>> = no_backfill.then(|| {
            let entries = buckets.iter().flat_map(|(_, e)| e);
            entries.map(|(h, _, _)| *h).collect()
        });
        let Ok(diffs) = ae::diff_buckets(&self.store, pid, buckets).await else {
            // A partial diff both under-pushes and over-requests; the
            // next round recomputes it from a complete scan.
            self.engine.metrics.ae_scan_failures_total.inc();
            return;
        };
        // Never push what a quarantined node holds (see `quarantined`), nor a
        // partition a forced seed finish could not purge: only pull what it
        // lacks.
        let may_push = !(self.quarantined() || self.seed_unpurged(pid));
        let mut push = Vec::new();
        for diff in diffs {
            if may_push {
                push.extend(diff.push);
            }
            if !diff.want.is_empty() {
                self.mesh.send_ctl(
                    peer,
                    PeerMsg::RequestKeys {
                        pid,
                        bucket: diff.bucket,
                        ikey_hashes: diff.want,
                    },
                );
            }
        }
        if let Some(offered) = offered {
            push.retain(|op| offered.contains(&xxhash_rust::xxh3::xxh3_64(&op.ikey)));
        }
        if !push.is_empty() {
            self.send_repair_ops(peer, pid, push);
        }
    }

    /// Serve the records a peer asked for after comparing buckets.
    async fn handle_request_keys(&self, peer: NodeId, pid: Pid, buckets: Vec<(u8, Vec<u64>)>) {
        // The rejoin branch below DELETES every record in `ops`, and the
        // serve branch treats it as the complete answer to the peer's
        // request. A partial scan must reach neither.
        let rejoin_drop = || {
            let (rejoin_active, rejoin_home) = {
                let r = self.rejoin.lock();
                (r.active, r.unsynced.contains(&pid))
            };
            (
                rejoin_active,
                rejoin_active && rejoin_home && self.cluster.future_co_owners(pid).contains(&peer),
            )
        };
        // Evidence for the rejoin deletion is read on the shard, never
        // through a view; serving may use one.
        let mode = if rejoin_drop().1 {
            ae::ReadMode::OnShard
        } else {
            ae::ReadMode::Auto
        };
        let Ok(ops) = ae::records_by_hash(&self.store, pid, &buckets, mode).await else {
            self.engine.metrics.ae_scan_failures_total.inc();
            return;
        };
        let (rejoin_active, drop_extras) = rejoin_drop();
        if drop_extras && mode != ae::ReadMode::OnShard {
            // The rejoin state changed under the read (it never
            // starts mid-run today). Answer nothing; the co-owner
            // asks again next round and the read is then on-shard.
            return;
        }
        if drop_extras {
            // gc_grace rejoin: every record our CO-OWNER requests
            // from an unsynced home partition is dropped
            // UNCONDITIONALLY (Cassandra's down-past-gc_grace rule).
            // A node down longer than gc_grace received nothing while
            // down, so everything it holds predates its crash; the
            // co-owner had the whole outage to converge and is
            // authoritative. A record it lacks (hence requests) is
            // either a replicated-then-deleted resurrection or a
            // never-shipped write forfeit by the rule — both drop.
            //
            // (An earlier HLC-vs-last-heartbeat gate left records
            // written in the seconds between the final heartbeat and
            // the crash neither dropped nor served — the partition
            // root then never re-matched and the rejoin hung forever.
            // The co-owner restriction is what makes unconditional
            // drop safe: any OTHER requester — e.g. a crash-era owner
            // still re-replicating — legitimately lacks most of the
            // partition and is refused below WITHOUT deletion.)
            let mut dropped = 0u64;
            for op in ops {
                let ik = op.ikey;
                let shed = self
                    .store
                    .run(pid, move |ctx| {
                        let _g = store::suppress_commit_hook();
                        // With the record's node-local derived state:
                        // a plain delete left a zset member's score
                        // index entry behind for good.
                        seed::shed_record(ctx, &ik);
                        // A failed read fenced the delete.
                        !store::fault::job_failed()
                    })
                    .await;
                dropped += u64::from(shed);
            }
            if dropped > 0 {
                self.engine
                    .metrics
                    .rejoin_dropped_records_total
                    .inc_by(dropped);
                tracing::info!(pid, dropped, "rejoin: dropped stale extra records");
            }
        } else if rejoin_active {
            // While rejoining, NEVER serve records to anyone else:
            // - home pids to a non-co-owner (e.g. a crash-era owner
            //   being re-replicated): our records may be stale
            //   post-gc_grace state — serving them is the
            //   resurrection vector via a third party. Refuse, but
            //   do NOT delete (only the co-owner's want-set is
            //   proof of "extras only we hold").
            // - non-home stranded data: refuse but keep — it may be
            //   the last copy of validly-unshipped writes. (After
            //   Active, stranded-AE resumes; documented residual.)
        } else if !ops.is_empty() {
            self.send_repair_ops(peer, pid, ops);
        }
    }

    async fn handle_msg(self: &Arc<Self>, peer: NodeId, msg: PeerMsg) {
        // Wire pids are u16, but runtime arrays contain exactly 4096 entries.
        // Drop malformed frames before any generation or placement lookup.
        if !valid_message_partition(&msg) {
            tracing::warn!(peer, "ignoring peer message with invalid partition");
            return;
        }
        match msg {
            PeerMsg::ColdProofRequest { pid, nonce } => {
                if !supports_cold_proof(self.mesh.peer_features(peer)) {
                    return;
                }
                let view = self.cluster.view();
                if !view.is_owner(pid, self.cluster.replicas_n, self.store.node_id)
                    || !view.members.iter().any(|m| {
                        m.node == self.store.node_id
                            && m.phase == marekvs_cluster::NodePhase::Active
                    })
                {
                    return;
                }
                let Ok((root, _)) = self.partition_root_snapshot(pid).await else {
                    return;
                };
                self.mesh
                    .send_ctl(peer, PeerMsg::ColdProofResponse { pid, nonce, root });
            }
            PeerMsg::ColdProofResponse { pid, nonce, root } => {
                if !supports_cold_proof(self.mesh.peer_features(peer)) {
                    return;
                }
                let pending = self.cold_requests.lock().take(pid, peer, nonce);
                if let Some(pending) = pending.filter(|pending| pending.root == root) {
                    self.note_clean_cold_round(pid, peer, pending.generation, pending.view_epoch)
                        .await;
                }
            }
            // Consumed by the mesh reader; never reaches the engine.
            PeerMsg::Hello { .. }
            | PeerMsg::Fragment { .. }
            | PeerMsg::AuthChallenge { .. }
            | PeerMsg::AuthProof { .. } => {}
            PeerMsg::Repl(batch) => {
                tracing::debug!(peer, n = batch.ops.len(), "recv ReplBatch");
                self.engine.metrics.repl_batches_received_total.inc();
                self.engine
                    .metrics
                    .repl_ops_applied_total
                    .inc_by(batch.ops.len() as u64);
                // Seed mode: a joiner is no owner, so a batch reaches it only
                // through a peer's stale view of this node id (its previous
                // incarnation was a member). The re-ship starts from cursor 0
                // (the scrub removed `cur:*`) and stops wherever the peer's
                // view catches up, so it can deliver an old SET without the
                // DEL that followed it, whose tombstone has long expired: a
                // live record no owner holds, landing after its partition was
                // verified. Drop it and ack; anything real is healed by
                // anti-entropy after Active, like every write during a join.
                let skip = self.seed_active();
                if skip {
                    tracing::debug!(
                        peer,
                        n = batch.ops.len(),
                        "seed mode: replication batch dropped"
                    );
                }
                for op in batch.ops.iter().filter(|_| !skip) {
                    // A fault is logged by the apply; AE repairs it.
                    let _ = self.apply_op_from(op.clone(), Some(batch.origin)).await;
                }
                if batch.implicit_sub && !skip {
                    self.register_interest_ops(peer, &batch.ops);
                }
                // Ack/persist the seq the batch COVERS (incl. entries the
                // sender filtered out for us), not first_seq + count: the
                // sender's window drains against its cursor, and ResumeFrom
                // must not rewind over filtered-only stretches.
                self.store_applied_seq(peer, batch.last_seq).await;
                self.mesh.send_ctl(
                    peer,
                    PeerMsg::AckSeq {
                        origin: self.store.node_id,
                        seq: batch.last_seq,
                    },
                );
            }
            PeerMsg::AckSeq { seq, .. } => {
                if let Some(flow) = self.flows.lock().get_mut(&peer) {
                    flow.on_ack(seq);
                }
            }
            PeerMsg::ResumeFrom { seq, .. } => {
                // Reconnect: the peer's persisted applied-seq is authoritative;
                // in-flight accounting from the dead connection is void.
                self.flows.lock().insert(peer, PeerFlow::at(seq));
            }
            PeerMsg::Fetch { ikey, .. } | PeerMsg::Check { ikey, .. }
                if self.quarantined()
                    || ikey::parse(&ikey).is_some_and(|p| self.seed_unpurged(p.pid)) =>
            {
                tracing::debug!(peer, "quarantined: read-through request ignored");
            }
            PeerMsg::FetchCollection { userkey, .. }
                if self.quarantined() || self.seed_unpurged(marekvs_core::pid_of(&userkey)) =>
            {
                // A quarantined node (gc_grace rejoin, seed mode) serves
                // nothing it holds: a peer still holding a view from this
                // node id's previous incarnation can address it as an owner,
                // and a reply would put unverified records into that peer's
                // cache, from where stranded-record AE pushes them to the
                // owners. Silence makes the peer try the next owner.
                tracing::debug!(peer, "quarantined: read-through request ignored");
            }
            PeerMsg::Fetch { id, ikey } => {
                let k = ikey.clone();
                let read = self
                    .store
                    .run(ikey::parse(&ikey).map(|p| p.pid).unwrap_or(0), move |ctx| {
                        store::try_get_raw(ctx, &k)
                    })
                    .await;
                // A failed read is not "absent": the requester would cache
                // that under a lease and serve nil. Stay silent so it times
                // out and tries the next owner.
                let Ok(value) = read else {
                    tracing::warn!(peer, "read-through fetch: local read failed; not answering");
                    return;
                };
                self.mesh.send_ctl(
                    peer,
                    PeerMsg::FetchResp {
                        id,
                        value,
                        lease_ms: INTEREST_LEASE.as_millis() as u64,
                    },
                );
            }
            PeerMsg::FetchCollection { id, userkey } => {
                // Our copy of a gained, unrepaired partition may lack the key,
                // and the requester caches an answer under a lease. Silence
                // makes it try the next owner.
                if self.gained_unrepaired(marekvs_core::pid_of(&userkey)) {
                    return;
                }
                self.engine.metrics.fetches_served_total.inc();
                // Do not answer with a partial collection: the requester caches
                // the response under an INTEREST_LEASE and would serve the
                // missing elements as absent for the whole lease. Staying
                // silent makes it time out and retry.
                let Ok(ops) = self.collect_userkey_records(&userkey).await else {
                    self.engine.metrics.scan_errors_total.inc();
                    return;
                };
                self.register_interest(peer, &userkey);
                self.mesh.send_ctl(
                    peer,
                    PeerMsg::FetchCollectionResp {
                        id,
                        ops,
                        lease_ms: INTEREST_LEASE.as_millis() as u64,
                    },
                );
            }
            PeerMsg::Check { id, ikey, hlc } => {
                let k = ikey.clone();
                let read = self
                    .store
                    .run(ikey::parse(&ikey).map(|p| p.pid).unwrap_or(0), move |ctx| {
                        store::try_get_raw(ctx, &k)
                    })
                    .await;
                // As for Fetch: "nothing newer" is an answer, an error is not.
                let Ok(local) = read else {
                    tracing::warn!(peer, "read-through check: local read failed; not answering");
                    return;
                };
                let newer = local.filter(|v| Envelope::decode(v).is_some_and(|(e, _)| e.hlc > hlc));
                self.mesh.send_ctl(
                    peer,
                    PeerMsg::CheckResp {
                        id,
                        newer,
                        lease_ms: INTEREST_LEASE.as_millis() as u64,
                    },
                );
            }
            PeerMsg::FetchResp { id, .. }
            | PeerMsg::FetchCollectionResp { id, .. }
            | PeerMsg::CheckResp { id, .. }
            | PeerMsg::BudgetReserveResp { id, .. }
            | PeerMsg::BudgetCloseResp { id, .. }
            | PeerMsg::StreamGroupResp { id, .. } => {
                if let Some(tx) = self.pending.lock().remove(&id) {
                    let _ = tx.send(msg);
                }
            }
            PeerMsg::StreamGroupCmd { id, args } => {
                // Off the incoming loop: one slow command must not hold up
                // every other message from every peer.
                let me = self.clone();
                tokio::spawn(async move {
                    let reply =
                        marekvs_engine::cmd::xgroup::serve_forwarded(&me.engine, args).await;
                    me.mesh.send_ctl(
                        peer,
                        PeerMsg::StreamGroupResp {
                            id,
                            reply: reply.encode_wire(),
                        },
                    );
                });
            }
            PeerMsg::BudgetReserve {
                id,
                key,
                amount,
                ttl_ms,
                reqid,
            } => {
                // Forwarded grant: this node grants from ITS OWN escrow slot,
                // completing the durable-before-publish pipeline before the
                // response leaves (design/13).
                let result = marekvs_engine::cmd::budget::serve_remote_reserve(
                    &self.engine,
                    &key,
                    amount,
                    ttl_ms,
                    reqid,
                )
                .await
                .map(|g| BudgetGrantWire {
                    token: g.token.into_bytes(),
                    amount: g.amount,
                    deadline_ms: g.deadline_ms,
                })
                .map_err(budget_err_to_wire);
                self.mesh
                    .send_ctl(peer, PeerMsg::BudgetReserveResp { id, result });
            }
            PeerMsg::BudgetClose {
                id,
                key,
                token,
                spent,
                draw,
                release,
            } => {
                let tid = marekvs_core::budget::TokenId {
                    gen: token.gen,
                    hlc: token.hlc,
                    node: token.node,
                    epoch: token.epoch,
                };
                let result = marekvs_engine::cmd::budget::serve_remote_close(
                    &self.engine,
                    &key,
                    tid,
                    spent,
                    draw,
                    release,
                )
                .await
                .map_err(budget_err_to_wire);
                self.mesh
                    .send_ctl(peer, PeerMsg::BudgetCloseResp { id, result });
            }
            PeerMsg::InterestRenew { keys, .. } => {
                for k in keys {
                    self.register_interest(peer, &k);
                }
            }
            PeerMsg::MerkleRoot { pid, root } => {
                // A delayed gained partition takes part in no exchange: its
                // repair is what the delay defers. Silence is the answer a
                // failed scan gets too; the peer tries again next round.
                if self.repair.lock().is_delayed(pid) {
                    return;
                }
                // Staying silent is the only safe answer to a failed scan here.
                // Replying MerkleRootMatch would let a rejoining peer mark the
                // partition synced against a digest we never computed, and
                // replying with zeroed buckets would invite it to "repair" data
                // we in fact hold. Either way the peer retries next round.
                let Ok((ours, _, fresh)) = self.partition_root_full(pid).await else {
                    self.engine.metrics.ae_scan_failures_total.inc();
                    return;
                };
                if ours != root {
                    // Reuse the digests the root was just computed from; only
                    // a cached root needs a second scan.
                    let digests = match fresh {
                        Some(d) => d,
                        None => match self.partition_root_scan(pid).await {
                            // The cached root was out of date, not the
                            // partition: the storage TTL purges records
                            // without marking it dirty.
                            Ok((fresh, _, _)) if fresh == root => {
                                self.mesh.send_ctl(peer, PeerMsg::MerkleRootMatch { pid });
                                return;
                            }
                            Ok((_, _, digests)) => digests,
                            Err(_) => {
                                self.engine.metrics.ae_scan_failures_total.inc();
                                return;
                            }
                        },
                    };
                    self.mesh
                        .send_ctl(peer, PeerMsg::MerkleBuckets { pid, digests });
                } else {
                    self.mesh.send_ctl(peer, PeerMsg::MerkleRootMatch { pid });
                }
            }
            PeerMsg::MerkleRootMatch { pid } => {
                // gc_grace rejoin: this partition is confirmed in sync with
                // a healthy owner; no-op outside a rejoin.
                self.complete_rejoin_pid(pid);
                // Cold purge (T2-9): for a partition we no longer own, a match
                // is direct evidence that an owner holds exactly our bytes —
                // the evidence the purge fence requires.
                // Rootless acknowledgements never authorize destructive cleanup.
            }
            PeerMsg::MerkleBuckets { pid, digests } => {
                // One read for the digests and the entries of every bucket
                // that differs, from one view: the entries always agree with
                // the digests that selected them, and a divergent partition
                // costs at most two scans instead of one per bucket.
                let Ok(((ours, differing), generation)) =
                    ae::digests_and_entries(&self.store, pid, digests, ae::AE_ENTRY_BUFFER_MAX)
                        .await
                else {
                    self.engine.metrics.ae_scan_failures_total.inc();
                    return;
                };
                // Newer than whatever root we offered: a storage TTL purge
                // leaves the cached one out of date without marking it dirty,
                // and it would mismatch every round until it aged out.
                self.cache_root(pid, ae::root_of(&ours), generation);
                // A delayed gained partition is offered push-only, like
                // stranded data: refresh what we hold, never backfill.
                let we_own =
                    self.cluster.owned_pids().contains(&pid) && !self.repair.lock().is_delayed(pid);
                // A rejoining node owns nothing (it is Joining) but WANTS
                // backfill for the home partitions it is re-syncing.
                let rejoin_wants = {
                    let r = self.rejoin.lock();
                    r.active && r.unsynced.contains(&pid)
                };
                for (bucket, entries) in differing {
                    self.mesh.send_ctl(
                        peer,
                        PeerMsg::BucketKeys {
                            pid,
                            bucket,
                            entries,
                            no_backfill: !we_own && !rejoin_wants,
                        },
                    );
                }
            }
            // Always joined into `Incoming` by `coalesce_buckets`.
            PeerMsg::BucketKeys { .. } | PeerMsg::RequestKeys { .. } => {}
            PeerMsg::RepairOps { pid, ops } => {
                self.engine
                    .metrics
                    .ae_repair_ops_total
                    .inc_by(ops.len() as u64);
                self.apply_ops_batch(pid, ops, Some(peer)).await;
            }
            PeerMsg::BootstrapReq { pid } => {
                // Refuse pids we do not own: a joiner acting on a partial
                // early gossip view can pick the wrong donor, and streaming
                // our empty/stray copy + Done would mark the pid
                // bootstrapped FOREVER (chaos join_empty_reads: ~1/3 of a
                // joiner's partitions were "done" from a non-owner and then
                // served empty home reads). No reply = the joiner's pending
                // entry holds its join gate and its backoff re-requests
                // from the right owner once views converge.
                if !self.cluster.owned_pids().contains(&pid) {
                    tracing::info!(pid, peer, "refusing bootstrap request: not an owner");
                } else if self.gained_unrepaired(pid) {
                    // Promoted by a lost owner and not repaired yet: our copy
                    // is incomplete, and a Done from it would certify holes.
                    // The joiner retries, preferring a settled owner.
                    tracing::info!(
                        pid,
                        peer,
                        "refusing bootstrap request: gained partition not repaired yet"
                    );
                } else {
                    // Dedup: a joiner may re-request a pid that is merely
                    // queued behind our other streams — serving duplicates
                    // amplifies (up to 9x measured) and floods its apply
                    // path. One stream per (peer, pid) per window.
                    let dup = {
                        let now = Instant::now();
                        let mut served = self.streams_served.lock();
                        served.retain(|_, t| now.duration_since(*t) < 4 * BOOTSTRAP_RETRY);
                        match served.entry((peer, pid)) {
                            // Do NOT re-stamp an occupied entry: a lost
                            // stream must become re-servable when the
                            // window ends.
                            std::collections::hash_map::Entry::Occupied(_) => true,
                            std::collections::hash_map::Entry::Vacant(slot) => {
                                slot.insert(now);
                                false
                            }
                        }
                    };
                    if dup {
                        tracing::debug!(pid, peer, "duplicate bootstrap request ignored");
                    } else {
                        // Own task: streaming awaits queue space and the rate
                        // limiter, which on a multi-GB partition would hold
                        // this lane — and with it every MerkleRoot/RepairOps
                        // from every peer — for minutes. Two nodes streaming
                        // to each other could also wedge each other here.
                        let this = self.clone();
                        self.spawn_stream_task(async move {
                            this.stream_partition(peer, pid).await;
                        });
                    }
                }
            }
            PeerMsg::BootstrapChunk { pid, ops } => {
                self.apply_ops_batch(pid, ops, Some(peer)).await;
                let mut g = self.gate.lock();
                g.last_chunk_at.insert(pid, Instant::now());
                g.chunks_applied += 1;
            }
            PeerMsg::BootstrapDone { pid, .. } => {
                tracing::debug!(pid, peer, "partition bootstrap complete");
                {
                    let mut g = self.gate.lock();
                    g.bootstrap_pending.remove(&pid);
                    g.last_chunk_at.remove(&pid);
                    g.resume_pids.remove(&pid);
                    g.bootstrap_done.insert(pid);
                    // Dones count as pipeline progress too: a cold-start
                    // cohort's streams are ALL EMPTY (no chunks), and
                    // without this the retry gate saw a "dead" pipeline and
                    // re-requested thousands of empty partitions each tier.
                    g.chunks_applied += 1;
                }
                self.engine.metrics.bootstraps_completed_total.inc();
                self.repair_stream_done(pid);
                self.seed_streamed(pid);
                self.persist_join_pending().await;
            }
            // Donor-side seed serving walks a whole partition and paces
            // itself; like a bootstrap stream it runs in its own task behind
            // the stream-slot semaphore, never inline on the heavy lane.
            PeerMsg::SeedSyncReq { pid, id } => {
                let this = self.clone();
                self.spawn_stream_task(async move { this.serve_seed_sync(peer, pid, id).await });
            }
            PeerMsg::SeedRangeReq {
                pid,
                id,
                after,
                upto,
            } => {
                let this = self.clone();
                self.spawn_stream_task(async move {
                    this.serve_seed_range(peer, pid, id, after, upto).await
                });
            }
            PeerMsg::SeedDigests {
                pid,
                id,
                after,
                ranges,
                done,
            } => {
                self.on_seed_digests(peer, pid, id, after, ranges, done)
                    .await
            }
            PeerMsg::SeedRangeData {
                pid,
                id,
                after,
                upto,
                ops,
                last,
            } => {
                self.on_seed_range_data(peer, pid, id, after, upto, ops, last)
                    .await
            }
            PeerMsg::SeedSyncAbort { pid, id, reason } => {
                self.on_seed_abort(peer, pid, id, reason).await
            }
            PeerMsg::Publish { channel, payload } => {
                self.engine.pubsub.publish_local(&channel, &payload);
            }
            PeerMsg::Ping { nonce } => {
                self.mesh.send_ctl(peer, PeerMsg::Pong { nonce });
            }
            PeerMsg::Pong { .. } => {}
        }
    }

    // ------------------------------------------------------------------
    // apply / fetch plumbing
    // ------------------------------------------------------------------

    /// Merge a remote record into local storage on its shard thread.
    /// Zset member records also rebuild the local score index.
    pub async fn apply_op(&self, op: ReplOp) {
        self.apply_op_from(op, None).await;
    }

    /// Apply a replicated record, attributing the resulting commit to
    /// `origin` (the node whose seq space delivered it) for ring
    /// echo-suppression. None = unknown source (counts as remote: u16::MAX
    /// suppresses the origin==self home push without claiming a peer).
    ///
    /// Returns false when a storage fault left the record unapplied. The
    /// apply runs in a fault scope of its own, so a fault of the command a
    /// read-through fetch serves does not fence it; its own fault is
    /// reported to that command, which then fails.
    pub async fn apply_op_from(&self, op: ReplOp, origin: Option<NodeId>) -> bool {
        let Some(p) = ikey::parse(&op.ikey) else {
            return true;
        };
        if p.pid as usize >= marekvs_core::PARTITIONS as usize {
            return true;
        }
        // HLC receive rule (Kulkarni): observe every ingested record's
        // timestamp so our next local write sorts after everything we have
        // seen. Without this, a peer with a lagging wall clock loses LWW
        // merges against values it causally read first — exposed by Apple
        // containers, where every container is its own VM with its own
        // clock (Docker shares one VM clock and can't catch it).
        if let Some((env, _)) = Envelope::decode(&op.value) {
            if self.store.hlc.is_drifted(env.hlc) {
                tracing::warn!(hlc = env.hlc, "clamping far-future remote HLC");
            }
            self.store.hlc.observe(env.hlc);
        }
        let pid = p.pid;
        let (userkey, suffix, tag) = (p.userkey.to_vec(), p.suffix.to_vec(), p.tag);
        let attr = origin.unwrap_or(u16::MAX);
        let (applied, fault) = store::fault::scoped(self.store.run(pid, move |ctx| {
            let _guard = store::set_apply_origin(attr);
            if tag == b'z' {
                marekvs_engine::cmd::zset::apply_member_record(ctx, &userkey, &suffix, &op.value);
            } else {
                store::write_merged(ctx, &op.ikey, &op.value);
            }
            // A storage fault left the record unapplied (never applied
            // against a false "absent": the fault scope fenced the
            // write). Anti-entropy repairs it once storage recovers.
            if store::fault::job_failed() {
                tracing::warn!(pid, "replicated record not applied: storage fault");
                return false;
            }
            true
        }))
        .await;
        store::fault::report(fault);
        applied
    }

    /// Apply a same-partition batch of records in ONE shard-thread closure.
    /// Bootstrap chunks and repair batches previously paid one channel
    /// round trip PER RECORD (apply_op_from), which made a 100k-record join
    /// apply-bound: chunks queued for minutes, the join gate's progress
    /// signal looked dead, and retries amplified the streams.
    pub async fn apply_ops_batch(&self, pid: Pid, ops: Vec<ReplOp>, origin: Option<NodeId>) {
        if ops.is_empty() {
            return;
        }
        // HLC receive rule for every record BEFORE the batch lands (same
        // semantics as apply_op_from).
        for op in &ops {
            if let Some((env, _)) = Envelope::decode(&op.value) {
                if self.store.hlc.is_drifted(env.hlc) {
                    tracing::warn!(hlc = env.hlc, "clamping far-future remote HLC");
                }
                self.store.hlc.observe(env.hlc);
            }
        }
        let attr = origin.unwrap_or(u16::MAX);
        self.store
            .run(pid, move |ctx| {
                let _guard = store::set_apply_origin(attr);
                let mut failed = 0usize;
                for op in &ops {
                    // Each record in its own fault scope: a storage fault
                    // fences the rest of THAT record's writes (a zset member's
                    // index update after a failed read), not the batch's.
                    let _scope = store::fault::enter_job();
                    let Some(p) = ikey::parse(&op.ikey) else {
                        continue;
                    };
                    if p.pid != pid {
                        // Wrong-partition record in a per-pid batch: apply
                        // via the slow path is impossible on this shard —
                        // skip and let AE repair (should not happen).
                        tracing::warn!(pid, "batch record for foreign pid skipped");
                        continue;
                    }
                    if p.tag == b'z' {
                        marekvs_engine::cmd::zset::apply_member_record(
                            ctx, p.userkey, p.suffix, &op.value,
                        );
                    } else {
                        store::write_merged(ctx, &op.ikey, &op.value);
                    }
                    if store::fault::job_failed() {
                        failed += 1;
                    }
                }
                if failed > 0 {
                    tracing::warn!(
                        pid,
                        failed,
                        "replicated records not applied: storage fault (anti-entropy repairs)"
                    );
                }
            })
            .await;
    }

    /// All records of one user key (string + list + head + elements),
    /// verbatim — for FetchCollection responses and bootstrap.
    async fn collect_userkey_records(
        &self,
        userkey: &[u8],
    ) -> Result<Vec<ReplOp>, store::ScanIncomplete> {
        let uk = userkey.to_vec();
        self.store
            .run_key(userkey, move |ctx| {
                let mut ops = Vec::new();
                for k in [
                    ikey::string_key(&uk),
                    ikey::list_key(&uk),
                    ikey::head_key(&uk),
                ] {
                    // A failed read must not leave the record out of a
                    // response the requester treats as complete.
                    let read = store::try_get_raw(ctx, &k)
                        .map_err(|e| store::ScanIncomplete(format!("point read failed: {e:?}")))?;
                    if let Some(v) = read {
                        ops.push(ReplOp { ikey: k, value: v });
                    }
                }
                for tag in ikey::ELEMENT_TAGS {
                    store::scan_prefix(ctx, &ikey::collection_prefix(tag, &uk), |k, v| {
                        ops.push(ReplOp {
                            ikey: k.to_vec(),
                            value: v.to_vec(),
                        });
                        true
                    })?;
                }
                Ok(ops)
            })
            .await
    }

    fn register_interest(&self, peer: NodeId, userkey: &[u8]) {
        let pid = marekvs_core::pid_of(userkey);
        let ok = self
            .interest
            .lock()
            .register(pid, userkey, peer, Instant::now() + INTEREST_LEASE);
        if !ok {
            // At cap: the subscriber still gets its full lease and simply
            // re-fetches on expiry — worst-case-lease staleness instead of
            // unbounded memory. Counted so operators can size the cap.
            self.engine.metrics.interest_rejected_total.inc();
        }
    }

    fn register_interest_ops(&self, peer: NodeId, ops: &[ReplOp]) {
        for op in ops {
            if let Some(p) = ikey::parse(&op.ikey) {
                self.register_interest(peer, p.userkey);
            }
        }
    }

    async fn applied_seq(&self, origin: NodeId) -> u64 {
        let key = format!("cur:{origin}").into_bytes();
        self.store
            .run(0, move |ctx| match ctx.db.get(&ctx.meta, &key) {
                Ok(v) if v.len() == 8 => u64::from_be_bytes(v.try_into().unwrap()),
                _ => 0,
            })
            .await
    }

    async fn store_applied_seq(&self, origin: NodeId, seq: u64) {
        let key = format!("cur:{origin}").into_bytes();
        self.store
            .run(0, move |ctx| {
                let _ = ctx
                    .db
                    .put(&ctx.meta, &key, &seq.to_be_bytes(), Duration::ZERO);
            })
            .await;
    }

    /// Run a long donor-side stream as its own task, after taking one of the
    /// [`bootstrap_max_streams`] slots.
    fn spawn_stream_task(&self, work: impl Future<Output = ()> + Send + 'static) {
        let slots = self.stream_slots.clone();
        tokio::spawn(async move {
            let Ok(_slot) = slots.acquire_owned().await else {
                return;
            };
            work.await;
        });
    }

    /// Ship repair records to `peer`, in messages bounded by bytes. One
    /// `RepairOps` holding a whole bucket's worth of large records exceeded
    /// MAX_FRAME and was dropped. Stops at the first failed send: anti-entropy
    /// recomputes and re-sends what is still missing next round.
    fn send_repair_ops(&self, peer: NodeId, pid: Pid, ops: Vec<ReplOp>) {
        for ops in split_ops_by_bytes(ops, BATCH_MAX_BYTES) {
            if !self.mesh.send_ctl(peer, PeerMsg::RepairOps { pid, ops }) {
                return;
            }
        }
    }

    /// Stream a partition to a joining/repairing peer (design/06 §Bootstrap).
    ///
    /// Returns true only when `BootstrapDone` was queued behind every chunk
    /// on the SAME connection the stream started on. Any failure — scan,
    /// encode, connection loss or replacement — abandons the stream WITHOUT a
    /// Done: the receiver marks a partition bootstrapped on Done, so a Done
    /// after a lost chunk would certify a partition with a hole in it. The
    /// receiver's join gate then re-requests.
    async fn stream_partition(self: &Arc<Self>, peer: NodeId, pid: Pid) -> bool {
        // Pin one bulk connection (see Mesh::bulk_stream).
        let Some(stream) = self.mesh.bulk_stream(peer) else {
            tracing::debug!(pid, peer, "bootstrap stream: no bulk connection");
            return false;
        };
        let mut sent = 0usize;
        // Rate pacing (design/06: 64 MiB/s): unthrottled streaming saturates
        // the donor's disk/network during scale events — exactly when p99
        // matters most. Sleep just enough to hold the configured rate.
        let rate = bootstrap_rate_bytes_per_sec();
        let started = Instant::now();
        let mut streamed_bytes: u64 = 0;
        // Resume cursor: the internal key of the last record emitted. Each
        // chunk seeks straight past it. The offset-skip this replaced re-walked
        // every already-sent record on every chunk, making a partition stream
        // quadratic (O(n²/256) records visited) in partition size.
        let prefix = ikey::partition_prefix(pid);
        let mut cursor: Option<Vec<u8>> = None;
        // `as_of_seq` is a lower bound: every write with a ring sequence at
        // or below it was visible before the first chunk was read (the ring
        // push runs in the commit hook, after visibility), so the stream holds
        // it or something newer. It used to be read after the last chunk,
        // which claimed writes that landed behind the cursor and were never
        // streamed. No receiver reads it yet.
        let as_of_seq = self.ring.last_seq();
        loop {
            let from = cursor.clone();
            let prefix_for_chunk = prefix.clone();
            let chunk = self
                .store
                .run(pid, move |ctx| {
                    let mut ops: Vec<ReplOp> = Vec::new();
                    let mut bytes = 0usize;
                    // `scan_from` visits `start` itself, so resume at the
                    // immediate successor of the last key emitted.
                    let start = match &from {
                        Some(last) => {
                            let mut s = last.clone();
                            s.push(0);
                            s
                        }
                        None => prefix_for_chunk.clone(),
                    };
                    store::scan_from(ctx, &start, &prefix_for_chunk, |k, v| {
                        if matches!(ikey::parse(k), Some(p) if p.tag == b'Z') {
                            return true;
                        }
                        let n = k.len() + v.len();
                        // Stop BEFORE a record that would overflow the chunk
                        // (it opens the next one, which resumes after the last
                        // key emitted); a record above the bound ships alone.
                        if !ops.is_empty() && bytes + n > BATCH_MAX_BYTES {
                            return false;
                        }
                        bytes += n;
                        ops.push(ReplOp {
                            ikey: k.to_vec(),
                            value: v.to_vec(),
                        });
                        ops.len() < BOOTSTRAP_CHUNK_OPS
                    })?;
                    Ok::<Vec<ReplOp>, store::ScanIncomplete>(ops)
                })
                .await;
            let Ok(chunk) = chunk else {
                // Abandon the stream rather than fall through to
                // BootstrapDone, which would tell the peer it holds a complete
                // partition while everything past the failure is missing. The
                // pid stays bootstrap-pending and the join gate retries.
                self.engine.metrics.scan_errors_total.inc();
                tracing::warn!(
                    pid,
                    peer,
                    records = sent,
                    "bootstrap stream aborted: partition scan incomplete"
                );
                return false;
            };
            if chunk.is_empty() {
                break;
            }
            cursor = chunk.last().map(|o| o.ikey.clone());
            sent += chunk.len();
            let chunk_bytes: u64 = chunk
                .iter()
                .map(|o| (o.ikey.len() + o.value.len()) as u64)
                .sum();
            if let Err(e) = stream
                .send(&PeerMsg::BootstrapChunk { pid, ops: chunk })
                .await
            {
                tracing::warn!(
                    pid,
                    peer,
                    records = sent,
                    error = %e,
                    "bootstrap stream aborted: chunk not sent; no BootstrapDone"
                );
                return false;
            }
            streamed_bytes += chunk_bytes;
            self.engine
                .metrics
                .bootstrap_bytes_sent_total
                .inc_by(chunk_bytes);
            if rate > 0 {
                let due = Duration::from_secs_f64(streamed_bytes as f64 / rate as f64);
                if let Some(ahead) = due.checked_sub(started.elapsed()) {
                    tokio::time::sleep(ahead).await;
                }
            }
        }
        if let Err(e) = stream
            .send(&PeerMsg::BootstrapDone { pid, as_of_seq })
            .await
        {
            tracing::warn!(pid, peer, error = %e, "bootstrap stream: Done not sent");
            return false;
        }
        tracing::info!(pid, peer, records = sent, "partition streamed");
        true
    }

    /// Request/response over ctl with timeout.
    async fn request(&self, peer: NodeId, id: u64, msg: PeerMsg) -> Option<PeerMsg> {
        let (tx, rx) = oneshot::channel();
        self.pending.lock().insert(id, tx);
        if !self.mesh.send_ctl(peer, msg) {
            self.pending.lock().remove(&id);
            return None;
        }
        match tokio::time::timeout(FETCH_TIMEOUT, rx).await {
            Ok(Ok(resp)) => Some(resp),
            _ => {
                self.pending.lock().remove(&id);
                None
            }
        }
    }
}

fn budget_err_to_wire(e: BudgetErr) -> BudgetErrKind {
    match e {
        BudgetErr::Exhausted => BudgetErrKind::Exhausted,
        BudgetErr::NoBudget => BudgetErrKind::NoBudget,
        BudgetErr::TryAgain(_) => BudgetErrKind::TryAgain,
        BudgetErr::TokenExpired => BudgetErrKind::TokenExpired,
        BudgetErr::TokenUsed => BudgetErrKind::TokenUsed,
        BudgetErr::Other(msg) => BudgetErrKind::Other(msg),
    }
}

fn budget_err_from_wire(e: BudgetErrKind) -> BudgetErr {
    match e {
        BudgetErrKind::Exhausted => BudgetErr::Exhausted,
        BudgetErrKind::NoBudget => BudgetErr::NoBudget,
        BudgetErrKind::TryAgain => BudgetErr::TryAgain("remote node asked to retry"),
        BudgetErrKind::TokenExpired => BudgetErr::TokenExpired,
        BudgetErrKind::TokenUsed => BudgetErr::TokenUsed,
        BudgetErrKind::Other(msg) => BudgetErr::Other(msg),
    }
}

impl BudgetPeer for ReplEngine {
    fn reserve_remote<'a>(
        &'a self,
        node: u16,
        key: &'a [u8],
        amount: u64,
        ttl_ms: u64,
        reqid: u64,
    ) -> Pin<Box<dyn Future<Output = Result<BudgetGrant, BudgetErr>> + Send + 'a>> {
        Box::pin(async move {
            let id = self.req_id();
            let msg = PeerMsg::BudgetReserve {
                id,
                key: key.to_vec(),
                amount,
                ttl_ms,
                reqid,
            };
            match self.request(node, id, msg).await {
                Some(PeerMsg::BudgetReserveResp { result, .. }) => match result {
                    Ok(g) => Ok(BudgetGrant {
                        token: String::from_utf8_lossy(&g.token).into_owned(),
                        amount: g.amount,
                        deadline_ms: g.deadline_ms,
                    }),
                    Err(e) => Err(budget_err_from_wire(e)),
                },
                _ => Err(BudgetErr::TryAgain("peer unreachable")),
            }
        })
    }

    fn close_remote<'a>(
        &'a self,
        node: u16,
        key: &'a [u8],
        token: &'a [u8],
        spent: Option<u64>,
        draw: Option<u64>,
        release: bool,
    ) -> Pin<Box<dyn Future<Output = Result<u64, BudgetErr>> + Send + 'a>> {
        Box::pin(async move {
            let Some(tid) = marekvs_core::budget::TokenId::parse(token) else {
                return Err(BudgetErr::Other("ERR invalid token id".into()));
            };
            let id = self.req_id();
            let msg = PeerMsg::BudgetClose {
                id,
                key: key.to_vec(),
                token: BudgetTokenId {
                    gen: tid.gen,
                    hlc: tid.hlc,
                    node: tid.node,
                    epoch: tid.epoch,
                },
                spent,
                draw,
                release,
            };
            match self.request(node, id, msg).await {
                Some(PeerMsg::BudgetCloseResp { result, .. }) => {
                    result.map_err(budget_err_from_wire)
                }
                _ => Err(BudgetErr::TryAgain(
                    "issuer unreachable; retry before the token deadline",
                )),
            }
        })
    }

    /// Boot grant-fence fetch (design/13 fix 4): pull the budget collection
    /// from a reachable owner and MERGE it locally, even when this node is
    /// itself a home for the partition — a fresh-epoch home holds nothing.
    fn fetch_budget<'a>(
        &'a self,
        key: &'a [u8],
    ) -> Pin<Box<dyn Future<Output = bool> + Send + 'a>> {
        Box::pin(async move {
            let pid = marekvs_core::pid_of(key);
            let view = self.cluster.view();
            let n = self.cluster.replicas_n;
            let mut targets = view.owners(pid, n);
            targets.retain(|t| *t != self.store.node_id);
            if targets.is_empty() {
                // No other owner exists (standalone / N=1): local state is
                // all there is.
                return true;
            }
            for target in targets {
                let id = self.req_id();
                let msg = PeerMsg::FetchCollection {
                    id,
                    userkey: key.to_vec(),
                };
                if let Some(PeerMsg::FetchCollectionResp { ops, .. }) =
                    self.request(target, id, msg).await
                {
                    // A record left unapplied by a storage fault means the
                    // local state is not what the owner holds.
                    let mut all = true;
                    for op in &ops {
                        all &= self.apply_op_from(op.clone(), Some(target)).await;
                    }
                    return all;
                }
            }
            false
        })
    }

    fn owners_for(&self, key: &[u8]) -> Vec<u16> {
        let pid = marekvs_core::pid_of(key);
        self.cluster.view().owners(pid, self.cluster.replicas_n)
    }
}

/// How long a node waits for the stream owner to answer a forwarded
/// consumer-group command before telling the client to retry.
const GROUP_FORWARD_TIMEOUT: Duration = Duration::from_secs(2);

fn announces_stream_groups(features: Option<u32>) -> bool {
    features.is_some_and(|f| f & marekvs_proto::features::STREAM_GROUPS != 0)
}

impl GroupRouter for ReplEngine {
    /// The partition's primary home `H1`, when that is another node that is
    /// connected and serves forwarded group commands. `None` (run locally)
    /// when this node is `H1`, or `H1` cannot take the command — then this
    /// node's replica answers, and concurrent consumers elsewhere may be
    /// handed the same new entries until the records converge.
    fn route(&self, key: &[u8]) -> Option<u16> {
        let h1 = self.cluster.h1(marekvs_core::pid_of(key))?;
        if h1 == self.store.node_id || !announces_stream_groups(self.mesh.peer_features(h1)) {
            return None;
        }
        Some(h1)
    }

    /// No connected member may lack the feature, and every member of the
    /// view must have announced it at least once. The second half is sticky
    /// so a partition does not switch consumer groups off; the first half
    /// catches an un-upgraded node joining (or a node rolled back).
    fn writable(&self) -> bool {
        let view = self.cluster.view();
        let connected: HashSet<NodeId> = self.mesh.connected_peers().into_iter().collect();
        let others = view.members.iter().filter(|m| m.node != self.store.node_id);
        let mut all_announced = true;
        for m in others {
            let announced = announces_stream_groups(self.mesh.peer_features(m.node));
            if connected.contains(&m.node) && !announced {
                return false;
            }
            all_announced &= connected.contains(&m.node) && announced;
        }
        if all_announced {
            self.groups_proven.store(true, Ordering::Relaxed);
            return true;
        }
        self.groups_proven.load(Ordering::Relaxed)
    }

    fn forward<'a>(
        &'a self,
        node: u16,
        args: Vec<Vec<u8>>,
    ) -> Pin<Box<dyn Future<Output = Result<marekvs_engine::reply::Reply, ForwardErr>> + Send + 'a>>
    {
        Box::pin(async move {
            let id = self.req_id();
            let (tx, rx) = oneshot::channel();
            self.pending.lock().insert(id, tx);
            if !self
                .mesh
                .send_ctl(node, PeerMsg::StreamGroupCmd { id, args })
            {
                self.pending.lock().remove(&id);
                return Err(ForwardErr::Unreachable);
            }
            match tokio::time::timeout(GROUP_FORWARD_TIMEOUT, rx).await {
                Ok(Ok(PeerMsg::StreamGroupResp { reply, .. })) => Ok(
                    marekvs_engine::reply::Reply::decode_wire(&reply).unwrap_or_else(|| {
                        marekvs_engine::reply::Reply::err(
                            "ERR malformed reply from the stream's consumer-group owner",
                        )
                    }),
                ),
                _ => {
                    self.pending.lock().remove(&id);
                    Err(ForwardErr::Timeout)
                }
            }
        })
    }
}

impl ReadThrough for ReplEngine {
    /// Read path steps 2–4 of design/04: home → serve local; lease-valid →
    /// serve local; else fetch the whole user key from H1 and subscribe.
    fn fetch<'a>(&'a self, userkey: &'a [u8]) -> Pin<Box<dyn Future<Output = bool> + Send + 'a>> {
        Box::pin(async move {
            let pid = marekvs_core::pid_of(userkey);
            // A home serves locally, except a partition it gained through a
            // lost owner and has not repaired yet: that copy may be missing
            // the key, so it reads through the surviving owners like a
            // non-owner (and caches what it fetches, under a lease).
            if self.cluster.is_home(pid) && !self.gained_unrepaired(pid) {
                return false;
            }
            // Lease still fresh? Serve the local copy.
            if let Some(exp) = self.leases.lock().get(userkey) {
                if *exp > Instant::now() {
                    return false;
                }
            }
            let view = self.cluster.view();
            let n = self.cluster.replicas_n;
            let mut targets = view.owners(pid, n);
            targets.retain(|t| *t != self.store.node_id);
            if let Some(h1) = view.h1(pid, n) {
                if let Some(pos) = targets.iter().position(|t| *t == h1) {
                    targets.swap(0, pos);
                }
            }
            // A freshly promoted owner does not answer before its repair.
            let targets = self.settled_first(pid, targets, |t| *t);
            for target in targets {
                let id = self.req_id();
                self.engine.metrics.fetches_issued_total.inc();
                let msg = PeerMsg::FetchCollection {
                    id,
                    userkey: userkey.to_vec(),
                };
                if let Some(PeerMsg::FetchCollectionResp { ops, lease_ms, .. }) =
                    self.request(target, id, msg).await
                {
                    let mut all = true;
                    for op in &ops {
                        all &= self.apply_op_from(op.clone(), Some(target)).await;
                    }
                    // A lease promises the local copy is the owner's: never
                    // grant one over a record a storage fault left unapplied,
                    // or the stale local value is served (and overwritten by
                    // read-modify-writes) for the whole lease.
                    if all {
                        self.leases.lock().insert(
                            userkey.to_vec(),
                            Instant::now() + Duration::from_millis(lease_ms),
                        );
                    }
                    return !ops.is_empty();
                }
            }
            false
        })
    }
}

#[cfg(test)]
mod linger_tests {
    use super::*;

    fn op(i: u32) -> ReplOp {
        ReplOp {
            ikey: i.to_be_bytes().to_vec(),
            value: vec![0; 16],
        }
    }

    fn full(ring: &Ring, cursor: u64) -> bool {
        ring.backlog_reaches(cursor, BATCH_MAX_OPS, BATCH_MAX_BYTES)
    }

    #[tokio::test]
    async fn a_lone_write_waits_out_the_linger_and_no_longer() {
        let ring = Ring::new();
        let cursor = ring.last_seq();
        ring.push(1, vec![op(0)]);
        let t = Instant::now();
        linger_until(&ring, Duration::from_millis(200), || full(&ring, cursor)).await;
        let waited = t.elapsed();
        assert!(waited >= Duration::from_millis(185), "{waited:?}");
        assert!(waited < Duration::from_millis(1000), "{waited:?}");
        // Linger off: no wait at all.
        let t = Instant::now();
        linger_until(&ring, Duration::ZERO, || false).await;
        assert!(t.elapsed() < Duration::from_millis(50));
    }

    /// What the linger adds to a lone write, against a plain tokio sleep
    /// of the same length (which rounds up to the next 1 ms tick). Timing
    /// benchmark: `cargo test -p marekvs-repl --release --lib
    /// linger_wait_distribution -- --ignored --nocapture`.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[ignore = "timing benchmark"]
    async fn linger_wait_distribution() {
        let ring = Ring::new();
        let cursor = ring.last_seq();
        ring.push(1, vec![op(0)]);
        let linger = Duration::from_millis(2);
        let mut ours = Vec::new();
        let mut plain = Vec::new();
        for _ in 0..500 {
            let t = Instant::now();
            linger_until(&ring, linger, || full(&ring, cursor)).await;
            ours.push(t.elapsed().as_micros());
            let t = Instant::now();
            tokio::time::sleep(linger).await;
            plain.push(t.elapsed().as_micros());
        }
        ours.sort_unstable();
        plain.sort_unstable();
        let q = |v: &[u128], p: usize| v[v.len() * p / 100];
        println!(
            "linger 2 ms wait: p50={}us p99={}us max={}us | plain sleep(2 ms): p50={}us p99={}us",
            q(&ours, 50),
            q(&ours, 99),
            ours[ours.len() - 1],
            q(&plain, 50),
            q(&plain, 99)
        );
        // The linger plus OS timer-wake latency (~0.5 ms measured on macOS),
        // and below what a plain sleep of the linger costs.
        assert!(
            q(&ours, 50) <= 3_000,
            "median linger wait {}us",
            q(&ours, 50)
        );
        assert!(q(&ours, 50) < q(&plain, 50));
    }

    #[tokio::test]
    async fn a_full_batch_is_sent_at_once() {
        let ring = Ring::new();
        let cursor = ring.last_seq();
        ring.push(1, (0..BATCH_MAX_OPS as u32).map(op).collect());
        let t = Instant::now();
        linger_until(&ring, Duration::from_secs(5), || full(&ring, cursor)).await;
        assert!(t.elapsed() < Duration::from_secs(1));
        // Byte-full counts too: four 300 KiB records.
        let ring = Ring::new();
        let cursor = ring.last_seq();
        ring.push(
            1,
            (0..4)
                .map(|i| ReplOp {
                    ikey: vec![i],
                    value: vec![0; 300 * 1024],
                })
                .collect(),
        );
        let t = Instant::now();
        linger_until(&ring, Duration::from_secs(5), || full(&ring, cursor)).await;
        assert!(t.elapsed() < Duration::from_secs(1));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_linger_ends_when_the_batch_fills_up() {
        let ring = Ring::new();
        let cursor = ring.last_seq();
        ring.push(1, vec![op(0)]);
        let filler = {
            let ring = ring.clone();
            tokio::spawn(async move {
                for i in 1..BATCH_MAX_OPS as u32 {
                    ring.push(1, vec![op(i)]);
                    if i % 32 == 0 {
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                }
            })
        };
        let t = Instant::now();
        linger_until(&ring, Duration::from_secs(5), || full(&ring, cursor)).await;
        assert!(full(&ring, cursor));
        assert!(t.elapsed() < Duration::from_secs(2), "{:?}", t.elapsed());
        filler.await.unwrap();
    }
}

#[cfg(test)]
mod flow_tests {
    use super::PeerFlow;

    #[test]
    fn delivered_needs_an_ack_or_an_empty_window() {
        let mut f = PeerFlow::at(10);
        assert!(f.delivered(10) && !f.delivered(11));
        f.on_send(12, 100);
        assert!(!f.delivered(12), "sent is not applied");
        f.on_ack(12);
        assert!(f.delivered(12));
        // Entries the peer does not own advance the cursor without a send.
        f.sent = 20;
        assert!(f.delivered(20));
        f.on_send(25, 100);
        assert!(!f.delivered(20), "something is still under way");
        f.clear_inflight();
        assert!(!f.delivered(20), "lost with the connection, perhaps");
        assert!(PeerFlow::at(25).delivered(20), "the peer resumed after it");
    }

    #[test]
    fn send_then_ack_drains_window() {
        let mut f = PeerFlow::at(10);
        f.on_send(20, 1000);
        f.on_send(30, 500);
        assert_eq!(f.sent, 30);
        assert_eq!(f.inflight_bytes, 1500);
        f.on_ack(20);
        assert_eq!(f.acked, 20);
        assert_eq!(f.inflight_bytes, 500);
        f.on_ack(30);
        assert_eq!(f.inflight_bytes, 0);
        assert!(f.inflight.is_empty());
    }

    #[test]
    fn window_full_blocks_until_ack() {
        let mut f = PeerFlow::at(0);
        f.on_send(5, 4096);
        assert!(f.window_full(4096));
        assert!(!f.window_full(8192));
        f.on_ack(5);
        assert!(!f.window_full(4096));
    }

    #[test]
    fn stale_ack_clamped_to_sent_after_rewind() {
        let mut f = PeerFlow::at(100);
        f.on_send(200, 64);
        // ResumeFrom rewind to 150 (fresh state), then a stale ack for 200
        // from the old connection arrives.
        let mut f2 = PeerFlow::at(150);
        f2.on_ack(200);
        assert_eq!(f2.acked, 150, "stale ack must not run ahead of the cursor");
        // On the original flow an ack beyond sent is also clamped.
        f.on_ack(999);
        assert_eq!(f.acked, 200);
        assert_eq!(f.inflight_bytes, 0);
    }

    #[test]
    fn out_of_order_ack_drains_all_covered_batches() {
        let mut f = PeerFlow::at(0);
        f.on_send(10, 100);
        f.on_send(20, 100);
        f.on_send(30, 100);
        f.on_ack(30); // cumulative ack covers everything at once
        assert_eq!(f.inflight_bytes, 0);
        assert!(f.inflight.is_empty());
    }

    #[test]
    fn clear_inflight_keeps_cursor() {
        let mut f = PeerFlow::at(0);
        f.on_send(10, 100);
        f.clear_inflight();
        assert_eq!(
            f.sent, 10,
            "cursor survives disconnect; ResumeFrom resets it"
        );
        assert_eq!(f.inflight_bytes, 0);
        assert!(f.stalled_since.is_none());
    }

    #[test]
    fn duplicate_ack_is_harmless() {
        let mut f = PeerFlow::at(0);
        f.on_send(10, 100);
        f.on_ack(10);
        f.on_ack(10);
        assert_eq!(f.acked, 10);
        assert_eq!(f.inflight_bytes, 0);
    }
}

#[cfg(test)]
mod interest_tests {
    use super::Interest;
    use std::time::{Duration, Instant};

    fn exp() -> Instant {
        Instant::now() + Duration::from_secs(60)
    }

    #[test]
    fn register_counts_and_caps() {
        let mut i = Interest::new(2);
        assert!(i.register(1, b"a", 10, exp()));
        assert!(i.register(1, b"b", 10, exp()));
        assert_eq!(i.total, 2);
        assert!(!i.register(2, b"c", 10, exp()), "cap must reject");
        assert_eq!(i.total, 2);
    }

    #[test]
    fn refresh_is_always_allowed_at_cap() {
        let mut i = Interest::new(1);
        assert!(i.register(1, b"a", 10, exp()));
        assert!(
            i.register(1, b"a", 10, exp()),
            "refresh must not count as growth"
        );
        assert_eq!(i.total, 1);
        assert!(
            !i.register(1, b"a", 11, exp()),
            "same key, NEW node is growth"
        );
    }

    #[test]
    fn gc_and_remove_peer_release_capacity() {
        let mut i = Interest::new(2);
        let past = Instant::now() - Duration::from_secs(1);
        assert!(i.register(1, b"a", 10, past));
        assert!(i.register(1, b"b", 11, exp()));
        i.gc(Instant::now());
        assert_eq!(i.total, 1);
        assert!(i.register(1, b"c", 10, exp()), "gc must free capacity");
        i.remove_peer(11);
        assert_eq!(i.total, 1);
        assert!(i.subs(1, b"b").is_none());
        assert!(i.subs(1, b"c").is_some());
    }
}

#[cfg(test)]
mod join_gate_tests {
    use super::join_ready;

    #[test]
    fn pending_work_holds_the_gate() {
        assert!(!join_ready(false, 1, 0, false, true, true, true, true));
        assert!(!join_ready(false, 0, 1, false, true, true, true, true));
    }

    #[test]
    fn populated_cluster_requires_a_sweep() {
        // Active others visible but no bootstrap sweep ran against that
        // view yet: the gate must hold (the sweep may still find empty
        // future-owned pids).
        assert!(!join_ready(false, 0, 0, false, false, true, true, true));
        assert!(join_ready(false, 0, 0, false, true, true, true, true));
    }

    #[test]
    fn unscoped_rejoin_holds_the_gate_with_active_others() {
        // A gc_grace rejoin whose scope is not yet resolved may still turn
        // out non-empty — the gate must hold while Active others exist.
        assert!(!join_ready(false, 0, 0, true, true, true, true, true));
        // Sole survivor: no Active others → the alone/cold rules apply and
        // the rejoin driver stands down after the gate passes.
        assert!(join_ready(false, 0, 0, true, true, false, false, true));
    }

    #[test]
    fn all_joining_cohort_is_cold_start_after_settle() {
        // Others exist but nobody is Active: either a cluster cold start
        // (no data anywhere — ready) or gossip lag (state keys not yet
        // delivered — hold). The settle window separates the two.
        assert!(!join_ready(false, 0, 0, false, false, false, true, false));
        assert!(join_ready(false, 0, 0, false, false, false, true, true));
    }

    #[test]
    fn seed_mode_holds_the_gate_in_every_view() {
        // Unverified checkpoint data must never be served: not in a populated
        // cluster, not in an all-Joining cohort, not alone.
        assert!(!join_ready(true, 0, 0, false, true, true, true, true));
        assert!(!join_ready(true, 0, 0, false, false, false, true, true));
        assert!(!join_ready(true, 0, 0, false, false, false, false, false));
    }

    #[test]
    fn alone_is_ready_immediately() {
        assert!(join_ready(false, 0, 0, false, false, false, false, false));
    }
}

#[cfg(test)]
mod compaction_guard_tests {
    use super::resolve_debt_water_marks;

    #[test]
    fn defaults_sit_below_ondadbs_hard_pacing_ceiling() {
        // ondaDB's `hard_pending_compaction_bytes` defaults to 8 GiB, where a
        // commit blocks on a shard thread. Both marks must engage first, or the
        // guard never gets to convert that stall into a MISCONF.
        let (high, low) = resolve_debt_water_marks(None, None);
        assert_eq!(high, 6 << 30);
        assert_eq!(low, 4 << 30);
        assert!(high < 8 << 30);
        assert!(low < high);
    }

    #[test]
    fn low_water_is_clamped_under_high_water() {
        // A low-water at or above high-water would clear the stop on the same
        // tick that set it: the guard would flap instead of holding.
        let (high, low) = resolve_debt_water_marks(Some(1000), Some(1000));
        assert_eq!((high, low), (1000, 999));
        let (high, low) = resolve_debt_water_marks(Some(1000), Some(5000));
        assert_eq!((high, low), (1000, 999));
    }

    #[test]
    fn zero_high_water_disables_the_guard() {
        assert_eq!(resolve_debt_water_marks(Some(0), Some(4 << 30)), (0, 0));
    }

    #[test]
    fn high_water_of_one_still_yields_a_usable_pair() {
        // The clamp must not underflow at the smallest legal high-water.
        assert_eq!(resolve_debt_water_marks(Some(1), None), (1, 0));
    }
}

#[cfg(test)]
mod cold_purge_fence_tests {
    use super::*;
    use marekvs_cluster::{Member, View};

    fn member(node: NodeId, phase: NodePhase) -> Member {
        let addr: std::net::SocketAddr = format!("127.0.0.1:{}", 1000 + node).parse().unwrap();
        Member {
            node,
            mesh_addr: addr,
            gossip_addr: addr,
            resp_addr: None,
            generation: 1,
            phase,
            zone: None,
        }
    }

    /// The window between `set_phase(Active)` and the next view rebuild: the
    /// local phase already says Active, the view still lists this node as
    /// Joining and so as owner of nothing. Every partition it bootstrapped
    /// looks un-owned there; none may be purged, whatever the local phase.
    #[test]
    fn a_node_joining_in_the_view_never_purges() {
        let joining = View::with_tables(
            vec![
                member(0, NodePhase::Active),
                member(1, NodePhase::Active),
                member(2, NodePhase::Joining),
            ],
            7,
            2,
        );
        for pid in 0..marekvs_core::PARTITIONS as Pid {
            assert!(
                !joining.is_owner(pid, 2, 2),
                "a joiner owns nothing in the view"
            );
            assert!(!cold_purge_eligible(&joining, pid, 2, 2), "pid {pid}");
        }
        assert!(!active_in_view(&joining, 2));

        // Once the view says Active, only partitions it really lost qualify.
        let active = View::with_tables(
            vec![
                member(0, NodePhase::Active),
                member(1, NodePhase::Active),
                member(2, NodePhase::Active),
            ],
            8,
            2,
        );
        let mut eligible = 0;
        for pid in 0..marekvs_core::PARTITIONS as Pid {
            let e = cold_purge_eligible(&active, pid, 2, 2);
            assert_eq!(e, !active.is_owner(pid, 2, 2), "pid {pid}");
            eligible += usize::from(e);
        }
        assert!(eligible > 0 && eligible < marekvs_core::PARTITIONS as usize);
    }

    /// Owners must be a full, all-Active set; a Leaving node does not purge.
    #[test]
    fn degraded_owners_and_leaving_nodes_do_not_purge() {
        let leaving = View::with_tables(
            vec![
                member(0, NodePhase::Active),
                member(1, NodePhase::Active),
                member(2, NodePhase::Leaving),
            ],
            9,
            2,
        );
        for pid in 0..64 {
            assert!(!cold_purge_eligible(&leaving, pid, 2, 2));
        }
        // Only one other node: no full set of two owners besides us.
        let small = View::with_tables(
            vec![member(0, NodePhase::Active), member(2, NodePhase::Active)],
            10,
            2,
        );
        for pid in 0..64 {
            assert!(!cold_purge_eligible(&small, pid, 2, 2));
        }
    }
}

#[cfg(test)]
mod cold_maintenance_tests {
    use super::*;
    use std::sync::atomic::{AtomicU64, Ordering};
    static NEXT: AtomicU64 = AtomicU64::new(0);
    fn test_store() -> (std::path::PathBuf, Arc<Store>) {
        let path = std::env::temp_dir().join(format!(
            "marekvs-cold-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let store = Store::open(&store::StoreConfig {
            data_dir: path.to_string_lossy().into_owned(),
            node_id: 1,
            shard_threads: 2,
            sync_mode: ondadb::SyncMode::Interval,
        })
        .unwrap();
        (path, store)
    }
    fn key(pid: Pid) -> Vec<u8> {
        let mut key = ikey::string_key(b"cold");
        key[..2].copy_from_slice(&pid.to_be_bytes());
        key
    }
    fn mark(ctx: &store::ShardCtx, pid: Pid) {
        ctx.db
            .put(
                &ctx.meta,
                &cold_marker_key(pid),
                &1u64.to_be_bytes(),
                Duration::ZERO,
            )
            .unwrap();
    }
    #[tokio::test]
    async fn purge_once_then_ten_empty_checks_and_new_data_needs_new_proof() {
        let (path, store) = test_store();
        store
            .run(7, |ctx| {
                mark(ctx, 7);
                assert_eq!(
                    purge_if_eligible(ctx, 7, 100, 1, 2, 9, true, None).unwrap(),
                    PurgeOutcome::Empty
                );
                store::put_raw(ctx, &key(7), b"old");
                let mut proof = ColdEvidence {
                    generation: ctx.maintenance.generation(7),
                    view_epoch: 9,
                    rounds: 2,
                };
                assert_eq!(
                    purge_if_eligible(ctx, 7, 100, 1, 2, 9, true, Some(&mut proof)).unwrap(),
                    PurgeOutcome::Purged
                );
                let count = ctx.data.stats().range_deletes;
                assert_eq!(count, 1);
                for _ in 0..10 {
                    assert_eq!(
                        purge_if_eligible(ctx, 7, 100, 1, 2, 9, true, Some(&mut proof)).unwrap(),
                        PurgeOutcome::Empty
                    );
                }
                assert_eq!(ctx.data.stats().range_deletes, count);
                store::put_raw(ctx, &key(7), b"new");
                assert_eq!(
                    purge_if_eligible(ctx, 7, 100, 1, 2, 9, true, Some(&mut proof)).unwrap(),
                    PurgeOutcome::StaleEvidence
                );
                assert_eq!(store::get_raw(ctx, &key(7)).unwrap(), b"new");
                assert_eq!(
                    ctx.db.get(&ctx.meta, &cold_marker_key(7)).unwrap(),
                    1u64.to_be_bytes()
                );
            })
            .await;
        drop(store);
        let _ = std::fs::remove_dir_all(path);
    }
    #[tokio::test]
    async fn changed_generation_view_degraded_ownership_and_restart_fence_purge() {
        let (path, store) = test_store();
        store
            .run(7, |ctx| {
                mark(ctx, 7);
                store::put_raw(ctx, &key(7), b"safe");
                let mut proof = ColdEvidence {
                    generation: ctx.maintenance.generation(7),
                    view_epoch: 3,
                    rounds: 2,
                };
                assert_eq!(
                    purge_if_eligible(ctx, 7, 100, 1, 2, 3, false, Some(&mut proof)).unwrap(),
                    PurgeOutcome::Ineligible
                );
                assert_eq!(
                    purge_if_eligible(ctx, 7, 100, 1, 2, 4, true, Some(&mut proof)).unwrap(),
                    PurgeOutcome::StaleEvidence
                );
                store::put_raw(ctx, &key(7), b"after-match");
                assert_eq!(
                    purge_if_eligible(ctx, 7, 100, 1, 2, 3, true, Some(&mut proof)).unwrap(),
                    PurgeOutcome::StaleEvidence
                );
                // Even legacy persisted counters cannot substitute for runtime proof.
                ctx.db
                    .put(
                        &ctx.meta,
                        &cold_ae_key(7),
                        &100u64.to_be_bytes(),
                        Duration::ZERO,
                    )
                    .unwrap();
                assert_eq!(
                    purge_if_eligible(ctx, 7, 100, 1, 2, 3, true, None).unwrap(),
                    PurgeOutcome::StaleEvidence
                );
                assert_eq!(ctx.data.stats().range_deletes, 0);
            })
            .await;
        drop(store);
        let reopened = Store::open(&store::StoreConfig {
            data_dir: path.to_string_lossy().into_owned(),
            node_id: 1,
            shard_threads: 2,
            sync_mode: ondadb::SyncMode::Interval,
        })
        .unwrap();
        reopened
            .run(7, |ctx| {
                assert_eq!(
                    purge_if_eligible(ctx, 7, 100, 1, 2, 3, true, None).unwrap(),
                    PurgeOutcome::StaleEvidence
                );
                assert_eq!(store::get_raw(ctx, &key(7)).unwrap(), b"after-match");
            })
            .await;
        drop(reopened);
        let _ = std::fs::remove_dir_all(path);
    }
    #[tokio::test]
    async fn queued_write_between_evidence_and_purge_is_rechecked_on_shard() {
        let (path, store) = test_store();
        let proof = store
            .run(7, |ctx| {
                mark(ctx, 7);
                store::put_raw(ctx, &key(7), b"before");
                ColdEvidence {
                    generation: ctx.maintenance.generation(7),
                    view_epoch: 1,
                    rounds: 3,
                }
            })
            .await;
        let (entered_tx, entered_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        store.spawn_on(7, move |ctx| {
            store::put_raw(ctx, &key(7), b"after");
            entered_tx.send(()).unwrap();
            release_rx.recv().unwrap();
        });
        entered_rx.recv_timeout(Duration::from_secs(2)).unwrap();
        let (done_tx, done_rx) = std::sync::mpsc::channel();
        store.spawn_on(7, move |ctx| {
            let mut proof = proof;
            done_tx
                .send(purge_if_eligible(ctx, 7, 100, 1, 2, 1, true, Some(&mut proof)).unwrap())
                .unwrap();
        });
        assert!(done_rx.try_recv().is_err());
        release_tx.send(()).unwrap();
        assert_eq!(
            done_rx.recv_timeout(Duration::from_secs(2)).unwrap(),
            PurgeOutcome::StaleEvidence
        );
        store
            .run(7, |ctx| {
                assert_eq!(store::get_raw(ctx, &key(7)).unwrap(), b"after")
            })
            .await;
        drop(store);
        let _ = std::fs::remove_dir_all(path);
    }
    #[tokio::test]
    async fn local_purge_never_emits_point_replication_or_removes_remote_records() {
        let (path, store) = test_store();
        let (remote_path, remote) = test_store();
        let hooks = Arc::new(AtomicU64::new(0));
        let observed = hooks.clone();
        store.set_commit_hook(Some(Arc::new(move |_, ops| {
            observed.fetch_add(ops.len() as u64, Ordering::Relaxed);
        })));
        for node in [&store, &remote] {
            node.run(7, |ctx| store::put_raw(ctx, &key(7), b"replicated"))
                .await;
        }
        let before = hooks.load(Ordering::Relaxed);
        store
            .run(7, |ctx| {
                mark(ctx, 7);
                let mut proof = ColdEvidence {
                    generation: ctx.maintenance.generation(7),
                    view_epoch: 1,
                    rounds: 2,
                };
                assert_eq!(
                    purge_if_eligible(ctx, 7, 100, 1, 2, 1, true, Some(&mut proof)).unwrap(),
                    PurgeOutcome::Purged
                );
            })
            .await;
        assert_eq!(hooks.load(Ordering::Relaxed), before);
        remote
            .run(7, |ctx| {
                assert_eq!(store::get_raw(ctx, &key(7)).unwrap(), b"replicated")
            })
            .await;
        drop(store);
        drop(remote);
        let _ = std::fs::remove_dir_all(path);
        let _ = std::fs::remove_dir_all(remote_path);
    }

    #[tokio::test]
    async fn visible_commit_before_observer_cannot_overtake_cold_proof_check() {
        let (path, store) = test_store();
        let proof = store
            .run(7, |ctx| {
                mark(ctx, 7);
                store::put_raw(ctx, &key(7), b"before");
                ColdEvidence {
                    generation: ctx.maintenance.generation(7),
                    view_epoch: 1,
                    rounds: 2,
                }
            })
            .await;
        let old_generation = store.partition_generation(7);
        let (entered_tx, entered_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let release = std::sync::Mutex::new(release_rx);
        store
            .maintenance
            .set_observer_barrier_for_tests(Some(Arc::new(move || {
                entered_tx.send(()).unwrap();
                release.lock().unwrap().recv().unwrap();
            })));
        store.spawn_on(7, |ctx| {
            store::put_raw(ctx, &key(7), b"visible-before-hook")
        });
        entered_rx.recv_timeout(Duration::from_secs(2)).unwrap();
        assert_eq!(store.partition_generation(7), old_generation);
        assert_eq!(
            store.db.get(&store.data, &key(7)).unwrap(),
            b"visible-before-hook"
        );
        let (done_tx, done_rx) = std::sync::mpsc::channel();
        store.spawn_on(7, move |ctx| {
            let mut proof = proof;
            done_tx
                .send(purge_if_eligible(ctx, 7, 100, 1, 2, 1, true, Some(&mut proof)).unwrap())
                .unwrap();
        });
        assert!(done_rx.try_recv().is_err());
        release_tx.send(()).unwrap();
        assert_eq!(
            done_rx.recv_timeout(Duration::from_secs(3)).unwrap(),
            PurgeOutcome::StaleEvidence
        );
        store.maintenance.set_observer_barrier_for_tests(None);
        drop(store);
        let _ = std::fs::remove_dir_all(path);
    }
}

#[cfg(test)]
mod cold_proof_protocol_tests {
    use super::*;
    #[test]
    fn legacy_and_unknown_capabilities_do_not_enable_cold_cleanup_protocol() {
        assert!(!supports_cold_proof(None));
        assert!(!supports_cold_proof(Some(0)));
        assert!(!supports_cold_proof(Some(
            marekvs_proto::features::COUNTER_FIELD
        )));
        assert!(supports_cold_proof(Some(marekvs_proto::features::ALL)));
    }
    #[test]
    fn malformed_peer_pids_are_rejected_before_generation_array_access() {
        for pid in [4096, u16::MAX] {
            for message in [
                PeerMsg::MerkleRoot { pid, root: 0 },
                PeerMsg::MerkleBuckets {
                    pid,
                    digests: vec![0; 256],
                },
                PeerMsg::MerkleRootMatch { pid },
                PeerMsg::ColdProofRequest {
                    pid,
                    nonce: [0; 24],
                },
                PeerMsg::ColdProofResponse {
                    pid,
                    nonce: [0; 24],
                    root: 0,
                },
            ] {
                assert!(!valid_message_partition(&message));
            }
        }
        assert!(valid_message_partition(&PeerMsg::MerkleRoot {
            pid: 4095,
            root: 0
        }));
    }
    #[test]
    fn replaced_delayed_duplicate_unsolicited_and_wrong_peer_proofs_are_rejected() {
        let mut requests = ColdProofRequests::new();
        let old = requests.issue(7, 2, 99, 10, 20).unwrap();
        let current = requests.issue(7, 2, 99, 11, 21).unwrap();
        assert_ne!(old, current);
        assert!(requests.take(7, 2, old).is_none());
        assert!(requests.take(7, 3, current).is_none());
        assert!(requests.take(8, 2, current).is_none());
        let proof = requests.take(7, 2, current).unwrap();
        assert_eq!(
            (proof.root, proof.generation, proof.view_epoch),
            (99, 11, 21)
        );
        assert!(requests.take(7, 2, current).is_none());
    }
    #[test]
    fn restart_changes_boot_nonce_and_lack_of_entropy_disables_proof() {
        let mut first = ColdProofRequests::new();
        let mut second = ColdProofRequests::new();
        let old = first.issue(7, 2, 1, 0, 0).unwrap();
        let new = second.issue(7, 2, 1, 0, 0).unwrap();
        assert_ne!(old[..16], new[..16]);
        assert!(second.take(7, 2, old).is_none());
        second.boot = None;
        assert!(second.issue(8, 2, 1, 0, 0).is_none());
    }
}

#[cfg(test)]
mod restore_repair_tests {
    use super::*;
    use marekvs_engine::backup::restore::{RestoreMarker, RestoreMode};

    fn open(dir: &std::path::Path) -> Arc<Store> {
        Store::open(&store::StoreConfig {
            data_dir: dir.to_string_lossy().into_owned(),
            node_id: 1,
            shard_threads: 2,
            sync_mode: ondadb::SyncMode::Interval,
        })
        .unwrap()
    }

    fn meta_u64(store: &Store, key: &[u8]) -> u64 {
        let v = store.db.get(&store.meta, key).unwrap();
        u64::from_be_bytes(v.as_slice().try_into().unwrap())
    }

    /// A store whose meta carries pre-failure replication state, reopened as
    /// restored.
    fn restored(dir: &std::path::Path) -> Arc<Store> {
        {
            let s = open(dir);
            s.db.put(&s.meta, RING_HW_KEY, &5u64.to_be_bytes(), Duration::ZERO)
                .unwrap();
            s.db.put(
                &s.meta,
                ALIVE_LAST_KEY,
                &123u64.to_be_bytes(),
                Duration::ZERO,
            )
            .unwrap();
        }
        let marker = RestoreMarker {
            format: 1,
            mode: RestoreMode::Cluster,
            generation: "gen-20261206T000000Z".into(),
            sequence: Some(0),
            source_cut_unix_ms: Some(456),
            started_unix_ms: 2,
            completed_unix_ms: Some(3),
            restore_id: Some("r1".into()),
            source_node: None,
            restored_bytes: None,
        };
        std::fs::write(
            marekvs_engine::backup::restore::marker_path(dir),
            serde_json::to_vec(&marker).unwrap(),
        )
        .unwrap();
        let s = open(dir);
        assert!(s.restored.is_some());
        s
    }

    #[tokio::test]
    async fn cluster_mode_raises_the_ring_and_resets_the_heartbeat() {
        let dir = tempfile::tempdir().unwrap();
        let s = restored(dir.path());
        let before = store::now_ms();
        apply_restore_repairs(&s).await;
        let hw = meta_u64(&s, RING_HW_KEY);
        assert!(
            hw >= before * 1000,
            "ring:hw {hw} not raised above wall-clock µs {}",
            before * 1000
        );
        assert!(meta_u64(&s, ALIVE_LAST_KEY) >= before);
        // Idempotent and monotonic across a second application.
        apply_restore_repairs(&s).await;
        assert!(meta_u64(&s, RING_HW_KEY) >= hw);
    }

    #[tokio::test]
    async fn not_restored_is_untouched() {
        let dir = tempfile::tempdir().unwrap();
        let s = open(dir.path());
        s.db.put(&s.meta, RING_HW_KEY, &5u64.to_be_bytes(), Duration::ZERO)
            .unwrap();
        apply_restore_repairs(&s).await;
        assert_eq!(meta_u64(&s, RING_HW_KEY), 5);
    }
}

#[cfg(test)]
mod bootstrap_stream_tests {
    use super::*;
    use marekvs_core::envelope::RecordType;
    use marekvs_proto::{decode, encode, ConnKind};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    const PID: Pid = 77;

    async fn standalone() -> (tempfile::TempDir, Arc<ReplEngine>) {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(&store::StoreConfig {
            data_dir: dir.path().to_string_lossy().into_owned(),
            node_id: 1,
            shard_threads: 2,
            sync_mode: ondadb::SyncMode::Interval,
        })
        .unwrap();
        let engine = Engine::new(store.clone());
        let gossip = std::net::UdpSocket::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap();
        let mesh = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mesh_addr = mesh.local_addr().unwrap();
        let cluster = marekvs_cluster::Cluster::spawn(marekvs_cluster::ClusterConfig {
            node_id: 1,
            cluster_name: "bootstrap-stream".into(),
            gossip_listen: gossip,
            gossip_advertise: gossip,
            mesh_advertise: mesh_addr,
            resp_advertise: "127.0.0.1:1".parse().unwrap(),
            seeds: Vec::new(),
            replicas_n: 1,
            gossip_interval: Duration::from_millis(200),
        })
        .await
        .unwrap();
        let repl = ReplEngine::start(store, engine, cluster, mesh, true).await;
        (dir, repl)
    }

    /// A record of `bytes` payload in partition `PID`.
    fn record(name: &[u8], bytes: usize) -> ReplOp {
        let mut k = ikey::string_key(name);
        k[..2].copy_from_slice(&PID.to_be_bytes());
        ReplOp {
            ikey: k,
            value: Envelope::new(RecordType::String, 10, 2)
                .encode_with(&(0..bytes).map(|i| (i % 249) as u8).collect::<Vec<u8>>()),
        }
    }

    async fn wait_bulk(repl: &Arc<ReplEngine>, peer: NodeId) {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        while repl.mesh.peer_features(peer).is_none()
            || repl.mesh.peer(peer).is_none_or(|h| h.bulk.is_none())
        {
            assert!(
                tokio::time::Instant::now() < deadline,
                "peer never connected"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    /// 256 records of ~100 KiB made a ~25 MiB chunk, which the writer task
    /// dropped silently; BootstrapDone then certified the partition. Chunks
    /// are now byte-bounded, and one record above MAX_FRAME is fragmented.
    #[tokio::test]
    async fn stream_delivers_every_record_including_oversize_ones() {
        let (_d, repl) = standalone().await;
        let mut want = Vec::new();
        for i in 0..120 {
            want.push(record(format!("big{i:03}").as_bytes(), 100 * 1024));
        }
        want.push(record(b"huge", marekvs_proto::MAX_FRAME + 4096));
        for op in &want {
            assert!(repl.apply_op_from(op.clone(), Some(2)).await);
        }

        let (incoming_tx, _in_rx) = mpsc::channel(64);
        let (ae_tx, mut ae_rx) = mpsc::channel(256);
        let (events_tx, _ev) = mpsc::unbounded_channel();
        let donee = Mesh::new(2, incoming_tx, ae_tx, events_tx, None, None);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(donee.clone().run_listener(listener));
        repl.mesh.clone().maintain_peer(2, addr).await;
        wait_bulk(&repl, 2).await;

        assert!(repl.stream_partition(2, PID).await, "stream must complete");

        let mut got: Vec<ReplOp> = Vec::new();
        let mut chunks = 0;
        loop {
            let (_, msg) = tokio::time::timeout(Duration::from_secs(30), ae_rx.recv())
                .await
                .expect("timeout")
                .expect("closed");
            match msg {
                PeerMsg::BootstrapChunk { pid, ops } => {
                    assert_eq!(pid, PID);
                    let bytes: usize = ops.iter().map(|o| o.ikey.len() + o.value.len()).sum();
                    assert!(
                        ops.len() == 1 || bytes <= BATCH_MAX_BYTES,
                        "chunk of {} records / {bytes} bytes is not byte-bounded",
                        ops.len()
                    );
                    chunks += 1;
                    got.extend(ops);
                }
                PeerMsg::BootstrapDone { .. } => break,
                other => panic!("unexpected {other:?}"),
            }
        }
        assert!(chunks > 10, "expected byte-bounded chunking, got {chunks}");
        got.sort_by(|a, b| a.ikey.cmp(&b.ikey));
        want.sort_by(|a, b| a.ikey.cmp(&b.ikey));
        assert_eq!(got, want);
    }

    /// Toward a peer that cannot take fragments, the oversize record cannot
    /// be sent. The stream must stop there, with NO BootstrapDone.
    #[tokio::test]
    async fn stream_aborts_without_done_when_a_chunk_cannot_be_sent() {
        let (_d, repl) = standalone().await;
        for op in [
            record(b"a-small", 100),
            record(b"huge", marekvs_proto::MAX_FRAME + 4096),
            record(b"z-small", 100),
        ] {
            assert!(repl.apply_op_from(op, Some(2)).await);
        }

        // Peer 2 as an older build: announces no fragment support.
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (seen_tx, mut seen_rx) = mpsc::unbounded_channel::<PeerMsg>();
        tokio::spawn(async move {
            loop {
                let (mut sock, _) = listener.accept().await.unwrap();
                let seen = seen_tx.clone();
                tokio::spawn(async move {
                    let hello = encode(&PeerMsg::Hello {
                        node: 2,
                        kind: ConnKind::Ctl,
                        proto: marekvs_proto::PROTO_VERSION,
                        features: marekvs_proto::features::ALL & !marekvs_proto::features::FRAGMENT,
                    })
                    .unwrap();
                    sock.write_all(&hello).await.unwrap();
                    let mut buf = Vec::new();
                    let mut chunk = vec![0u8; 64 * 1024];
                    loop {
                        let n = sock.read(&mut chunk).await.unwrap_or(0);
                        if n == 0 {
                            return;
                        }
                        buf.extend_from_slice(&chunk[..n]);
                        while let Ok(Some((m, used))) = decode(&buf) {
                            buf.drain(..used);
                            let _ = seen.send(m);
                        }
                    }
                });
            }
        });
        repl.mesh.clone().maintain_peer(2, addr).await;
        wait_bulk(&repl, 2).await;

        assert!(
            !repl.stream_partition(2, PID).await,
            "an unsendable chunk must fail the stream"
        );
        tokio::time::sleep(Duration::from_millis(300)).await;
        while let Ok(m) = seen_rx.try_recv() {
            assert!(
                !matches!(m, PeerMsg::BootstrapDone { .. }),
                "BootstrapDone sent after a lost chunk"
            );
        }
    }

    /// A donor refuses while it is joining itself. Writes that reach the
    /// partition before the retry must not cancel it, or the join gate would
    /// wait for this partition forever.
    #[tokio::test]
    async fn an_open_request_is_repeated_after_writes_landed() {
        let (_d, repl) = standalone().await;
        assert!(repl.apply_op_from(record(b"k", 10), Some(2)).await);
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        while !repl.cluster.future_owned_pids().contains(&PID) {
            assert!(tokio::time::Instant::now() < deadline, "never an owner");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let addr = "127.0.0.1:1".parse().unwrap();
        let member = |node| marekvs_cluster::Member {
            node,
            mesh_addr: addr,
            gossip_addr: addr,
            resp_addr: None,
            generation: 0,
            phase: NodePhase::Active,
            zone: None,
        };
        let view = marekvs_cluster::View::with_tables(vec![member(2)], 1, 1);
        let long_ago = Instant::now() - 5 * BOOTSTRAP_RETRY;
        repl.gate
            .lock()
            .bootstrap_pending
            .insert(PID, (long_ago, 0));
        repl.request_bootstraps(&view).await;
        assert_eq!(
            repl.gate.lock().bootstrap_pending.get(&PID).map(|p| p.1),
            Some(1),
            "the request was not repeated"
        );
    }

    /// The heavy lane task must never run a partition stream inline: serving
    /// `BootstrapReq` has to return at once, however many streams are busy,
    /// or every MerkleRoot/RepairOps queued behind it waits out the stream.
    #[tokio::test]
    async fn bootstrap_req_is_served_off_the_lane_task() {
        let (_d, repl) = standalone().await;
        assert!(repl.apply_op_from(record(b"k", 10), Some(2)).await);
        repl.cluster.set_phase(NodePhase::Active).await;
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        while !repl.cluster.owned_pids().contains(&PID) {
            assert!(tokio::time::Instant::now() < deadline, "never an owner");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let (incoming_tx, _in_rx) = mpsc::channel(64);
        let (ae_tx, mut ae_rx) = mpsc::channel(256);
        let (events_tx, _ev) = mpsc::unbounded_channel();
        let joiner = Mesh::new(2, incoming_tx, ae_tx, events_tx, None, None);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(joiner.clone().run_listener(listener));
        repl.mesh.clone().maintain_peer(2, addr).await;
        wait_bulk(&repl, 2).await;

        // Every stream slot busy: the request is accepted but its stream
        // waits for a slot, off the caller's task.
        let held = repl
            .stream_slots
            .clone()
            .acquire_many_owned(bootstrap_max_streams() as u32)
            .await
            .unwrap();
        tokio::time::timeout(
            Duration::from_secs(2),
            repl.handle_msg(2, PeerMsg::BootstrapReq { pid: PID }),
        )
        .await
        .expect("BootstrapReq handling blocked the lane task");
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert!(
            ae_rx.try_recv().is_err(),
            "the stream ran inline in the handler (or ignored the slot limit)"
        );
        drop(held);
        let mut saw_done = false;
        while !saw_done {
            let (_, msg) = tokio::time::timeout(Duration::from_secs(10), ae_rx.recv())
                .await
                .expect("stream never ran after a slot freed")
                .unwrap();
            saw_done = matches!(msg, PeerMsg::BootstrapDone { .. });
        }
    }

    /// A run of one peer's bucket messages for one partition becomes one
    /// scan; a peer's own order is kept.
    #[test]
    fn bucket_messages_are_joined_per_peer_and_partition() {
        let keys = |pid, bucket, no_backfill| PeerMsg::BucketKeys {
            pid,
            bucket,
            entries: vec![(bucket as u64, 1, 1)],
            no_backfill,
        };
        let want = |pid, bucket| PeerMsg::RequestKeys {
            pid,
            bucket,
            ikey_hashes: vec![bucket as u64],
        };
        let mut batch = vec![
            (2, keys(7, 1, false)),
            (3, keys(7, 9, false)), // another peer in between
            (2, keys(7, 2, false)),
            (2, keys(7, 3, true)), // other mode
            (2, keys(8, 4, true)), // other partition
            (2, want(8, 5)),
            (2, want(8, 6)),
            (2, PeerMsg::MerkleRootMatch { pid: 8 }),
            (2, want(8, 7)), // not joined across another message
        ];
        let got: Vec<String> = coalesce_buckets(&mut batch)
            .into_iter()
            .map(|(peer, m)| match m {
                Incoming::Keys { pid, buckets, .. } => {
                    let b: Vec<u8> = buckets.iter().map(|(b, _)| *b).collect();
                    format!("{peer} keys {pid} {b:?}")
                }
                Incoming::Request { pid, buckets } => {
                    let b: Vec<u8> = buckets.iter().map(|(b, _)| *b).collect();
                    format!("{peer} want {pid} {b:?}")
                }
                Incoming::Msg(_) => format!("{peer} msg"),
            })
            .collect();
        assert_eq!(
            got,
            [
                "2 keys 7 [1, 2]",
                "3 keys 7 [9]",
                "2 keys 7 [3]",
                "2 keys 8 [4]",
                "2 want 8 [5, 6]",
                "2 msg",
                "2 want 8 [7]",
            ]
        );
        assert!(batch.is_empty());
    }

    /// Seed-sync serving walks the partition and paces itself, so it too runs
    /// off the heavy lane task.
    #[tokio::test]
    async fn seed_sync_req_is_served_off_the_lane_task() {
        let (_d, repl) = standalone().await;
        assert!(repl.apply_op_from(record(b"k", 10), Some(2)).await);
        repl.cluster.set_phase(NodePhase::Active).await;
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        while !repl.cluster.is_home(PID) {
            assert!(tokio::time::Instant::now() < deadline, "never a home");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let (incoming_tx, _in_rx) = mpsc::channel(64);
        let (ae_tx, mut ae_rx) = mpsc::channel(256);
        let (events_tx, _ev) = mpsc::unbounded_channel();
        let joiner = Mesh::new(2, incoming_tx, ae_tx, events_tx, None, None);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(joiner.clone().run_listener(listener));
        repl.mesh.clone().maintain_peer(2, addr).await;
        wait_bulk(&repl, 2).await;

        let held = repl
            .stream_slots
            .clone()
            .acquire_many_owned(bootstrap_max_streams() as u32)
            .await
            .unwrap();
        tokio::time::timeout(
            Duration::from_secs(2),
            repl.handle_msg(2, PeerMsg::SeedSyncReq { pid: PID, id: 5 }),
        )
        .await
        .expect("SeedSyncReq handling blocked the lane task");
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert!(
            ae_rx.try_recv().is_err(),
            "seed serving ran inline in the handler"
        );
        drop(held);
        let (_, msg) = tokio::time::timeout(Duration::from_secs(10), ae_rx.recv())
            .await
            .expect("seed serving never ran")
            .unwrap();
        assert!(matches!(msg, PeerMsg::SeedDigests { .. }), "{msg:?}");
    }

    #[test]
    fn split_ops_bounds_batches_and_isolates_oversize_records() {
        let op = |n: usize| ReplOp {
            ikey: vec![0; 4],
            value: vec![0; n],
        };
        let parts = split_ops_by_bytes(vec![op(400), op(400), op(400), op(5000), op(10)], 1000);
        let sizes: Vec<usize> = parts.iter().map(Vec::len).collect();
        assert_eq!(sizes, vec![2, 1, 1, 1]);
        assert!(split_ops_by_bytes(Vec::new(), 10).is_empty());
    }
}
