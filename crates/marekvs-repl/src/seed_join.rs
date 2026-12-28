//! Seed mode in the replication engine (plan 02): the joiner's driver and
//! message handlers, and the donor's two handlers. The storage primitives and
//! the protocol's reasoning are in [`crate::seed`].
//!
//! Lifecycle on the joiner:
//!
//! 1. `Store::open` scrubbed `meta` and wrote `seed:state`. [`SeedRun::load`]
//!    reads it at `ReplEngine::start`, together with the set of partitions
//!    that hold checkpoint data. The node is quarantined like a gc_grace
//!    rejoin (no stranded-record AE, never serves `RequestKeys`, no cold
//!    purge) and holds the join gate until seed mode ends.
//! 2. Once a view with an Active other member exists, every future-owned
//!    partition with checkpoint data that is not yet verified is *pending*
//!    (recomputed every round as the view changes). Up to
//!    `MAREKVS_SEED_SYNC_PARALLEL` of them sync at once, each against a random
//!    Active co-owner advertising `SEED_SYNC`.
//! 3. A partition that cannot be synced (no capable co-owner, or
//!    `MAREKVS_SEED_SYNC_RETRIES` failures) is **demoted**: range-deleted and
//!    left to the ordinary stream bootstrap. Demotion is always safe.
//! 4. When nothing is pending and the bootstrap sweep is done, every partition
//!    the node will not own is range-deleted, `seed:state` is removed and the
//!    gate may open.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::OnceLock;
use std::time::{Duration, Instant};

use marekvs_cluster::NodePhase;
use marekvs_core::envelope::Envelope;
use marekvs_core::ikey::Pid;
use marekvs_core::NodeId;
use marekvs_engine::seed::{SeedState, SEED_STATE_KEY};
use marekvs_engine::store;
use marekvs_proto::{PeerMsg, ReplOp, SeedRange};

use crate::seed::{self, Attempt, Demotion};
use crate::ReplEngine;

/// An attempt with no message for this long is abandoned and retried. Donors
/// serve their heavy lane sequentially, so a request can queue behind other
/// streams for a while; a donor that dies is noticed sooner, through the
/// connection.
const SEED_SYNC_IDLE: Duration = Duration::from_secs(120);
/// Attempts in flight against one donor.
const PER_DONOR_INFLIGHT: usize = 2;
/// Verified-partition bitmap persisted at most this often.
const PERSIST_EVERY: Duration = Duration::from_secs(5);

fn env_u64(name: &str, default: u64) -> u64 {
    std::env::var(name)
        .ok()
        .and_then(|v| v.trim().parse::<u64>().ok())
        .unwrap_or(default)
}

/// `MAREKVS_SEED_SYNC_PARALLEL` (default 4): partitions in flight.
fn parallel() -> usize {
    static V: OnceLock<usize> = OnceLock::new();
    *V.get_or_init(|| env_u64("MAREKVS_SEED_SYNC_PARALLEL", 4).max(1) as usize)
}

/// `MAREKVS_SEED_SYNC_RETRIES` (default 3): failed attempts before demotion.
fn retries() -> u32 {
    static V: OnceLock<u32> = OnceLock::new();
    *V.get_or_init(|| env_u64("MAREKVS_SEED_SYNC_RETRIES", 3).clamp(1, 1000) as u32)
}

/// `MAREKVS_SEED_PEER_WAIT_SECS` (default 0 = wait forever).
fn peer_wait() -> Duration {
    static V: OnceLock<Duration> = OnceLock::new();
    *V.get_or_init(|| Duration::from_secs(env_u64("MAREKVS_SEED_PEER_WAIT_SECS", 0)))
}

/// `MAREKVS_SEED_DEADLINE_SECS` (default 7200, 0 = none): how long seed mode
/// may hold the join gate. On expiry every unverified partition is dropped
/// and streamed, so a seed that cannot finish (no donor, a stuck peer) turns
/// into an ordinary join instead of holding the node forever: the startup
/// probe is `/alive` and would never restart it.
fn deadline() -> Duration {
    static V: OnceLock<Duration> = OnceLock::new();
    *V.get_or_init(|| Duration::from_secs(env_u64("MAREKVS_SEED_DEADLINE_SECS", 7200)))
}

/// Donor side: `MAREKVS_SEED_SYNC_RATE_MB` (default 256 MiB/s, 0 =
/// unlimited) over bytes read by seed scans.
pub(crate) fn seed_sync_rate_bytes_per_sec() -> u64 {
    static V: OnceLock<u64> = OnceLock::new();
    *V.get_or_init(|| env_u64("MAREKVS_SEED_SYNC_RATE_MB", 256).saturating_mul(1024 * 1024))
}

/// Sleep just enough to hold `rate` bytes/s over `bytes` since `started`.
async fn pace(rate: u64, bytes: u64, started: Instant) {
    if rate == 0 {
        return;
    }
    let due = Duration::from_secs_f64(bytes as f64 / rate as f64);
    if let Some(ahead) = due.checked_sub(started.elapsed()) {
        tokio::time::sleep(ahead).await;
    }
}

/// The joiner's seed-mode state.
pub(crate) struct SeedRun {
    pub active: bool,
    /// Source, cut and restore time (its `verified` field is unused here).
    pub info: SeedState,
    /// Partitions holding data that is not known to be in sync: checkpoint
    /// data, or a partition whose sync went stale. Removed by demotion.
    pub data_pids: BTreeSet<Pid>,
    /// Partitions in sync with a live co-owner, with the Unix ms of that sync
    /// (verification or stream completion). Seed mode applies no
    /// replication, so a sync older than [`max_sync_age_ms`] is stale.
    pub verified: BTreeMap<Pid, u64>,
    /// The subset of `verified` that was streamed rather than verified. In
    /// this process it is treated like any streamed partition of an ordinary
    /// join (not re-checked for age); after a restart its age counts.
    pub streamed: BTreeSet<Pid>,
    pub inflight: HashMap<Pid, Attempt>,
    pub failures: HashMap<Pid, u32>,
    /// Partitions whose demotion (range delete) failed: still held, retried
    /// every round, never synced or streamed until it succeeds.
    pub demote_retry: BTreeMap<Pid, Demotion>,
    /// Last computed scope: future-owned, checkpoint data, not verified.
    pub pending: BTreeSet<Pid>,
    /// A scope was computed against a view with an Active other member.
    pub scoped: bool,
    pub dirty: bool,
    pub last_persist: Instant,
    pub no_peer_since: Option<Instant>,
    pub started: Instant,
    /// Unowned partitions a forced finish could not purge. Outlives seed mode:
    /// they are never pushed by anti-entropy nor served, and the purge is
    /// retried until it succeeds.
    pub unpurged: BTreeSet<Pid>,
    pub fence: seed::PidFence,
}

/// A partition synced longer ago than this is synced again before the node
/// serves it: half of gc_grace, so a delete the node missed after the sync
/// (seed mode drops replication) still has a live tombstone on the owners for
/// at least gc_grace/2 after the node goes Active, for anti-entropy to bring.
pub(crate) fn max_sync_age_ms() -> u64 {
    store::gc_grace().as_millis() as u64 / 2
}

impl SeedRun {
    pub fn inactive() -> SeedRun {
        SeedRun {
            active: false,
            info: SeedState {
                source_node: None,
                cut_unix_ms: 0,
                restored_unix_ms: 0,
                restored_bytes: 0,
                verified: Vec::new(),
            },
            data_pids: BTreeSet::new(),
            verified: BTreeMap::new(),
            streamed: BTreeSet::new(),
            inflight: HashMap::new(),
            failures: HashMap::new(),
            demote_retry: BTreeMap::new(),
            pending: BTreeSet::new(),
            scoped: false,
            dirty: false,
            last_persist: Instant::now(),
            no_peer_since: None,
            started: Instant::now(),
            unpurged: BTreeSet::new(),
            fence: seed::PidFence::new(),
        }
    }

    /// Seed mode for `state`, with `data_pids` the partitions holding data.
    /// Partitions synced too long ago (a crash left the node down) are
    /// unverified again.
    pub fn load(state: SeedState, data_pids: BTreeSet<Pid>, now_ms: u64) -> SeedRun {
        let verified = state.verified.iter().copied().collect();
        let mut run = SeedRun {
            active: true,
            info: state,
            data_pids,
            verified,
            ..SeedRun::inactive()
        };
        run.evict_stale(now_ms, max_sync_age_ms(), true);
        run
    }

    /// `pid` holds data not known to be in sync: it must be neither
    /// bootstrapped by stream nor served.
    pub fn holds(&self, pid: Pid) -> bool {
        self.active && self.data_pids.contains(&pid) && !self.verified.contains_key(&pid)
    }

    /// Syncs older than `max_age_ms` are stale: their partitions hold data
    /// again that must be verified. Streamed partitions count only with
    /// `streamed_too` (at load: the node was down). Returns how many went
    /// stale.
    pub fn evict_stale(&mut self, now_ms: u64, max_age_ms: u64, streamed_too: bool) -> usize {
        let stale: Vec<Pid> = self
            .verified
            .iter()
            .filter(|(p, _)| streamed_too || !self.streamed.contains(p))
            .filter(|(_, t)| now_ms.saturating_sub(**t) > max_age_ms)
            .map(|(p, _)| *p)
            .collect();
        for pid in &stale {
            self.verified.remove(pid);
            self.streamed.remove(pid);
            self.data_pids.insert(*pid);
        }
        if !stale.is_empty() {
            self.dirty = true;
        }
        stale.len()
    }

    /// Recompute the scope against the future-owned set.
    pub fn rescope(&mut self, future: &HashSet<Pid>, now_ms: u64, max_age_ms: u64) {
        let stale = self.evict_stale(now_ms, max_age_ms, false);
        if stale > 0 {
            tracing::debug!(
                partitions = stale,
                "seed: partitions verified more than gc_grace/2 ago are verified again"
            );
        }
        self.pending = self
            .data_pids
            .iter()
            .filter(|p| {
                future.contains(p)
                    && !self.verified.contains_key(p)
                    && !self.demote_retry.contains_key(p)
            })
            .copied()
            .collect();
        let dropped: Vec<Pid> = self
            .inflight
            .keys()
            .filter(|p| !self.pending.contains(p))
            .copied()
            .collect();
        for pid in dropped {
            self.end_attempt(pid);
        }
        self.scoped = true;
    }

    pub fn start_attempt(&mut self, pid: Pid, a: Attempt) {
        self.fence.arm(pid, a.id);
        self.inflight.insert(pid, a);
    }

    /// Every path that ends an attempt goes through here, so its queued
    /// range data can no longer apply.
    pub fn end_attempt(&mut self, pid: Pid) -> Option<Attempt> {
        self.fence.disarm(pid);
        self.inflight.remove(&pid)
    }

    pub fn end_all_attempts(&mut self) {
        let pids: Vec<Pid> = self.inflight.keys().copied().collect();
        for pid in pids {
            self.end_attempt(pid);
        }
    }

    /// Future-owned partitions that still hold unsynced data, or whose
    /// demotion is still being retried: seed mode cannot end.
    pub fn blocking(&self, future: &HashSet<Pid>) -> Vec<Pid> {
        let mut out: Vec<Pid> = future.iter().filter(|p| self.holds(**p)).copied().collect();
        out.extend(self.demote_retry.keys().copied());
        out.sort_unstable();
        out.dedup();
        out
    }

    /// The time the node's future-owned data is in sync as of: the oldest
    /// sync among them (`now_ms` when there is none). Written to
    /// `alive:last` when seed mode ends, so a crash before the first
    /// heartbeat is measured against it by the gc_grace rejoin rule.
    pub fn in_sync_since(&self, future: &HashSet<Pid>, now_ms: u64) -> u64 {
        self.verified
            .iter()
            .filter(|(p, _)| future.contains(p))
            .map(|(_, t)| *t)
            .min()
            .unwrap_or(now_ms)
            .min(now_ms)
    }

    /// A partition finished streaming while seed mode is active: it is in
    /// sync as of now, like a verified one.
    pub fn mark_streamed(&mut self, pid: Pid, now_ms: u64) {
        if self.active && !self.data_pids.contains(&pid) {
            self.verified.insert(pid, now_ms);
            self.streamed.insert(pid);
            self.dirty = true;
        }
    }

    fn state_bytes(&self) -> Vec<u8> {
        SeedState {
            verified: self.verified.iter().map(|(p, t)| (*p, *t)).collect(),
            ..self.info.clone()
        }
        .encode()
    }
}

/// Partitions holding data, probed once at start (before anything can write).
/// A failed probe counts as data: it is then verified or purged, never
/// silently trusted.
pub(crate) async fn probe_data_pids(store: &std::sync::Arc<store::Store>) -> BTreeSet<Pid> {
    let mut out = BTreeSet::new();
    for pid in 0..marekvs_core::PARTITIONS as Pid {
        let has = store
            .run(pid, move |ctx| store::partition_has_data(ctx, pid))
            .await;
        if has.unwrap_or(true) {
            out.insert(pid);
        }
    }
    out
}

impl ReplEngine {
    /// Seed-mode lines for `INFO replication`.
    pub fn seed_info(&self) -> String {
        let s = self.seed.lock();
        format!(
            "seed_active:{}\r\nseed_source_node:{}\r\nseed_cut_unix_ms:{}\r\nseed_pending_pids:{}\r\n",
            u8::from(s.active),
            s.info
                .source_node
                .map_or_else(|| "unknown".to_string(), |n| n.to_string()),
            s.info.cut_unix_ms,
            if s.active { s.pending.len() } else { 0 },
        )
    }

    /// True while seed mode holds the join gate.
    pub fn seed_active(&self) -> bool {
        self.seed.lock().active
    }

    pub(crate) fn seed_holds(&self, pid: Pid) -> bool {
        self.seed.lock().holds(pid)
    }

    pub(crate) fn seed_pending_count(&self) -> usize {
        let s = self.seed.lock();
        if s.active {
            s.pending.len()
        } else {
            0
        }
    }

    /// Joiner driver: scope, start attempts, demote, finish. Exits when seed
    /// mode ends.
    pub(crate) fn spawn_seed_sync(self: std::sync::Arc<Self>) {
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = tokio::time::sleep(Duration::from_secs(1)) => {}
                    _ = self.seed_kick.notified() => {}
                }
                let (active, unpurged) = {
                    let s = self.seed.lock();
                    (s.active, !s.unpurged.is_empty())
                };
                if active {
                    self.seed_round().await;
                } else if unpurged {
                    // A forced finish left unowned partitions behind.
                    tokio::time::sleep(Duration::from_secs(30)).await;
                    self.retry_unpurged().await;
                } else {
                    return;
                }
            }
        });
    }

    /// One driver round; true when seed mode ended.
    async fn seed_round(&self) -> bool {
        let view = self.cluster.view();
        let self_id = self.store.node_id;
        let limit = deadline();
        if !limit.is_zero() && self.seed.lock().started.elapsed() >= limit {
            tracing::error!(
                deadline_secs = limit.as_secs(),
                "seed: MAREKVS_SEED_DEADLINE_SECS expired; dropping every unverified \
                 partition and streaming it instead"
            );
            return self.abandon_seed(Demotion::Deadline).await;
        }
        // Demotions whose range delete failed: retry before anything else.
        let retry: Vec<(Pid, Demotion)> = self
            .seed
            .lock()
            .demote_retry
            .iter()
            .map(|(p, w)| (*p, *w))
            .collect();
        let mut demoted = false;
        for (pid, why) in retry {
            demoted |= self.demote_seed_pid(pid, why).await;
        }
        let active_others = view
            .members
            .iter()
            .any(|m| m.node != self_id && m.phase == NodePhase::Active);
        if !active_others {
            let since = *self
                .seed
                .lock()
                .no_peer_since
                .get_or_insert_with(Instant::now);
            let wait = peer_wait();
            if !wait.is_zero() && since.elapsed() >= wait {
                tracing::error!(
                    waited_secs = wait.as_secs(),
                    "seed: no Active member within MAREKVS_SEED_PEER_WAIT_SECS: a seed is \
                     only verified against a live cluster, so it is DROPPED and this node \
                     starts empty. To recover a whole cluster from backups, restore it in \
                     cluster mode (MAREKVS_RESTORE_MODE=cluster) instead"
                );
                return self.abandon_seed(Demotion::PeerWait).await;
            }
            return false;
        }
        self.seed.lock().no_peer_since = None;

        // Attempts that went quiet.
        let stale: Vec<Pid> = self
            .seed
            .lock()
            .inflight
            .iter()
            .filter(|(_, a)| a.last_progress.elapsed() >= SEED_SYNC_IDLE)
            .map(|(p, _)| *p)
            .collect();
        for pid in stale {
            self.seed_attempt_failed(pid, "no progress").await;
        }

        let future: HashSet<Pid> = self.cluster.future_owned_pids().into_iter().collect();
        let (pending, mut per_donor, mut inflight) = {
            let mut s = self.seed.lock();
            let first = !s.scoped;
            s.rescope(&future, store::now_ms(), max_sync_age_ms());
            if first {
                tracing::info!(
                    pending = s.pending.len(),
                    checkpoint_pids = s.data_pids.len(),
                    verified = s.verified.len(),
                    "seed: sync scoped against a live view"
                );
            }
            let mut per_donor: HashMap<NodeId, usize> = HashMap::new();
            for a in s.inflight.values() {
                *per_donor.entry(a.donor).or_default() += 1;
            }
            let pending: Vec<Pid> = s
                .pending
                .iter()
                .filter(|p| !s.inflight.contains_key(p))
                .copied()
                .collect();
            (pending, per_donor, s.inflight.len())
        };
        self.engine
            .metrics
            .seed_pending_pids
            .set(self.seed_pending_count() as i64);

        let connected: HashSet<NodeId> = self.mesh.connected_peers().into_iter().collect();
        for pid in pending {
            if inflight >= parallel() {
                break;
            }
            // Donors are the partition's CURRENT Active owners: they hold
            // the authoritative copy now (with replicas_n = 1 the joiner's
            // future co-owner set is empty, and the current owner is the
            // only copy), and a donor refuses a partition it does not own.
            let co: Vec<(NodeId, Option<u32>)> = view
                .owners(pid, self.cluster.replicas_n)
                .into_iter()
                .filter(|o| {
                    *o != self_id
                        && view
                            .members
                            .iter()
                            .any(|m| m.node == *o && m.phase == NodePhase::Active)
                })
                .map(|o| {
                    let f = connected
                        .contains(&o)
                        .then(|| self.mesh.peer_features(o))
                        .flatten();
                    (o, f)
                })
                .collect();
            // Owners promoted by a lost owner refuse until repaired: last.
            let co = self.settled_first(pid, co, |(o, _)| *o);
            let candidates = match seed::donors(&co) {
                None => {
                    tracing::info!(
                        pid,
                        "seed: no co-owner supports seed sync; streaming the partition instead"
                    );
                    demoted |= self.demote_seed_pid(pid, Demotion::NoDonor).await;
                    continue;
                }
                Some(c) => c,
            };
            let free: Vec<NodeId> = candidates
                .into_iter()
                .filter(|d| per_donor.get(d).copied().unwrap_or(0) < PER_DONOR_INFLIGHT)
                .collect();
            if free.is_empty() {
                continue;
            }
            let donor = free[(self.pseudo_rand() % free.len() as u64) as usize];
            let id = self.req_id();
            self.seed.lock().start_attempt(pid, Attempt::new(id, donor));
            if self
                .mesh
                .send_bulk(donor, PeerMsg::SeedSyncReq { pid, id })
                .await
            {
                *per_donor.entry(donor).or_default() += 1;
                inflight += 1;
            } else {
                self.seed.lock().end_attempt(pid);
            }
        }
        if demoted {
            self.request_bootstraps(&view).await;
        }
        self.persist_seed_state(false).await;

        let seeds_done = {
            let s = self.seed.lock();
            s.scoped && s.pending.is_empty() && s.inflight.is_empty()
        };
        let streams_done = {
            let g = self.gate.lock();
            g.bootstrap_pending.is_empty() && g.swept_active_view
        };
        if seeds_done && streams_done {
            return self.finish_seed(false).await;
        }
        false
    }

    async fn persist_seed_state(&self, force: bool) {
        let bytes = {
            let mut s = self.seed.lock();
            if !s.active || !s.dirty || (!force && s.last_persist.elapsed() < PERSIST_EVERY) {
                return;
            }
            s.dirty = false;
            s.last_persist = Instant::now();
            s.state_bytes()
        };
        self.store
            .run(0, move |ctx| {
                if let Err(e) = ctx
                    .db
                    .put(&ctx.meta, SEED_STATE_KEY, &bytes, Duration::ZERO)
                {
                    tracing::warn!(?e, "seed: persisting progress failed");
                }
            })
            .await;
    }

    /// Give up seeding `pid`: drop its data so the stream bootstrap treats it
    /// as an empty partition. True when the partition was dropped (the
    /// caller re-runs the bootstrap sweep). When the range delete fails the
    /// partition stays held — never streamed over, synced or served — and the
    /// demotion is retried every round.
    async fn demote_seed_pid(&self, pid: Pid, why: Demotion) -> bool {
        {
            let mut s = self.seed.lock();
            // Disarm first: shard jobs run in order, so range data queued
            // after this point applies nothing (see `PidFence`).
            s.end_attempt(pid);
            s.failures.remove(&pid);
            s.pending.remove(&pid);
            if !s.data_pids.contains(&pid) {
                s.demote_retry.remove(&pid);
                return false;
            }
        }
        let r = self
            .store
            .run(pid, move |ctx| store::delete_partition_range(ctx, pid))
            .await;
        if let Err(e) = r {
            tracing::error!(
                pid,
                error = %e,
                "seed: dropping a demoted partition failed; it stays out of service and \
                 the drop is retried"
            );
            self.seed.lock().demote_retry.insert(pid, why);
            return false;
        }
        {
            let mut s = self.seed.lock();
            s.data_pids.remove(&pid);
            s.verified.remove(&pid);
            s.streamed.remove(&pid);
            s.demote_retry.remove(&pid);
            s.dirty = true;
        }
        // A partition streamed earlier and then gone stale was marked done;
        // it must be streamed again.
        self.gate.lock().bootstrap_done.remove(&pid);
        self.engine
            .metrics
            .seed_demoted_pids_total
            .with_label_values(&[why.as_str()])
            .inc();
        true
    }

    async fn seed_attempt_failed(&self, pid: Pid, why: &str) {
        let (demote, attempts) = {
            let mut s = self.seed.lock();
            let Some(a) = s.end_attempt(pid) else {
                return;
            };
            let n = s.failures.entry(pid).or_insert(0);
            *n += 1;
            tracing::warn!(
                pid,
                donor = a.donor,
                attempt = *n,
                reason = why,
                "seed: partition sync failed"
            );
            (*n >= retries(), *n)
        };
        self.seed_kick.notify_one();
        if demote {
            tracing::warn!(
                pid,
                attempts,
                "seed: giving up on the seed for this partition"
            );
            if self.demote_seed_pid(pid, Demotion::Retries).await {
                let view = self.cluster.view();
                self.request_bootstraps(&view).await;
            }
        }
    }

    fn maybe_complete_seed(&self, pid: Pid, id: u64) {
        let mut s = self.seed.lock();
        if !s
            .inflight
            .get(&pid)
            .is_some_and(|a| a.id == id && a.complete())
        {
            return;
        }
        let a = s.end_attempt(pid).unwrap();
        s.failures.remove(&pid);
        s.verified.insert(pid, store::now_ms());
        s.pending.remove(&pid);
        s.dirty = true;
        drop(s);
        self.seed_kick.notify_one();
        tracing::debug!(
            pid,
            donor = a.donor,
            ms = a.started.elapsed().as_millis() as u64,
            "seed: partition verified"
        );
    }

    /// End seed mode: purge every partition this node will not own, then
    /// drop `seed:state`. One future-owned snapshot is used throughout.
    /// Without `force`, refuse (false; the driver retries) while any
    /// future-owned partition holds unsynced data, a sync went stale, a
    /// demotion is pending, or a purge fails. With `force` (after
    /// [`abandon_seed`] dropped everything unsynced) always end; unowned
    /// partitions that could not be purged are kept out of anti-entropy and
    /// read-through and retried in the background, and the quarantine is
    /// lifted so the node can serve once Active.
    async fn finish_seed(&self, force: bool) -> bool {
        let future: HashSet<Pid> = self.cluster.future_owned_pids().into_iter().collect();
        if !force {
            let mut s = self.seed.lock();
            if s.evict_stale(store::now_ms(), max_sync_age_ms(), false) > 0 {
                return false;
            }
            let blocking = s.blocking(&future);
            if !blocking.is_empty() {
                tracing::debug!(
                    partitions = blocking.len(),
                    "seed: not finishing, future-owned partitions are not in sync"
                );
                return false;
            }
        }
        let mut purged = 0u64;
        let mut failed: BTreeSet<Pid> = BTreeSet::new();
        for pid in 0..marekvs_core::PARTITIONS as Pid {
            if future.contains(&pid) {
                continue;
            }
            self.seed.lock().end_attempt(pid);
            match self.purge_unowned(pid).await {
                Ok(true) => purged += 1,
                Ok(false) => {}
                Err(e) => {
                    // An unowned partition we could not drop may hold deleted
                    // keys whose tombstones are gone.
                    tracing::warn!(pid, error = %e, "seed: purge of an unowned partition failed");
                    if !force {
                        return false;
                    }
                    failed.insert(pid);
                }
            }
        }
        if purged > 0 {
            self.engine
                .metrics
                .seed_purged_unowned_pids_total
                .inc_by(purged);
            // The reclaim worker flushes the range tombstones first; an
            // excise straight after the range deletes would see none of them.
            let with_data = self.partitions_with_data().await;
            self.store.reclaim.request(store::reclaim::ReclaimRequest {
                trigger: store::reclaim::Trigger::Seed,
                purged,
                partitions_with_data: Some(with_data),
            });
        }
        // `alive:last` (only written while Active) is set to when the data is
        // in sync as of, BEFORE `seed:state` goes: a crash after this point
        // restarts as a returning member, and the gc_grace rejoin rule then
        // measures the downtime from the oldest sync, not from now.
        let since = self.seed.lock().in_sync_since(&future, store::now_ms());
        self.store
            .run(0, move |ctx| {
                let _ = ctx.db.put(
                    &ctx.meta,
                    crate::ALIVE_LAST_KEY,
                    &since.to_be_bytes(),
                    Duration::ZERO,
                );
                let _ = ctx.db.delete(&ctx.meta, SEED_STATE_KEY);
            })
            .await;
        let db = self.store.db.clone();
        let _ = tokio::task::spawn_blocking(move || db.sync_wal()).await;
        let (verified, source) = {
            let mut s = self.seed.lock();
            s.active = false;
            s.end_all_attempts();
            s.pending.clear();
            s.unpurged = failed.clone();
            (s.verified.len(), s.info.source_node)
        };
        {
            let mut r = self.rejoin.lock();
            if r.mode == crate::RejoinMode::Seed {
                r.active = false;
            }
        }
        if !failed.is_empty() {
            tracing::error!(
                partitions = failed.len(),
                "seed: ended with unowned partitions not purged; they are never pushed or \
                 served, and the purge is retried"
            );
            self.seed_kick.notify_one();
        }
        let m = &self.engine.metrics;
        m.seed_active.set(0);
        m.seed_pending_pids.set(0);
        tracing::info!(
            verified,
            purged_unowned = purged,
            source_node = ?source,
            "seed: complete; every partition this node will own is verified or streamed"
        );
        true
    }

    async fn purge_unowned(&self, pid: Pid) -> anyhow::Result<bool> {
        self.store
            .run(pid, move |ctx| -> anyhow::Result<bool> {
                if !store::partition_has_data(ctx, pid)? {
                    return Ok(false);
                }
                store::delete_partition_range(ctx, pid)?;
                Ok(true)
            })
            .await
    }

    async fn retry_unpurged(&self) {
        let pids: Vec<Pid> = self.seed.lock().unpurged.iter().copied().collect();
        let mut purged = 0u64;
        for pid in pids {
            match self.purge_unowned(pid).await {
                Ok(dropped) => {
                    purged += u64::from(dropped);
                    self.seed.lock().unpurged.remove(&pid);
                    tracing::info!(pid, "seed: leftover unowned partition purged");
                }
                Err(e) => tracing::warn!(pid, error = %e, "seed: purge retry failed"),
            }
        }
        if purged > 0 {
            // As after the first pass: the range tombstones only free disk
            // once the reclaim worker has flushed and excised.
            let with_data = self.partitions_with_data().await;
            self.store.reclaim.request(store::reclaim::ReclaimRequest {
                trigger: store::reclaim::Trigger::Seed,
                purged,
                partitions_with_data: Some(with_data),
            });
        }
    }

    /// An unowned partition a forced seed finish could not purge: never
    /// pushed by anti-entropy, never served.
    pub(crate) fn seed_unpurged(&self, pid: Pid) -> bool {
        self.seed.lock().unpurged.contains(&pid)
    }

    /// A partition finished streaming (`BootstrapDone`).
    pub(crate) fn seed_streamed(&self, pid: Pid) {
        self.seed.lock().mark_streamed(pid, store::now_ms());
    }

    /// Drop every partition not in sync (unverified, or synced too long ago)
    /// and end seed mode. Used when the join times out, the seed deadline
    /// expires, or no peer appears: the node may then go Active with empty
    /// partitions (streamed afterwards), never with unsynced ones. False when
    /// a drop failed: seed mode then stays on (the gate held) and the caller
    /// must not make the node Active.
    pub async fn abandon_seed(&self, why: Demotion) -> bool {
        let pids: Vec<Pid> = {
            let mut s = self.seed.lock();
            if !s.active {
                return true;
            }
            s.evict_stale(store::now_ms(), max_sync_age_ms(), false);
            s.data_pids
                .iter()
                .filter(|p| !s.verified.contains_key(p))
                .copied()
                .collect()
        };
        for pid in pids {
            self.demote_seed_pid(pid, why).await;
        }
        if !self.seed.lock().demote_retry.is_empty() {
            tracing::error!(
                "seed: could not drop every unverified partition; the node stays Joining"
            );
            return false;
        }
        // Request the streams while seed mode still holds the gate: once it
        // ends, the gate sees only what is pending, and partitions requested
        // after that point would let it open on empty partitions.
        let view = self.cluster.view();
        self.request_bootstraps(&view).await;
        self.finish_seed(true).await;
        true
    }

    /// The connection to `peer` went down: its attempts will never finish.
    pub(crate) async fn seed_peer_down(&self, peer: NodeId) {
        let pids: Vec<Pid> = self
            .seed
            .lock()
            .inflight
            .iter()
            .filter(|(_, a)| a.donor == peer)
            .map(|(p, _)| *p)
            .collect();
        for pid in pids {
            self.seed_attempt_failed(pid, "donor disconnected").await;
        }
    }

    // ---- joiner handlers --------------------------------------------------

    pub(crate) async fn on_seed_digests(
        &self,
        peer: NodeId,
        pid: Pid,
        id: u64,
        after: Vec<u8>,
        ranges: Vec<SeedRange>,
        done: bool,
    ) {
        let check = {
            let s = self.seed.lock();
            match s.inflight.get(&pid) {
                Some(a) if a.id == id && a.donor == peer => {
                    if a.digests_done || a.next_after != after {
                        Err("digest batch out of sequence")
                    } else if ranges.is_empty() {
                        Err("empty digest batch")
                    } else {
                        Ok(())
                    }
                }
                _ => return, // an abandoned attempt
            }
        };
        if let Err(why) = check {
            self.seed_attempt_failed(pid, why).await;
            return;
        }
        let ends: Vec<Vec<u8>> = ranges.iter().map(|r| r.end.clone()).collect();
        let start = after.clone();
        let local = self
            .store
            .run(pid, move |ctx| {
                let e: Vec<&[u8]> = ends.iter().map(|v| v.as_slice()).collect();
                seed::local_digests(ctx, pid, &start, &e)
            })
            .await;
        let Ok(local) = local else {
            self.engine.metrics.scan_errors_total.inc();
            self.seed_attempt_failed(pid, "local scan incomplete").await;
            return;
        };
        // Adjacent mismatched ranges are requested as one span: under heavy
        // churn most ranges differ, and one request per 32 records would be
        // all round trips.
        let mut wanted: Vec<(Vec<u8>, Vec<u8>)> = Vec::new();
        let mut mismatched = 0usize;
        let mut prev = after;
        let mut extend = false;
        for (r, (count, digest)) in ranges.iter().zip(local) {
            if r.count != count || r.digest != digest {
                mismatched += 1;
                match wanted.last_mut() {
                    Some(last) if extend => last.1 = r.end.clone(),
                    _ => wanted.push((prev.clone(), r.end.clone())),
                }
                extend = true;
            } else {
                extend = false;
            }
            prev = r.end.clone();
        }
        tracing::trace!(
            pid,
            ranges = ranges.len(),
            mismatched,
            requests = wanted.len(),
            done,
            "seed digests compared"
        );
        let m = &self.engine.metrics;
        m.seed_sync_ranges_total
            .with_label_values(&["match"])
            .inc_by((ranges.len() - mismatched) as u64);
        m.seed_sync_ranges_total
            .with_label_values(&["mismatch"])
            .inc_by(mismatched as u64);
        {
            let mut s = self.seed.lock();
            let Some(a) = s.inflight.get_mut(&pid).filter(|a| a.id == id) else {
                return;
            };
            a.next_after = prev;
            a.digests_done = done;
            a.last_progress = Instant::now();
            for (from, to) in &wanted {
                a.outstanding.insert(from.clone(), to.clone());
            }
        }
        for (from, to) in wanted {
            let msg = PeerMsg::SeedRangeReq {
                pid,
                id,
                after: from,
                upto: to,
            };
            if !self.mesh.send_bulk(peer, msg).await {
                self.seed_attempt_failed(pid, "range request not sent")
                    .await;
                return;
            }
        }
        self.maybe_complete_seed(pid, id);
    }

    #[allow(clippy::too_many_arguments)] // one wire message, unpacked
    pub(crate) async fn on_seed_range_data(
        &self,
        peer: NodeId,
        pid: Pid,
        id: u64,
        after: Vec<u8>,
        upto: Vec<u8>,
        ops: Vec<ReplOp>,
        last: bool,
    ) {
        let (check, fence) = {
            let mut s = self.seed.lock();
            let fence = s.fence.clone();
            match s.inflight.get_mut(&pid) {
                Some(a) if a.id == id && a.donor == peer => {
                    (a.take_chunk(&after, &upto, last), fence)
                }
                _ => return,
            }
        };
        if let Err(why) = check {
            tracing::warn!(pid, peer, why, "seed: unexpected range data");
            self.seed_attempt_failed(pid, "range data out of sequence")
                .await;
            return;
        }
        // HLC receive rule, as for every ingested record.
        for op in &ops {
            if let Some((env, _)) = Envelope::decode(&op.value) {
                self.store.hlc.observe(env.hlc);
            }
        }
        let records = ops.len() as u64;
        let bytes: u64 = ops
            .iter()
            .map(|o| (o.ikey.len() + o.value.len()) as u64)
            .sum();
        if tracing::enabled!(tracing::Level::TRACE) {
            for op in &ops {
                tracing::trace!(pid, key = %String::from_utf8_lossy(&op.ikey), "seed pulled");
            }
        }
        let r = self
            .store
            .run(pid, move |ctx| {
                // Checked on the shard thread: a demotion or rescope that
                // ended this attempt after the check above has already
                // disarmed it, and its range delete runs before or after
                // this job, never interleaved.
                if !fence.admits(pid, id) {
                    return Ok(None);
                }
                seed::replace_range(ctx, pid, &after, &upto, &ops, peer).map(Some)
            })
            .await;
        match r {
            Ok(None) => return,
            Ok(Some(shed)) => {
                let m = &self.engine.metrics;
                m.seed_sync_pulled_records_total.inc_by(records);
                m.seed_sync_pulled_bytes_total.inc_by(bytes);
                m.seed_shed_records_total.inc_by(shed);
            }
            Err(_) => {
                self.engine.metrics.scan_errors_total.inc();
                self.seed_attempt_failed(pid, "local scan incomplete").await;
                return;
            }
        }
        self.maybe_complete_seed(pid, id);
    }

    pub(crate) async fn on_seed_abort(&self, peer: NodeId, pid: Pid, id: u64, reason: String) {
        let ours = self
            .seed
            .lock()
            .inflight
            .get(&pid)
            .is_some_and(|a| a.id == id && a.donor == peer);
        if !ours {
            return;
        }
        if reason == seed::OVERSIZED {
            // No retry can carry it: stream the partition instead.
            tracing::warn!(
                pid,
                peer,
                "seed: a record is too large for seed sync; streaming"
            );
            if self.demote_seed_pid(pid, Demotion::Oversized).await {
                let view = self.cluster.view();
                self.request_bootstraps(&view).await;
            }
            return;
        }
        self.seed_attempt_failed(pid, &format!("donor refused: {reason}"))
            .await;
    }

    // ---- donor handlers ---------------------------------------------------

    /// A donor serves only partitions it owns and only while its own data is
    /// trusted (not itself rejoining or seeding).
    fn seed_donor_refusal(&self, pid: Pid) -> Option<&'static str> {
        if self.rejoin.lock().active {
            return Some("donor is itself rejoining");
        }
        if !self.cluster.is_home(pid) {
            return Some("not an owner");
        }
        if self.gained_unrepaired(pid) {
            return Some("gained partition not repaired yet");
        }
        None
    }

    async fn seed_abort(&self, peer: NodeId, pid: Pid, id: u64, reason: &str) {
        self.mesh
            .send_bulk(
                peer,
                PeerMsg::SeedSyncAbort {
                    pid,
                    id,
                    reason: reason.to_string(),
                },
            )
            .await;
    }

    pub(crate) async fn serve_seed_sync(&self, peer: NodeId, pid: Pid, id: u64) {
        if let Some(why) = self.seed_donor_refusal(pid) {
            tracing::info!(pid, peer, why, "refusing seed sync");
            self.seed_abort(peer, pid, id, why).await;
            return;
        }
        if !self.seed_served.lock().begin(peer, pid, id, Instant::now()) {
            return; // duplicate
        }
        let rate = seed_sync_rate_bytes_per_sec();
        let started = Instant::now();
        let mut read = 0u64;
        let mut after: Vec<u8> = Vec::new();
        let mut batch_after: Vec<u8> = Vec::new();
        let mut batch: Vec<SeedRange> = Vec::new();
        let mut total_ranges = 0usize;
        loop {
            if !self.seed_served.lock().is_current(peer, pid, id) {
                tracing::debug!(pid, peer, "seed digests superseded by a newer attempt");
                return;
            }
            let from = after.clone();
            let r = self
                .store
                .run(pid, move |ctx| {
                    seed::digest_ranges(ctx, pid, &from, seed::DIGEST_JOB_RANGES)
                })
                .await;
            let Ok((ranges, done, bytes)) = r else {
                self.engine.metrics.scan_errors_total.inc();
                tracing::warn!(pid, peer, "seed sync aborted: partition scan incomplete");
                self.seed_abort(peer, pid, id, "scan incomplete").await;
                return;
            };
            read += bytes;
            self.engine
                .metrics
                .seed_sync_scanned_bytes_total
                .inc_by(bytes);
            if ranges.iter().any(seed::range_oversized) {
                self.seed_abort(peer, pid, id, seed::OVERSIZED).await;
                return;
            }
            after = ranges.last().map(|r| r.end.clone()).unwrap_or_default();
            total_ranges += ranges.len();
            batch.extend(ranges);
            if done || seed::batch_full(&batch) {
                let msg = PeerMsg::SeedDigests {
                    pid,
                    id,
                    after: std::mem::take(&mut batch_after),
                    ranges: std::mem::take(&mut batch),
                    done,
                };
                if !self.mesh.send_bulk(peer, msg).await {
                    return;
                }
                batch_after = after.clone();
            }
            if done {
                break;
            }
            pace(rate, read, started).await;
        }
        tracing::debug!(
            pid,
            peer,
            ranges = total_ranges,
            bytes = read,
            "seed digests served"
        );
    }

    pub(crate) async fn serve_seed_range(
        &self,
        peer: NodeId,
        pid: Pid,
        id: u64,
        after: Vec<u8>,
        upto: Vec<u8>,
    ) {
        if let Some(why) = self.seed_donor_refusal(pid) {
            self.seed_abort(peer, pid, id, why).await;
            return;
        }
        let rate = seed_sync_rate_bytes_per_sec();
        let started = Instant::now();
        let mut read = 0u64;
        let mut cursor = after;
        loop {
            if !self.seed_served.lock().is_current(peer, pid, id) {
                return; // superseded by a newer attempt
            }
            let (from, to) = (cursor.clone(), upto.clone());
            let r = self
                .store
                .run(pid, move |ctx| seed::range_chunk(ctx, pid, &from, &to))
                .await;
            let Ok((ops, last)) = r else {
                self.engine.metrics.scan_errors_total.inc();
                self.seed_abort(peer, pid, id, "scan incomplete").await;
                return;
            };
            if seed::oversized(&ops) {
                self.seed_abort(peer, pid, id, seed::OVERSIZED).await;
                return;
            }
            let bytes: u64 = ops
                .iter()
                .map(|o| (o.ikey.len() + o.value.len()) as u64)
                .sum();
            read += bytes;
            self.engine
                .metrics
                .seed_sync_scanned_bytes_total
                .inc_by(bytes);
            let chunk_upto = if last {
                upto.clone()
            } else {
                ops.last().map(|o| o.ikey.clone()).unwrap_or_default()
            };
            let msg = PeerMsg::SeedRangeData {
                pid,
                id,
                after: std::mem::replace(&mut cursor, chunk_upto.clone()),
                upto: chunk_upto,
                ops,
                last,
            };
            if !self.mesh.send_bulk(peer, msg).await || last {
                return;
            }
            pace(rate, read, started).await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const MIN: u64 = 60_000;

    fn state(verified: Vec<(u16, u64)>) -> SeedState {
        SeedState {
            source_node: Some(1),
            cut_unix_ms: 0,
            restored_unix_ms: 0,
            restored_bytes: 0,
            verified,
        }
    }

    fn future(p: &[Pid]) -> HashSet<Pid> {
        p.iter().copied().collect()
    }

    #[test]
    fn a_stale_verification_is_verified_again() {
        // Partition 1 verified 10 min ago, partition 2 an hour ago, with a
        // 30-minute bound: 2 holds data again and is pending.
        let now = 100 * MIN;
        let mut r = SeedRun::load(
            state(vec![(1, now - 10 * MIN), (2, now - 60 * MIN)]),
            [1, 2, 3].into(),
            0, // load-time eviction is covered below
        );
        r.verified.insert(2, now - 60 * MIN);
        r.rescope(&future(&[1, 2, 3]), now, 30 * MIN);
        assert!(!r.holds(1));
        assert!(r.holds(2), "a stale sync is not trusted");
        assert_eq!(r.pending, [2, 3].into());
        assert!(r.dirty);
    }

    #[test]
    fn load_unverifies_syncs_that_aged_while_the_node_was_down() {
        let now = store::now_ms();
        let old = now - max_sync_age_ms() - 1;
        let r = SeedRun::load(state(vec![(1, now), (2, old)]), [1].into(), now);
        assert!(!r.holds(1));
        assert!(
            r.holds(2),
            "partition 2 was synced, then the node stayed down"
        );
    }

    #[test]
    fn seed_mode_cannot_end_while_a_future_partition_is_unsynced() {
        let mut r = SeedRun::load(state(vec![(1, 0)]), [1, 2].into(), 0);
        // Scope computed against a view where 2 was not future-owned...
        r.rescope(&future(&[1]), 0, u64::MAX);
        assert!(r.pending.is_empty());
        // ...then the view changed: 2 is future-owned and unverified.
        assert_eq!(r.blocking(&future(&[1, 2])), vec![2]);
        assert!(r.blocking(&future(&[1])).is_empty());
        r.demote_retry.insert(5, Demotion::Retries);
        assert_eq!(r.blocking(&future(&[1])), vec![5]);
    }

    #[test]
    fn a_demotion_being_retried_is_held_but_not_synced() {
        let mut r = SeedRun::load(state(vec![]), [4].into(), 0);
        r.demote_retry.insert(4, Demotion::NoDonor);
        r.rescope(&future(&[4]), 0, u64::MAX);
        assert!(r.pending.is_empty());
        assert!(r.holds(4));
    }

    #[test]
    fn in_sync_since_is_the_oldest_future_sync() {
        let mut r = SeedRun::load(state(vec![(1, 500), (2, 300), (9, 100)]), [].into(), 0);
        assert_eq!(r.in_sync_since(&future(&[1, 2]), 1000), 300);
        assert_eq!(r.in_sync_since(&future(&[]), 1000), 1000);
        r.mark_streamed(3, 200);
        assert_eq!(r.in_sync_since(&future(&[1, 2, 3]), 1000), 200);
        // A streamed partition is not re-checked in this process (it is an
        // ordinary join's partition) but is after a restart.
        assert_eq!(
            r.evict_stale(10_000, 1000, false),
            3,
            "1, 2 and 9 went stale"
        );
        assert!(r.verified.contains_key(&3));
        assert_eq!(r.evict_stale(10_000, 1000, true), 1);
        assert!(r.holds(3));
    }

    #[test]
    fn ending_an_attempt_disarms_its_fence() {
        let mut r = SeedRun::load(state(vec![]), [7].into(), 0);
        r.start_attempt(7, Attempt::new(42, 1));
        assert!(r.fence.admits(7, 42));
        r.rescope(&future(&[]), 0, u64::MAX);
        assert!(r.inflight.is_empty());
        assert!(
            !r.fence.admits(7, 42),
            "a rescoped-away attempt applies nothing"
        );
        r.start_attempt(7, Attempt::new(43, 1));
        r.end_all_attempts();
        assert!(!r.fence.admits(7, 43));
    }
}
