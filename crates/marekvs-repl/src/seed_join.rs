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

use std::collections::{BTreeSet, HashMap, HashSet};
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
/// How long the donor remembers an attempt id it served (dedup window).
const SERVED_WINDOW: Duration = Duration::from_secs(600);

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
    /// Partitions that held checkpoint data at start and were not demoted.
    pub data_pids: BTreeSet<Pid>,
    pub verified: BTreeSet<Pid>,
    pub inflight: HashMap<Pid, Attempt>,
    pub failures: HashMap<Pid, u32>,
    /// Last computed scope: future-owned, checkpoint data, not verified.
    pub pending: BTreeSet<Pid>,
    /// A scope was computed against a view with an Active other member.
    pub scoped: bool,
    pub dirty: bool,
    pub last_persist: Instant,
    pub no_peer_since: Option<Instant>,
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
            verified: BTreeSet::new(),
            inflight: HashMap::new(),
            failures: HashMap::new(),
            pending: BTreeSet::new(),
            scoped: false,
            dirty: false,
            last_persist: Instant::now(),
            no_peer_since: None,
        }
    }

    /// Seed mode for `state`, with `data_pids` the partitions holding data.
    pub fn load(state: SeedState, data_pids: BTreeSet<Pid>) -> SeedRun {
        let verified = state.verified.iter().copied().collect();
        SeedRun {
            active: true,
            info: state,
            data_pids,
            verified,
            ..SeedRun::inactive()
        }
    }

    /// `pid` still holds unverified checkpoint data: it must be neither
    /// bootstrapped by stream nor served.
    pub fn holds(&self, pid: Pid) -> bool {
        self.active && self.data_pids.contains(&pid) && !self.verified.contains(&pid)
    }

    /// Recompute the scope against the future-owned set.
    pub fn rescope(&mut self, future: &HashSet<Pid>) {
        self.pending = self
            .data_pids
            .iter()
            .filter(|p| future.contains(p) && !self.verified.contains(p))
            .copied()
            .collect();
        let pending = &self.pending;
        self.inflight.retain(|p, _| pending.contains(p));
        self.scoped = true;
    }

    fn state_bytes(&self) -> Vec<u8> {
        SeedState {
            verified: self.verified.iter().copied().collect(),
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
                if !self.seed.lock().active {
                    return;
                }
                if self.seed_round().await {
                    return;
                }
            }
        });
    }

    /// One driver round; true when seed mode ended.
    async fn seed_round(&self) -> bool {
        let view = self.cluster.view();
        let self_id = self.store.node_id;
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
                tracing::warn!(
                    waited_secs = wait.as_secs(),
                    "seed: no Active peer within MAREKVS_SEED_PEER_WAIT_SECS; dropping the \
                     unverified seed and starting empty"
                );
                self.abandon_seed(Demotion::PeerWait).await;
                return true;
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
            s.rescope(&future);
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
        let mut demoted = false;
        for pid in pending {
            if inflight >= parallel() {
                break;
            }
            let co: Vec<(NodeId, Option<u32>)> = self
                .cluster
                .future_co_owners(pid)
                .into_iter()
                .filter(|o| {
                    view.members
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
            let candidates = match seed::donors(&co) {
                None => {
                    tracing::info!(
                        pid,
                        "seed: no co-owner supports seed sync; streaming the partition instead"
                    );
                    self.demote_seed_pid(pid, Demotion::NoDonor).await;
                    demoted = true;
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
            self.seed
                .lock()
                .inflight
                .insert(pid, Attempt::new(id, donor));
            if self
                .mesh
                .send_bulk(donor, PeerMsg::SeedSyncReq { pid, id })
                .await
            {
                *per_donor.entry(donor).or_default() += 1;
                inflight += 1;
            } else {
                self.seed.lock().inflight.remove(&pid);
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

    /// Give up seeding `pid`: drop its checkpoint data so the stream bootstrap
    /// treats it as an empty partition. The caller re-runs the bootstrap sweep.
    async fn demote_seed_pid(&self, pid: Pid, why: Demotion) {
        {
            let mut s = self.seed.lock();
            s.inflight.remove(&pid);
            s.failures.remove(&pid);
            s.pending.remove(&pid);
            if !s.data_pids.remove(&pid) {
                return;
            }
            s.dirty = true;
        }
        let r = self
            .store
            .run(pid, move |ctx| store::delete_partition_range(ctx, pid))
            .await;
        if let Err(e) = r {
            tracing::error!(pid, error = %e, "seed: dropping a demoted partition failed");
        }
        self.engine
            .metrics
            .seed_demoted_pids_total
            .with_label_values(&[why.as_str()])
            .inc();
    }

    async fn seed_attempt_failed(&self, pid: Pid, why: &str) {
        let (demote, attempts) = {
            let mut s = self.seed.lock();
            let Some(a) = s.inflight.remove(&pid) else {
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
            self.demote_seed_pid(pid, Demotion::Retries).await;
            let view = self.cluster.view();
            self.request_bootstraps(&view).await;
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
        let a = s.inflight.remove(&pid).unwrap();
        s.failures.remove(&pid);
        s.verified.insert(pid);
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
    /// drop `seed:state`. When a purge fails: without `force`, return false
    /// (seed mode continues and the driver retries next round); with `force`,
    /// end seed mode anyway but keep the quarantine for this process, so the
    /// leftover is never offered to the owners by stranded-record AE.
    async fn finish_seed(&self, force: bool) -> bool {
        let future: HashSet<Pid> = self.cluster.future_owned_pids().into_iter().collect();
        let mut purged = 0u64;
        let mut failed = false;
        for pid in 0..marekvs_core::PARTITIONS as Pid {
            if future.contains(&pid) {
                continue;
            }
            let r = self
                .store
                .run(pid, move |ctx| -> anyhow::Result<bool> {
                    if !store::partition_has_data(ctx, pid)? {
                        return Ok(false);
                    }
                    store::delete_partition_range(ctx, pid)?;
                    Ok(true)
                })
                .await;
            match r {
                Ok(true) => purged += 1,
                Ok(false) => {}
                Err(e) => {
                    // An unowned partition we could not drop may hold deleted
                    // keys whose tombstones are gone, which stranded-record AE
                    // would push to the owners.
                    tracing::warn!(pid, error = %e, "seed: purge of an unowned partition failed");
                    if !force {
                        return false;
                    }
                    failed = true;
                }
            }
        }
        if purged > 0 {
            self.engine
                .metrics
                .seed_purged_unowned_pids_total
                .inc_by(purged);
            let db = self.store.db.clone();
            let data = self.store.data.clone();
            let _ = tokio::task::spawn_blocking(move || db.excise_covered(&data)).await;
        }
        self.store
            .run(0, |ctx| {
                let _ = ctx.db.delete(&ctx.meta, SEED_STATE_KEY);
            })
            .await;
        let db = self.store.db.clone();
        let _ = tokio::task::spawn_blocking(move || db.sync_wal()).await;
        let (verified, source) = {
            let mut s = self.seed.lock();
            s.active = false;
            s.inflight.clear();
            s.pending.clear();
            (s.verified.len(), s.info.source_node)
        };
        if failed {
            tracing::error!(
                "seed: ended with an unowned partition not purged; stranded-record \
                 anti-entropy and cold purge stay off until this process restarts"
            );
        } else {
            let mut r = self.rejoin.lock();
            if r.mode == crate::RejoinMode::Seed {
                r.active = false;
            }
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

    /// Drop every unverified seed partition and end seed mode. Used when the
    /// join times out (`MAREKVS_JOIN_TIMEOUT_SECS`) and when no peer appears
    /// (`MAREKVS_SEED_PEER_WAIT_SECS`): the node may then go Active with
    /// empty partitions, never with unverified ones.
    pub async fn abandon_seed(&self, why: Demotion) {
        let pids: Vec<Pid> = {
            let s = self.seed.lock();
            if !s.active {
                return;
            }
            s.data_pids
                .iter()
                .filter(|p| !s.verified.contains(p))
                .copied()
                .collect()
        };
        for pid in pids {
            self.demote_seed_pid(pid, why).await;
        }
        self.finish_seed(true).await;
        let view = self.cluster.view();
        self.request_bootstraps(&view).await;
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
        let check = {
            let mut s = self.seed.lock();
            match s.inflight.get_mut(&pid) {
                Some(a) if a.id == id && a.donor == peer => a.take_chunk(&after, &upto, last),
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
                seed::replace_range(ctx, pid, &after, &upto, &ops, peer)
            })
            .await;
        match r {
            Ok(shed) => {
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
        if ours {
            self.seed_attempt_failed(pid, &format!("donor refused: {reason}"))
                .await;
        }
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
        {
            let now = Instant::now();
            let mut served = self.seed_served.lock();
            served.retain(|_, (_, t)| now.duration_since(*t) < SERVED_WINDOW);
            if served.get(&(peer, pid)).is_some_and(|(i, _)| *i == id) {
                return; // duplicate
            }
            served.insert((peer, pid), (id, now));
        }
        let rate = seed_sync_rate_bytes_per_sec();
        let started = Instant::now();
        let mut read = 0u64;
        let mut after: Vec<u8> = Vec::new();
        let mut batch_after: Vec<u8> = Vec::new();
        let mut batch: Vec<SeedRange> = Vec::new();
        let mut total_ranges = 0usize;
        loop {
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
            after = ranges.last().map(|r| r.end.clone()).unwrap_or_default();
            total_ranges += ranges.len();
            batch.extend(ranges);
            if done || batch.len() >= seed::DIGEST_BATCH_RANGES {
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
