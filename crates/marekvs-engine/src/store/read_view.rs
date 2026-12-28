//! Bounded, registered read snapshots (plan 05).
//!
//! A [`ReadView`] wraps one ondaDB [`SnapshotHandle`] so a read can outlive a
//! single shard job and run off the shard thread, without the hazards of a
//! bare handle:
//!
//! * **Hold bound.** Every view has a deadline for its purpose. The 2 s stats
//!   task calls [`ViewRegistry::sweep`]; a view past its deadline is revoked:
//!   its handle is taken out of the slot (releasing the pin once no read is
//!   using it), every later read fails with [`ScanIncomplete`], and a scan in
//!   progress stops within [`REVOKE_CHECK_EVERY`] records. The bound is a
//!   property of this wrapper, not of each caller's discipline.
//! * **Admission.** At most `MAREKVS_READ_VIEW_MAX_LIVE` views exist at once,
//!   and none is admitted while the disk or compaction-debt write stop is set:
//!   a node that stopped writes for space needs compaction to reclaim as much
//!   as it can, and a pin works against that. A refused pin is not queued;
//!   every caller has an on-shard fallback.
//! * **Introspection.** ondaDB exposes no live-snapshot count or oldest-pin
//!   age, so the registry keeps its own and publishes
//!   `marekvs_read_view_*`.
//!
//! What a view guarantees: reads see the database exactly as of one engine
//! sequence, **with respect to writes**. TTL is not frozen: ondaDB evaluates
//! expiry against the wall clock, so a record whose engine TTL passes while
//! the view is held disappears from later reads of the same view. A view
//! pinned inside a shard job ([`ReadView::pin_on_shard`]) is also a command
//! boundary for every partition that shard owns, and for no other.
//!
//! What a view must never be used for: evidence for a destructive action.
//! Anything that deletes or overwrites on the strength of a read must read on
//! the owning shard, as close to the write as possible.

use std::collections::HashMap;
use std::ops::Bound;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use ondadb::{ColumnFamily, OndaError, SnapshotHandle, DB};
use parking_lot::{Mutex, RwLock};
use prometheus::{HistogramOpts, HistogramVec, IntCounterVec, Opts, Registry};

use super::{
    env_bool, env_u64, existence, prefix_upper_bound, scan_outcome, visible, Existence,
    ScanIncomplete, ShardCtx, Store,
};
use marekvs_core::envelope::{head, Envelope};
use marekvs_core::ikey;

// A view is pinned on a shard thread and read on a blocking-pool thread.
const _: fn() = || {
    fn send_sync<T: Send + Sync>() {}
    send_sync::<SnapshotHandle>();
    send_sync::<ReadView>();
};

/// A scan in progress re-checks revocation this often (records).
pub const REVOKE_CHECK_EVERY: usize = 256;

/// What a view is for. Sets its deadline and labels its metrics.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ViewPurpose {
    AntiEntropy,
    Bootstrap,
    Keyspace,
}

impl ViewPurpose {
    pub const ALL: [ViewPurpose; 3] = [
        ViewPurpose::AntiEntropy,
        ViewPurpose::Bootstrap,
        ViewPurpose::Keyspace,
    ];

    pub fn label(self) -> &'static str {
        match self {
            ViewPurpose::AntiEntropy => "anti_entropy",
            ViewPurpose::Bootstrap => "bootstrap",
            ViewPurpose::Keyspace => "keyspace",
        }
    }
}

/// Why a pin was refused. Every call site falls back to its on-shard path.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ViewRefused {
    /// `MAREKVS_READ_VIEWS=off`, or the store is closing.
    Disabled,
    /// `MAREKVS_READ_VIEW_MAX_LIVE` views are already alive.
    Limit,
    /// The disk write stop is set.
    Disk,
    /// The compaction-debt write stop is set.
    Compaction,
}

impl ViewRefused {
    pub fn label(self) -> &'static str {
        match self {
            ViewRefused::Disabled => "disabled",
            ViewRefused::Limit => "limit",
            ViewRefused::Disk => "disk",
            ViewRefused::Compaction => "compaction",
        }
    }
}

impl std::fmt::Display for ViewRefused {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "read view refused: {}", self.label())
    }
}

impl std::error::Error for ViewRefused {}

/// Knobs, read once from the environment at open.
#[derive(Debug, Clone)]
pub struct ViewConfig {
    /// `MAREKVS_READ_VIEWS` (default on). Off makes every call site use its
    /// on-shard path.
    pub enabled: bool,
    /// `MAREKVS_READ_VIEW_AE` (default off): anti-entropy partition scans
    /// run off the shard under views. Off until a benchmark on
    /// production-sized partitions shows a gain: locally, with partitions of
    /// tens of records, foreground p99.9 did not move (plan 05).
    pub ae: bool,
    /// `MAREKVS_READ_VIEW_MAX_LIVE` (default 4).
    pub max_live: usize,
    /// `MAREKVS_READ_VIEW_MAX_HOLD_MS` (default 30000): ceiling for any view.
    pub max_hold: Duration,
    /// `MAREKVS_READ_VIEW_AE_HOLD_MS` (default 10000).
    pub ae_hold: Duration,
    /// `MAREKVS_READ_VIEW_BOOTSTRAP_HOLD_MS` (default 15000).
    pub bootstrap_hold: Duration,
    /// `MAREKVS_READ_VIEW_KEYSPACE_HOLD_MS` (default 30000).
    pub keyspace_hold: Duration,
}

impl Default for ViewConfig {
    fn default() -> Self {
        ViewConfig {
            enabled: true,
            ae: false,
            max_live: 4,
            max_hold: Duration::from_millis(30_000),
            ae_hold: Duration::from_millis(10_000),
            bootstrap_hold: Duration::from_millis(15_000),
            keyspace_hold: Duration::from_millis(30_000),
        }
    }
}

impl ViewConfig {
    pub fn from_env() -> Self {
        let d = ViewConfig::default();
        let ms = |var, default: Duration| {
            Duration::from_millis(env_u64(var, default.as_millis() as u64).max(1))
        };
        ViewConfig {
            enabled: env_bool("MAREKVS_READ_VIEWS", d.enabled),
            ae: env_bool("MAREKVS_READ_VIEW_AE", d.ae),
            max_live: env_u64("MAREKVS_READ_VIEW_MAX_LIVE", d.max_live as u64) as usize,
            max_hold: ms("MAREKVS_READ_VIEW_MAX_HOLD_MS", d.max_hold),
            ae_hold: ms("MAREKVS_READ_VIEW_AE_HOLD_MS", d.ae_hold),
            bootstrap_hold: ms("MAREKVS_READ_VIEW_BOOTSTRAP_HOLD_MS", d.bootstrap_hold),
            keyspace_hold: ms("MAREKVS_READ_VIEW_KEYSPACE_HOLD_MS", d.keyspace_hold),
        }
    }

    /// The age at which a view of `purpose` is revoked (clamped to the
    /// ceiling).
    pub fn deadline(&self, purpose: ViewPurpose) -> Duration {
        let d = match purpose {
            ViewPurpose::AntiEntropy => self.ae_hold,
            ViewPurpose::Bootstrap => self.bootstrap_hold,
            ViewPurpose::Keyspace => self.keyspace_hold,
        };
        d.min(self.max_hold)
    }
}

/// Counters and the hold histogram. Created with the store, registered into
/// the process registry by `Engine::new`; gauges are set by
/// `engine_stats::publish_engine_stats`.
pub struct ViewMetrics {
    pub hold_seconds: HistogramVec,
    pub revoked_total: IntCounterVec,
    pub repins_total: IntCounterVec,
    pub refused_total: IntCounterVec,
}

impl ViewMetrics {
    fn new() -> Self {
        let counter = |name: &str, help: &str, label: &str| {
            IntCounterVec::new(Opts::new(name, help), &[label]).expect("read view metric")
        };
        ViewMetrics {
            hold_seconds: HistogramVec::new(
                HistogramOpts::new(
                    "marekvs_read_view_hold_seconds",
                    "How long read views were held, observed at release, by purpose",
                )
                .buckets(vec![
                    0.001, 0.005, 0.025, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0, 60.0,
                ]),
                &["purpose"],
            )
            .expect("read view metric"),
            revoked_total: counter(
                "marekvs_read_view_revoked_total",
                "Read views revoked by the watchdog past their deadline, by purpose",
                "purpose",
            ),
            repins_total: counter(
                "marekvs_read_view_repins_total",
                "Read views dropped and pinned again by a long walk, by purpose",
                "purpose",
            ),
            refused_total: counter(
                "marekvs_read_view_refused_total",
                "Read view pins refused (limit, disk, compaction, disabled)",
                "reason",
            ),
        }
    }

    pub fn register(&self, registry: &Registry) {
        registry
            .register(Box::new(self.hold_seconds.clone()))
            .expect("register read view metric");
        for c in [&self.revoked_total, &self.repins_total, &self.refused_total] {
            registry
                .register(Box::new(c.clone()))
                .expect("register read view metric");
        }
    }
}

struct Slot {
    id: u64,
    purpose: ViewPurpose,
    seq: u64,
    pinned_at: Instant,
    deadline: Duration,
    /// The only owner of the pin outside an in-progress read. Taken out by
    /// revocation and by release.
    handle: Mutex<Option<SnapshotHandle>>,
    revoked: AtomicBool,
}

/// Point-in-time summary for gauges and tests.
#[derive(Debug, Clone, Default)]
pub struct ViewStats {
    pub live: [usize; 3],
    pub oldest_age: Duration,
    pub oldest_seq: Option<u64>,
}

/// Process-wide registry of live read views. One per [`Store`].
pub struct ViewRegistry {
    config: RwLock<ViewConfig>,
    live: Mutex<HashMap<u64, Arc<Slot>>>,
    /// Admission count, kept outside the map so `db.snapshot()` runs without
    /// the registry lock held.
    admitted: AtomicUsize,
    next_id: AtomicU64,
    /// Shared with `Engine::write_stopped` / `Engine::compaction_stopped`.
    pub disk_stop: Arc<AtomicBool>,
    pub compaction_stop: Arc<AtomicBool>,
    closed: AtomicBool,
    reads_in_flight: AtomicUsize,
    /// Pins between their clock read and becoming live (see `pin_begin`).
    pinning: AtomicUsize,
    pub metrics: ViewMetrics,
}

impl ViewRegistry {
    pub fn new(config: ViewConfig) -> Arc<ViewRegistry> {
        Arc::new(ViewRegistry {
            config: RwLock::new(config),
            live: Mutex::new(HashMap::new()),
            admitted: AtomicUsize::new(0),
            next_id: AtomicU64::new(1),
            disk_stop: Arc::new(AtomicBool::new(false)),
            compaction_stop: Arc::new(AtomicBool::new(false)),
            closed: AtomicBool::new(false),
            reads_in_flight: AtomicUsize::new(0),
            pinning: AtomicUsize::new(0),
            metrics: ViewMetrics::new(),
        })
    }

    pub fn config(&self) -> ViewConfig {
        self.config.read().clone()
    }

    /// Replace the knobs (tests, and an operator override at startup).
    pub fn set_config(&self, config: ViewConfig) {
        *self.config.write() = config;
    }

    pub fn enabled(&self) -> bool {
        self.config.read().enabled && !self.closed.load(Ordering::Acquire)
    }

    /// Whether anti-entropy should try a view at all (`MAREKVS_READ_VIEW_AE`
    /// and `MAREKVS_READ_VIEWS` both on).
    pub fn ae_enabled(&self) -> bool {
        self.config.read().ae && self.enabled()
    }

    fn refuse(&self, why: ViewRefused) -> ViewRefused {
        self.metrics
            .refused_total
            .with_label_values(&[why.label()])
            .inc();
        why
    }

    fn pin(
        self: &Arc<Self>,
        db: &DB,
        data: &Arc<ColumnFamily>,
        purpose: ViewPurpose,
    ) -> Result<ReadView, ViewRefused> {
        let slot = self.pin_begin(db, purpose)?;
        self.pin_commit(slot, data)
    }

    /// Admission checks and the engine snapshot. The admission and the
    /// `pinning` count are held until [`pin_commit`](Self::pin_commit).
    fn pin_begin(&self, db: &DB, purpose: ViewPurpose) -> Result<Arc<Slot>, ViewRefused> {
        let cfg = self.config();
        if !cfg.enabled || self.closed.load(Ordering::Acquire) {
            return Err(self.refuse(ViewRefused::Disabled));
        }
        if self.disk_stop.load(Ordering::Relaxed) {
            return Err(self.refuse(ViewRefused::Disk));
        }
        if self.compaction_stop.load(Ordering::Relaxed) {
            return Err(self.refuse(ViewRefused::Compaction));
        }
        if self.admitted.fetch_add(1, Ordering::AcqRel) >= cfg.max_live {
            self.admitted.fetch_sub(1, Ordering::AcqRel);
            return Err(self.refuse(ViewRefused::Limit));
        }
        // Counted before the clock is read, so `wait_pinned_before` never
        // misses a pin whose snapshot predates its cut but is not yet live;
        // `pinned_at` is taken before the snapshot for the same reason.
        self.pinning.fetch_add(1, Ordering::AcqRel);
        let pinned_at = Instant::now();
        let handle = db.snapshot();
        Ok(Arc::new(Slot {
            id: self.next_id.fetch_add(1, Ordering::Relaxed),
            purpose,
            seq: handle.seq(),
            pinned_at,
            deadline: cfg.deadline(purpose),
            handle: Mutex::new(Some(handle)),
            revoked: AtomicBool::new(false),
        }))
    }

    /// Make a begun pin live, unless [`close`](Self::close) ran since the
    /// admission check. `closed` is set under the `live` lock, so either the
    /// slot is inserted before close copies the live set (and close revokes
    /// it), or this sees `closed` and refuses.
    fn pin_commit(
        self: &Arc<Self>,
        slot: Arc<Slot>,
        data: &Arc<ColumnFamily>,
    ) -> Result<ReadView, ViewRefused> {
        let inserted = {
            let mut live = self.live.lock();
            let open = !self.closed.load(Ordering::Acquire);
            if open {
                live.insert(slot.id, slot.clone());
            }
            open
        };
        self.pinning.fetch_sub(1, Ordering::AcqRel);
        if !inserted {
            slot.revoked.store(true, Ordering::Release);
            drop(slot.handle.lock().take());
            self.admitted.fetch_sub(1, Ordering::AcqRel);
            return Err(self.refuse(ViewRefused::Disabled));
        }
        Ok(ReadView {
            slot,
            registry: self.clone(),
            data: data.clone(),
        })
    }

    /// Take the slot out of the live set. Exactly one of release and revoke
    /// wins; the winner returns the admission.
    fn unlink(&self, slot: &Slot) -> bool {
        let removed = self.live.lock().remove(&slot.id).is_some();
        if removed {
            self.admitted.fetch_sub(1, Ordering::AcqRel);
        }
        removed
    }

    fn revoke(&self, slot: &Slot, why: &str) {
        slot.revoked.store(true, Ordering::Release);
        let handle = slot.handle.lock().take();
        drop(handle);
        if self.unlink(slot) && why == "deadline" {
            self.metrics
                .revoked_total
                .with_label_values(&[slot.purpose.label()])
                .inc();
            tracing::warn!(
                purpose = slot.purpose.label(),
                age_ms = slot.pinned_at.elapsed().as_millis() as u64,
                seq = slot.seq,
                "read view held past its deadline: revoked"
            );
        }
    }

    /// Watchdog: revoke every view older than its deadline. Called every 2 s
    /// by the replication stats task. Returns how many were revoked.
    pub fn sweep(&self, now: Instant) -> usize {
        let expired: Vec<Arc<Slot>> = self
            .live
            .lock()
            .values()
            .filter(|s| now.saturating_duration_since(s.pinned_at) > s.deadline)
            .cloned()
            .collect();
        for slot in &expired {
            self.revoke(slot, "deadline");
        }
        expired.len()
    }

    pub fn stats(&self, now: Instant) -> ViewStats {
        let live = self.live.lock();
        let mut stats = ViewStats::default();
        for slot in live.values() {
            let i = ViewPurpose::ALL
                .iter()
                .position(|p| *p == slot.purpose)
                .unwrap_or(0);
            stats.live[i] += 1;
            stats.oldest_age = stats
                .oldest_age
                .max(now.saturating_duration_since(slot.pinned_at));
            stats.oldest_seq = Some(stats.oldest_seq.map_or(slot.seq, |s| s.min(slot.seq)));
        }
        stats
    }

    /// Wait until no live view was pinned before `t`, for at most `timeout`
    /// or until `abort` says so. Returns whether none is left. The reclaim
    /// worker calls this before an excise: ondaDB excises no table a live pin
    /// older than the covering range delete can still see.
    pub fn wait_pinned_before(
        &self,
        t: Instant,
        timeout: Duration,
        abort: impl Fn() -> bool,
    ) -> bool {
        let until = Instant::now() + timeout;
        loop {
            // A pin in progress may have read its clock before `t`.
            if self.pinning.load(Ordering::Acquire) == 0
                && !self.live.lock().values().any(|s| s.pinned_at < t)
            {
                return true;
            }
            if abort() || Instant::now() >= until {
                return false;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    /// Refuse new views, revoke every live one, and wait up to `timeout` for
    /// reads in progress to stop. Called by [`Store::close`] before the
    /// database closes, so no held view can delay a shutdown. Returns false if
    /// a read was still running at the deadline.
    pub fn close(&self, timeout: Duration) -> bool {
        let slots: Vec<Arc<Slot>> = {
            // Under the lock `pin_commit` inserts with: no pin can slip in
            // between setting `closed` and copying the live set.
            let live = self.live.lock();
            self.closed.store(true, Ordering::Release);
            live.values().cloned().collect()
        };
        for slot in &slots {
            self.revoke(slot, "close");
        }
        let until = Instant::now() + timeout;
        while self.reads_in_flight.load(Ordering::Acquire) > 0 {
            if Instant::now() >= until {
                return false;
            }
            std::thread::sleep(Duration::from_millis(5));
        }
        true
    }
}

/// Counts a read in progress for [`ViewRegistry::close`].
struct ReadGuard<'a>(&'a AtomicUsize);

impl Drop for ReadGuard<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}

/// A bounded, registered read snapshot of the data family. Not a
/// [`ShardCtx`]: it has no write methods and no shard-local state.
pub struct ReadView {
    slot: Arc<Slot>,
    registry: Arc<ViewRegistry>,
    data: Arc<ColumnFamily>,
}

impl std::fmt::Debug for ReadView {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ReadView")
            .field("purpose", &self.slot.purpose)
            .field("seq", &self.slot.seq)
            .finish()
    }
}

impl Drop for ReadView {
    fn drop(&mut self) {
        let handle = self.slot.handle.lock().take();
        drop(handle);
        self.registry.unlink(&self.slot);
        self.registry
            .metrics
            .hold_seconds
            .with_label_values(&[self.slot.purpose.label()])
            .observe(self.slot.pinned_at.elapsed().as_secs_f64());
    }
}

impl ReadView {
    /// Pin inside a shard job. The cut is a command boundary for every
    /// partition owned by `ctx.shard`, and only for those: every commit this
    /// shard made has returned (and run its commit hook) before the job
    /// started, and ondaDB raises the snapshot to the calling thread's own
    /// last commit.
    pub fn pin_on_shard(ctx: &ShardCtx, purpose: ViewPurpose) -> Result<ReadView, ViewRefused> {
        ctx.views.pin(&ctx.db, &ctx.data, purpose)
    }

    /// Pin from any thread. A consistent engine sequence, but no command
    /// boundary for any shard: it may land between two commits of one
    /// multi-record command.
    pub fn pin_unaligned(store: &Store, purpose: ViewPurpose) -> Result<ReadView, ViewRefused> {
        store.views.pin(&store.db, &store.data, purpose)
    }

    pub fn seq(&self) -> u64 {
        self.slot.seq
    }

    pub fn purpose(&self) -> ViewPurpose {
        self.slot.purpose
    }

    pub fn age(&self) -> Duration {
        self.slot.pinned_at.elapsed()
    }

    /// True once the watchdog (or close) revoked this view.
    pub fn revoked(&self) -> bool {
        self.slot.revoked.load(Ordering::Acquire)
    }

    fn revoked_err() -> ScanIncomplete {
        ScanIncomplete("read view revoked".into())
    }

    /// The handle for one read, plus the in-flight guard.
    fn begin_read(&self) -> Result<(SnapshotHandle, ReadGuard<'_>), ScanIncomplete> {
        self.registry.reads_in_flight.fetch_add(1, Ordering::AcqRel);
        let guard = ReadGuard(&self.registry.reads_in_flight);
        match self.slot.handle.lock().clone() {
            Some(h) if !self.revoked() => Ok((h, guard)),
            _ => Err(Self::revoked_err()),
        }
    }

    /// Point read. `Ok(None)` for a missing, deleted or engine-expired key;
    /// any other storage error is an error, never a miss.
    pub fn get_raw(&self, ikey: &[u8]) -> Result<Option<Vec<u8>>, ScanIncomplete> {
        let (handle, _guard) = self.begin_read()?;
        match handle.get(&self.data, ikey) {
            Ok(v) => Ok(Some(v)),
            Err(OndaError::NotFound) => Ok(None),
            Err(e) => Err(ScanIncomplete(format!("{e:?}"))),
        }
    }

    /// [`super::scan_from`] against the view: forward from `start` while
    /// keys match `prefix`. Builds a fresh iterator and drops it on return,
    /// so tables are pinned for one call only. Stops with an error if the
    /// view is revoked mid-scan.
    pub fn scan_from(
        &self,
        start: &[u8],
        prefix: &[u8],
        mut f: impl FnMut(&[u8], &[u8]) -> bool,
    ) -> Result<(), ScanIncomplete> {
        let (handle, _guard) = self.begin_read()?;
        let upper = prefix_upper_bound(prefix);
        let mut it = handle.new_iterator_bounded(
            &self.data,
            Bound::Included(start),
            match upper.as_deref() {
                Some(u) => Bound::Excluded(u),
                None => Bound::Unbounded,
            },
        );
        it.seek(start);
        let mut n = 0usize;
        while it.valid() {
            if !it.key().starts_with(prefix) {
                break;
            }
            if !f(it.key(), it.value()) {
                break;
            }
            n += 1;
            if n.is_multiple_of(REVOKE_CHECK_EVERY) && self.revoked() {
                return Err(Self::revoked_err());
            }
            it.next();
        }
        scan_outcome(&it)
    }

    /// Every record under `prefix`, as of the view.
    pub fn scan_prefix(
        &self,
        prefix: &[u8],
        f: impl FnMut(&[u8], &[u8]) -> bool,
    ) -> Result<(), ScanIncomplete> {
        self.scan_from(prefix, prefix, f)
    }
}

/// How often a keyspace walk checks its chunk clock (records).
const WALK_CLOCK_EVERY: usize = 1024;

/// One chunk of [`walk_keyspace`]: visit from `start` until `visit` says
/// stop (`Ok(None)`) or the chunk has run `limit` (`Ok(Some(resume))`, where
/// `resume` is the first key not yet visited).
fn walk_chunk<S>(
    scan: impl FnOnce(&[u8], &mut dyn FnMut(&[u8], &[u8]) -> bool) -> Result<(), ScanIncomplete>,
    start: &[u8],
    state: &mut S,
    visit: &impl Fn(&mut S, &[u8], &[u8]) -> bool,
    began: Instant,
    limit: Duration,
) -> Result<Option<Vec<u8>>, ScanIncomplete> {
    let mut resume = None;
    let mut n = 0usize;
    scan(start, &mut |k, v| {
        n += 1;
        if n.is_multiple_of(WALK_CLOCK_EVERY) && began.elapsed() >= limit {
            resume = Some(k.to_vec());
            return false;
        }
        visit(state, k, v)
    })?;
    Ok(resume)
}

/// Walk the data family from `start` (inclusive) until `visit` returns
/// false, for `KEYS`, `SCAN`, `DBSIZE` and `FLUSHALL` enumeration.
///
/// Each chunk reads under a [`ViewPurpose::Keyspace`] view pinned with
/// [`ReadView::pin_unaligned`] on the blocking pool, so shard 0 is no longer
/// blocked for a whole-store scan. A chunk that runs for half the keyspace
/// deadline drops its view and the walk continues from the same key under a
/// fresh one (`marekvs_read_view_repins_total`): the walk always completes
/// and is never revoked, and is point-in-time per chunk, which is as much as
/// these commands ever promised. When no view can be pinned, the chunk runs
/// on shard 0 as before. No view outlives the call.
pub async fn walk_keyspace<S, V>(
    store: &Arc<Store>,
    mut start: Vec<u8>,
    mut state: S,
    visit: V,
) -> Result<S, ScanIncomplete>
where
    S: Send + 'static,
    V: Fn(&mut S, &[u8], &[u8]) -> bool + Send + Sync + Copy + 'static,
{
    let limit = store.views.config().deadline(ViewPurpose::Keyspace) / 2;
    let mut chunks = 0u64;
    loop {
        let resume;
        match ReadView::pin_unaligned(store, ViewPurpose::Keyspace) {
            Ok(view) => {
                if chunks > 0 {
                    store
                        .views
                        .metrics
                        .repins_total
                        .with_label_values(&[ViewPurpose::Keyspace.label()])
                        .inc();
                }
                let (back, result) = tokio::task::spawn_blocking(move || {
                    let began = view.slot.pinned_at;
                    let r = walk_chunk(
                        |from, f| view.scan_from(from, &[], f),
                        &start,
                        &mut state,
                        &visit,
                        began,
                        limit,
                    );
                    drop(view);
                    (state, r)
                })
                .await
                .map_err(|e| ScanIncomplete(format!("keyspace walk: {e}")))?;
                state = back;
                resume = result?;
            }
            Err(_) => {
                let (back, result) = store
                    .run(0, move |ctx| {
                        let r = walk_chunk(
                            |from, f| super::scan_from(ctx, from, &[], f),
                            &start,
                            &mut state,
                            &visit,
                            Instant::now(),
                            limit,
                        );
                        (state, r)
                    })
                    .await;
                state = back;
                resume = result?;
            }
        }
        chunks += 1;
        match resume {
            None => return Ok(state),
            Some(k) => start = k,
        }
    }
}

/// Reads behind [`key_exists`], from a view or from a shard.
trait KeyReads {
    fn get(&self, ikey: &[u8]) -> Result<Option<Vec<u8>>, ScanIncomplete>;
    /// Forward from `start` while keys start with `prefix`.
    fn scan_from(
        &self,
        start: &[u8],
        prefix: &[u8],
        f: &mut dyn FnMut(&[u8], &[u8]) -> bool,
    ) -> Result<(), ScanIncomplete>;
    fn scan(
        &self,
        prefix: &[u8],
        f: &mut dyn FnMut(&[u8], &[u8]) -> bool,
    ) -> Result<(), ScanIncomplete> {
        self.scan_from(prefix, prefix, f)
    }
}

impl KeyReads for ReadView {
    fn get(&self, ikey: &[u8]) -> Result<Option<Vec<u8>>, ScanIncomplete> {
        self.get_raw(ikey)
    }
    fn scan_from(
        &self,
        start: &[u8],
        prefix: &[u8],
        f: &mut dyn FnMut(&[u8], &[u8]) -> bool,
    ) -> Result<(), ScanIncomplete> {
        ReadView::scan_from(self, start, prefix, f)
    }
}

impl KeyReads for ShardCtx {
    fn get(&self, ikey: &[u8]) -> Result<Option<Vec<u8>>, ScanIncomplete> {
        super::with_raw(self, ikey, |v| v.map(<[u8]>::to_vec))
            .map_err(|e| ScanIncomplete(format!("{e:?}")))
    }
    fn scan_from(
        &self,
        start: &[u8],
        prefix: &[u8],
        f: &mut dyn FnMut(&[u8], &[u8]) -> bool,
    ) -> Result<(), ScanIncomplete> {
        super::scan_from(self, start, prefix, f)
    }
}

/// Whether `userkey` exists, by the rules of [`super::key_type`].
fn key_exists(r: &dyn KeyReads, userkey: &[u8]) -> Result<bool, ScanIncomplete> {
    let now = super::now_ms();
    let live = |v: &[u8], del_hlc| {
        Envelope::decode(v).is_some_and(|(env, pay)| visible(&env, pay, del_hlc, now).is_some())
    };
    if r.get(&ikey::string_key(userkey))?
        .is_some_and(|v| live(&v, 0))
    {
        return Ok(true);
    }
    if let Some(raw) = r.get(&ikey::head_key(userkey))? {
        let head = Envelope::decode(&raw)
            .filter(|(env, _)| !env.is_tombstone() && !env.is_expired(now))
            .and_then(|(_, pay)| head::decode(pay));
        if let Some((ctype, del_hlc)) = head {
            match existence(ctype) {
                Existence::Head => return Ok(true),
                Existence::Never => {}
                Existence::Element(tag) => {
                    let mut found = false;
                    r.scan(&ikey::collection_prefix(tag, userkey), &mut |_, v| {
                        found = live(v, del_hlc);
                        !found
                    })?;
                    if found {
                        return Ok(true);
                    }
                }
            }
        }
    }
    Ok(r.get(&ikey::list_key(userkey))?
        .is_some_and(|v| live(&v, 0)))
}

/// Drop the keys that do not exist from the candidates of a keyspace walk. The
/// walk sees one record at a time, so it cannot tell that a record is dead
/// because its collection's head was deleted, has expired, or is newer. Runs
/// where [`walk_keyspace`] runs, under views of the same purpose and bound.
pub async fn retain_existing(
    store: &Arc<Store>,
    mut keys: Vec<Vec<u8>>,
) -> Result<Vec<Vec<u8>>, ScanIncomplete> {
    fn chunk(
        r: &dyn KeyReads,
        keys: &[Vec<u8>],
        keep: &mut Vec<bool>,
        began: Instant,
        limit: Duration,
    ) -> Result<(), ScanIncomplete> {
        for (n, key) in keys[keep.len()..].iter().enumerate() {
            // At least one per chunk, or a tiny limit would never finish.
            if n > 0 && began.elapsed() >= limit {
                break;
            }
            keep.push(key_exists(r, key)?);
        }
        Ok(())
    }
    let limit = store.views.config().deadline(ViewPurpose::Keyspace) / 2;
    let mut keep = Vec::with_capacity(keys.len());
    while keep.len() < keys.len() {
        let result;
        (keys, keep, result) = match ReadView::pin_unaligned(store, ViewPurpose::Keyspace) {
            Ok(view) => tokio::task::spawn_blocking(move || {
                let r = chunk(&view, &keys, &mut keep, view.slot.pinned_at, limit);
                drop(view);
                (keys, keep, r)
            })
            .await
            .map_err(|e| ScanIncomplete(format!("keyspace walk: {e}")))?,
            Err(_) => {
                store
                    .run(0, move |ctx| {
                        let r = chunk(ctx, &keys, &mut keep, Instant::now(), limit);
                        (keys, keep, r)
                    })
                    .await
            }
        };
        result?;
    }
    let mut keep = keep.into_iter();
    keys.retain(|_| keep.next().unwrap_or(false));
    Ok(keys)
}

/// How long [`key_usage`] may run on a key's shard before it moves to a view.
/// The clock is read every [`WALK_CLOCK_EVERY`] records, so a key smaller than
/// that never looks at it.
const USAGE_ON_SHARD: Duration = Duration::from_millis(1);

/// Where [`key_usage`] stands between chunks.
#[derive(Default)]
struct Usage {
    /// Whether the key exists; decided by the first chunk.
    exists: Option<bool>,
    bytes: u64,
    /// The element prefix being summed, as an index into [`usage_prefixes`].
    prefix: usize,
    /// The first record of that prefix not yet counted.
    resume: Option<Vec<u8>>,
}

/// Every element prefix a user key can own records under. The zset score
/// index is not an element tag (a transfer rebuilds it) but takes space.
fn usage_prefixes(userkey: &[u8]) -> Vec<Vec<u8>> {
    ikey::ELEMENT_TAGS
        .iter()
        .chain(std::iter::once(&ikey::Tag::ZsetScore))
        .map(|&tag| ikey::collection_prefix(tag, userkey))
        .collect()
}

/// One chunk of [`key_usage`]: continue from `u` until done or `limit`.
fn usage_chunk(
    r: &dyn KeyReads,
    userkey: &[u8],
    prefixes: &[Vec<u8>],
    u: &mut Usage,
    began: Instant,
    limit: Duration,
) -> Result<(), ScanIncomplete> {
    if u.exists.is_none() {
        let exists = key_exists(r, userkey)?;
        u.exists = Some(exists);
        if !exists {
            return Ok(());
        }
        for point in [
            ikey::string_key(userkey),
            ikey::head_key(userkey),
            ikey::list_key(userkey),
        ] {
            if let Some(v) = r.get(&point)? {
                u.bytes += (point.len() + v.len()) as u64;
            }
        }
    }
    if u.exists == Some(false) {
        return Ok(());
    }
    let mut n = 0usize;
    while let Some(prefix) = prefixes.get(u.prefix) {
        let start = u.resume.take().unwrap_or_else(|| prefix.clone());
        let mut stopped = None;
        let mut bytes = 0u64;
        r.scan_from(&start, prefix, &mut |k, v| {
            n += 1;
            if n.is_multiple_of(WALK_CLOCK_EVERY) && began.elapsed() >= limit {
                stopped = Some(k.to_vec());
                return false;
            }
            bytes += (k.len() + v.len()) as u64;
            true
        })?;
        u.bytes += bytes;
        if let Some(k) = stopped {
            u.resume = Some(k);
            return Ok(());
        }
        u.prefix += 1;
    }
    Ok(())
}

/// `MEMORY USAGE`: the bytes of every record stored for `userkey` (internal
/// keys plus values, before compression), or `None` when the key does not
/// exist. Element records that a later delete hides but compaction has not
/// yet removed are counted: they take the space too.
///
/// Most keys are small: the first chunk runs on the key's shard with a
/// budget of [`USAGE_ON_SHARD`]. A key that needs longer continues under
/// keyspace views on the blocking pool, so a large collection does not stall
/// its shard; one that outlasts a view resumes in the next at the first
/// record not yet counted. Without views it continues on the shard.
pub async fn key_usage(
    store: &Arc<Store>,
    userkey: Vec<u8>,
) -> Result<Option<u64>, ScanIncomplete> {
    let prefixes = Arc::new(usage_prefixes(&userkey));
    let userkey = Arc::new(userkey);
    let limit = store.views.config().deadline(ViewPurpose::Keyspace) / 2;
    let mut u = {
        let (key, prefixes) = (userkey.clone(), prefixes.clone());
        let (u, r) = store
            .run_key(&userkey, move |ctx| {
                let mut u = Usage::default();
                let r = usage_chunk(ctx, &key, &prefixes, &mut u, Instant::now(), USAGE_ON_SHARD);
                (u, r)
            })
            .await;
        r?;
        u
    };
    loop {
        if u.exists == Some(false) {
            return Ok(None);
        }
        if u.prefix >= prefixes.len() {
            return Ok(Some(u.bytes));
        }
        let result;
        (u, result) = match ReadView::pin_unaligned(store, ViewPurpose::Keyspace) {
            Ok(view) => {
                let (key, prefixes) = (userkey.clone(), prefixes.clone());
                tokio::task::spawn_blocking(move || {
                    let r = usage_chunk(&view, &key, &prefixes, &mut u, view.slot.pinned_at, limit);
                    drop(view);
                    (u, r)
                })
                .await
                .map_err(|e| ScanIncomplete(format!("memory usage: {e}")))?
            }
            Err(_) => {
                let (key, prefixes) = (userkey.clone(), prefixes.clone());
                store
                    .run_key(&userkey, move |ctx| {
                        let r = usage_chunk(ctx, &key, &prefixes, &mut u, Instant::now(), limit);
                        (u, r)
                    })
                    .await
            }
        };
        result?;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store::StoreConfig;

    fn open(dir: &std::path::Path, cfg: ViewConfig) -> Arc<Store> {
        let store = Store::open(&StoreConfig {
            data_dir: dir.to_string_lossy().into_owned(),
            node_id: 1,
            shard_threads: 2,
            sync_mode: ondadb::SyncMode::Interval,
        })
        .unwrap();
        store.views.set_config(cfg);
        store
    }

    fn put(store: &Store, k: &[u8], v: &[u8]) {
        store.db.put(&store.data, k, v, Duration::ZERO).unwrap();
    }

    fn keys(view: &ReadView, prefix: &[u8]) -> Result<Vec<Vec<u8>>, ScanIncomplete> {
        let mut out = Vec::new();
        view.scan_prefix(prefix, |k, _| {
            out.push(k.to_vec());
            true
        })?;
        Ok(out)
    }

    #[test]
    fn a_view_sees_writes_before_its_pin_and_none_after() {
        let dir = tempfile::tempdir().unwrap();
        let store = open(dir.path(), ViewConfig::default());
        put(&store, b"a1", b"old");
        let view = ReadView::pin_unaligned(&store, ViewPurpose::Keyspace).unwrap();
        put(&store, b"a1", b"new");
        put(&store, b"a2", b"x");
        store.db.delete(&store.data, b"a1").ok();
        assert_eq!(view.get_raw(b"a1").unwrap().as_deref(), Some(&b"old"[..]));
        assert_eq!(view.get_raw(b"a2").unwrap(), None);
        assert_eq!(keys(&view, b"a").unwrap(), vec![b"a1".to_vec()]);
        drop(view);
        let later = ReadView::pin_unaligned(&store, ViewPurpose::Keyspace).unwrap();
        assert_eq!(later.get_raw(b"a1").unwrap(), None);
        assert_eq!(keys(&later, b"a").unwrap(), vec![b"a2".to_vec()]);
    }

    #[tokio::test]
    async fn a_view_pinned_on_a_shard_sees_that_shards_last_commit() {
        let dir = tempfile::tempdir().unwrap();
        let store = open(dir.path(), ViewConfig::default());
        let started = Instant::now();
        let view = store
            .run(3, |ctx| {
                ctx.db.put(&ctx.data, b"k", b"v", Duration::ZERO).unwrap();
                ReadView::pin_on_shard(ctx, ViewPurpose::AntiEntropy).unwrap()
            })
            .await;
        // ondaDB's own-floor wait is a no-op on the thread that committed.
        assert!(started.elapsed() < Duration::from_secs(5));
        let got = tokio::task::spawn_blocking(move || view.get_raw(b"k").unwrap())
            .await
            .unwrap();
        assert_eq!(got.as_deref(), Some(&b"v"[..]));
    }

    #[test]
    fn the_watchdog_revokes_a_view_and_releases_its_pin() {
        let dir = tempfile::tempdir().unwrap();
        let store = open(dir.path(), ViewConfig::default());
        put(&store, b"k", b"v");
        let view = ReadView::pin_unaligned(&store, ViewPurpose::AntiEntropy).unwrap();
        put(&store, b"k", b"v2");
        assert!(store.db.oldest_snapshot_for_tests() < store.db.visible_seq());
        assert_eq!(store.views.stats(Instant::now()).live, [1, 0, 0]);
        // Not yet due.
        assert_eq!(store.views.sweep(Instant::now()), 0);
        let due = Instant::now() + ViewConfig::default().ae_hold + Duration::from_millis(1);
        assert_eq!(store.views.sweep(due), 1);
        assert!(view.revoked());
        assert!(view.get_raw(b"k").is_err());
        assert!(keys(&view, b"").is_err());
        assert_eq!(
            store
                .views
                .metrics
                .revoked_total
                .with_label_values(&["anti_entropy"])
                .get(),
            1
        );
        assert_eq!(store.db.oldest_snapshot_for_tests(), store.db.visible_seq());
        assert_eq!(store.views.stats(Instant::now()).live, [0, 0, 0]);
        // The revoked view no longer counts against admission.
        let cfg = ViewConfig {
            max_live: 1,
            ..ViewConfig::default()
        };
        store.views.set_config(cfg);
        let again = ReadView::pin_unaligned(&store, ViewPurpose::AntiEntropy).unwrap();
        drop(view);
        drop(again);
        assert_eq!(store.views.stats(Instant::now()).live, [0, 0, 0]);
    }

    #[test]
    fn a_scan_in_progress_stops_once_revoked() {
        let dir = tempfile::tempdir().unwrap();
        let store = open(dir.path(), ViewConfig::default());
        for i in 0..(REVOKE_CHECK_EVERY * 4) {
            put(&store, format!("r{i:06}").as_bytes(), b"v");
        }
        let view = ReadView::pin_unaligned(&store, ViewPurpose::Keyspace).unwrap();
        let mut seen = 0;
        let res = view.scan_prefix(b"r", |_, _| {
            seen += 1;
            if seen == 10 {
                store
                    .views
                    .sweep(Instant::now() + Duration::from_secs(3600));
            }
            true
        });
        assert!(res.is_err());
        assert_eq!(seen, REVOKE_CHECK_EVERY);
    }

    #[test]
    fn admission_is_bounded_and_refused_under_write_stops() {
        let dir = tempfile::tempdir().unwrap();
        let store = open(
            dir.path(),
            ViewConfig {
                max_live: 2,
                ..ViewConfig::default()
            },
        );
        let refused = |r: &str| {
            store
                .views
                .metrics
                .refused_total
                .with_label_values(&[r])
                .get()
        };
        let a = ReadView::pin_unaligned(&store, ViewPurpose::Keyspace).unwrap();
        let b = ReadView::pin_unaligned(&store, ViewPurpose::Bootstrap).unwrap();
        assert_eq!(
            ReadView::pin_unaligned(&store, ViewPurpose::Keyspace).unwrap_err(),
            ViewRefused::Limit
        );
        assert_eq!(refused("limit"), 1);
        drop(a);
        drop(b);
        store.views.disk_stop.store(true, Ordering::Relaxed);
        assert_eq!(
            ReadView::pin_unaligned(&store, ViewPurpose::Keyspace).unwrap_err(),
            ViewRefused::Disk
        );
        store.views.disk_stop.store(false, Ordering::Relaxed);
        store.views.compaction_stop.store(true, Ordering::Relaxed);
        assert_eq!(
            ReadView::pin_unaligned(&store, ViewPurpose::Keyspace).unwrap_err(),
            ViewRefused::Compaction
        );
        store.views.compaction_stop.store(false, Ordering::Relaxed);
        store.views.set_config(ViewConfig {
            enabled: false,
            ..ViewConfig::default()
        });
        assert_eq!(
            ReadView::pin_unaligned(&store, ViewPurpose::Keyspace).unwrap_err(),
            ViewRefused::Disabled
        );
        assert_eq!(refused("disk"), 1);
        assert_eq!(refused("compaction"), 1);
        assert_eq!(refused("disabled"), 1);
        store.views.set_config(ViewConfig::default());
        let c = ReadView::pin_unaligned(&store, ViewPurpose::Keyspace).unwrap();
        drop(c);
        let hist = store
            .views
            .metrics
            .hold_seconds
            .with_label_values(&["keyspace"]);
        assert_eq!(hist.get_sample_count(), 2);
    }

    #[test]
    fn the_engine_ttl_is_not_frozen_by_a_view() {
        // Pins the documented contract: views are stable against writes,
        // not against time.
        let dir = tempfile::tempdir().unwrap();
        let store = open(dir.path(), ViewConfig::default());
        store
            .db
            .put(&store.data, b"t", b"v", Duration::from_millis(300))
            .unwrap();
        let view = ReadView::pin_unaligned(&store, ViewPurpose::Keyspace).unwrap();
        assert!(view.get_raw(b"t").unwrap().is_some());
        std::thread::sleep(Duration::from_millis(1500));
        assert_eq!(view.get_raw(b"t").unwrap(), None);
        assert!(keys(&view, b"t").unwrap().is_empty());
    }

    #[test]
    fn excise_waits_for_older_views_only() {
        let dir = tempfile::tempdir().unwrap();
        let store = open(dir.path(), ViewConfig::default());
        let old = ReadView::pin_unaligned(&store, ViewPurpose::AntiEntropy).unwrap();
        let cut = Instant::now();
        let newer = ReadView::pin_unaligned(&store, ViewPurpose::AntiEntropy).unwrap();
        assert!(!store
            .views
            .wait_pinned_before(cut, Duration::from_millis(30), || false));
        // An abort ends the wait at once.
        let started = Instant::now();
        assert!(!store
            .views
            .wait_pinned_before(cut, Duration::from_secs(30), || true));
        assert!(started.elapsed() < Duration::from_secs(1));
        let dropper = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(50));
            drop(old);
        });
        assert!(store
            .views
            .wait_pinned_before(cut, Duration::from_secs(5), || false));
        dropper.join().unwrap();
        drop(newer);
    }

    /// Review finding: a pin that passed its admission check before close,
    /// and becomes live after close copied the live set, must not survive.
    #[test]
    fn a_pin_racing_close_is_refused_and_releases_its_snapshot() {
        let dir = tempfile::tempdir().unwrap();
        let store = open(dir.path(), ViewConfig::default());
        put(&store, b"k", b"v");
        let slot = store
            .views
            .pin_begin(&store.db, ViewPurpose::Keyspace)
            .unwrap();
        // The begun pin holds back the excise wait.
        assert!(!store
            .views
            .wait_pinned_before(Instant::now(), Duration::from_millis(20), || false));
        assert!(store.views.close(Duration::from_secs(1)));
        assert_eq!(
            store.views.pin_commit(slot, &store.data).unwrap_err(),
            ViewRefused::Disabled
        );
        assert_eq!(store.views.admitted.load(Ordering::Acquire), 0);
        assert_eq!(store.views.stats(Instant::now()).live, [0, 0, 0]);
        assert_eq!(store.db.oldest_snapshot_for_tests(), store.db.visible_seq());
        assert!(store
            .views
            .wait_pinned_before(Instant::now(), Duration::from_millis(20), || false));
    }

    /// The same race driven by threads: whatever the interleaving, no view
    /// is live and unrevoked after close returns.
    #[test]
    fn concurrent_pins_never_outlive_close() {
        for _ in 0..20 {
            let dir = tempfile::tempdir().unwrap();
            let store = open(
                dir.path(),
                ViewConfig {
                    max_live: 64,
                    ..ViewConfig::default()
                },
            );
            let pinners: Vec<_> = (0..4)
                .map(|_| {
                    let store = store.clone();
                    std::thread::spawn(move || {
                        let mut held = Vec::new();
                        for _ in 0..200 {
                            if let Ok(v) = ReadView::pin_unaligned(&store, ViewPurpose::Keyspace) {
                                held.push(v);
                            }
                        }
                        held
                    })
                })
                .collect();
            std::thread::sleep(Duration::from_micros(200));
            store.views.close(Duration::from_secs(1));
            for p in pinners {
                for v in p.join().unwrap() {
                    assert!(v.revoked(), "a view survived close");
                }
            }
            assert_eq!(store.views.stats(Instant::now()).live, [0, 0, 0]);
        }
    }

    #[test]
    fn close_revokes_every_view_and_refuses_new_ones() {
        let dir = tempfile::tempdir().unwrap();
        let store = open(dir.path(), ViewConfig::default());
        put(&store, b"k", b"v");
        let view = ReadView::pin_unaligned(&store, ViewPurpose::Bootstrap).unwrap();
        let started = Instant::now();
        store.close(Duration::from_secs(30)).unwrap();
        assert!(started.elapsed() < Duration::from_secs(5));
        assert!(view.revoked());
        assert!(view.get_raw(b"k").is_err());
        assert_eq!(
            ReadView::pin_unaligned(&store, ViewPurpose::Keyspace).unwrap_err(),
            ViewRefused::Disabled
        );
        // Revocation at close is not a watchdog revocation.
        assert_eq!(
            store
                .views
                .metrics
                .revoked_total
                .with_label_values(&["bootstrap"])
                .get(),
            0
        );
    }
}
