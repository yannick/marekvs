//! Storage layer: ondaDB behind shard threads (design/01 §Storage layer).
//!
//! All ondaDB access happens on one of S shard threads; a key's shard is
//! `pid % S`, so every operation on one key is serialized on one thread —
//! atomic read-modify-write without locks. The tokio side submits closures
//! and awaits a oneshot.

pub mod cf_config;
pub mod compression;
pub mod engine_stats;
pub mod expiry;
pub mod fault;
pub mod format_upgrade;
pub mod layout;
pub mod read_profile;
pub mod read_view;
pub mod reclaim;

use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::Context;
use crossbeam_channel::{Receiver, Sender};
use marekvs_core::envelope::{head, Envelope, RecordType};
use marekvs_core::ikey::{self, Pid, Tag};
use marekvs_core::merge::{merge_values, resolve, MergeOutcome};
use marekvs_core::{Hlc, NodeId};
use ondadb::{ColumnFamily, ColumnFamilyConfig, Compression, Options, SyncMode, DB};

/// Tombstone retention (design/05 `gc_grace`).
/// Tombstone retention (design/05 defaults table). Env-tunable via
/// MAREKVS_GC_GRACE_SECS — required by the gc_grace rejoin chaos scenario,
/// which cannot wait an hour. Must be uniform across the cluster.
pub fn gc_grace() -> Duration {
    static V: std::sync::OnceLock<Duration> = std::sync::OnceLock::new();
    *V.get_or_init(|| {
        Duration::from_secs(
            std::env::var("MAREKVS_GC_GRACE_SECS")
                .ok()
                .and_then(|v| v.parse::<u64>().ok())
                .filter(|&v| v > 0)
                .unwrap_or(3600),
        )
    })
}

/// How long past a TTL deadline the expiry sweep waits before it writes the
/// expiry tombstone (docs/consistency.md "TTL convergence"). Reads treat the
/// key as gone from the deadline itself; only the stored, replicated state
/// waits. Env `MAREKVS_TTL_SKEW_GRACE_MS` (default 5000, `0` = at the
/// deadline). Should be uniform across the cluster and above the clock skew
/// between nodes.
pub fn ttl_skew_grace() -> Duration {
    static V: std::sync::OnceLock<Duration> = std::sync::OnceLock::new();
    *V.get_or_init(|| {
        Duration::from_millis(
            std::env::var("MAREKVS_TTL_SKEW_GRACE_MS")
                .ok()
                .and_then(|v| v.parse::<u64>().ok())
                .unwrap_or(5000),
        )
    })
}

/// `usize` knob from the environment, falling back to ondaDB's default.
fn env_usize(var: &str, default: usize) -> usize {
    std::env::var(var)
        .ok()
        .and_then(|v| v.parse::<usize>().ok())
        .filter(|&v| v > 0)
        .unwrap_or(default)
}

/// Byte-valued knob. Unlike [`env_usize`], `0` is meaningful here — ondaDB
/// reads it as "no bound" for `max_open_reader_bytes`.
fn env_bytes(var: &str, default: usize) -> usize {
    std::env::var(var)
        .ok()
        .and_then(|v| v.parse::<usize>().ok())
        .unwrap_or(default)
}

/// Seconds-valued knob parsed as `u64`. `0` is meaningful — it is how ondaDB
/// spells "disabled" for `periodic_compaction_interval`.
fn env_secs(var: &str, default: u64) -> Duration {
    Duration::from_secs(
        std::env::var(var)
            .ok()
            .and_then(|v| v.parse::<u64>().ok())
            .unwrap_or(default),
    )
}

/// `u64` knob. `0` is meaningful — it is how ondaDB spells "no limit" for the
/// background IO rates.
fn env_u64(var: &str, default: u64) -> u64 {
    std::env::var(var)
        .ok()
        .and_then(|v| v.parse::<u64>().ok())
        .unwrap_or(default)
}

/// Non-negative `f64` knob. Unlike the integer helpers above it refuses to
/// start on a value it cannot use (`abc`, `nan`, `inf`, `-1`) instead of
/// falling back: it is read into a column-family config that is persisted at
/// creation and cannot be changed afterwards, so a silent fallback would be
/// permanent for that data directory.
pub(crate) fn env_f64(var: &str, default: f64) -> anyhow::Result<f64> {
    match std::env::var(var).ok().as_deref().map(str::trim) {
        None | Some("") => Ok(default),
        Some(raw) => match raw.parse::<f64>() {
            Ok(v) if v.is_finite() && v >= 0.0 => Ok(v),
            _ => anyhow::bail!("{var} must be a finite, non-negative number (got {raw:?})"),
        },
    }
}

/// Strict `u64` knob: like [`env_f64`], an unparsable value refuses to start.
fn env_u64_strict(var: &str, default: u64) -> anyhow::Result<u64> {
    match std::env::var(var).ok().as_deref().map(str::trim) {
        None | Some("") => Ok(default),
        Some(raw) => raw
            .parse::<u64>()
            .map_err(|_| anyhow::anyhow!("{var} must be a non-negative integer (got {raw:?})")),
    }
}

/// `MAREKVS_TOMBSTONE_DENSITY_TRIGGER` and `_MIN_ENTRIES`, as
/// `(trigger, min_entries)`. A zero trigger (the default, off) yields
/// `(0.0, 0)` — ondaDB's own defaults — so a family created with the trigger
/// off persists no density fields at all. The minimum is only read when the
/// trigger is on.
pub(crate) fn tombstone_density_from_env() -> anyhow::Result<(f64, u64)> {
    let trigger = env_f64("MAREKVS_TOMBSTONE_DENSITY_TRIGGER", 0.0)?;
    if trigger == 0.0 {
        return Ok((0.0, 0));
    }
    let min_entries = env_u64_strict("MAREKVS_TOMBSTONE_DENSITY_MIN_ENTRIES", 4096)?;
    Ok((trigger, min_entries))
}

/// Boolean knob. Accepts the usual spellings; anything else keeps `default`
/// rather than silently reading as false — a typo in a durability-adjacent
/// setting must not quietly pick the other behaviour.
fn env_bool(var: &str, default: bool) -> bool {
    match std::env::var(var).ok().as_deref().map(str::trim) {
        Some("1") | Some("true") | Some("TRUE") | Some("yes") | Some("on") => true,
        Some("0") | Some("false") | Some("FALSE") | Some("no") | Some("off") => false,
        _ => default,
    }
}

/// Disk write-stop thresholds: (high, low) used-percent, with hysteresis so
/// the guard cannot flap at the boundary. `low` is clamped below `high`.
/// Read by the replication stats task (the write stop) and by backups (which
/// refuse to start above `low` and give way before `high`).
pub fn disk_water_marks() -> (u8, u8) {
    static V: std::sync::OnceLock<(u8, u8)> = std::sync::OnceLock::new();
    *V.get_or_init(|| {
        let pct = |name: &str, default: u8| {
            std::env::var(name)
                .ok()
                .and_then(|v| v.parse::<u8>().ok())
                .filter(|&v| v > 0 && v <= 100)
                .unwrap_or(default)
        };
        let high = pct("MAREKVS_DISK_HIGH_WATER_PCT", 90);
        let low = pct("MAREKVS_DISK_LOW_WATER_PCT", 85).min(high.saturating_sub(1));
        (high, low)
    })
}

/// Absolute-headroom gate for the write stop: percent alone misfires on a
/// SHARED filesystem (a dev Docker VM disk routinely runs >90% used while
/// tens of GB remain). ENOSPC is about absolute bytes, so the stop engages
/// only when the percent threshold is crossed AND available space is below
/// this floor. Dedicated volumes (k8s PVCs, the chaos tmpfs) are small
/// enough that the floor is naturally breached at high-water.
pub fn disk_min_avail_bytes() -> u64 {
    static V: std::sync::OnceLock<u64> = std::sync::OnceLock::new();
    *V.get_or_init(|| {
        std::env::var("MAREKVS_DISK_MIN_AVAIL_MB")
            .ok()
            .and_then(|v| v.parse::<u64>().ok())
            .unwrap_or(1024)
            * 1024
            * 1024
    })
}

pub fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64
}

pub struct StoreConfig {
    pub data_dir: String,
    pub node_id: NodeId,
    pub shard_threads: usize,
    pub sync_mode: SyncMode,
}

impl Default for StoreConfig {
    fn default() -> Self {
        Self {
            data_dir: ".data".into(),
            node_id: 0,
            shard_threads: std::thread::available_parallelism()
                .map(|n| n.get().saturating_sub(2).max(2))
                .unwrap_or(2),
            sync_mode: SyncMode::Interval,
        }
    }
}

type Job = Box<dyn FnOnce(&ShardCtx) + Send>;

/// Everything a storage job can touch. One per shard thread.
pub struct ShardCtx {
    /// Raw access for reads/maintenance. Every data mutation must execute
    /// through run/run_key on its owning shard, including direct transactions.
    /// Off-shard raw data writers violate expiry and cold-purge serialization.
    pub db: DB,
    pub data: Arc<ColumnFamily>,
    pub meta: Arc<ColumnFamily>,
    pub hlc: Arc<Hlc>,
    pub node_id: NodeId,
    /// Store epoch (design/13): minted once per empty data directory. Budget
    /// slot keys and token ids embed it so a NodeId reused with a fresh PVC
    /// can never collide with the dead incarnation's escrow records.
    pub epoch: u64,
    pub shard: usize,
    pub shard_count: usize,
    pub maintenance: Arc<expiry::MaintenanceState>,
    /// Pop-front cursors: collection scan prefix → internal key of the last
    /// popped element. Pops (SPOP/ZPOPMIN) leave element tombstones at the
    /// scan front, so pop #k would otherwise skip k dead records — the LSM
    /// queue anti-pattern. The hint lets the next pop seek past the dead
    /// prefix. Purely an optimization: a stale/wrong hint at worst causes a
    /// wraparound rescan from the prefix start. Single-threaded per shard,
    /// hence RefCell.
    pub pop_hints: std::cell::RefCell<std::collections::HashMap<Vec<u8>, Vec<u8>>>,
    /// Reusable buffer for point reads ([`with_raw`]). Empty between reads;
    /// capacity above [`SCRATCH_RETAIN_BYTES`] is released after each read.
    pub scratch: std::cell::RefCell<Vec<u8>>,
    /// Registry of bounded read snapshots ([`read_view`]), shared by all
    /// shards and the [`Store`].
    pub views: Arc<read_view::ViewRegistry>,
    /// Read-fault injection for tests ([`fault::Injector`]), shared by all
    /// shards and the [`Store`].
    pub faults: Arc<fault::Injector>,
}

/// Pop-front cursor state for one collection prefix.
pub enum PopHint {
    /// Resume scanning at this internal key.
    At(Vec<u8>),
    /// A full rescan found nothing: the collection is known-drained; pops
    /// return empty without scanning until an element write clears this.
    /// (Stored as the empty vec — no valid internal key is empty.)
    Empty,
}

pub fn get_pop_hint(ctx: &ShardCtx, prefix: &[u8]) -> Option<PopHint> {
    ctx.pop_hints.borrow().get(prefix).map(|v| {
        if v.is_empty() {
            PopHint::Empty
        } else {
            PopHint::At(v.clone())
        }
    })
}

pub fn set_pop_hint(ctx: &ShardCtx, prefix: &[u8], last_key: &[u8]) {
    // A cursor derived from a read that failed is not knowledge: drop the
    // hint instead, so the next pop rescans ([`fault`]).
    if fault::job_failed() {
        clear_pop_hint(ctx, prefix);
        return;
    }
    ctx.pop_hints
        .borrow_mut()
        .insert(prefix.to_vec(), last_key.to_vec());
}

pub fn set_pop_hint_empty(ctx: &ShardCtx, prefix: &[u8]) {
    // Above all, a failed scan must not mark the collection drained.
    if fault::job_failed() {
        clear_pop_hint(ctx, prefix);
        return;
    }
    ctx.pop_hints
        .borrow_mut()
        .insert(prefix.to_vec(), Vec::new());
}

pub fn clear_pop_hint(ctx: &ShardCtx, prefix: &[u8]) {
    ctx.pop_hints.borrow_mut().remove(prefix);
}

/// Element-write notification: rewind the pop cursor when a new element
/// sorts below it (ordered pops must see it) and clear a known-drained
/// marker. Cheap: one map lookup per element write, only on collections
/// that have been popped from.
pub fn pop_hint_on_insert(ctx: &ShardCtx, prefix: &[u8], element_key: &[u8]) {
    let mut hints = ctx.pop_hints.borrow_mut();
    if let Some(hint) = hints.get_mut(prefix) {
        if hint.is_empty() || element_key < hint.as_slice() {
            *hint = element_key.to_vec();
        }
    }
}

/// A scan that did not observe the whole range it was asked for.
///
/// ondaDB ≥0.7 bounds the number (and bytes) of open SSTable readers, so a
/// reader is re-opened on the read path and can fail there. `new_iterator`
/// cannot return a `Result`, so such a failure yields an iterator that is
/// simply *invalid* and records the error on `err()` — a bare
/// `while it.valid()` loop therefore reads a **failed scan as an empty one**.
///
/// Every scan primitive here reports completion instead, and no caller may
/// treat an incomplete scan as data: an empty-looking anti-entropy digest or
/// an empty-looking `KEYS` reply is a wrong answer that looks authoritative.
#[derive(Debug, Clone)]
pub struct ScanIncomplete(pub String);

impl std::fmt::Display for ScanIncomplete {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "storage scan incomplete: {}", self.0)
    }
}

impl std::error::Error for ScanIncomplete {}

/// Process-wide count of scans that ended incomplete. Polled into
/// `marekvs_scan_errors_total` by the replication stats task; a non-zero rate
/// means reads are silently short somewhere and must be alerted on.
static SCAN_ERRORS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

pub fn scan_errors_total() -> u64 {
    SCAN_ERRORS.load(std::sync::atomic::Ordering::Relaxed)
}

/// Translate a finished iterator into a completion verdict.
fn scan_outcome(it: &ondadb::Iterator) -> Result<(), ScanIncomplete> {
    match it.err() {
        Some(e) => {
            SCAN_ERRORS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            Err(ScanIncomplete(format!("{e:?}")))
        }
        None => Ok(()),
    }
}

/// [`scan_prefix`] for command handlers.
///
/// Redis command helpers return plain values (`Vec<..>`, `Option<..>`, counts)
/// through many layers, so threading a `Result` from every collection scan up
/// to the reply would touch most of the command surface. Instead an incomplete
/// scan is recorded process-wide by [`scan_outcome`] and converted into a
/// client error centrally by the dispatch fence in `cmd::dispatch`, which
/// covers these call sites — and any added later — uniformly.
///
/// Use [`scan_prefix`] directly anywhere that is **not** behind that fence:
/// anti-entropy, replication, bootstrap and startup all must handle the error
/// themselves.
pub fn scan_prefix_cmd(ctx: &ShardCtx, prefix: &[u8], f: impl FnMut(&[u8], &[u8]) -> bool) {
    if let Err(e) = scan_prefix(ctx, prefix, f) {
        // Also fence the command's writes: a read-modify-write over a short
        // collection must not write back what it computed from it.
        fault::record("scan", &e);
    }
}

/// [`scan_from`] for command handlers — see [`scan_prefix_cmd`].
pub fn scan_from_cmd(
    ctx: &ShardCtx,
    start: &[u8],
    prefix: &[u8],
    f: impl FnMut(&[u8], &[u8]) -> bool,
) {
    if let Err(e) = scan_from(ctx, start, prefix, f) {
        fault::record("scan", &e);
    }
}

/// Exclusive upper bound for a prefix scan: the first key sorting after every
/// key that starts with `prefix`. `None` when no such key exists (an empty
/// prefix, or one that is all `0xFF`) — the scan is then unbounded above.
fn prefix_upper_bound(prefix: &[u8]) -> Option<Vec<u8>> {
    let mut end = prefix.to_vec();
    while let Some(last) = end.last_mut() {
        if *last == u8::MAX {
            end.pop();
        } else {
            *last += 1;
            return Some(end);
        }
    }
    None
}

/// Iterator over `[lower, prefix-successor)`, so ondaDB can skip SSTables that
/// provably hold no matching key instead of opening and seeking every table in
/// every level (closes design/02 §"ondaDB has no range-bounded iterator").
fn bounded_iter(
    txn: &ondadb::Txn,
    ctx: &ShardCtx,
    lower: &[u8],
    upper: Option<&[u8]>,
) -> ondadb::Iterator {
    txn.new_iterator_bounded(
        &ctx.data,
        std::ops::Bound::Included(lower),
        match upper {
            Some(u) => std::ops::Bound::Excluded(u),
            None => std::ops::Bound::Unbounded,
        },
    )
}

/// Scan forward from `start` while keys still match `prefix` (`start` itself
/// is visited when present — callers filter dead records anyway).
///
/// Returns `Err` if the scan ended early because storage failed; the callback
/// may then have seen only part of the range.
pub fn scan_from(
    ctx: &ShardCtx,
    start: &[u8],
    prefix: &[u8],
    mut f: impl FnMut(&[u8], &[u8]) -> bool,
) -> Result<(), ScanIncomplete> {
    let upper = prefix_upper_bound(prefix);
    let txn = ctx.db.begin();
    let mut it = bounded_iter(&txn, ctx, start, upper.as_deref());
    it.seek(start);
    while it.valid() {
        // Bounds already stop the walk; the prefix re-check keeps the contract
        // independent of the bound computation.
        if !it.key().starts_with(prefix) {
            break;
        }
        if !f(it.key(), it.value()) {
            break;
        }
        it.next();
    }
    scan_outcome(&it)
}

/// Scan backward from `end` (visited when present; `None` = the last key) while
/// keys still match `prefix`, for command handlers (see [`scan_prefix_cmd`]).
pub fn scan_back_cmd(
    ctx: &ShardCtx,
    end: Option<&[u8]>,
    prefix: &[u8],
    mut f: impl FnMut(&[u8], &[u8]) -> bool,
) {
    let upper = prefix_upper_bound(prefix);
    let txn = ctx.db.begin();
    let mut it = bounded_iter(&txn, ctx, prefix, upper.as_deref());
    match end {
        Some(end) => it.seek_for_prev(end),
        None => it.seek_to_last(),
    }
    while it.valid() && it.key().starts_with(prefix) {
        if !f(it.key(), it.value()) {
            break;
        }
        it.prev();
    }
    if let Err(e) = scan_outcome(&it) {
        fault::record("scan", &e);
    }
}

pub struct Store {
    /// Raw access for reads/maintenance. Every data mutation must execute
    /// through run/run_key on its owning shard, including direct transactions.
    /// Off-shard raw data writers violate expiry and cold-purge serialization.
    pub db: DB,
    pub data: Arc<ColumnFamily>,
    pub meta: Arc<ColumnFamily>,
    pub hlc: Arc<Hlc>,
    pub node_id: NodeId,
    /// Store epoch (see [`ShardCtx::epoch`]).
    pub epoch: u64,
    /// True when this boot minted the epoch on an EMPTY data directory —
    /// i.e. any earlier incarnation's budget records exist only on replicas.
    /// The budget boot grant-fence keys off this (design/13).
    pub epoch_fresh: bool,
    /// Data directory, kept for filesystem usage stats (disk-full guard).
    pub data_dir: std::path::PathBuf,
    /// Set when this data directory was restored from a backup and the
    /// node has not finished joining since (`<data_dir>/restore.pending`).
    /// The replication layer applies the rollback repairs at start and clears
    /// the marker once the node is Active; the budget grant-fence treats a
    /// restored store like a fresh one for the whole boot.
    pub restored: Option<crate::backup::restore::RestoreMarker>,
    pub maintenance: Arc<expiry::MaintenanceState>,
    /// Column-family fields marekvs sets, requested versus in force after the
    /// open's reconcile, for both families (see [`cf_config`]). Fixed for the
    /// life of the open.
    pub cf_config: Vec<cf_config::FieldReport>,
    /// Create-only settings marekvs does not set whose persisted value
    /// differs from this build's ondaDB default (informational; see
    /// [`cf_config::CreateOnlyDrift`]).
    pub cf_create_only_drift: Vec<cf_config::CreateOnlyDrift>,
    /// The one thread that runs manual flush, excise and `compact_range`
    /// calls after a purge, on disk pressure, or for `DEBUG RECLAIM`
    /// (see [`reclaim`]). Stopped by [`Store::close`] before `db.close()`.
    pub reclaim: reclaim::Reclaimer,
    /// Bounded read snapshots ([`read_view`]). Revoked by [`Store::close`]
    /// before the database closes.
    pub views: Arc<read_view::ViewRegistry>,
    /// Block cache capacity the database was opened with
    /// (`MAREKVS_BLOCK_CACHE_BYTES`), exported next to the bytes it bounds.
    pub block_cache_capacity: u64,
    /// The 0.9 → epoch-1 conversion this data directory went through, if any,
    /// as persisted by the open that did it ([`format_upgrade`]).
    pub format_upgrade: Option<format_upgrade::FormatUpgradeInfo>,
    /// Read-profiling switch and Prometheus mirror state ([`read_profile`]).
    pub read_profile: read_profile::ReadProfile,
    /// Read-fault injection for tests ([`fault::Injector`]).
    pub faults: Arc<fault::Injector>,
    replication_observer: Arc<parking_lot::RwLock<Option<ondadb::CommitHookFn>>>,
    shards: Vec<Sender<Job>>,
    shard_handles: Vec<std::thread::JoinHandle<()>>,
}

/// (total_bytes, available_bytes) of the filesystem holding `path`, via
/// statvfs. `None` on failure or non-unix. Available = f_bavail (space left
/// for unprivileged writers — the number that matters before ENOSPC).
#[cfg(unix)]
pub fn fs_usage(path: &std::path::Path) -> Option<(u64, u64)> {
    use std::os::unix::ffi::OsStrExt;
    let c = std::ffi::CString::new(path.as_os_str().as_bytes()).ok()?;
    let mut st: libc::statvfs = unsafe { std::mem::zeroed() };
    if unsafe { libc::statvfs(c.as_ptr(), &mut st) } != 0 {
        return None;
    }
    let frsize = if st.f_frsize > 0 {
        st.f_frsize as u64
    } else {
        st.f_bsize as u64
    };
    Some((st.f_blocks as u64 * frsize, st.f_bavail as u64 * frsize))
}

#[cfg(not(unix))]
pub fn fs_usage(_path: &std::path::Path) -> Option<(u64, u64)> {
    None
}

impl Drop for Store {
    /// Release the shard threads and the ondadb directory lock — ondadb
    /// holds an advisory lock on <dir>/LOCK for the life of the open, so a
    /// process (or test) reopening the same directory needs the previous
    /// instance to close, not merely drop.
    fn drop(&mut self) {
        self.shards.clear(); // closing the channels ends the shard loops
        for h in self.shard_handles.drain(..) {
            let _ = h.join(); // no in-flight job may race db.close()
        }
        // Nor may a reclaim call: ondaDB's close does not wait for a
        // caller-thread compact_range. Short: the explicit close paths
        // (SIGTERM, SHUTDOWN) have already waited within their budget, and a
        // drop must not stall a process for minutes. On timeout the database
        // is left open rather than closed under a running compaction.
        let _ = self.close(DROP_RECLAIM_WAIT);
    }
}

/// How long [`Store::close`] waits for read-view scans to notice revocation.
const VIEW_CLOSE_WAIT: Duration = Duration::from_secs(2);

/// How long `Store::drop` waits for an in-flight reclaim call.
const DROP_RECLAIM_WAIT: Duration = Duration::from_secs(5);

/// `MAREKVS_CLOSE_TIMEOUT_SECS`: the shutdown budget for [`Store::close`]
/// (waiting for an in-flight reclaim call, then `db.close()`).
pub fn close_timeout() -> Duration {
    env_secs("MAREKVS_CLOSE_TIMEOUT_SECS", 30)
}

/// [`Store::close`] could not close safely.
#[derive(Debug)]
pub enum CloseError {
    /// A reclaim call (`compact_range` most likely) was still running when
    /// the budget ran out. The database was NOT closed: closing would release
    /// resources the call is using. Exiting without a close is safe; the WAL
    /// replays and ondaDB removes uninstalled compaction outputs at open.
    ReclaimBusy(Duration),
    Db(ondadb::OndaError),
}

impl std::fmt::Display for CloseError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            CloseError::ReclaimBusy(t) => write!(
                f,
                "a reclaim call was still in flight after {t:?}; database left open"
            ),
            CloseError::Db(e) => write!(f, "database close failed: {e:?}"),
        }
    }
}

impl std::error::Error for CloseError {}

impl Store {
    pub fn open(cfg: &StoreConfig) -> anyhow::Result<Arc<Store>> {
        // List positions carry the node id in their low bits so concurrent
        // cross-node pushes cannot collide (ikey::LIST_POS_STRIDE). Refuse to
        // start rather than silently alias two nodes onto one salt, which
        // would reintroduce exactly the lost-push bug the salt prevents.
        anyhow::ensure!(
            cfg.node_id <= ikey::LIST_NODE_ID_MAX,
            "MAREKVS_NODE_ID must be <= {} (got {}): list positions encode the \
             node id in {} bits to keep concurrent cross-node pushes from \
             colliding",
            ikey::LIST_NODE_ID_MAX,
            cfg.node_id,
            ikey::LIST_POS_STRIDE.trailing_zeros(),
        );
        // The database lives one level below the data directory (a volume
        // mount root in every deployment) so ondaDB can swap it by rename; a
        // ≤ 0.3.4 flat layout is moved there first. See `layout`.
        let db_dir = layout::prepare(std::path::Path::new(&cfg.data_dir))
            .with_context(|| format!("preparing data directory {}", cfg.data_dir))?;
        // A restore marker without a database means a restore was interrupted
        // and has not been retried: opening would create an empty database
        // over the partial download.
        let data_path = std::path::Path::new(&cfg.data_dir);
        let restored = crate::backup::restore::settle_marker(data_path)?;
        // Seed mode (plan 02): the database is somebody's checkpoint, a warm
        // cache to be verified. Its `meta` family is scrubbed below, before
        // anything reads it.
        let mut seed_trigger: Option<crate::seed::SeedTrigger> = None;
        let restored = match restored {
            Some(m) if m.mode == crate::backup::restore::RestoreMode::Seed => {
                if db_dir.join("MANIFEST").exists() && m.completed_unix_ms.is_some() {
                    seed_trigger = Some(crate::seed::SeedTrigger::Restore {
                        source_node: m.source_node,
                        cut_unix_ms: m.source_cut_unix_ms,
                        restored_bytes: m.restored_bytes,
                    });
                } else {
                    // A seed is only a cache: an interrupted download is
                    // dropped and the node starts empty rather than refusing
                    // to start.
                    tracing::warn!(
                        generation = m.generation,
                        "discarding an interrupted seed download: starting empty"
                    );
                    if db_dir.exists() {
                        std::fs::remove_dir_all(&db_dir)?;
                    }
                    crate::backup::restore::remove_marker(data_path)?;
                }
                None
            }
            other => other,
        };
        if let Some(adopt) = crate::seed::read_adopt(data_path)? {
            anyhow::ensure!(
                restored.is_none() && seed_trigger.is_none(),
                "{}: {} next to a restore marker; remove one of them",
                cfg.data_dir,
                crate::seed::ADOPT_FILE
            );
            anyhow::ensure!(
                db_dir.join("MANIFEST").exists(),
                "{}: {} is present but {}/ holds no database (no MANIFEST); place the \
                 copied database there first, or remove {}",
                cfg.data_dir,
                crate::seed::ADOPT_FILE,
                layout::DB_SUBDIR,
                crate::seed::ADOPT_FILE
            );
            seed_trigger = Some(adopt);
        }
        if let Some(m) = &restored {
            anyhow::ensure!(
                db_dir.join("MANIFEST").exists() && m.completed_unix_ms.is_some(),
                "{}: a restore of {} was interrupted (restore.pending, no complete database); \
                 start with MAREKVS_RESTORE_FROM set to retry it, or delete restore.pending \
                 and db/ to start empty",
                cfg.data_dir,
                m.generation
            );
            tracing::warn!(
                generation = m.generation,
                mode = m.mode.as_str(),
                "opening a data directory restored from backup"
            );
        }
        let db_dir = db_dir
            .to_str()
            .ok_or_else(|| anyhow::anyhow!("data directory {} is not UTF-8", cfg.data_dir))?;
        // Parsed before the database opens so a bad knob refuses to start
        // without touching the data directory.
        let reclaim_cfg = reclaim::ReclaimConfig::from_env()?;
        let reconcile_mode = cf_config::ReconcileMode::from_env()?;
        let mut opts = Options::new(db_dir);
        // Pinned, not inherited. These bound resident memory and background IO,
        // and their ondaDB defaults have moved between releases (0.7.0 added a
        // reader count bound, 0.7.5 a 1 GiB byte bound, and num_flush_threads
        // went 2 → 4). marekvs is disk-native — the memtable, this block cache
        // and the OS page cache are its only memory tiers — so an operator
        // needs these where they can see and tune them.
        opts.block_cache_size = env_bytes("MAREKVS_BLOCK_CACHE_BYTES", opts.block_cache_size);
        opts.max_open_readers = env_usize("MAREKVS_MAX_OPEN_READERS", opts.max_open_readers);
        opts.max_open_reader_bytes =
            env_bytes("MAREKVS_MAX_OPEN_READER_BYTES", opts.max_open_reader_bytes);
        opts.num_flush_threads = env_usize("MAREKVS_FLUSH_THREADS", opts.num_flush_threads);
        // ondaDB 0.8.0 made compaction jobs *bounded* (one source file plus the
        // target files it overlaps) and replaced the CF-wide `compact_mu` with
        // range locks, so jobs on disjoint key ranges now genuinely run at once.
        // Before that, raising this bought little; the default of 2 predates the
        // change and is low for a node whose shard threads are all writing.
        opts.num_compaction_threads =
            env_usize("MAREKVS_COMPACTION_THREADS", opts.num_compaction_threads);
        // Whether `db.close()` (from `Store::drop`) drains the compaction
        // backlog before returning. ondaDB declared this before 0.8.0 but read
        // it nowhere: close always drained, which on a large data directory cost
        // seconds to tens of seconds — against `terminationGracePeriodSeconds:
        // 60` (k8s/statefulset.yaml) that risked a SIGKILL *during* close.
        //
        // Default `false` (ondaDB's): leftover debt is legal LSM state the next
        // open resumes from. The cost lands on the restarted pod, which serves
        // reads over a deeper L0 until compaction catches up — and L0 files
        // overlap, so a point read probes every one of them. Set this true where
        // a fast, fully-merged restart matters more than a fast shutdown.
        // Background IO classes and rate limiter (ondaDB 0.9.0 feature 0.6).
        // Bounds background bandwidth so flush and compaction cannot monopolise
        // the device — the shape of problem a shared k8s PVC has. All default
        // to 0 = off, matching ondaDB, whose own acceptance benchmark for this
        // feature was not validated; turn them on against a measurement, not on
        // principle.
        opts.background_io_bytes_per_second = env_u64(
            "MAREKVS_BACKGROUND_IO_BPS",
            opts.background_io_bytes_per_second,
        );
        opts.background_io_burst_bytes = env_u64(
            "MAREKVS_BACKGROUND_IO_BURST_BYTES",
            opts.background_io_burst_bytes,
        );
        opts.obsolete_delete_bytes_per_second = env_u64(
            "MAREKVS_OBSOLETE_DELETE_BPS",
            opts.obsolete_delete_bytes_per_second,
        );
        opts.finish_compactions_on_close = env_bool(
            "MAREKVS_FINISH_COMPACTIONS_ON_CLOSE",
            opts.finish_compactions_on_close,
        );
        // ondaDB 0.10 moved to format epoch 1, which a 0.9 binary cannot read.
        // A 0.9 database (marekvs <= 0.3.6) is rebuilt next to itself on its
        // first open, verified, swapped in by rename, and the old directory is
        // kept as `<data_dir>/.db.pre-yolo-<nonce>` — the only way back. The
        // rebuild needs the database's size again in free space and the kept
        // backup holds it until an operator deletes it, so all three choices
        // are the operator's: `forbid` refuses to start instead of converting,
        // `counts` skips the entry-by-entry compare, and keep-backup `0`
        // deletes the old directory once the new one has opened.
        opts.format_upgrade = match std::env::var("MAREKVS_FORMAT_UPGRADE")
            .ok()
            .as_deref()
            .map(str::trim)
        {
            None | Some("") | Some("auto") => ondadb::FormatUpgrade::Auto,
            Some("forbid") => ondadb::FormatUpgrade::Forbid,
            Some(other) => {
                anyhow::bail!("MAREKVS_FORMAT_UPGRADE must be `auto` or `forbid` (got {other:?})")
            }
        };
        opts.format_upgrade_verify = match std::env::var("MAREKVS_FORMAT_UPGRADE_VERIFY")
            .ok()
            .as_deref()
            .map(str::trim)
        {
            None | Some("") | Some("scan") => ondadb::FormatUpgradeVerify::Scan,
            Some("counts") => ondadb::FormatUpgradeVerify::Counts,
            Some(other) => anyhow::bail!(
                "MAREKVS_FORMAT_UPGRADE_VERIFY must be `scan` or `counts` (got {other:?})"
            ),
        };
        opts.format_upgrade_keep_backup = env_bool(
            "MAREKVS_FORMAT_UPGRADE_KEEP_BACKUP",
            opts.format_upgrade_keep_backup,
        );
        tracing::info!(
            block_cache_bytes = opts.block_cache_size,
            max_open_readers = opts.max_open_readers,
            max_open_reader_bytes = opts.max_open_reader_bytes,
            flush_threads = opts.num_flush_threads,
            compaction_threads = opts.num_compaction_threads,
            finish_compactions_on_close = opts.finish_compactions_on_close,
            background_io_bps = opts.background_io_bytes_per_second,
            obsolete_delete_bps = opts.obsolete_delete_bytes_per_second,
            "ondaDB options"
        );
        let block_cache_capacity = opts.block_cache_size as u64;
        let db = DB::open(opts)?;
        // Database-wide read profiling (ondaDB 0.10+, see [`read_profile`]).
        // Off by default: while on, every read pays a perf scope and shared
        // atomic adds. `CONFIG SET read-profiling` changes it until restart.
        if env_bool("MAREKVS_READ_PROFILING", false) {
            db.enable_read_profiling(true);
            tracing::info!("read profiling enabled at boot (MAREKVS_READ_PROFILING)");
        }
        let converted = db.last_format_upgrade();
        if let Some(report) = &converted {
            tracing::warn!(
                report = ?report,
                "ondaDB database upgraded from the 0.9 format to epoch 1; \
                 marekvs <= 0.3.6 can no longer open it"
            );
        }
        // Range deletes (ondaDB 0.9.0 feature 1.2) back the cold-partition
        // purge: a rebalance drops this node's copy of an un-owned partition
        // with one record over `[pid, pid+1)` instead of a scan plus a
        // tombstone per key.
        //
        // The bit is ONE-WAY and changes stored bytes, so a database that has
        // taken it can no longer be opened by ondaDB < 0.9.0. That is the
        // rollback boundary for this feature, which is why it is enabled here
        // explicitly rather than inferred from some config field.
        //
        // `CAP_PERIODIC_AGE` rides along for the same reason: periodic
        // compaction needs a durable `SstMeta::last_compaction_time` to measure
        // a table's age against, so the interval below is a setting with
        // nothing behind it until the bit is taken.
        let mut caps = ondadb::format::CAP_RANGE_DELETES | ondadb::format::CAP_PERIODIC_AGE;
        if env_bool("MAREKVS_PREFIX_DELTA_KEYS", false) {
            caps |= ondadb::format::CAP_PREFIX_DELTA;
        }
        db.enable_format_capabilities(caps)?;
        // Idle families never reclaim on a size trigger, and marekvs has two
        // sources of dead-but-resident data that only compaction removes:
        // gc_grace tombstones, and collection elements shadowed by a head
        // tombstone's del_hlc (design/02) — deleting a collection is O(1)
        // writes precisely because its elements are left in place and masked.
        // On a family that has stopped being written, nothing ever revisits
        // them. A 24 h age trigger bounds how long they stay resident.
        // `0` disables (ondaDB's own default).
        let periodic = env_secs("MAREKVS_PERIODIC_COMPACTION_SECS", 86_400);
        // Prefix-delta data blocks (ondaDB 2.1): store each data-block user key
        // as the bytes it does not share with its predecessor. marekvs keys are
        // unusually redundant for this — every element record of one collection
        // repeats `[pid][tag][varint klen][userkey]` and differs only in the
        // suffix, so a 1000-field hash writes that prefix 1000 times.
        //
        // Off by default: it is a space-for-CPU trade, and CAP_PREFIX_DELTA is
        // ONE-WAY. Taking the bit on every database just in case would strand
        // anyone who wanted to roll back, so it is claimed only when the knob
        // is actually switched on.
        let prefix_delta = env_bool("MAREKVS_PREFIX_DELTA_KEYS", false);
        // vlog value cache (ondaDB 0.9.0 feature 0.5). klog_value_threshold is
        // 512 B, so every larger Redis string lives in the vlog and is re-read
        // per access; this caches the decoded value. Default 0 = off, as
        // ondaDB ships it — its acceptance arm was S3-gated and never run.
        //
        // The correctness fix that shipped alongside it (block-cache keys now
        // name a BlockDomain, so a klog block and a vlog frame at the same
        // offset can no longer alias) is unconditional and arrived with the
        // 0.9.0 upgrade itself, not with this knob.
        let vlog_cache = env_bytes("MAREKVS_VLOG_VALUE_CACHE_BYTES", 0);
        // Tombstone-density compaction (ondaDB 0.10+), `data` only. ondaDB
        // counts only engine point deletes, and marekvs writes DEL, expiry and
        // CRDT tombstones as puts with an engine TTL, so in practice only the
        // sorted-set score index (`cmd/zset.rs`) feeds it. Default off; see
        // design/09-performance.md and the benchmark in docs/investigations/.
        let (density_trigger, density_min_entries) = tombstone_density_from_env()?;
        // Codec layout of `data` (`MAREKVS_COMPRESSION`, see [`compression`]).
        // Parsed before anything is created so a bad value fails the open.
        let data_compression = compression::CompressionLayout::from_env()?;
        let base_config = ColumnFamilyConfig {
            sync_mode: cfg.sync_mode,
            compression: Compression::Lz4,
            // ondaDB 0.10 defaults new families to graduated codecs (L0 raw,
            // L1 LZ4, L2+ Zstd), and a non-empty per-level list overrides
            // `compression`. Empty keeps LZ4 at every level, which is what
            // every existing family already persists.
            compression_per_level: Vec::new(),
            periodic_compaction_interval: periodic,
            enable_prefix_delta_keys: prefix_delta,
            max_cached_vlog_value_bytes: vlog_cache,
            ..ColumnFamilyConfig::default()
        };
        // `meta` holds a few bookkeeping deletes and is too small for the
        // density trigger to matter; it stays at ondaDB's default. It also
        // stays uniform LZ4 whatever `MAREKVS_COMPRESSION` says: it is small
        // and hot, and nothing is gained by recompressing it.
        let mut data_config = ColumnFamilyConfig {
            tombstone_density_trigger: density_trigger,
            tombstone_density_min_entries: density_min_entries,
            ..base_config.clone()
        };
        data_compression.apply(&mut data_config);
        let meta_config = base_config;
        // Both configs are applied in full when the family is created; ondaDB
        // persists them and restores the persisted copy on every later open.
        // `cf_config::reconcile` then alters the fields ondaDB can change on
        // a live family (ondaDB 0.23.1) to what the environment asks for, and
        // warns per create-only field that differs.
        let data = match db.get_column_family("data") {
            Some(cf) => cf,
            None => db.create_column_family("data", data_config.clone())?,
        };
        let meta = match db.get_column_family("meta") {
            Some(cf) => cf,
            None => db.create_column_family("meta", meta_config.clone())?,
        };
        let data_rec = cf_config::reconcile(&db, &data, "data", &data_config, reconcile_mode)?;
        let meta_rec = cf_config::reconcile(&db, &meta, "meta", &meta_config, reconcile_mode)?;
        let cf_report: Vec<_> = data_rec.report.into_iter().chain(meta_rec.report).collect();
        let cf_create_only_drift: Vec<_> = data_rec
            .create_only_drift
            .into_iter()
            .chain(meta_rec.create_only_drift)
            .collect();
        let hlc = Arc::new(Hlc::new());

        // Seed scrub: every `meta` key describes the node that wrote it (the
        // store epoch included), so all of it goes, in one transaction that
        // also writes `seed:state` — before the epoch is read below, which
        // then mints a fresh one. A crash before the trigger is removed
        // repeats this with the same result.
        if let Some(trigger) = &seed_trigger {
            let state = trigger.initial_state(
                now_ms(),
                crate::seed::dir_bytes(std::path::Path::new(db_dir)),
            );
            let scrubbed = crate::seed::scrub_meta(&db, &meta, &state)?;
            tracing::warn!(
                trigger = trigger.as_str(),
                source_node = ?state.source_node,
                cut_unix_ms = state.cut_unix_ms,
                bytes = state.restored_bytes,
                scrubbed_meta_keys = scrubbed,
                "opening a seed: node state scrubbed; every partition is verified against a \
                 live co-owner before this node serves"
            );
        }

        // Store epoch: minted only when absent; persisted in the meta CF so
        // it is stable across restarts of the same data directory.
        const EPOCH_KEY: &[u8] = b"store:epoch";
        let (epoch, epoch_fresh) = match db.get(&meta, EPOCH_KEY) {
            Ok(v) if v.len() >= 8 => (u64::from_be_bytes(v[..8].try_into().unwrap()), false),
            _ => {
                // Fresh only if the data CF is empty too — a pre-epoch data
                // dir upgrading in place keeps everything it ever granted.
                //
                // A failed probe must NOT read as "empty": ondaDB yields an
                // invalid iterator carrying the error on `err()`, and minting a
                // fresh epoch over an existing data directory is unrecoverable.
                // Refuse to open instead.
                let empty = {
                    let txn = db.begin();
                    let mut it = txn.new_iterator(&data);
                    it.seek_to_first();
                    let empty = !it.valid();
                    if let Some(e) = it.err() {
                        anyhow::bail!(
                            "cannot determine whether the data directory is empty \
                             (storage scan failed: {e:?}); refusing to mint a store \
                             epoch, which would be unrecoverable over existing data"
                        );
                    }
                    empty
                };
                let epoch = now_ms();
                db.put(&meta, EPOCH_KEY, &epoch.to_be_bytes(), Duration::ZERO)?;
                (epoch, empty)
            }
        };
        // A seed always gets a new epoch (its meta was scrubbed) and the boot
        // grant-fence: budget records of the source — this node's earlier
        // incarnation included — exist only as replicated state on peers.
        let epoch_fresh = epoch_fresh || seed_trigger.is_some();
        if let Some(trigger) = &seed_trigger {
            db.sync_wal()?;
            match trigger {
                crate::seed::SeedTrigger::Restore { .. } => {
                    crate::backup::restore::remove_marker(data_path)?
                }
                crate::seed::SeedTrigger::Adopt { .. } => crate::seed::remove_adopt(data_path)?,
            }
            // Backup state describes a database this one replaced.
            crate::backup::catalog::remove_state(data_path)?;
        }
        // After the seed scrub, which would otherwise delete the report of a
        // conversion this open just did to the seeded database.
        let format_upgrade =
            format_upgrade::record_and_load(&db, &meta, converted.as_ref(), now_ms());

        let mut shards = Vec::with_capacity(cfg.shard_threads);
        let mut shard_handles = Vec::with_capacity(cfg.shard_threads);
        let maintenance = Arc::new(expiry::MaintenanceState::new());
        let views = read_view::ViewRegistry::new(read_view::ViewConfig::from_env());
        let faults = Arc::new(fault::Injector::default());
        let replication_observer = Arc::new(parking_lot::RwLock::new(None::<ondadb::CommitHookFn>));
        let observed = maintenance.clone();
        let replication = replication_observer.clone();
        // Permanent local observer. A replacing/suppressed replication hook
        // never suppresses maintenance, including budget and index commits.
        // Hooks run after visibility but before commit returns. All production
        // data writers and proof publication execute on the owning shard,
        // so no proof can pass through the visible-before-hook gap. Public DB
        // handles must not be used to introduce off-shard data writers.
        data.set_commit_hook(Some(Arc::new(move |seq, ops| {
            #[cfg(debug_assertions)]
            observed.before_observer();
            for op in ops {
                if op.key.len() >= 2 {
                    observed.invalidate(u16::from_be_bytes([op.key[0], op.key[1]]));
                }
            }
            let callback = replication.read().clone();
            if let Some(callback) = callback {
                callback(seq, ops);
            }
        })));
        for shard in 0..cfg.shard_threads {
            let (tx, rx): (Sender<Job>, Receiver<Job>) = crossbeam_channel::bounded(4096);
            let ctx = ShardCtx {
                db: db.clone(),
                data: data.clone(),
                meta: meta.clone(),
                hlc: hlc.clone(),
                node_id: cfg.node_id,
                epoch,
                shard,
                shard_count: cfg.shard_threads,
                maintenance: maintenance.clone(),
                pop_hints: std::cell::RefCell::new(std::collections::HashMap::new()),
                scratch: std::cell::RefCell::new(Vec::new()),
                views: views.clone(),
                faults: faults.clone(),
            };
            let handle = std::thread::Builder::new()
                .name(format!("mkv-shard-{shard}"))
                .spawn(move || shard_loop(ctx, rx))?;
            shard_handles.push(handle);
            shards.push(tx);
        }

        let reclaim = reclaim::Reclaimer::start(
            db.clone(),
            data.clone(),
            meta.clone(),
            std::path::PathBuf::from(&cfg.data_dir),
            reclaim_cfg,
            views.clone(),
        )?;

        Ok(Arc::new(Store {
            reclaim,
            views,
            db,
            data,
            meta,
            hlc,
            node_id: cfg.node_id,
            epoch,
            epoch_fresh,
            data_dir: std::path::PathBuf::from(&cfg.data_dir),
            restored,
            maintenance,
            cf_config: cf_report,
            cf_create_only_drift,
            block_cache_capacity,
            format_upgrade,
            read_profile: read_profile::ReadProfile::default(),
            faults,
            replication_observer,
            shards,
            shard_handles,
        }))
    }

    /// Remove the restore marker once the repairs it asked for are applied
    /// and the node has finished joining. `Store::restored` keeps its value
    /// for the rest of this boot.
    pub fn clear_restore_marker(&self) {
        if self.restored.is_some() {
            if let Err(e) = crate::backup::restore::remove_marker(&self.data_dir) {
                tracing::warn!(error = %e, "could not remove the restore marker");
            }
        }
    }

    /// Close the database cleanly: revoke every read view, stop the reclaim
    /// worker, wait up to `timeout` for its in-flight engine call, then
    /// `db.close()`. Every exit path goes through here (SIGTERM, `SHUTDOWN`,
    /// `Drop`). Idempotent.
    ///
    /// Shard threads are not stopped (the `Arc<Store>` may still be shared);
    /// a shard job after this sees ondaDB's closed-database errors.
    pub fn close(&self, timeout: Duration) -> Result<(), CloseError> {
        // A held view never delays a shutdown: revocation takes every pin, a
        // scan in progress stops within a few hundred records, and the wait
        // for it is short and bounded. A read still running past it fails
        // against the closed database like a late shard job would.
        let started = std::time::Instant::now();
        if !self.views.close(timeout.min(VIEW_CLOSE_WAIT)) {
            tracing::warn!("a read-view scan was still running at close");
        }
        // One budget for the whole close: the reclaim wait gets what is left.
        if !self
            .reclaim
            .stop_and_wait(timeout.saturating_sub(started.elapsed()))
        {
            return Err(CloseError::ReclaimBusy(timeout));
        }
        self.db.close().map_err(CloseError::Db)
    }

    pub fn shard_count(&self) -> usize {
        self.shards.len()
    }

    pub fn shard_of(&self, pid: Pid) -> usize {
        pid as usize % self.shards.len()
    }

    /// Run a storage job on the shard owning `pid` and await its result.
    pub async fn run<T, F>(&self, pid: Pid, f: F) -> T
    where
        T: Send + 'static,
        F: FnOnce(&ShardCtx) -> T + Send + 'static,
    {
        // Inline fast-path: already on the owning shard thread → execute
        // directly (same serialization guarantee, no queue round-trip).
        let shard = self.shard_of(pid);
        // Each job runs in its own fault scope, which starts failed (writes
        // fenced) when the dispatching command already is, and whose fault
        // is reported back to the command when the job ends (see [`fault`]).
        // An inline job outside any command (none today) stays in the
        // enclosing job's scope instead, so its fault is not dropped.
        let in_command = fault::in_command();
        let prior = fault::command_fault();
        let mut f = Some(f);
        if let Some((out, job_fault)) = with_inline_ctx(shard, |ctx| {
            // Inline means nested in a job on this shard thread (a Lua
            // script's redis.call inside its EVAL job): the nested job also
            // starts fenced when the ENCLOSING job already failed, though the
            // nested call runs in a command scope of its own.
            let prior = prior.clone().or_else(fault::job_fault);
            let _g = in_command.then(|| fault::enter_job_with(prior.as_deref()));
            let out = (f.take().unwrap())(ctx);
            (out, if in_command { fault::job_fault() } else { None })
        }) {
            fault::report(job_fault);
            return out;
        }
        // Inside a script's poll-once driver a queued job would still be sent
        // and run (pops, deletes...) before the poll returns Pending, and the
        // script would see "command suspended" for an effect that happened.
        // Refuse before sending: stay Pending forever (the driver drops us).
        if NO_SUSPEND.with(|n| n.get() > 0) {
            return std::future::pending().await;
        }
        let f = f.take().unwrap();
        let (tx, rx) = tokio::sync::oneshot::channel();
        let job: Job = Box::new(move |ctx| {
            let _g = fault::enter_job_with(prior.as_deref());
            let out = f(ctx);
            let _ = tx.send((out, fault::job_fault()));
        });
        self.shards[self.shard_of(pid)]
            .send(job)
            .expect("shard thread died");
        let (out, job_fault) = rx.await.expect("shard job dropped");
        fault::report(job_fault);
        out
    }

    /// Same, keyed by user key.
    pub async fn run_key<T, F>(&self, userkey: &[u8], f: F) -> T
    where
        T: Send + 'static,
        F: FnOnce(&ShardCtx) -> T + Send + 'static,
    {
        self.run(marekvs_core::pid_of(userkey), f).await
    }

    /// Fire-and-forget job (replication apply path).
    pub fn spawn_on(&self, pid: Pid, f: impl FnOnce(&ShardCtx) + Send + 'static) {
        let _ = self.shards[self.shard_of(pid)].send(Box::new(f));
    }

    pub fn partition_generation(&self, pid: Pid) -> u64 {
        self.maintenance.generation(pid)
    }

    /// Replace the replication observer; local maintenance remains installed.
    pub fn set_commit_hook(&self, hook: Option<ondadb::CommitHookFn>) {
        *self.replication_observer.write() = hook;
    }
}

thread_local! {
    /// The ShardCtx owned by THIS thread, when it is a shard thread.
    /// Enables the inline fast-path in [`Store::run`]: a caller already on
    /// the owning shard executes its job directly instead of round-tripping
    /// through the queue. This is what lets Lua scripts drive the ordinary
    /// async command handlers synchronously (design/11): every same-shard
    /// `run_key` resolves inline, so the handler future completes in one
    /// poll — and anything that would actually suspend (wrong shard,
    /// blocking op, remote fetch) is caught by the script's poll-once
    /// driver as an error instead of a deadlock.
    static CURRENT_SHARD_CTX: std::cell::RefCell<Option<std::rc::Rc<ShardCtx>>> =
        const { std::cell::RefCell::new(None) };
}

thread_local! {
    /// Nesting depth of [`forbid_suspend`] scopes on this thread.
    static NO_SUSPEND: std::cell::Cell<u32> = const { std::cell::Cell::new(0) };
}

/// Guard returned by [`forbid_suspend`]; the scope ends when it drops.
#[must_use = "the scope ends as soon as the guard is dropped"]
pub struct NoSuspend(());

impl Drop for NoSuspend {
    fn drop(&mut self) {
        NO_SUSPEND.with(|n| n.set(n.get() - 1));
    }
}

/// While the guard lives, [`Store::run`] on this thread never queues a job
/// for another shard: a call that is not inline stays `Pending` without
/// sending anything. Lua scripts poll command handlers exactly once on their
/// shard thread and treat `Pending` as "would suspend"; without this the job
/// was already on its way (and would execute) by the time they found out.
pub fn forbid_suspend() -> NoSuspend {
    NO_SUSPEND.with(|n| n.set(n.get() + 1));
    NoSuspend(())
}

/// Whether this thread is inside a [`forbid_suspend`] scope (a Lua script
/// driving a command handler). Handlers that would otherwise await the
/// network or a timer use this to stay synchronous.
pub fn suspend_forbidden() -> bool {
    NO_SUSPEND.with(|n| n.get() > 0)
}

/// Run `f` with the current thread's ShardCtx if this thread is the shard
/// that owns `shard_idx`.
pub fn with_inline_ctx<T>(shard_idx: usize, f: impl FnOnce(&ShardCtx) -> T) -> Option<T> {
    CURRENT_SHARD_CTX.with(|c| {
        let borrow = c.borrow();
        match borrow.as_ref() {
            Some(ctx) if ctx.shard == shard_idx => Some(f(ctx)),
            _ => None,
        }
    })
}

fn shard_loop(ctx: ShardCtx, rx: Receiver<Job>) {
    let ctx = std::rc::Rc::new(ctx);
    CURRENT_SHARD_CTX.with(|c| *c.borrow_mut() = Some(ctx.clone()));
    let mut scheduler =
        expiry::ExpiryScheduler::new(ctx.maintenance.clone(), ctx.shard, ctx.shard_count);
    let mut next_poll = std::time::Instant::now() + scheduler.next_wait(now_ms());
    loop {
        match rx.recv_timeout(next_poll.saturating_duration_since(std::time::Instant::now())) {
            Ok(job) => {
                let _scope = fault::enter_job();
                job(&ctx)
            }
            Err(crossbeam_channel::RecvTimeoutError::Timeout) => {}
            Err(crossbeam_channel::RecvTimeoutError::Disconnected) => return,
        }
        if std::time::Instant::now() >= next_poll {
            let _scope = fault::enter_job();
            if let Err(e) = scheduler.poll(&ctx, now_ms(), 128, 8, Duration::from_millis(2)) {
                tracing::warn!(shard = ctx.shard, error = %e, "expiry discovery incomplete");
            }
            // Never catch up unbounded work after a pause, and never let an
            // always-ready foreground queue starve due maintenance.
            next_poll = std::time::Instant::now()
                + scheduler.next_wait(now_ms()).max(Duration::from_millis(1));
        }
    }
}

fn expiry_tombstone(env: &Envelope, payload: &[u8]) -> Vec<u8> {
    let rtype = env.rtype();
    if rtype.is_or_element() {
        let dots = marekvs_core::merge::element_dots(payload);
        marekvs_core::merge::element_remove(rtype, env.expiry_hlc(), env.origin, &dots)
    } else {
        Envelope::tombstone(rtype, env.expiry_hlc(), env.origin).encode_with(&[])
    }
}

// ---------------------------------------------------------------------------
// ShardCtx storage helpers (used by command handlers and the apply path)
// ---------------------------------------------------------------------------

thread_local! {
    /// Origin of the replication batch currently being applied on this
    /// shard thread, if any. The ondadb commit hook attributes ring entries
    /// to this — NOT to the record envelope's origin: a merged CRDT record
    /// (PN counter, HLL) keeps the VERSION WINNER's origin in its envelope,
    /// so a node holding a future-stamped record would misattribute all its
    /// own subsequent commits to the skewed peer and the pump's
    /// `origin == self` home-push rule would silently drop them (chaos
    /// clock_bump finding: replication stalled for 100s after a +100s bump).
    static APPLY_ORIGIN: std::cell::Cell<Option<NodeId>> =
        const { std::cell::Cell::new(None) };
}

/// Mark the current shard-thread commit(s) as an apply from `origin`
/// (replication/AE/bootstrap ingest). Cleared by the guard's Drop.
pub fn set_apply_origin(origin: NodeId) -> ApplyOriginGuard {
    APPLY_ORIGIN.with(|c| c.set(Some(origin)));
    ApplyOriginGuard
}

/// The commit attribution for the hook: the applying batch's origin, or
/// None for a locally-initiated command (caller substitutes self).
pub fn current_apply_origin() -> Option<NodeId> {
    APPLY_ORIGIN.with(|c| c.get())
}

pub struct ApplyOriginGuard;
impl Drop for ApplyOriginGuard {
    fn drop(&mut self) {
        APPLY_ORIGIN.with(|c| c.set(None));
    }
}

thread_local! {
    /// True while this shard thread performs node-local maintenance writes
    /// that must NOT enter the replication ring (gc_grace rejoin extras
    /// deletion — feeding those del_raws into the ring would replicate a
    /// local cleanup as if it were data).
    static SUPPRESS_COMMIT_HOOK: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// Suppress the commit hook for writes on this shard thread until the guard
/// drops (mirror of `set_apply_origin`).
pub fn suppress_commit_hook() -> SuppressHookGuard {
    SUPPRESS_COMMIT_HOOK.with(|c| c.set(true));
    SuppressHookGuard
}

pub fn commit_hook_suppressed() -> bool {
    SUPPRESS_COMMIT_HOOK.with(|c| c.get())
}

pub struct SuppressHookGuard;
impl Drop for SuppressHookGuard {
    fn drop(&mut self) {
        SUPPRESS_COMMIT_HOOK.with(|c| c.set(false));
    }
}

/// Raw point read; NotFound → None. A storage error is recorded in the
/// current fault scope (see [`fault`]) and returned as `None`, which the
/// scope then keeps from being acted on. Code outside the command layer that
/// must react to the error itself uses [`try_get_raw`].
pub fn get_raw(ctx: &ShardCtx, ikey: &[u8]) -> Option<Vec<u8>> {
    fault_on_error(try_get_raw(ctx, ikey))
}

/// Raw point read that returns a storage error instead of recording it.
pub fn try_get_raw(ctx: &ShardCtx, ikey: &[u8]) -> Result<Option<Vec<u8>>, ondadb::OndaError> {
    let r = ctx
        .faults
        .check(ikey)
        .and_then(|()| ctx.db.get(&ctx.data, ikey));
    match r {
        Ok(v) => Ok(Some(v)),
        Err(ondadb::OndaError::NotFound) => Ok(None),
        Err(e) => {
            fault::count_read_error();
            Err(e)
        }
    }
}

/// Largest scratch buffer a shard keeps between point reads. A bigger value
/// costs one allocation that is freed as soon as its read finishes, so what a
/// shard pins is bounded by this however large the values it serves.
pub const SCRATCH_RETAIN_BYTES: usize = 256 * 1024;

/// Point read into the shard's scratch buffer, without allocating for the
/// value when the buffer is already big enough. `f` sees the raw record
/// (envelope + payload), or `None` on a miss; its result is returned. A
/// storage error is returned as `Err`, and `f` is not called.
///
/// The buffer is taken out of [`ShardCtx::scratch`] for the read and put back
/// cleared, so `f` sees exactly one record's bytes, and a point read nested
/// inside `f` finds an empty buffer and allocates its own instead of
/// panicking on a second borrow. The outer call's put-back then replaces the
/// buffer the inner call returned, so the inner allocation is dropped:
/// nesting is correct but forgoes the reuse. No caller nests today.
pub fn with_raw<T>(
    ctx: &ShardCtx,
    ikey: &[u8],
    f: impl FnOnce(Option<&[u8]>) -> T,
) -> Result<T, ondadb::OndaError> {
    let mut buf = ctx.scratch.take();
    // Empty already (every put-back clears it); cleared again so a value can
    // never be read with a previous one in front of it.
    buf.clear();
    // `get_into` appends at `buf.len()` and truncates back on a miss or an
    // error, so on success the buffer holds exactly this record.
    let r = ctx
        .faults
        .check(ikey)
        .and_then(|()| ctx.db.get_into(&ctx.data, ikey, &mut buf));
    let out = match r {
        Ok(n) => {
            debug_assert_eq!(n, buf.len());
            Ok(f(Some(&buf)))
        }
        Err(ondadb::OndaError::NotFound) => Ok(f(None)),
        Err(e) => {
            fault::count_read_error();
            Err(e)
        }
    };
    buf.clear();
    if buf.capacity() > SCRATCH_RETAIN_BYTES {
        buf = Vec::new();
    }
    *ctx.scratch.borrow_mut() = buf;
    out
}

pub use fault::fault_on_error;

/// Raw put with the ondaDB TTL backstop derived from the record. Skipped when
/// the current fault scope has seen a storage fault ([`fault`]).
pub fn put_raw(ctx: &ShardCtx, ikey: &[u8], value: &[u8]) {
    if fault::writes_fenced() {
        return;
    }
    let onda_ttl = onda_ttl_for_keyed(ikey, value);
    if let Err(e) = ctx.db.put(&ctx.data, ikey, value, onda_ttl) {
        fault::record_write_error("put", &e);
    }
}

/// Physical delete — ONLY for node-local derived data (zset score index).
/// User records are never physically deleted outside GC; they get tombstones.
/// Skipped when the current fault scope has seen a storage fault.
pub fn del_raw(ctx: &ShardCtx, ikey: &[u8]) {
    if fault::writes_fenced() {
        return;
    }
    if let Err(e) = ctx.db.delete(&ctx.data, ikey) {
        if !matches!(e, ondadb::OndaError::NotFound) {
            fault::record_write_error("delete", &e);
        }
    }
}

/// Drop every record of one partition with a single range delete.
///
/// Internal keys lead with the partition id big-endian (see the [`ikey`] module
/// docs), so a partition is exactly the half-open interval `[pid, pid + 1)` and
/// one record at one sequence replaces a scan plus a tombstone per key.
///
/// **This never reaches the commit hook.** ondaDB does not surface range
/// deletes to hooks at all — a range delete is two keys and no value, while
/// `CommitOp` is one key and one value — which is what makes it safe for the
/// caller that needs a purely LOCAL drop: discarding this node's copy of a
/// partition it no longer owns must not replicate tombstones to the new owners.
/// The scan-and-tombstone predecessor depended on a `suppress_commit_hook()`
/// guard for that; here it is a property of the operation instead of something
/// a future refactor has to remember.
pub fn partition_has_data(ctx: &ShardCtx, pid: Pid) -> Result<bool, ScanIncomplete> {
    let txn = ctx.db.begin();
    let lower = pid.to_be_bytes();
    let upper = pid
        .checked_add(1)
        .ok_or_else(|| ScanIncomplete(format!("partition {pid} has no upper bound")))?
        .to_be_bytes();
    let mut it = bounded_iter(&txn, ctx, &lower, Some(&upper));
    it.seek_to_first();
    scan_outcome(&it)?;
    Ok(it.valid())
}

pub fn delete_partition_range(ctx: &ShardCtx, pid: Pid) -> anyhow::Result<()> {
    if !partition_has_data(ctx, pid)? {
        return Ok(());
    }

    // `Pid` is u16 and `ikey::PARTITIONS` is 4096, so `pid + 1` cannot overflow
    // a u16 in practice — but compute in u32 and encode two bytes anyway,
    // because a 4-byte end bound would sort BELOW every 2-byte key and silently
    // delete nothing at all.
    let end = u16::try_from(u32::from(pid) + 1)
        .map_err(|_| anyhow::anyhow!("partition {pid} has no representable upper bound"))?;
    ctx.db
        .delete_range(&ctx.data, &pid.to_be_bytes(), &end.to_be_bytes())
        .map_err(|e| anyhow::anyhow!("range delete for partition {pid} failed: {e:?}"))?;
    ctx.maintenance.invalidate(pid);
    Ok(())
}

/// How long the storage engine keeps a record.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Retention {
    Forever,
    /// Purged at this wall-clock time (ms).
    Until(u64),
}

/// The GC safe point of a record, from the record alone.
///
/// A tombstone is kept for `gc_grace` after the DELETE, an expiring record for
/// `gc_grace` after its deadline: never after the moment this node stored it.
/// Every replica therefore purges a record at the same time. Counting from the
/// store restarted the clock whenever anti-entropy copied a tombstone: replicas
/// purged it a round apart, the one still holding it gave it back with a fresh
/// hour, and the pair kept it alive for good (tombstones over a day old, and
/// every scan of their partition slower by the day).
///
/// RGA anchors are the exception (design/16): the tombstone of a JSON or proto
/// array element must survive physical GC, because dropping one dangles other
/// elements' left refs and reorders the array on rebuild. Map-entry tombstones
/// keep the normal window: they are pure OR state with the same resurrection
/// story as hash fields.
fn retention(ikey_bytes: &[u8], value: &[u8]) -> Retention {
    let Some((env, _)) = Envelope::decode(value) else {
        return Retention::Forever;
    };
    let from = if env.is_tombstone() {
        if env.ttl_deadline_ms == 0 && is_rga_anchor(ikey_bytes) {
            return Retention::Forever;
        }
        marekvs_core::hlc::hlc_phys_ms(env.hlc)
    } else if env.ttl_deadline_ms != 0 {
        env.ttl_deadline_ms
    } else {
        return Retention::Forever;
    };
    Retention::Until(from.saturating_add(gc_grace().as_millis() as u64))
}

fn is_rga_anchor(ikey_bytes: &[u8]) -> bool {
    let Some(p) = ikey::parse(ikey_bytes) else {
        return false;
    };
    if p.tag == Tag::Json as u8 {
        return matches!(
            marekvs_core::json::split_last(p.suffix),
            Some((_, marekvs_core::json::Seg::Elem(_)))
        );
    }
    // Proto repeated elements: their map-key segment tag differs from JSON's,
    // so use pdoc's codec.
    p.tag == Tag::ProtoField as u8
        && matches!(
            marekvs_core::pdoc::split_last(p.suffix),
            Some((_, marekvs_core::pdoc::PSeg::Elem(_)))
        )
}

/// True once a record is past its GC safe point: every replica has purged it
/// or is about to. Such a record is not stored where it is absent and takes no
/// part in anti-entropy.
pub fn is_retired(ikey_bytes: &[u8], value: &[u8], now_ms: u64) -> bool {
    matches!(retention(ikey_bytes, value), Retention::Until(at) if at <= now_ms)
}

/// ondaDB TTL for a record: the time left to its safe point.
pub(crate) fn onda_ttl_for_keyed(ikey_bytes: &[u8], value: &[u8]) -> Duration {
    match retention(ikey_bytes, value) {
        Retention::Forever => Duration::ZERO,
        // Never zero, which means "no TTL": a record past its safe point that
        // still has to shadow an older one lapses at once.
        Retention::Until(at) => Duration::from_millis(at.saturating_sub(now_ms()).max(1)),
    }
}

/// Batched blind LWW puts: one ondadb transaction (one WAL group-commit
/// frame, one commit-hook batch) for many records. ONLY valid for records
/// where a fresh local write is guaranteed to win the merge — LWW string/
/// counter-reset writes with a just-issued HLC: `Hlc::now()` is monotonic
/// past every timestamp this node has stored or observed (receive rule at
/// the apply path), so the stored value would always lose `merge_values`
/// anyway and the read is pure waste. NEVER use for OR-element records
/// (their merge is not last-write-wins).
pub fn put_many_lww(ctx: &ShardCtx, items: &[(Vec<u8>, Vec<u8>)]) {
    if fault::writes_fenced() {
        return;
    }
    let mut txn = ctx.db.begin();
    for (ikey, value) in items {
        let ttl = onda_ttl_for_keyed(ikey, value);
        if let Err(e) = txn.put(&ctx.data, ikey, value, ttl) {
            // Do not commit half a batch the client is told failed.
            fault::record_write_error("batched put", &e);
            return;
        }
    }
    if let Err(e) = txn.commit() {
        fault::record_write_error("batched commit", &e);
    }
}

/// [`write_merged`] for several records with DISTINCT internal keys, in one
/// ondadb transaction: all of them land or none does. Not for set members,
/// whose pop cursor needs [`write_merged`]. Returns how many records changed.
pub fn write_merged_batch(ctx: &ShardCtx, items: &[(Vec<u8>, Vec<u8>)]) -> usize {
    if fault::writes_fenced() {
        return 0;
    }
    let mut txn = ctx.db.begin();
    let mut changed = 0;
    for (ikey, incoming) in items {
        let put = with_raw(ctx, ikey, |local| {
            let outcome;
            let winner = match local {
                None if is_retired(ikey, incoming, now_ms()) => return Ok(false),
                None => &incoming[..],
                Some(local) => {
                    outcome = merge_for_key(ikey, local, incoming);
                    if matches!(outcome, MergeOutcome::KeepLocal) {
                        return Ok(false);
                    }
                    resolve(local, incoming, &outcome)
                }
            };
            txn.put(&ctx.data, ikey, winner, onda_ttl_for_keyed(ikey, winner))
                .map(|()| true)
        });
        match put {
            Ok(Ok(c)) => changed += usize::from(c),
            Ok(Err(e)) => {
                fault::record_write_error("batched put", &e);
                return 0;
            }
            Err(e) => {
                fault::record_kind("read", "merged batch", &anyhow::Error::from(e));
                return 0;
            }
        }
    }
    if changed > 0 {
        if let Err(e) = txn.commit() {
            fault::record_write_error("batched commit", &e);
            return 0;
        }
        for (ikey, incoming) in items {
            note_live_element(ctx, ikey, incoming);
        }
    }
    changed
}

/// Merge `incoming` into whatever is stored under `ikey`.
/// Returns true when the stored bytes changed. A storage error, on the read
/// or the write, is recorded in the current fault scope ([`fault`]) and
/// returns false; a scope that has already seen a fault writes nothing.
pub fn write_merged(ctx: &ShardCtx, ikey: &[u8], incoming: &[u8]) -> bool {
    if fault::writes_fenced() {
        return false;
    }
    match try_write_merged(ctx, ikey, incoming) {
        Ok(changed) => changed,
        Err(e) => {
            // The put already counted itself in the write-error counter.
            let kind = if e.downcast_ref::<MergePutFailed>().is_some() {
                "write"
            } else {
                "read"
            };
            fault::record_kind(kind, "merged write", &e);
            false
        }
    }
}

/// Context marking a [`try_write_merged`] error as the put failing (rather
/// than the read before it).
#[derive(Debug)]
struct MergePutFailed;

impl std::fmt::Display for MergePutFailed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("merged put failed")
    }
}

/// [`write_merged`] that returns the error instead of recording it, for
/// callers that handle it themselves (replication apply, seed, expiry). Still
/// refuses to write in a scope that has already seen a fault.
pub fn try_write_merged(ctx: &ShardCtx, ikey: &[u8], incoming: &[u8]) -> anyhow::Result<bool> {
    if fault::writes_fenced() {
        anyhow::bail!("write fenced: this job already saw a storage fault");
    }
    // The local record is read into the scratch buffer and the merge winner
    // may borrow from it, so the put happens inside the closure (ondaDB copies
    // the value before `put` returns). A read error fails the write.
    let changed = with_raw(ctx, ikey, |local| merge_put(ctx, ikey, local, incoming))??;
    if changed {
        note_live_element(ctx, ikey, incoming);
    }
    Ok(changed)
}

/// Keep the node-local scan cursors true when a record lands, whatever its
/// source (a local command, replication, anti-entropy, bootstrap): a LIVE
/// element outside the range a cursor calls live must widen that range. Dead
/// elements need nothing; the next reader walks past them. Zset score-index
/// writes have their own hook (cmd::zset::put_index).
fn note_live_element(ctx: &ShardCtx, ikey: &[u8], incoming: &[u8]) {
    let Some(p) = ikey::parse(ikey) else {
        return;
    };
    let tag = if p.tag == Tag::SetMember as u8 {
        Tag::SetMember
    } else if p.tag == Tag::StreamEntry as u8 {
        Tag::StreamEntry
    } else if p.tag == Tag::ListElem as u8 {
        Tag::ListElem
    } else {
        return;
    };
    if ctx.pop_hints.borrow().is_empty()
        || !Envelope::decode(incoming).is_some_and(|(e, _)| !e.is_tombstone())
    {
        return;
    }
    if matches!(tag, Tag::ListElem) {
        if let Some(pos) = ikey::list_pos(p.suffix) {
            crate::cmd::list::widen_hint(ctx, p.userkey, pos);
        }
    } else {
        pop_hint_on_insert(ctx, &ikey::collection_prefix(tag, p.userkey), ikey);
    }
}

/// The write half of [`try_write_merged`]: merge `incoming` into the
/// stored record `local` (None when absent) and put the winner if it changed.
fn merge_put(
    ctx: &ShardCtx,
    ikey: &[u8],
    local: Option<&[u8]>,
    incoming: &[u8],
) -> anyhow::Result<bool> {
    let put = |value: &[u8]| -> anyhow::Result<()> {
        ctx.db
            .put(&ctx.data, ikey, value, onda_ttl_for_keyed(ikey, value))
            .map_err(|e| {
                fault::count_write_error();
                anyhow::Error::from(e).context(MergePutFailed)
            })
    };
    Ok(match local {
        // Nothing here to shadow, and the other replicas have purged it too.
        None if is_retired(ikey, incoming, now_ms()) => false,
        None => {
            put(incoming)?;
            true
        }
        Some(local) => {
            // Budget elements (tag 'b') and consumer-group records (tag 'g')
            // have their own merges, routed by the element kind byte; heads
            // stay on the ordinary LWW path (see merge_for_key).
            let outcome = merge_for_key(ikey, local, incoming);
            match &outcome {
                MergeOutcome::KeepLocal => false,
                _ => {
                    let winner = resolve(local, incoming, &outcome);
                    put(winner)?;
                    true
                }
            }
        }
    })
}

/// The merge for one stored record, chosen by its internal key: budget
/// elements (tag `b`) and stream consumer-group records (tag `g`) have their
/// own merges, routed by the element kind byte; everything else — heads
/// included, which carry no element suffix — goes through [`merge_values`].
pub fn merge_for_key(ikey: &[u8], local: &[u8], incoming: &[u8]) -> MergeOutcome {
    match ikey::parse(ikey) {
        Some(p) if p.tag == Tag::Budget as u8 && !p.suffix.is_empty() => {
            marekvs_core::budget::merge_budget(p.suffix[0], local, incoming)
        }
        Some(p) if p.tag == Tag::StreamGroup as u8 && !p.suffix.is_empty() => {
            marekvs_core::streamgroup::merge_stream_group(p.suffix[0], local, incoming)
        }
        _ => merge_values(local, incoming),
    }
}

/// Collection head lookup: (envelope, ctype, del_hlc).
pub fn get_head(ctx: &ShardCtx, userkey: &[u8]) -> Option<(Envelope, u8, u64)> {
    fault_on_error(try_get_head(ctx, userkey))
}

/// [`get_head`] that returns a storage error instead of a miss. Reads the
/// head into the scratch buffer: no allocation for the record.
pub fn try_get_head(
    ctx: &ShardCtx,
    userkey: &[u8],
) -> Result<Option<(Envelope, u8, u64)>, ondadb::OndaError> {
    with_raw(ctx, &ikey::head_key(userkey), |raw| {
        let (env, pay) = Envelope::decode(raw?)?;
        let (ctype, del_hlc) = head::decode(pay)?;
        Some((env, ctype, del_hlc))
    })
}

/// A record is visible if it is not a tombstone, not expired, and (for
/// collection elements) newer than the collection's delete clock.
pub fn visible<'a>(env: &Envelope, payload: &'a [u8], del_hlc: u64, now: u64) -> Option<&'a [u8]> {
    if env.is_tombstone() || env.is_expired(now) || env.hlc <= del_hlc {
        return None;
    }
    Some(payload)
}

/// Borrowing form of [`read_lww`]: `f` sees the envelope and payload of a
/// visible LWW record in the scratch buffer. `Ok(None)` is a miss (absent,
/// tombstoned, expired, older than `del_hlc`, or undecodable).
pub fn with_lww<T>(
    ctx: &ShardCtx,
    ikey_bytes: &[u8],
    del_hlc: u64,
    f: impl FnOnce(Envelope, &[u8]) -> T,
) -> Result<Option<T>, ondadb::OndaError> {
    with_lww_at(ctx, ikey_bytes, del_hlc, now_ms(), f)
}

fn with_lww_at<T>(
    ctx: &ShardCtx,
    ikey_bytes: &[u8],
    del_hlc: u64,
    now: u64,
    f: impl FnOnce(Envelope, &[u8]) -> T,
) -> Result<Option<T>, ondadb::OndaError> {
    with_raw(ctx, ikey_bytes, |raw| {
        let (env, pay) = Envelope::decode(raw?)?;
        let pay = visible(&env, pay, del_hlc, now)?;
        Some(f(env, pay))
    })
}

/// The envelope of a visible LWW record, without copying its payload.
pub fn read_envelope(
    ctx: &ShardCtx,
    ikey_bytes: &[u8],
    del_hlc: u64,
) -> Result<Option<Envelope>, ondadb::OndaError> {
    with_lww(ctx, ikey_bytes, del_hlc, |env, _| env)
}

/// Read a visible LWW record (string / list / head-managed blob).
///
/// One exact-size allocation, for the payload: the record is read into the
/// shard's scratch buffer. A storage error is recorded in the current fault
/// scope ([`fault`]): the command fails and writes nothing more.
pub fn read_lww(ctx: &ShardCtx, ikey_bytes: &[u8], del_hlc: u64) -> Option<(Envelope, Vec<u8>)> {
    fault_on_error(with_lww(ctx, ikey_bytes, del_hlc, |env, pay| {
        (env, pay.to_vec())
    }))
}

/// [`read_lww`] for many keys of the data CF in one pass.
///
/// ondaDB resolves the batch under a single snapshot, with one block fetch and
/// one decompression per distinct block however many of the keys land in it
/// (0.9.0 feature 0.4). The decode deliberately reuses the same
/// `Envelope::decode` and [`visible`] pair that `read_lww` uses — a second copy
/// of the tombstone and TTL checks is a correctness bug waiting to happen,
/// since a batched read that forgot one would serve deleted or expired records.
///
/// Results are positional: `out[i]` corresponds to `ikeys[i]`, including for a
/// key repeated in the batch.
pub fn read_lww_batch(
    ctx: &ShardCtx,
    ikeys: &[Vec<u8>],
    del_hlc: u64,
) -> Vec<Option<(Envelope, Vec<u8>)>> {
    if ikeys.is_empty() {
        return Vec::new();
    }
    let refs: Vec<&[u8]> = ikeys.iter().map(|k| k.as_slice()).collect();
    let now = now_ms();
    // `DB::multi_get` resolves the batch at one sequence, as a fresh
    // transaction's did, without building the transaction.
    ctx.db
        .multi_get(&ctx.data, &refs)
        .into_iter()
        .zip(&refs)
        .map(|(r, ikey)| {
            let mut raw = match ctx.faults.check(ikey).and(r) {
                Ok(v) => v,
                // NotFound is an ordinary miss; anything else is a storage
                // fault and fails the command exactly as `get_raw` does.
                Err(ondadb::OndaError::NotFound) => return None,
                Err(e) => {
                    fault::count_read_error();
                    fault::record("batched point read", &e);
                    return None;
                }
            };
            let env = {
                let (env, pay) = Envelope::decode(&raw)?;
                visible(&env, pay, del_hlc, now)?;
                env
            };
            // Strip the envelope in place: the batch's own Vec becomes the
            // payload, instead of a second allocation and copy.
            raw.drain(..marekvs_core::envelope::ENVELOPE_LEN);
            Some((env, raw))
        })
        .collect()
}

/// Read a visible OR-element's current value.
///
/// The record is read into the shard's scratch buffer; the only allocation
/// is the value returned. A storage error is recorded in the current fault
/// scope ([`fault`]).
pub fn read_element(ctx: &ShardCtx, ikey_bytes: &[u8], del_hlc: u64) -> Option<Vec<u8>> {
    // display_value, not element_value: a counter-valued hash field must
    // render as the fold over every live dot, not one dot's raw state (T2-12).
    fault_on_error(with_lww(ctx, ikey_bytes, del_hlc, |env, pay| {
        marekvs_core::merge::element_display_value(env.rtype(), pay)
    }))
    .flatten()
}

/// Prefix scan over the data CF. `f` returns false to stop early.
///
/// Returns `Err` if the scan ended early because storage failed; the callback
/// may then have seen only part of the range. Callers must not report a
/// partial result as a complete one — see [`ScanIncomplete`].
pub fn scan_prefix(
    ctx: &ShardCtx,
    prefix: &[u8],
    mut f: impl FnMut(&[u8], &[u8]) -> bool,
) -> Result<(), ScanIncomplete> {
    let upper = prefix_upper_bound(prefix);
    let txn = ctx.db.begin();
    let mut it = bounded_iter(&txn, ctx, prefix, upper.as_deref());
    it.seek(prefix);
    while it.valid() {
        if !it.key().starts_with(prefix) {
            break;
        }
        if !f(it.key(), it.value()) {
            break;
        }
        it.next();
    }
    scan_outcome(&it)
}

/// Resolve the Redis-visible type of a user key: b's' string, b'l' list, or
/// a head ctype (design/02 §What a TYPE check reads). None = key absent.
pub fn key_type(ctx: &ShardCtx, userkey: &[u8]) -> Option<u8> {
    let now = now_ms();
    if fault_on_error(with_lww_at(
        ctx,
        &ikey::string_key(userkey),
        0,
        now,
        |_, _| (),
    ))
    .is_some()
    {
        return Some(b's');
    }
    if let Some((env, ctype, del_hlc)) = get_head(ctx, userkey) {
        if !env.is_tombstone()
            && !env.is_expired(now)
            && collection_nonempty(ctx, ctype, userkey, del_hlc)
        {
            return Some(ctype);
        }
    }
    if fault_on_error(with_lww_at(
        ctx,
        &ikey::list_key(userkey),
        0,
        now,
        |_, _| (),
    ))
    .is_some()
    {
        return Some(b'l');
    }
    None
}

/// What makes a collection with a live head exist.
enum Existence {
    /// The head alone.
    Head,
    /// At least one visible record with this tag.
    Element(Tag),
    /// Unknown type: treated as absent.
    Never,
}

fn existence(ctype: u8) -> Existence {
    Existence::Element(match ctype {
        head::CTYPE_HASH => Tag::HashField,
        head::CTYPE_SET => Tag::SetMember,
        head::CTYPE_ZSET => Tag::ZsetMember,
        // A stream exists while its head is live, as in Redis: emptying it
        // (XDEL/XTRIM) or creating it with XGROUP CREATE MKSTREAM leaves an
        // existing, empty stream that still carries its consumer groups.
        head::CTYPE_STREAM => return Existence::Head,
        head::CTYPE_HLL => Tag::HllRegister,
        head::CTYPE_LIST => Tag::ListElem,
        // A live JSON doc always has a visible root record (design/16).
        head::CTYPE_JSON => Tag::Json,
        // A budget exists as long as its head is live — escrow slots and
        // tokens are ledger records, not membership (design/13).
        head::CTYPE_BUDGET => return Existence::Head,
        // A proto value is HEAD-ONLY (design/17): the message lives in the
        // head tail, so a live head IS the value.
        head::CTYPE_PROTO => return Existence::Head,
        _ => return Existence::Never,
    })
}

fn collection_nonempty(ctx: &ShardCtx, ctype: u8, userkey: &[u8], del_hlc: u64) -> bool {
    let tag = match existence(ctype) {
        Existence::Head => return true,
        Existence::Never => return false,
        Existence::Element(tag) => tag,
    };
    let now = now_ms();
    let mut found = false;
    // Reached only from `key_type`, i.e. behind the `cmd::dispatch` fence: an
    // incomplete scan would otherwise report a live collection as absent.
    scan_prefix_cmd(ctx, &ikey::collection_prefix(tag, userkey), |_k, v| {
        if let Some((env, pay)) = Envelope::decode(v) {
            if visible(&env, pay, del_hlc, now).is_some() {
                found = true;
                return false;
            }
        }
        true
    });
    found
}

/// Ensure a collection head exists with `ctype`; returns its del_hlc.
/// Writes the head only when absent (heads are LWW; a newer DEL wins later).
pub fn ensure_head(ctx: &ShardCtx, userkey: &[u8], ctype: u8) -> u64 {
    match get_head(ctx, userkey) {
        Some((env, t, del)) if t == ctype && !env.is_tombstone() && !env.is_expired(now_ms()) => {
            del
        }
        prev => {
            // Recreating a collection after DEL/expiry/type-change: the new
            // head must CARRY FORWARD the previous delete clock, or stale
            // pre-delete elements arriving later (replication, anti-entropy)
            // would resurrect (design/02 §Whole-collection delete).
            let now = now_ms();
            let prev_del = prev.map_or(0, |(env, _, del)| {
                let mut d = del;
                if env.is_tombstone() {
                    d = d.max(env.hlc);
                }
                if env.is_expired(now) {
                    d = d.max(env.expiry_hlc());
                }
                d
            });
            let hlc = ctx.hlc.now();
            let env = Envelope::head(hlc, ctx.node_id);
            let val = env.encode_with(&head::encode(ctype, prev_del));
            write_merged(ctx, &ikey::head_key(userkey), &val);
            prev_del
        }
    }
}

fn record_live(ctx: &ShardCtx, ikey_bytes: &[u8], now: u64) -> bool {
    fault_on_error(with_raw(ctx, ikey_bytes, |raw| {
        raw.and_then(Envelope::decode)
            .is_some_and(|(e, _)| !e.is_tombstone() && !e.is_expired(now))
    }))
}

/// Cheap type gate for command handlers. `want` is b's', b'l' (legacy blob
/// lists, transitional) or a head ctype constant. Ok(del_hlc) — the delete
/// clock to filter elements with (0 for non-collections). Err(()) —
/// WRONGTYPE.
///
/// Lazy: each gate reads only what can actually block it (profiling showed
/// the old eager version — 3 point reads on every string op — as the top
/// marekvs cost under SET load). Uses head *presence* (not emptiness); an
/// emptied collection keeps blocking other types until DEL/GC (v1 quirk).
#[allow(clippy::result_unit_err)] // Err(()) is the WRONGTYPE sentinel by convention
pub fn check_type(ctx: &ShardCtx, userkey: &[u8], want: u8) -> Result<u64, ()> {
    let now = now_ms();
    match want {
        b's' => {
            // Only a live collection head or legacy list blob blocks strings.
            if get_head(ctx, userkey)
                .is_some_and(|(e, _, _)| !e.is_tombstone() && !e.is_expired(now))
                || record_live(ctx, &ikey::list_key(userkey), now)
            {
                return Err(());
            }
            Ok(0)
        }
        b'l' => {
            if get_head(ctx, userkey)
                .is_some_and(|(e, _, _)| !e.is_tombstone() && !e.is_expired(now))
                || record_live(ctx, &ikey::string_key(userkey), now)
            {
                return Err(());
            }
            Ok(0)
        }
        ctype => {
            if record_live(ctx, &ikey::string_key(userkey), now)
                || record_live(ctx, &ikey::list_key(userkey), now)
            {
                return Err(());
            }
            match get_head(ctx, userkey) {
                Some((env, t, del)) => {
                    let head_live = !env.is_tombstone() && !env.is_expired(now);
                    if head_live && t != ctype {
                        return Err(());
                    }
                    // Tombstoned/expired head: collection was deleted — its
                    // delete clock still gates old elements.
                    let del = if env.is_tombstone() {
                        del.max(env.hlc)
                    } else {
                        del
                    };
                    let del = if env.is_expired(now) {
                        del.max(env.expiry_hlc())
                    } else {
                        del
                    };
                    Ok(del)
                }
                None => Ok(0),
            }
        }
    }
}

/// New LWW record value from this node, now.
pub fn new_lww(ctx: &ShardCtx, rtype: RecordType, payload: &[u8], ttl_deadline_ms: u64) -> Vec<u8> {
    Envelope::new(rtype, ctx.hlc.now(), ctx.node_id)
        .with_ttl(ttl_deadline_ms)
        .encode_with(payload)
}

/// New LWW tombstone from this node, now.
pub fn new_tombstone(ctx: &ShardCtx, rtype: RecordType) -> Vec<u8> {
    Envelope::tombstone(rtype, ctx.hlc.now(), ctx.node_id).encode_with(&[])
}

#[cfg(test)]
mod env_knob_tests {
    use super::env_bool;

    /// `env_bool` reads a *process-global*, so these cases share one test to
    /// keep cargo's thread-per-test from racing on the same variable.
    #[test]
    fn unset_and_unparseable_keep_the_default() {
        const VAR: &str = "MAREKVS_TEST_ENV_BOOL";
        std::env::remove_var(VAR);
        assert!(env_bool(VAR, true));
        assert!(!env_bool(VAR, false));

        for on in ["1", "true", "TRUE", "yes", "on", " true "] {
            std::env::set_var(VAR, on);
            assert!(env_bool(VAR, false), "{on:?} should read as true");
        }
        for off in ["0", "false", "FALSE", "no", "off"] {
            std::env::set_var(VAR, off);
            assert!(!env_bool(VAR, true), "{off:?} should read as false");
        }
        // A typo must not silently pick the other behaviour: durability-adjacent
        // knobs fail towards the configured default, not towards false.
        for junk in ["ture", "", "2", "enabled"] {
            std::env::set_var(VAR, junk);
            assert!(env_bool(VAR, true), "{junk:?} should keep default true");
            assert!(!env_bool(VAR, false), "{junk:?} should keep default false");
        }
        std::env::remove_var(VAR);
    }
}

#[cfg(test)]
mod retention_tests {
    use super::*;
    use marekvs_core::hlc::hlc_pack;

    fn tomb(at_ms: u64) -> Vec<u8> {
        Envelope::tombstone(RecordType::String, hlc_pack(at_ms, 0), 1).encode_with(&[])
    }

    /// The safe point is counted from the delete, so a copy made later by
    /// anti-entropy is purged with the original instead of an hour after it.
    #[test]
    fn a_copied_tombstone_keeps_its_purge_time() {
        let k = ikey::string_key(b"k");
        let grace = gc_grace().as_millis() as u64;
        let left = |age: u64| onda_ttl_for_keyed(&k, &tomb(now_ms() - age)).as_millis() as u64;
        let near = |got: u64, want: u64| got <= want && want - got < 5_000;
        assert!(near(left(0), grace));
        assert!(
            near(left(grace - 60_000), 60_000),
            "{}",
            left(grace - 60_000)
        );
        // Past it: lapses at once, never the "keep forever" zero.
        assert_eq!(left(grace + 60_000), 1);
        assert!(is_retired(&k, &tomb(now_ms() - grace - 1), now_ms()));
        assert!(!is_retired(&k, &tomb(now_ms()), now_ms()));
        // An expired record too: its deadline plus the grace.
        let dead = Envelope::new(RecordType::String, hlc_pack(now_ms(), 0), 1)
            .with_ttl(now_ms() - grace + 60_000)
            .encode_with(b"v");
        let ttl = onda_ttl_for_keyed(&k, &dead).as_millis() as u64;
        assert!(near(ttl, 60_000), "{ttl}");
        // Records without a deadline stay.
        let live = Envelope::new(RecordType::String, 1, 1).encode_with(b"v");
        assert_eq!(onda_ttl_for_keyed(&k, &live), Duration::ZERO);
        assert!(!is_retired(&k, &live, now_ms()));
    }

    /// A retired tombstone is not stored where there is nothing to shadow,
    /// and still deletes an older live record that missed it.
    #[tokio::test]
    async fn a_retired_tombstone_is_not_stored_but_still_deletes() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(&StoreConfig {
            data_dir: dir.path().to_string_lossy().into_owned(),
            node_id: 1,
            shard_threads: 1,
            sync_mode: SyncMode::Interval,
        })
        .unwrap();
        let grace = gc_grace().as_millis() as u64;
        store
            .run(0, move |ctx| {
                let old = now_ms() - grace - 10_000;
                let (gone, held) = (ikey::string_key(b"gone"), ikey::string_key(b"held"));
                assert!(!write_merged(ctx, &gone, &tomb(old)));
                assert!(get_raw(ctx, &gone).is_none());
                assert_eq!(write_merged_batch(ctx, &[(gone.clone(), tomb(old))]), 0);
                let v =
                    Envelope::new(RecordType::String, hlc_pack(old - 1, 0), 2).encode_with(b"v");
                assert!(write_merged(ctx, &held, &v));
                assert!(write_merged(ctx, &held, &tomb(old)));
                std::thread::sleep(Duration::from_millis(20));
                assert!(get_raw(ctx, &held).is_none(), "the old value came back");
            })
            .await;
    }
}
