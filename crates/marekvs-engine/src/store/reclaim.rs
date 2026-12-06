//! Reclaiming disk after a partition purge (plan 04).
//!
//! A cold-partition purge is one range tombstone over `[pid, pid + 1)`. The
//! tombstone masks the records at once, but it frees no disk: excise can drop
//! only tables wholly covered by **durable** fragments (ones in an SSTable's
//! aux section, never the memtable), and the records it masks are otherwise
//! dropped only when a compaction merges the fragment's table with theirs.
//!
//! The [`Reclaimer`] is one dedicated thread (`marekvs-reclaim`) that owns
//! every manual flush, excise and `compact_range` call in the process, so at
//! most one engine maintenance call runs at a time by construction. It works
//! in *cycles*:
//!
//! 1. **flush** the `data` memtable when it holds range spans, so the
//!    tombstones become durable — once per cycle, however many partitions a
//!    sweep purged;
//! 2. **excise** wholly covered tables: a catalog edit, no rewrite and no
//!    temporary space, the one step that is safe on a full disk;
//! 3. **plan** partition-aligned, byte-bounded chunks over the bottom level
//!    from [`ColumnFamily::table_metadata`] and select the ones a range
//!    fragment touches (the catalog *is* the queue, so it survives restarts);
//! 4. **decide** whether compaction is worth its IO (mode `compact` only);
//! 5. **compact** chunk by chunk with `compact_range`, behind a free-space
//!    preflight, a compaction-debt gate and a backup (deletion-pause) gate;
//! 6. **excise** once more and publish the outcome.
//!
//! Operator commands (`DEBUG RECLAIM ...`) and the disk-pressure trigger feed
//! the same worker. Requests that arrive while a cycle runs collapse into one
//! pending cycle; explicit range sweeps queue separately.
//!
//! # Shutdown
//!
//! ondaDB's `close` neither waits for nor interrupts a `compact_range` running
//! on a caller's thread, and goes on to release the family's resources. Every
//! engine call here therefore goes through [`Shared::call`], which refuses to
//! start once a stop was requested, and [`Reclaimer::stop_and_wait`] waits for
//! the call in flight. [`super::Store::close`] uses it before `db.close()`.

use std::collections::VecDeque;
use std::ops::Bound;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicU8, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use marekvs_core::PARTITIONS;
use ondadb::manifest::SstMeta;
use ondadb::{ColumnFamily, DB};
use parking_lot::{Condvar, Mutex};

/// Exclusive upper end of the partition space, as a `u32` so `PARTITIONS`
/// itself is representable.
pub const PID_END: u32 = PARTITIONS as u32;

// ---------------------------------------------------------------------------
// configuration
// ---------------------------------------------------------------------------

/// `MAREKVS_RECLAIM_MODE`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReclaimMode {
    /// No automatic flush, excise or compaction after a purge. Operator
    /// commands still run.
    Off,
    /// Flush + excise per purge batch (the default).
    Excise,
    /// Additionally run chunked `compact_range` when the thresholds say so.
    Compact,
}

impl ReclaimMode {
    pub fn parse(raw: &str) -> anyhow::Result<ReclaimMode> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "off" => Ok(ReclaimMode::Off),
            "" | "excise" => Ok(ReclaimMode::Excise),
            "compact" => Ok(ReclaimMode::Compact),
            other => anyhow::bail!(
                "MAREKVS_RECLAIM_MODE must be `off`, `excise` or `compact` (got {other:?})"
            ),
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            ReclaimMode::Off => "off",
            ReclaimMode::Excise => "excise",
            ReclaimMode::Compact => "compact",
        }
    }
}

/// Filesystem probe: `(total_bytes, available_bytes)`. A function pointer so
/// tests can report a nearly full disk without filling one.
pub type FsUsageFn = fn(&Path) -> Option<(u64, u64)>;

#[derive(Debug, Clone)]
pub struct ReclaimConfig {
    pub mode: ReclaimMode,
    /// Estimated dead bytes, as a percent of the `data` family, needed before
    /// a purge-triggered cycle compacts.
    pub min_dead_pct: u64,
    /// Disk used percent at which a cycle is triggered and the dead-percent
    /// threshold waived. `0` disables the pressure trigger.
    pub pressure_pct: u8,
    /// Target bottom-level bytes per `compact_range` call.
    pub chunk_bytes: u64,
    /// Free space that must remain after the estimated temporary space of the
    /// next chunk, or the chunk is not started.
    pub min_free_bytes: u64,
    /// Compaction debt above which the worker waits between chunks.
    pub debt_pause_bytes: u64,
    /// Longest the debt gate waits before the cycle gives up on compaction.
    pub debt_max_wait: Duration,
    /// Minimum spacing of pressure-triggered cycles.
    pub retry: Duration,
    pub fs_usage: FsUsageFn,
}

impl ReclaimConfig {
    /// Read the `MAREKVS_RECLAIM_*` knobs. An unparsable value refuses to
    /// start: a typo here would otherwise silently pick the other behaviour.
    pub fn from_env() -> anyhow::Result<ReclaimConfig> {
        let mode = match std::env::var("MAREKVS_RECLAIM_MODE") {
            Ok(v) => ReclaimMode::parse(&v)?,
            Err(_) => ReclaimMode::Excise,
        };
        let low = super::disk_water_marks().1;
        let pressure = super::env_u64_strict("MAREKVS_RECLAIM_PRESSURE_PCT", low as u64)?;
        anyhow::ensure!(
            pressure <= 100,
            "MAREKVS_RECLAIM_PRESSURE_PCT must be 0..=100 (got {pressure})"
        );
        let min_dead_pct = super::env_u64_strict("MAREKVS_RECLAIM_MIN_DEAD_PCT", 10)?;
        anyhow::ensure!(
            min_dead_pct <= 100,
            "MAREKVS_RECLAIM_MIN_DEAD_PCT must be 0..=100 (got {min_dead_pct})"
        );
        let chunk_bytes = super::env_u64_strict("MAREKVS_RECLAIM_CHUNK_BYTES", 1 << 30)?;
        anyhow::ensure!(chunk_bytes > 0, "MAREKVS_RECLAIM_CHUNK_BYTES must be > 0");
        Ok(ReclaimConfig {
            mode,
            min_dead_pct,
            pressure_pct: pressure as u8,
            chunk_bytes,
            min_free_bytes: super::env_u64_strict("MAREKVS_RECLAIM_MIN_FREE_MB", 512)? << 20,
            debt_pause_bytes: super::env_u64_strict("MAREKVS_RECLAIM_DEBT_PAUSE_BYTES", 1 << 30)?,
            debt_max_wait: Duration::from_secs(super::env_u64_strict(
                "MAREKVS_RECLAIM_DEBT_MAX_WAIT_SECS",
                600,
            )?),
            retry: Duration::from_secs(super::env_u64_strict("MAREKVS_RECLAIM_RETRY_SECS", 300)?),
            fs_usage: super::fs_usage,
        })
    }
}

impl Default for ReclaimConfig {
    fn default() -> Self {
        ReclaimConfig {
            mode: ReclaimMode::Excise,
            min_dead_pct: 10,
            pressure_pct: 85,
            chunk_bytes: 1 << 30,
            min_free_bytes: 512 << 20,
            debt_pause_bytes: 1 << 30,
            debt_max_wait: Duration::from_secs(600),
            retry: Duration::from_secs(300),
            fs_usage: super::fs_usage,
        }
    }
}

// ---------------------------------------------------------------------------
// planner (pure)
// ---------------------------------------------------------------------------

/// A partition-aligned slice of the keyspace: partitions `[lo, hi)`. `lo == 0`
/// is unbounded below and `hi == PID_END` unbounded above, so keys outside
/// the partition space (there should be none) are still covered.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Chunk {
    pub lo: u16,
    pub hi: u32,
    /// Bottom-level bytes the planner attributed to the chunk.
    pub bytes: u64,
}

impl Chunk {
    fn lo_key(&self) -> Option<[u8; 2]> {
        (self.lo != 0).then(|| self.lo.to_be_bytes())
    }
    fn hi_key(&self) -> Option<[u8; 2]> {
        (self.hi < PID_END).then(|| (self.hi as u16).to_be_bytes())
    }

    /// `compact_range` bounds. Internal keys lead with the pid big-endian, so
    /// the two-byte key `[pid]` sorts at or below every key of that pid.
    pub fn bounds(&self) -> (Bound<Vec<u8>>, Bound<Vec<u8>>) {
        (
            match self.lo_key() {
                Some(k) => Bound::Included(k.to_vec()),
                None => Bound::Unbounded,
            },
            match self.hi_key() {
                Some(k) => Bound::Excluded(k.to_vec()),
                None => Bound::Unbounded,
            },
        )
    }

    /// Whether the key interval `[start, end]` (`end_exclusive` selects
    /// `[start, end)`) intersects this chunk.
    fn intersects(&self, start: &[u8], end: &[u8], end_exclusive: bool) -> bool {
        let below_hi = match self.hi_key() {
            Some(h) => start < &h[..],
            None => true,
        };
        let above_lo = match self.lo_key() {
            Some(l) => {
                if end_exclusive {
                    end > &l[..]
                } else {
                    end >= &l[..]
                }
            }
            None => true,
        };
        below_hi && above_lo
    }

    fn holds_table(&self, t: &SstMeta) -> bool {
        let (lo, hi) = point_or_fragment_span(t);
        self.intersects(lo, hi, false)
    }
}

/// The partition a key belongs to. Keys shorter than the two-byte prefix
/// (none are written) sort at the start of the partition their bytes name.
pub fn pid_of_key(key: &[u8]) -> u16 {
    match key {
        [a, b, ..] => u16::from_be_bytes([*a, *b]),
        [a] => u16::from_be_bytes([*a, 0]),
        [] => 0,
    }
}

fn table_bytes(t: &SstMeta) -> u64 {
    t.klog_size + t.vlog_size
}

/// A table's whole span: its point keys and its fragments, which may reach
/// beyond them (`SstMeta::range_min_key` docs).
fn point_or_fragment_span(t: &SstMeta) -> (&[u8], &[u8]) {
    let mut lo = t.min_key.as_slice();
    let mut hi = t.max_key.as_slice();
    if let Some(r) = t.range_min_key.as_deref() {
        lo = lo.min(r);
    }
    if let Some(r) = t.range_max_key.as_deref() {
        hi = hi.max(r);
    }
    (lo, hi)
}

/// Deepest non-empty level.
fn bottom_level(levels: &[Vec<SstMeta>]) -> Option<usize> {
    levels.iter().rposition(|l| !l.is_empty())
}

/// Cut partitions `[lo, hi)` into chunks of roughly `chunk_bytes` of
/// bottom-level data each, closing a chunk only at a partition boundary.
///
/// Walks the bottom level in key order. A table straddling a boundary is
/// attributed to the chunk it starts in (and is rewritten by both, which is
/// the price of partition alignment). A partition larger than `chunk_bytes`
/// becomes a chunk of its own. With nothing below L0 the whole range is one
/// chunk; with nothing at all there are no chunks.
pub fn plan_chunks(levels: &[Vec<SstMeta>], chunk_bytes: u64, lo: u16, hi: u32) -> Vec<Chunk> {
    let hi = hi.min(PID_END);
    if (lo as u32) >= hi {
        return Vec::new();
    }
    let Some(bottom) = bottom_level(levels) else {
        return Vec::new();
    };
    if bottom == 0 {
        let bytes = levels[0].iter().map(table_bytes).sum();
        return vec![Chunk { lo, hi, bytes }];
    }
    let chunk_bytes = chunk_bytes.max(1);
    let mut chunks: Vec<Chunk> = Vec::new();
    let mut cur_lo = lo as u32;
    let mut acc = 0u64;
    for t in &levels[bottom] {
        let t_lo = pid_of_key(&t.min_key) as u32;
        let t_hi = pid_of_key(&t.max_key) as u32;
        if t_hi < lo as u32 {
            continue;
        }
        if t_lo >= hi {
            break;
        }
        if t_hi < cur_lo {
            // Wholly inside the chunk just closed (one partition spread over
            // several tables): it is compacted with that chunk.
            if let Some(last) = chunks.last_mut() {
                last.bytes += table_bytes(t);
            }
            continue;
        }
        acc += table_bytes(t);
        if acc >= chunk_bytes {
            let boundary = t_hi + 1;
            if boundary < hi {
                chunks.push(Chunk {
                    lo: cur_lo as u16,
                    hi: boundary,
                    bytes: acc,
                });
                cur_lo = boundary;
                acc = 0;
            }
        }
    }
    if cur_lo < hi {
        if acc == 0 {
            if let Some(last) = chunks.last_mut() {
                // Nothing on disk past the last boundary: widen the last
                // chunk rather than add an empty one.
                last.hi = hi;
                return chunks;
            }
        }
        chunks.push(Chunk {
            lo: cur_lo as u16,
            hi,
            bytes: acc,
        });
    }
    chunks
}

/// Tables carrying range fragments, at any level.
pub fn dirty_tables(levels: &[Vec<SstMeta>]) -> usize {
    levels
        .iter()
        .flatten()
        .filter(|t| t.range_count > 0)
        .count()
}

/// The chunks some table's range fragments intersect: the ones where a
/// compaction can actually drop masked records.
pub fn dirty_chunks(levels: &[Vec<SstMeta>], chunks: &[Chunk]) -> Vec<Chunk> {
    let spans: Vec<(&[u8], &[u8])> = levels
        .iter()
        .flatten()
        .filter(|t| t.range_count > 0)
        .map(|t| {
            (
                t.range_min_key.as_deref().unwrap_or(&t.min_key),
                t.range_max_key.as_deref().unwrap_or(&t.max_key),
            )
        })
        .collect();
    chunks
        .iter()
        .filter(|c| spans.iter().any(|(s, e)| c.intersects(s, e, true)))
        .copied()
        .collect()
}

/// Upper estimate of the largest single compaction job `compact_range` runs
/// over `chunk`, i.e. the most temporary space it needs at once (each job
/// writes all its outputs before retiring its inputs, and output never
/// exceeds input).
///
/// Mirrors `compact_range_locked`. Each push `L -> L+1` takes the level's
/// tables whose span (points **and fragments**) reaches into the chunk — for
/// L0 the whole level, since flushed files overlap nearly every partition —
/// plus every `L+1` table overlapping the sources' **whole** key span
/// (`gather_target`). The fragment span is what matters after a scattered
/// purge: one flushed table carries fragments from the lowest to the highest
/// purged partition, so the first push of the first chunk pulls in nearly the
/// entire next level, whatever the chunk bounds. The push's in-chunk output
/// is the next level's source; the bottom is then rewritten in place for the
/// in-chunk tables no push touched.
pub fn estimate_peak_bytes(levels: &[Vec<SstMeta>], chunk: &Chunk) -> u64 {
    let Some(bottom) = bottom_level(levels) else {
        return 0;
    };
    let l0: u64 = levels[0].iter().map(table_bytes).sum();
    if bottom == 0 {
        // A one-level family: the whole of L0 moves to a new L1.
        return l0;
    }
    type Span = (Vec<u8>, Vec<u8>);
    let widen = |acc: &mut Option<Span>, t: &SstMeta| {
        let (lo, hi) = point_or_fragment_span(t);
        match acc {
            None => *acc = Some((lo.to_vec(), hi.to_vec())),
            Some((a, b)) => {
                if lo < a.as_slice() {
                    *a = lo.to_vec();
                }
                if hi > b.as_slice() {
                    *b = hi.to_vec();
                }
            }
        }
    };
    let overlaps = |t: &SstMeta, span: &Span| {
        let (lo, hi) = point_or_fragment_span(t);
        lo <= span.1.as_slice() && hi >= span.0.as_slice()
    };
    let mut peak = 0u64;
    // Source of the next push: bytes, and the key span gather_target sees.
    let mut src_bytes = 0u64;
    let mut src_span: Option<Span> = None;
    // Ids of bottom tables some push rewrote (the bottom pass skips them).
    let mut pushed_into_bottom: Vec<u64> = Vec::new();
    if l0 > 0 {
        src_bytes = l0;
        for t in &levels[0] {
            widen(&mut src_span, t);
        }
    }
    for level in 0..bottom {
        if level > 0 {
            // In-chunk tables already at this level join what was pushed in.
            for t in levels[level].iter().filter(|t| chunk.holds_table(t)) {
                if src_span
                    .as_ref()
                    .is_none_or(|s| !overlaps(t, s) || src_bytes == 0)
                {
                    src_bytes += table_bytes(t);
                }
                widen(&mut src_span, t);
            }
        }
        let Some(span) = src_span.clone() else {
            continue;
        };
        if src_bytes == 0 {
            continue;
        }
        let next = &levels[level + 1];
        let targets: Vec<&SstMeta> = next.iter().filter(|t| overlaps(t, &span)).collect();
        let tgt: u64 = targets.iter().map(|t| table_bytes(t)).sum();
        peak = peak.max(src_bytes + tgt);
        if level + 1 == bottom {
            pushed_into_bottom.extend(targets.iter().map(|t| t.id));
            break;
        }
        if tgt == 0 {
            // Nothing to merge with: the output is the source moved down a
            // level, span and all (a fragment-only table stays as wide).
            continue;
        }
        // What travels on is the push's output that lies in the chunk: the
        // in-chunk targets, plus the chunk's share of the source. Outputs are
        // cut along the targets, so their spans are the targets' intervals.
        let tgt_in: u64 = targets
            .iter()
            .filter(|t| chunk.holds_table(t))
            .map(|t| table_bytes(t))
            .sum();
        let share = ((src_bytes as u128 * tgt_in as u128) / tgt as u128) as u64;
        src_bytes = share + tgt_in;
        src_span = None;
        for t in targets.iter().filter(|t| chunk.holds_table(t)) {
            widen(&mut src_span, t);
        }
        if src_span.is_none() && src_bytes > 0 {
            // Output with no in-chunk target table: it spans the chunk.
            let lo = chunk.lo_key().map(|k| k.to_vec()).unwrap_or_default();
            let hi = chunk
                .hi_key()
                .map(|k| k.to_vec())
                .unwrap_or_else(|| vec![0xFF; 3]);
            src_span = Some((lo, hi));
        }
    }
    let bottom_rewrite: u64 = levels[bottom]
        .iter()
        .filter(|t| chunk.holds_table(t) && !pushed_into_bottom.contains(&t.id))
        .map(table_bytes)
        .sum();
    peak.max(bottom_rewrite)
}

/// Dead bytes a batch of purges left behind, assuming equal-sized partitions:
/// `purged x total / partitions_with_data`. Crude, and only ever a trigger.
pub fn dead_bytes_estimate(purged: u64, total_bytes: u64, partitions_with_data: u64) -> u64 {
    if purged == 0 || total_bytes == 0 {
        return 0;
    }
    let denom = partitions_with_data.max(purged);
    ((purged as u128 * total_bytes as u128) / denom as u128) as u64
}

// ---------------------------------------------------------------------------
// requests, status, stats
// ---------------------------------------------------------------------------

/// What asked for a cycle.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Trigger {
    /// A cold-purge sweep that purged at least one partition.
    Purge,
    /// Seed verification dropped unowned partitions.
    Seed,
    /// Disk usage at or above `MAREKVS_RECLAIM_PRESSURE_PCT`.
    Pressure,
    /// `DEBUG RECLAIM RUN`.
    Operator,
}

impl Trigger {
    fn as_str(self) -> &'static str {
        match self {
            Trigger::Purge => "purge",
            Trigger::Seed => "seed",
            Trigger::Pressure => "pressure",
            Trigger::Operator => "operator",
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub struct ReclaimRequest {
    pub trigger: Trigger,
    /// Partitions purged since the last request.
    pub purged: u64,
    /// Partitions still holding live data as of the sweep (purged ones read
    /// as empty), for the dead-bytes estimate, whose denominator adds the
    /// purged-but-unreclaimed partitions back. `None` keeps the last value.
    pub partitions_with_data: Option<u64>,
}

impl ReclaimRequest {
    pub fn operator() -> ReclaimRequest {
        ReclaimRequest {
            trigger: Trigger::Operator,
            purged: 0,
            partitions_with_data: None,
        }
    }
}

/// An operator-requested sweep, queued in order and never collapsed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Sweep {
    /// `DEBUG RECLAIM RANGE lo hi`: partitions `[lo, hi]`, dirty or not.
    Range { lo: u16, hi: u16 },
    /// `DEBUG RECLAIM ALL [FORCE]`: the whole `data` keyspace, then `meta`.
    All { force: bool },
}

const MAX_QUEUED_SWEEPS: usize = 16;

/// Points below `pressure_pct` usage must fall before the pressure trigger
/// re-arms.
pub const PRESSURE_REARM_PCT: u8 = 2;

/// Minimum spacing of two pressure requests caused by threshold crossings.
pub const PRESSURE_MIN_SPACING: Duration = Duration::from_secs(60);

#[derive(Debug, Default, Clone, Copy)]
struct PendingCycle {
    waive_threshold: bool,
    pressure: bool,
    trigger: Option<Trigger>,
}

#[derive(Default)]
struct Queue {
    cycle: Option<PendingCycle>,
    sweeps: VecDeque<Sweep>,
}

/// Worker state, also `marekvs_reclaim_state`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum State {
    Idle = 0,
    Flushing = 1,
    Excising = 2,
    Compacting = 3,
}

impl State {
    fn from_u8(v: u8) -> State {
        match v {
            1 => State::Flushing,
            2 => State::Excising,
            3 => State::Compacting,
            _ => State::Idle,
        }
    }
    pub fn as_str(self) -> &'static str {
        match self {
            State::Idle => "idle",
            State::Flushing => "flushing",
            State::Excising => "excising",
            State::Compacting => "compacting",
        }
    }
}

/// Monotonic counters (since process start) and gauges, kept as plain atomics
/// because the worker sits below `Metrics`; `engine_stats` mirrors them.
#[derive(Default)]
pub struct ReclaimStats {
    pub state: AtomicU8,
    pub dirty_tables: AtomicU64,
    pub pending_partitions: AtomicU64,
    pub cycles_total: AtomicU64,
    pub flushes_total: AtomicU64,
    pub excised_tables_total: AtomicU64,
    pub chunks_total: AtomicU64,
    pub chunk_micros_total: AtomicU64,
    pub freed_bytes_total: AtomicU64,
    pub deferred_space_total: AtomicU64,
    pub deferred_debt_micros_total: AtomicU64,
    pub deferred_backup_total: AtomicU64,
    pub failures_total: AtomicU64,
}

/// What the last finished cycle or sweep did.
#[derive(Debug, Clone, Default)]
pub struct CycleReport {
    pub kind: String,
    pub duration: Duration,
    pub flushed: bool,
    pub excised_tables: usize,
    pub chunks_planned: usize,
    pub chunks_done: usize,
    pub freed_bytes: u64,
    pub dead_estimate: u64,
    /// Why compaction did not run (or stopped early), when it did not.
    pub compaction_skipped: Option<&'static str>,
}

#[derive(Debug, Clone, Default)]
struct Detail {
    current_chunk: Option<Chunk>,
    chunks_planned: usize,
    chunks_done: usize,
    last: Option<CycleReport>,
    last_error: Option<String>,
}

/// Snapshot for `DEBUG RECLAIM STATUS`.
#[derive(Debug, Clone)]
pub struct ReclaimStatus {
    pub mode: ReclaimMode,
    pub state: State,
    pub current_chunk: Option<Chunk>,
    pub chunks_planned: usize,
    pub chunks_done: usize,
    pub dirty_tables: u64,
    pub pending_partitions: u64,
    pub queued_sweeps: usize,
    pub cycle_pending: bool,
    pub cycles_total: u64,
    pub last: Option<CycleReport>,
    pub last_error: Option<String>,
    pub deferred_space_total: u64,
    pub deferred_debt_seconds_total: f64,
    pub deferred_backup_total: u64,
    pub failures_total: u64,
}

impl ReclaimStatus {
    /// Flat `(name, value)` pairs, in a stable order.
    pub fn fields(&self) -> Vec<(&'static str, String)> {
        let chunk = |c: &Option<Chunk>| match c {
            Some(c) => format!("{}-{}", c.lo, c.hi.saturating_sub(1)),
            None => String::new(),
        };
        let last = self.last.clone().unwrap_or_default();
        vec![
            ("mode", self.mode.as_str().to_string()),
            ("state", self.state.as_str().to_string()),
            ("current_chunk", chunk(&self.current_chunk)),
            ("chunks_done", self.chunks_done.to_string()),
            ("chunks_planned", self.chunks_planned.to_string()),
            ("dirty_tables", self.dirty_tables.to_string()),
            ("pending_partitions", self.pending_partitions.to_string()),
            ("cycle_pending", u8::from(self.cycle_pending).to_string()),
            ("queued_sweeps", self.queued_sweeps.to_string()),
            ("cycles_total", self.cycles_total.to_string()),
            ("last_kind", last.kind.clone()),
            ("last_duration_ms", last.duration.as_millis().to_string()),
            ("last_excised_tables", last.excised_tables.to_string()),
            ("last_chunks_done", last.chunks_done.to_string()),
            ("last_freed_bytes", last.freed_bytes.to_string()),
            ("last_dead_estimate_bytes", last.dead_estimate.to_string()),
            (
                "last_compaction_skipped",
                last.compaction_skipped.unwrap_or("").to_string(),
            ),
            ("last_error", self.last_error.clone().unwrap_or_default()),
            (
                "deferred_space_total",
                self.deferred_space_total.to_string(),
            ),
            (
                "deferred_debt_seconds_total",
                format!("{:.3}", self.deferred_debt_seconds_total),
            ),
            (
                "deferred_backup_total",
                self.deferred_backup_total.to_string(),
            ),
            ("failures_total", self.failures_total.to_string()),
        ]
    }
}

// ---------------------------------------------------------------------------
// worker
// ---------------------------------------------------------------------------

#[derive(Default)]
struct CallState {
    in_call: bool,
}

struct Shared {
    db: DB,
    data: Arc<ColumnFamily>,
    meta: Arc<ColumnFamily>,
    data_dir: PathBuf,
    cfg: Mutex<ReclaimConfig>,
    queue: Mutex<Queue>,
    queue_cv: Condvar,
    stop: AtomicBool,
    call: Mutex<CallState>,
    call_cv: Condvar,
    stats: ReclaimStats,
    detail: Mutex<Detail>,
    /// Last known count of partitions holding live data, for the dead-bytes
    /// estimate.
    partitions_with_data: AtomicU64,
    /// Disk-pressure trigger state: `(above, last request)`.
    pressure: Mutex<(bool, Option<Instant>)>,
    /// Read views: excise skips every table a live pin older than the range
    /// delete can still see, so it first lets such views drop.
    views: Arc<super::read_view::ViewRegistry>,
}

/// Longest an excise waits for older read views to drop. Views are
/// milliseconds to seconds long; past this the excise runs anyway and the
/// tables it could not take wait for the next cycle.
const EXCISE_VIEW_WAIT: Duration = Duration::from_secs(5);

/// Resets `in_call` even when the engine call panics, so a shutdown never
/// waits on a call that is no longer running.
struct CallGuard<'a>(&'a Shared);

impl Drop for CallGuard<'_> {
    fn drop(&mut self) {
        self.0.call.lock().in_call = false;
        self.0.call_cv.notify_all();
    }
}

impl Shared {
    /// Run one engine call unless a stop was requested. The stop flag is read
    /// under the same lock that marks the call in flight, so once
    /// [`Reclaimer::stop_and_wait`] has returned `true` no call can start.
    fn call<T>(&self, f: impl FnOnce() -> T) -> Option<T> {
        {
            let mut c = self.call.lock();
            if self.stop.load(Ordering::SeqCst) {
                return None;
            }
            c.in_call = true;
        }
        let _guard = CallGuard(self);
        Some(f())
    }

    fn stopping(&self) -> bool {
        self.stop.load(Ordering::SeqCst)
    }

    fn set_state(&self, s: State) {
        self.stats.state.store(s as u8, Ordering::Relaxed);
    }

    fn data_bytes(&self) -> u64 {
        self.data.stats().levels.iter().map(|(_, b)| *b).sum()
    }

    fn fail(&self, what: &str, e: impl std::fmt::Debug) {
        self.stats.failures_total.fetch_add(1, Ordering::Relaxed);
        let msg = format!("{what}: {e:?}");
        tracing::warn!(error = %msg, "reclaim step failed");
        self.detail.lock().last_error = Some(msg);
    }

    /// Step 1: make range tombstones durable. Skipped when no memtable holds
    /// a range span — a flush then would only cut the memtable short — unless
    /// `always` (an operator sweep: `compact_range` never sees the memtable,
    /// so records still in it would be left out of the sweep).
    fn flush(&self, report: &mut CycleReport, always: bool) -> bool {
        if !always && self.db.stats().range_memtable_spans == 0 {
            return true;
        }
        self.set_state(State::Flushing);
        match self.call(|| self.db.flush_memtable(&self.data)) {
            None => false,
            Some(Ok(())) => {
                self.stats.flushes_total.fetch_add(1, Ordering::Relaxed);
                report.flushed = true;
                true
            }
            Some(Err(e)) => {
                self.fail("flush", e);
                true
            }
        }
    }

    /// Step 2 / 6: unlink wholly covered tables by catalog edit.
    fn excise(&self, report: &mut CycleReport) -> bool {
        self.set_state(State::Excising);
        // A view pinned before now may predate a range delete this excise is
        // meant to apply, and ondaDB excises nothing a live pin can see.
        // Views pinned from here on are newer than every purge so far.
        if !self
            .views
            .wait_pinned_before(Instant::now(), EXCISE_VIEW_WAIT, || {
                self.stop.load(Ordering::SeqCst)
            })
        {
            tracing::info!("excise: an older read view is still alive; excising what it allows");
        }
        match self.call(|| self.db.excise_covered(&self.data)) {
            None => false,
            Some(Ok(n)) => {
                report.excised_tables += n;
                self.stats
                    .excised_tables_total
                    .fetch_add(n as u64, Ordering::Relaxed);
                true
            }
            Some(Err(e)) => {
                self.fail("excise", e);
                true
            }
        }
    }

    fn refresh_dirty(&self) -> (Vec<Vec<SstMeta>>, usize) {
        let levels = self.data.table_metadata();
        let dirty = dirty_tables(&levels);
        self.stats
            .dirty_tables
            .store(dirty as u64, Ordering::Relaxed);
        (levels, dirty)
    }

    /// Step 5: `compact_range` chunk by chunk. Returns why it stopped early.
    fn compact_chunks(
        &self,
        cfg: &ReclaimConfig,
        chunks: Vec<Chunk>,
        force: bool,
        report: &mut CycleReport,
    ) -> Option<&'static str> {
        {
            let mut d = self.detail.lock();
            d.chunks_planned = chunks.len();
            d.chunks_done = 0;
        }
        report.chunks_planned = chunks.len();
        for chunk in chunks {
            if self.stopping() {
                return Some("shutdown");
            }
            // A backup holds ondaDB's deletion pause for its whole upload:
            // a chunk's retired inputs would stay on disk next to its
            // output, so compacting now only raises usage.
            if !force && self.db.stats().deletions_paused > 0 {
                self.stats
                    .deferred_backup_total
                    .fetch_add(1, Ordering::Relaxed);
                return Some("backup");
            }
            if !force {
                // Re-read per chunk: the previous chunk changed the levels.
                let levels = self.data.table_metadata();
                let need = estimate_peak_bytes(&levels, &chunk);
                if let Some((_, avail)) = (cfg.fs_usage)(&self.data_dir) {
                    if avail < need.saturating_add(cfg.min_free_bytes) {
                        self.stats
                            .deferred_space_total
                            .fetch_add(1, Ordering::Relaxed);
                        tracing::warn!(
                            chunk_lo = chunk.lo,
                            chunk_hi = chunk.hi,
                            estimated_temp_bytes = need,
                            avail_bytes = avail,
                            min_free_bytes = cfg.min_free_bytes,
                            "reclaim: not enough free space for the next chunk; compaction deferred"
                        );
                        return Some("space");
                    }
                }
                if !self.debt_gate(cfg) {
                    return Some(if self.stopping() { "shutdown" } else { "debt" });
                }
            }
            self.detail.lock().current_chunk = Some(chunk);
            self.set_state(State::Compacting);
            let (lo, hi) = chunk.bounds();
            let started = Instant::now();
            let res = self.call(|| {
                self.db
                    .compact_range(&self.data, bound_ref(&lo), bound_ref(&hi))
            });
            let took = started.elapsed();
            self.detail.lock().current_chunk = None;
            match res {
                None => return Some("shutdown"),
                Some(Ok(())) => {
                    self.stats
                        .chunk_micros_total
                        .fetch_add(took.as_micros() as u64, Ordering::Relaxed);
                    self.stats.chunks_total.fetch_add(1, Ordering::Relaxed);
                    report.chunks_done += 1;
                    self.detail.lock().chunks_done += 1;
                    tracing::debug!(
                        chunk_lo = chunk.lo,
                        chunk_hi = chunk.hi,
                        bytes = chunk.bytes,
                        took_ms = took.as_millis() as u64,
                        "reclaim: chunk compacted"
                    );
                }
                Some(Err(e)) => {
                    self.fail("compact_range", e);
                    return Some("error");
                }
            }
        }
        None
    }

    /// Wait while compaction debt is above the pause threshold, so background
    /// compaction gets the family's range lock between chunks. `false` when
    /// the wait was abandoned (shutdown, or longer than `debt_max_wait`).
    fn debt_gate(&self, cfg: &ReclaimConfig) -> bool {
        if cfg.debt_pause_bytes == 0 {
            return true;
        }
        let started = Instant::now();
        let mut ok = true;
        while self.data.stats().compaction_debt > cfg.debt_pause_bytes {
            if self.stopping() || started.elapsed() >= cfg.debt_max_wait {
                ok = false;
                break;
            }
            self.sleep(Duration::from_millis(250));
        }
        let waited = started.elapsed();
        if waited >= Duration::from_millis(1) {
            self.stats
                .deferred_debt_micros_total
                .fetch_add(waited.as_micros() as u64, Ordering::Relaxed);
        }
        ok
    }

    /// Sleep that a stop request cuts short.
    fn sleep(&self, d: Duration) {
        let mut q = self.queue.lock();
        if !self.stopping() {
            self.queue_cv.wait_for(&mut q, d);
        }
    }

    fn run_cycle(&self, req: PendingCycle) -> CycleReport {
        let cfg = self.cfg.lock().clone();
        let started = Instant::now();
        let mut report = CycleReport {
            kind: format!("cycle:{}", req.trigger.map(Trigger::as_str).unwrap_or("?")),
            ..CycleReport::default()
        };
        let operator = req.trigger == Some(Trigger::Operator);
        let before = self.data_bytes();
        if cfg.mode == ReclaimMode::Off && !operator {
            report.compaction_skipped = Some("mode");
            return self.finish(report, before, started);
        }
        if !self.flush(&mut report, false) || !self.excise(&mut report) {
            report.compaction_skipped = Some("shutdown");
            return self.finish(report, before, started);
        }
        let (levels, dirty) = self.refresh_dirty();
        let total = self.data_bytes();
        let pending = self.stats.pending_partitions.load(Ordering::Relaxed);
        report.dead_estimate = dead_bytes_estimate(
            pending,
            total,
            self.partitions_with_data
                .load(Ordering::Relaxed)
                .saturating_add(pending),
        );
        let worth = report.dead_estimate.saturating_mul(100)
            >= cfg.min_dead_pct.saturating_mul(total)
            && report.dead_estimate > 0;
        let compact = if cfg.mode != ReclaimMode::Compact {
            report.compaction_skipped = Some("mode");
            false
        } else if dirty == 0 {
            report.compaction_skipped = Some("clean");
            false
        } else if req.waive_threshold || worth || (req.pressure && (dirty > 0 || pending > 0)) {
            true
        } else {
            report.compaction_skipped = Some("threshold");
            false
        };
        if compact {
            let chunks = dirty_chunks(&levels, &plan_chunks(&levels, cfg.chunk_bytes, 0, PID_END));
            report.compaction_skipped = self.compact_chunks(&cfg, chunks, false, &mut report);
            self.excise(&mut report);
        }
        self.finish(report, before, started)
    }

    fn run_sweep(&self, sweep: Sweep) -> CycleReport {
        let cfg = self.cfg.lock().clone();
        let started = Instant::now();
        let (lo, hi, force, all) = match sweep {
            Sweep::Range { lo, hi } => (lo, hi as u32 + 1, false, false),
            Sweep::All { force } => (0, PID_END, force, true),
        };
        let mut report = CycleReport {
            kind: if all {
                format!("all{}", if force { ":force" } else { "" })
            } else {
                format!("range:{lo}-{}", hi - 1)
            },
            ..CycleReport::default()
        };
        let before = self.data_bytes();
        if !self.flush(&mut report, true) || !self.excise(&mut report) {
            report.compaction_skipped = Some("shutdown");
            return self.finish(report, before, started);
        }
        let levels = self.data.table_metadata();
        let chunks = plan_chunks(&levels, cfg.chunk_bytes, lo, hi);
        report.compaction_skipped = self.compact_chunks(&cfg, chunks, force, &mut report);
        if all && report.compaction_skipped.is_none() {
            self.set_state(State::Compacting);
            if let Some(Err(e)) = self.call(|| self.db.purge_column_family(&self.meta)) {
                self.fail("purge_column_family(meta)", e);
            }
        }
        self.excise(&mut report);
        self.finish(report, before, started)
    }

    fn finish(&self, mut report: CycleReport, before: u64, started: Instant) -> CycleReport {
        self.set_state(State::Idle);
        let (_, dirty) = self.refresh_dirty();
        if dirty == 0 {
            // Nothing left that a compaction could still reclaim.
            self.stats.pending_partitions.store(0, Ordering::Relaxed);
        }
        report.freed_bytes = before.saturating_sub(self.data_bytes());
        report.duration = started.elapsed();
        self.stats
            .freed_bytes_total
            .fetch_add(report.freed_bytes, Ordering::Relaxed);
        self.stats.cycles_total.fetch_add(1, Ordering::Relaxed);
        tracing::info!(
            kind = %report.kind,
            duration_ms = report.duration.as_millis() as u64,
            flushed = report.flushed,
            excised_tables = report.excised_tables,
            chunks_planned = report.chunks_planned,
            chunks_done = report.chunks_done,
            freed_bytes = report.freed_bytes,
            dead_estimate_bytes = report.dead_estimate,
            dirty_tables = dirty,
            compaction_skipped = report.compaction_skipped.unwrap_or(""),
            "reclaim cycle finished"
        );
        let mut d = self.detail.lock();
        d.last = Some(report.clone());
        report
    }

    fn worker(self: Arc<Self>) {
        // Seed the dirty-table gauge from the catalog: it survives restarts.
        self.refresh_dirty();
        loop {
            enum Job {
                Cycle(PendingCycle),
                Sweep(Sweep),
            }
            let job = {
                let mut q = self.queue.lock();
                loop {
                    if self.stopping() {
                        return;
                    }
                    if let Some(c) = q.cycle.take() {
                        break Job::Cycle(c);
                    }
                    if let Some(s) = q.sweeps.pop_front() {
                        break Job::Sweep(s);
                    }
                    self.queue_cv.wait_for(&mut q, Duration::from_secs(5));
                }
            };
            let caught = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| match job {
                Job::Cycle(c) => {
                    self.run_cycle(c);
                }
                Job::Sweep(s) => {
                    self.run_sweep(s);
                }
            }));
            if caught.is_err() {
                self.set_state(State::Idle);
                self.fail("cycle", "panicked");
            }
        }
    }
}

fn bound_ref(b: &Bound<Vec<u8>>) -> Bound<&[u8]> {
    match b {
        Bound::Included(v) => Bound::Included(v.as_slice()),
        Bound::Excluded(v) => Bound::Excluded(v.as_slice()),
        Bound::Unbounded => Bound::Unbounded,
    }
}

/// Handle to the reclaim worker; owned by [`super::Store`].
pub struct Reclaimer {
    shared: Arc<Shared>,
    handle: Mutex<Option<std::thread::JoinHandle<()>>>,
}

impl Reclaimer {
    pub(crate) fn start(
        db: DB,
        data: Arc<ColumnFamily>,
        meta: Arc<ColumnFamily>,
        data_dir: PathBuf,
        cfg: ReclaimConfig,
        views: Arc<super::read_view::ViewRegistry>,
    ) -> anyhow::Result<Reclaimer> {
        tracing::info!(
            mode = cfg.mode.as_str(),
            min_dead_pct = cfg.min_dead_pct,
            pressure_pct = cfg.pressure_pct,
            chunk_bytes = cfg.chunk_bytes,
            min_free_bytes = cfg.min_free_bytes,
            debt_pause_bytes = cfg.debt_pause_bytes,
            retry_secs = cfg.retry.as_secs(),
            "reclaim worker"
        );
        let shared = Arc::new(Shared {
            db,
            data,
            meta,
            data_dir,
            cfg: Mutex::new(cfg),
            queue: Mutex::new(Queue::default()),
            queue_cv: Condvar::new(),
            stop: AtomicBool::new(false),
            call: Mutex::new(CallState::default()),
            call_cv: Condvar::new(),
            stats: ReclaimStats::default(),
            detail: Mutex::new(Detail::default()),
            partitions_with_data: AtomicU64::new(PARTITIONS as u64),
            pressure: Mutex::new((false, None)),
            views,
        });
        let worker = shared.clone();
        let handle = std::thread::Builder::new()
            .name("marekvs-reclaim".into())
            .spawn(move || worker.worker())?;
        Ok(Reclaimer {
            shared,
            handle: Mutex::new(Some(handle)),
        })
    }

    pub fn mode(&self) -> ReclaimMode {
        self.shared.cfg.lock().mode
    }

    /// Change the configuration at runtime (tests, and nothing else today).
    pub fn configure(&self, f: impl FnOnce(&mut ReclaimConfig)) {
        f(&mut self.shared.cfg.lock());
    }

    pub fn stats(&self) -> &ReclaimStats {
        &self.shared.stats
    }

    /// Queue a cycle. Collapses into a cycle already pending.
    pub fn request(&self, req: ReclaimRequest) {
        let s = &self.shared;
        if req.purged > 0 {
            s.stats
                .pending_partitions
                .fetch_add(req.purged, Ordering::Relaxed);
        }
        if let Some(n) = req.partitions_with_data {
            s.partitions_with_data.store(n, Ordering::Relaxed);
        }
        let mut q = s.queue.lock();
        let c = q.cycle.get_or_insert_with(PendingCycle::default);
        c.waive_threshold |= req.trigger == Trigger::Operator;
        c.pressure |= req.trigger == Trigger::Pressure;
        // An operator request names the cycle, so STATUS shows it ran.
        if c.trigger.is_none() || req.trigger == Trigger::Operator {
            c.trigger = Some(req.trigger);
        }
        s.queue_cv.notify_all();
    }

    /// Queue an operator sweep. `Err` when too many are already queued.
    pub fn request_sweep(&self, sweep: Sweep) -> anyhow::Result<()> {
        let s = &self.shared;
        let mut q = s.queue.lock();
        anyhow::ensure!(
            q.sweeps.len() < MAX_QUEUED_SWEEPS,
            "{} reclaim sweeps already queued",
            q.sweeps.len()
        );
        q.sweeps.push_back(sweep);
        s.queue_cv.notify_all();
        Ok(())
    }

    /// Disk-pressure trigger, fed by the disk guard's 2 s sample. Requests a
    /// cycle when used percent crosses `pressure_pct` upward, and again every
    /// `retry` while it stays above and something is left to reclaim.
    /// Returns whether a request was sent.
    ///
    /// Hysteresis: the trigger re-arms only once usage falls
    /// [`PRESSURE_REARM_PCT`] points below the threshold, and a crossing is
    /// itself spaced at least [`PRESSURE_MIN_SPACING`] (or `retry`, if
    /// shorter) from the last request, so usage hovering at the threshold
    /// does not request a cycle every sample.
    pub fn on_disk_sample(&self, used_pct: u8, now: Instant) -> bool {
        let (pct, retry) = {
            let c = self.shared.cfg.lock();
            (c.pressure_pct, c.retry)
        };
        let mut p = self.shared.pressure.lock();
        if pct == 0 {
            p.0 = false;
            return false;
        }
        if used_pct < pct {
            if used_pct < pct.saturating_sub(PRESSURE_REARM_PCT) {
                p.0 = false;
            }
            return false;
        }
        let since_last =
            |min: Duration| p.1.is_none_or(|t| now.saturating_duration_since(t) >= min);
        let crossed = !p.0 && since_last(PRESSURE_MIN_SPACING.min(retry));
        let due = since_last(retry)
            && (self.shared.stats.dirty_tables.load(Ordering::Relaxed) > 0
                || self.shared.stats.pending_partitions.load(Ordering::Relaxed) > 0);
        if !(crossed || due) {
            // A crossing held back by the spacing stays pending (`p.0`
            // unset), so it fires once the spacing has passed.
            return false;
        }
        p.0 = true;
        p.1 = Some(now);
        drop(p);
        tracing::info!(
            used_pct,
            pressure_pct = pct,
            "disk pressure: requesting a reclaim cycle"
        );
        self.request(ReclaimRequest {
            trigger: Trigger::Pressure,
            purged: 0,
            partitions_with_data: None,
        });
        true
    }

    pub fn status(&self) -> ReclaimStatus {
        let s = &self.shared;
        let d = s.detail.lock().clone();
        let (cycle_pending, queued_sweeps) = {
            let q = s.queue.lock();
            (q.cycle.is_some(), q.sweeps.len())
        };
        let st = &s.stats;
        ReclaimStatus {
            mode: s.cfg.lock().mode,
            state: State::from_u8(st.state.load(Ordering::Relaxed)),
            current_chunk: d.current_chunk,
            chunks_planned: d.chunks_planned,
            chunks_done: d.chunks_done,
            dirty_tables: st.dirty_tables.load(Ordering::Relaxed),
            pending_partitions: st.pending_partitions.load(Ordering::Relaxed),
            queued_sweeps,
            cycle_pending,
            cycles_total: st.cycles_total.load(Ordering::Relaxed),
            last: d.last,
            last_error: d.last_error,
            deferred_space_total: st.deferred_space_total.load(Ordering::Relaxed),
            deferred_debt_seconds_total: st.deferred_debt_micros_total.load(Ordering::Relaxed)
                as f64
                / 1e6,
            deferred_backup_total: st.deferred_backup_total.load(Ordering::Relaxed),
            failures_total: st.failures_total.load(Ordering::Relaxed),
        }
    }

    /// Block until `cycles_total` reaches `n` or `timeout` passes; returns the
    /// last report. For tests and tooling that need a finished cycle.
    pub fn wait_for_cycles(&self, n: u64, timeout: Duration) -> Option<CycleReport> {
        let deadline = Instant::now() + timeout;
        while Instant::now() < deadline {
            if self.shared.stats.cycles_total.load(Ordering::Relaxed) >= n {
                return self.shared.detail.lock().last.clone();
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        None
    }

    /// Whether an engine call is running right now.
    pub fn in_call(&self) -> bool {
        self.shared.call.lock().in_call
    }

    /// Stop the worker: no engine call starts after this returns `true`, and
    /// none is in flight. `false` when the call in flight outlasted `timeout`
    /// (it keeps running; the database must then not be closed).
    pub fn stop_and_wait(&self, timeout: Duration) -> bool {
        let s = &self.shared;
        s.stop.store(true, Ordering::SeqCst);
        {
            let _q = s.queue.lock();
            s.queue_cv.notify_all();
        }
        let deadline = Instant::now() + timeout;
        let mut c = s.call.lock();
        while c.in_call {
            if s.call_cv.wait_until(&mut c, deadline).timed_out() {
                return !c.in_call;
            }
        }
        drop(c);
        // Idle now and will never call again: the thread exits at its next
        // stop check, which is prompt (it only waits on the queue condvar).
        if let Some(h) = self.handle.lock().take() {
            let _ = h.join();
        }
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn t(level: u32, lo: &[u8], hi: &[u8], bytes: u64) -> SstMeta {
        SstMeta {
            level,
            klog_size: bytes,
            min_key: lo.to_vec(),
            max_key: hi.to_vec(),
            ..SstMeta::default()
        }
    }

    fn k(pid: u16, suffix: &[u8]) -> Vec<u8> {
        let mut v = pid.to_be_bytes().to_vec();
        v.extend_from_slice(suffix);
        v
    }

    /// A bottom level (L2) of tables, each one partition `pids[i]..pids[i]`.
    fn bottom_of(pids: &[(u16, u16, u64)]) -> Vec<Vec<SstMeta>> {
        vec![
            vec![],
            vec![],
            pids.iter()
                .map(|&(lo, hi, b)| t(2, &k(lo, b"a"), &k(hi, b"z"), b))
                .collect(),
        ]
    }

    fn assert_tiles(chunks: &[Chunk], lo: u32, hi: u32) {
        assert!(!chunks.is_empty());
        assert_eq!(chunks[0].lo as u32, lo, "{chunks:?}");
        assert_eq!(chunks.last().unwrap().hi, hi, "{chunks:?}");
        for w in chunks.windows(2) {
            assert_eq!(w[0].hi, w[1].lo as u32, "chunks must tile: {chunks:?}");
            assert!((w[0].lo as u32) < w[0].hi);
        }
    }

    #[test]
    fn mode_parsing_rejects_unknown_values() {
        assert_eq!(ReclaimMode::parse("off").unwrap(), ReclaimMode::Off);
        assert_eq!(ReclaimMode::parse(" Excise ").unwrap(), ReclaimMode::Excise);
        assert_eq!(ReclaimMode::parse("").unwrap(), ReclaimMode::Excise);
        assert_eq!(ReclaimMode::parse("COMPACT").unwrap(), ReclaimMode::Compact);
        assert!(ReclaimMode::parse("purge").is_err());
        assert!(ReclaimMode::parse("1").is_err());
    }

    #[test]
    fn chunks_are_partition_aligned_tile_the_keyspace_and_respect_the_target() {
        let levels = bottom_of(&[
            (0, 9, 400),
            (10, 19, 400),
            (20, 29, 400),
            (30, 39, 400),
            (40, 49, 400),
        ]);
        let chunks = plan_chunks(&levels, 800, 0, PID_END);
        assert_tiles(&chunks, 0, PID_END);
        assert_eq!(
            chunks,
            vec![
                Chunk {
                    lo: 0,
                    hi: 20,
                    bytes: 800
                },
                Chunk {
                    lo: 20,
                    hi: 40,
                    bytes: 800
                },
                Chunk {
                    lo: 40,
                    hi: PID_END,
                    bytes: 400
                },
            ]
        );
        assert_eq!(chunks.iter().map(|c| c.bytes).sum::<u64>(), 2000);
    }

    #[test]
    fn a_table_straddling_partitions_closes_the_chunk_after_its_last_pid() {
        // Second table ends inside pid 15, third starts in it.
        let levels = bottom_of(&[(0, 9, 500), (9, 15, 500), (15, 30, 500)]);
        let chunks = plan_chunks(&levels, 1000, 0, PID_END);
        assert_tiles(&chunks, 0, PID_END);
        assert_eq!(
            chunks[0],
            Chunk {
                lo: 0,
                hi: 16,
                bytes: 1000
            }
        );
        // The third table starts in pid 15 (inside the closed chunk) and
        // reaches into the next one: it is attributed to the next chunk, and
        // both chunks' compact_range touch it.
        assert_eq!(chunks[1].lo, 16);
        assert_eq!(chunks.iter().map(|c| c.bytes).sum::<u64>(), 1500);
    }

    #[test]
    fn one_huge_partition_is_a_chunk_of_its_own() {
        // pid 7 spans four tables, each the target size.
        let levels = bottom_of(&[
            (3, 6, 10),
            (7, 7, 100),
            (7, 7, 100),
            (7, 7, 100),
            (7, 7, 100),
            (8, 20, 10),
        ]);
        let chunks = plan_chunks(&levels, 100, 0, PID_END);
        assert_tiles(&chunks, 0, PID_END);
        // Closes after the first pid-7 table at boundary 8; the other three
        // pid-7 tables belong to that chunk too.
        assert_eq!(
            chunks[0],
            Chunk {
                lo: 0,
                hi: 8,
                bytes: 410
            }
        );
        assert_eq!(
            chunks[1],
            Chunk {
                lo: 8,
                hi: PID_END,
                bytes: 10
            }
        );
    }

    #[test]
    fn edges_pid_zero_and_last_pid() {
        let last = (PID_END - 1) as u16;
        let levels = bottom_of(&[(0, 0, 100), (last, last, 100)]);
        let chunks = plan_chunks(&levels, 100, 0, PID_END);
        assert_tiles(&chunks, 0, PID_END);
        assert_eq!(chunks.len(), 2);
        assert_eq!(chunks[0].bounds().0, Bound::Unbounded);
        assert_eq!(chunks[0].bounds().1, Bound::Excluded(vec![0, 1]));
        assert_eq!(chunks[1].bounds().1, Bound::Unbounded);
        // The last pid alone: closing after it does not create an empty
        // trailing chunk.
        let only_last = bottom_of(&[(last, last, 1000)]);
        let c = plan_chunks(&only_last, 100, 0, PID_END);
        assert_eq!(
            c,
            vec![Chunk {
                lo: 0,
                hi: PID_END,
                bytes: 1000
            }]
        );
    }

    #[test]
    fn empty_bottom_and_l0_only() {
        assert!(plan_chunks(&[vec![], vec![]], 100, 0, PID_END).is_empty());
        assert!(plan_chunks(&[], 100, 0, PID_END).is_empty());
        let l0_only = vec![vec![t(0, &k(0, b""), &k(4000, b""), 77)]];
        assert_eq!(
            plan_chunks(&l0_only, 10, 0, PID_END),
            vec![Chunk {
                lo: 0,
                hi: PID_END,
                bytes: 77
            }]
        );
    }

    #[test]
    fn a_sub_range_is_planned_inside_its_bounds() {
        let levels = bottom_of(&[(0, 9, 400), (10, 19, 400), (20, 29, 400), (30, 39, 400)]);
        let chunks = plan_chunks(&levels, 400, 12, 25);
        assert_tiles(&chunks, 12, 25);
        assert_eq!(chunks.iter().map(|c| c.bytes).sum::<u64>(), 800);
        assert!(plan_chunks(&levels, 400, 30, 30).is_empty());
        // Bounds of an interior chunk are exact partition keys.
        assert_eq!(chunks[0].bounds().0, Bound::Included(vec![0, 12]));
    }

    #[test]
    fn dirty_selection_uses_the_fragment_span_beyond_the_point_range() {
        let mut levels = bottom_of(&[(0, 9, 400), (10, 19, 400), (20, 29, 400)]);
        // An L0 table whose points sit in pid 25 but whose fragment covers
        // [pid 5, pid 6): range_min_key < min_key.
        let mut l0 = t(0, &k(25, b"a"), &k(25, b"b"), 1);
        l0.range_count = 1;
        l0.range_min_key = Some(k(5, b""));
        l0.range_max_key = Some(k(6, b""));
        levels[0].push(l0);
        let chunks = plan_chunks(&levels, 400, 0, PID_END);
        assert_eq!(chunks.len(), 3);
        let dirty = dirty_chunks(&levels, &chunks);
        assert_eq!(dirty, vec![chunks[0]]);
        assert_eq!(dirty_tables(&levels), 1);
        // A fragment ending exactly at a chunk's lower edge does not touch it.
        let mut edge = t(0, &k(9, b""), &k(9, b""), 1);
        edge.range_count = 1;
        edge.range_min_key = Some(k(9, b""));
        edge.range_max_key = Some(k(10, b""));
        let levels2 = vec![vec![edge], levels[1].clone(), levels[2].clone()];
        assert_eq!(dirty_chunks(&levels2, &chunks), vec![chunks[0]]);
    }

    #[test]
    fn peak_estimate_covers_the_largest_job() {
        // L0: 2 tables over everything; L1: 4 tables; L2 (bottom): 8 tables.
        let l0 = vec![
            t(0, &k(0, b""), &k(4000, b""), 30),
            t(0, &k(0, b""), &k(4000, b""), 30),
        ];
        let l1: Vec<SstMeta> = (0..4)
            .map(|i| t(1, &k(i * 1000, b""), &k(i * 1000 + 999, b""), 100))
            .collect();
        let mut l2: Vec<SstMeta> = (0..8)
            .map(|i| t(2, &k(i * 500, b""), &k(i * 500 + 499, b""), 1000))
            .collect();
        for (i, t) in l2.iter_mut().enumerate() {
            t.id = 100 + i as u64;
        }
        let levels = vec![l0, l1, l2];
        let chunk = Chunk {
            lo: 0,
            hi: 500,
            bytes: 1000,
        };
        // L0 push: all of L0 + all of L1 (460). L1 -> L2: the in-chunk L1
        // table (pids 0..999) and its share of L0, plus both L2 tables under
        // pids 0..999 (2000).
        assert_eq!(estimate_peak_bytes(&levels, &chunk), 115 + 2000);
        // No L0: the first push is L1 -> L2 from the one in-chunk L1 table.
        let no_l0 = vec![vec![], levels[1].clone(), levels[2].clone()];
        assert_eq!(estimate_peak_bytes(&no_l0, &chunk), 100 + 2000);
        // Nothing above the bottom: an in-place rewrite of the chunk.
        let flat = vec![vec![], vec![], levels[2].clone()];
        assert_eq!(estimate_peak_bytes(&flat, &chunk), 1000);
        // Only L0.
        assert_eq!(estimate_peak_bytes(&[levels[0].clone()], &chunk), 60);
        assert_eq!(estimate_peak_bytes(&[], &chunk), 0);
    }

    #[test]
    fn a_wide_fragment_table_pulls_the_whole_next_level_into_any_chunk() {
        // After a scattered purge: one flushed table carrying fragments from
        // pid 3 to pid 4000, no points, above a bottom of 8 tables.
        let mut frag = t(0, b"", b"", 1);
        frag.range_count = 50;
        frag.range_min_key = Some(k(3, b""));
        frag.range_max_key = Some(k(4001, b""));
        let l2: Vec<SstMeta> = (0..8)
            .map(|i| t(2, &k(i * 500, b""), &k(i * 500 + 499, b""), 1000))
            .collect();
        let levels = vec![vec![frag], vec![], l2];
        let chunk = Chunk {
            lo: 0,
            hi: 500,
            bytes: 1000,
        };
        // The L0 -> L1 push is tiny, but the L1 -> L2 push of its output
        // spans pids 3..4000 and takes the whole bottom, not one chunk.
        assert!(estimate_peak_bytes(&levels, &chunk) >= 8000);
    }

    #[test]
    fn dead_bytes_estimate_is_proportional_and_bounded() {
        assert_eq!(dead_bytes_estimate(0, 1000, 10), 0);
        assert_eq!(dead_bytes_estimate(1, 1000, 10), 100);
        assert_eq!(dead_bytes_estimate(5, 1000, 10), 500);
        // More purged than counted (a stale count): never above the total.
        assert_eq!(dead_bytes_estimate(20, 1000, 10), 1000);
        assert_eq!(dead_bytes_estimate(3, 0, 10), 0);
    }
}
