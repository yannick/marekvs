//! Online per-node backups to an object store (plan 01).
//!
//! Each node checkpoints its own ondaDB database into its own prefix with
//! `DB::checkpoint_to_object_store`: one consistent cut of both column
//! families, taken without stopping writes. Backups are grouped into
//! **generations** (see [`target`] for the layout): the first backup of a
//! generation is full, later ones are incremental into the same prefix with
//! the previous checkpoint as parent, and only the latest checkpoint of a
//! generation is restorable. Retention is counted in generations.
//!
//! One backup runs at a time per node, owned by [`BackupManager`]. A run:
//!
//! 1. is refused if backups are not configured, one is running, the disk
//!    write-stop is engaged, or the disk is already above the low-water mark;
//! 2. uploads on a blocking thread through [`sink::BackupSink`] (cancel,
//!    progress, rate limit, retry), while a watchdog cancels it if the disk
//!    fills towards the write-stop — ondaDB pauses obsolete-file deletion for
//!    the whole upload, so compaction output accumulates next to its inputs;
//! 3. persists the local state (the next parent), writes the generation's
//!    `marekvs-backup.json`, prunes objects incrementals dropped once they are
//!    past the prune grace, and applies generation retention.
//!
//! The ondaDB S3 backend owns a private tokio runtime and `block_on`s every
//! request, so every storage call — including dropping the store — happens on
//! a blocking thread here, never on a runtime worker.

pub mod catalog;
pub mod restore;
pub mod seed_source;
pub mod sink;
pub mod target;

use std::collections::HashSet;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use ondadb::{CheckpointTable, ObjectCheckpointOptions, Storage, DB};
use prometheus::{Gauge, IntCounter, IntCounterVec, IntGauge, Opts, Registry};

use crate::store::{self, now_ms};
use crate::Engine;
use catalog::{ClusterSnapshot, LocalState, ParentRec, PendingPrune, Sidecar};
use restore::{RestoreFrom, RestoreMode, RestoreRequest};
use sink::{BackupSink, Progress, RetryPolicy};
use target::{Env, ProcessEnv, Target};

/// Default refusal threshold for a single table file. ondaDB uploads (and
/// restores) every object as one whole in-memory buffer, so this bounds the
/// memory one object can take. S3 itself takes up to 5 GiB per PUT.
const DEFAULT_MAX_OBJECT_BYTES: u64 = 1024 * 1024 * 1024;

/// Default memory budget for the upload buffers of one backup.
const DEFAULT_MEMORY_BYTES: u64 = 512 * 1024 * 1024;

/// ondaDB's default memtable size: the largest table a checkpoint's own flush
/// can produce.
const WRITE_BUFFER_BYTES: u64 = 64 * 1024 * 1024;

/// How often the disk watchdog samples `statvfs` during a backup.
const DISK_POLL: Duration = Duration::from_secs(1);

/// Backup configuration, read once at start-up.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BackupConfig {
    pub target: Target,
    pub cluster: String,
    pub node_id: u16,
    /// Period of scheduled backups; zero = no schedule.
    pub interval: Duration,
    /// Age at which a new (full) generation starts.
    pub full_interval: Duration,
    /// Generations kept per node; 0 keeps all.
    pub retain_generations: usize,
    pub upload_concurrency: usize,
    /// Upload byte-rate limit; 0 = unlimited.
    pub bytes_per_second: u64,
    /// Disk used-percent at which a running backup gives way.
    pub abort_disk_pct: u8,
    /// Disk used-percent above which a backup is refused (the write stop's
    /// low-water mark).
    pub low_water_pct: u8,
    /// The disk guard's absolute-headroom floor: the percent thresholds above
    /// apply only while available space is below twice this.
    pub min_avail_bytes: u64,
    /// How often the disk watchdog samples usage during a backup.
    pub disk_poll: Duration,
    /// How long an object dropped by an incremental is kept.
    pub prune_grace: Duration,
    /// Refuse to start a backup when a table file is larger than this (the
    /// upload is a single whole-object PUT).
    pub max_object_bytes: u64,
    /// Budget for the upload buffers: the upload concurrency is lowered so
    /// that `concurrency × largest table` stays within it (never below 1).
    pub memory_bytes: u64,
    pub restore: Option<RestoreRequest>,
}

fn parse_num<T: std::str::FromStr>(env: &dyn Env, name: &str, default: T) -> anyhow::Result<T> {
    match env.var(name) {
        None => Ok(default),
        Some(v) => v
            .trim()
            .parse()
            .map_err(|_| anyhow::anyhow!("{name} must be a non-negative integer (got {v:?})")),
    }
}

fn parse_bool(env: &dyn Env, name: &str) -> anyhow::Result<bool> {
    match env.var(name).as_deref().map(str::trim) {
        None | Some("0") | Some("false") | Some("no") | Some("off") => Ok(false),
        Some("1") | Some("true") | Some("yes") | Some("on") => Ok(true),
        Some(v) => anyhow::bail!("{name} must be true or false (got {v:?})"),
    }
}

/// Upload concurrency for tables whose largest object is `largest` bytes:
/// `configured`, lowered so the in-memory buffers stay within `budget`.
pub fn effective_concurrency(configured: usize, budget: u64, largest: u64) -> usize {
    let fit = budget.checked_div(largest).unwrap_or(u64::MAX);
    (configured as u64).min(fit).max(1) as usize
}

/// Seed-mode options (plan 02). `MAREKVS_RESTORE_MODE=node` is seed mode
/// restricted to this node's own backups.
fn seed_options(
    env: &dyn Env,
    raw_mode: &str,
    from: &RestoreFrom,
) -> anyhow::Result<seed_source::SeedOptions> {
    use seed_source::SeedSource;
    let configured = SeedSource::parse(&env.var("MAREKVS_SEED_SOURCE").unwrap_or_default())?;
    let source = if raw_mode.trim().eq_ignore_ascii_case("node") {
        anyhow::ensure!(
            matches!(configured, SeedSource::Auto | SeedSource::SelfNode),
            "MAREKVS_RESTORE_MODE=node restores this node's own backup; it cannot be combined \
             with MAREKVS_SEED_SOURCE={configured:?} (use MAREKVS_RESTORE_MODE=seed)"
        );
        SeedSource::SelfNode
    } else {
        configured
    };
    anyhow::ensure!(
        !(matches!(from, RestoreFrom::Generation(_)) && source == SeedSource::Auto),
        "MAREKVS_RESTORE_FROM names a generation, which belongs to one node: set \
         MAREKVS_SEED_SOURCE to `self` or a node id, or use MAREKVS_RESTORE_FROM=latest"
    );
    let min_coverage_pct: u8 = parse_num(env, "MAREKVS_SEED_MIN_COVERAGE_PCT", 50u8)?;
    anyhow::ensure!(
        min_coverage_pct <= 100,
        "MAREKVS_SEED_MIN_COVERAGE_PCT must be 0..=100 (got {min_coverage_pct})"
    );
    Ok(seed_source::SeedOptions {
        source,
        max_age: Duration::from_secs(parse_num(env, "MAREKVS_SEED_MAX_AGE_SECS", 86_400u64)?),
        min_coverage_pct,
    })
}

impl BackupConfig {
    /// Read the configuration from the process environment. `Ok(None)` when
    /// `MAREKVS_BACKUP_URL` is unset (the feature is off).
    pub fn from_env(node_id: u16) -> anyhow::Result<Option<BackupConfig>> {
        Self::from_env_with(&ProcessEnv, node_id)
    }

    pub fn from_env_with(env: &dyn Env, node_id: u16) -> anyhow::Result<Option<BackupConfig>> {
        let restore_from = env.var("MAREKVS_RESTORE_FROM");
        let Some(url) = env.var("MAREKVS_BACKUP_URL") else {
            anyhow::ensure!(
                restore_from.is_none(),
                "MAREKVS_RESTORE_FROM is set but MAREKVS_BACKUP_URL is not: a restore needs \
                 the backup destination"
            );
            return Ok(None);
        };
        let target = Target::parse(&url, env)?;
        target.check_supported()?;
        let cluster = env
            .var("MAREKVS_CLUSTER")
            .unwrap_or_else(|| "marekvs".to_string());
        target::check_cluster_name(&cluster)?;
        let (high, low_water_pct) = store::disk_water_marks();
        let abort_disk_pct: u8 =
            parse_num(env, "MAREKVS_BACKUP_ABORT_DISK_PCT", high.saturating_sub(3))?;
        anyhow::ensure!(
            (1..=100).contains(&abort_disk_pct),
            "MAREKVS_BACKUP_ABORT_DISK_PCT must be 1..=100 (got {abort_disk_pct})"
        );
        let full_interval = Duration::from_secs(parse_num(
            env,
            "MAREKVS_BACKUP_FULL_INTERVAL_SECS",
            604_800u64,
        )?);
        anyhow::ensure!(
            !full_interval.is_zero(),
            "MAREKVS_BACKUP_FULL_INTERVAL_SECS must be positive"
        );
        let upload_concurrency: usize =
            parse_num(env, "MAREKVS_BACKUP_UPLOAD_CONCURRENCY", 4usize)?;
        let restore = match restore_from {
            None => None,
            Some(from) => {
                let raw_mode = env.var("MAREKVS_RESTORE_MODE").unwrap_or_default();
                let mode = RestoreMode::parse(&raw_mode)?;
                let from = RestoreFrom::parse(&from)?;
                let id = env.var("MAREKVS_RESTORE_ID").unwrap_or_default();
                let id = id.trim().to_string();
                let seed = match mode {
                    RestoreMode::Cluster => {
                        anyhow::ensure!(
                            !id.is_empty(),
                            "MAREKVS_RESTORE_FROM is set but MAREKVS_RESTORE_ID is not: name this \
                             recovery (e.g. the date). Each node restores at most once per id, so a \
                             pod replaced later with the same configuration starts empty instead of \
                             restoring into the live cluster"
                        );
                        restore::check_restore_id(&id)?;
                        None
                    }
                    RestoreMode::Seed => Some(seed_options(env, &raw_mode, &from)?),
                };
                Some(RestoreRequest {
                    from,
                    mode,
                    id: if mode == RestoreMode::Cluster {
                        id
                    } else {
                        String::new()
                    },
                    seed,
                    allow_expired_tombstones: parse_bool(
                        env,
                        "MAREKVS_RESTORE_ALLOW_EXPIRED_TOMBSTONES",
                    )?,
                    only: parse_bool(env, "MAREKVS_RESTORE_ONLY")?,
                })
            }
        };
        Ok(Some(BackupConfig {
            target,
            cluster,
            node_id,
            interval: Duration::from_secs(parse_num(env, "MAREKVS_BACKUP_INTERVAL_SECS", 0u64)?),
            full_interval,
            retain_generations: parse_num(env, "MAREKVS_BACKUP_RETAIN_GENERATIONS", 2usize)?,
            upload_concurrency: upload_concurrency.max(1),
            bytes_per_second: parse_num(env, "MAREKVS_BACKUP_BPS", 0u64)?,
            abort_disk_pct,
            low_water_pct,
            min_avail_bytes: store::disk_min_avail_bytes(),
            disk_poll: DISK_POLL,
            prune_grace: Duration::from_secs(parse_num(
                env,
                "MAREKVS_BACKUP_PRUNE_GRACE_SECS",
                86_400u64,
            )?),
            max_object_bytes: parse_num(
                env,
                "MAREKVS_BACKUP_MAX_OBJECT_BYTES",
                DEFAULT_MAX_OBJECT_BYTES,
            )?,
            memory_bytes: parse_num(env, "MAREKVS_BACKUP_MEMORY_BYTES", DEFAULT_MEMORY_BYTES)?,
            restore,
        }))
    }

    /// `<base>/<cluster>/node-<id>`.
    pub fn node_prefix(&self) -> String {
        self.target.node_prefix(&self.cluster, self.node_id)
    }

    /// The prune grace actually applied: never shorter than one backup
    /// interval, so a reader that started from the previous MANIFEST (a
    /// restore, or a joiner seeding from this generation in plan 02) keeps its
    /// objects for at least as long as that MANIFEST was current.
    pub fn effective_prune_grace(&self) -> Duration {
        self.prune_grace.max(self.interval)
    }
}

// ---- generations -----------------------------------------------------------

/// One generation directory found in the destination.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GenInfo {
    pub name: String,
    /// Holds a MANIFEST, i.e. a restorable checkpoint.
    pub complete: bool,
    pub has_sidecar: bool,
}

/// Every listed prefix directly under `prefix`.
fn list_all_prefixes(store: &dyn Storage, prefix: &str) -> anyhow::Result<Vec<String>> {
    let mut out = Vec::new();
    let mut token: Option<String> = None;
    loop {
        let page = store
            .list_prefixes(prefix, token.as_deref(), 0)
            .map_err(|e| anyhow::anyhow!("listing {prefix}: {e:?}"))?;
        out.extend(page.prefixes);
        match page.next_token {
            Some(t) => token = Some(t),
            None => return Ok(out),
        }
    }
}

/// Object names directly under `prefix`; a prefix that does not exist lists
/// empty.
fn list_objects(store: &dyn Storage, prefix: &str) -> anyhow::Result<Vec<String>> {
    match store.list(prefix) {
        Ok(v) => Ok(v),
        Err(e) if ondadb::storage::is_not_found(&e) => Ok(Vec::new()),
        Err(e) => Err(anyhow::anyhow!("listing {prefix}: {e:?}")),
    }
}

/// This node's generations, oldest first.
pub fn list_generations(
    store: &dyn Storage,
    _target: &Target,
    node_prefix: &str,
) -> anyhow::Result<Vec<GenInfo>> {
    let mut gens = Vec::new();
    for p in list_all_prefixes(store, node_prefix)? {
        let name = target::leaf(&p).to_string();
        if !target::is_generation_name(&name) {
            continue;
        }
        let objects = list_objects(store, &target::join(node_prefix, &name))?;
        gens.push(GenInfo {
            complete: objects.iter().any(|o| o == target::MANIFEST),
            has_sidecar: objects.iter().any(|o| o == target::SIDECAR),
            name,
        });
    }
    gens.sort_by(|a, b| a.name.cmp(&b.name));
    Ok(gens)
}

/// Delete one generation: MANIFEST first, so a half-deleted generation is
/// never restorable, then the catalog, then every table object.
fn delete_generation(store: &dyn Storage, target: &Target, gen_prefix: &str) -> anyhow::Result<()> {
    let del = |key: &str| -> anyhow::Result<()> {
        store
            .delete(key)
            .map_err(|e| anyhow::anyhow!("deleting {key}: {e:?}"))
    };
    del(&target::join(gen_prefix, target::MANIFEST))?;
    del(&target::join(gen_prefix, target::SIDECAR))?;
    let subdirs = list_all_prefixes(store, gen_prefix)?;
    for sub in &subdirs {
        for name in list_objects(store, sub)? {
            del(&target::join(sub, &name))?;
        }
        target.remove_empty_dir(sub);
    }
    let sub_leaves: HashSet<&str> = subdirs.iter().map(|s| target::leaf(s)).collect();
    for name in list_objects(store, gen_prefix)? {
        if !sub_leaves.contains(name.as_str()) {
            del(&target::join(gen_prefix, &name))?;
        }
    }
    target.remove_empty_dir(gen_prefix);
    Ok(())
}

/// Generations retention removes (pure).
///
/// - `retain == 0` keeps everything.
/// - The current generation is never removed.
/// - Complete generations beyond the newest `retain` are removed.
/// - An incomplete generation (no MANIFEST: an upload in progress elsewhere or
///   one that failed) is removed only once it is older than one full interval.
pub fn retention_victims(
    gens: &[GenInfo],
    current: Option<&str>,
    retain: usize,
    now_secs: u64,
    full_interval: Duration,
) -> Vec<String> {
    if retain == 0 {
        return Vec::new();
    }
    let mut victims = Vec::new();
    let mut kept_complete = 0usize;
    for g in gens.iter().rev() {
        if Some(g.name.as_str()) == current {
            if g.complete {
                kept_complete += 1;
            }
            continue;
        }
        if g.complete {
            if kept_complete < retain {
                kept_complete += 1;
            } else {
                victims.push(g.name.clone());
            }
        } else {
            let age = target::parse_generation_secs(&g.name)
                .map(|s| now_secs.saturating_sub(s))
                .unwrap_or(0);
            if age > full_interval.as_secs() {
                victims.push(g.name.clone());
            }
        }
    }
    victims
}

/// Where the next backup goes (pure; see [`plan_generation`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GenPlan {
    New {
        name: String,
        reason: &'static str,
    },
    Continue {
        name: String,
        started_ms: u64,
        sequence: u64,
        parent: ParentRec,
    },
}

impl GenPlan {
    pub fn name(&self) -> &str {
        match self {
            GenPlan::New { name, .. } | GenPlan::Continue { name, .. } => name,
        }
    }
    pub fn sequence(&self) -> u64 {
        match self {
            GenPlan::New { .. } => 0,
            GenPlan::Continue { sequence, .. } => *sequence,
        }
    }
    pub fn kind(&self) -> &'static str {
        match self {
            GenPlan::New { .. } => "full",
            GenPlan::Continue { .. } => "incremental",
        }
    }
}

/// Inputs of [`plan_generation`].
pub struct GenInputs<'a> {
    pub state: Option<&'a LocalState>,
    pub destination: &'a str,
    pub cluster: &'a str,
    pub node_id: u16,
    pub store_epoch: u64,
    pub live: &'a [CheckpointTable],
    pub now_ms: u64,
    pub full_interval: Duration,
    pub force_full: bool,
}

/// Decide whether the next backup continues the current generation or starts
/// a new one.
///
/// The parent of an incremental comes only from the local state, never from a
/// bucket listing: ondaDB skips parent tables **by id alone**, so a parent from
/// another database incarnation (a restore, a wiped volume) would produce a
/// MANIFEST naming foreign objects. The state is trusted only if it was
/// written for this destination, cluster, node and store epoch, and every
/// parent table the database still has is byte-for-byte the same size —
/// after a restore the database re-issues table ids the parent already used,
/// for different contents.
pub fn plan_generation(i: &GenInputs<'_>) -> GenPlan {
    let new = |reason: &'static str| GenPlan::New {
        name: new_generation_name(i.state, i.now_ms),
        reason,
    };
    let Some(st) = i.state else {
        return new("no local backup state");
    };
    if i.force_full {
        return new("BACKUP FULL requested");
    }
    if st.destination != i.destination || st.cluster != i.cluster || st.node_id != i.node_id {
        return new("backup destination changed");
    }
    if st.store_epoch != i.store_epoch {
        return new("store epoch changed (new or restored data directory)");
    }
    if !target::is_generation_name(&st.generation) {
        return new("local backup state names no valid generation");
    }
    let parent: std::collections::HashMap<(&str, u64), &catalog::TableRec> = st
        .parent
        .tables
        .iter()
        .map(|t| ((t.cf.as_str(), t.id), t))
        .collect();
    let consistent = i
        .live
        .iter()
        .all(|t| match parent.get(&(t.cf.as_str(), t.id)) {
            None => true,
            Some(p) => p.klog_size == t.klog_size && p.vlog_size == t.vlog_size,
        });
    if !consistent {
        return new("parent checkpoint does not match the database");
    }
    if i.now_ms.saturating_sub(st.generation_started_ms) >= i.full_interval.as_millis() as u64 {
        return new("full interval elapsed");
    }
    GenPlan::Continue {
        name: st.generation.clone(),
        started_ms: st.generation_started_ms,
        sequence: st.sequence + 1,
        parent: st.parent.clone(),
    }
}

/// The name of a new generation started at `now_ms`. Generation names must
/// strictly increase (retention and `latest` order by name): a FULL within the
/// same second, or a clock that stepped back, takes the successor of the
/// previous name.
fn new_generation_name(state: Option<&LocalState>, now_ms: u64) -> String {
    let name = target::generation_name(now_ms);
    if let Some(prev) = state.and_then(|s| target::parse_generation_secs(&s.generation)) {
        if target::parse_generation_secs(&name).is_none_or(|s| s <= prev) {
            return target::generation_name((prev + 1) * 1000);
        }
    }
    name
}

/// The first object an incremental into `gen_prefix` would build on that is
/// missing from the destination: its MANIFEST or a parent table. Something
/// other than this node changed the generation (a second writer on the prefix,
/// a bucket lifecycle rule, a local state restored from a volume snapshot), so
/// an incremental would commit a MANIFEST naming objects that are gone.
pub fn missing_generation_object(
    store: &dyn Storage,
    gen_prefix: &str,
    parent: &ParentRec,
) -> anyhow::Result<Option<String>> {
    if !list_objects(store, gen_prefix)?
        .iter()
        .any(|o| o == target::MANIFEST)
    {
        return Ok(Some(target::join(gen_prefix, target::MANIFEST)));
    }
    let mut listed: std::collections::HashMap<String, HashSet<String>> =
        std::collections::HashMap::new();
    for t in &parent.tables {
        let dir = target::join(gen_prefix, &ondadb::format::cf_dir_name(&t.cf));
        if !listed.contains_key(&dir) {
            let names = list_objects(store, &dir)?.into_iter().collect();
            listed.insert(dir.clone(), names);
        }
        let names = &listed[&dir];
        for key in table_keys(gen_prefix, t) {
            if !names.contains(target::leaf(&key)) {
                return Ok(Some(key));
            }
        }
    }
    Ok(None)
}

/// Bytes of `tables` (klog + vlog).
fn table_bytes<'a>(tables: impl IntoIterator<Item = &'a CheckpointTable>) -> u64 {
    tables.into_iter().map(|t| t.klog_size + t.vlog_size).sum()
}

/// The pending-prune entries that are due (pure).
pub fn split_due_prunes(
    pending: Vec<PendingPrune>,
    now_ms: u64,
    grace: Duration,
) -> (Vec<PendingPrune>, Vec<PendingPrune>) {
    let grace_ms = grace.as_millis() as u64;
    pending
        .into_iter()
        .partition(|p| p.since_ms.saturating_add(grace_ms) <= now_ms)
}

/// Object keys of `t` under `gen_prefix`.
fn table_keys(gen_prefix: &str, t: &catalog::TableRec) -> Vec<String> {
    let dir = ondadb::format::cf_dir_name(&t.cf);
    let mut keys = vec![target::join(gen_prefix, &format!("{dir}/{}.klog", t.id))];
    if t.vlog_size > 0 {
        keys.push(target::join(gen_prefix, &format!("{dir}/{}.vlog", t.id)));
    }
    keys
}

/// The next scheduled tick strictly after `now_ms`: the next wall-clock
/// multiple of the interval, so every node cuts within clock skew of the
/// others and a backup round stays inside one gc_grace window.
pub fn next_aligned_tick(now_ms: u64, interval: Duration) -> u64 {
    let iv = (interval.as_millis() as u64).max(1);
    (now_ms / iv + 1) * iv
}

// ---- metrics ---------------------------------------------------------------

/// Backup metrics (registered into the engine's registry).
pub struct BackupMetrics {
    pub running: IntGauge,
    pub total: IntCounterVec,
    pub last_success_timestamp_seconds: IntGauge,
    pub last_duration_seconds: Gauge,
    pub last_uploaded_bytes: IntGauge,
    pub last_uploaded_objects: IntGauge,
    pub uploaded_bytes_total: IntCounter,
    pub pending_bytes: IntGauge,
    pub generation_age_seconds: IntGauge,
    pub restored_timestamp_seconds: IntGauge,
}

impl BackupMetrics {
    pub fn new(registry: &Registry) -> BackupMetrics {
        fn reg<T: prometheus::core::Collector + Clone + 'static>(r: &Registry, c: T) -> T {
            r.register(Box::new(c.clone())).unwrap();
            c
        }
        BackupMetrics {
            running: reg(registry, IntGauge::new("marekvs_backup_running", "1 while a backup is uploading").unwrap()),
            total: reg(
                registry,
                IntCounterVec::new(
                    Opts::new("marekvs_backup_total", "Backups finished, by result"),
                    &["result"],
                )
                .unwrap(),
            ),
            last_success_timestamp_seconds: reg(
                registry,
                IntGauge::new(
                    "marekvs_backup_last_success_timestamp_seconds",
                    "Unix time the last successful backup finished (0 = none since start)",
                )
                .unwrap(),
            ),
            last_duration_seconds: reg(
                registry,
                Gauge::new("marekvs_backup_last_duration_seconds", "Duration of the last finished backup").unwrap(),
            ),
            last_uploaded_bytes: reg(
                registry,
                IntGauge::new("marekvs_backup_last_uploaded_bytes", "Bytes the last successful backup uploaded").unwrap(),
            ),
            last_uploaded_objects: reg(
                registry,
                IntGauge::new("marekvs_backup_last_uploaded_objects", "Objects the last successful backup uploaded").unwrap(),
            ),
            uploaded_bytes_total: reg(
                registry,
                IntCounter::new("marekvs_backup_uploaded_bytes_total", "Bytes uploaded by backups, including failed ones").unwrap(),
            ),
            pending_bytes: reg(
                registry,
                IntGauge::new(
                    "marekvs_backup_pending_bytes",
                    "Table bytes the next backup would upload (all live bytes when it would start a new generation)",
                )
                .unwrap(),
            ),
            generation_age_seconds: reg(
                registry,
                IntGauge::new("marekvs_backup_generation_age_seconds", "Age of the current backup generation").unwrap(),
            ),
            restored_timestamp_seconds: reg(
                registry,
                IntGauge::new(
                    "marekvs_restored_timestamp_seconds",
                    "Unix time this data directory was restored from a backup (0 = not restored)",
                )
                .unwrap(),
            ),
        }
    }
}

// ---- manager ---------------------------------------------------------------

/// Cluster placement provider installed by the server (the engine does not
/// depend on the cluster crate).
pub type ClusterSnapshotFn = Arc<dyn Fn() -> ClusterSnapshot + Send + Sync>;

/// Why a backup could not start.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StartError {
    NotConfigured,
    InProgress,
    /// Disk-related refusal; the message starts with `MISCONF`.
    Disk(String),
    Other(String),
}

impl std::fmt::Display for StartError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            StartError::NotConfigured => {
                write!(f, "ERR backup not configured (set MAREKVS_BACKUP_URL)")
            }
            StartError::InProgress => write!(f, "ERR backup already in progress"),
            StartError::Disk(m) | StartError::Other(m) => write!(f, "{m}"),
        }
    }
}

/// `BACKUP STATUS` / `INFO backup`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct StatusSnapshot {
    pub configured: bool,
    /// `idle` | `running` | `failed`.
    pub state: &'static str,
    pub id: String,
    pub kind: &'static str,
    pub started_ms: u64,
    pub objects_done: u64,
    pub bytes_done: u64,
    pub bytes_total: u64,
    pub last_success_ms: u64,
    pub last_error: String,
    pub pending_bytes: u64,
    pub generation: String,
}

impl StatusSnapshot {
    /// Flat `(field, value)` pairs in a stable order.
    pub fn fields(&self) -> Vec<(&'static str, String)> {
        vec![
            ("configured", u8::from(self.configured).to_string()),
            ("state", self.state.to_string()),
            ("id", self.id.clone()),
            ("kind", self.kind.to_string()),
            ("started_ms", self.started_ms.to_string()),
            ("objects_done", self.objects_done.to_string()),
            ("bytes_done", self.bytes_done.to_string()),
            ("bytes_total", self.bytes_total.to_string()),
            ("last_success_ms", self.last_success_ms.to_string()),
            ("last_error", self.last_error.clone()),
            ("pending_bytes", self.pending_bytes.to_string()),
            ("generation", self.generation.clone()),
        ]
    }
}

#[derive(Default)]
struct RunStatus {
    running: bool,
    failed: bool,
    cancel: Arc<AtomicBool>,
    /// Why the watchdog or an operator cancelled the run.
    abort_reason: Option<String>,
    id: String,
    kind: &'static str,
    started_ms: u64,
    bytes_total: u64,
    last_success_ms: u64,
    last_error: String,
}

/// What the gauges need between backups, refreshed after each success.
#[derive(Debug, Clone, Default)]
struct CachedParent {
    generation: String,
    generation_started_ms: u64,
    store_epoch: u64,
    tables: Vec<CheckpointTable>,
}

pub struct BackupManager {
    cfg: parking_lot::RwLock<Option<Arc<BackupConfig>>>,
    run: parking_lot::Mutex<RunStatus>,
    progress: Arc<Progress>,
    idle_tx: tokio::sync::watch::Sender<bool>,
    cluster: parking_lot::RwLock<Option<ClusterSnapshotFn>>,
    parent: parking_lot::Mutex<Option<CachedParent>>,
    last_gauge_refresh: parking_lot::Mutex<Option<Instant>>,
    /// Set by [`BackupManager::shutdown`]: no new backup may start against a
    /// database that is about to close.
    closing: AtomicBool,
    pub metrics: BackupMetrics,
}

impl BackupManager {
    pub fn new(registry: &Registry) -> BackupManager {
        let (idle_tx, _) = tokio::sync::watch::channel(true);
        BackupManager {
            cfg: parking_lot::RwLock::new(None),
            run: parking_lot::Mutex::new(RunStatus {
                kind: "",
                ..RunStatus::default()
            }),
            progress: Arc::new(Progress::default()),
            idle_tx,
            cluster: parking_lot::RwLock::new(None),
            parent: parking_lot::Mutex::new(None),
            last_gauge_refresh: parking_lot::Mutex::new(None),
            closing: AtomicBool::new(false),
            metrics: BackupMetrics::new(registry),
        }
    }

    /// Enable backups. `data_dir` seeds the gauges from the local state.
    pub fn configure(&self, cfg: BackupConfig, data_dir: &std::path::Path) {
        if let Some(st) = catalog::load_state(data_dir) {
            *self.parent.lock() = Some(CachedParent {
                generation: st.generation.clone(),
                generation_started_ms: st.generation_started_ms,
                store_epoch: st.store_epoch,
                tables: st.parent.tables.iter().map(CheckpointTable::from).collect(),
            });
            self.run.lock().last_success_ms = st.last_success_ms;
            // Survives restarts, so a scrape right after a rollout does not
            // read "never backed up" (the operator's BackupHealthy uses it).
            self.metrics
                .last_success_timestamp_seconds
                .set((st.last_success_ms / 1000) as i64);
        }
        *self.cfg.write() = Some(Arc::new(cfg));
    }

    pub fn config(&self) -> Option<Arc<BackupConfig>> {
        self.cfg.read().clone()
    }

    pub fn set_cluster_snapshot(&self, f: ClusterSnapshotFn) {
        *self.cluster.write() = Some(f);
    }

    fn cluster_snapshot(&self) -> Option<ClusterSnapshot> {
        self.cluster.read().as_ref().map(|f| f())
    }

    pub fn is_running(&self) -> bool {
        self.run.lock().running
    }

    /// Record that this boot opened a restored data directory.
    pub fn mark_restored(&self, unix_ms: u64) {
        self.metrics
            .restored_timestamp_seconds
            .set((unix_ms / 1000) as i64);
    }

    /// Cancel the running backup. Returns false when none is running.
    /// Takes effect once the in-flight uploads return.
    pub fn abort(&self, reason: &str) -> bool {
        let mut run = self.run.lock();
        if !run.running {
            return false;
        }
        run.abort_reason.get_or_insert_with(|| reason.to_string());
        run.cancel.store(true, Ordering::SeqCst);
        true
    }

    /// Cancel any running backup and wait (bounded) for it to stop. Called
    /// before the database is closed.
    pub async fn shutdown(&self, timeout: Duration) {
        // Before abort() takes the run lock: a start() that already holds it
        // is then either seen as running (and cancelled) or sees `closing`.
        self.closing.store(true, Ordering::SeqCst);
        if !self.abort("shutdown") {
            return;
        }
        tracing::info!("cancelling the running backup for shutdown");
        let mut rx = self.idle_tx.subscribe();
        let waited = tokio::time::timeout(timeout, rx.wait_for(|idle| *idle)).await;
        if waited.is_err() {
            tracing::warn!(
                timeout_secs = timeout.as_secs(),
                "backup did not stop in time (an upload is stuck); closing anyway"
            );
        }
    }

    pub fn status(&self, db: &DB, store_epoch: u64) -> StatusSnapshot {
        let configured = self.cfg.read().is_some();
        let run = self.run.lock();
        let parent = self.parent.lock().clone();
        StatusSnapshot {
            configured,
            state: if run.running {
                "running"
            } else if run.failed {
                "failed"
            } else {
                "idle"
            },
            id: run.id.clone(),
            kind: run.kind,
            started_ms: run.started_ms,
            objects_done: self.progress.objects_done.load(Ordering::Relaxed),
            bytes_done: self.progress.bytes_done.load(Ordering::Relaxed),
            bytes_total: run.bytes_total,
            last_success_ms: run.last_success_ms,
            last_error: run.last_error.clone(),
            pending_bytes: if configured {
                pending_bytes(db, parent.as_ref(), store_epoch)
            } else {
                0
            },
            generation: parent.map(|p| p.generation).unwrap_or_default(),
        }
    }

    /// Refresh the between-backups gauges (pending bytes, generation age).
    /// Cheap enough for the stats task; rate-limited to every 15 s.
    pub fn refresh_gauges(&self, db: &DB, store_epoch: u64) {
        if self.cfg.read().is_none() {
            return;
        }
        {
            let mut last = self.last_gauge_refresh.lock();
            if last.is_some_and(|t| t.elapsed() < Duration::from_secs(15)) {
                return;
            }
            *last = Some(Instant::now());
        }
        let parent = self.parent.lock().clone();
        self.metrics
            .pending_bytes
            .set(pending_bytes(db, parent.as_ref(), store_epoch) as i64);
        self.metrics.generation_age_seconds.set(
            parent
                .map(|p| (now_ms().saturating_sub(p.generation_started_ms) / 1000) as i64)
                .unwrap_or(0),
        );
    }
}

/// What the next incremental would upload: the live tables the parent does
/// not have, or everything when there is no usable parent.
fn pending_bytes(db: &DB, parent: Option<&CachedParent>, store_epoch: u64) -> u64 {
    match parent {
        Some(p) if p.store_epoch == store_epoch => table_bytes(&db.sstables_diff(&p.tables).added),
        _ => table_bytes(&db.live_sstables()),
    }
}

/// Disk usage of the data directory as (used percent, available bytes).
fn disk_usage(data_dir: &std::path::Path) -> Option<(u8, u64)> {
    let (total, avail) = store::fs_usage(data_dir)?;
    if total == 0 {
        return None;
    }
    Some((((total - avail.min(total)) * 100 / total) as u8, avail))
}

/// Everything a run needs on its blocking thread.
struct Job {
    cfg: Arc<BackupConfig>,
    db: DB,
    hlc: Arc<marekvs_core::Hlc>,
    data_dir: PathBuf,
    store_epoch: u64,
    plan: GenPlan,
    previous: Option<LocalState>,
    cluster: Option<ClusterSnapshot>,
    cancel: Arc<AtomicBool>,
    progress: Arc<Progress>,
}

/// A finished run.
struct Done {
    state: LocalState,
    /// The plan actually run (an incremental becomes a full when its
    /// generation turned out to be damaged).
    kind: &'static str,
    uploaded_objects: u64,
    uploaded_bytes: u64,
    warnings: Vec<String>,
}

/// A failed run.
struct Failure {
    aborted: bool,
    message: String,
}

impl Failure {
    fn err(message: impl Into<String>) -> Failure {
        Failure {
            aborted: false,
            message: message.into(),
        }
    }
}

/// Start a backup in the background. Returns its id (`<generation>/<seq>`).
pub fn start(engine: &Arc<Engine>, force_full: bool) -> Result<String, StartError> {
    let mgr = &engine.backup;
    let cfg = mgr.config().ok_or(StartError::NotConfigured)?;
    if engine.shutting_down.load(Ordering::Relaxed) {
        return Err(StartError::Disk(
            "MISCONF server is shutting down; backups are refused".into(),
        ));
    }
    if engine.write_stopped.load(Ordering::Relaxed) {
        return Err(StartError::Disk(
            "MISCONF disk usage above high-water mark; backups are refused until space is freed"
                .into(),
        ));
    }
    let data_dir = engine.store.data_dir.clone();
    // Refuse while the disk is above the low-water mark: the deletion pause a
    // backup holds would only push it towards the write stop.
    if let Some((used_pct, avail)) = disk_usage(&data_dir) {
        let low = cfg.low_water_pct;
        if used_pct >= low && avail < 2u64.saturating_mul(cfg.min_avail_bytes) {
            return Err(StartError::Disk(format!(
                "MISCONF disk {used_pct}% used (low-water mark {low}%); a backup pauses \
                 obsolete-file deletion and is refused until space is freed"
            )));
        }
    }
    let mut run = mgr.run.lock();
    if mgr.closing.load(Ordering::SeqCst) {
        return Err(StartError::Other(
            "ERR the server is shutting down; no new backup is started".into(),
        ));
    }
    if run.running {
        return Err(StartError::InProgress);
    }
    let db = engine.store.db.clone();
    let live = db.live_sstables();
    if let Some(t) = live
        .iter()
        .find(|t| t.klog_size.max(t.vlog_size) > cfg.max_object_bytes)
    {
        return Err(StartError::Other(format!(
            "ERR table {}/{} is {} bytes, above MAREKVS_BACKUP_MAX_OBJECT_BYTES ({}); \
             objects are uploaded with a single PUT",
            t.cf,
            t.id,
            t.klog_size.max(t.vlog_size),
            cfg.max_object_bytes
        )));
    }
    let previous = catalog::load_state(&data_dir);
    let destination = cfg.target.describe();
    let plan = plan_generation(&GenInputs {
        state: previous.as_ref(),
        destination: &destination,
        cluster: &cfg.cluster,
        node_id: cfg.node_id,
        store_epoch: engine.store.epoch,
        live: &live,
        now_ms: now_ms(),
        full_interval: cfg.full_interval,
        force_full,
    });
    let bytes_total = match &plan {
        GenPlan::Continue { parent, .. } => {
            let tables: Vec<CheckpointTable> =
                parent.tables.iter().map(CheckpointTable::from).collect();
            table_bytes(&db.sstables_diff(&tables).added)
        }
        GenPlan::New { .. } => table_bytes(&live),
    };
    let id = format!("{}/{}", plan.name(), plan.sequence());
    if let GenPlan::New { reason, .. } = &plan {
        tracing::info!(id, reason, "backup starts a new generation");
    }
    let cancel = Arc::new(AtomicBool::new(false));
    *run = RunStatus {
        running: true,
        failed: false,
        cancel: cancel.clone(),
        abort_reason: None,
        id: id.clone(),
        kind: plan.kind(),
        started_ms: now_ms(),
        bytes_total,
        last_success_ms: run.last_success_ms,
        last_error: String::new(),
    };
    drop(run);
    mgr.progress.reset();
    mgr.metrics.running.set(1);
    mgr.idle_tx.send_replace(false);

    let job = Job {
        cfg: cfg.clone(),
        db,
        hlc: engine.store.hlc.clone(),
        data_dir: data_dir.clone(),
        store_epoch: engine.store.epoch,
        plan,
        previous,
        cluster: mgr.cluster_snapshot(),
        cancel: cancel.clone(),
        progress: mgr.progress.clone(),
    };
    let engine = engine.clone();
    let abort_pct = cfg.abort_disk_pct;
    let min_avail = cfg.min_avail_bytes;
    let disk_poll = cfg.disk_poll;
    tokio::spawn(async move {
        let started = Instant::now();
        // Disk watchdog: give way before the deletion pause drives the node
        // into its write stop.
        let watchdog = {
            let engine = engine.clone();
            tokio::spawn(async move {
                loop {
                    tokio::time::sleep(disk_poll).await;
                    if let Some((used_pct, avail)) = disk_usage(&engine.store.data_dir) {
                        if used_pct >= abort_pct && avail < 2u64.saturating_mul(min_avail) {
                            tracing::warn!(
                                used_pct,
                                abort_pct,
                                "disk filling during backup: cancelling it to release the \
                                 deletion pause"
                            );
                            engine.backup.abort(&format!(
                                "disk {used_pct}% used, at or above MAREKVS_BACKUP_ABORT_DISK_PCT \
                                 ({abort_pct}%)"
                            ));
                            return;
                        }
                    }
                }
            })
        };
        let result = match tokio::task::spawn_blocking(move || run_blocking(job)).await {
            Ok(r) => r,
            Err(e) => Err(Failure::err(format!("backup task panicked: {e}"))),
        };
        watchdog.abort();
        finish(&engine, result, started.elapsed());
    });
    Ok(id)
}

fn finish(engine: &Arc<Engine>, result: Result<Done, Failure>, elapsed: Duration) {
    let mgr = &engine.backup;
    let m = &mgr.metrics;
    m.running.set(0);
    m.last_duration_seconds.set(elapsed.as_secs_f64());
    m.uploaded_bytes_total
        .inc_by(mgr.progress.bytes_done.load(Ordering::Relaxed));
    let mut run = mgr.run.lock();
    run.running = false;
    match result {
        Ok(done) => {
            m.total.with_label_values(&["ok"]).inc();
            m.last_success_timestamp_seconds
                .set((done.state.last_success_ms / 1000) as i64);
            m.last_uploaded_bytes.set(done.uploaded_bytes as i64);
            m.last_uploaded_objects.set(done.uploaded_objects as i64);
            run.failed = false;
            run.id = format!("{}/{}", done.state.generation, done.state.sequence);
            run.kind = done.kind;
            run.last_success_ms = done.state.last_success_ms;
            run.last_error = done.warnings.join("; ");
            *mgr.parent.lock() = Some(CachedParent {
                generation: done.state.generation.clone(),
                generation_started_ms: done.state.generation_started_ms,
                store_epoch: done.state.store_epoch,
                tables: done
                    .state
                    .parent
                    .tables
                    .iter()
                    .map(CheckpointTable::from)
                    .collect(),
            });
            *mgr.last_gauge_refresh.lock() = None;
            tracing::info!(
                id = run.id,
                kind = run.kind,
                uploaded_objects = done.uploaded_objects,
                uploaded_bytes = done.uploaded_bytes,
                elapsed_ms = elapsed.as_millis() as u64,
                "backup complete"
            );
        }
        Err(f) => {
            let aborted = f.aborted || run.cancel.load(Ordering::SeqCst);
            m.total
                .with_label_values(&[if aborted { "aborted" } else { "failed" }])
                .inc();
            run.failed = true;
            run.last_error = match (&run.abort_reason, aborted) {
                (Some(reason), true) => format!("aborted: {reason}"),
                _ => f.message,
            };
            tracing::error!(id = run.id, error = run.last_error, "backup failed");
        }
    }
    drop(run);
    mgr.idle_tx.send_replace(true);
}

fn run_blocking(job: Job) -> Result<Done, Failure> {
    let cfg = &job.cfg;
    let storage = cfg
        .target
        .open()
        .map_err(|e| Failure::err(format!("opening the backup destination: {e:#}")))?;
    let sink = BackupSink::new(
        storage.clone(),
        job.cancel.clone(),
        job.progress.clone(),
        cfg.bytes_per_second,
        RetryPolicy::default(),
    );
    // Catalog writes, prunes and retention happen after the checkpoint is
    // committed: they get retries but are not subject to the cancel flag.
    let plain = BackupSink::new(
        storage.clone(),
        Arc::new(AtomicBool::new(false)),
        Arc::new(Progress::default()),
        0,
        RetryPolicy::default(),
    );
    let node_prefix = cfg.node_prefix();
    let mut plan = job.plan.clone();
    if let GenPlan::Continue { name, parent, .. } = &plan {
        let prefix = target::join(&node_prefix, name);
        let missing = missing_generation_object(&sink, &prefix, parent).map_err(|e| Failure {
            aborted: job.cancel.load(Ordering::SeqCst),
            message: format!("checking generation {name} before an incremental: {e:#}"),
        })?;
        if let Some(key) = missing {
            tracing::warn!(
                generation = name,
                missing = key,
                "the generation lost objects this node wrote (another writer on the prefix, \
                 a bucket lifecycle rule, or a restored backup-state.json?): starting a new \
                 full generation instead of an incremental"
            );
            plan = GenPlan::New {
                name: new_generation_name(job.previous.as_ref(), now_ms()),
                reason: "generation objects missing in the destination",
            };
        }
    }
    let generation = plan.name().to_string();
    let gen_prefix = target::join(&node_prefix, &generation);

    // Every object is uploaded from one whole in-memory buffer: bound the
    // buffers by lowering the concurrency. A checkpoint also seals the
    // memtables into new tables, up to the write buffer size.
    let largest = job
        .db
        .live_sstables()
        .iter()
        .map(|t| t.klog_size.max(t.vlog_size))
        .max()
        .unwrap_or(0)
        .max(WRITE_BUFFER_BYTES);
    let concurrency = effective_concurrency(cfg.upload_concurrency, cfg.memory_bytes, largest);
    if concurrency < cfg.upload_concurrency {
        tracing::info!(
            concurrency,
            configured = cfg.upload_concurrency,
            largest_object = largest,
            memory_budget = cfg.memory_bytes,
            "backup upload concurrency lowered to fit MAREKVS_BACKUP_MEMORY_BYTES"
        );
    }

    let cut_unix_ms = now_ms();
    let cut_hlc = job.hlc.now();
    let parent = match &plan {
        GenPlan::Continue { parent, .. } => Some(parent.clone()),
        GenPlan::New { .. } => None,
    };
    let opts = ObjectCheckpointOptions {
        parent: parent.as_ref().map(ParentRec::to_checkpoint),
        receipts: false,
        upload_concurrency: concurrency,
        // marekvs prepares no transactions; nothing can be undecided.
        refuse_undecided_prepares: false,
    };
    let ckpt = job
        .db
        .checkpoint_to_object_store(&sink, &gen_prefix, &opts)
        .map_err(|e| Failure {
            aborted: sink::is_cancelled(&e),
            message: format!("checkpoint to {gen_prefix} failed: {e:?}"),
        })?;
    let uploaded_objects = job.progress.objects_done.load(Ordering::Relaxed);
    let uploaded_bytes = job.progress.bytes_done.load(Ordering::Relaxed);
    let now = now_ms();
    let mut warnings = Vec::new();

    // 1. Local state: the parent of the next incremental. Objects of tables
    //    that left the set join the pending prunes of earlier generations.
    let new_parent = ParentRec::from_checkpoint(&ckpt);
    let mut pending = job
        .previous
        .as_ref()
        .map(|s| s.pending_prune.clone())
        .unwrap_or_default();
    if let Some(parent) = &parent {
        let live: HashSet<(&str, u64)> = new_parent
            .tables
            .iter()
            .map(|t| (t.cf.as_str(), t.id))
            .collect();
        for t in &parent.tables {
            if !live.contains(&(t.cf.as_str(), t.id)) {
                for key in table_keys(&gen_prefix, t) {
                    pending.push(PendingPrune { key, since_ms: now });
                }
            }
        }
    }
    let started_ms = match &plan {
        GenPlan::Continue { started_ms, .. } => *started_ms,
        GenPlan::New { .. } => cut_unix_ms,
    };
    let mut state = LocalState {
        format: catalog::FORMAT,
        destination: cfg.target.describe(),
        cluster: cfg.cluster.clone(),
        node_id: cfg.node_id,
        store_epoch: job.store_epoch,
        generation: generation.clone(),
        generation_started_ms: started_ms,
        sequence: plan.sequence(),
        last_success_ms: now,
        parent: new_parent,
        pending_prune: pending,
    };
    catalog::save_state(&job.data_dir, &state).map_err(|e| {
        Failure::err(format!(
            "checkpoint {gen_prefix} committed but the local backup state could not be \
             saved ({e}); the next backup repeats this one's uploads"
        ))
    })?;

    // 2. The generation catalog.
    let objects = ckpt
        .tables
        .iter()
        .map(|t| 1 + u64::from(t.vlog_size > 0))
        .sum::<u64>()
        + 1;
    let sidecar = Sidecar {
        format: catalog::FORMAT,
        cluster: cfg.cluster.clone(),
        node_id: cfg.node_id,
        store_epoch: job.store_epoch,
        marekvs_version: env!("CARGO_PKG_VERSION").to_string(),
        generation: generation.clone(),
        sequence: plan.sequence(),
        kind: plan.kind().to_string(),
        cut_unix_ms,
        cut_hlc,
        completed_unix_ms: now,
        gc_grace_secs: store::gc_grace().as_secs(),
        format_capabilities: job.db.format_capabilities(),
        global_seq: ckpt.global_seq,
        next_file_id: ckpt.next_file_id,
        objects,
        total_bytes: table_bytes(&ckpt.tables),
        uploaded_objects,
        uploaded_bytes,
        owned_partitions: job
            .cluster
            .as_ref()
            .map(|c| catalog::encode_pid_bitmap(&c.owned_pids)),
        replicas_n: job.cluster.as_ref().map(|c| c.replicas_n),
        members: job
            .cluster
            .as_ref()
            .map(|c| c.members.clone())
            .unwrap_or_default(),
    };
    match serde_json::to_vec_pretty(&sidecar) {
        Ok(bytes) => {
            if let Err(e) = plain.put_object(&target::join(&gen_prefix, target::SIDECAR), &bytes) {
                warnings.push(format!("writing {}: {e:?}", target::SIDECAR));
            }
        }
        Err(e) => warnings.push(format!("encoding {}: {e}", target::SIDECAR)),
    }

    // 3. Prune objects that have been unreferenced for the grace.
    let (due, mut keep) = split_due_prunes(
        std::mem::take(&mut state.pending_prune),
        now,
        cfg.effective_prune_grace(),
    );
    let pruned = due.len();
    for p in due {
        if let Err(e) = plain.delete(&p.key) {
            warnings.push(format!("pruning {}: {e:?}", p.key));
            keep.push(p);
        }
    }

    // 4. Generation retention.
    match list_generations(storage.as_ref(), &cfg.target, &node_prefix) {
        Ok(gens) => {
            for victim in retention_victims(
                &gens,
                Some(&generation),
                cfg.retain_generations,
                now / 1000,
                cfg.full_interval,
            ) {
                let victim_prefix = target::join(&node_prefix, &victim);
                match delete_generation(&plain, &cfg.target, &victim_prefix) {
                    Ok(()) => {
                        tracing::info!(
                            generation = victim,
                            "backup retention removed a generation"
                        );
                        let dir = format!("{victim_prefix}/");
                        keep.retain(|p| !p.key.starts_with(&dir));
                    }
                    Err(e) => warnings.push(format!("retention of {victim}: {e:#}")),
                }
            }
        }
        Err(e) => warnings.push(format!("listing generations for retention: {e:#}")),
    }

    state.pending_prune = keep;
    if pruned > 0
        || state.pending_prune.len() != job.previous.as_ref().map_or(0, |s| s.pending_prune.len())
    {
        if let Err(e) = catalog::save_state(&job.data_dir, &state) {
            warnings.push(format!("saving the backup state after pruning: {e}"));
        }
    }
    for w in &warnings {
        tracing::warn!(warning = %w, "backup finished with a warning");
    }
    // `storage` (and with it the S3 client and its runtime) drops here, on
    // this blocking thread.
    Ok(Done {
        kind: plan.kind(),
        state,
        uploaded_objects,
        uploaded_bytes,
        warnings,
    })
}

/// One `BACKUP LIST` entry.
#[derive(Debug, Clone)]
pub struct ListEntry {
    pub info: GenInfo,
    pub current: bool,
    pub sidecar: Option<Sidecar>,
}

/// This node's generations in the destination, oldest first.
pub async fn list(engine: &Arc<Engine>) -> anyhow::Result<Vec<ListEntry>> {
    let cfg = engine
        .backup
        .config()
        .ok_or_else(|| anyhow::anyhow!("backup not configured (set MAREKVS_BACKUP_URL)"))?;
    let current = engine
        .backup
        .parent
        .lock()
        .as_ref()
        .map(|p| p.generation.clone());
    tokio::task::spawn_blocking(move || -> anyhow::Result<Vec<ListEntry>> {
        let storage = cfg.target.open()?;
        let node_prefix = cfg.node_prefix();
        let mut out = Vec::new();
        for g in list_generations(storage.as_ref(), &cfg.target, &node_prefix)? {
            let sidecar = if g.has_sidecar {
                restore::read_sidecar(storage.as_ref(), &target::join(&node_prefix, &g.name))
                    .unwrap_or_else(|e| {
                        tracing::warn!(generation = g.name, error = %e, "unreadable backup catalog");
                        None
                    })
            } else {
                None
            };
            out.push(ListEntry {
                current: current.as_deref() == Some(g.name.as_str()),
                info: g,
                sidecar,
            });
        }
        Ok(out)
    })
    .await?
}

/// Run scheduled backups when `MAREKVS_BACKUP_INTERVAL_SECS > 0`. Ticks are
/// aligned to wall-clock multiples of the interval across the cluster; a node
/// that is not serving (joining, leaving, in a gc_grace rejoin) skips a tick.
pub fn spawn_scheduler(engine: Arc<Engine>) {
    let Some(cfg) = engine.backup.config() else {
        return;
    };
    if cfg.interval.is_zero() {
        return;
    }
    tokio::spawn(async move {
        loop {
            let now = now_ms();
            let next = next_aligned_tick(now, cfg.interval);
            tokio::time::sleep(Duration::from_millis(next - now)).await;
            let serving = engine.backup.cluster_snapshot().is_none_or(|c| c.serving);
            if !serving {
                tracing::info!("scheduled backup skipped: node is not serving");
                continue;
            }
            match start(&engine, false) {
                Ok(id) => tracing::info!(id, "scheduled backup started"),
                Err(StartError::InProgress) => {
                    tracing::warn!("scheduled backup skipped: the previous one is still running")
                }
                Err(e) => tracing::warn!(error = %e, "scheduled backup refused"),
            }
        }
    });
}

#[cfg(test)]
mod tests;
