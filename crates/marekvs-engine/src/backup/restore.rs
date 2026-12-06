//! Restore start-up mode (`MAREKVS_RESTORE_FROM`): whole-cluster recovery.
//!
//! Runs in the server before `Store::open`, on a blocking thread:
//!
//! 1. A restore marker whose download finished (the local MANIFEST exists) but
//!    was never marked complete — a crash right after the download — is
//!    completed ([`settle_marker`]).
//! 2. If the data directory already holds a database, do nothing.
//! 3. One-shot per restore id: once this node has restored (or started empty)
//!    under `MAREKVS_RESTORE_ID`, it records that in the destination, and a
//!    later pod on an empty volume with the same configuration starts empty
//!    and bootstraps from its peers instead of restoring as an authority into
//!    the live cluster.
//! 4. Resolve the generation (`latest` = newest with a MANIFEST; a node with
//!    no backups at all, e.g. one added by a scale-up, starts empty), read its
//!    `marekvs-backup.json`, refuse a foreign node id or cluster, a format this
//!    binary cannot read, or a cut too old for its tombstones (below).
//! 5. Write `<data_dir>/restore.pending`, then download into `<data_dir>/db`
//!    with `restore_from_object_store`, which writes the local MANIFEST last.
//!    Every request retries with backoff. An interrupted download of the same
//!    generation resumes: table files already in place are not fetched again.
//! 6. `Store::open` sees the marker and exposes it as `Store::restored`; the
//!    replication layer applies the repairs before it reads `ring:hw` and
//!    `alive:last`, and the marker is removed once the node has joined.
//!
//! **Tombstone age.** A tombstone is stored with an ondaDB TTL of `gc_grace`,
//! an absolute expiry checked against the wall clock on read. Restored
//! tombstones keep their original expiry, so once it passes they vanish, and
//! anti-entropy copies the deleted record back from a node whose cut predates
//! the delete. A delete between the earliest and the latest cut of the
//! restored backups is safe only while its tombstone is still visible on the
//! nodes that have it, until anti-entropy has carried it to the others (a
//! received tombstone gets a fresh TTL). So every node refuses a backup whose
//! cut is older than half the source's `gc_grace`, leaving the other half for
//! the cluster to converge; `MAREKVS_RESTORE_ALLOW_EXPIRED_TOMBSTONES=true`
//! overrides it, accepting that such deletes may come back.

use std::path::{Path, PathBuf};

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;

use ondadb::Storage;
use serde::{Deserialize, Serialize};

use super::catalog::{self, Sidecar};
use super::seed_source::{self, Ranked, SeedOptions};
use super::sink::{BackupSink, Progress, RetryPolicy};
use super::target;
use super::BackupConfig;

/// Marker file name inside the data directory.
pub const MARKER: &str = "restore.pending";

/// What a restore is for (see `docs/backup.md`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum RestoreMode {
    /// Every node restored together: the restored data is the authority.
    Cluster,
    /// One node joining a live cluster from a checkpoint (plan 02): the
    /// download is an untrusted warm cache. `Store::open` scrubs the node
    /// state it carries and the replication layer verifies every partition
    /// against a live co-owner before the node serves. `MAREKVS_RESTORE_MODE`
    /// accepts `seed` (any source, `MAREKVS_SEED_SOURCE`) and `node` (this
    /// node's own backups only: seed mode with `MAREKVS_SEED_SOURCE=self`).
    Seed,
}

impl RestoreMode {
    pub fn parse(s: &str) -> anyhow::Result<RestoreMode> {
        match s.trim().to_ascii_lowercase().as_str() {
            "cluster" => Ok(RestoreMode::Cluster),
            "seed" | "node" => Ok(RestoreMode::Seed),
            "" => anyhow::bail!(
                "MAREKVS_RESTORE_FROM is set but MAREKVS_RESTORE_MODE is not: set \
                 MAREKVS_RESTORE_MODE=cluster when restoring every node of the cluster \
                 together, or seed/node to join a live cluster from a backup (docs/backup.md)"
            ),
            other => anyhow::bail!(
                "MAREKVS_RESTORE_MODE must be `cluster`, `seed` or `node` (got {other:?})"
            ),
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            RestoreMode::Cluster => "cluster",
            RestoreMode::Seed => "seed",
        }
    }
}

/// Which generation to restore.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RestoreFrom {
    Latest,
    Generation(String),
}

impl RestoreFrom {
    pub fn parse(s: &str) -> anyhow::Result<RestoreFrom> {
        let s = s.trim();
        if s.eq_ignore_ascii_case("latest") {
            return Ok(RestoreFrom::Latest);
        }
        anyhow::ensure!(
            target::is_generation_name(s),
            "MAREKVS_RESTORE_FROM must be `latest` or a generation name like \
             gen-20261206T120000Z (got {s:?})"
        );
        Ok(RestoreFrom::Generation(s.to_string()))
    }
}

/// The restore part of the configuration.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RestoreRequest {
    pub from: RestoreFrom,
    pub mode: RestoreMode,
    /// `MAREKVS_RESTORE_ID`: names one recovery. Each node restores at most
    /// once per id (recorded in the destination). Cluster mode only; empty in
    /// seed mode, where restoring again is always safe (the seed is verified).
    pub id: String,
    /// Seed-mode options; `Some` exactly when `mode` is `Seed`.
    pub seed: Option<SeedOptions>,
    /// `MAREKVS_RESTORE_ALLOW_EXPIRED_TOMBSTONES`: restore a cut older than
    /// half its `gc_grace` anyway (see the module docs).
    pub allow_expired_tombstones: bool,
    /// Exit after restoring, without serving.
    pub only: bool,
}

/// Validate `MAREKVS_RESTORE_ID` (it becomes part of an object key).
pub fn check_restore_id(id: &str) -> anyhow::Result<()> {
    anyhow::ensure!(
        !id.is_empty()
            && id.len() <= 64
            && id
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.')),
        "MAREKVS_RESTORE_ID must be 1-64 characters of [A-Za-z0-9._-] (got {id:?})"
    );
    Ok(())
}

/// `<node_prefix>/restore-<id>.json`: this node already ran restore `id`.
fn consumed_key(node_prefix: &str, id: &str) -> String {
    target::join(node_prefix, &format!("restore-{id}.json"))
}

/// `<data_dir>/restore.pending`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RestoreMarker {
    pub format: u32,
    pub mode: RestoreMode,
    pub generation: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sequence: Option<u64>,
    /// The source's cut (from the sidecar), when known.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_cut_unix_ms: Option<u64>,
    pub started_unix_ms: u64,
    /// Set once the download finished and the local MANIFEST is in place.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub completed_unix_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub restore_id: Option<String>,
    /// Seed mode: the node whose backup this is.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_node: Option<u16>,
    /// Seed mode: bytes of the downloaded checkpoint.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub restored_bytes: Option<u64>,
}

pub fn marker_path(data_dir: &Path) -> PathBuf {
    data_dir.join(MARKER)
}

/// The restore marker, if one exists. An undecodable marker is an error: it
/// means a restore happened and its repairs must not be skipped silently.
pub fn read_marker(data_dir: &Path) -> anyhow::Result<Option<RestoreMarker>> {
    let path = marker_path(data_dir);
    match std::fs::read(&path) {
        Ok(bytes) => Ok(Some(serde_json::from_slice(&bytes).map_err(|e| {
            let node_mode = serde_json::from_slice::<serde_json::Value>(&bytes)
                .ok()
                .is_some_and(|v| v["mode"] == "node");
            if node_mode {
                anyhow::anyhow!(
                    "{}: records a node-mode restore, which this marekvs does not support. \
                     Delete restore.pending and db/ to start empty and bootstrap from the \
                     peers",
                    path.display()
                )
            } else {
                anyhow::anyhow!(
                    "{}: undecodable restore marker ({e}); fix or delete it by hand",
                    path.display()
                )
            }
        })?)),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(anyhow::anyhow!("{}: {e}", path.display())),
    }
}

fn write_marker(data_dir: &Path, m: &RestoreMarker) -> anyhow::Result<()> {
    let bytes = serde_json::to_vec_pretty(m)?;
    catalog::write_durably(&marker_path(data_dir), &bytes)?;
    Ok(())
}

/// The restore marker after finishing a restore whose download completed but
/// was never marked complete (a crash, or a failed marker write, between the
/// two). `restore_from_object_store` writes the local MANIFEST last, so a
/// MANIFEST means the download is whole.
pub fn settle_marker(data_dir: &Path) -> anyhow::Result<Option<RestoreMarker>> {
    let Some(mut m) = read_marker(data_dir)? else {
        return Ok(None);
    };
    let manifest = data_dir
        .join(crate::store::layout::DB_SUBDIR)
        .join(target::MANIFEST);
    if m.completed_unix_ms.is_none() && manifest.exists() {
        tracing::warn!(
            generation = m.generation,
            "completing a restore whose download finished but was not marked complete"
        );
        m.completed_unix_ms = Some(crate::store::now_ms());
        write_marker(data_dir, &m)?;
    }
    Ok(Some(m))
}

pub fn remove_marker(data_dir: &Path) -> std::io::Result<()> {
    match std::fs::remove_file(marker_path(data_dir)) {
        Err(e) if e.kind() != std::io::ErrorKind::NotFound => Err(e),
        _ => Ok(()),
    }
}

/// What [`restore_if_requested`] did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RestoreOutcome {
    /// `MAREKVS_RESTORE_FROM` is unset.
    NotRequested,
    /// The data directory already holds a database.
    Skipped,
    /// This node has no restorable backup (e.g. it was added after the
    /// backups were taken): it starts empty and bootstraps from its peers.
    NoBackup,
    /// This node already ran this restore id; it starts empty and bootstraps
    /// from its peers instead of restoring into the live cluster again.
    AlreadyDone,
    Restored {
        generation: String,
        sidecar: Option<Box<Sidecar>>,
        /// Table files an interrupted download had already put in place.
        reused_files: u64,
        /// Seed mode: download attempts that failed before this one.
        failed_attempts: u32,
    },
    /// Seed mode found no backup worth seeding from (none, too old, another
    /// version, coverage below `MAREKVS_SEED_MIN_COVERAGE_PCT`): the node
    /// starts empty and bootstraps by stream.
    SeedSkipped { reason: String },
    /// Seed mode failed every download attempt; the partial download is
    /// removed and the node starts empty.
    SeedFailed { attempts: u32, error: String },
}

/// Read a whole object, `None` if it does not exist.
pub(crate) fn read_object(store: &dyn Storage, key: &str) -> anyhow::Result<Option<Vec<u8>>> {
    let handle = match store.open_read(key) {
        Ok(h) => h,
        Err(e) if ondadb::storage::is_not_found(&e) => return Ok(None),
        Err(e) => return Err(anyhow::anyhow!("reading {key}: {e:?}")),
    };
    let size = match handle.size() {
        Ok(s) => s,
        Err(e) if ondadb::storage::is_not_found(&e) => return Ok(None),
        Err(e) => return Err(anyhow::anyhow!("reading {key}: {e:?}")),
    };
    let mut buf = vec![0u8; usize::try_from(size)?];
    if size > 0 {
        handle
            .read_exact_at(&mut buf, 0)
            .map_err(|e| anyhow::anyhow!("reading {key}: {e:?}"))?;
    }
    Ok(Some(buf))
}

/// Read and decode a generation's sidecar. `Ok(None)` when absent.
pub(crate) fn read_sidecar(
    store: &dyn Storage,
    gen_prefix: &str,
) -> anyhow::Result<Option<Sidecar>> {
    let key = target::join(gen_prefix, target::SIDECAR);
    match read_object(store, &key)? {
        None => Ok(None),
        Some(bytes) => {
            Ok(Some(serde_json::from_slice(&bytes).map_err(|e| {
                anyhow::anyhow!("{key}: undecodable backup catalog: {e}")
            })?))
        }
    }
}

/// Retry schedule for restore reads: 8 attempts over about two minutes.
const RESTORE_RETRY: RetryPolicy = RetryPolicy {
    attempts: 8,
    base_delay: std::time::Duration::from_secs(1),
};

/// The destination wrapped for restore: every request retries with backoff.
fn retrying(store: Arc<dyn Storage>) -> BackupSink {
    BackupSink::new(
        store,
        Arc::new(AtomicBool::new(false)),
        Arc::new(Progress::default()),
        0,
        RESTORE_RETRY,
    )
}

/// Download the requested generation into `<data_dir>/db` if the data
/// directory holds no database yet. Blocking: call from a blocking thread.
pub fn restore_if_requested(cfg: &BackupConfig, data_dir: &Path) -> anyhow::Result<RestoreOutcome> {
    let Some(req) = cfg.restore.as_ref() else {
        return Ok(RestoreOutcome::NotRequested);
    };
    if req.mode == RestoreMode::Seed {
        return restore_seed(cfg, req, data_dir);
    }
    std::fs::create_dir_all(data_dir)?;
    let db_dir = data_dir.join(crate::store::layout::DB_SUBDIR);
    let previous = settle_marker(data_dir)?;
    if db_dir.join(target::MANIFEST).exists() || data_dir.join(target::MANIFEST).exists() {
        tracing::info!(
            data_dir = %data_dir.display(),
            "MAREKVS_RESTORE_FROM ignored: the data directory already holds a database"
        );
        return Ok(RestoreOutcome::Skipped);
    }
    let migrating = data_dir.join("db.migrating");
    anyhow::ensure!(
        !migrating.exists(),
        "{} exists: an interrupted layout migration of an existing database; refusing to \
         restore over it. Start without MAREKVS_RESTORE_FROM to finish the migration, or \
         move it away",
        migrating.display()
    );

    let store: Arc<dyn Storage> = Arc::new(retrying(cfg.target.open()?));
    let node_prefix = cfg.node_prefix();
    let consumed = consumed_key(&node_prefix, &req.id);
    let resuming = previous
        .as_ref()
        .is_some_and(|m| m.restore_id.as_deref() == Some(req.id.as_str()));
    if !resuming && read_object(store.as_ref(), &consumed)?.is_some() {
        tracing::warn!(
            restore_id = req.id,
            "this node already ran restore {}: starting empty and bootstrapping from the \
             peers instead of restoring into the live cluster again. Remove the restore \
             configuration once the cluster has recovered",
            req.id
        );
        return Ok(RestoreOutcome::AlreadyDone);
    }

    let generation = match &req.from {
        RestoreFrom::Generation(g) => g.clone(),
        RestoreFrom::Latest => {
            let gens = super::list_generations(store.as_ref(), &cfg.target, &node_prefix)?;
            match gens.into_iter().rev().find(|g| g.complete) {
                Some(g) => g.name,
                None => {
                    tracing::warn!(
                        prefix = node_prefix,
                        destination = %cfg.target.describe(),
                        "no restorable backup for this node (added after the backups were \
                         taken?): starting empty and bootstrapping from the peers"
                    );
                    mark_consumed(store.as_ref(), &node_prefix, &consumed, req, None)?;
                    return Ok(RestoreOutcome::NoBackup);
                }
            }
        }
    };
    let gen_prefix = target::join(&node_prefix, &generation);
    let sidecar = read_sidecar(store.as_ref(), &gen_prefix)?;
    match &sidecar {
        Some(s) => {
            check_sidecar(s, cfg)?;
            check_cut_age(s, req, crate::store::now_ms())?;
        }
        None => anyhow::ensure!(
            req.allow_expired_tombstones,
            "backup generation {generation} has no marekvs-backup.json (the backup that \
             wrote it was interrupted after its MANIFEST), so neither its node nor the age \
             of its tombstones can be checked; set MAREKVS_RESTORE_ALLOW_EXPIRED_TOMBSTONES=true \
             to restore it anyway"
        ),
    }

    // A partial download of the same generation is resumed; anything else in
    // db/ is ours to wipe only if a marker says we put it there.
    let resume = previous
        .as_ref()
        .is_some_and(|m| m.generation == generation && m.restore_id.as_deref() == Some(&req.id));
    if db_dir.exists() {
        let empty = std::fs::read_dir(&db_dir)?.next().is_none();
        if resume {
            tracing::warn!(dir = %db_dir.display(), generation, "resuming an interrupted restore");
        } else if previous.is_some() {
            tracing::warn!(dir = %db_dir.display(), "removing the partial download of an interrupted restore");
            std::fs::remove_dir_all(&db_dir)?;
        } else if !empty {
            anyhow::bail!(
                "{} holds files but no database MANIFEST and no restore marker; refusing \
                 to restore over it — move it away first",
                db_dir.display()
            );
        }
    }

    let mut marker = RestoreMarker {
        format: catalog::FORMAT,
        mode: req.mode,
        generation: generation.clone(),
        sequence: sidecar.as_ref().map(|s| s.sequence),
        source_cut_unix_ms: sidecar.as_ref().map(|s| s.cut_unix_ms),
        started_unix_ms: crate::store::now_ms(),
        completed_unix_ms: None,
        restore_id: Some(req.id.clone()),
        source_node: None,
        restored_bytes: None,
    };
    write_marker(data_dir, &marker)?;
    // Any local backup state describes a database this restore replaces: its
    // table ids would collide with the ones the restored database allocates.
    catalog::remove_state(data_dir)?;

    tracing::info!(
        generation,
        mode = req.mode.as_str(),
        restore_id = req.id,
        source = %cfg.target.describe(),
        "restoring the database from backup"
    );
    let started = std::time::Instant::now();
    let source = ResumingSource {
        inner: store.clone(),
        gen_prefix: format!("{}/", gen_prefix.trim_end_matches('/')),
        db_dir: db_dir.clone(),
        reused: AtomicU64::new(0),
    };
    match ondadb::restore_from_object_store(&source, &gen_prefix, &db_dir) {
        Ok(()) => {}
        Err(ondadb::OndaError::NotFound) => anyhow::bail!(
            "backup generation {gen_prefix} has no MANIFEST: it holds no restorable checkpoint"
        ),
        Err(e) => anyhow::bail!("restore from {gen_prefix} failed: {e:?}"),
    }
    marker.completed_unix_ms = Some(crate::store::now_ms());
    write_marker(data_dir, &marker)?;
    tracing::info!(
        generation,
        elapsed_ms = started.elapsed().as_millis() as u64,
        reused_files = source.reused.load(Ordering::Relaxed),
        "restore download complete"
    );
    mark_consumed(
        store.as_ref(),
        &node_prefix,
        &consumed,
        req,
        Some(&generation),
    )?;
    let reused_files = source.reused.load(Ordering::Relaxed);
    drop(source);
    drop(store);
    Ok(RestoreOutcome::Restored {
        generation,
        sidecar: sidecar.map(Box::new),
        reused_files,
        failed_attempts: 0,
    })
}

/// Seed downloads are retried this many times, each from discovery (a
/// generation retired under a slow reader makes a table `NotFound`; the next
/// discovery picks whatever is newest then).
const SEED_ATTEMPTS: u32 = 3;

/// Seed mode (`MAREKVS_RESTORE_MODE=seed|node`): choose a backup, download it
/// into the empty data directory and leave a `seed` marker for `Store::open`,
/// which scrubs the node state the checkpoint carries. Unlike cluster mode
/// there is no one-shot restore id and no tombstone-age refusal: the seed is
/// verified partition by partition against a live co-owner before the node
/// serves (the co-owner's absence of a record drops it), so neither a repeat
/// nor an old cut can bring a deleted key back. Every failure ends in an
/// empty start, never in a refusal to start.
fn restore_seed(
    cfg: &BackupConfig,
    req: &RestoreRequest,
    data_dir: &Path,
) -> anyhow::Result<RestoreOutcome> {
    let opts = req
        .seed
        .as_ref()
        .ok_or_else(|| anyhow::anyhow!("seed restore without seed options"))?;
    std::fs::create_dir_all(data_dir)?;
    let db_dir = data_dir.join(crate::store::layout::DB_SUBDIR);
    let mut previous = settle_marker(data_dir)?;
    if db_dir.join(target::MANIFEST).exists() || data_dir.join(target::MANIFEST).exists() {
        tracing::info!(
            data_dir = %data_dir.display(),
            "MAREKVS_RESTORE_FROM ignored: the data directory already holds a database"
        );
        return Ok(RestoreOutcome::Skipped);
    }
    let migrating = data_dir.join("db.migrating");
    anyhow::ensure!(
        !migrating.exists(),
        "{} exists: an interrupted layout migration of an existing database; refusing to \
         seed over it. Start without MAREKVS_RESTORE_FROM to finish the migration, or move \
         it away",
        migrating.display()
    );
    if previous.is_none() && db_dir.exists() && std::fs::read_dir(&db_dir)?.next().is_some() {
        anyhow::bail!(
            "{} holds files but no database MANIFEST and no restore marker; refusing to \
             seed over it — move it away first (to adopt a copied database, put its MANIFEST \
             in place and write seed.adopt instead)",
            db_dir.display()
        );
    }

    let store: Arc<dyn Storage> = Arc::new(retrying(cfg.target.open()?));
    let mut failed = 0u32;
    let mut last_error = String::new();
    for attempt in 1..=SEED_ATTEMPTS {
        let chosen = match select_seed(store.as_ref(), cfg, req, opts, crate::store::now_ms()) {
            Ok(Ok(c)) => c,
            Ok(Err(reason)) => {
                tracing::warn!(reason, "no backup to seed from: starting empty");
                discard_partial(data_dir, &db_dir)?;
                return Ok(RestoreOutcome::SeedSkipped { reason });
            }
            Err(e) => {
                failed += 1;
                last_error = format!("{e:#}");
                tracing::warn!(attempt, error = last_error, "seed source discovery failed");
                continue;
            }
        };
        let (ranked, sidecar) = chosen;
        let gen_prefix = target::join(
            &cfg.target.node_prefix(&cfg.cluster, ranked.node),
            &ranked.generation,
        );
        let resume = previous.as_ref().is_some_and(|m| {
            m.mode == RestoreMode::Seed
                && m.generation == ranked.generation
                && m.source_node == Some(ranked.node)
        });
        if db_dir.exists() && !resume {
            std::fs::remove_dir_all(&db_dir)?;
        }
        let mut marker = RestoreMarker {
            format: catalog::FORMAT,
            mode: RestoreMode::Seed,
            generation: ranked.generation.clone(),
            sequence: Some(sidecar.sequence),
            source_cut_unix_ms: Some(sidecar.cut_unix_ms),
            started_unix_ms: crate::store::now_ms(),
            completed_unix_ms: None,
            restore_id: None,
            source_node: Some(ranked.node),
            restored_bytes: None,
        };
        write_marker(data_dir, &marker)?;
        catalog::remove_state(data_dir)?;
        tracing::info!(
            source_node = ranked.node,
            generation = ranked.generation,
            coverage_pct = ranked.coverage_pct(),
            covered = ranked.covered,
            future_owned = ranked.future,
            cut_age_secs = crate::store::now_ms().saturating_sub(sidecar.cut_unix_ms) / 1000,
            resume,
            attempt,
            "seeding the database from a backup"
        );
        let started = std::time::Instant::now();
        let source = ResumingSource {
            inner: store.clone(),
            gen_prefix: format!("{}/", gen_prefix.trim_end_matches('/')),
            db_dir: db_dir.clone(),
            reused: AtomicU64::new(0),
        };
        match ondadb::restore_from_object_store(&source, &gen_prefix, &db_dir) {
            Ok(()) => {
                let bytes = crate::seed::dir_bytes(&db_dir);
                marker.completed_unix_ms = Some(crate::store::now_ms());
                marker.restored_bytes = Some(bytes);
                write_marker(data_dir, &marker)?;
                let elapsed = started.elapsed();
                tracing::info!(
                    source_node = ranked.node,
                    generation = ranked.generation,
                    bytes,
                    elapsed_ms = elapsed.as_millis() as u64,
                    mib_per_sec = format!(
                        "{:.1}",
                        bytes as f64 / 1_048_576.0 / elapsed.as_secs_f64().max(1e-3)
                    ),
                    reused_files = source.reused.load(Ordering::Relaxed),
                    "seed download complete"
                );
                let reused_files = source.reused.load(Ordering::Relaxed);
                return Ok(RestoreOutcome::Restored {
                    generation: ranked.generation,
                    sidecar: Some(Box::new(sidecar)),
                    reused_files,
                    failed_attempts: failed,
                });
            }
            Err(e) => {
                failed += 1;
                last_error = format!("restore from {gen_prefix} failed: {e:?}");
                tracing::warn!(attempt, error = last_error, "seed download failed");
                // The next attempt re-discovers; a partial download of a
                // generation it no longer picks is wiped then.
                previous = Some(marker);
            }
        }
    }
    tracing::error!(
        attempts = failed,
        error = last_error,
        "seeding failed: starting empty and bootstrapping from the peers"
    );
    discard_partial(data_dir, &db_dir)?;
    Ok(RestoreOutcome::SeedFailed {
        attempts: failed,
        error: last_error,
    })
}

/// Remove a seed download that will not be used, and its marker.
fn discard_partial(data_dir: &Path, db_dir: &Path) -> anyhow::Result<()> {
    if db_dir.exists() && !db_dir.join(target::MANIFEST).exists() {
        std::fs::remove_dir_all(db_dir)?;
    }
    remove_marker(data_dir)?;
    Ok(())
}

/// Rank every usable backup (module `seed_source`). `Ok(Err(reason))` when
/// there is nothing worth seeding from.
fn select_seed(
    store: &dyn Storage,
    cfg: &BackupConfig,
    req: &RestoreRequest,
    opts: &SeedOptions,
    now_ms: u64,
) -> anyhow::Result<Result<(Ranked, Sidecar), String>> {
    let nodes: Vec<u16> = match opts.source.node(cfg.node_id) {
        Some(n) => vec![n],
        None => {
            let base = cfg.target.cluster_prefix(&cfg.cluster);
            let mut nodes: Vec<u16> = super::list_all_prefixes(store, &base)?
                .iter()
                .filter_map(|p| seed_source::node_of_prefix(target::leaf(p)))
                .collect();
            nodes.sort_unstable();
            nodes.dedup();
            nodes
        }
    };
    let zone = marekvs_cluster::self_zone();
    let spread = marekvs_cluster::zone_spread_enabled();
    let mut ranked = Vec::new();
    let mut sidecars = Vec::new();
    for node in nodes {
        let prefix = cfg.target.node_prefix(&cfg.cluster, node);
        let gens = super::list_generations(store, &cfg.target, &prefix)?;
        let gen = match &req.from {
            RestoreFrom::Generation(g) => gens.iter().find(|x| &x.name == g && x.complete),
            // Lexicographically greatest with a MANIFEST: the newest may be a
            // full upload still in progress.
            RestoreFrom::Latest => gens.iter().rev().find(|g| g.complete),
        };
        let Some(gen) = gen else {
            tracing::info!(node, "seed candidate has no restorable generation");
            continue;
        };
        let Some(sidecar) = read_sidecar(store, &target::join(&prefix, &gen.name))? else {
            tracing::info!(
                node,
                generation = gen.name,
                "seed candidate has no catalog; skipped"
            );
            continue;
        };
        match seed_source::assess(
            &sidecar,
            cfg.node_id,
            zone.clone(),
            spread,
            &cfg.cluster,
            opts,
            now_ms,
        ) {
            Ok(r) => {
                tracing::info!(
                    node,
                    generation = gen.name,
                    coverage_pct = r.coverage_pct(),
                    "seed candidate"
                );
                ranked.push(r);
                sidecars.push(sidecar);
            }
            Err(why) => {
                tracing::info!(node, generation = gen.name, ?why, "seed candidate rejected")
            }
        }
    }
    if ranked.is_empty() {
        return Ok(Err(format!(
            "no usable backup under {} (source {:?})",
            cfg.target.cluster_prefix(&cfg.cluster),
            opts.source
        )));
    }
    let best_pct = ranked.iter().map(Ranked::coverage_pct).max().unwrap_or(0);
    let Some(choice) = seed_source::choose(ranked, cfg.node_id, opts.min_coverage_pct) else {
        return Ok(Err(format!(
            "best estimated coverage {best_pct}% is below MAREKVS_SEED_MIN_COVERAGE_PCT={}",
            opts.min_coverage_pct
        )));
    };
    let sidecar = sidecars
        .into_iter()
        .find(|s| s.node_id == choice.node && s.generation == choice.generation)
        .ok_or_else(|| anyhow::anyhow!("chosen seed lost its catalog"))?;
    Ok(Ok((choice, sidecar)))
}

/// Record in the destination that this node ran restore `req.id`.
fn mark_consumed(
    store: &dyn Storage,
    node_prefix: &str,
    key: &str,
    req: &RestoreRequest,
    generation: Option<&str>,
) -> anyhow::Result<()> {
    let body = serde_json::json!({
        "restore_id": req.id,
        "generation": generation,
        "unix_ms": crate::store::now_ms(),
    });
    store
        .ensure_dir(node_prefix)
        .and_then(|()| store.put_object(key, body.to_string().as_bytes()))
        .map_err(|e| {
            anyhow::anyhow!(
                "recording restore {} as done ({key}): {e:?}; without it a later pod with \
                 this configuration could restore again",
                req.id
            )
        })?;
    Ok(())
}

/// Refuse a cut whose tombstones may expire before the restored cluster has
/// converged (module docs, "Tombstone age").
pub fn check_cut_age(s: &Sidecar, req: &RestoreRequest, now_ms: u64) -> anyhow::Result<()> {
    let age_ms = now_ms.saturating_sub(s.cut_unix_ms);
    let limit_ms = s.gc_grace_secs.saturating_mul(1000) / 2;
    if age_ms <= limit_ms {
        return Ok(());
    }
    if req.allow_expired_tombstones {
        tracing::warn!(
            generation = s.generation,
            age_secs = age_ms / 1000,
            gc_grace_secs = s.gc_grace_secs,
            "restoring a backup older than half its gc_grace \
             (MAREKVS_RESTORE_ALLOW_EXPIRED_TOMBSTONES): keys deleted between the earliest \
             and the latest cut of the restored backups may come back"
        );
        return Ok(());
    }
    anyhow::bail!(
        "backup {} was cut {}s ago, more than half its gc_grace ({}s): its tombstones expire \
         (they carry an absolute ondaDB TTL) before the cluster can converge, so keys deleted \
         between the earliest and the latest cut of the restored backups would come back. \
         Set MAREKVS_RESTORE_ALLOW_EXPIRED_TOMBSTONES=true to restore anyway and accept that",
        s.generation,
        age_ms / 1000,
        s.gc_grace_secs
    )
}

/// The restore source: table files that an interrupted download of the same
/// generation already put in place are served from disk instead of fetched
/// again. Sound because a generation's table objects are immutable (a table id
/// is never reused within a database) and ondaDB writes each file through a
/// temp file and a rename, so a file under its final name is whole. The
/// MANIFEST is always fetched.
#[derive(Debug)]
struct ResumingSource {
    inner: Arc<dyn Storage>,
    /// `<gen_prefix>/`.
    gen_prefix: String,
    db_dir: PathBuf,
    reused: AtomicU64,
}

impl ResumingSource {
    fn local(&self, key: &str) -> Option<PathBuf> {
        let rest = key.strip_prefix(&self.gen_prefix)?;
        if !rest.contains('/') || rest.contains("..") {
            return None; // MANIFEST, catalog
        }
        let path = self.db_dir.join(rest);
        path.is_file().then_some(path)
    }
}

impl Storage for ResumingSource {
    fn open_read(&self, path: &str) -> ondadb::Result<Arc<dyn ondadb::storage::ReadHandle>> {
        if let Some(local) = self.local(path) {
            if let Ok(f) = std::fs::File::open(&local) {
                self.reused.fetch_add(1, Ordering::Relaxed);
                return Ok(Arc::new(LocalFile(f)));
            }
        }
        self.inner.open_read(path)
    }
    fn create(&self, path: &str) -> ondadb::Result<Box<dyn ondadb::storage::StorageWriter>> {
        self.inner.create(path)
    }
    fn ensure_dir(&self, dir: &str) -> ondadb::Result<()> {
        self.inner.ensure_dir(dir)
    }
    fn delete(&self, path: &str) -> ondadb::Result<()> {
        self.inner.delete(path)
    }
    fn rename(&self, from: &str, to: &str) -> ondadb::Result<()> {
        self.inner.rename(from, to)
    }
    fn list(&self, dir: &str) -> ondadb::Result<Vec<String>> {
        self.inner.list(dir)
    }
    fn supports_mmap(&self) -> bool {
        false
    }
    fn release(&self, path: &str) {
        self.inner.release(path)
    }
    fn put_object(&self, path: &str, data: &[u8]) -> ondadb::Result<ondadb::ObjectInfo> {
        self.inner.put_object(path, data)
    }
    fn create_if_absent(&self, path: &str, data: &[u8]) -> ondadb::Result<ondadb::CreateOutcome> {
        self.inner.create_if_absent(path, data)
    }
    fn list_prefixes(
        &self,
        prefix: &str,
        token: Option<&str>,
        limit: usize,
    ) -> ondadb::Result<ondadb::PrefixPage> {
        self.inner.list_prefixes(prefix, token, limit)
    }
    fn is_read_only(&self) -> bool {
        true
    }
}

struct LocalFile(std::fs::File);

impl ondadb::storage::ReadHandle for LocalFile {
    fn read_exact_at(&self, buf: &mut [u8], offset: u64) -> ondadb::Result<()> {
        use std::os::unix::fs::FileExt;
        self.0.read_exact_at(buf, offset)?;
        Ok(())
    }
    fn size(&self) -> ondadb::Result<u64> {
        Ok(self.0.metadata()?.len())
    }
}

/// The pre-checks a sidecar allows.
fn check_sidecar(s: &Sidecar, cfg: &BackupConfig) -> anyhow::Result<()> {
    anyhow::ensure!(
        s.node_id == cfg.node_id,
        "backup {} was taken by node {} but this is node {}: restoring onto another node \
         id is not supported",
        s.generation,
        s.node_id,
        cfg.node_id
    );
    anyhow::ensure!(
        s.cluster == cfg.cluster,
        "backup {} belongs to cluster {:?}, this node is in {:?}",
        s.generation,
        s.cluster,
        cfg.cluster
    );
    let unknown = s.format_capabilities & !ondadb::format::KNOWN_CAPS;
    anyhow::ensure!(
        unknown == 0,
        "backup {} uses ondaDB format capabilities {unknown:#x} this marekvs {} cannot read \
         (written by marekvs {}); restore with that version or newer",
        s.generation,
        env!("CARGO_PKG_VERSION"),
        s.marekvs_version
    );
    if s.format > catalog::FORMAT {
        tracing::warn!(
            format = s.format,
            "backup catalog written by a newer marekvs; proceeding on the ondaDB MANIFEST"
        );
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_modes_and_sources() {
        assert_eq!(RestoreMode::parse("Cluster").unwrap(), RestoreMode::Cluster);
        assert_eq!(RestoreMode::parse("node").unwrap(), RestoreMode::Seed);
        assert_eq!(RestoreMode::parse("SEED").unwrap(), RestoreMode::Seed);
        let unset = RestoreMode::parse("").unwrap_err().to_string();
        assert!(unset.contains("MAREKVS_RESTORE_MODE=cluster"), "{unset}");
        assert!(RestoreMode::parse("all").is_err());
        assert_eq!(RestoreFrom::parse("LATEST").unwrap(), RestoreFrom::Latest);
        assert_eq!(
            RestoreFrom::parse("gen-20261206T120000Z").unwrap(),
            RestoreFrom::Generation("gen-20261206T120000Z".into())
        );
        assert!(RestoreFrom::parse("yesterday").is_err());
    }

    #[test]
    fn marker_round_trips() {
        let dir = tempfile::tempdir().unwrap();
        assert!(read_marker(dir.path()).unwrap().is_none());
        let m = RestoreMarker {
            format: 1,
            mode: RestoreMode::Cluster,
            generation: "gen-20261206T120000Z".into(),
            sequence: Some(3),
            source_cut_unix_ms: Some(5),
            started_unix_ms: 6,
            completed_unix_ms: None,
            restore_id: Some("r1".into()),
            source_node: None,
            restored_bytes: None,
        };
        write_marker(dir.path(), &m).unwrap();
        assert_eq!(read_marker(dir.path()).unwrap().unwrap(), m);
        std::fs::write(marker_path(dir.path()), b"garbage").unwrap();
        assert!(read_marker(dir.path()).is_err());
        remove_marker(dir.path()).unwrap();
        assert!(read_marker(dir.path()).unwrap().is_none());
    }
}
