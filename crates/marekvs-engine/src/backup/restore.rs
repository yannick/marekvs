//! Restore start-up mode (`MAREKVS_RESTORE_FROM`).
//!
//! Runs in the server before `Store::open`, on a blocking thread:
//!
//! 1. If the data directory already holds a database, do nothing: the
//!    variable is safe to leave in a StatefulSet template, only pods with an
//!    empty volume restore.
//! 2. Resolve the generation (`latest` = newest with a MANIFEST), read its
//!    `marekvs-backup.json`, refuse a foreign node id or cluster, or a format
//!    this binary cannot read.
//! 3. Write `<data_dir>/restore.pending`, then download into `<data_dir>/db`
//!    with `restore_from_object_store`, which writes the local MANIFEST last.
//!    An interrupted download leaves no MANIFEST and the marker; the next start
//!    wipes the partial directory and retries.
//! 4. `Store::open` sees the marker ([`read_marker`]) and exposes it as
//!    `Store::restored`; the replication layer applies the repairs a rolled-back
//!    node needs before it reads `ring:hw` and `alive:last`, and the marker is
//!    removed once the node has finished joining.

use std::path::{Path, PathBuf};

use ondadb::Storage;
use serde::{Deserialize, Serialize};

use super::catalog::{self, Sidecar};
use super::target;
use super::BackupConfig;

/// Marker file name inside the data directory.
pub const MARKER: &str = "restore.pending";

/// What a restore is for (see `docs/backup.md`).
///
/// Only `cluster` exists. Restoring a single node into a live cluster
/// (`node`) is deliberately left to bootstrap-from-checkpoint (plan 02), which
/// adds it as its seed mode with the node's own backup as the source: a
/// variant here, the meta scrub, the non-owned purge and the one-pass sync
/// there. Until then `MAREKVS_RESTORE_MODE=node` is refused with an error.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum RestoreMode {
    /// Every node restored together: the restored data is the authority.
    Cluster,
}

impl RestoreMode {
    pub fn parse(s: &str) -> anyhow::Result<RestoreMode> {
        match s.trim().to_ascii_lowercase().as_str() {
            "cluster" => Ok(RestoreMode::Cluster),
            "node" => anyhow::bail!(
                "MAREKVS_RESTORE_MODE=node is not yet supported: restoring one node into a \
                 live cluster is planned as bootstrap-from-checkpoint. Start the node on \
                 an empty volume without MAREKVS_RESTORE_FROM and it bootstraps from its \
                 peers"
            ),
            "" => anyhow::bail!(
                "MAREKVS_RESTORE_FROM is set but MAREKVS_RESTORE_MODE is not: set \
                 MAREKVS_RESTORE_MODE=cluster when restoring every node of the cluster \
                 together (docs/backup.md)"
            ),
            other => anyhow::bail!("MAREKVS_RESTORE_MODE must be `cluster` (got {other:?})"),
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            RestoreMode::Cluster => "cluster",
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
    /// Exit after restoring, without serving.
    pub only: bool,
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
            anyhow::anyhow!(
                "{}: undecodable restore marker ({e}); fix or delete it by hand",
                path.display()
            )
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
    Restored {
        generation: String,
        sidecar: Option<Box<Sidecar>>,
    },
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

/// Download the requested generation into `<data_dir>/db` if the data
/// directory holds no database yet. Blocking: call from a blocking thread.
pub fn restore_if_requested(cfg: &BackupConfig, data_dir: &Path) -> anyhow::Result<RestoreOutcome> {
    let Some(req) = cfg.restore.as_ref() else {
        return Ok(RestoreOutcome::NotRequested);
    };
    let db_dir = data_dir.join(crate::store::layout::DB_SUBDIR);
    if db_dir.join(target::MANIFEST).exists() || data_dir.join(target::MANIFEST).exists() {
        tracing::info!(
            data_dir = %data_dir.display(),
            "MAREKVS_RESTORE_FROM ignored: the data directory already holds a database"
        );
        return Ok(RestoreOutcome::Skipped);
    }
    std::fs::create_dir_all(data_dir)?;
    let previous = read_marker(data_dir)?;
    if db_dir.exists() {
        let empty = std::fs::read_dir(&db_dir)?.next().is_none();
        if previous.is_some() {
            // Our own interrupted download: start it over from a clean slate
            // rather than mix objects of two attempts (they may even be two
            // different generations, if `latest` moved meanwhile).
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

    let store = cfg.target.open()?;
    let node_prefix = cfg.node_prefix();
    let generation = match &req.from {
        RestoreFrom::Generation(g) => g.clone(),
        RestoreFrom::Latest => {
            let gens = super::list_generations(store.as_ref(), &cfg.target, &node_prefix)?;
            gens.into_iter()
                .rev()
                .find(|g| g.complete)
                .map(|g| g.name)
                .ok_or_else(|| {
                    anyhow::anyhow!(
                        "no restorable backup generation under {node_prefix} ({})",
                        cfg.target.describe()
                    )
                })?
        }
    };
    let gen_prefix = target::join(&node_prefix, &generation);
    let sidecar = read_sidecar(store.as_ref(), &gen_prefix)?;
    match &sidecar {
        Some(s) => check_sidecar(s, cfg)?,
        None => tracing::warn!(
            generation,
            "backup generation has no marekvs-backup.json (the backup that wrote it was \
             interrupted after its MANIFEST); restoring without the pre-checks"
        ),
    }

    let mut marker = RestoreMarker {
        format: catalog::FORMAT,
        mode: req.mode,
        generation: generation.clone(),
        sequence: sidecar.as_ref().map(|s| s.sequence),
        source_cut_unix_ms: sidecar.as_ref().map(|s| s.cut_unix_ms),
        started_unix_ms: crate::store::now_ms(),
        completed_unix_ms: None,
    };
    write_marker(data_dir, &marker)?;
    // Any local backup state describes a database this restore replaces: its
    // table ids would collide with the ones the restored database allocates.
    catalog::remove_state(data_dir)?;

    tracing::info!(
        generation,
        mode = req.mode.as_str(),
        source = %cfg.target.describe(),
        "restoring the database from backup"
    );
    let started = std::time::Instant::now();
    match ondadb::restore_from_object_store(store.as_ref(), &gen_prefix, &db_dir) {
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
        "restore download complete"
    );
    drop(store);
    Ok(RestoreOutcome::Restored {
        generation,
        sidecar: sidecar.map(Box::new),
    })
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
        let node = RestoreMode::parse("node").unwrap_err().to_string();
        assert!(node.contains("not yet supported"), "{node}");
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
        };
        write_marker(dir.path(), &m).unwrap();
        assert_eq!(read_marker(dir.path()).unwrap().unwrap(), m);
        std::fs::write(marker_path(dir.path()), b"garbage").unwrap();
        assert!(read_marker(dir.path()).is_err());
        remove_marker(dir.path()).unwrap();
        assert!(read_marker(dir.path()).unwrap().is_none());
    }
}
