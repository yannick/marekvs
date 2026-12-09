//! Seed mode: a node that starts from somebody's checkpoint (design/06 §Join
//! from a checkpoint, plan 02).
//!
//! A seed is an **untrusted warm cache**. It arrives either as an object-store
//! backup downloaded by the restore path (`MAREKVS_RESTORE_MODE=seed`, which
//! leaves a `restore.pending` marker with mode `seed`) or as a database
//! directory an operator placed at `<data_dir>/db` together with the one-shot
//! file `<data_dir>/seed.adopt` (a volume clone, an `rsync` of `DB::backup`).
//!
//! This module owns the storage half:
//!
//! - [`SeedTrigger`]: which of the two asked for seeding.
//! - [`scrub_meta`]: on the first open, delete **every** key of the `meta`
//!   family in one transaction and write [`SeedState`] under
//!   [`SEED_STATE_KEY`]. `meta` describes the node that wrote it (store epoch,
//!   ring high-water mark, per-origin cursors, liveness heartbeat, unfinished
//!   bootstraps, last-known peers, cold-purge markers); none of it is true of
//!   this node, including when the source is this node's own earlier
//!   incarnation. `Store::open` then mints a fresh store epoch.
//! - [`SeedState`]: what the replication layer reads to enter seed mode, and
//!   where it records verified partitions so a restart does not repeat them.
//!
//! The replication half (verify each future-owned partition against a live
//! co-owner, drop what the co-owner lacks, purge partitions the node will not
//! own) is in `marekvs-repl`'s `seed` module.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use ondadb::{ColumnFamily, DB};

/// `meta` key holding [`SeedState`]. Present exactly while seed mode holds
/// the join gate.
pub const SEED_STATE_KEY: &[u8] = b"seed:state";

/// Operator-written one-shot marker next to an adopted `db/` directory.
pub const ADOPT_FILE: &str = "seed.adopt";

const STATE_VERSION: u8 = 2;
/// version + source + cut + restore + bytes.
const HEADER_LEN: usize = 1 + 2 + 8 + 8 + 8;
const UNKNOWN_NODE: u16 = u16::MAX;

/// Seed-mode state persisted in `meta` under [`SEED_STATE_KEY`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SeedState {
    /// Node whose checkpoint this is, when known.
    pub source_node: Option<u16>,
    /// The checkpoint's cut in Unix ms (a lower bound), 0 = unknown.
    pub cut_unix_ms: u64,
    /// When this node opened the seed.
    pub restored_unix_ms: u64,
    /// Bytes downloaded or adopted (0 = unknown).
    pub restored_bytes: u64,
    /// Partitions in sync with a live co-owner, with the Unix ms they were
    /// last brought in sync (verified, or streamed). Seed mode receives no
    /// replication, so a partition is current only as of that time: one
    /// synced too long ago is synced again before the node serves it.
    pub verified: Vec<(u16, u64)>,
}

impl SeedState {
    /// Version, header, then a u16 count and `(pid u16, ms u64)` pairs.
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(HEADER_LEN + 2 + self.verified.len() * 10);
        out.push(STATE_VERSION);
        out.extend_from_slice(&self.source_node.unwrap_or(UNKNOWN_NODE).to_be_bytes());
        out.extend_from_slice(&self.cut_unix_ms.to_be_bytes());
        out.extend_from_slice(&self.restored_unix_ms.to_be_bytes());
        out.extend_from_slice(&self.restored_bytes.to_be_bytes());
        out.extend_from_slice(&(self.verified.len() as u16).to_be_bytes());
        for &(pid, ms) in &self.verified {
            out.extend_from_slice(&pid.to_be_bytes());
            out.extend_from_slice(&ms.to_be_bytes());
        }
        out
    }

    /// `None` for anything this version did not write. The caller treats an
    /// undecodable state as "seed mode, nothing verified" — never as "no seed".
    pub fn decode(b: &[u8]) -> Option<SeedState> {
        if b.len() < HEADER_LEN + 2 || b[0] != STATE_VERSION {
            return None;
        }
        let u64_at = |i: usize| u64::from_be_bytes(b[i..i + 8].try_into().unwrap());
        let node = u16::from_be_bytes([b[1], b[2]]);
        let n = u16::from_be_bytes([b[HEADER_LEN], b[HEADER_LEN + 1]]) as usize;
        let body = &b[HEADER_LEN + 2..];
        if body.len() != n * 10 {
            return None;
        }
        let verified = body
            .as_chunks::<10>()
            .0
            .iter()
            .map(|c| {
                (
                    u16::from_be_bytes([c[0], c[1]]),
                    u64::from_be_bytes(c[2..10].try_into().unwrap()),
                )
            })
            .filter(|(pid, _)| *pid < marekvs_core::ikey::PARTITIONS)
            .collect();
        Some(SeedState {
            source_node: (node != UNKNOWN_NODE).then_some(node),
            cut_unix_ms: u64_at(3),
            restored_unix_ms: u64_at(11),
            restored_bytes: u64_at(19),
            verified,
        })
    }
}

/// What asked this boot to treat the database as a seed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SeedTrigger {
    /// The restore path downloaded a backup in seed mode.
    Restore {
        source_node: Option<u16>,
        cut_unix_ms: Option<u64>,
        restored_bytes: Option<u64>,
    },
    /// `<data_dir>/seed.adopt` next to an operator-placed `db/`.
    Adopt {
        source_node: Option<u16>,
        cut_unix_ms: Option<u64>,
    },
}

impl SeedTrigger {
    pub fn initial_state(&self, now_ms: u64, db_bytes: u64) -> SeedState {
        let (source_node, cut, bytes) = match self {
            SeedTrigger::Restore {
                source_node,
                cut_unix_ms,
                restored_bytes,
            } => (
                *source_node,
                *cut_unix_ms,
                restored_bytes.unwrap_or(db_bytes),
            ),
            SeedTrigger::Adopt {
                source_node,
                cut_unix_ms,
            } => (*source_node, *cut_unix_ms, db_bytes),
        };
        SeedState {
            source_node,
            cut_unix_ms: cut.unwrap_or(0),
            restored_unix_ms: now_ms,
            restored_bytes: bytes,
            verified: Vec::new(),
        }
    }

    pub fn as_str(&self) -> &'static str {
        match self {
            SeedTrigger::Restore { .. } => "restore",
            SeedTrigger::Adopt { .. } => "adopt",
        }
    }
}

pub fn adopt_path(data_dir: &Path) -> PathBuf {
    data_dir.join(ADOPT_FILE)
}

/// Parse `seed.adopt`: `<source node id|unknown> [<cut unix ms|unknown>]`,
/// whitespace separated; an empty file means both unknown.
pub fn parse_adopt(text: &str) -> anyhow::Result<(Option<u16>, Option<u64>)> {
    let mut it = text.split_whitespace();
    let node = match it.next() {
        None | Some("unknown") => None,
        Some(v) => Some(v.parse::<u16>().map_err(|_| {
            anyhow::anyhow!("{ADOPT_FILE}: source node must be a node id or `unknown` (got {v:?})")
        })?),
    };
    let cut = match it.next() {
        None | Some("unknown") => None,
        Some(v) => Some(v.parse::<u64>().map_err(|_| {
            anyhow::anyhow!("{ADOPT_FILE}: cut must be Unix milliseconds or `unknown` (got {v:?})")
        })?),
    };
    anyhow::ensure!(
        it.next().is_none(),
        "{ADOPT_FILE}: expected `<source node|unknown> [<cut unix ms|unknown>]`"
    );
    Ok((node, cut))
}

/// Read `seed.adopt` if present.
pub fn read_adopt(data_dir: &Path) -> anyhow::Result<Option<SeedTrigger>> {
    let path = adopt_path(data_dir);
    match std::fs::read_to_string(&path) {
        Ok(text) => {
            let (source_node, cut_unix_ms) = parse_adopt(&text)?;
            Ok(Some(SeedTrigger::Adopt {
                source_node,
                cut_unix_ms,
            }))
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(anyhow::anyhow!("{}: {e}", path.display())),
    }
}

pub fn remove_adopt(data_dir: &Path) -> std::io::Result<()> {
    match std::fs::remove_file(adopt_path(data_dir)) {
        Err(e) if e.kind() != std::io::ErrorKind::NotFound => Err(e),
        _ => Ok(()),
    }
}

/// Delete every key of `meta` and write `state`, in one transaction. Returns
/// the number of keys deleted. Idempotent: a crash before the caller removes
/// its trigger repeats it with the same result.
pub fn scrub_meta(db: &DB, meta: &Arc<ColumnFamily>, state: &SeedState) -> anyhow::Result<usize> {
    let keys: Vec<Vec<u8>> = {
        let txn = db.begin();
        let mut it = txn.new_iterator(meta);
        it.seek_to_first();
        let mut keys = Vec::new();
        while it.valid() {
            keys.push(it.key().to_vec());
            it.next();
        }
        if let Some(e) = it.err() {
            anyhow::bail!("seed scrub: cannot list the meta family ({e:?})");
        }
        keys
    };
    let mut txn = db.begin();
    for k in &keys {
        txn.delete(meta, k)
            .map_err(|e| anyhow::anyhow!("seed scrub: delete failed: {e:?}"))?;
    }
    txn.put(meta, SEED_STATE_KEY, &state.encode(), Duration::ZERO)
        .map_err(|e| anyhow::anyhow!("seed scrub: put failed: {e:?}"))?;
    txn.commit()
        .map_err(|e| anyhow::anyhow!("seed scrub: commit failed: {e:?}"))?;
    db.sync_wal()
        .map_err(|e| anyhow::anyhow!("seed scrub: sync failed: {e:?}"))?;
    Ok(keys.len())
}

/// The seed state, if seed mode is active.
pub fn read_state(db: &DB, meta: &Arc<ColumnFamily>) -> Option<SeedState> {
    match db.get(meta, SEED_STATE_KEY) {
        Ok(v) => Some(SeedState::decode(&v).unwrap_or_else(|| {
            tracing::warn!("undecodable seed:state; treating every partition as unverified");
            SeedState {
                source_node: None,
                cut_unix_ms: 0,
                restored_unix_ms: 0,
                restored_bytes: 0,
                verified: Vec::new(),
            }
        })),
        Err(_) => None,
    }
}

/// Total size of the regular files under `dir` (best effort).
pub fn dir_bytes(dir: &Path) -> u64 {
    let mut total = 0;
    let Ok(entries) = std::fs::read_dir(dir) else {
        return 0;
    };
    for e in entries.flatten() {
        match e.metadata() {
            Ok(m) if m.is_dir() => total += dir_bytes(&e.path()),
            Ok(m) => total += m.len(),
            Err(_) => {}
        }
    }
    total
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn state_round_trips() {
        let s = SeedState {
            source_node: Some(3),
            cut_unix_ms: 1_765_000_000_000,
            restored_unix_ms: 1_765_000_100_000,
            restored_bytes: 12345,
            verified: vec![(0, 1), (7, 1_765_000_200_000), (8, 9), (4095, u64::MAX)],
        };
        assert_eq!(SeedState::decode(&s.encode()).unwrap(), s);
        // A truncated or older-version state is undecodable (the caller then
        // treats every partition as unverified, never as "no seed").
        let enc = s.encode();
        assert!(SeedState::decode(&enc[..enc.len() - 1]).is_none());
        let mut v1 = enc.clone();
        v1[0] = 1;
        assert!(SeedState::decode(&v1).is_none());
        let unknown = SeedState {
            source_node: None,
            verified: Vec::new(),
            ..s
        };
        assert_eq!(SeedState::decode(&unknown.encode()).unwrap(), unknown);
        assert!(SeedState::decode(b"garbage").is_none());
    }

    #[test]
    fn adopt_marker_parses() {
        assert_eq!(parse_adopt("").unwrap(), (None, None));
        assert_eq!(parse_adopt("unknown").unwrap(), (None, None));
        assert_eq!(parse_adopt("2").unwrap(), (Some(2), None));
        assert_eq!(
            parse_adopt("2 1765000000000\n").unwrap(),
            (Some(2), Some(1_765_000_000_000))
        );
        assert_eq!(parse_adopt("unknown 17").unwrap(), (None, Some(17)));
        assert!(parse_adopt("node-2").is_err());
        assert!(parse_adopt("2 yesterday").is_err());
        assert!(parse_adopt("2 3 4").is_err());
    }
}
