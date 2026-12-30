//! The two JSON records a backup keeps beside ondaDB's MANIFEST.
//!
//! - [`Sidecar`] (`marekvs-backup.json`, in the object store, one per
//!   generation, rewritten after every successful backup): what the latest
//!   restorable checkpoint of the generation is and where it came from. Read
//!   by `BACKUP LIST`, by the restore pre-checks, and by plan 02 (bootstrap
//!   from a checkpoint) on a joining node. Informational only: the ondaDB
//!   MANIFEST stays the sole commit marker.
//! - [`LocalState`] (`<data_dir>/backup-state.json`): the parent of the next
//!   incremental and the objects waiting out the prune grace. Kept beside
//!   `db/`, deliberately not in the `meta` family — state inside the database
//!   would be captured by the checkpoint and come back stale after a restore.

use std::path::{Path, PathBuf};

use ondadb::{CheckpointTable, ObjectCheckpoint};
use serde::{Deserialize, Serialize};

/// Current sidecar / state format.
pub const FORMAT: u32 = 1;

/// Name of the local state file inside the data directory.
pub const STATE_FILE: &str = "backup-state.json";

/// One cluster member at the cut.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MemberRec {
    pub node: u16,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub zone: Option<String>,
    /// `joining` | `active` | `leaving`.
    pub phase: String,
}

/// Cluster placement at the cut, as the node saw it.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ClusterSnapshot {
    pub replicas_n: usize,
    pub members: Vec<MemberRec>,
    /// Partitions this node homed.
    pub owned_pids: Vec<u16>,
    /// The node was `Active` (not joining, leaving or in a gc_grace rejoin).
    pub serving: bool,
}

/// `marekvs-backup.json`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Sidecar {
    pub format: u32,
    pub cluster: String,
    pub node_id: u16,
    pub store_epoch: u64,
    pub marekvs_version: String,
    pub generation: String,
    /// Ordinal within the generation: 0 is the full backup, then 1, 2, ...
    pub sequence: u64,
    /// `full` | `incremental`.
    pub kind: String,
    /// Wall-clock ms read immediately **before** the checkpoint call: a lower
    /// bound on the cut.
    pub cut_unix_ms: u64,
    /// HLC read at the same moment, also a lower bound.
    pub cut_hlc: u64,
    pub completed_unix_ms: u64,
    /// The source's tombstone retention.
    pub gc_grace_secs: u64,
    /// ondaDB format capability word of the source database.
    pub format_capabilities: u64,
    pub global_seq: u64,
    pub next_file_id: u64,
    /// Objects (klog + vlog + MANIFEST) the checkpoint consists of.
    pub objects: u64,
    /// Total bytes of those objects (excluding the MANIFEST).
    pub total_bytes: u64,
    /// What this particular backup uploaded.
    pub uploaded_objects: u64,
    pub uploaded_bytes: u64,
    /// Owned-partition bitmap at the cut: 4096 bits, little-endian bit order
    /// within each byte (pid p is bit `p % 8` of byte `p / 8`), standard
    /// base64. Absent when the node had no cluster view.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owned_partitions: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub replicas_n: Option<usize>,
    #[serde(default)]
    pub members: Vec<MemberRec>,
}

/// A table of a checkpoint, as stored in the local state.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TableRec {
    pub cf: String,
    pub id: u64,
    pub level: u32,
    pub max_seq: u64,
    pub klog_size: u64,
    pub vlog_size: u64,
}

impl From<&CheckpointTable> for TableRec {
    fn from(t: &CheckpointTable) -> Self {
        TableRec {
            cf: t.cf.clone(),
            id: t.id,
            level: t.level,
            max_seq: t.max_seq,
            klog_size: t.klog_size,
            vlog_size: t.vlog_size,
        }
    }
}

impl From<&TableRec> for CheckpointTable {
    fn from(t: &TableRec) -> Self {
        CheckpointTable {
            cf: t.cf.clone(),
            id: t.id,
            level: t.level,
            max_seq: t.max_seq,
            klog_size: t.klog_size,
            vlog_size: t.vlog_size,
        }
    }
}

/// The last successful checkpoint of the current generation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ParentRec {
    pub global_seq: u64,
    pub next_file_id: u64,
    pub tables: Vec<TableRec>,
}

impl ParentRec {
    pub fn from_checkpoint(c: &ObjectCheckpoint) -> ParentRec {
        ParentRec {
            global_seq: c.global_seq,
            next_file_id: c.next_file_id,
            tables: c.tables.iter().map(TableRec::from).collect(),
        }
    }

    pub fn to_checkpoint(&self) -> ObjectCheckpoint {
        ObjectCheckpoint {
            global_seq: self.global_seq,
            next_file_id: self.next_file_id,
            tables: self.tables.iter().map(CheckpointTable::from).collect(),
            receipts: Vec::new(),
            // The parent record of an incremental: only its table set is read.
            omitted_prepares: Vec::new(),
        }
    }
}

/// An object an incremental dropped from the table set, kept until it has
/// been unreferenced for the prune grace (a restore that read the previous
/// MANIFEST may still be downloading it).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PendingPrune {
    pub key: String,
    pub since_ms: u64,
}

/// `<data_dir>/backup-state.json`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LocalState {
    pub format: u32,
    /// [`Target::describe`](super::target::Target::describe) of the
    /// destination the generation lives in.
    pub destination: String,
    pub cluster: String,
    pub node_id: u16,
    pub store_epoch: u64,
    pub generation: String,
    pub generation_started_ms: u64,
    /// Sequence of the last successful backup in the generation.
    pub sequence: u64,
    pub last_success_ms: u64,
    pub parent: ParentRec,
    #[serde(default)]
    pub pending_prune: Vec<PendingPrune>,
}

pub fn state_path(data_dir: &Path) -> PathBuf {
    data_dir.join(STATE_FILE)
}

/// Load the local state. A missing file is `Ok(None)`; an unreadable or
/// undecodable one is logged and treated as missing (the next backup then
/// starts a new generation, which is always safe).
pub fn load_state(data_dir: &Path) -> Option<LocalState> {
    let path = state_path(data_dir);
    let bytes = match std::fs::read(&path) {
        Ok(b) => b,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return None,
        Err(e) => {
            tracing::warn!(path = %path.display(), error = %e, "unreadable backup state; starting a new generation");
            return None;
        }
    };
    match serde_json::from_slice::<LocalState>(&bytes) {
        Ok(s) if s.format == FORMAT => Some(s),
        Ok(s) => {
            tracing::warn!(
                format = s.format,
                "unknown backup state format; starting a new generation"
            );
            None
        }
        Err(e) => {
            tracing::warn!(path = %path.display(), error = %e, "corrupt backup state; starting a new generation");
            None
        }
    }
}

/// Persist the local state: temp file, fsync, rename, directory fsync.
pub fn save_state(data_dir: &Path, state: &LocalState) -> std::io::Result<()> {
    let bytes = serde_json::to_vec_pretty(state).map_err(std::io::Error::other)?;
    write_durably(&state_path(data_dir), &bytes)
}

pub fn remove_state(data_dir: &Path) -> std::io::Result<()> {
    match std::fs::remove_file(state_path(data_dir)) {
        Err(e) if e.kind() != std::io::ErrorKind::NotFound => Err(e),
        _ => Ok(()),
    }
}

/// Write `bytes` to `path` atomically and durably.
pub fn write_durably(path: &Path, bytes: &[u8]) -> std::io::Result<()> {
    use std::io::Write;
    let tmp = path.with_extension("tmp");
    {
        let mut f = std::fs::File::create(&tmp)?;
        f.write_all(bytes)?;
        f.sync_all()?;
    }
    std::fs::rename(&tmp, path)?;
    if let Some(dir) = path.parent() {
        if let Ok(d) = std::fs::File::open(dir) {
            let _ = d.sync_all();
        }
    }
    Ok(())
}

/// The owned-partition bitmap (see [`Sidecar::owned_partitions`]).
pub fn encode_pid_bitmap(pids: &[u16]) -> String {
    let parts = marekvs_core::PARTITIONS as usize;
    let mut bits = vec![0u8; parts.div_ceil(8)];
    for &p in pids {
        let p = p as usize;
        if p < parts {
            bits[p / 8] |= 1 << (p % 8);
        }
    }
    base64_encode(&bits)
}

/// Inverse of [`encode_pid_bitmap`].
pub fn decode_pid_bitmap(s: &str) -> Option<Vec<u16>> {
    let bits = base64_decode(s)?;
    let mut out = Vec::new();
    for (i, byte) in bits.iter().enumerate() {
        for b in 0..8 {
            if byte & (1 << b) != 0 {
                out.push((i * 8 + b) as u16);
            }
        }
    }
    Some(out)
}

const B64: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";

/// Standard, padded base64 (RFC 4648).
pub fn base64_encode(data: &[u8]) -> String {
    let mut out = String::with_capacity(data.len().div_ceil(3) * 4);
    for chunk in data.chunks(3) {
        let b = [
            chunk[0],
            chunk.get(1).copied().unwrap_or(0),
            chunk.get(2).copied().unwrap_or(0),
        ];
        let n = (u32::from(b[0]) << 16) | (u32::from(b[1]) << 8) | u32::from(b[2]);
        out.push(B64[(n >> 18) as usize & 63] as char);
        out.push(B64[(n >> 12) as usize & 63] as char);
        out.push(if chunk.len() > 1 {
            B64[(n >> 6) as usize & 63] as char
        } else {
            '='
        });
        out.push(if chunk.len() > 2 {
            B64[n as usize & 63] as char
        } else {
            '='
        });
    }
    out
}

pub fn base64_decode(s: &str) -> Option<Vec<u8>> {
    let s = s.as_bytes();
    if !s.len().is_multiple_of(4) {
        return None;
    }
    let val = |c: u8| B64.iter().position(|&x| x == c).map(|v| v as u32);
    let mut out = Vec::with_capacity(s.len() / 4 * 3);
    for (i, q) in s.chunks(4).enumerate() {
        let last = i == s.len() / 4 - 1;
        let pad = q.iter().rev().take_while(|&&c| c == b'=').count();
        if pad > 2 || (pad > 0 && !last) {
            return None;
        }
        let mut n = 0u32;
        for &c in &q[..4 - pad] {
            n = (n << 6) | val(c)?;
        }
        n <<= 6 * pad as u32;
        let bytes = [(n >> 16) as u8, (n >> 8) as u8, n as u8];
        out.extend_from_slice(&bytes[..3 - pad]);
    }
    Some(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn base64_rfc4648_vectors() {
        for (raw, enc) in [
            ("", ""),
            ("f", "Zg=="),
            ("fo", "Zm8="),
            ("foo", "Zm9v"),
            ("foob", "Zm9vYg=="),
            ("fooba", "Zm9vYmE="),
            ("foobar", "Zm9vYmFy"),
        ] {
            assert_eq!(base64_encode(raw.as_bytes()), enc);
            assert_eq!(base64_decode(enc).unwrap(), raw.as_bytes());
        }
        assert!(base64_decode("Zm9").is_none());
        assert!(base64_decode("Zg==Zg==").is_none());
        assert!(base64_decode("Z!==").is_none());
    }

    #[test]
    fn pid_bitmap_round_trips() {
        let pids = vec![0u16, 1, 7, 8, 100, 4095];
        let enc = encode_pid_bitmap(&pids);
        // 4096 bits = 512 bytes = 684 base64 chars.
        assert_eq!(enc.len(), 684);
        assert_eq!(decode_pid_bitmap(&enc).unwrap(), pids);
        assert!(decode_pid_bitmap(&encode_pid_bitmap(&[]))
            .unwrap()
            .is_empty());
    }

    #[test]
    fn state_round_trips_and_tolerates_garbage() {
        let dir = tempfile::tempdir().unwrap();
        assert!(load_state(dir.path()).is_none());
        let st = LocalState {
            format: FORMAT,
            destination: "file:///x".into(),
            cluster: "c".into(),
            node_id: 2,
            store_epoch: 9,
            generation: "gen-20261206T000000Z".into(),
            generation_started_ms: 1,
            sequence: 3,
            last_success_ms: 4,
            parent: ParentRec {
                global_seq: 5,
                next_file_id: 6,
                tables: vec![TableRec {
                    cf: "data".into(),
                    id: 4,
                    level: 0,
                    max_seq: 5,
                    klog_size: 10,
                    vlog_size: 0,
                }],
            },
            pending_prune: vec![PendingPrune {
                key: "k".into(),
                since_ms: 7,
            }],
        };
        save_state(dir.path(), &st).unwrap();
        assert_eq!(load_state(dir.path()).unwrap(), st);
        let ck = st.parent.to_checkpoint();
        assert_eq!(ParentRec::from_checkpoint(&ck), st.parent);
        std::fs::write(state_path(dir.path()), b"{not json").unwrap();
        assert!(load_state(dir.path()).is_none());
        remove_state(dir.path()).unwrap();
        remove_state(dir.path()).unwrap();
    }
}
