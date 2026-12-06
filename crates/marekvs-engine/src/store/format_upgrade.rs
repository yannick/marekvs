//! The 0.9 → epoch-1 format conversion, kept where Prometheus can see it.
//!
//! ondaDB reports a conversion only to the handle whose open performed it
//! (`DB::last_format_upgrade`); the next open says `None`. In a rolling deploy
//! that next open can be minutes later, so the open that converts writes a
//! compact copy of the report to `meta` under [`KEY`], and every open reads it
//! back into [`Store::format_upgrade`](super::Store::format_upgrade).
//!
//! The kept pre-conversion directory is measured separately by
//! [`pre_upgrade_backup_bytes`], which needs no report and so is right on
//! nodes that converted before this was persisted.

use std::path::Path;

use ondadb::{ColumnFamily, FormatUpgradeVerify, UpgradeReport, DB};

use super::layout::DB_SUBDIR;

/// `meta` key holding the encoded report.
pub const KEY: &[u8] = b"store:format_upgrade";
const VERSION: u8 = 1;
/// Version byte, seven `u64`s, then `verify` and `resumed` as one byte each.
const ENCODED_LEN: usize = 1 + 7 * 8 + 2;

/// What one conversion did, as persisted. `backup_path` and `max_seq` of the
/// engine report are left out: the first embeds a nonce, the second means
/// nothing outside the engine.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FormatUpgradeInfo {
    pub source_bytes: u64,
    pub upgraded_bytes: u64,
    pub duration_ms: u64,
    pub tables: u64,
    pub entries: u64,
    pub column_families: u64,
    /// Wall-clock time the open that converted finished, Unix ms.
    pub completed_unix_ms: u64,
    /// `true` for the entry-by-entry compare, `false` for counts only.
    pub verify_scan: bool,
    /// The open completed a conversion a crash had interrupted mid-swap.
    pub resumed: bool,
}

impl FormatUpgradeInfo {
    pub fn from_report(r: &UpgradeReport, completed_unix_ms: u64) -> Self {
        Self {
            source_bytes: r.source_bytes,
            upgraded_bytes: r.upgraded_bytes,
            duration_ms: r.duration.as_millis() as u64,
            tables: r.tables as u64,
            entries: r.entries,
            column_families: r.column_families as u64,
            completed_unix_ms,
            verify_scan: matches!(r.verify, FormatUpgradeVerify::Scan),
            resumed: r.resumed,
        }
    }

    /// `scan` or `counts`, as `MAREKVS_FORMAT_UPGRADE_VERIFY` spells it.
    pub fn verify_label(&self) -> &'static str {
        if self.verify_scan {
            "scan"
        } else {
            "counts"
        }
    }

    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(ENCODED_LEN);
        out.push(VERSION);
        for v in [
            self.source_bytes,
            self.upgraded_bytes,
            self.duration_ms,
            self.tables,
            self.entries,
            self.column_families,
            self.completed_unix_ms,
        ] {
            out.extend_from_slice(&v.to_le_bytes());
        }
        out.push(u8::from(self.verify_scan));
        out.push(u8::from(self.resumed));
        out
    }

    /// `None` for an unknown version or a short value. Trailing bytes are
    /// ignored so a later version can append fields.
    pub fn decode(b: &[u8]) -> Option<Self> {
        if b.len() < ENCODED_LEN || b[0] != VERSION {
            return None;
        }
        let u = |i: usize| u64::from_le_bytes(b[1 + i * 8..9 + i * 8].try_into().unwrap());
        Some(Self {
            source_bytes: u(0),
            upgraded_bytes: u(1),
            duration_ms: u(2),
            tables: u(3),
            entries: u(4),
            column_families: u(5),
            completed_unix_ms: u(6),
            verify_scan: b[57] != 0,
            resumed: b[58] != 0,
        })
    }
}

/// Persist the report of the conversion this open just did, and return what
/// is stored afterwards (`None` only when there is nothing to report). A
/// failed write is logged and the open goes on: the conversion succeeded and
/// the metric is not worth refusing to start for.
pub(super) fn record_and_load(
    db: &DB,
    meta: &std::sync::Arc<ColumnFamily>,
    converted: Option<&UpgradeReport>,
    now_ms: u64,
) -> Option<FormatUpgradeInfo> {
    if let Some(report) = converted {
        let info = FormatUpgradeInfo::from_report(report, now_ms);
        if let Err(e) = db.put(meta, KEY, &info.encode(), std::time::Duration::ZERO) {
            tracing::warn!(error = ?e, "could not persist the format-upgrade report");
        }
        return Some(info);
    }
    match db.get(meta, KEY) {
        Ok(v) => {
            let info = FormatUpgradeInfo::decode(&v);
            if info.is_none() {
                tracing::warn!(len = v.len(), "unreadable store:format_upgrade; ignored");
            }
            info
        }
        Err(ondadb::OndaError::NotFound) => None,
        Err(e) => {
            tracing::warn!(error = ?e, "could not read store:format_upgrade");
            None
        }
    }
}

/// Bytes under every `<data_dir>/.<db>.pre-yolo-*` directory: the 0.9
/// databases a conversion kept as its rollback path. 0 when none exists.
/// Walks the tree, so call it off the async executor.
pub fn pre_upgrade_backup_bytes(data_dir: &Path) -> u64 {
    let prefix = format!(".{DB_SUBDIR}.pre-yolo-");
    let Ok(entries) = std::fs::read_dir(data_dir) else {
        return 0;
    };
    entries
        .flatten()
        .filter(|e| e.file_name().to_string_lossy().starts_with(&prefix))
        .map(|e| tree_bytes(&e.path()))
        .sum()
}

fn tree_bytes(path: &Path) -> u64 {
    let Ok(md) = std::fs::symlink_metadata(path) else {
        return 0;
    };
    if !md.is_dir() {
        return md.len();
    }
    std::fs::read_dir(path)
        .map(|rd| rd.flatten().map(|e| tree_bytes(&e.path())).sum())
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn encoding_round_trips_and_rejects_unknown_versions() {
        let info = FormatUpgradeInfo {
            source_bytes: 1,
            upgraded_bytes: 2,
            duration_ms: 3,
            tables: 4,
            entries: 5,
            column_families: 6,
            completed_unix_ms: 7,
            verify_scan: true,
            resumed: false,
        };
        let mut b = info.encode();
        assert_eq!(b.len(), ENCODED_LEN);
        assert_eq!(FormatUpgradeInfo::decode(&b), Some(info));
        b.push(0xff);
        assert_eq!(FormatUpgradeInfo::decode(&b), Some(info), "appended fields");
        assert_eq!(FormatUpgradeInfo::decode(&b[..ENCODED_LEN - 1]), None);
        b[0] = 2;
        assert_eq!(FormatUpgradeInfo::decode(&b), None);
    }

    #[test]
    fn backup_bytes_count_only_pre_yolo_directories() {
        let dir = tempfile::tempdir().unwrap();
        assert_eq!(pre_upgrade_backup_bytes(dir.path()), 0);
        let b = dir.path().join(".db.pre-yolo-00ff");
        std::fs::create_dir_all(b.join("cf")).unwrap();
        std::fs::write(b.join("MANIFEST"), [0u8; 10]).unwrap();
        std::fs::write(b.join("cf/t.klog"), [0u8; 32]).unwrap();
        std::fs::create_dir_all(dir.path().join("db")).unwrap();
        std::fs::write(dir.path().join("db/MANIFEST"), [0u8; 1000]).unwrap();
        assert_eq!(pre_upgrade_backup_bytes(dir.path()), 42);
    }
}
