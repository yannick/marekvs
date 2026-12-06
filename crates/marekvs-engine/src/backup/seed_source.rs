//! Which backup a joining node seeds from (`MAREKVS_RESTORE_MODE=seed`).
//!
//! The joiner has no cluster view yet when it chooses, so it reads each
//! candidate's catalog (`marekvs-backup.json`): the membership at the cut and
//! the partitions the source owned. Placing this node into that membership
//! gives the partitions it will most likely own; the share of those the source
//! held is the **coverage**. A seed is verified range by range after it opens,
//! so nothing here is a safety decision: a poor choice costs bandwidth, never
//! correctness.

use std::time::Duration;

use marekvs_cluster::placement::{future_owned_by, Candidate};

use super::catalog::{decode_pid_bitmap, Sidecar};

/// `MAREKVS_SEED_SOURCE`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SeedSource {
    /// Any node's backup, ranked by coverage.
    Auto,
    /// Only this node's own backups (`MAREKVS_RESTORE_MODE=node`).
    SelfNode,
    /// Only this node id's backups.
    Node(u16),
}

impl SeedSource {
    pub fn parse(s: &str) -> anyhow::Result<SeedSource> {
        match s.trim().to_ascii_lowercase().as_str() {
            "" | "auto" => Ok(SeedSource::Auto),
            "self" => Ok(SeedSource::SelfNode),
            v => v.parse::<u16>().map(SeedSource::Node).map_err(|_| {
                anyhow::anyhow!(
                    "MAREKVS_SEED_SOURCE must be `auto`, `self` or a node id (got {s:?})"
                )
            }),
        }
    }

    /// The one node this source names, if it names one.
    pub fn node(self, self_id: u16) -> Option<u16> {
        match self {
            SeedSource::Auto => None,
            SeedSource::SelfNode => Some(self_id),
            SeedSource::Node(n) => Some(n),
        }
    }
}

/// Seed-mode options (`MAREKVS_SEED_*`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SeedOptions {
    pub source: SeedSource,
    /// Older backups are not used (an efficiency cut-off, not a safety one).
    pub max_age: Duration,
    /// Below this estimated coverage the node starts empty instead.
    pub min_coverage_pct: u8,
}

/// One usable backup and how much of this node's future ownership it holds.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Ranked {
    pub node: u16,
    pub generation: String,
    pub cut_unix_ms: u64,
    /// Future-owned partitions the source held, out of `future`.
    pub covered: usize,
    pub future: usize,
}

impl Ranked {
    pub fn coverage_pct(&self) -> u64 {
        (self.covered as u64 * 100)
            .checked_div(self.future as u64)
            .unwrap_or(0)
    }
}

/// Why a candidate was not usable (for the log).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Rejected {
    TooOld { age_secs: u64 },
    OtherVersion { theirs: String },
    UnknownFormat { caps: u64 },
    OtherCluster { theirs: String },
    NoPlacement,
}

/// `major.minor` of a version string.
fn minor(v: &str) -> &str {
    match v.match_indices('.').nth(1) {
        Some((i, _)) => &v[..i],
        None => v,
    }
}

/// Coverage of `sidecar` for node `self_id` (zone `self_zone`), or why it is
/// unusable.
pub fn assess(
    sidecar: &Sidecar,
    self_id: u16,
    self_zone: Option<String>,
    zone_spread: bool,
    cluster: &str,
    opts: &SeedOptions,
    now_ms: u64,
) -> Result<Ranked, Rejected> {
    if sidecar.cluster != cluster {
        return Err(Rejected::OtherCluster {
            theirs: sidecar.cluster.clone(),
        });
    }
    let age_ms = now_ms.saturating_sub(sidecar.cut_unix_ms);
    if age_ms > opts.max_age.as_millis() as u64 {
        return Err(Rejected::TooOld {
            age_secs: age_ms / 1000,
        });
    }
    if minor(&sidecar.marekvs_version) != minor(env!("CARGO_PKG_VERSION")) {
        return Err(Rejected::OtherVersion {
            theirs: sidecar.marekvs_version.clone(),
        });
    }
    let unknown = sidecar.format_capabilities & !ondadb::format::KNOWN_CAPS;
    if unknown != 0 {
        return Err(Rejected::UnknownFormat { caps: unknown });
    }
    let (Some(n), Some(bitmap)) = (
        sidecar.replicas_n,
        sidecar
            .owned_partitions
            .as_deref()
            .and_then(decode_pid_bitmap),
    ) else {
        return Err(Rejected::NoPlacement);
    };
    let candidates: Vec<Candidate> = sidecar
        .members
        .iter()
        .filter(|m| matches!(m.phase.as_str(), "active" | "leaving"))
        .map(|m| Candidate {
            node: m.node,
            active: m.phase == "active",
            zone: m.zone.clone(),
        })
        .collect();
    let future = future_owned_by(&candidates, self_id, self_zone, n, zone_spread);
    let held: std::collections::HashSet<u16> = bitmap.into_iter().collect();
    let covered = future.iter().filter(|p| held.contains(p)).count();
    Ok(Ranked {
        node: sidecar.node_id,
        generation: sidecar.generation.clone(),
        cut_unix_ms: sidecar.cut_unix_ms,
        covered,
        future: future.len(),
    })
}

/// The best candidate: highest coverage, then this node's own backup, then
/// the newest cut. `None` when nothing reaches `min_coverage_pct`.
pub fn choose(mut ranked: Vec<Ranked>, self_id: u16, min_coverage_pct: u8) -> Option<Ranked> {
    ranked.retain(|r| r.future > 0 && r.coverage_pct() >= u64::from(min_coverage_pct));
    ranked.sort_by(|a, b| {
        // Coverage compared as covered/future without rounding.
        let ca = a.covered as u128 * b.future as u128;
        let cb = b.covered as u128 * a.future as u128;
        cb.cmp(&ca)
            .then_with(|| (b.node == self_id).cmp(&(a.node == self_id)))
            .then_with(|| b.cut_unix_ms.cmp(&a.cut_unix_ms))
    });
    ranked.into_iter().next()
}

/// Node id from a listed `node-<id>` prefix.
pub fn node_of_prefix(leaf: &str) -> Option<u16> {
    leaf.strip_prefix("node-")?.parse().ok()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::backup::catalog::{encode_pid_bitmap, MemberRec};

    fn opts() -> SeedOptions {
        SeedOptions {
            source: SeedSource::Auto,
            max_age: Duration::from_secs(86_400),
            min_coverage_pct: 50,
        }
    }

    fn member(node: u16) -> MemberRec {
        MemberRec {
            node,
            zone: None,
            phase: "active".into(),
        }
    }

    /// A sidecar from `node` in a 3-node RF 3 cluster (owns everything).
    fn sidecar(node: u16, cut: u64, owned: &[u16]) -> Sidecar {
        Sidecar {
            format: 1,
            cluster: "c".into(),
            node_id: node,
            store_epoch: 1,
            marekvs_version: env!("CARGO_PKG_VERSION").into(),
            generation: format!("gen-{node}"),
            sequence: 0,
            kind: "full".into(),
            cut_unix_ms: cut,
            cut_hlc: 0,
            completed_unix_ms: cut,
            gc_grace_secs: 3600,
            format_capabilities: 0,
            global_seq: 0,
            next_file_id: 0,
            objects: 0,
            total_bytes: 0,
            uploaded_objects: 0,
            uploaded_bytes: 0,
            owned_partitions: Some(encode_pid_bitmap(owned)),
            replicas_n: Some(3),
            members: vec![member(0), member(1), member(2)],
        }
    }

    fn all() -> Vec<u16> {
        (0..marekvs_core::PARTITIONS).collect()
    }

    #[test]
    fn parses_sources() {
        assert_eq!(SeedSource::parse("").unwrap(), SeedSource::Auto);
        assert_eq!(SeedSource::parse("AUTO").unwrap(), SeedSource::Auto);
        assert_eq!(SeedSource::parse("self").unwrap(), SeedSource::SelfNode);
        assert_eq!(SeedSource::parse("4").unwrap(), SeedSource::Node(4));
        assert!(SeedSource::parse("node-4").is_err());
        assert_eq!(SeedSource::SelfNode.node(7), Some(7));
        assert_eq!(node_of_prefix("node-12"), Some(12));
        assert_eq!(node_of_prefix("gen-1"), None);
    }

    #[test]
    fn age_version_format_and_cluster_are_checked() {
        let now = 100_000_000;
        let s = sidecar(1, now - 1000, &all());
        assert!(assess(&s, 3, None, false, "c", &opts(), now).is_ok());
        let old = sidecar(1, now - 86_401_000, &all());
        assert!(matches!(
            assess(&old, 3, None, false, "c", &opts(), now),
            Err(Rejected::TooOld { .. })
        ));
        let mut other = sidecar(1, now, &all());
        other.marekvs_version = "0.1.0".into();
        assert!(matches!(
            assess(&other, 3, None, false, "c", &opts(), now),
            Err(Rejected::OtherVersion { .. })
        ));
        // Same minor, other patch: usable.
        let mut patch = sidecar(1, now, &all());
        let v = env!("CARGO_PKG_VERSION");
        patch.marekvs_version = format!("{}.999", minor(v));
        assert!(assess(&patch, 3, None, false, "c", &opts(), now).is_ok());
        let mut caps = sidecar(1, now, &all());
        caps.format_capabilities = 1 << 62;
        assert!(matches!(
            assess(&caps, 3, None, false, "c", &opts(), now),
            Err(Rejected::UnknownFormat { .. })
        ));
        assert!(matches!(
            assess(&s, 3, None, false, "other", &opts(), now),
            Err(Rejected::OtherCluster { .. })
        ));
        let mut none = sidecar(1, now, &all());
        none.owned_partitions = None;
        assert_eq!(
            assess(&none, 3, None, false, "c", &opts(), now),
            Err(Rejected::NoPlacement)
        );
    }

    #[test]
    fn coverage_is_the_share_of_future_ownership_the_source_held() {
        let now = 1_000_000;
        // A fourth node joining 3 nodes at RF 3: a source that owned
        // everything covers all of it.
        let r = assess(&sidecar(1, now, &all()), 3, None, false, "c", &opts(), now).unwrap();
        assert_eq!(r.covered, r.future);
        assert!(r.future > 0 && r.future < all().len());
        // A source that held half the partitions covers about half.
        let half: Vec<u16> = all().into_iter().filter(|p| p % 2 == 0).collect();
        let r = assess(&sidecar(1, now, &half), 3, None, false, "c", &opts(), now).unwrap();
        assert!(
            (40..=60).contains(&r.coverage_pct()),
            "{}",
            r.coverage_pct()
        );
        // The node replacing itself at the same size: exactly its own set.
        let own = future_owned_by(
            [0, 1, 2].map(|n| Candidate::new(n, true)).as_ref(),
            2,
            None,
            2,
            false,
        );
        let mut s = sidecar(2, now, &own);
        s.replicas_n = Some(2);
        let r = assess(&s, 2, None, false, "c", &opts(), now).unwrap();
        assert_eq!((r.covered, r.future), (own.len(), own.len()));
    }

    fn ranked(node: u16, covered: usize, future: usize, cut: u64) -> Ranked {
        Ranked {
            node,
            generation: format!("gen-{node}"),
            cut_unix_ms: cut,
            covered,
            future,
        }
    }

    #[test]
    fn ranking_prefers_coverage_then_self_then_newest() {
        let best = choose(
            vec![
                ranked(1, 60, 100, 5),
                ranked(2, 90, 100, 1),
                ranked(3, 90, 100, 2),
            ],
            7,
            50,
        )
        .unwrap();
        assert_eq!(best.node, 3, "equal coverage: the newer cut wins");
        let best = choose(vec![ranked(3, 90, 100, 9), ranked(7, 90, 100, 1)], 7, 50).unwrap();
        assert_eq!(
            best.node, 7,
            "equal coverage: own backup wins over a newer one"
        );
        assert_eq!(
            choose(vec![ranked(1, 49, 100, 1)], 7, 50),
            None,
            "below the threshold nothing is chosen"
        );
        assert_eq!(choose(vec![ranked(1, 0, 0, 1)], 7, 0), None);
        assert_eq!(choose(Vec::new(), 7, 0), None);
    }
}
