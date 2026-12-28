//! marekvs-cluster — gossip membership (chitchat) + HRW placement
//! (design/04 §Placement, design/06).

pub mod placement;

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use chitchat::transport::UdpTransport;
use chitchat::{spawn_chitchat, ChitchatConfig, ChitchatHandle, ChitchatId, FailureDetectorConfig};
use marekvs_core::ikey::{Pid, PARTITIONS};
use marekvs_core::NodeId;
use parking_lot::RwLock;
use tokio::sync::watch;

pub use placement::{owners_for, owners_for_zoned, Candidate};

/// This node's failure domain (`MAREKVS_ZONE`), gossiped so peers can spread
/// replicas across zones. Empty/unset = unlabelled.
pub fn self_zone() -> Option<String> {
    static V: std::sync::OnceLock<Option<String>> = std::sync::OnceLock::new();
    V.get_or_init(|| {
        std::env::var("MAREKVS_ZONE")
            .ok()
            .map(|z| z.trim().to_string())
            .filter(|z| !z.is_empty())
    })
    .clone()
}

/// Whether placement spreads a partition's replicas across zones (T2-11).
///
/// Off by default, and it **must be uniform cluster-wide**: two nodes
/// disagreeing compute different owners for the same partition, which is the
/// same class of split as a REPLICAS_N mismatch. `Cluster::rebuild_view` logs
/// an ERROR when a peer's placement config hash differs from ours.
///
/// Turning it on for a live cluster reshuffles ownership, so the data movement
/// runs through the normal join/bootstrap machinery (rate-limited by
/// `MAREKVS_BOOTSTRAP_RATE_MB`); watch `marekvs_cluster_underreplicated_partitions`
/// for progress. Treat the flip as a maintenance operation.
pub fn zone_spread_enabled() -> bool {
    static V: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *V.get_or_init(|| {
        matches!(
            std::env::var("MAREKVS_ZONE_AWARE").as_deref(),
            Ok("1") | Ok("true") | Ok("yes")
        )
    })
}

/// Hash of the settings every node must agree on for placement to converge.
/// Gossiped so a mismatch is loud instead of silently splitting ownership.
fn placement_config_hash(replicas_n: usize) -> String {
    format!("rf{}z{}", replicas_n, u8::from(zone_spread_enabled()))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NodePhase {
    Joining,
    Active,
    Leaving,
}

impl NodePhase {
    pub fn as_str(&self) -> &'static str {
        match self {
            NodePhase::Joining => "joining",
            NodePhase::Active => "active",
            NodePhase::Leaving => "leaving",
        }
    }

    pub fn parse(s: &str) -> Option<NodePhase> {
        match s {
            "joining" => Some(NodePhase::Joining),
            "active" => Some(NodePhase::Active),
            "leaving" => Some(NodePhase::Leaving),
            _ => None,
        }
    }

    /// Placement-eligible states (design/04): Active and Leaving own data.
    pub fn owns_data(&self) -> bool {
        matches!(self, NodePhase::Active | NodePhase::Leaving)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Member {
    pub node: NodeId,
    pub mesh_addr: SocketAddr,
    /// The peer's gossip endpoint — persisted by the server as a fallback
    /// seed so a restarted node can rejoin even when every configured seed
    /// address went stale (environments without stable IPs or DNS, e.g.
    /// Apple containers give every restart a fresh IP).
    pub gossip_addr: SocketAddr,
    /// The peer's client-facing RESP endpoint, for CLUSTER SLOTS/NODES
    /// (design/15). None while a mixed-version cluster still has members
    /// that don't gossip it — such members are omitted from topology
    /// replies, never guessed.
    pub resp_addr: Option<SocketAddr>,
    /// chitchat generation (boot timestamp) — the member's incarnation,
    /// reported as config-epoch in CLUSTER NODES/INFO.
    pub generation: u64,
    pub phase: NodePhase,
    /// Failure domain from `MAREKVS_ZONE` (k8s downward API from
    /// `topology.kubernetes.io/zone`), gossiped. `None` = unlabelled.
    pub zone: Option<String>,
}

/// Immutable placement view derived from the current gossip state.
///
/// `owners_tbl`/`h1_tbl` are the flat per-pid placement tables from
/// design/04 ("cached as a flat [pid] → [NodeId; N] table") — computed once
/// per membership change so the read/replication hot paths do a lookup
/// instead of re-scoring HRW per operation (profiling: `owners_for` allocs
/// and hashing showed up on every GET via the read-through ownership check).
#[derive(Debug, Default, Clone)]
pub struct View {
    pub members: Vec<Member>,
    pub epoch: u64,
    /// Per-pid top-N owners; empty when the view was built without a
    /// replica count (e.g. `View::default()`), in which case `owners()`
    /// falls back to direct computation.
    owners_tbl: Vec<Vec<NodeId>>,
    h1_tbl: Vec<Option<NodeId>>,
    /// The replica count the tables were built for.
    tbl_n: usize,
}

impl View {
    /// Build a view with precomputed placement tables for `n` replicas.
    pub fn with_tables(members: Vec<Member>, epoch: u64, n: usize) -> View {
        let mut view = View {
            members,
            epoch,
            owners_tbl: Vec::new(),
            h1_tbl: Vec::new(),
            tbl_n: n,
        };
        let candidates = view.owner_candidates();
        let zone_spread = zone_spread_enabled();
        let mut owners_tbl = Vec::with_capacity(PARTITIONS as usize);
        let mut h1_tbl = Vec::with_capacity(PARTITIONS as usize);
        for pid in 0..PARTITIONS {
            let owners = owners_for_zoned(&candidates, pid, n, zone_spread);
            h1_tbl.push(view.h1_uncached(&owners));
            owners_tbl.push(owners);
        }
        view.owners_tbl = owners_tbl;
        view.h1_tbl = h1_tbl;
        view
    }

    pub fn owner_candidates(&self) -> Vec<Candidate> {
        self.members
            .iter()
            .filter(|m| m.phase.owns_data())
            .map(|m| Candidate {
                node: m.node,
                active: m.phase == NodePhase::Active,
                zone: m.zone.clone(),
            })
            .collect()
    }

    /// The N home replicas of a partition (highest HRW scores first).
    pub fn owners(&self, pid: Pid, n: usize) -> Vec<NodeId> {
        if n == self.tbl_n && !self.owners_tbl.is_empty() {
            return self.owners_tbl[pid as usize].clone();
        }
        owners_for_zoned(&self.owner_candidates(), pid, n, zone_spread_enabled())
    }

    /// Table-backed membership test without allocating.
    pub fn is_owner(&self, pid: Pid, n: usize, node: NodeId) -> bool {
        if n == self.tbl_n && !self.owners_tbl.is_empty() {
            return self.owners_tbl[pid as usize].contains(&node);
        }
        self.owners(pid, n).contains(&node)
    }

    fn h1_uncached(&self, owners: &[NodeId]) -> Option<NodeId> {
        owners
            .iter()
            .find(|id| {
                self.members
                    .iter()
                    .any(|m| m.node == **id && m.phase == NodePhase::Active)
            })
            .or(owners.first())
            .copied()
    }

    /// Primary home: top-ranked owner whose phase is Active.
    pub fn h1(&self, pid: Pid, n: usize) -> Option<NodeId> {
        if n == self.tbl_n && !self.h1_tbl.is_empty() {
            return self.h1_tbl[pid as usize];
        }
        let owners = self.owners(pid, n);
        self.h1_uncached(&owners)
    }

    pub fn mesh_addr(&self, node: NodeId) -> Option<SocketAddr> {
        self.members
            .iter()
            .find(|m| m.node == node)
            .map(|m| m.mesh_addr)
    }

    pub fn contains(&self, node: NodeId) -> bool {
        self.members.iter().any(|m| m.node == node)
    }

    /// Where a Redis Cluster client should send commands for `pid` instead
    /// of `self_id` (design/15, MOVED redirects): the client address of the
    /// partition's master (H1) — the same node and address `CLUSTER SLOTS`
    /// reports as the range master.
    ///
    /// `None` means "serve it here": `self_id` is one of the N owners (any
    /// owner accepts reads and writes), or there is no master worth sending
    /// a client to — none at all, one that is not Active (H1 falls back to a
    /// Leaving owner when no owner is Active), or one that gossips no client
    /// address (`CLUSTER SLOTS` omits that range too).
    pub fn redirect_target(&self, pid: Pid, n: usize, self_id: NodeId) -> Option<SocketAddr> {
        if self.is_owner(pid, n, self_id) {
            return None;
        }
        let h1 = self.h1(pid, n)?;
        let m = self.members.iter().find(|m| m.node == h1)?;
        if m.phase != NodePhase::Active {
            return None;
        }
        m.resp_addr
    }
}

pub struct ClusterConfig {
    pub node_id: NodeId,
    pub cluster_name: String,
    pub gossip_listen: SocketAddr,
    pub gossip_advertise: SocketAddr,
    pub mesh_advertise: SocketAddr,
    pub resp_advertise: SocketAddr,
    pub seeds: Vec<String>,
    pub replicas_n: usize,
    pub gossip_interval: Duration,
}

pub struct Cluster {
    handle: ChitchatHandle,
    pub self_id: NodeId,
    pub replicas_n: usize,
    view: Arc<RwLock<Arc<View>>>,
    view_tx: watch::Sender<u64>,
    /// Local mirror of the gossiped self phase (chitchat has no cheap sync
    /// read of own state; consumers like the alive-heartbeat need one).
    self_phase: RwLock<NodePhase>,
}

impl Cluster {
    pub async fn spawn(cfg: ClusterConfig) -> anyhow::Result<Arc<Cluster>> {
        let generation = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)?
            .as_secs();
        let chitchat_id = ChitchatId {
            node_id: cfg.node_id.to_string().into(),
            generation_id: generation,
            gossip_advertise_addr: cfg.gossip_advertise,
        };
        let config = ChitchatConfig {
            chitchat_id,
            cluster_id: cfg.cluster_name.clone(),
            gossip_interval: cfg.gossip_interval,
            listen_addr: cfg.gossip_listen,
            seed_nodes: cfg.seeds.clone(),
            failure_detector_config: FailureDetectorConfig {
                initial_interval: cfg.gossip_interval * 4,
                ..Default::default()
            },
            marked_for_deletion_grace_period: Duration::from_secs(3600),
            catchup_callback: None,
            extra_liveness_predicate: None,
            extra_cluster_ids: Default::default(),
            // MUST stay V0 (the 0.9 wire format) until every node runs a
            // build that decodes V1; see docs/membership.md.
            protocol_version: chitchat::ProtocolVersion::V0,
        };
        let mut initial_kvs = vec![
            ("mesh_addr".to_string(), cfg.mesh_advertise.to_string()),
            ("resp_addr".to_string(), cfg.resp_advertise.to_string()),
            ("state".to_string(), NodePhase::Joining.as_str().to_string()),
            // Placement settings every node must agree on; a mismatch splits
            // ownership silently, so it is gossiped and checked on every view.
            ("pcfg".to_string(), placement_config_hash(cfg.replicas_n)),
        ];
        if let Some(z) = self_zone() {
            initial_kvs.push(("zone".to_string(), z));
        }
        let handle = spawn_chitchat(config, initial_kvs, &UdpTransport).await?;

        let (view_tx, _) = watch::channel(0u64);
        let cluster = Arc::new(Cluster {
            handle,
            self_id: cfg.node_id,
            replicas_n: cfg.replicas_n,
            view: Arc::new(RwLock::new(Arc::new(View::default()))),
            view_tx,
            self_phase: RwLock::new(NodePhase::Joining),
        });

        // Watch live-node changes and rebuild the placement view.
        let weak = Arc::downgrade(&cluster);
        let mut watcher = {
            let chitchat = cluster.handle.chitchat();
            let guard = chitchat.lock().await;
            guard.live_nodes_watcher()
        };
        tokio::spawn(async move {
            let mut epoch = 0u64;
            loop {
                if watcher.changed().await.is_err() {
                    return;
                }
                let Some(cluster) = weak.upgrade() else {
                    return;
                };
                let snapshot = watcher.borrow_and_update().clone();
                epoch += 1;
                cluster.rebuild_view(snapshot, epoch);
            }
        });

        Ok(cluster)
    }

    fn rebuild_view(&self, nodes: BTreeMap<ChitchatId, chitchat::NodeState>, epoch: u64) {
        let mut members = Vec::with_capacity(nodes.len() + 1);
        for (id, state) in &nodes {
            let Ok(node) = id.node_id.parse::<NodeId>() else {
                continue;
            };
            let Some(addr) = state.get("mesh_addr").and_then(|a| a.parse().ok()) else {
                continue;
            };
            let phase = state
                .get("state")
                .and_then(NodePhase::parse)
                .unwrap_or(NodePhase::Joining);
            members.push(Member {
                node,
                mesh_addr: addr,
                gossip_addr: id.gossip_advertise_addr,
                resp_addr: state.get("resp_addr").and_then(|a| a.parse().ok()),
                generation: id.generation_id,
                phase,
                zone: state
                    .get("zone")
                    .filter(|z| !z.is_empty())
                    .map(String::from),
            });
        }
        let members = one_member_per_node(members);

        // Placement config must be uniform: a node computing ownership under a
        // different RF or zone-awareness setting disagrees about who owns what,
        // and the disagreement is invisible until reads go missing. Loud, every
        // view change, rather than a startup-only check that a later rollout
        // could slip past.
        let ours = placement_config_hash(self.replicas_n);
        for (id, state) in &nodes {
            let Some(theirs) = state.get("pcfg") else {
                continue;
            };
            if theirs != ours {
                tracing::error!(
                    peer = %id.node_id,
                    ours = %ours,
                    theirs = %theirs,
                    "PLACEMENT CONFIG MISMATCH: this peer computes different \
                     partition owners than we do (check MAREKVS_REPLICAS_N and \
                     MAREKVS_ZONE_AWARE are identical cluster-wide)"
                );
            }
        }

        tracing::info!(?members, epoch, "membership view updated");
        *self.view.write() = Arc::new(View::with_tables(members, epoch, self.replicas_n));
        let _ = self.view_tx.send(epoch);
    }

    /// Current placement view (cheap Arc clone).
    pub fn view(&self) -> Arc<View> {
        self.view.read().clone()
    }

    /// Execute a short synchronous operation while placement cannot change.
    /// Used for the final cold-purge eligibility check and local range commit.
    pub fn with_view<T>(&self, f: impl FnOnce(&View) -> T) -> T {
        let view = self.view.read();
        f(&view)
    }

    /// Subscribe to view changes (value = epoch).
    pub fn watch(&self) -> watch::Receiver<u64> {
        self.view_tx.subscribe()
    }

    pub async fn set_phase(&self, phase: NodePhase) {
        let chitchat = self.handle.chitchat();
        let mut guard = chitchat.lock().await;
        guard.self_node_state().set("state", phase.as_str());
        *self.self_phase.write() = phase;
        tracing::info!(phase = phase.as_str(), "node phase changed");
    }

    /// Our own current phase (local mirror of the gossiped state).
    pub fn phase(&self) -> NodePhase {
        *self.self_phase.read()
    }

    pub async fn set_kv(&self, key: &str, value: &str) {
        let chitchat = self.handle.chitchat();
        let mut guard = chitchat.lock().await;
        guard.self_node_state().set(key, value);
    }

    // --- placement conveniences ---

    pub fn owners(&self, pid: Pid) -> Vec<NodeId> {
        self.view().owners(pid, self.replicas_n)
    }

    pub fn h1(&self, pid: Pid) -> Option<NodeId> {
        self.view().h1(pid, self.replicas_n)
    }

    pub fn is_home(&self, pid: Pid) -> bool {
        self.view().is_owner(pid, self.replicas_n, self.self_id)
    }

    /// Partitions this node homes under the current view.
    pub fn owned_pids(&self) -> Vec<Pid> {
        let view = self.view();
        (0..PARTITIONS)
            .filter(|pid| view.is_owner(*pid, self.replicas_n, self.self_id))
            .collect()
    }

    /// Partitions this node WOULD home if it were Active (join planning).
    pub fn future_owned_pids(&self) -> Vec<Pid> {
        let view = self.view();
        placement::future_owned_by(
            &view.owner_candidates(),
            self.self_id,
            self_zone(),
            self.replicas_n,
            zone_spread_enabled(),
        )
    }

    /// Owners of `pid` under the placement that INCLUDES this node as an
    /// Active candidate (the post-join world), excluding self. For a
    /// rejoiner these are its pre-outage co-owners — the peers that held
    /// the partition's data alongside it.
    pub fn future_co_owners(&self, pid: Pid) -> Vec<NodeId> {
        let view = self.view();
        let mut candidates = view.owner_candidates();
        if !candidates.iter().any(|c| c.node == self.self_id) {
            candidates.push(Candidate {
                node: self.self_id,
                active: true,
                zone: self_zone(),
            });
        }
        owners_for_zoned(&candidates, pid, self.replicas_n, zone_spread_enabled())
            .into_iter()
            .filter(|o| *o != self.self_id)
            .collect()
    }

    pub fn cluster_stats(&self) -> ClusterStats {
        let view = self.view();
        let candidates = view.owner_candidates();
        let mut under = 0usize;
        let mut min_rf = usize::MAX;
        for pid in 0..PARTITIONS {
            let rf =
                owners_for_zoned(&candidates, pid, self.replicas_n, zone_spread_enabled()).len();
            min_rf = min_rf.min(rf);
            if rf < self.replicas_n {
                under += 1;
            }
        }
        ClusterStats {
            members: view.members.len(),
            underreplicated_partitions: under,
            effective_rf_min: if min_rf == usize::MAX { 0 } else { min_rf },
            degraded: under > 0,
        }
    }
}

#[derive(Debug, Clone)]
pub struct ClusterStats {
    pub members: usize,
    pub underreplicated_partitions: usize,
    pub effective_rf_min: usize,
    pub degraded: bool,
}

/// Collapse gossip entries to one [`Member`] per node id, keeping the newest
/// incarnation (highest chitchat generation).
///
/// chitchat 0.9 does not prune an old generation the moment a restarted node
/// reappears, so for a while the live set holds both. `ChitchatId` orders by
/// `(node_id, generation_id, addr)`, so keeping the *first* entry per node —
/// what a plain sort + `dedup_by_key` does — selects the OLDEST incarnation
/// and peers keep dialing the dead address and reading its stale phase.
fn one_member_per_node(mut members: Vec<Member>) -> Vec<Member> {
    members.sort_by_key(|m| (m.node, m.generation));
    // `dedup_by_key` keeps the first of a run; reverse so the newest leads
    // each run, then restore ascending node order.
    members.reverse();
    members.dedup_by_key(|m| m.node);
    members.reverse();
    members
}

#[cfg(test)]
mod member_tests {
    use super::*;

    fn member(node: NodeId, generation: u64, port: u16, phase: NodePhase) -> Member {
        Member {
            node,
            mesh_addr: SocketAddr::from(([10, 0, 0, 1], port)),
            gossip_addr: SocketAddr::from(([10, 0, 0, 1], port + 1)),
            resp_addr: None,
            generation,
            phase,
            zone: None,
        }
    }

    #[test]
    fn newest_generation_wins_per_node() {
        let out = one_member_per_node(vec![
            // gossip iterates ChitchatId order: older generation first
            member(1, 100, 1100, NodePhase::Active),
            // node 2 restarted: the old incarnation is still in the live set
            member(2, 100, 2100, NodePhase::Leaving),
            member(2, 200, 2200, NodePhase::Active),
            member(3, 5, 3000, NodePhase::Joining),
        ]);
        let got: Vec<(NodeId, u64, u16)> = out
            .iter()
            .map(|m| (m.node, m.generation, m.mesh_addr.port()))
            .collect();
        assert_eq!(got, vec![(1, 100, 1100), (2, 200, 2200), (3, 5, 3000)]);
        assert_eq!(out[1].phase, NodePhase::Active);
    }

    fn addressed(node: NodeId, phase: NodePhase) -> Member {
        Member {
            resp_addr: Some(SocketAddr::from(([10, 0, 0, node as u8], 6379))),
            ..member(node, 1, 7000 + node * 10, phase)
        }
    }

    #[test]
    fn redirect_target_is_the_master_of_a_partition_we_do_not_own() {
        // 3 nodes, N=1: every pid has exactly one owner, its H1.
        let view = View::with_tables(
            (0..3).map(|i| addressed(i, NodePhase::Active)).collect(),
            1,
            1,
        );
        let mut redirected = 0;
        for pid in 0..PARTITIONS {
            let h1 = view.h1(pid, 1).unwrap();
            for me in 0..3 {
                let got = view.redirect_target(pid, 1, me);
                if me == h1 {
                    assert_eq!(got, None, "the owner serves its own pid");
                } else {
                    let want = view.members.iter().find(|m| m.node == h1).unwrap();
                    assert_eq!(got, want.resp_addr, "pid {pid}: MOVED to H1");
                    redirected += 1;
                }
            }
        }
        assert_eq!(redirected, 2 * PARTITIONS as usize);
    }

    #[test]
    fn every_owner_serves_locally() {
        // N=2 over 3 nodes: the non-H1 owner must not redirect to H1.
        let view = View::with_tables(
            (0..3).map(|i| addressed(i, NodePhase::Active)).collect(),
            1,
            2,
        );
        for pid in 0..PARTITIONS {
            for o in view.owners(pid, 2) {
                assert_eq!(view.redirect_target(pid, 2, o), None);
            }
        }
    }

    #[test]
    fn no_redirect_to_an_unaddressed_or_inactive_master() {
        let mut members: Vec<Member> = (0..2).map(|i| addressed(i, NodePhase::Active)).collect();
        members[1].resp_addr = None;
        let view = View::with_tables(members, 1, 1);
        let pid = (0..PARTITIONS).find(|p| view.h1(*p, 1) == Some(1)).unwrap();
        assert_eq!(view.redirect_target(pid, 1, 0), None, "no client address");

        // The only owner is Leaving: H1 falls back to it, but a client sent
        // there would be sent away again once it is gone.
        let view = View::with_tables(
            vec![
                addressed(0, NodePhase::Joining),
                addressed(1, NodePhase::Leaving),
            ],
            1,
            1,
        );
        assert_eq!(view.h1(pid, 1), Some(1));
        assert_eq!(view.redirect_target(pid, 1, 0), None, "master not Active");
    }
}
