//! Pure scaling decisions — no Kubernetes types, fully unit-tested.
//!
//! Two separate questions, two functions:
//!
//! 1. [`autoscale_target`] — how many nodes *should* exist (the autoscaler's
//!    sizing decision from command rate and disk fill, with hysteresis and
//!    time windows).
//! 2. [`next_replicas`] — what the StatefulSet may be set to *right now*
//!    (the safety stepper: up freely, down one node at a time and only
//!    while every partition is fully replicated and the remaining nodes'
//!    disks have room for the data they inherit).

use crate::types::AutoscaleSpec;

/// Everything the decision functions are allowed to look at.
#[derive(Debug, Clone, Copy)]
pub struct Observed {
    /// Current StatefulSet spec.replicas.
    pub current: i32,
    /// Pods passing readiness.
    pub ready: i32,
    /// Worst `marekvs_cluster_underreplicated_partitions` across nodes;
    /// None = metrics could not be scraped.
    pub underreplicated: Option<i64>,
    /// Cluster-wide command rate; None = no valid sample yet.
    pub ops_per_second: Option<f64>,
    /// Unix seconds now / of the last completed scale operation.
    pub now_epoch: i64,
    pub last_scale_epoch: Option<i64>,
    /// The StatefulSet controller has caught up with the spec (see
    /// [`sts_converged`]). A scale-down step is only taken from a settled
    /// StatefulSet: right after a `replicas` patch the status still describes
    /// the previous generation.
    pub sts_converged: bool,
    /// Every remaining peer's gossip view holds exactly `current` members, so
    /// the node removed by the previous step is gone from all of them.
    pub membership_converged: bool,
    /// `replicationFactor`: how many nodes hold each partition.
    pub rf: i32,
    /// Data-volume usage folded from every pod (see [`fold_disk`]); None =
    /// not every pod reported both disk gauges.
    pub disk: Option<DiskUsage>,
    /// The disk check every scale-down step must pass; None = no check.
    pub disk_guard: Option<DiskGuard>,
}

/// Data-volume usage across the cluster, folded from every pod's
/// `marekvs_disk_total_bytes` and `marekvs_disk_avail_bytes` (the statvfs of
/// the filesystem holding the data directory). "Used" is size minus
/// available, the same figure the node's own write-stop water marks use.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct DiskUsage {
    /// Pods the reading covers (equals the StatefulSet's replicas).
    pub nodes: i32,
    /// Sum of used bytes over every pod. Every replica of a partition is on
    /// some node's disk, so this already counts all `rf` copies.
    pub used_bytes: f64,
    /// The smallest data volume among the pods.
    pub min_total_bytes: f64,
    /// Highest per-pod used fraction, 0..=1.
    pub worst_fraction: f64,
}

/// Fold per-pod `(total, avail)` disk gauges into a [`DiskUsage`]. Same
/// completeness rule as [`gate_underreplicated`]: `None` unless every pod
/// that should exist answered with both gauges and a non-zero size. A
/// partial reading would understate the data and make a removal look safe.
pub fn fold_disk(
    replicas: i32,
    eligible: usize,
    scraped: usize,
    per_pod: &[Option<(i64, i64)>],
) -> Option<DiskUsage> {
    if replicas <= 0
        || eligible != replicas as usize
        || scraped != eligible
        || per_pod.len() != scraped
    {
        return None;
    }
    let mut used = 0.0;
    let mut min_total = f64::INFINITY;
    let mut worst = 0.0_f64;
    for sample in per_pod {
        let (total, avail) = (*sample)?;
        if total <= 0 || avail < 0 {
            return None;
        }
        let t = total as f64;
        let u = t - avail.min(total) as f64;
        used += u;
        min_total = min_total.min(t);
        worst = worst.max(u / t);
    }
    Some(DiskUsage {
        nodes: replicas,
        used_bytes: used,
        min_total_bytes: min_total,
        worst_fraction: worst,
    })
}

impl DiskUsage {
    /// Nodes that hold the data at a cluster size of `n`: every node holds
    /// every partition while `n <= rf`, so the data never spreads over fewer
    /// than `rf` volumes' worth of copies.
    fn holders(rf: i32, n: i32) -> f64 {
        n.max(rf).max(1) as f64
    }

    /// Used fraction the cluster's average node would have at `m` nodes,
    /// assuming HRW spreads the data evenly over them. Divides by the
    /// smallest volume, so mixed sizes are judged by the tightest one.
    pub fn mean_fraction_at(&self, rf: i32, m: i32) -> f64 {
        self.used_bytes / Self::holders(rf, m) / self.min_total_bytes
    }

    /// Used fraction the fullest node would have at `m` nodes: its share
    /// scales by `nodes / m` like everyone else's, so today's imbalance (HRW
    /// variance, or a node still holding partitions it gave up) is kept.
    pub fn worst_fraction_at(&self, rf: i32, m: i32) -> f64 {
        self.worst_fraction * Self::holders(rf, self.nodes) / Self::holders(rf, m)
    }

    /// The conservative projection a scale-down is judged by: the larger of
    /// the mean and the fullest-node projections.
    pub fn projected_fraction_at(&self, rf: i32, m: i32) -> f64 {
        self.mean_fraction_at(rf, m)
            .max(self.worst_fraction_at(rf, m))
    }

    /// Fewest nodes at which the mean projection is at or under `target`
    /// (a fraction). Sizing up uses the mean, not the fullest node: right
    /// after a scale-out the old nodes still hold what they gave up, and
    /// sizing from them would add nodes again and again until the cold purge
    /// caught up.
    pub fn nodes_for(&self, target: f64) -> i32 {
        let n = (self.used_bytes / (target * self.min_total_bytes)).ceil();
        if n.is_finite() && n < f64::from(i32::MAX) {
            (n as i32).max(1)
        } else {
            i32::MAX
        }
    }
}

/// The disk check a scale-down step must pass (see [`next_replicas`]).
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct DiskGuard {
    /// Used fraction the remaining nodes must stay under after the removal.
    pub ceiling: f64,
    /// Block when there is no complete disk reading. True when the user set
    /// `targetDiskUsedPercent`; false for the default write-stop ceiling, so
    /// a node image without the gauges does not wedge fixed-size clusters.
    pub required: bool,
}

/// The guard for a cluster: `targetDiskUsedPercent` when the autoscaler has
/// one (required), else the nodes' write-stop high-water mark (best effort):
/// a step down that would push the survivors into refusing writes is never
/// what anyone wants, whoever lowered the count.
pub fn disk_guard(target_disk_used_percent: Option<f64>, high_water_pct: u8) -> DiskGuard {
    match target_disk_used_percent {
        Some(p) => DiskGuard {
            ceiling: (p / 100.0).clamp(0.01, 0.99),
            required: true,
        },
        None => DiskGuard {
            ceiling: f64::from(high_water_pct.clamp(1, 100)) / 100.0,
            required: false,
        },
    }
}

/// The nodes' write-stop high-water mark as their environment sets it:
/// `MAREKVS_DISK_HIGH_WATER_PCT` from `extraEnv`, parsed like the server does
/// (1..=100), else the server default of 90.
pub fn high_water_pct(extra_env: &std::collections::BTreeMap<String, String>) -> u8 {
    extra_env
        .get("MAREKVS_DISK_HIGH_WATER_PCT")
        .and_then(|v| v.parse::<u8>().ok())
        .filter(|&v| v > 0 && v <= 100)
        .unwrap_or(90)
}

/// A disk-permitted scale-down must leave real headroom: the projection at
/// `current - 1` nodes has to stay under this share of the target, the disk
/// analogue of the 60 % band on the command rate.
pub const DISK_DOWN_BAND: f64 = 0.9;

/// Minimum gap between two scale-down steps, independent of the autoscaler's
/// own stabilization window (fixed-size clusters step down too). The
/// convergence gates are the real protection; this absorbs the lag between a
/// node leaving and the `underreplicated` gauge on every peer reflecting it.
pub const SCALE_DOWN_STEP_COOLDOWN_SECS: i64 = 60;

/// After a scale-down, how long before the retired ordinals' PVCs may be
/// deleted. `underreplicated` counts partitions whose placement has fewer
/// than RF owners; it does not prove the new owners have *finished copying*
/// the data. The grace gives bootstrap streaming time to complete and the
/// gauge a chance to show any regression before data becomes unrecoverable.
pub const RECLAIM_GRACE_SECS: i64 = 300;

/// What the StatefulSet status says, reduced to what the safety gates need.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct StsObserved {
    pub generation: Option<i64>,
    pub observed_generation: Option<i64>,
    pub spec_replicas: i32,
    pub status_replicas: i32,
    pub ready_replicas: i32,
    /// True when `currentRevision != updateRevision` (a template rollout is
    /// still in flight), or either revision is unknown.
    pub revision_pending: bool,
}

/// True when the StatefulSet controller has fully acted on the current spec:
/// it observed the latest generation, runs exactly `spec.replicas` pods (a
/// terminating pod still counts in `status.replicas`), all are ready, and no
/// template rollout is pending.
pub fn sts_converged(o: &StsObserved) -> bool {
    let seen = match (o.generation, o.observed_generation) {
        (Some(g), Some(og)) => og >= g,
        _ => false,
    };
    seen && o.status_replicas == o.spec_replicas
        && o.ready_replicas == o.spec_replicas
        && !o.revision_pending
}

/// Fold the per-pod `underreplicated` samples into the cluster-wide gate
/// value. `None` (blocked) unless EVERY pod that should exist answered with
/// a value: `eligible` (pods with an IP, terminating ones included) must
/// equal `replicas`, all of them must have been scraped, and each must have
/// exported the gauge. One healthy answer among failures proves nothing about
/// the pods that did not answer.
pub fn gate_underreplicated(
    replicas: i32,
    eligible: usize,
    scraped: usize,
    per_pod: &[Option<i64>],
) -> Option<i64> {
    if replicas <= 0
        || eligible != replicas as usize
        || scraped != eligible
        || per_pod.len() != scraped
    {
        return None;
    }
    let mut worst = 0;
    for v in per_pod {
        worst = worst.max((*v)?);
    }
    Some(worst)
}

/// True when every pod answered and each reports exactly `replicas` members
/// in its gossip view — i.e. a node removed from the StatefulSet is gone from
/// every remaining peer's view, not only from the apiserver's.
pub fn membership_converged(
    replicas: i32,
    eligible: usize,
    scraped: usize,
    members: &[Option<i64>],
) -> bool {
    replicas > 0
        && eligible == replicas as usize
        && scraped == eligible
        && members.len() == scraped
        && members.iter().all(|m| *m == Some(i64::from(replicas)))
}

/// Inputs for [`may_reclaim`].
#[derive(Debug, Clone, Copy)]
pub struct ReclaimObserved {
    pub replicas: i32,
    pub ready: i32,
    pub underreplicated: Option<i64>,
    pub sts_converged: bool,
    pub membership_converged: bool,
    pub now_epoch: i64,
    pub last_scale_epoch: Option<i64>,
}

/// May PVCs of retired ordinals be deleted this reconcile? Only from a
/// settled, fully-ready, fully-replicated cluster whose last scale step is
/// older than [`RECLAIM_GRACE_SECS`]; the fully-replicated reading must have
/// been taken with the retired pod already gone from the pod list and every
/// peer's membership (both folded into `underreplicated` /
/// `membership_converged`).
pub fn may_reclaim(o: &ReclaimObserved) -> bool {
    let grace_over = match o.last_scale_epoch {
        None => true,
        Some(t) => o.now_epoch.saturating_sub(t) >= RECLAIM_GRACE_SECS,
    };
    o.underreplicated == Some(0)
        && o.ready == o.replicas
        && o.sts_converged
        && o.membership_converged
        && grace_over
}

/// The ordinal of `pvc` (named `data-<sts>-<n>`) when it is at or beyond
/// `replicas`, i.e. retired. Never matches a live ordinal or a foreign claim.
pub fn retired_ordinal(sts: &str, pvc: &str, replicas: i32) -> Option<i32> {
    let n = pvc
        .strip_prefix(&format!("data-{sts}-"))?
        .parse::<i32>()
        .ok()?;
    (n >= replicas && n >= 0).then_some(n)
}

/// The autoscaler's `[floor, ceiling]`: `max(min_nodes, rf+1)` and
/// `max_nodes` (never below the floor).
pub fn autoscale_bounds(spec: &AutoscaleSpec, rf: i32) -> (i32, i32) {
    let floor = spec.min_nodes.max(rf + 1);
    (floor, spec.max_nodes.max(floor))
}

/// The autoscaler's ideal node count: the larger of what the command rate
/// and (with `targetDiskUsedPercent`) the disk fill ask for, clamped to
/// [`autoscale_bounds`]. Taking the maximum means either signal can grow the
/// cluster, and a node only goes when both agree it may.
pub fn autoscale_target(spec: &AutoscaleSpec, rf: i32, obs: &Observed) -> i32 {
    let (floor, ceil) = autoscale_bounds(spec, rf);
    let since_scale = obs
        .last_scale_epoch
        .map(|t| obs.now_epoch - t)
        .unwrap_or(i64::MAX);
    let ops = ops_wish(spec, floor, obs, since_scale);
    let wish = match disk_wish(spec, rf, obs, since_scale) {
        Some(disk) => ops.max(disk),
        None => ops,
    };
    wish.clamp(floor, ceil)
}

/// Node count the command rate asks for (unclamped).
///
/// Sizing: `ceil(total_ops / target_ops_per_node)`. Hysteresis:
/// * scale UP whenever the ideal exceeds current and the up-cooldown has
///   passed — undersized clusters hurt immediately;
/// * scale DOWN only one node per stabilization window, and only when the
///   per-node load has real headroom (< 60% of target at `current - 1`
///   nodes), so the cluster doesn't flap around the threshold.
/// * no signal (bootstrap, scrape failure): hold position.
fn ops_wish(spec: &AutoscaleSpec, floor: i32, obs: &Observed, since_scale: i64) -> i32 {
    let Some(ops) = obs.ops_per_second else {
        return obs.current;
    };
    let ideal = (ops / spec.target_ops_per_node).ceil() as i32;

    if ideal > obs.current {
        if since_scale >= spec.scale_up_cooldown_seconds {
            return ideal;
        }
        return obs.current;
    }

    if ideal < obs.current && obs.current > floor {
        let after_down = (obs.current - 1).max(1);
        let load_after = ops / after_down as f64;
        if load_after < 0.6 * spec.target_ops_per_node
            && since_scale >= spec.scale_down_stabilization_seconds
        {
            return obs.current - 1;
        }
    }
    obs.current
}

/// Node count the disk fill asks for (unclamped); None without
/// `targetDiskUsedPercent`.
///
/// * UP to [`DiskUsage::nodes_for`] the target when the data, spread evenly,
///   no longer fits under it at the current size, once
///   `diskScaleUpCooldownSeconds` has passed since the last scale step.
/// * The disk never asks for a removal by itself; it *permits* one (returns
///   `current - 1`) only when the remaining nodes would stay under
///   [`DISK_DOWN_BAND`] of the target by the conservative projection, and
///   otherwise holds, which vetoes a removal the command rate wants.
/// * No complete disk reading: hold. A removal is never allowed blind.
fn disk_wish(spec: &AutoscaleSpec, rf: i32, obs: &Observed, since_scale: i64) -> Option<i32> {
    let pct = spec.target_disk_used_percent?;
    let target = (pct / 100.0).clamp(0.01, 0.99);
    let Some(d) = obs.disk else {
        return Some(obs.current);
    };
    let ideal = d.nodes_for(target);
    if ideal > obs.current {
        return Some(if since_scale >= spec.disk_scale_up_cooldown_seconds {
            ideal
        } else {
            obs.current
        });
    }
    if obs.current > 1 && d.projected_fraction_at(rf, obs.current - 1) < DISK_DOWN_BAND * target {
        Some(obs.current - 1)
    } else {
        Some(obs.current)
    }
}

/// What the stepper decided this round.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Step {
    /// Set the StatefulSet to this many replicas.
    Set(i32),
    /// At the target; nothing to do.
    Hold,
    /// Want to shrink but the cluster is not provably safe (reason inside).
    Blocked(BlockReason),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BlockReason {
    /// Some partition is below the replication factor.
    Underreplicated,
    /// Not every pod is ready — a member is joining/restarting.
    NotAllReady,
    /// Metrics could not be scraped; refuse blind scale-downs.
    NoMetrics,
    /// The StatefulSet has not converged on its current spec (previous step
    /// still in flight, or a template rollout pending).
    StatefulSetSettling,
    /// A previously removed node is still in some peer's membership view.
    MembershipSettling,
    /// Too soon after the previous scale step.
    Cooldown,
    /// The remaining nodes would fill their data volumes past the guard's
    /// ceiling (see [`DiskGuard`]).
    DiskFull,
    /// `targetDiskUsedPercent` is set but not every pod reported its disk
    /// gauges.
    NoDiskMetrics,
}

/// The safety stepper. `target` is where we eventually want to be
/// ([`autoscale_target`] or spec.nodes); the return value is what the
/// StatefulSet may be set to *now*.
///
/// Scale-up jumps straight to the target (adding nodes never removes data
/// copies). Scale-down moves ONE node per call and only while
/// `underreplicated == 0` with all pods ready, the StatefulSet converged, the
/// previously removed node gone from every peer's view, the remaining nodes'
/// projected disk use under the [`DiskGuard`] ceiling and the step cooldown
/// elapsed — the codified version of the runbook in k8s/README.md. The extra
/// gates matter because patching `replicas` triggers an immediate reconcile
/// in which readiness and the gauge are still those of the previous state.
pub fn next_replicas(target: i32, obs: &Observed) -> Step {
    use std::cmp::Ordering::*;
    match target.cmp(&obs.current) {
        Equal => Step::Hold,
        Greater => Step::Set(target),
        Less => match step_down_blocker(obs) {
            Some(why) => Step::Blocked(why),
            None => Step::Set(obs.current - 1),
        },
    }
}

/// The first gate a one-node scale-down step fails, in reporting order.
fn step_down_blocker(obs: &Observed) -> Option<BlockReason> {
    match obs.underreplicated {
        None => return Some(BlockReason::NoMetrics),
        Some(n) if n > 0 => return Some(BlockReason::Underreplicated),
        Some(_) => {}
    }
    if obs.ready < obs.current {
        return Some(BlockReason::NotAllReady);
    }
    if let Some(why) = disk_blocks_step_down(obs) {
        return Some(why);
    }
    if !obs.sts_converged {
        return Some(BlockReason::StatefulSetSettling);
    }
    if !obs.membership_converged {
        return Some(BlockReason::MembershipSettling);
    }
    if step_cooling_down(obs) {
        return Some(BlockReason::Cooldown);
    }
    None
}

/// The disk gate of a scale-down step: would the `current - 1` nodes left
/// stay under the guard's ceiling by the conservative projection
/// ([`DiskUsage::projected_fraction_at`])? Data per node grows as nodes
/// leave, so this is checked before each single step, not once for the target.
fn disk_blocks_step_down(obs: &Observed) -> Option<BlockReason> {
    let guard = obs.disk_guard?;
    match obs.disk {
        None if guard.required => Some(BlockReason::NoDiskMetrics),
        None => None,
        Some(d) if d.projected_fraction_at(obs.rf, obs.current - 1) >= guard.ceiling => {
            Some(BlockReason::DiskFull)
        }
        Some(_) => None,
    }
}

fn step_cooling_down(obs: &Observed) -> bool {
    match obs.last_scale_epoch {
        None => false,
        // A stamp from the future (clock stepped back) counts as "just now",
        // but only up to one cooldown, so a bad stamp cannot wedge scale-down.
        Some(t) => {
            let age = obs.now_epoch - t;
            age < SCALE_DOWN_STEP_COOLDOWN_SECS && age > -SCALE_DOWN_STEP_COOLDOWN_SECS
        }
    }
}

/// Command-counter rate between two samples. Counters are per-process, so a
/// pod restart can make the total go DOWN — such samples are discarded
/// (returns None and the caller re-baselines). Degenerate intervals are
/// discarded too.
pub fn ops_rate(
    prev_total: Option<f64>,
    prev_epoch: Option<i64>,
    total: f64,
    now_epoch: i64,
) -> Option<f64> {
    let (pt, pe) = (prev_total?, prev_epoch?);
    let dt = now_epoch - pe;
    if !(1..=900).contains(&dt) || total < pt {
        return None;
    }
    Some((total - pt) / dt as f64)
}

/// Observed rollout state, straight off the StatefulSet status.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct RolloutObserved {
    /// `spec.replicas` the controller settled on this pass.
    pub replicas: i32,
    /// Pods passing readiness.
    pub ready: i32,
    /// Worst underreplicated count; `None` = metrics unavailable.
    pub underreplicated: Option<i64>,
    /// True when the StatefulSet's update revision differs from its current
    /// revision — i.e. the pod template changed and pods still need replacing.
    pub revision_changed: bool,
    /// Pods already carrying the update revision.
    pub updated: i32,
    /// `rollingUpdate.partition` the controller published last pass.
    pub partition: Option<i32>,
}

/// What to do with `rollingUpdate.partition` this reconcile.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Rollout {
    /// No template change in flight — let the StatefulSet run unpartitioned.
    Idle,
    /// Hold the partition here; the health gate is not satisfied.
    Blocked(i32),
    /// Move the partition down to this value, releasing one more pod.
    Advance(i32),
    /// Every pod carries the new revision.
    Done,
}

/// Health-gated canary walk of `rollingUpdate.partition` (T2-15).
///
/// A plain StatefulSet rolling update is gated only on pod *readiness*, and
/// readiness means "serving", not "the cluster is fully replicated". With
/// RF=2, restarting pod B while pod A's partitions are still under-replicated
/// leaves a single-copy window. So the controller drives the rollout itself:
/// freeze it at `partition == replicas`, then release exactly one pod at a
/// time, and only while every partition is fully replicated and every pod is
/// ready.
///
/// The gate is deliberately the same one scale-down uses — `underreplicated ==
/// 0` and all pods ready — because it is the same question: is it safe to take
/// a node away right now?
///
/// Unknown metrics block: without `underreplicated` we cannot prove safety,
/// and a stuck rollout is visible and recoverable, whereas one that proceeded
/// blind is neither.
pub fn rollout_step(o: &RolloutObserved) -> Rollout {
    if !o.revision_changed {
        return Rollout::Idle;
    }
    if o.updated >= o.replicas {
        return Rollout::Done;
    }
    // First pass of a rollout: freeze before anything is replaced.
    let current = o.partition.unwrap_or(o.replicas).clamp(0, o.replicas);
    if o.partition.is_none() && current > 0 {
        return Rollout::Blocked(current);
    }
    let healthy = o.ready >= o.replicas && o.underreplicated == Some(0);
    if !healthy {
        return Rollout::Blocked(current);
    }
    if current == 0 {
        // Already fully released; waiting for the last pod to report updated.
        return Rollout::Blocked(0);
    }
    Rollout::Advance(current - 1)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn spec() -> AutoscaleSpec {
        AutoscaleSpec {
            min_nodes: 3,
            max_nodes: 10,
            target_ops_per_node: 1000.0,
            scale_down_stabilization_seconds: 300,
            scale_up_cooldown_seconds: 60,
            target_disk_used_percent: None,
            disk_scale_up_cooldown_seconds: 1800,
        }
    }

    fn obs(current: i32, ops: Option<f64>) -> Observed {
        Observed {
            current,
            ready: current,
            underreplicated: Some(0),
            ops_per_second: ops,
            now_epoch: 10_000,
            last_scale_epoch: None,
            sts_converged: true,
            membership_converged: true,
            rf: 2,
            disk: None,
            disk_guard: None,
        }
    }

    #[test]
    fn sizes_from_load() {
        // 4500 ops/s at 1000/node → 5 nodes.
        assert_eq!(autoscale_target(&spec(), 2, &obs(3, Some(4500.0))), 5);
    }

    #[test]
    fn respects_ceiling_and_floor() {
        assert_eq!(autoscale_target(&spec(), 2, &obs(3, Some(50_000.0))), 10);
        // rf+1 beats a too-low minNodes.
        let mut s = spec();
        s.min_nodes = 1;
        assert_eq!(autoscale_target(&s, 2, &obs(3, Some(1.0))), 3);
    }

    #[test]
    fn no_signal_holds() {
        assert_eq!(autoscale_target(&spec(), 2, &obs(5, None)), 5);
    }

    #[test]
    fn up_cooldown_defers() {
        let mut o = obs(3, Some(9000.0));
        o.last_scale_epoch = Some(o.now_epoch - 10); // scaled 10s ago
        assert_eq!(autoscale_target(&spec(), 2, &o), 3);
        o.last_scale_epoch = Some(o.now_epoch - 61);
        assert_eq!(autoscale_target(&spec(), 2, &o), 9);
    }

    #[test]
    fn down_needs_headroom_and_stabilization() {
        // 5 nodes, 500 ops/s total → ideal 1, but going 5→4 needs
        // load_after < 600 (0.6 * target): 500/4 = 125 ✓, and the window.
        let mut o = obs(5, Some(500.0));
        o.last_scale_epoch = Some(o.now_epoch - 100); // window not passed
        assert_eq!(autoscale_target(&spec(), 2, &o), 5);
        o.last_scale_epoch = Some(o.now_epoch - 301);
        assert_eq!(autoscale_target(&spec(), 2, &o), 4); // one step only
    }

    #[test]
    fn down_hysteresis_blocks_flapping() {
        // 4 nodes at 2500 total: ideal 3, but 2500/3 = 833 > 600 → hold.
        let mut o = obs(4, Some(2500.0));
        o.last_scale_epoch = Some(o.now_epoch - 1000);
        assert_eq!(autoscale_target(&spec(), 2, &o), 4);
    }

    #[test]
    fn stepper_scales_up_in_one_jump() {
        assert_eq!(next_replicas(7, &obs(3, None)), Step::Set(7));
    }

    #[test]
    fn stepper_scales_down_one_at_a_time() {
        assert_eq!(next_replicas(3, &obs(6, None)), Step::Set(5));
    }

    #[test]
    fn stepper_blocks_when_underreplicated() {
        let mut o = obs(6, None);
        o.underreplicated = Some(17);
        assert_eq!(
            next_replicas(3, &o),
            Step::Blocked(BlockReason::Underreplicated)
        );
    }

    #[test]
    fn stepper_blocks_without_metrics() {
        let mut o = obs(6, None);
        o.underreplicated = None;
        assert_eq!(next_replicas(3, &o), Step::Blocked(BlockReason::NoMetrics));
    }

    #[test]
    fn stepper_blocks_when_pods_unready() {
        let mut o = obs(6, None);
        o.ready = 5;
        assert_eq!(
            next_replicas(3, &o),
            Step::Blocked(BlockReason::NotAllReady)
        );
    }

    /// The 6 -> 5 patch triggers an immediate reconcile; the StatefulSet
    /// status still describes the old generation there, so a 5 -> 4 step
    /// (two pods terminating together under Parallel) must wait.
    #[test]
    fn stepper_waits_for_statefulset_to_converge() {
        let mut o = obs(5, None);
        o.sts_converged = false;
        assert_eq!(
            next_replicas(3, &o),
            Step::Blocked(BlockReason::StatefulSetSettling)
        );
    }

    #[test]
    fn stepper_waits_until_removed_node_left_every_view() {
        let mut o = obs(5, None);
        o.membership_converged = false;
        assert_eq!(
            next_replicas(3, &o),
            Step::Blocked(BlockReason::MembershipSettling)
        );
    }

    #[test]
    fn stepper_enforces_cooldown_between_steps() {
        let mut o = obs(5, None);
        o.last_scale_epoch = Some(o.now_epoch - 5);
        assert_eq!(next_replicas(3, &o), Step::Blocked(BlockReason::Cooldown));
        o.last_scale_epoch = Some(o.now_epoch - SCALE_DOWN_STEP_COOLDOWN_SECS);
        assert_eq!(next_replicas(3, &o), Step::Set(4));
    }

    #[test]
    fn cooldown_ignores_implausible_future_stamps() {
        let mut o = obs(5, None);
        o.last_scale_epoch = Some(o.now_epoch + 5); // small skew: still cooling
        assert_eq!(next_replicas(3, &o), Step::Blocked(BlockReason::Cooldown));
        o.last_scale_epoch = Some(o.now_epoch + 86_400); // garbage: do not wedge
        assert_eq!(next_replicas(3, &o), Step::Set(4));
    }

    #[test]
    fn scale_up_ignores_the_down_gates() {
        let mut o = obs(3, None);
        o.sts_converged = false;
        o.membership_converged = false;
        o.last_scale_epoch = Some(o.now_epoch);
        assert_eq!(next_replicas(5, &o), Step::Set(5));
    }

    fn sts() -> StsObserved {
        StsObserved {
            generation: Some(7),
            observed_generation: Some(7),
            spec_replicas: 5,
            status_replicas: 5,
            ready_replicas: 5,
            revision_pending: false,
        }
    }

    #[test]
    fn sts_converged_requires_everything() {
        assert!(sts_converged(&sts()));
        let mut o = sts();
        o.observed_generation = Some(6); // status of the previous spec
        assert!(!sts_converged(&o));
        let mut o = sts();
        o.observed_generation = None;
        assert!(!sts_converged(&o));
        let mut o = sts();
        o.status_replicas = 6; // pod still terminating
        assert!(!sts_converged(&o));
        let mut o = sts();
        o.ready_replicas = 4;
        assert!(!sts_converged(&o));
        let mut o = sts();
        o.revision_pending = true;
        assert!(!sts_converged(&o));
    }

    /// One healthy answer among failed scrapes used to read as "0".
    #[test]
    fn gate_blocks_on_partial_scrape() {
        let ok = [Some(0), Some(0), Some(0)];
        assert_eq!(gate_underreplicated(3, 3, 3, &ok), Some(0));
        // 1 of 3 answered
        assert_eq!(gate_underreplicated(3, 3, 1, &[Some(0)]), None);
        // a pod has no IP yet: eligible < replicas
        assert_eq!(gate_underreplicated(3, 2, 2, &[Some(0), Some(0)]), None);
        // a terminating extra pod: eligible > replicas
        assert_eq!(gate_underreplicated(3, 4, 4, &[Some(0); 4]), None);
        // a pod answered without the gauge
        assert_eq!(
            gate_underreplicated(3, 3, 3, &[Some(0), None, Some(0)]),
            None
        );
        assert_eq!(gate_underreplicated(0, 0, 0, &[]), None);
    }

    #[test]
    fn gate_takes_the_worst_value() {
        assert_eq!(
            gate_underreplicated(3, 3, 3, &[Some(0), Some(9), Some(2)]),
            Some(9)
        );
    }

    #[test]
    fn membership_needs_every_view_at_replica_count() {
        assert!(membership_converged(3, 3, 3, &[Some(3), Some(3), Some(3)]));
        // one peer still lists the removed node
        assert!(!membership_converged(3, 3, 3, &[Some(3), Some(4), Some(3)]));
        assert!(!membership_converged(3, 3, 3, &[Some(3), None, Some(3)]));
        assert!(!membership_converged(3, 3, 2, &[Some(3), Some(3)]));
        assert!(!membership_converged(3, 2, 2, &[Some(3), Some(3)]));
    }

    fn rec() -> ReclaimObserved {
        ReclaimObserved {
            replicas: 5,
            ready: 5,
            underreplicated: Some(0),
            sts_converged: true,
            membership_converged: true,
            now_epoch: 100_000,
            last_scale_epoch: Some(100_000 - RECLAIM_GRACE_SECS),
        }
    }

    #[test]
    fn reclaim_only_from_a_settled_replicated_cluster() {
        assert!(may_reclaim(&rec()));
        let mut o = rec();
        o.underreplicated = None;
        assert!(!may_reclaim(&o));
        let mut o = rec();
        o.underreplicated = Some(1);
        assert!(!may_reclaim(&o));
        let mut o = rec();
        o.sts_converged = false;
        assert!(!may_reclaim(&o));
        let mut o = rec();
        o.membership_converged = false;
        assert!(!may_reclaim(&o));
        let mut o = rec();
        o.ready = 4;
        assert!(!may_reclaim(&o));
    }

    /// A zero reading taken just after the pod left does not yet prove the
    /// survivors finished taking over its data.
    #[test]
    fn reclaim_waits_out_the_grace_after_a_scale_step() {
        let mut o = rec();
        o.last_scale_epoch = Some(o.now_epoch - 10);
        assert!(!may_reclaim(&o));
        o.last_scale_epoch = None; // scaled before the operator tracked it
        assert!(may_reclaim(&o));
    }

    #[test]
    fn only_retired_ordinals_are_reclaimable() {
        assert_eq!(retired_ordinal("kv", "data-kv-5", 5), Some(5));
        assert_eq!(retired_ordinal("kv", "data-kv-9", 5), Some(9));
        assert_eq!(retired_ordinal("kv", "data-kv-4", 5), None); // live
        assert_eq!(retired_ordinal("kv", "data-other-7", 5), None);
        assert_eq!(retired_ordinal("kv", "data-kv-x", 5), None);
        assert_eq!(retired_ordinal("kv", "data-kv-5-extra", 5), None);
    }

    #[test]
    fn stepper_holds_at_target() {
        assert_eq!(next_replicas(4, &obs(4, None)), Step::Hold);
    }

    fn ro(replicas: i32, partition: Option<i32>) -> RolloutObserved {
        RolloutObserved {
            replicas,
            ready: replicas,
            underreplicated: Some(0),
            revision_changed: true,
            updated: 0,
            partition,
        }
    }

    #[test]
    fn rollout_is_idle_without_a_template_change() {
        let mut o = ro(3, None);
        o.revision_changed = false;
        assert_eq!(rollout_step(&o), Rollout::Idle);
    }

    /// The first pass must freeze the rollout, not let k8s replace a pod
    /// before the controller has looked at cluster health even once.
    #[test]
    fn rollout_freezes_before_replacing_anything() {
        assert_eq!(rollout_step(&ro(3, None)), Rollout::Blocked(3));
    }

    #[test]
    fn rollout_releases_one_pod_at_a_time_while_healthy() {
        assert_eq!(rollout_step(&ro(3, Some(3))), Rollout::Advance(2));
        assert_eq!(rollout_step(&ro(3, Some(2))), Rollout::Advance(1));
        assert_eq!(rollout_step(&ro(3, Some(1))), Rollout::Advance(0));
    }

    /// The whole point: under-replicated means "do not take another node",
    /// which readiness alone would have allowed.
    #[test]
    fn rollout_holds_while_underreplicated() {
        let mut o = ro(3, Some(2));
        o.underreplicated = Some(4);
        assert_eq!(rollout_step(&o), Rollout::Blocked(2));
    }

    #[test]
    fn rollout_holds_while_a_pod_is_unready() {
        let mut o = ro(3, Some(2));
        o.ready = 2;
        assert_eq!(rollout_step(&o), Rollout::Blocked(2));
    }

    /// No metrics = no proof of safety = do not advance.
    #[test]
    fn rollout_holds_without_metrics() {
        let mut o = ro(3, Some(2));
        o.underreplicated = None;
        assert_eq!(rollout_step(&o), Rollout::Blocked(2));
    }

    #[test]
    fn rollout_completes_when_every_pod_is_updated() {
        let mut o = ro(3, Some(0));
        o.updated = 3;
        assert_eq!(rollout_step(&o), Rollout::Done);
    }

    /// At partition 0 the last pod is still being replaced; holding (rather
    /// than reporting Done) keeps the phase honest until the status confirms.
    #[test]
    fn rollout_waits_at_zero_for_the_last_pod() {
        let mut o = ro(3, Some(0));
        o.updated = 2;
        assert_eq!(rollout_step(&o), Rollout::Blocked(0));
    }

    #[test]
    fn rate_discards_restarts_and_bad_intervals() {
        assert_eq!(ops_rate(Some(100.0), Some(0), 700.0, 60), Some(10.0));
        assert_eq!(ops_rate(Some(100.0), Some(0), 50.0, 60), None); // reset
        assert_eq!(ops_rate(Some(100.0), Some(0), 700.0, 0), None); // dt=0
        assert_eq!(ops_rate(Some(100.0), Some(0), 700.0, 9999), None); // stale
        assert_eq!(ops_rate(None, None, 700.0, 60), None); // no baseline
    }

    // ── disk signal ──────────────────────────────────────────────────────

    const GIB: i64 = 1 << 30;

    /// Pods with 100 GiB volumes at these used percentages.
    fn disk(used_pct: &[i64]) -> DiskUsage {
        let per_pod: Vec<_> = used_pct
            .iter()
            .map(|p| Some((100 * GIB, (100 - p) * GIB)))
            .collect();
        let n = per_pod.len();
        fold_disk(n as i32, n, n, &per_pod).expect("complete reading")
    }

    fn disk_spec(target_pct: f64) -> AutoscaleSpec {
        AutoscaleSpec {
            target_disk_used_percent: Some(target_pct),
            ..spec()
        }
    }

    /// `obs` with a disk reading and an idle command rate (the ops side then
    /// wants to shrink, so these tests isolate what the disk allows).
    fn dobs(used_pct: &[i64]) -> Observed {
        let mut o = obs(used_pct.len() as i32, Some(0.0));
        o.disk = Some(disk(used_pct));
        o.last_scale_epoch = Some(o.now_epoch - 100_000);
        o
    }

    #[test]
    fn fold_disk_needs_every_pod() {
        let full = [Some((100, 40)), Some((100, 60)), Some((200, 100))];
        let d = fold_disk(3, 3, 3, &full).unwrap();
        assert_eq!(d.nodes, 3);
        assert_eq!(d.used_bytes, 60.0 + 40.0 + 100.0);
        assert_eq!(d.min_total_bytes, 100.0);
        assert_eq!(d.worst_fraction, 0.6);
        // a pod did not answer / has no IP / lacks a gauge / reports size 0
        assert_eq!(fold_disk(3, 3, 2, &full[..2]), None);
        assert_eq!(fold_disk(3, 2, 2, &full[..2]), None);
        assert_eq!(fold_disk(3, 3, 3, &[full[0], None, full[2]]), None);
        assert_eq!(fold_disk(3, 3, 3, &[full[0], Some((0, 0)), full[2]]), None);
        assert_eq!(fold_disk(0, 0, 0, &[]), None);
        // avail above total (racy statvfs) counts as empty, not negative
        assert_eq!(
            fold_disk(1, 1, 1, &[Some((100, 150))]).unwrap().used_bytes,
            0.0
        );
    }

    #[test]
    fn projection_spreads_the_data_over_the_remaining_nodes() {
        // 3 x 60% = 180 GiB of copies; on 2 nodes that is 90% each.
        let d = disk(&[60, 60, 60]);
        assert!((d.mean_fraction_at(2, 2) - 0.9).abs() < 1e-9);
        assert!((d.worst_fraction_at(2, 2) - 0.9).abs() < 1e-9);
        // on 4 nodes: 45%
        assert!((d.mean_fraction_at(2, 4) - 0.45).abs() < 1e-9);
        // The copies already include every replica: RF changes nothing while
        // the cluster has at least RF nodes...
        assert_eq!(d.mean_fraction_at(3, 4), d.mean_fraction_at(2, 4));
        // ...and below RF each node holds everything, so it stops growing.
        assert_eq!(d.mean_fraction_at(3, 2), d.mean_fraction_at(3, 3));
    }

    #[test]
    fn projection_keeps_the_fullest_node() {
        // One node holds far more than the rest (e.g. partitions it gave up
        // and has not purged yet). The mean at 3 nodes is ~42%, but that node
        // would sit at 65% * 4/3 = 87%.
        let d = disk(&[65, 20, 20, 20]);
        assert!(d.mean_fraction_at(2, 3) < 0.45);
        assert!((d.projected_fraction_at(2, 3) - 0.65 * 4.0 / 3.0).abs() < 1e-9);
    }

    #[test]
    fn nodes_for_sizes_to_the_target() {
        // 240 GiB of copies on 100 GiB volumes at 70%: 240/70 = 3.43 -> 4.
        assert_eq!(disk(&[80, 80, 80]).nodes_for(0.7), 4);
        // exactly on target needs no extra node
        assert_eq!(disk(&[70, 70, 70]).nodes_for(0.7), 3);
        assert_eq!(disk(&[0, 0, 0]).nodes_for(0.7), 1);
    }

    #[test]
    fn disk_scales_up_after_its_cooldown() {
        let s = disk_spec(70.0);
        let mut o = dobs(&[80, 80, 80]);
        assert_eq!(autoscale_target(&s, 2, &o), 4);
        // Within diskScaleUpCooldownSeconds of the last step: hold, even
        // though the ops up-cooldown (60 s) has long passed.
        o.last_scale_epoch = Some(o.now_epoch - 600);
        assert_eq!(autoscale_target(&s, 2, &o), 3);
        o.last_scale_epoch = Some(o.now_epoch - s.disk_scale_up_cooldown_seconds);
        assert_eq!(autoscale_target(&s, 2, &o), 4);
        // capped by maxNodes
        let mut o = dobs(&[95, 95, 95]);
        o.current = 3;
        let mut small = s.clone();
        small.max_nodes = 4;
        assert_eq!(autoscale_target(&small, 2, &o), 4);
    }

    #[test]
    fn disk_scales_up_without_an_ops_rate() {
        let mut o = dobs(&[80, 80, 80]);
        o.ops_per_second = None;
        assert_eq!(autoscale_target(&disk_spec(70.0), 2, &o), 4);
    }

    #[test]
    fn ops_scale_up_wins_over_a_disk_hold() {
        let mut o = dobs(&[30, 30, 30]);
        o.ops_per_second = Some(6500.0);
        assert_eq!(autoscale_target(&disk_spec(70.0), 2, &o), 7);
    }

    /// Desired = max(ops, disk): a busy cluster grows on load, a full one on
    /// disk, whichever asks for more.
    #[test]
    fn desired_is_the_larger_of_both_signals() {
        let mut o = dobs(&[80, 80, 80]);
        o.ops_per_second = Some(3500.0); // ops: 4, disk: 4
        assert_eq!(autoscale_target(&disk_spec(70.0), 2, &o), 4);
        o.ops_per_second = Some(5500.0); // ops: 6 > disk: 4
        assert_eq!(autoscale_target(&disk_spec(70.0), 2, &o), 6);
        o.ops_per_second = Some(500.0); // ops: hold/down < disk: 4
        assert_eq!(autoscale_target(&disk_spec(70.0), 2, &o), 4);
    }

    #[test]
    fn disk_vetoes_an_ops_scale_down() {
        // 5 x 60% on the way to 4 nodes: 75% each > target 70%.
        assert_eq!(autoscale_target(&disk_spec(70.0), 2, &dobs(&[60; 5])), 5);
        // 5 x 52%: 65% after the removal, under target but inside the band
        // (0.9 * 70% = 63%): still hold.
        assert_eq!(autoscale_target(&disk_spec(70.0), 2, &dobs(&[52; 5])), 5);
        // 5 x 30%: 37.5% after the removal, plenty of room.
        assert_eq!(autoscale_target(&disk_spec(70.0), 2, &dobs(&[30; 5])), 4);
    }

    #[test]
    fn disk_veto_uses_the_fullest_node() {
        // mean at 3 nodes is ~42% (fine) but the 65% node would reach 87%.
        let o = dobs(&[65, 20, 20, 20]);
        assert_eq!(autoscale_target(&disk_spec(70.0), 2, &o), 4);
    }

    #[test]
    fn disk_never_asks_for_a_removal_by_itself() {
        // Empty disks but the ops side holds (load right at target).
        let mut o = dobs(&[5; 5]);
        o.ops_per_second = Some(4500.0);
        assert_eq!(autoscale_target(&disk_spec(70.0), 2, &o), 5);
    }

    #[test]
    fn missing_disk_reading_blocks_autoscaler_shrink_only() {
        let s = disk_spec(70.0);
        let mut o = obs(5, Some(0.0));
        o.last_scale_epoch = Some(o.now_epoch - 100_000);
        assert_eq!(autoscale_target(&s, 2, &o), 5, "no blind removal");
        o.ops_per_second = Some(7500.0);
        assert_eq!(autoscale_target(&s, 2, &o), 8, "ops can still grow");
        // without targetDiskUsedPercent nothing changes
        o.ops_per_second = Some(0.0);
        assert_eq!(autoscale_target(&spec(), 2, &o), 4);
    }

    /// After 3 -> 5 the old nodes still hold what they gave up. Within the
    /// disk cooldown that must not size the cluster up again.
    #[test]
    fn stale_bytes_after_a_scale_out_do_not_cascade() {
        // New nodes still streaming, old ones not purged: the mean (75%) is
        // over target, but the last step was 2 minutes ago.
        let mut o = dobs(&[85, 85, 85, 60, 60]);
        o.last_scale_epoch = Some(o.now_epoch - 120);
        assert_eq!(autoscale_target(&disk_spec(70.0), 2, &o), 5);
        // Settled but not purged: the mean (67%) is under target, so no
        // further growth although the fullest node is above it.
        let mut o = dobs(&[85, 85, 85, 40, 40]);
        o.last_scale_epoch = Some(o.now_epoch - 100_000);
        assert_eq!(autoscale_target(&disk_spec(70.0), 2, &o), 5);
    }

    fn guarded(used_pct: &[i64], guard: DiskGuard) -> Observed {
        let mut o = dobs(used_pct);
        o.disk_guard = Some(guard);
        o
    }

    #[test]
    fn stepper_refuses_a_step_that_overfills_the_survivors() {
        let g = disk_guard(Some(70.0), 90);
        // 4 x 60% -> 3 nodes at 80%: blocked
        assert_eq!(
            next_replicas(3, &guarded(&[60; 4], g)),
            Step::Blocked(BlockReason::DiskFull)
        );
        // 4 x 50% -> 3 nodes at 66.7%: allowed
        assert_eq!(next_replicas(3, &guarded(&[50; 4], g)), Step::Set(3));
        // Checked per step, not once for the target: 5 x 40% -> 4 at 50% is
        // fine, while 3 x 67% -> 2 would be over 100%.
        assert_eq!(next_replicas(2, &guarded(&[40; 5], g)), Step::Set(4));
        assert_eq!(
            next_replicas(2, &guarded(&[67; 3], g)),
            Step::Blocked(BlockReason::DiskFull)
        );
    }

    #[test]
    fn stepper_disk_guard_defaults_to_the_write_stop_mark() {
        // A fixed-size cluster: no target, ceiling = high-water 90%.
        let g = disk_guard(None, 90);
        assert_eq!(next_replicas(3, &guarded(&[60; 4], g)), Step::Set(3)); // 80%
        assert_eq!(
            next_replicas(3, &guarded(&[70; 4], g)), // 93%
            Step::Blocked(BlockReason::DiskFull)
        );
        // No reading: best effort, the other gates decide.
        let mut o = obs(4, None);
        o.disk_guard = Some(g);
        assert_eq!(next_replicas(3, &o), Step::Set(3));
        // With a configured target a missing reading blocks.
        o.disk_guard = Some(disk_guard(Some(70.0), 90));
        assert_eq!(
            next_replicas(3, &o),
            Step::Blocked(BlockReason::NoDiskMetrics)
        );
    }

    #[test]
    fn disk_guard_never_slows_a_scale_up() {
        let o = guarded(&[95; 3], disk_guard(Some(70.0), 90));
        assert_eq!(next_replicas(5, &o), Step::Set(5));
    }

    #[test]
    fn high_water_is_read_like_the_server_reads_it() {
        let mut env = std::collections::BTreeMap::new();
        assert_eq!(high_water_pct(&env), 90);
        env.insert("MAREKVS_DISK_HIGH_WATER_PCT".into(), "80".into());
        assert_eq!(high_water_pct(&env), 80);
        env.insert("MAREKVS_DISK_HIGH_WATER_PCT".into(), "0".into());
        assert_eq!(high_water_pct(&env), 90);
        env.insert("MAREKVS_DISK_HIGH_WATER_PCT".into(), "101".into());
        assert_eq!(high_water_pct(&env), 90);
        env.insert("MAREKVS_DISK_HIGH_WATER_PCT".into(), "x".into());
        assert_eq!(high_water_pct(&env), 90);
        assert_eq!(disk_guard(Some(70.0), 80).ceiling, 0.7);
        assert_eq!(disk_guard(None, 80).ceiling, 0.8);
    }
}
