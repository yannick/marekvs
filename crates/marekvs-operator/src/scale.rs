//! Pure scaling decisions — no Kubernetes types, fully unit-tested.
//!
//! Two separate questions, two functions:
//!
//! 1. [`autoscale_target`] — how many nodes *should* exist (the autoscaler's
//!    sizing decision, with hysteresis and time windows).
//! 2. [`next_replicas`] — what the StatefulSet may be set to *right now*
//!    (the safety stepper: up freely, down one node at a time and only
//!    while every partition is fully replicated).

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
}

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

/// The autoscaler's ideal node count, given the observed load.
///
/// Sizing: `ceil(total_ops / target_ops_per_node)`, clamped to
/// `[max(min_nodes, rf+1), max_nodes]`. Hysteresis:
/// * scale UP whenever the ideal exceeds current and the up-cooldown has
///   passed — undersized clusters hurt immediately;
/// * scale DOWN only one node per stabilization window, and only when the
///   per-node load has real headroom (< 60% of target at `current - 1`
///   nodes), so the cluster doesn't flap around the threshold.
pub fn autoscale_target(spec: &AutoscaleSpec, rf: i32, obs: &Observed) -> i32 {
    let floor = spec.min_nodes.max(rf + 1);
    let ceil = spec.max_nodes.max(floor);
    let clamp = |n: i32| n.clamp(floor, ceil);

    let Some(ops) = obs.ops_per_second else {
        // No load signal (bootstrap, scrape failure): hold position.
        return clamp(obs.current);
    };
    let ideal = (ops / spec.target_ops_per_node).ceil() as i32;

    let since_scale = obs
        .last_scale_epoch
        .map(|t| obs.now_epoch - t)
        .unwrap_or(i64::MAX);

    if ideal > obs.current {
        if since_scale >= spec.scale_up_cooldown_seconds {
            return clamp(ideal);
        }
        return clamp(obs.current);
    }

    if ideal < obs.current && obs.current > floor {
        let after_down = (obs.current - 1).max(1);
        let load_after = ops / after_down as f64;
        if load_after < 0.6 * spec.target_ops_per_node
            && since_scale >= spec.scale_down_stabilization_seconds
        {
            return clamp(obs.current - 1);
        }
    }
    clamp(obs.current)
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
}

/// The safety stepper. `target` is where we eventually want to be
/// ([`autoscale_target`] or spec.nodes); the return value is what the
/// StatefulSet may be set to *now*.
///
/// Scale-up jumps straight to the target (adding nodes never removes data
/// copies). Scale-down moves ONE node per call and only while
/// `underreplicated == 0` with all pods ready, the StatefulSet converged, the
/// previously removed node gone from every peer's view and the step cooldown
/// elapsed — the codified version of the runbook in k8s/README.md. The extra
/// gates matter because patching `replicas` triggers an immediate reconcile
/// in which readiness and the gauge are still those of the previous state.
pub fn next_replicas(target: i32, obs: &Observed) -> Step {
    use std::cmp::Ordering::*;
    match target.cmp(&obs.current) {
        Equal => Step::Hold,
        Greater => Step::Set(target),
        Less => match obs.underreplicated {
            None => Step::Blocked(BlockReason::NoMetrics),
            Some(n) if n > 0 => Step::Blocked(BlockReason::Underreplicated),
            Some(_) if obs.ready < obs.current => Step::Blocked(BlockReason::NotAllReady),
            Some(_) if !obs.sts_converged => Step::Blocked(BlockReason::StatefulSetSettling),
            Some(_) if !obs.membership_converged => Step::Blocked(BlockReason::MembershipSettling),
            Some(_) if step_cooling_down(obs) => Step::Blocked(BlockReason::Cooldown),
            Some(_) => Step::Set(obs.current - 1),
        },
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
}
