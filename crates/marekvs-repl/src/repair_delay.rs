//! Crash-repair delay (docs/membership.md "Crash handling").
//!
//! When an owner drops out of placement (it crashed, was killed, exited after a
//! drain, or restarted and is back as `Joining`), HRW promotes a new owner for
//! each of its partitions. A node that restarts within seconds is an owner again
//! as soon as it is `Active`, and then needs nothing but cursor catch-up. If the
//! promoted owner had started to copy those partitions the moment it gained
//! them, every quick pod restart would cost a full re-replication of about
//! `P × N / n` partitions, all of it thrown away a few seconds later.
//!
//! So a node that gains a partition through such a loss waits `repair_delay`
//! (30 s plus a per-partition jitter of up to 10 s by default) before it repairs
//! it. Until then, for that partition, it:
//!
//! - starts no bootstrap stream and no Merkle exchange that could pull data,
//!   and answers none (an incoming `MerkleRoot` gets no reply, as for a failed
//!   scan). Every third round it offers its own copy push-only, like stranded
//!   data, so writes it accepted as an owner reach a settled owner;
//! - serves reads by read-through from the surviving owners instead of from its
//!   own, still incomplete copy;
//! - refuses to be a bootstrap or seed-sync source, and answers no fetch for it.
//!
//! Writes are never held: the node accepts them as an owner and the ring pushes
//! them to the other owners as usual. The delay only defers anti-entropy, and
//! nothing is deleted, so no data can be lost by it.
//!
//! When the delay ends the node repairs the partition: an empty partition is
//! streamed from a surviving owner with the bootstrap protocol (reads stay
//! read-through until its `BootstrapDone`), a partition holding some data is
//! repaired by Merkle anti-entropy. When the lost owner comes back first, the
//! partition simply leaves this node's ownership and the delay is cancelled.
//!
//! Every node sees the same view transitions, so every node also records which
//! *other* nodes were just promoted. Those are avoided as anti-entropy peers,
//! fetch targets and bootstrap sources while their delay can still be running:
//! the surviving owners keep exchanging with each other, and nobody waits on a
//! node that will not answer.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use marekvs_cluster::{NodePhase, View};
use marekvs_core::ikey::Pid;
use marekvs_core::{NodeId, PARTITIONS};

/// `MAREKVS_REPAIR_DELAY_MS` (default 30 000; `0` disables the delay).
pub(crate) fn repair_delay() -> Duration {
    static V: OnceLock<Duration> = OnceLock::new();
    *V.get_or_init(|| {
        Duration::from_millis(
            std::env::var("MAREKVS_REPAIR_DELAY_MS")
                .ok()
                .and_then(|v| v.parse::<u64>().ok())
                .unwrap_or(30_000),
        )
    })
}

/// `MAREKVS_REPAIR_DELAY_JITTER_MS` (default 10 000): the upper bound of the
/// uniform per-partition jitter added to [`repair_delay`].
pub(crate) fn repair_delay_jitter() -> Duration {
    static V: OnceLock<Duration> = OnceLock::new();
    *V.get_or_init(|| {
        Duration::from_millis(
            std::env::var("MAREKVS_REPAIR_DELAY_JITTER_MS")
                .ok()
                .and_then(|v| v.parse::<u64>().ok())
                .unwrap_or(10_000),
        )
    })
}

/// The delay settings one node runs with.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct DelayConfig {
    pub delay: Duration,
    pub jitter: Duration,
}

impl DelayConfig {
    pub fn from_env() -> DelayConfig {
        DelayConfig {
            delay: repair_delay(),
            jitter: repair_delay_jitter(),
        }
    }

    pub fn enabled(&self) -> bool {
        !self.delay.is_zero()
    }
}

/// [`DelayConfig`] readable and replaceable without a lock (tests shorten it
/// on a running engine).
pub(crate) struct SharedDelayConfig {
    delay_ms: AtomicU64,
    jitter_ms: AtomicU64,
}

impl SharedDelayConfig {
    pub fn new(cfg: DelayConfig) -> SharedDelayConfig {
        let s = SharedDelayConfig {
            delay_ms: AtomicU64::new(0),
            jitter_ms: AtomicU64::new(0),
        };
        s.set(cfg);
        s
    }

    pub fn get(&self) -> DelayConfig {
        DelayConfig {
            delay: Duration::from_millis(self.delay_ms.load(Ordering::Relaxed)),
            jitter: Duration::from_millis(self.jitter_ms.load(Ordering::Relaxed)),
        }
    }

    pub fn set(&self, cfg: DelayConfig) {
        self.delay_ms
            .store(cfg.delay.as_millis() as u64, Ordering::Relaxed);
        self.jitter_ms
            .store(cfg.jitter.as_millis() as u64, Ordering::Relaxed);
    }
}

/// What one view transition changed.
#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct Observed {
    /// Partitions this node gained through a lost owner; their repair is now
    /// delayed.
    pub delayed: Vec<Pid>,
    /// Delayed or repairing partitions this node no longer owns.
    pub cancelled: Vec<Pid>,
}

/// One bit per partition, readable without a lock (the read path checks it on
/// every remote-capable read).
pub(crate) struct PidBits {
    words: Box<[AtomicU64]>,
}

impl PidBits {
    pub fn new() -> PidBits {
        PidBits {
            words: (0..(PARTITIONS as usize).div_ceil(64))
                .map(|_| AtomicU64::new(0))
                .collect(),
        }
    }

    pub fn get(&self, pid: Pid) -> bool {
        let pid = pid as usize;
        self.words
            .get(pid / 64)
            .is_some_and(|w| w.load(Ordering::Acquire) & (1 << (pid % 64)) != 0)
    }

    fn store(&self, set: impl Iterator<Item = Pid>) {
        let mut words = vec![0u64; self.words.len()];
        for pid in set {
            let pid = pid as usize;
            if let Some(w) = words.get_mut(pid / 64) {
                *w |= 1 << (pid % 64);
            }
        }
        for (slot, w) in self.words.iter().zip(words) {
            slot.store(w, Ordering::Release);
        }
    }
}

/// Per-node repair-delay state. Lives behind a mutex in `ReplEngine`; the bits
/// mirror `own ∪ repairing` for lock-free reads.
#[derive(Default)]
pub(crate) struct RepairDelays {
    /// The last view observed (the transition base).
    prev: Option<Arc<View>>,
    /// Partitions this node gained through a lost owner → when their repair
    /// may start.
    own: HashMap<Pid, Instant>,
    /// Released partitions whose bootstrap stream is in flight: still not
    /// served locally, still no source for others.
    repairing: HashSet<Pid>,
    /// Other nodes promoted the same way → until when they may still be
    /// delaying (their delay plus the maximum jitter, measured from our view).
    peers: HashMap<(Pid, NodeId), Instant>,
}

fn phase_of(view: &View, node: NodeId) -> Option<NodePhase> {
    view.members
        .iter()
        .find(|m| m.node == node)
        .map(|m| m.phase)
}

impl RepairDelays {
    /// Fold a new view in. `jitter(pid)` returns the jitter for one gained
    /// partition (at most `cfg.jitter`).
    pub fn observe(
        &mut self,
        view: &Arc<View>,
        n: usize,
        self_id: NodeId,
        now: Instant,
        cfg: DelayConfig,
        mut jitter: impl FnMut(Pid) -> Duration,
    ) -> Observed {
        let mut out = Observed::default();
        let prev = self.prev.replace(view.clone());

        // Ownership left this node: nothing to repair any more (typically the
        // lost owner came back and outranks us again).
        let lost: Vec<Pid> = self
            .own
            .keys()
            .chain(self.repairing.iter())
            .copied()
            .filter(|pid| !view.is_owner(*pid, n, self_id))
            .collect::<HashSet<Pid>>()
            .into_iter()
            .collect();
        for pid in lost {
            self.own.remove(&pid);
            self.repairing.remove(&pid);
            out.cancelled.push(pid);
        }
        out.cancelled.sort_unstable();
        self.peers
            .retain(|(pid, node), until| *until > now && view.is_owner(*pid, n, *node));

        if !cfg.enabled() {
            self.own.clear();
            self.peers.clear();
            return out;
        }
        let Some(prev) = prev else {
            return out;
        };
        if Arc::ptr_eq(&prev, view) {
            return out;
        }
        // Only an Active node that stays Active delays: a joiner's bootstrap is
        // never delayed (it is not an owner while Joining), and a node that
        // just turned Active gains nothing by a loss in the same step.
        let self_active = phase_of(&prev, self_id) == Some(NodePhase::Active)
            && phase_of(view, self_id) == Some(NodePhase::Active);
        let peer_until = now + cfg.delay + cfg.jitter;
        for pid in 0..PARTITIONS {
            let old = prev.owners(pid, n);
            let new = view.owners(pid, n);
            if old == new {
                continue;
            }
            // A lost owner: an old owner that is no longer placement-eligible
            // (gone from the view, or back as Joining after a restart). A node
            // merely outranked by a newcomer is still in placement and does
            // not count. Leaving nodes stay in placement until they exit, so
            // a drained node's exit counts too: a rolling restart drains
            // every pod and is exactly the case the delay is for.
            let lost_owner = old
                .iter()
                .any(|o| !new.contains(o) && !phase_of(view, *o).is_some_and(|p| p.owns_data()));
            if !lost_owner {
                continue;
            }
            for gained in new.iter().filter(|g| !old.contains(g)).copied() {
                if gained == self_id {
                    if self_active && !self.own.contains_key(&pid) && !self.repairing.contains(&pid)
                    {
                        let j = jitter(pid).min(cfg.jitter);
                        self.own.insert(pid, now + cfg.delay + j);
                        out.delayed.push(pid);
                    }
                } else {
                    self.peers.entry((pid, gained)).or_insert(peer_until);
                }
            }
        }
        out
    }

    /// Partitions whose delay is over. They move from the delayed set to
    /// `repairing`, so they stay unserved until the caller has decided how to
    /// repair them ([`Self::release`] when nothing is streamed).
    pub fn take_due(&mut self, now: Instant) -> Vec<Pid> {
        let mut due: Vec<Pid> = self
            .own
            .iter()
            .filter(|(_, at)| **at <= now)
            .map(|(pid, _)| *pid)
            .collect();
        due.sort_unstable();
        for pid in &due {
            self.own.remove(pid);
            self.repairing.insert(*pid);
        }
        due
    }

    /// A released partition is repaired without a stream (it holds data and
    /// Merkle anti-entropy repairs it, or it is no longer ours): served
    /// locally again.
    pub fn release(&mut self, pid: Pid) {
        self.repairing.remove(&pid);
    }

    /// The repair stream of `pid` completed. True if it was one.
    pub fn repaired(&mut self, pid: Pid) -> bool {
        self.repairing.remove(&pid)
    }

    /// This node is delaying the repair of `pid`.
    pub fn is_delayed(&self, pid: Pid) -> bool {
        self.own.contains_key(&pid)
    }

    pub fn delayed_count(&self) -> usize {
        self.own.len()
    }

    pub fn repairing_count(&self) -> usize {
        self.repairing.len()
    }

    /// `node` was promoted for `pid` by a lost owner recently enough that it
    /// may still be delaying.
    pub fn peer_delayed(&self, pid: Pid, node: NodeId, now: Instant) -> bool {
        self.peers
            .get(&(pid, node))
            .is_some_and(|until| *until > now)
    }

    /// When the next delayed partition is due.
    pub fn next_due(&self) -> Option<Instant> {
        self.own.values().min().copied()
    }

    /// Publish `own ∪ repairing` to the lock-free bits.
    pub fn publish(&self, bits: &PidBits) {
        bits.store(self.own.keys().chain(self.repairing.iter()).copied());
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use marekvs_cluster::Member;

    const N: usize = 3;

    fn member(node: NodeId, phase: NodePhase) -> Member {
        let addr = format!("127.0.0.1:{}", 10_000 + node).parse().unwrap();
        Member {
            node,
            mesh_addr: addr,
            gossip_addr: addr,
            resp_addr: None,
            generation: 1,
            phase,
            zone: None,
        }
    }

    fn view(epoch: u64, members: &[(NodeId, NodePhase)]) -> Arc<View> {
        Arc::new(View::with_tables(
            members.iter().map(|(n, p)| member(*n, *p)).collect(),
            epoch,
            N,
        ))
    }

    fn cfg() -> DelayConfig {
        DelayConfig {
            delay: Duration::from_secs(30),
            jitter: Duration::from_secs(10),
        }
    }

    use NodePhase::{Active, Joining, Leaving};

    /// Partitions `self_id` owns under `after` but not under `before`.
    fn gained(before: &View, after: &View, self_id: NodeId) -> Vec<Pid> {
        (0..PARTITIONS)
            .filter(|p| after.is_owner(*p, N, self_id) && !before.is_owner(*p, N, self_id))
            .collect()
    }

    #[test]
    fn a_crash_delays_exactly_the_gained_partitions() {
        let mut d = RepairDelays::default();
        let t0 = Instant::now();
        let full = view(1, &[(1, Active), (2, Active), (3, Active), (4, Active)]);
        let crashed = view(2, &[(1, Active), (2, Active), (3, Active)]);
        assert!(d
            .observe(&full, N, 1, t0, cfg(), |_| Duration::ZERO)
            .delayed
            .is_empty());
        let out = d.observe(&crashed, N, 1, t0, cfg(), |_| Duration::from_secs(4));
        let want = gained(&full, &crashed, 1);
        assert!(!want.is_empty());
        assert_eq!(out.delayed, want);
        for pid in &want {
            assert!(d.is_delayed(*pid));
        }
        // Partitions owned before are never delayed.
        assert!((0..PARTITIONS)
            .filter(|p| full.is_owner(*p, N, 1))
            .all(|p| !d.is_delayed(p)));
        // Due after delay + this partition's jitter, not before.
        assert!(d.take_due(t0 + Duration::from_secs(33)).is_empty());
        assert_eq!(d.take_due(t0 + Duration::from_secs(34)), want);
        assert_eq!(d.delayed_count(), 0);
    }

    #[test]
    fn the_lost_owner_returning_cancels_the_delay() {
        let mut d = RepairDelays::default();
        let t0 = Instant::now();
        let full = view(1, &[(1, Active), (2, Active), (3, Active), (4, Active)]);
        let crashed = view(2, &[(1, Active), (2, Active), (3, Active)]);
        // Restarted: back in the view as Joining (still a lost owner) ...
        let restarted = view(3, &[(1, Active), (2, Active), (3, Active), (4, Joining)]);
        // ... then Active again: it outranks node 1 where it did before.
        let back = view(4, &[(1, Active), (2, Active), (3, Active), (4, Active)]);
        d.observe(&full, N, 1, t0, cfg(), |_| Duration::ZERO);
        let delayed = d
            .observe(&crashed, N, 1, t0, cfg(), |_| Duration::ZERO)
            .delayed;
        assert!(!delayed.is_empty());
        let out = d.observe(&restarted, N, 1, t0, cfg(), |_| Duration::ZERO);
        assert!(out.delayed.is_empty() && out.cancelled.is_empty());
        let out = d.observe(&back, N, 1, t0, cfg(), |_| Duration::ZERO);
        assert_eq!(out.cancelled, delayed);
        assert_eq!(d.delayed_count(), 0);
        assert!(d.take_due(t0 + Duration::from_secs(3600)).is_empty());
    }

    #[test]
    fn a_restart_seen_only_as_joining_is_a_lost_owner_too() {
        let mut d = RepairDelays::default();
        let t0 = Instant::now();
        let full = view(1, &[(1, Active), (2, Active), (3, Active), (4, Active)]);
        let restarted = view(2, &[(1, Active), (2, Active), (3, Active), (4, Joining)]);
        d.observe(&full, N, 1, t0, cfg(), |_| Duration::ZERO);
        let out = d.observe(&restarted, N, 1, t0, cfg(), |_| Duration::ZERO);
        assert_eq!(out.delayed, gained(&full, &restarted, 1));
    }

    #[test]
    fn a_drained_node_keeps_its_partitions_until_it_exits() {
        let t0 = Instant::now();
        let full = view(1, &[(1, Active), (2, Active), (3, Active), (4, Active)]);
        // Leaving keeps placement (it only stops being H1): nothing moves.
        let leaving = view(2, &[(1, Active), (2, Active), (3, Active), (4, Leaving)]);
        assert!(gained(&full, &leaving, 1).is_empty());
        let mut d = RepairDelays::default();
        d.observe(&full, N, 1, t0, cfg(), |_| Duration::ZERO);
        assert!(d
            .observe(&leaving, N, 1, t0, cfg(), |_| Duration::ZERO)
            .delayed
            .is_empty());
        // Its exit is a loss like a crash (a rolling restart drains first).
        let left = view(3, &[(1, Active), (2, Active), (3, Active)]);
        let out = d.observe(&left, N, 1, t0, cfg(), |_| Duration::ZERO);
        assert_eq!(out.delayed, gained(&leaving, &left, 1));
        assert!(!out.delayed.is_empty());
    }

    #[test]
    fn a_join_moves_partitions_without_delay() {
        let t0 = Instant::now();
        // A newcomer turning Active outranks others: nobody gains by a loss.
        let three = view(1, &[(1, Active), (2, Active), (3, Active)]);
        let joined = view(2, &[(1, Active), (2, Active), (3, Active), (5, Active)]);
        let mut d = RepairDelays::default();
        d.observe(&three, N, 5, t0, cfg(), |_| Duration::ZERO);
        assert!(d
            .observe(&joined, N, 5, t0, cfg(), |_| Duration::ZERO)
            .delayed
            .is_empty());
        let mut d = RepairDelays::default();
        d.observe(&three, N, 1, t0, cfg(), |_| Duration::ZERO);
        assert!(d
            .observe(&joined, N, 1, t0, cfg(), |_| Duration::ZERO)
            .delayed
            .is_empty());
    }

    #[test]
    fn a_joining_node_never_delays_its_bootstrap() {
        let t0 = Instant::now();
        let full = view(1, &[(1, Joining), (2, Active), (3, Active), (4, Active)]);
        let crashed = view(2, &[(1, Joining), (2, Active), (3, Active)]);
        let mut d = RepairDelays::default();
        d.observe(&full, N, 1, t0, cfg(), |_| Duration::ZERO);
        assert!(d
            .observe(&crashed, N, 1, t0, cfg(), |_| Duration::ZERO)
            .delayed
            .is_empty());
        // Turning Active in the same step as a loss: no delay either.
        let active = view(3, &[(1, Active), (2, Active)]);
        assert!(d
            .observe(&active, N, 1, t0, cfg(), |_| Duration::ZERO)
            .delayed
            .is_empty());
    }

    #[test]
    fn survivors_remember_promoted_peers_until_their_delay_can_end() {
        let t0 = Instant::now();
        let full = view(1, &[(1, Active), (2, Active), (3, Active), (4, Active)]);
        let crashed = view(2, &[(1, Active), (2, Active), (3, Active)]);
        let mut d = RepairDelays::default();
        d.observe(&full, N, 2, t0, cfg(), |_| Duration::ZERO);
        d.observe(&crashed, N, 2, t0, cfg(), |_| Duration::ZERO);
        let promoted_1 = gained(&full, &crashed, 1);
        let pid = promoted_1[0];
        assert!(d.peer_delayed(pid, 1, t0 + Duration::from_secs(39)));
        assert!(!d.peer_delayed(pid, 1, t0 + Duration::from_secs(40)));
        // Never a node that owned the partition before.
        let kept = (0..PARTITIONS)
            .find(|p| full.is_owner(*p, N, 3) && crashed.is_owner(*p, N, 3))
            .unwrap();
        assert!(!d.peer_delayed(kept, 3, t0));
    }

    #[test]
    fn disabled_delay_tracks_nothing() {
        let t0 = Instant::now();
        let off = DelayConfig {
            delay: Duration::ZERO,
            jitter: Duration::from_secs(10),
        };
        let full = view(1, &[(1, Active), (2, Active), (3, Active), (4, Active)]);
        let crashed = view(2, &[(1, Active), (2, Active), (3, Active)]);
        let mut d = RepairDelays::default();
        d.observe(&full, N, 1, t0, off, |_| Duration::ZERO);
        assert!(d
            .observe(&crashed, N, 1, t0, off, |_| Duration::ZERO)
            .delayed
            .is_empty());
        assert_eq!(d.delayed_count(), 0);
        assert!((0..PARTITIONS).all(|p| !d.peer_delayed(p, 2, t0)));
    }

    #[test]
    fn bits_mirror_delayed_and_repairing() {
        let t0 = Instant::now();
        let full = view(1, &[(1, Active), (2, Active), (3, Active), (4, Active)]);
        let crashed = view(2, &[(1, Active), (2, Active), (3, Active)]);
        let mut d = RepairDelays::default();
        let bits = PidBits::new();
        d.observe(&full, N, 1, t0, cfg(), |_| Duration::ZERO);
        let delayed = d
            .observe(&crashed, N, 1, t0, cfg(), |_| Duration::ZERO)
            .delayed;
        d.publish(&bits);
        assert!(delayed.iter().all(|p| bits.get(*p)));
        assert_eq!(
            (0..PARTITIONS).filter(|p| bits.get(*p)).count(),
            delayed.len()
        );
        let due = d.take_due(t0 + Duration::from_secs(31));
        assert_eq!(due, delayed);
        d.publish(&bits);
        // Due partitions stay unserved until their repair path is chosen.
        assert_eq!(
            (0..PARTITIONS).filter(|p| bits.get(*p)).count(),
            delayed.len()
        );
        for pid in &due[1..] {
            d.release(*pid);
        }
        d.publish(&bits);
        assert!(bits.get(due[0]));
        assert_eq!((0..PARTITIONS).filter(|p| bits.get(*p)).count(), 1);
        assert!(d.repaired(due[0]));
        d.publish(&bits);
        assert!((0..PARTITIONS).all(|p| !bits.get(p)));
    }
}
