//! Stream consumer groups as convergent records (docs/data-model.md
//! §Consumer groups).
//!
//! A group is three record kinds under `Tag::StreamGroup`, all in the
//! stream's partition:
//!
//! * **Group record** — one per `(stream, group)`. Carries the group's
//!   *incarnation* (the dot of the `XGROUP CREATE` that made it) and its
//!   cursor (last-delivered id + entries-read).
//! * **Consumer record** — one per `(stream, group, incarnation, consumer)`:
//!   seen/active times.
//! * **Pending-entry (PEL) record** — one per `(stream, group, incarnation,
//!   entry id)`: owner, last delivery time, delivery count, or "acknowledged".
//!
//! Keying consumers and pending entries by incarnation is what makes
//! `DESTROY` + re-`CREATE` safe: records of an old incarnation can still
//! arrive from a lagging replica, but they live under a different key and are
//! never read as part of the new group.
//!
//! Every merge here is a join of a total order with (at most) a small
//! lattice, so all three are commutative, associative and idempotent, and
//! the merged bytes are a pure function of the inputs (the anti-entropy
//! digests compare stored bytes). Property tests live in
//! `tests/merge_laws.rs`.

use crate::envelope::{Envelope, RecordType, TOMBSTONE};
use crate::ikey::{SG_CONSUMER, SG_GROUP, SG_PEL};
use crate::merge::{Dot, MergeOutcome};

/// A stream entry id `(ms, seq)`.
pub type StreamId = (u64, u64);

/// `entries-read` is unknown (Redis `SCG_INVALID_ENTRIES_READ`).
pub const ENTRIES_READ_INVALID: i64 = -1;

/// Record type stamped on every consumer-group envelope. The merge is routed
/// by the internal key's tag and kind byte, never by this, so the value only
/// has to be stable.
pub const RTYPE: RecordType = RecordType::StreamEntry;

/// A group's position: the last delivered id and the logical count of entries
/// read up to it (`ENTRIES_READ_INVALID` when unknown).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct Cursor {
    pub id: StreamId,
    pub entries_read: i64,
}

/// Group record state.
///
/// The group's lifecycle is an LWW register on `life`: a live group's `life`
/// is its incarnation, a destroyed group's is the dot of the `DESTROY` (always
/// greater than the incarnation it ends). So a `DESTROY` beats every
/// concurrent operation on the incarnation it destroyed, and a `CREATE` made
/// after observing the destroy beats the destroy.
///
/// Within one live incarnation the cursor is two parts:
/// * `set` — an LWW register (`set_v`) written by `CREATE` and `SETID`, which
///   may move the cursor in any direction;
/// * `adv` — the highest cursor any `XREADGROUP` / `XCLAIM LASTID` reached
///   **since that `set`**. Advances only grow (max), and an advance made
///   against an older `set` is discarded when a newer `set` wins, so a
///   `SETID` backwards is not undone by a concurrent read elsewhere.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GroupState {
    Live {
        inc: Dot,
        set_v: Dot,
        set: Cursor,
        adv: Option<Cursor>,
    },
    Destroyed {
        inc: Dot,
        life: Dot,
    },
}

impl GroupState {
    pub fn inc(&self) -> Dot {
        match self {
            GroupState::Live { inc, .. } | GroupState::Destroyed { inc, .. } => *inc,
        }
    }

    pub fn is_live(&self) -> bool {
        matches!(self, GroupState::Live { .. })
    }

    /// Lifecycle order key: `(life, destroyed, inc)`. Total, so the lifecycle
    /// join is "larger key wins".
    fn life_key(&self) -> (Dot, bool, Dot) {
        match self {
            GroupState::Live { inc, .. } => (*inc, false, *inc),
            GroupState::Destroyed { inc, life } => (*life, true, *inc),
        }
    }

    /// The effective cursor of a live group.
    pub fn cursor(&self) -> Option<Cursor> {
        match self {
            GroupState::Live { set, adv, .. } => Some(match adv {
                Some(a) if a.id > set.id => *a,
                _ => *set,
            }),
            GroupState::Destroyed { .. } => None,
        }
    }

    /// The cursor after an advance to `to` (no-op when not ahead).
    pub fn advanced(&self, to: Cursor) -> GroupState {
        match self {
            GroupState::Live {
                inc,
                set_v,
                set,
                adv,
            } => {
                let cur = self.cursor().unwrap_or(*set);
                if to.id <= cur.id {
                    return self.clone();
                }
                let adv = Some(match adv {
                    Some(a) => (*a).max(to),
                    None => to,
                });
                GroupState::Live {
                    inc: *inc,
                    set_v: *set_v,
                    set: *set,
                    adv,
                }
            }
            GroupState::Destroyed { .. } => self.clone(),
        }
    }

    /// Join of two group states (see the type docs).
    pub fn join(a: &GroupState, b: &GroupState) -> GroupState {
        let (ka, kb) = (a.life_key(), b.life_key());
        if ka != kb {
            return if ka > kb { a.clone() } else { b.clone() };
        }
        match (a, b) {
            (
                GroupState::Live {
                    inc,
                    set_v: va,
                    set: sa,
                    adv: aa,
                },
                GroupState::Live {
                    set_v: vb,
                    set: sb,
                    adv: ab,
                    ..
                },
            ) => {
                // Lexicographic product: the `set` register is a chain on
                // (version, value); advances survive only alongside the set
                // they were made against.
                match (va, sa).cmp(&(vb, sb)) {
                    std::cmp::Ordering::Greater => a.clone(),
                    std::cmp::Ordering::Less => b.clone(),
                    std::cmp::Ordering::Equal => GroupState::Live {
                        inc: *inc,
                        set_v: *va,
                        set: *sa,
                        adv: (*aa).max(*ab),
                    },
                }
            }
            // Equal life keys of destroyed records carry identical state.
            _ => a.clone(),
        }
    }

    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(80);
        match self {
            GroupState::Live {
                inc,
                set_v,
                set,
                adv,
            } => {
                out.push(1);
                put_dot(&mut out, *inc);
                put_dot(&mut out, *set_v);
                put_cursor(&mut out, *set);
                match adv {
                    Some(a) => {
                        out.push(1);
                        put_cursor(&mut out, *a);
                    }
                    None => out.push(0),
                }
            }
            GroupState::Destroyed { inc, life } => {
                out.push(2);
                put_dot(&mut out, *inc);
                put_dot(&mut out, *life);
            }
        }
        out
    }

    pub fn decode(buf: &[u8]) -> Option<GroupState> {
        let mut r = Reader(buf);
        let st = match r.u8()? {
            1 => {
                let inc = r.dot()?;
                let set_v = r.dot()?;
                let set = r.cursor()?;
                let adv = match r.u8()? {
                    0 => None,
                    1 => Some(r.cursor()?),
                    _ => return None,
                };
                GroupState::Live {
                    inc,
                    set_v,
                    set,
                    adv,
                }
            }
            2 => GroupState::Destroyed {
                inc: r.dot()?,
                life: r.dot()?,
            },
            _ => return None,
        };
        r.0.is_empty().then_some(st)
    }
}

/// Consumer record state: an existence register ordered by
/// `(epoch, deleted)` with grow-only seen/active times inside one live epoch.
///
/// `DELCONSUMER` writes `deleted` at the epoch it observed, so it beats
/// concurrent touches of that epoch. A consumer re-created *after* observing
/// the delete starts the next epoch and beats the delete.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ConsumerState {
    pub epoch: u32,
    pub deleted: bool,
    /// Last interaction (ms); 0 in a deleted record.
    pub seen_ms: u64,
    /// Last successful interaction (ms); 0 = never.
    pub active_ms: u64,
}

impl ConsumerState {
    pub fn join(a: &ConsumerState, b: &ConsumerState) -> ConsumerState {
        let (ka, kb) = ((a.epoch, a.deleted), (b.epoch, b.deleted));
        if ka != kb {
            return if ka > kb { *a } else { *b };
        }
        if a.deleted {
            return ConsumerState::deleted(a.epoch);
        }
        ConsumerState {
            epoch: a.epoch,
            deleted: false,
            seen_ms: a.seen_ms.max(b.seen_ms),
            active_ms: a.active_ms.max(b.active_ms),
        }
    }

    pub fn deleted(epoch: u32) -> ConsumerState {
        ConsumerState {
            epoch,
            deleted: true,
            seen_ms: 0,
            active_ms: 0,
        }
    }

    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(21);
        if self.deleted {
            out.push(2);
            out.extend_from_slice(&self.epoch.to_be_bytes());
        } else {
            out.push(1);
            out.extend_from_slice(&self.epoch.to_be_bytes());
            out.extend_from_slice(&self.seen_ms.to_be_bytes());
            out.extend_from_slice(&self.active_ms.to_be_bytes());
        }
        out
    }

    pub fn decode(buf: &[u8]) -> Option<ConsumerState> {
        let mut r = Reader(buf);
        let st = match r.u8()? {
            1 => ConsumerState {
                epoch: r.u32()?,
                deleted: false,
                seen_ms: r.u64()?,
                active_ms: r.u64()?,
            },
            2 => ConsumerState::deleted(r.u32()?),
            _ => return None,
        };
        r.0.is_empty().then_some(st)
    }
}

/// Pending-entry record state: the last delivery of one entry, or its
/// acknowledgement.
///
/// The whole record is a register ordered by `(epoch, acked, version)`: an
/// ack beats every delivery or claim of the same epoch, whichever node made
/// it — so an acknowledged entry is never resurrected as pending by a
/// concurrent claim. A delivery made *after observing* an ack (a re-read
/// after `XGROUP SETID` backwards, `XCLAIM FORCE`) starts the next epoch and
/// so beats that ack, as it does in Redis.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PelState {
    pub epoch: u32,
    pub acked: bool,
    /// Owning consumer; empty in an acked record.
    pub owner: Vec<u8>,
    pub delivery_ms: u64,
    pub delivery_count: u64,
}

impl PelState {
    pub fn acked(epoch: u32) -> PelState {
        PelState {
            epoch,
            acked: true,
            owner: Vec::new(),
            delivery_ms: 0,
            delivery_count: 0,
        }
    }

    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(24 + self.owner.len());
        if self.acked {
            out.push(2);
            out.extend_from_slice(&self.epoch.to_be_bytes());
        } else {
            out.push(1);
            out.extend_from_slice(&self.epoch.to_be_bytes());
            out.extend_from_slice(&self.delivery_ms.to_be_bytes());
            out.extend_from_slice(&self.delivery_count.to_be_bytes());
            out.extend_from_slice(&self.owner);
        }
        out
    }

    pub fn decode(buf: &[u8]) -> Option<PelState> {
        let mut r = Reader(buf);
        match r.u8()? {
            1 => Some(PelState {
                epoch: r.u32()?,
                acked: false,
                delivery_ms: r.u64()?,
                delivery_count: r.u64()?,
                owner: r.0.to_vec(),
            }),
            2 => {
                let epoch = r.u32()?;
                r.0.is_empty().then(|| PelState::acked(epoch))
            }
            _ => None,
        }
    }
}

// ---------------------------------------------------------------------------
// records (envelope + payload)
// ---------------------------------------------------------------------------

fn envelope(version: Dot, tombstone: bool, ttl: u64) -> Envelope {
    let mut env = Envelope::new(RTYPE, version.hlc, version.origin).with_ttl(ttl);
    if tombstone {
        env.flags |= TOMBSTONE;
    }
    env
}

pub fn encode_group_record(version: Dot, st: &GroupState) -> Vec<u8> {
    envelope(version, !st.is_live(), 0).encode_with(&st.encode())
}

pub fn encode_consumer_record(version: Dot, st: &ConsumerState) -> Vec<u8> {
    envelope(version, st.deleted, 0).encode_with(&st.encode())
}

pub fn encode_pel_record(version: Dot, st: &PelState) -> Vec<u8> {
    envelope(version, st.acked, 0).encode_with(&st.encode())
}

pub fn decode_group_record(value: &[u8]) -> Option<(Envelope, GroupState)> {
    let (env, pay) = Envelope::decode(value)?;
    Some((env, GroupState::decode(pay)?))
}

pub fn decode_consumer_record(value: &[u8]) -> Option<(Envelope, ConsumerState)> {
    let (env, pay) = Envelope::decode(value)?;
    Some((env, ConsumerState::decode(pay)?))
}

pub fn decode_pel_record(value: &[u8]) -> Option<(Envelope, PelState)> {
    let (env, pay) = Envelope::decode(value)?;
    Some((env, PelState::decode(pay)?))
}

fn version(env: &Envelope) -> Dot {
    Dot {
        hlc: env.hlc,
        origin: env.origin,
    }
}

/// Envelope of a joined record: the symmetric maximum version, and the TTL
/// of the version winner (larger TTL on an exact tie). Consumer-group records
/// never carry a TTL of their own; this only keeps the laws total.
fn joined_envelope(l: &Envelope, i: &Envelope, tombstone: bool) -> Envelope {
    let v = version(l).max(version(i));
    let ttl = match version(l).cmp(&version(i)) {
        std::cmp::Ordering::Greater => l.ttl_deadline_ms,
        std::cmp::Ordering::Less => i.ttl_deadline_ms,
        std::cmp::Ordering::Equal => l.ttl_deadline_ms.max(i.ttl_deadline_ms),
    };
    envelope(v, tombstone, ttl)
}

fn outcome(merged: Vec<u8>, local: &[u8], incoming: &[u8]) -> MergeOutcome {
    if merged == local {
        MergeOutcome::KeepLocal
    } else if merged == incoming {
        MergeOutcome::TakeIncoming
    } else {
        MergeOutcome::Merged(merged)
    }
}

/// Byte-order tiebreak for records that cannot be decoded, so even garbage
/// merges deterministically.
fn bytes_max(local: &[u8], incoming: &[u8]) -> MergeOutcome {
    if incoming > local {
        MergeOutcome::TakeIncoming
    } else {
        MergeOutcome::KeepLocal
    }
}

/// Merge two consumer-group records stored under the same internal key.
/// `kind` is the first byte of the key's element suffix.
pub fn merge_stream_group(kind: u8, local: &[u8], incoming: &[u8]) -> MergeOutcome {
    let Some((lenv, lpay)) = Envelope::decode(local) else {
        return MergeOutcome::TakeIncoming; // local corrupt: replace
    };
    let Some((ienv, ipay)) = Envelope::decode(incoming) else {
        return MergeOutcome::KeepLocal; // incoming corrupt: ignore
    };
    match kind {
        SG_GROUP => {
            let (Some(l), Some(i)) = (GroupState::decode(lpay), GroupState::decode(ipay)) else {
                return bytes_max(local, incoming);
            };
            let joined = GroupState::join(&l, &i);
            let env = joined_envelope(&lenv, &ienv, !joined.is_live());
            outcome(env.encode_with(&joined.encode()), local, incoming)
        }
        SG_CONSUMER => {
            let (Some(l), Some(i)) = (ConsumerState::decode(lpay), ConsumerState::decode(ipay))
            else {
                return bytes_max(local, incoming);
            };
            let joined = ConsumerState::join(&l, &i);
            let env = joined_envelope(&lenv, &ienv, joined.deleted);
            outcome(env.encode_with(&joined.encode()), local, incoming)
        }
        SG_PEL => {
            let (Some(l), Some(i)) = (PelState::decode(lpay), PelState::decode(ipay)) else {
                return bytes_max(local, incoming);
            };
            // A register on (epoch, acked, version); the full bytes break an
            // exact tie, so the result is always one input verbatim.
            let kl = (l.epoch, l.acked, version(&lenv), local);
            let ki = (i.epoch, i.acked, version(&ienv), incoming);
            if ki > kl {
                MergeOutcome::TakeIncoming
            } else {
                MergeOutcome::KeepLocal
            }
        }
        _ => bytes_max(local, incoming),
    }
}

// ---------------------------------------------------------------------------
// codec helpers
// ---------------------------------------------------------------------------

fn put_dot(out: &mut Vec<u8>, d: Dot) {
    out.extend_from_slice(&d.hlc.to_be_bytes());
    out.extend_from_slice(&d.origin.to_be_bytes());
}

fn put_cursor(out: &mut Vec<u8>, c: Cursor) {
    out.extend_from_slice(&c.id.0.to_be_bytes());
    out.extend_from_slice(&c.id.1.to_be_bytes());
    out.extend_from_slice(&c.entries_read.to_be_bytes());
}

struct Reader<'a>(&'a [u8]);

impl Reader<'_> {
    fn take<const N: usize>(&mut self) -> Option<[u8; N]> {
        let (head, rest) = self.0.split_first_chunk::<N>()?;
        self.0 = rest;
        Some(*head)
    }
    fn u8(&mut self) -> Option<u8> {
        self.take::<1>().map(|b| b[0])
    }
    fn u32(&mut self) -> Option<u32> {
        self.take::<4>().map(u32::from_be_bytes)
    }
    fn u64(&mut self) -> Option<u64> {
        self.take::<8>().map(u64::from_be_bytes)
    }
    fn i64(&mut self) -> Option<i64> {
        self.take::<8>().map(i64::from_be_bytes)
    }
    fn dot(&mut self) -> Option<Dot> {
        let hlc = self.u64()?;
        let origin = u16::from_be_bytes(self.take::<2>()?);
        Some(Dot { hlc, origin })
    }
    fn cursor(&mut self) -> Option<Cursor> {
        Some(Cursor {
            id: (self.u64()?, self.u64()?),
            entries_read: self.i64()?,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::merge::resolve;

    fn d(hlc: u64, origin: u16) -> Dot {
        Dot { hlc, origin }
    }

    fn m(kind: u8, a: &[u8], b: &[u8]) -> Vec<u8> {
        resolve(a, b, &merge_stream_group(kind, a, b)).to_vec()
    }

    fn cur(ms: u64, er: i64) -> Cursor {
        Cursor {
            id: (ms, 0),
            entries_read: er,
        }
    }

    #[test]
    fn codecs_roundtrip() {
        let live = GroupState::Live {
            inc: d(10, 1),
            set_v: d(11, 2),
            set: cur(5, -1),
            adv: Some(cur(9, 4)),
        };
        assert_eq!(GroupState::decode(&live.encode()), Some(live.clone()));
        let dead = GroupState::Destroyed {
            inc: d(10, 1),
            life: d(20, 3),
        };
        assert_eq!(GroupState::decode(&dead.encode()), Some(dead));
        let c = ConsumerState {
            epoch: 3,
            deleted: false,
            seen_ms: 7,
            active_ms: 0,
        };
        assert_eq!(ConsumerState::decode(&c.encode()), Some(c));
        let p = PelState {
            epoch: 1,
            acked: false,
            owner: b"alice".to_vec(),
            delivery_ms: 99,
            delivery_count: 2,
        };
        assert_eq!(PelState::decode(&p.encode()), Some(p));
        assert_eq!(
            PelState::decode(&PelState::acked(4).encode()),
            Some(PelState::acked(4))
        );
        assert!(GroupState::decode(&[1, 2]).is_none());
        let mut trailing = live.encode();
        trailing.push(0);
        assert!(GroupState::decode(&trailing).is_none());
    }

    #[test]
    fn destroy_beats_concurrent_advance_of_its_incarnation() {
        let inc = d(10, 1);
        let base = GroupState::Live {
            inc,
            set_v: inc,
            set: cur(0, -1),
            adv: None,
        };
        let advanced = base.advanced(cur(50, 3));
        let destroyed = GroupState::Destroyed {
            inc,
            life: d(12, 2),
        };
        let a = encode_group_record(d(30, 1), &advanced); // later HLC
        let b = encode_group_record(d(12, 2), &destroyed);
        let merged = m(SG_GROUP, &a, &b);
        assert_eq!(merged, m(SG_GROUP, &b, &a));
        let (env, st) = decode_group_record(&merged).unwrap();
        assert!(env.is_tombstone());
        assert!(!st.is_live());
        assert_eq!(env.hlc, 30, "envelope version is the symmetric max");
    }

    #[test]
    fn recreate_after_destroy_wins_and_concurrent_creates_pick_one() {
        let old = GroupState::Destroyed {
            inc: d(10, 1),
            life: d(12, 1),
        };
        let new = GroupState::Live {
            inc: d(13, 2),
            set_v: d(13, 2),
            set: cur(0, -1),
            adv: None,
        };
        assert_eq!(GroupState::join(&old, &new), new);
        let other = GroupState::Live {
            inc: d(13, 3),
            set_v: d(13, 3),
            set: cur(7, -1),
            adv: None,
        };
        assert_eq!(GroupState::join(&new, &other), other);
        assert_eq!(GroupState::join(&other, &new), other);
    }

    #[test]
    fn setid_discards_advances_made_against_an_older_set() {
        let inc = d(10, 1);
        let base = GroupState::Live {
            inc,
            set_v: inc,
            set: cur(0, -1),
            adv: None,
        };
        // Node A reads up to 100; node B concurrently SETIDs back to 5.
        let read = base.advanced(cur(100, 100));
        let setid = GroupState::Live {
            inc,
            set_v: d(20, 2),
            set: cur(5, -1),
            adv: None,
        };
        let j = GroupState::join(&read, &setid);
        assert_eq!(j.cursor(), Some(cur(5, -1)));
        // Advances against the same set join by max.
        let r2 = base.advanced(cur(60, 60));
        assert_eq!(GroupState::join(&read, &r2).cursor(), Some(cur(100, 100)));
        // An advance never moves backwards.
        assert_eq!(read.advanced(cur(50, 50)), read);
    }

    #[test]
    fn ack_beats_same_epoch_delivery_but_not_a_later_epoch() {
        let delivery = |epoch, owner: &[u8], hlc| {
            encode_pel_record(
                d(hlc, 1),
                &PelState {
                    epoch,
                    acked: false,
                    owner: owner.to_vec(),
                    delivery_ms: hlc,
                    delivery_count: 1,
                },
            )
        };
        let ack = encode_pel_record(d(10, 2), &PelState::acked(0));
        let claim = delivery(0, b"bob", 50); // newer HLC, same epoch
        assert_eq!(m(SG_PEL, &ack, &claim), ack);
        assert_eq!(m(SG_PEL, &claim, &ack), ack);
        let redelivery = delivery(1, b"carol", 5); // older HLC, next epoch
        assert_eq!(m(SG_PEL, &ack, &redelivery), redelivery);
        // Same epoch, both live: last writer wins.
        let first = delivery(0, b"alice", 1);
        assert_eq!(m(SG_PEL, &first, &claim), claim);
    }

    #[test]
    fn consumer_delete_beats_touch_and_times_grow() {
        let touch = |seen, active| ConsumerState {
            epoch: 0,
            deleted: false,
            seen_ms: seen,
            active_ms: active,
        };
        let a = encode_consumer_record(d(5, 1), &touch(100, 0));
        let b = encode_consumer_record(d(6, 2), &touch(90, 80));
        let (_, j) = decode_consumer_record(&m(SG_CONSUMER, &a, &b)).unwrap();
        assert_eq!((j.seen_ms, j.active_ms), (100, 80));
        let del = encode_consumer_record(d(1, 3), &ConsumerState::deleted(0));
        let merged = m(SG_CONSUMER, &a, &del);
        let (env, j) = decode_consumer_record(&merged).unwrap();
        assert!(j.deleted && env.is_tombstone());
        let again = encode_consumer_record(
            d(2, 1),
            &ConsumerState {
                epoch: 1,
                ..touch(1, 0)
            },
        );
        let (_, j) = decode_consumer_record(&m(SG_CONSUMER, &merged, &again)).unwrap();
        assert!(!j.deleted && j.epoch == 1);
    }
}
