//! Seed sync (design/06 §Join from a checkpoint, plan 02): verify a partition
//! a joining node holds from a checkpoint against a live co-owner with one
//! ordered co-scan, and replace only the key ranges that differ.
//!
//! **Donor.** Walks the partition once in key order (skipping the node-local
//! zset score index, tag `Z`) and closes a range every [`RANGE_RECORDS`]
//! records. A range is identified by its last internal key; its digest is the
//! XOR of the anti-entropy entry hashes `(ikey, hlc, value hash)` of its
//! records, so two copies with the same records in a range digest equally
//! whatever order they were written in. The last range ends at the partition
//! end (an empty `end`), so whatever the joiner holds past the donor's last
//! key is covered too.
//!
//! **Joiner.** Computes count and digest of its own records over the same
//! ranges with one forward cursor. A match costs nothing more. A mismatch asks
//! for the range; the donor answers with its current records in chunks that
//! tile it, and for each chunk the joiner merges what arrived and **deletes
//! its own records in the chunk's interval that the donor did not send**
//! ([`replace_range`]). That delete is what makes an old seed safe: a key
//! deleted after the cut whose tombstone has since been purged everywhere
//! exists only in the seed, the donor does not send it, and it goes. It is
//! the gc_grace rejoin rule (design/05), applied to every seed whatever its
//! age.
//!
//! **Tombstone expiry.** Restored tombstones keep their absolute ondaDB TTL
//! and may vanish on the joiner during or after the sync. That is harmless:
//! a record and its tombstone share one internal key and an expired value
//! still masks older versions below it, so an expired tombstone leaves the
//! key *absent*, never resurrected. If the donor still holds the tombstone the
//! range mismatches and the tombstone is merged back (with a fresh TTL); if
//! the donor no longer holds it either, both sides agree the key is gone.
//! The donor's own copy is authoritative for the same reason a stream
//! bootstrap's is.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use marekvs_core::envelope::Envelope;
use marekvs_core::ikey::{self, Pid, Tag};
use marekvs_core::NodeId;
use marekvs_engine::store::{self, ScanIncomplete, ShardCtx};
use marekvs_proto::{ReplOp, SeedRange};
use xxhash_rust::xxh3::xxh3_64;

/// Records per digest range. Small, because churn is spread uniformly: a
/// range survives a fraction `c` of rewritten keys with probability
/// `(1 - c)^RANGE_RECORDS`, which at 1% churn is 72% for 32 records and 0.6%
/// for 512 (the plan's first value: the benchmark pulled 90% of the data set
/// at 1% churn with it). A digest entry costs about 35 bytes, 0.1% of 32
/// one-KiB records. Range ends are the donor's, so this is not part of the
/// wire contract.
pub const RANGE_RECORDS: usize = 32;
/// Ranges per `SeedDigests` message (about 40 KiB).
pub const DIGEST_BATCH_RANGES: usize = 1024;
/// Ranges computed per donor shard-thread job: keeps one job short (about
/// 8 k records) so client operations on the donor's shard are not held up
/// behind a whole-partition scan.
pub const DIGEST_JOB_RANGES: usize = 256;
/// Records per `SeedRangeData` chunk.
pub const RANGE_CHUNK_RECORDS: usize = 256;
/// Payload bytes per `SeedRangeData` chunk, under the 8 MiB frame limit with
/// room to spare (the same cap replication batches use).
pub const RANGE_CHUNK_BYTES: usize = 1024 * 1024;

/// Payload a seed message may carry: the frame limit less room for the
/// envelope and postcard framing.
pub const MAX_SEED_PAYLOAD: usize = marekvs_proto::MAX_FRAME - 64 * 1024;
/// Bytes of range ends per `SeedDigests` message (keys can be long).
pub const DIGEST_BATCH_BYTES: usize = 1024 * 1024;
/// `SeedSyncAbort` reason for a record or range key no frame can carry: the
/// joiner streams that partition instead of retrying.
pub const OVERSIZED: &str = "oversized record";
/// How long a donor remembers the attempt it serves per (peer, pid).
pub const SERVED_WINDOW: Duration = Duration::from_secs(600);

/// A `SeedRangeData` chunk too large for one frame (a single record, given
/// [`range_chunk`]'s cap).
pub fn oversized(ops: &[ReplOp]) -> bool {
    ops.iter()
        .map(|o| o.ikey.len() + o.value.len())
        .sum::<usize>()
        > MAX_SEED_PAYLOAD
}

fn range_bytes(r: &SeedRange) -> usize {
    r.end.len() + 16
}

/// A digest range whose end key alone no frame can carry.
pub fn range_oversized(r: &SeedRange) -> bool {
    range_bytes(r) > MAX_SEED_PAYLOAD
}

/// A pending digest batch is due to be sent.
pub fn batch_full(batch: &[SeedRange]) -> bool {
    batch.len() >= DIGEST_BATCH_RANGES
        || batch.iter().map(range_bytes).sum::<usize>() >= DIGEST_BATCH_BYTES
}

/// Donor-side dedup of seed syncs per (peer, pid). The joiner mints a new
/// attempt id per retry; a newer attempt supersedes the one being served, so
/// retries never pile full-partition scans onto the heavy lane.
#[derive(Default)]
pub struct Served {
    map: HashMap<(NodeId, Pid), (u64, Instant)>,
}

impl Served {
    pub fn prune(&mut self, now: Instant) {
        self.map
            .retain(|_, (_, t)| now.saturating_duration_since(*t) < SERVED_WINDOW);
    }

    /// Start serving attempt `id`; false when it is already being served.
    pub fn begin(&mut self, peer: NodeId, pid: Pid, id: u64, now: Instant) -> bool {
        self.prune(now);
        if self.map.get(&(peer, pid)).is_some_and(|(i, _)| *i == id) {
            return false;
        }
        self.map.insert((peer, pid), (id, now));
        true
    }

    /// Attempt `id` has not been superseded (an attempt nobody remembers
    /// any more counts as current).
    pub fn is_current(&self, peer: NodeId, pid: Pid, id: u64) -> bool {
        self.map.get(&(peer, pid)).is_none_or(|(i, _)| *i == id)
    }
}

/// Joiner-side fence between the seed driver and queued shard jobs: a
/// range's records are applied only while the attempt that requested them is
/// still the partition's armed attempt. Demotion, rescoping and finishing
/// disarm the partition before they touch it, and shard jobs run in order, so
/// a `replace_range` queued behind a demotion's range delete applies nothing.
#[derive(Clone)]
pub struct PidFence(Arc<Vec<AtomicU64>>);

impl Default for PidFence {
    fn default() -> Self {
        Self::new()
    }
}

impl PidFence {
    pub fn new() -> PidFence {
        PidFence(Arc::new(
            (0..marekvs_core::PARTITIONS)
                .map(|_| AtomicU64::new(0))
                .collect(),
        ))
    }

    pub fn arm(&self, pid: Pid, id: u64) {
        self.0[pid as usize].store(id, Ordering::SeqCst);
    }

    pub fn disarm(&self, pid: Pid) {
        self.0[pid as usize].store(0, Ordering::SeqCst);
    }

    pub fn admits(&self, pid: Pid, id: u64) -> bool {
        id != 0 && self.0[pid as usize].load(Ordering::SeqCst) == id
    }
}

/// Anti-entropy entry hash of one stored record (same as `ae`).
pub fn record_hash(k: &[u8], v: &[u8]) -> u64 {
    let hlc = Envelope::decode(v).map_or(0, |(e, _)| e.hlc);
    crate::ae::entry_hash(k, hlc, xxh3_64(v))
}

fn is_index(k: &[u8]) -> bool {
    matches!(ikey::parse(k), Some(p) if p.tag == Tag::ZsetScore as u8)
}

/// First key strictly after `after` within `pid` (`after` empty = the
/// partition start).
fn lower(pid: Pid, after: &[u8]) -> Vec<u8> {
    if after.is_empty() {
        ikey::partition_prefix(pid)
    } else {
        let mut s = after.to_vec();
        s.push(0);
        s
    }
}

/// `k` lies at or before the inclusive bound `upto` (empty = partition end).
fn within(k: &[u8], upto: &[u8]) -> bool {
    upto.is_empty() || k <= upto
}

/// Donor: up to `max_ranges` consecutive ranges starting after `after`.
/// Returns the ranges, whether the partition is exhausted (the last range
/// then has an empty `end`), and the bytes read.
pub fn digest_ranges(
    ctx: &ShardCtx,
    pid: Pid,
    after: &[u8],
    max_ranges: usize,
) -> Result<(Vec<SeedRange>, bool, u64), ScanIncomplete> {
    let mut ranges = Vec::new();
    let mut count = 0u32;
    let mut digest = 0u64;
    let mut bytes = 0u64;
    let mut exhausted = true;
    store::scan_from(
        ctx,
        &lower(pid, after),
        &ikey::partition_prefix(pid),
        |k, v| {
            if is_index(k) {
                return true;
            }
            count += 1;
            digest ^= record_hash(k, v);
            bytes += (k.len() + v.len()) as u64;
            if count as usize == RANGE_RECORDS {
                ranges.push(SeedRange {
                    end: k.to_vec(),
                    count,
                    digest,
                });
                count = 0;
                digest = 0;
                if ranges.len() == max_ranges {
                    exhausted = false;
                    return false;
                }
            }
            true
        },
    )?;
    if exhausted {
        ranges.push(SeedRange {
            end: Vec::new(),
            count,
            digest,
        });
    }
    Ok((ranges, exhausted, bytes))
}

/// Joiner: `(count, digest)` of the local records over consecutive ranges
/// starting after `after` and ending at each `ends[i]` (an empty end is the
/// partition end).
pub fn local_digests(
    ctx: &ShardCtx,
    pid: Pid,
    after: &[u8],
    ends: &[&[u8]],
) -> Result<Vec<(u32, u64)>, ScanIncomplete> {
    let mut out = vec![(0u32, 0u64); ends.len()];
    if ends.is_empty() {
        return Ok(out);
    }
    let mut i = 0usize;
    store::scan_from(
        ctx,
        &lower(pid, after),
        &ikey::partition_prefix(pid),
        |k, v| {
            while !within(k, ends[i]) {
                i += 1;
                if i == ends.len() {
                    return false;
                }
            }
            if !is_index(k) {
                out[i].0 += 1;
                out[i].1 ^= record_hash(k, v);
            }
            true
        },
    )?;
    Ok(out)
}

/// Donor: the next chunk of `(after, upto]`. Returns the records and whether
/// this chunk completes the range.
pub fn range_chunk(
    ctx: &ShardCtx,
    pid: Pid,
    after: &[u8],
    upto: &[u8],
) -> Result<(Vec<ReplOp>, bool), ScanIncomplete> {
    let mut ops = Vec::new();
    let mut bytes = 0usize;
    let mut last = true;
    store::scan_from(
        ctx,
        &lower(pid, after),
        &ikey::partition_prefix(pid),
        |k, v| {
            if !within(k, upto) {
                return false;
            }
            if is_index(k) {
                return true;
            }
            let size = k.len() + v.len();
            // A record never joins a chunk it would push past the cap, so
            // one larger than a frame comes alone (see `oversized`).
            if ops.len() == RANGE_CHUNK_RECORDS
                || (!ops.is_empty() && bytes + size > RANGE_CHUNK_BYTES)
            {
                last = false;
                return false;
            }
            bytes += size;
            ops.push(ReplOp {
                ikey: k.to_vec(),
                value: v.to_vec(),
            });
            true
        },
    )?;
    Ok((ops, last))
}

/// Merge one replicated record (the apply path's per-record body).
pub fn apply_record(ctx: &ShardCtx, op: &ReplOp) {
    let Some(p) = ikey::parse(&op.ikey) else {
        return;
    };
    if p.tag == Tag::ZsetMember as u8 {
        marekvs_engine::cmd::zset::apply_member_record(ctx, p.userkey, p.suffix, &op.value);
    } else {
        store::write_merged(ctx, &op.ikey, &op.value);
    }
}

/// Physically drop one replicated record this node alone holds, with the
/// node-local state derived from it (a zset member's score-index entry, a
/// list's cached position hint). The caller suppresses the commit hook: this
/// is a local shed, never a delete to replicate.
pub fn shed_record(ctx: &ShardCtx, k: &[u8]) {
    match ikey::parse(k) {
        Some(p) if p.tag == Tag::ZsetMember as u8 => {
            marekvs_engine::cmd::zset::drop_member_record(ctx, p.userkey, p.suffix)
        }
        Some(p) => {
            store::del_raw(ctx, k);
            // Dropping a collection head can unmask elements its delete clock
            // hid, so no cached range of this key holds any more.
            marekvs_engine::cmd::list::invalidate_hint(ctx, p.userkey);
            for tag in [Tag::SetMember, Tag::StreamEntry, Tag::ZsetScore] {
                store::clear_pop_hint(ctx, &ikey::collection_prefix(tag, p.userkey));
            }
        }
        None => store::del_raw(ctx, k),
    }
}

/// Joiner: replace the local content of `(after, upto]` with the donor's
/// `ops`: merge each, then shed every local record in the interval the donor
/// did not send. Returns the number shed. Runs on the partition's shard, so
/// nothing interleaves; the merges are attributed to `origin` (so they are
/// not pushed back as this node's own writes) and the shed bypasses the
/// replication ring.
pub fn replace_range(
    ctx: &ShardCtx,
    pid: Pid,
    after: &[u8],
    upto: &[u8],
    ops: &[ReplOp],
    origin: NodeId,
) -> Result<u64, ScanIncomplete> {
    {
        let _origin = store::set_apply_origin(origin);
        for op in ops {
            if matches!(ikey::parse(&op.ikey), Some(p) if p.pid == pid)
                && op.ikey.as_slice() > after
                && within(&op.ikey, upto)
            {
                apply_record(ctx, op);
            } else {
                tracing::warn!(pid, "seed range record outside its range skipped");
            }
        }
    }
    // A storage fault left a donor record unapplied (and fenced every write
    // after it, the shed included): the range is not in sync, so report it
    // like an incomplete scan and let the attempt retry.
    if store::fault::job_failed() {
        return Err(ScanIncomplete(format!(
            "seed range apply for partition {pid} hit a storage fault"
        )));
    }
    let sent: HashSet<&[u8]> = ops.iter().map(|o| o.ikey.as_slice()).collect();
    let mut extra: Vec<Vec<u8>> = Vec::new();
    store::scan_from(
        ctx,
        &lower(pid, after),
        &ikey::partition_prefix(pid),
        |k, _| {
            if !within(k, upto) {
                return false;
            }
            if !is_index(k) && !sent.contains(k) {
                extra.push(k.to_vec());
            }
            true
        },
    )?;
    let _quiet = store::suppress_commit_hook();
    for k in &extra {
        tracing::trace!(pid, key = %String::from_utf8_lossy(k), "seed shed");
        shed_record(ctx, k);
    }
    Ok(extra.len() as u64)
}

// ---------------------------------------------------------------------------
// joiner bookkeeping
// ---------------------------------------------------------------------------

/// One partition's sync against one donor.
#[derive(Debug)]
pub struct Attempt {
    pub id: u64,
    pub donor: NodeId,
    pub started: Instant,
    pub last_progress: Instant,
    /// Where the next digest batch must start (the previous batch's last
    /// end); a batch that starts elsewhere means messages were lost.
    pub next_after: Vec<u8>,
    pub digests_done: bool,
    /// Requested ranges still arriving: next chunk's `after` → range `upto`.
    pub outstanding: BTreeMap<Vec<u8>, Vec<u8>>,
}

impl Attempt {
    pub fn new(id: u64, donor: NodeId) -> Attempt {
        let now = Instant::now();
        Attempt {
            id,
            donor,
            started: now,
            last_progress: now,
            next_after: Vec::new(),
            digests_done: false,
            outstanding: BTreeMap::new(),
        }
    }

    pub fn complete(&self) -> bool {
        self.digests_done && self.outstanding.is_empty()
    }

    /// Account one `SeedRangeData` chunk. `Err` when it does not continue a
    /// range this attempt asked for (the attempt is then abandoned).
    pub fn take_chunk(&mut self, after: &[u8], upto: &[u8], last: bool) -> Result<(), String> {
        let Some(end) = self.outstanding.remove(after) else {
            return Err("range data for a range that was not requested".into());
        };
        if last {
            if upto != end.as_slice() {
                return Err("last chunk does not end its range".into());
            }
        } else {
            if upto.is_empty() || upto <= after || !within(upto, &end) {
                return Err("chunk outside its range".into());
            }
            self.outstanding.insert(upto.to_vec(), end);
        }
        self.last_progress = Instant::now();
        Ok(())
    }
}

/// Why a seed partition was given up and handed to the stream bootstrap.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Demotion {
    /// No co-owner advertises `SEED_SYNC`.
    NoDonor,
    /// `MAREKVS_SEED_SYNC_RETRIES` attempts failed.
    Retries,
    /// `MAREKVS_JOIN_TIMEOUT_SECS` expired.
    Timeout,
    /// No Active peer for `MAREKVS_SEED_PEER_WAIT_SECS`.
    PeerWait,
    /// `MAREKVS_SEED_DEADLINE_SECS` expired.
    Deadline,
    /// A record or key too large for a seed message.
    Oversized,
}

impl Demotion {
    pub fn as_str(self) -> &'static str {
        match self {
            Demotion::NoDonor => "no_donor",
            Demotion::Retries => "retries",
            Demotion::Timeout => "timeout",
            Demotion::PeerWait => "peer_wait",
            Demotion::Deadline => "deadline",
            Demotion::Oversized => "oversized",
        }
    }
}

/// Which co-owners can serve a seed sync: `Some(candidates)` (possibly empty
/// while capabilities are still unknown), or `None` when every Active
/// co-owner has announced its capabilities and none has the bit — the
/// partition can only be streamed.
pub fn donors(co_owners: &[(NodeId, Option<u32>)]) -> Option<Vec<NodeId>> {
    let capable: Vec<NodeId> = co_owners
        .iter()
        .filter(|(_, f)| f.is_some_and(|f| f & marekvs_proto::features::SEED_SYNC != 0))
        .map(|(n, _)| *n)
        .collect();
    if capable.is_empty() && !co_owners.is_empty() && co_owners.iter().all(|(_, f)| f.is_some()) {
        return None;
    }
    Some(capable)
}

#[cfg(test)]
mod tests {
    use super::*;
    use marekvs_core::envelope::{Envelope, RecordType};
    use marekvs_engine::store::{Store, StoreConfig};

    fn open(dir: &std::path::Path) -> Arc<Store> {
        Store::open(&StoreConfig {
            data_dir: dir.to_string_lossy().into_owned(),
            node_id: 1,
            shard_threads: 2,
            sync_mode: ondadb::SyncMode::Interval,
        })
        .unwrap()
    }

    const PID: Pid = 9;

    /// A string record in partition `PID`.
    fn key(i: u32) -> Vec<u8> {
        let mut k = ikey::string_key(format!("k{i:06}").as_bytes());
        k[..2].copy_from_slice(&PID.to_be_bytes());
        k
    }

    fn value(hlc: u64, payload: &[u8]) -> Vec<u8> {
        Envelope::new(RecordType::String, hlc, 1).encode_with(payload)
    }

    async fn all_ranges(s: &Arc<Store>) -> Vec<SeedRange> {
        let mut after = Vec::new();
        let mut out = Vec::new();
        loop {
            let a = after.clone();
            let (r, done, _) = s
                .run(PID, move |ctx| digest_ranges(ctx, PID, &a, 4))
                .await
                .unwrap();
            after = r.last().unwrap().end.clone();
            out.extend(r);
            if done {
                return out;
            }
        }
    }

    async fn local(s: &Arc<Store>, ranges: &[SeedRange]) -> Vec<(u32, u64)> {
        let ends: Vec<Vec<u8>> = ranges.iter().map(|r| r.end.clone()).collect();
        s.run(PID, move |ctx| {
            let e: Vec<&[u8]> = ends.iter().map(|v| v.as_slice()).collect();
            local_digests(ctx, PID, &[], &e)
        })
        .await
        .unwrap()
    }

    async fn dump(s: &Arc<Store>) -> Vec<(Vec<u8>, Vec<u8>)> {
        s.run(PID, |ctx| {
            let mut out = Vec::new();
            store::scan_prefix(ctx, &ikey::partition_prefix(PID), |k, v| {
                out.push((k.to_vec(), v.to_vec()));
                true
            })
            .unwrap();
            out
        })
        .await
    }

    #[tokio::test]
    async fn digests_are_order_independent_and_localise_a_difference() {
        let (da, db) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let (a, b) = (open(da.path()), open(db.path()));
        let n = 3 * RANGE_RECORDS as u32 + 17;
        for i in 0..n {
            a.run(PID, move |ctx| {
                store::put_raw(ctx, &key(i), &value(10 + i as u64, b"v"))
            })
            .await;
        }
        for i in (0..n).rev() {
            b.run(PID, move |ctx| {
                store::put_raw(ctx, &key(i), &value(10 + i as u64, b"v"))
            })
            .await;
        }
        let ra = all_ranges(&a).await;
        let rb = all_ranges(&b).await;
        assert_eq!(ra, rb, "same records in another write order digest equally");
        assert_eq!(ra.len(), 4);
        assert!(
            ra.last().unwrap().end.is_empty(),
            "the last range ends at the partition end"
        );
        assert_eq!(ra.last().unwrap().count, 17);
        // The joiner's own computation over the donor's ranges agrees.
        let l = local(&b, &ra).await;
        assert!(ra
            .iter()
            .zip(&l)
            .all(|(r, (c, d))| r.count == *c && r.digest == *d));

        // One changed record differs in exactly one range.
        b.run(PID, |ctx| {
            store::put_raw(
                ctx,
                &key(RANGE_RECORDS as u32 * 3 / 2),
                &value(99_999, b"w"),
            )
        })
        .await;
        let l = local(&b, &ra).await;
        let differing: Vec<usize> = ra
            .iter()
            .zip(&l)
            .enumerate()
            .filter(|(_, (r, (c, d)))| r.count != *c || r.digest != *d)
            .map(|(i, _)| i)
            .collect();
        assert_eq!(differing, vec![1]);

        // Trailing keys past the donor's last key fall in the last range.
        b.run(PID, |ctx| {
            store::put_raw(ctx, &key(999_999), &value(1, b"x"))
        })
        .await;
        let l = local(&b, &ra).await;
        assert_eq!(l.last().unwrap().0, 18);
    }

    #[tokio::test]
    async fn score_index_records_are_ignored() {
        let (da, db) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let (a, b) = (open(da.path()), open(db.path()));
        for s in [&a, &b] {
            s.run(PID, |ctx| store::put_raw(ctx, &key(1), &value(5, b"v")))
                .await;
        }
        let mut z = ikey::zset_score_key(b"zz", 7, b"m");
        z[..2].copy_from_slice(&PID.to_be_bytes());
        b.run(PID, move |ctx| {
            ctx.db
                .put(&ctx.data, &z, &[], std::time::Duration::ZERO)
                .unwrap()
        })
        .await;
        assert_eq!(all_ranges(&a).await, all_ranges(&b).await);
    }

    #[tokio::test]
    async fn range_chunks_tile_the_range() {
        let d = tempfile::tempdir().unwrap();
        let s = open(d.path());
        for i in 0..600u32 {
            s.run(PID, move |ctx| {
                store::put_raw(ctx, &key(i), &value(1, b"v"))
            })
            .await;
        }
        let (mut after, upto) = (Vec::new(), key(549));
        let mut got = 0;
        loop {
            let (a, u) = (after.clone(), upto.clone());
            let (ops, last) = s
                .run(PID, move |ctx| range_chunk(ctx, PID, &a, &u))
                .await
                .unwrap();
            got += ops.len();
            if last {
                break;
            }
            assert_eq!(ops.len(), RANGE_CHUNK_RECORDS);
            after = ops.last().unwrap().ikey.clone();
        }
        assert_eq!(got, 550);
    }

    #[tokio::test]
    async fn replace_range_merges_sheds_and_keeps_newer_local_records() {
        let (da, dj) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let (donor, joiner) = (open(da.path()), open(dj.path()));
        let hooked = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let seen = hooked.clone();
        joiner.set_commit_hook(Some(Arc::new(move |_, ops| {
            if !store::commit_hook_suppressed() {
                seen.fetch_add(ops.len() as u64, std::sync::atomic::Ordering::Relaxed);
            }
        })));
        // Donor: k1 (old), k2, k3. Joiner: k1 newer, k3 older, k4 extra.
        donor
            .run(PID, |ctx| {
                store::put_raw(ctx, &key(1), &value(10, b"donor-old"));
                store::put_raw(ctx, &key(2), &value(10, b"donor"));
                store::put_raw(ctx, &key(3), &value(20, b"donor-new"));
            })
            .await;
        joiner
            .run(PID, |ctx| {
                store::put_raw(ctx, &key(1), &value(30, b"joiner-new"));
                store::put_raw(ctx, &key(3), &value(5, b"joiner-old"));
                store::put_raw(ctx, &key(4), &value(50, b"only-in-seed"));
            })
            .await;
        let before = hooked.load(std::sync::atomic::Ordering::Relaxed);
        let (ops, last) = donor
            .run(PID, |ctx| range_chunk(ctx, PID, &[], &[]))
            .await
            .unwrap();
        assert!(last);
        let shed = joiner
            .run(PID, move |ctx| replace_range(ctx, PID, &[], &[], &ops, 2))
            .await
            .unwrap();
        assert_eq!(shed, 1);
        let got = dump(&joiner).await;
        let keys: Vec<&Vec<u8>> = got.iter().map(|(k, _)| k).collect();
        assert_eq!(keys, vec![&key(1), &key(2), &key(3)], "the extra is shed");
        assert!(
            got[0].1.ends_with(b"joiner-new"),
            "a newer local record survives"
        );
        assert!(got[2].1.ends_with(b"donor-new"));
        // Merges reach the hook (attributed to the donor); the shed does not.
        let after = hooked.load(std::sync::atomic::Ordering::Relaxed);
        assert_eq!(
            after - before,
            2,
            "k2 and k3 changed; the delete stayed local"
        );
    }

    /// A donor record that fails to merge (its local read fails) must not be
    /// passed over as applied: the range reports an error and nothing is
    /// shed, so the attempt retries instead of marking the range in sync.
    #[tokio::test]
    async fn replace_range_with_a_failed_read_sheds_nothing() {
        let (da, dj) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let (donor, joiner) = (open(da.path()), open(dj.path()));
        donor
            .run(PID, |ctx| {
                store::put_raw(ctx, &key(1), &value(10, b"donor"));
                store::put_raw(ctx, &key(2), &value(10, b"donor"));
            })
            .await;
        joiner
            .run(PID, |ctx| {
                store::put_raw(ctx, &key(2), &value(5, b"joiner-old"));
                store::put_raw(ctx, &key(4), &value(50, b"only-in-seed"));
            })
            .await;
        let (ops, _) = donor
            .run(PID, |ctx| range_chunk(ctx, PID, &[], &[]))
            .await
            .unwrap();
        let before = dump(&joiner).await;
        joiner.faults.fail_reads_matching(&key(2));
        let r = joiner
            .run(PID, move |ctx| replace_range(ctx, PID, &[], &[], &ops, 2))
            .await;
        joiner.faults.clear();
        assert!(r.is_err(), "a failed merge must fail the range");
        let after = dump(&joiner).await;
        assert!(
            after.iter().any(|(k, _)| *k == key(4)),
            "the extra was shed after a failed merge"
        );
        assert!(
            after.len() <= before.len() + 1,
            "writes after the fault landed: {after:?}"
        );
    }

    #[tokio::test]
    async fn shed_zset_member_drops_its_index_entry() {
        let d = tempfile::tempdir().unwrap();
        let s = open(d.path());
        // ZADD through the engine so the record and its index are real.
        let engine = marekvs_engine::Engine::new(s.clone());
        let args: Vec<Vec<u8>> = ["ZADD", "zk", "1.5", "m1"]
            .iter()
            .map(|a| a.as_bytes().to_vec())
            .collect();
        engine.dispatch_data(false, args).await;
        let pid = marekvs_core::pid_of(b"zk");
        let member_key = ikey::zset_member_key(b"zk", b"m1");
        let count_index = |ctx: &ShardCtx| {
            let mut n = 0;
            store::scan_prefix(
                ctx,
                &ikey::collection_prefix(Tag::ZsetScore, b"zk"),
                |_, _| {
                    n += 1;
                    true
                },
            )
            .unwrap();
            n
        };
        assert_eq!(s.run(pid, move |ctx| count_index(ctx)).await, 1);
        // The gc_grace rejoin used to drop with a plain delete, which leaves
        // the index entry behind (plan 02 risk 8, confirmed here).
        let mk = member_key.clone();
        s.run(pid, move |ctx| {
            let _q = store::suppress_commit_hook();
            store::del_raw(ctx, &mk);
        })
        .await;
        assert_eq!(s.run(pid, move |ctx| count_index(ctx)).await, 1, "dangling");
        engine
            .dispatch_data(
                false,
                ["ZADD", "zk", "1.5", "m1"]
                    .iter()
                    .map(|a| a.as_bytes().to_vec())
                    .collect(),
            )
            .await;
        // Both the rejoin drop and the seed shed now go through shed_record.
        let mk = member_key.clone();
        s.run(pid, move |ctx| {
            let _q = store::suppress_commit_hook();
            shed_record(ctx, &mk);
        })
        .await;
        assert_eq!(s.run(pid, move |ctx| count_index(ctx)).await, 0);
        let mk = member_key.clone();
        assert!(s
            .run(pid, move |ctx| store::get_raw(ctx, &mk))
            .await
            .is_none());
    }

    #[test]
    fn attempt_accounts_chunks_and_rejects_strays() {
        let mut a = Attempt::new(1, 2);
        a.outstanding.insert(Vec::new(), b"m".to_vec());
        a.outstanding.insert(b"m".to_vec(), Vec::new());
        a.digests_done = true;
        assert!(a.take_chunk(b"x", b"y", true).is_err(), "unrequested");
        let mut b = Attempt::new(1, 2);
        b.outstanding.insert(Vec::new(), b"m".to_vec());
        assert!(b.take_chunk(&[], b"n", false).is_err(), "past its range");
        a.take_chunk(&[], b"f", false).unwrap();
        a.take_chunk(b"f", b"m", true).unwrap();
        assert!(!a.complete());
        a.take_chunk(b"m", &[], true).unwrap();
        assert!(a.complete());
    }

    #[test]
    fn donor_choice_by_feature_bit() {
        use marekvs_proto::features::{ALL, COUNTER_FIELD};
        assert_eq!(
            donors(&[(1, Some(ALL)), (2, Some(COUNTER_FIELD))]),
            Some(vec![1])
        );
        assert_eq!(donors(&[(1, None), (2, Some(COUNTER_FIELD))]), Some(vec![]));
        assert_eq!(donors(&[(1, Some(0)), (2, Some(COUNTER_FIELD))]), None);
        assert_eq!(donors(&[]), Some(vec![]));
    }

    #[test]
    fn donor_dedup_is_per_peer_and_partition_and_a_retry_supersedes() {
        let t = Instant::now();
        let mut s = Served::default();
        assert!(s.begin(1, 9, 100, t), "first request is served");
        assert!(
            !s.begin(1, 9, 100, t),
            "the same attempt twice is a duplicate"
        );
        assert!(s.is_current(1, 9, 100));
        // A retry (new attempt id) supersedes the running serve.
        assert!(s.begin(1, 9, 101, t));
        assert!(!s.is_current(1, 9, 100), "the stale serve must stop");
        assert!(s.is_current(1, 9, 101));
        // Other peers and partitions are independent.
        assert!(s.begin(2, 9, 100, t));
        assert!(s.begin(1, 10, 100, t));
        assert!(s.is_current(1, 9, 101));
        // Entries expire after the window; an unknown attempt counts as
        // current (range requests of an attempt whose entry expired).
        let later = t + SERVED_WINDOW + Duration::from_secs(1);
        s.prune(later);
        assert!(s.is_current(1, 9, 100));
    }

    #[test]
    fn the_fence_admits_only_the_armed_attempt() {
        let f = PidFence::new();
        assert!(!f.admits(9, 5), "nothing armed");
        f.arm(9, 5);
        assert!(f.admits(9, 5));
        assert!(!f.admits(9, 6), "another attempt");
        assert!(!f.admits(10, 5), "another partition");
        f.disarm(9);
        assert!(
            !f.admits(9, 5),
            "a demoted or dropped attempt applies nothing"
        );
    }

    #[tokio::test]
    async fn an_oversized_record_comes_alone_and_is_flagged() {
        let d = tempfile::tempdir().unwrap();
        let s = open(d.path());
        let big = vec![b'x'; MAX_SEED_PAYLOAD + 1];
        for i in 0..3u32 {
            let v = if i == 1 { big.clone() } else { b"v".to_vec() };
            s.run(PID, move |ctx| store::put_raw(ctx, &key(i), &value(1, &v)))
                .await;
        }
        let (ops, last) = s
            .run(PID, move |ctx| range_chunk(ctx, PID, &key(0), &[]))
            .await
            .unwrap();
        assert!(!last);
        assert_eq!(
            ops.len(),
            1,
            "an oversized record is never batched with others"
        );
        assert!(oversized(&ops));
        let (ops, _) = s
            .run(PID, move |ctx| range_chunk(ctx, PID, &[], &key(0)))
            .await
            .unwrap();
        assert!(!oversized(&ops));
        // A small record is not batched with a following oversized one.
        let (ops, last) = s
            .run(PID, move |ctx| range_chunk(ctx, PID, &[], &[]))
            .await
            .unwrap();
        assert!(!last);
        assert_eq!(ops.len(), 1);
        assert!(!oversized(&ops));
    }

    #[test]
    fn digest_batches_are_bounded_by_bytes() {
        let small = SeedRange {
            end: vec![0; 20],
            count: 32,
            digest: 1,
        };
        let large = SeedRange {
            end: vec![0; DIGEST_BATCH_BYTES],
            count: 1,
            digest: 1,
        };
        assert!(!batch_full(&vec![small.clone(); 10]));
        assert!(batch_full(&vec![small.clone(); DIGEST_BATCH_RANGES]));
        assert!(batch_full(std::slice::from_ref(&large)));
        assert!(!range_oversized(&small));
        let huge = SeedRange {
            end: vec![0; MAX_SEED_PAYLOAD + 1],
            count: 1,
            digest: 1,
        };
        assert!(range_oversized(&huge));
    }
}
