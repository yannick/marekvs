//! Merkle anti-entropy over partitions (design/05 §Layer 2).
//!
//! 256 buckets per partition: `bucket = xxh3(ikey) & 0xFF`. A bucket digest
//! is the XOR-fold of `xxh3(ikey ‖ hlc_be)` over its records — commutative,
//! so it needs no sorting and updates incrementally. The root hashes the 256
//! digests. Only stored bytes matter: version equality ⇒ value equality
//! (envelopes are stamped once at the origin). The local-only zset score
//! index (tag 'Z') is excluded.
//!
//! # Where the scans run (plan 05)
//!
//! Every function here reads one partition through [`read_partition`]: one
//! short shard job reads the partition generation and pins a
//! [`ReadView`], and the scan runs on the blocking pool against the view, so a
//! whole-partition walk no longer occupies the shard thread that serves the
//! partition's clients. Because the commit hook bumps the generation on that
//! same shard thread, `(generation, view)` is exact. When no view can be
//! pinned (refused, `MAREKVS_READ_VIEW_AE` or `MAREKVS_READ_VIEWS` off, a
//! cold-marked partition, or a caller that requires it), the scan runs inside
//! the shard job as before. `MAREKVS_READ_VIEW_AE` is off by default: the local
//! benchmark showed no foreground latency gain (plan 05).

use std::sync::Arc;

use marekvs_core::envelope::Envelope;
use marekvs_core::ikey::{self, Pid};
use marekvs_engine::store::read_view::{ReadView, ViewPurpose};
use marekvs_engine::store::{self, ScanIncomplete, ShardCtx, Store};
use marekvs_proto::ReplOp;
use xxhash_rust::xxh3::xxh3_64;

pub const BUCKETS: usize = 256;

/// Every function here reports an incomplete scan instead of returning what it
/// managed to collect.
///
/// An anti-entropy answer built from a partial scan is not merely stale, it is
/// actively harmful: ondaDB ≥0.7 yields an *invalid* iterator when a reader
/// fails to open, so a failed partition walk produces `vec![0u64; BUCKETS]` —
/// byte-identical to "this partition holds nothing". `partition_root` would
/// then return the documented empty sentinel `0`, and the repair machinery
/// would conclude the peer holds data we deliberately do not. Skipping a round
/// costs one AE interval; repairing against a fabricated digest corrupts.
pub type AeResult<T> = Result<T, ScanIncomplete>;

/// Per-record hash folded into bucket digests (and seed range digests).
pub fn entry_hash(ikey: &[u8], hlc: u64, vhash: u64) -> u64 {
    let mut buf = Vec::with_capacity(ikey.len() + 16);
    buf.extend_from_slice(ikey);
    buf.extend_from_slice(&hlc.to_be_bytes());
    buf.extend_from_slice(&vhash.to_be_bytes());
    xxh3_64(&buf)
}

fn record_hlc(value: &[u8]) -> u64 {
    Envelope::decode(value).map_or(0, |(e, _)| e.hlc)
}

/// Content hash of the whole stored record. Digests and bucket entries must
/// be CONTENT-aware, not just version-aware: merged CRDT records (PN
/// counters, HLL registers) can hold DIFFERENT slot sets under the SAME
/// envelope version (= symmetric max), so an (ikey, hlc)-only digest calls
/// two divergent replicas identical and Merkle repair never fires (chaos
/// clock_bump finding: nodes stuck at different counter values forever).
fn record_vhash(value: &[u8]) -> u64 {
    xxh3_64(value)
}

/// Fold one record into a set of bucket digests (the local-only zset score
/// index, tag 'Z', is skipped).
fn fold_record(digests: &mut [u64], k: &[u8], v: &[u8]) {
    if let Some((bucket, h)) = entry_of(k, v) {
        digests[bucket as usize] ^= h;
    }
}

/// The bucket of a record, `None` for the derived zset index.
fn bucket_of(k: &[u8]) -> Option<u8> {
    if matches!(ikey::parse(k), Some(p) if p.tag == b'Z') {
        return None;
    }
    Some((xxh3_64(k) & 0xFF) as u8)
}

/// `(bucket, entry hash)` of a record, `None` for the derived zset index.
fn entry_of(k: &[u8], v: &[u8]) -> Option<(u8, u64)> {
    bucket_of(k).map(|b| (b, entry_hash(k, record_hlc(v), record_vhash(v))))
}

/// A partition scan source: the owning shard's context, or a view.
pub trait PartitionRead {
    fn scan(
        &self,
        prefix: &[u8],
        f: &mut dyn FnMut(&[u8], &[u8]) -> bool,
    ) -> Result<(), ScanIncomplete>;
}

impl PartitionRead for ShardCtx {
    fn scan(
        &self,
        prefix: &[u8],
        f: &mut dyn FnMut(&[u8], &[u8]) -> bool,
    ) -> Result<(), ScanIncomplete> {
        store::scan_prefix(self, prefix, f)
    }
}

impl PartitionRead for ReadView {
    fn scan(
        &self,
        prefix: &[u8],
        f: &mut dyn FnMut(&[u8], &[u8]) -> bool,
    ) -> Result<(), ScanIncomplete> {
        self.scan_prefix(prefix, f)
    }
}

/// Where [`read_partition`] may run its scan.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReadMode {
    /// Off the shard under a view when one can be pinned, else on the shard.
    Auto,
    /// Always inside the shard job. For reads that are evidence for a
    /// destructive action, which must be as fresh as the shard can make them.
    OnShard,
}

/// True when `pid` carries a cold marker. AE never pins a view for such a
/// partition: its purge's excise must not wait on anti-entropy. An unreadable
/// marker counts as present.
fn cold_marked(ctx: &ShardCtx, pid: Pid) -> bool {
    !matches!(
        ctx.db.get(&ctx.meta, &crate::cold_marker_key(pid)),
        Err(ondadb::OndaError::NotFound)
    )
}

enum Pinned<T> {
    View(ReadView, u64),
    Done(AeResult<(T, u64)>),
}

/// Run `f` over partition `pid` and return its result with the partition
/// generation it describes (see the module docs for where it runs).
pub async fn read_partition<T, F>(
    store: &Arc<Store>,
    pid: Pid,
    mode: ReadMode,
    f: F,
) -> AeResult<(T, u64)>
where
    T: Send + 'static,
    F: Fn(&dyn PartitionRead) -> AeResult<T> + Send + Sync + 'static,
{
    let f = Arc::new(f);
    let on_shard = f.clone();
    let retry = f.clone();
    let first = store
        .run(pid, move |ctx| {
            let generation = ctx.maintenance.generation(pid);
            if mode == ReadMode::Auto && ctx.views.ae_enabled() && !cold_marked(ctx, pid) {
                if let Ok(view) = ReadView::pin_on_shard(ctx, ViewPurpose::AntiEntropy) {
                    return Pinned::View(view, generation);
                }
            }
            Pinned::Done(on_shard(ctx).map(|t| (t, generation)))
        })
        .await;
    match first {
        Pinned::Done(result) => result,
        Pinned::View(view, generation) => {
            let (result, revoked) = tokio::task::spawn_blocking(move || {
                let r = f(&view).map(|t| (t, generation));
                (r, view.revoked())
            })
            .await
            .unwrap_or_else(|e| {
                (
                    Err(ScanIncomplete(format!("off-shard AE scan: {e}"))),
                    false,
                )
            });
            match result {
                // A revoked view (held past the AE deadline, counting time
                // queued for the blocking pool) would fail the same way next
                // round, and the partition would never get a root. Read it on
                // the shard instead, with a fresh generation.
                Err(_) if revoked => {
                    store
                        .run(pid, move |ctx| {
                            let generation = ctx.maintenance.generation(pid);
                            retry(ctx).map(|t| (t, generation))
                        })
                        .await
                }
                other => other,
            }
        }
    }
}

fn digests_of(src: &dyn PartitionRead, pid: Pid) -> AeResult<Vec<u64>> {
    let mut digests = vec![0u64; BUCKETS];
    src.scan(&ikey::partition_prefix(pid), &mut |k, v| {
        fold_record(&mut digests, k, v);
        true
    })?;
    Ok(digests)
}

/// XOR-fold digests of all 256 buckets of a partition.
pub async fn bucket_digests(store: &Arc<Store>, pid: Pid) -> AeResult<Vec<u64>> {
    bucket_digests_at_generation(store, pid)
        .await
        .map(|(digests, _)| digests)
}

/// [`bucket_digests`], together with the partition generation read in the
/// same shard job that pinned the view (or ran the scan). The commit hook
/// bumps the generation on that shard thread, so no commit to `pid` can land
/// in between: the digests are exactly the partition at that generation.
pub async fn bucket_digests_at_generation(
    store: &Arc<Store>,
    pid: Pid,
) -> AeResult<(Vec<u64>, u64)> {
    read_partition(store, pid, ReadMode::Auto, move |src| digests_of(src, pid)).await
}

/// Merkle root over 256 bucket digests.
pub fn root_of(digests: &[u64]) -> u64 {
    // 0 is the documented "no visible records" sentinel (stranded-AE and
    // the rejoin scope rely on it). xxh3 over 256 zero digests is a NONZERO
    // constant, so without this check every empty partition looked
    // data-bearing: stranded-AE probed every non-owned pid each round and
    // a gc_grace rejoin scoped ~all owned pids instead of the few with
    // data. (An XOR-cancelling non-empty bucket set would also hash to the
    // sentinel — that needs colliding entry hash pairs; the consequence is
    // a skipped offer, healed by owner-AE.)
    if digests.iter().all(|d| *d == 0) {
        return 0;
    }
    let mut bytes = Vec::with_capacity(BUCKETS * 8);
    for d in digests {
        bytes.extend_from_slice(&d.to_be_bytes());
    }
    xxh3_64(&bytes)
}

/// (ikey_hash, hlc, value_hash) of one record.
pub type BucketEntry = (u64, u64, u64);

/// Our 256 bucket digests, and the entries of each bucket that differs.
pub type DigestsAndEntries = (Vec<u64>, Vec<(u8, Vec<BucketEntry>)>);

/// Records buffered by [`digests_and_entries`] before it falls back to a
/// second pass: 32 bytes each, so at most 8 MiB. `MerkleBuckets` is handled on
/// the single AE/bulk lane task, one message at a time, so this is also the
/// process-wide peak.
pub const AE_ENTRY_BUFFER_MAX: usize = 262_144;

fn bucket_entry(k: &[u8], v: &[u8]) -> BucketEntry {
    (xxh3_64(k), record_hlc(v), record_vhash(v))
}

/// The `MerkleBuckets` responder in one read: our 256 digests, and the
/// entries of every bucket whose digest differs from `theirs`, all from one
/// view so the entries agree with the digests that selected them.
///
/// One scan when the partition holds at most `buffer_max` records (each one
/// is buffered while digesting); otherwise a second scan of the same view
/// collects only the differing buckets. It used to be one digest scan plus a
/// whole-partition scan per differing bucket, up to 257, each its own job.
pub async fn digests_and_entries(
    store: &Arc<Store>,
    pid: Pid,
    theirs: Vec<u64>,
    buffer_max: usize,
) -> AeResult<DigestsAndEntries> {
    read_partition(store, pid, ReadMode::Auto, move |src| {
        digests_and_entries_of(src, pid, &theirs, buffer_max)
    })
    .await
    .map(|(r, _)| r)
}

fn digests_and_entries_of(
    src: &dyn PartitionRead,
    pid: Pid,
    theirs: &[u64],
    buffer_max: usize,
) -> AeResult<DigestsAndEntries> {
    let prefix = ikey::partition_prefix(pid);
    let mut digests = vec![0u64; BUCKETS];
    let mut buffered: Option<Vec<(u8, BucketEntry)>> = Some(Vec::new());
    src.scan(&prefix, &mut |k, v| {
        let Some((bucket, h)) = entry_of(k, v) else {
            return true;
        };
        digests[bucket as usize] ^= h;
        if let Some(buf) = buffered.as_mut() {
            if buf.len() < buffer_max {
                buf.push((bucket, bucket_entry(k, v)));
            } else {
                buffered = None;
            }
        }
        true
    })?;
    // `zip` as the responder always did: a short peer vector compares only
    // its own buckets.
    let mut differs = [false; BUCKETS];
    for (i, (a, b)) in digests.iter().zip(theirs.iter()).enumerate() {
        differs[i] = a != b;
    }
    let mut per_bucket: Vec<Vec<BucketEntry>> = vec![Vec::new(); BUCKETS];
    match buffered {
        Some(buf) => {
            for (bucket, e) in buf {
                if differs[bucket as usize] {
                    per_bucket[bucket as usize].push(e);
                }
            }
        }
        None if differs.iter().any(|d| *d) => {
            src.scan(&prefix, &mut |k, v| {
                if let Some(bucket) = bucket_of(k) {
                    if differs[bucket as usize] {
                        per_bucket[bucket as usize].push(bucket_entry(k, v));
                    }
                }
                true
            })?;
        }
        None => {}
    }
    let entries = per_bucket
        .into_iter()
        .enumerate()
        .filter(|(i, _)| differs[*i])
        .map(|(i, e)| (i as u8, e))
        .collect();
    Ok((digests, entries))
}

/// Compare a peer's bucket entries against ours.
/// Returns (records to push to the peer, ikey-hashes we want from the peer).
pub async fn diff_bucket(
    store: &Arc<Store>,
    pid: Pid,
    bucket: u8,
    theirs: &[BucketEntry],
) -> AeResult<(Vec<ReplOp>, Vec<u64>)> {
    let theirs: std::collections::HashMap<u64, (u64, u64)> = theirs
        .iter()
        .map(|(h, hlc, vh)| (*h, (*hlc, *vh)))
        .collect();
    read_partition(store, pid, ReadMode::Auto, move |src| {
        let mut push = Vec::new();
        let mut mine = std::collections::HashMap::new();
        src.scan(&ikey::partition_prefix(pid), &mut |k, v| {
            if bucket_of(k) != Some(bucket) {
                return true;
            }
            let (h, hlc, vh) = bucket_entry(k, v);
            mine.insert(h, (hlc, vh));
            // Push when we are strictly newer, OR same version but
            // different content (divergent merged CRDT state — both
            // sides push, both merge, digests converge).
            let send = match theirs.get(&h) {
                None => true,
                Some((thlc, tvh)) => hlc > *thlc || (hlc == *thlc && vh != *tvh),
            };
            if send {
                push.push(ReplOp {
                    ikey: k.to_vec(),
                    value: v.to_vec(),
                });
            }
            true
        })?;
        let want: Vec<u64> = theirs
            .iter()
            .filter(|(h, (thlc, tvh))| {
                mine.get(*h)
                    .is_none_or(|(mhlc, mvh)| mhlc < thlc || (mhlc == thlc && mvh != tvh))
            })
            .map(|(h, _)| *h)
            .collect();
        Ok((push, want))
    })
    .await
    .map(|(r, _)| r)
}

/// Full records whose xxh3(ikey) is in `hashes` (RequestKeys handler).
///
/// The gc_grace rejoin branch deletes every record returned, so it must ask
/// for [`ReadMode::OnShard`]: evidence for a deletion is never read through a
/// view that may be seconds old.
pub async fn records_by_hash(
    store: &Arc<Store>,
    pid: Pid,
    bucket: u8,
    hashes: &[u64],
    mode: ReadMode,
) -> AeResult<Vec<ReplOp>> {
    let wanted: std::collections::HashSet<u64> = hashes.iter().copied().collect();
    read_partition(store, pid, mode, move |src| {
        let mut ops = Vec::new();
        src.scan(&ikey::partition_prefix(pid), &mut |k, v| {
            if bucket_of(k) == Some(bucket) && wanted.contains(&xxh3_64(k)) {
                ops.push(ReplOp {
                    ikey: k.to_vec(),
                    value: v.to_vec(),
                });
            }
            true
        })?;
        Ok(ops)
    })
    .await
    .map(|(r, _)| r)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::Duration;

    pub(crate) fn open(dir: &std::path::Path) -> Arc<Store> {
        let store = Store::open(&store::StoreConfig {
            data_dir: dir.to_string_lossy().into_owned(),
            node_id: 1,
            shard_threads: 2,
            sync_mode: ondadb::SyncMode::Interval,
        })
        .unwrap();
        store
            .views
            .set_config(marekvs_engine::store::read_view::ViewConfig {
                ae: true,
                ..Default::default()
            });
        store
    }

    pub(crate) fn key_in(pid: Pid, name: &[u8]) -> Vec<u8> {
        let mut key = ikey::string_key(name);
        key[..2].copy_from_slice(&pid.to_be_bytes());
        key
    }

    pub(crate) async fn put(store: &Arc<Store>, pid: Pid, name: Vec<u8>, value: Vec<u8>) {
        store
            .run(pid, move |ctx| {
                ctx.db
                    .put(&ctx.data, &key_in(pid, &name), &value, Duration::ZERO)
                    .unwrap();
            })
            .await;
    }

    /// Step 0a regression (plan 05): the generation used to be read off-shard
    /// before and after the digest job, and any commit in between failed the
    /// root. Under continuous writes every computation must still succeed,
    /// and the generation returned must be exactly the one the digests
    /// describe.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn digests_are_exact_for_their_generation_under_continuous_writes() {
        let dir = tempfile::tempdir().unwrap();
        let store = open(dir.path());
        const PID: Pid = 7;
        for i in 0..200u32 {
            put(&store, PID, format!("k{i}").into_bytes(), vec![1; 32]).await;
        }
        let stop = Arc::new(AtomicBool::new(false));
        let writer = {
            let (store, stop) = (store.clone(), stop.clone());
            tokio::spawn(async move {
                let mut i = 0u64;
                while !stop.load(Ordering::Relaxed) {
                    put(
                        &store,
                        PID,
                        format!("w{}", i % 500).into_bytes(),
                        i.to_be_bytes().to_vec(),
                    )
                    .await;
                    i += 1;
                    tokio::task::yield_now().await;
                }
                i
            })
        };
        let mut generations = Vec::new();
        let mut moved_during = 0;
        for _ in 0..50 {
            let before = store.partition_generation(PID);
            let (digests, generation) = bucket_digests_at_generation(&store, PID).await.unwrap();
            if store.partition_generation(PID) != before {
                moved_during += 1; // the old code failed exactly these rounds
            }
            // Exactness: if nothing committed since, a fresh scan agrees.
            let again = store
                .run(PID, move |ctx| {
                    if ctx.maintenance.generation(PID) != generation {
                        return None;
                    }
                    let mut d = vec![0u64; BUCKETS];
                    store::scan_prefix(ctx, &ikey::partition_prefix(PID), |k, v| {
                        fold_record(&mut d, k, v);
                        true
                    })
                    .unwrap();
                    Some(d)
                })
                .await;
            if let Some(again) = again {
                assert_eq!(again, digests);
            }
            assert_ne!(root_of(&digests), 0);
            generations.push(generation);
        }
        stop.store(true, Ordering::Relaxed);
        let writes = writer.await.unwrap();
        assert!(writes > 0);
        assert!(generations.windows(2).all(|w| w[0] <= w[1]));
        assert!(generations.first() < generations.last(), "writer never ran");
        // Not asserted (scheduling dependent), but reported: how many rounds
        // the old before/after comparison would have thrown away.
        eprintln!("rounds with a concurrent commit: {moved_during}/50");
    }

    fn in_pid(pid: Pid, mut key: Vec<u8>) -> Vec<u8> {
        key[..2].copy_from_slice(&pid.to_be_bytes());
        key
    }

    /// A partition with strings, hash fields and derived zset index records,
    /// written straight to storage (AE hashes stored bytes only).
    async fn fill(store: &Arc<Store>, pid: Pid, n: u64, seed: u64) {
        store
            .run(pid, move |ctx| {
                let mut x = seed;
                for i in 0..n {
                    x = x
                        .wrapping_mul(6364136223846793005)
                        .wrapping_add(1442695040888963407);
                    let key = match i % 3 {
                        0 => ikey::string_key(format!("s{x:x}").as_bytes()),
                        1 => ikey::hash_field_key(b"h", format!("f{x:x}").as_bytes()),
                        _ => ikey::zset_score_key(b"z", x, b"m"),
                    };
                    ctx.db
                        .put(
                            &ctx.data,
                            &in_pid(pid, key),
                            &x.to_be_bytes(),
                            Duration::ZERO,
                        )
                        .unwrap();
                }
            })
            .await;
    }

    async fn on_shard_digests(store: &Arc<Store>, pid: Pid) -> Vec<u64> {
        read_partition(store, pid, ReadMode::OnShard, move |src| {
            digests_of(src, pid)
        })
        .await
        .unwrap()
        .0
    }

    async fn on_shard_entries(store: &Arc<Store>, pid: Pid, bucket: u8) -> Vec<BucketEntry> {
        read_partition(store, pid, ReadMode::OnShard, move |src| {
            let mut out = Vec::new();
            src.scan(&ikey::partition_prefix(pid), &mut |k, v| {
                if bucket_of(k) == Some(bucket) {
                    out.push(bucket_entry(k, v));
                }
                true
            })?;
            Ok(out)
        })
        .await
        .unwrap()
        .0
    }

    fn ae_holds(store: &Store) -> u64 {
        store
            .views
            .metrics
            .hold_seconds
            .with_label_values(&["anti_entropy"])
            .get_sample_count()
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn view_digests_equal_on_shard_digests() {
        let dir = tempfile::tempdir().unwrap();
        let store = open(dir.path());
        for (pid, n) in [(3u16, 0u64), (5, 1), (9, 700)] {
            fill(&store, pid, n, pid as u64).await;
            let before = ae_holds(&store);
            let (view, _) = bucket_digests_at_generation(&store, pid).await.unwrap();
            assert_eq!(
                ae_holds(&store),
                before + 1,
                "pid {pid} was not read off-shard"
            );
            assert_eq!(view, on_shard_digests(&store, pid).await, "pid {pid}");
            assert_eq!(root_of(&view) == 0, n == 0);
        }
        // With views off the same function takes the on-shard path.
        store
            .views
            .set_config(marekvs_engine::store::read_view::ViewConfig {
                enabled: false,
                ae: true,
                ..Default::default()
            });
        let before = ae_holds(&store);
        let (d, _) = bucket_digests_at_generation(&store, 9).await.unwrap();
        assert_eq!(ae_holds(&store), before);
        assert_eq!(d, on_shard_digests(&store, 9).await);
        // The default: AE reads stay on the shard.
        store
            .views
            .set_config(marekvs_engine::store::read_view::ViewConfig::default());
        let (d, _) = bucket_digests_at_generation(&store, 9).await.unwrap();
        assert_eq!(ae_holds(&store), before);
        assert_eq!(d, on_shard_digests(&store, 9).await);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn digests_and_entries_agree_with_per_bucket_scans_in_both_modes() {
        let dir = tempfile::tempdir().unwrap();
        let store = open(dir.path());
        const PID: Pid = 11;
        fill(&store, PID, 900, 42).await;
        let ours = on_shard_digests(&store, PID).await;
        // The peer differs in a handful of buckets, one of them empty here.
        let mut theirs = ours.clone();
        let empty = (0..BUCKETS).find(|b| ours[*b] == 0);
        for b in [0usize, 17, 255] {
            theirs[b] ^= 0xdead_beef;
        }
        if let Some(b) = empty {
            theirs[b] = 1;
        }
        for buffer_max in [AE_ENTRY_BUFFER_MAX, 10] {
            let (digests, entries) = digests_and_entries(&store, PID, theirs.clone(), buffer_max)
                .await
                .unwrap();
            assert_eq!(digests, ours);
            let want: Vec<u8> = (0..BUCKETS)
                .filter(|b| ours[*b] != theirs[*b])
                .map(|b| b as u8)
                .collect();
            assert_eq!(entries.iter().map(|(b, _)| *b).collect::<Vec<_>>(), want);
            for (bucket, got) in entries {
                assert_eq!(
                    got,
                    on_shard_entries(&store, PID, bucket).await,
                    "bucket {bucket}"
                );
            }
        }
        // Nothing differs: nothing to send.
        let (_, entries) = digests_and_entries(&store, PID, ours.clone(), 10)
            .await
            .unwrap();
        assert!(entries.is_empty());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn cold_marked_partitions_are_read_on_shard() {
        let dir = tempfile::tempdir().unwrap();
        let store = open(dir.path());
        const PID: Pid = 13;
        fill(&store, PID, 50, 7).await;
        store
            .run(PID, |ctx| {
                ctx.db
                    .put(
                        &ctx.meta,
                        &crate::cold_marker_key(PID),
                        &1u64.to_be_bytes(),
                        Duration::ZERO,
                    )
                    .unwrap();
            })
            .await;
        let before = ae_holds(&store);
        let (d, _) = bucket_digests_at_generation(&store, PID).await.unwrap();
        assert_eq!(
            ae_holds(&store),
            before,
            "pinned a view on a cold partition"
        );
        assert_eq!(d, on_shard_digests(&store, PID).await);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn diff_and_records_by_hash_match_across_read_modes() {
        let dir = tempfile::tempdir().unwrap();
        let store = open(dir.path());
        const PID: Pid = 21;
        fill(&store, PID, 600, 3).await;
        let bucket = (0..=255u8)
            .max_by_key(|b| bucket_len(&store, PID, *b))
            .unwrap();
        let mine = on_shard_entries(&store, PID, bucket).await;
        assert!(mine.len() >= 2);
        // The peer lacks our first record and has one we lack.
        let mut theirs: Vec<BucketEntry> = mine[1..].to_vec();
        theirs.push((12345, 1, 1));
        let (push, want) = diff_bucket(&store, PID, bucket, &theirs).await.unwrap();
        assert_eq!(push.len(), 1);
        assert_eq!(xxh3_64(&push[0].ikey), mine[0].0);
        assert_eq!(want, vec![12345]);
        let hashes: Vec<u64> = mine.iter().map(|e| e.0).collect();
        let auto = records_by_hash(&store, PID, bucket, &hashes, ReadMode::Auto)
            .await
            .unwrap();
        let shard = records_by_hash(&store, PID, bucket, &hashes, ReadMode::OnShard)
            .await
            .unwrap();
        assert_eq!(auto.len(), mine.len());
        assert_eq!(
            auto.iter().map(|o| &o.ikey).collect::<Vec<_>>(),
            shard.iter().map(|o| &o.ikey).collect::<Vec<_>>()
        );
    }

    fn bucket_len(store: &Arc<Store>, pid: Pid, bucket: u8) -> usize {
        let mut n = 0;
        let view = marekvs_engine::store::read_view::ReadView::pin_unaligned(
            store,
            ViewPurpose::AntiEntropy,
        )
        .unwrap();
        view.scan_prefix(&ikey::partition_prefix(pid), |k, _| {
            n += usize::from(bucket_of(k) == Some(bucket));
            true
        })
        .unwrap();
        n
    }

    /// Review finding: a view revoked mid-scan must not fail the round; the
    /// read is retried on the shard.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_revoked_ae_view_falls_back_to_the_shard() {
        use std::sync::atomic::AtomicUsize;
        let dir = tempfile::tempdir().unwrap();
        let store = open(dir.path());
        const PID: Pid = 17;
        fill(&store, PID, 900, 5).await;
        let want = on_shard_digests(&store, PID).await;
        let calls = Arc::new(AtomicUsize::new(0));
        let (s2, c2) = (store.clone(), calls.clone());
        let (digests, _) = read_partition(&store, PID, ReadMode::Auto, move |src| {
            let first = c2.fetch_add(1, Ordering::SeqCst) == 0;
            let mut d = vec![0u64; BUCKETS];
            let mut n = 0;
            src.scan(&ikey::partition_prefix(PID), &mut |k, v| {
                n += 1;
                if first && n == 10 {
                    // The watchdog fires while the off-shard scan runs.
                    s2.views
                        .sweep(std::time::Instant::now() + Duration::from_secs(3600));
                }
                fold_record(&mut d, k, v);
                true
            })?;
            Ok(d)
        })
        .await
        .unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), 2, "no on-shard retry");
        assert_eq!(digests, want);
        assert_eq!(
            store
                .views
                .metrics
                .revoked_total
                .with_label_values(&["anti_entropy"])
                .get(),
            1
        );
    }
}
