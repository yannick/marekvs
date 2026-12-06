//! Merkle anti-entropy over partitions (design/05 §Layer 2).
//!
//! 256 buckets per partition: `bucket = xxh3(ikey) & 0xFF`. A bucket digest
//! is the XOR-fold of `xxh3(ikey ‖ hlc_be)` over its records — commutative,
//! so it needs no sorting and updates incrementally. The root hashes the 256
//! digests. Only stored bytes matter: version equality ⇒ value equality
//! (envelopes are stamped once at the origin). The local-only zset score
//! index (tag 'Z') is excluded.

use std::sync::Arc;

use marekvs_core::envelope::Envelope;
use marekvs_core::ikey::{self, Pid};
use marekvs_engine::store::{self, ScanIncomplete, Store};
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
    if matches!(ikey::parse(k), Some(p) if p.tag == b'Z') {
        return;
    }
    let bucket = (xxh3_64(k) & 0xFF) as usize;
    digests[bucket] ^= entry_hash(k, record_hlc(v), record_vhash(v));
}

/// XOR-fold digests of all 256 buckets of a partition.
pub async fn bucket_digests(store: &Arc<Store>, pid: Pid) -> AeResult<Vec<u64>> {
    bucket_digests_at_generation(store, pid)
        .await
        .map(|(digests, _)| digests)
}

/// [`bucket_digests`], together with the partition generation read in the
/// same shard job, before the scan. The commit hook bumps the generation on
/// this shard thread, so no commit to `pid` can land between the read and the
/// scan: the digests are exactly the partition at that generation.
pub async fn bucket_digests_at_generation(
    store: &Arc<Store>,
    pid: Pid,
) -> AeResult<(Vec<u64>, u64)> {
    store
        .run(pid, move |ctx| {
            let generation = ctx.maintenance.generation(pid);
            let mut digests = vec![0u64; BUCKETS];
            store::scan_prefix(ctx, &ikey::partition_prefix(pid), |k, v| {
                fold_record(&mut digests, k, v);
                true
            })?;
            Ok((digests, generation))
        })
        .await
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

pub async fn partition_root(store: &Arc<Store>, pid: Pid) -> AeResult<u64> {
    Ok(root_of(&bucket_digests(store, pid).await?))
}

/// (ikey_hash, hlc, value_hash) for every record in one bucket.
pub async fn bucket_entries(
    store: &Arc<Store>,
    pid: Pid,
    bucket: u8,
) -> AeResult<Vec<(u64, u64, u64)>> {
    store
        .run(pid, move |ctx| {
            let mut entries = Vec::new();
            store::scan_prefix(ctx, &ikey::partition_prefix(pid), |k, v| {
                if matches!(ikey::parse(k), Some(p) if p.tag == b'Z') {
                    return true;
                }
                if (xxh3_64(k) & 0xFF) as u8 == bucket {
                    entries.push((xxh3_64(k), record_hlc(v), record_vhash(v)));
                }
                true
            })?;
            Ok(entries)
        })
        .await
}

/// Compare a peer's bucket entries against ours.
/// Returns (records to push to the peer, ikey-hashes we want from the peer).
pub async fn diff_bucket(
    store: &Arc<Store>,
    pid: Pid,
    bucket: u8,
    theirs: &[(u64, u64, u64)],
) -> AeResult<(Vec<ReplOp>, Vec<u64>)> {
    let theirs: std::collections::HashMap<u64, (u64, u64)> = theirs
        .iter()
        .map(|(h, hlc, vh)| (*h, (*hlc, *vh)))
        .collect();
    store
        .run(pid, move |ctx| {
            let mut push = Vec::new();
            let mut mine = std::collections::HashMap::new();
            store::scan_prefix(ctx, &ikey::partition_prefix(pid), |k, v| {
                if matches!(ikey::parse(k), Some(p) if p.tag == b'Z') {
                    return true;
                }
                if (xxh3_64(k) & 0xFF) as u8 != bucket {
                    return true;
                }
                let h = xxh3_64(k);
                let hlc = record_hlc(v);
                let vh = record_vhash(v);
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
}

/// Full records whose xxh3(ikey) is in `hashes` (RequestKeys handler).
pub async fn records_by_hash(
    store: &Arc<Store>,
    pid: Pid,
    bucket: u8,
    hashes: &[u64],
) -> AeResult<Vec<ReplOp>> {
    let wanted: std::collections::HashSet<u64> = hashes.iter().copied().collect();
    store
        .run(pid, move |ctx| {
            let mut ops = Vec::new();
            store::scan_prefix(ctx, &ikey::partition_prefix(pid), |k, v| {
                if matches!(ikey::parse(k), Some(p) if p.tag == b'Z') {
                    return true;
                }
                if (xxh3_64(k) & 0xFF) as u8 == bucket && wanted.contains(&xxh3_64(k)) {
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
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::Duration;

    pub(crate) fn open(dir: &std::path::Path) -> Arc<Store> {
        Store::open(&store::StoreConfig {
            data_dir: dir.to_string_lossy().into_owned(),
            node_id: 1,
            shard_threads: 2,
            sync_mode: ondadb::SyncMode::Interval,
        })
        .unwrap()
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
}
