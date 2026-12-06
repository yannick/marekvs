//! Nodes with different `MAREKVS_COMPRESSION` layouts agree on Merkle roots.
//!
//! The codec is a property of a node's own files. Replication, anti-entropy
//! and bootstrap exchange logical records, and the AE digests fold logical
//! keys and values, so two replicas holding the same records under `lz4` and
//! under `zstd` (or `graduated`, whose L0 is raw) must report identical
//! bucket digests and roots, before and after a flush.

use std::sync::Arc;

use marekvs_core::envelope::{Envelope, RecordType};
use marekvs_core::{ikey, pid_of};
use marekvs_engine::store::{put_raw, Store, StoreConfig};
use marekvs_repl::ae::{bucket_digests, root_of};

fn open(dir: &tempfile::TempDir, layout: &str) -> Arc<Store> {
    // The only test in this binary, so setting the process environment is safe.
    std::env::set_var("MAREKVS_COMPRESSION", layout);
    let s = Store::open(&StoreConfig {
        data_dir: dir.path().to_string_lossy().into_owned(),
        node_id: 1,
        shard_threads: 2,
        sync_mode: ondadb::SyncMode::Interval,
    })
    .unwrap();
    std::env::remove_var("MAREKVS_COMPRESSION");
    s
}

/// The same records, with the same HLCs, as replication would deliver them.
async fn load(store: &Arc<Store>) {
    for i in 0..400u64 {
        let user = format!("user:{i:05}");
        let pid = pid_of(user.as_bytes());
        // Both klog-sized and vlog-sized (>= 512 B) values.
        let len = if i % 4 == 0 { 2_000 } else { 120 };
        let payload: Vec<u8> = format!("{{\"id\":{i},\"name\":\"{user}\"}} ")
            .bytes()
            .cycle()
            .take(len)
            .collect();
        let v = Envelope::new(RecordType::String, (1 << 40) + i, 7).encode_with(&payload);
        let k = ikey::string_key(user.as_bytes());
        store.run(pid, move |ctx| put_raw(ctx, &k, &v)).await;
    }
}

async fn roots(store: &Arc<Store>) -> Vec<(ikey::Pid, u64)> {
    let mut pids: Vec<_> = (0..400u64)
        .map(|i| pid_of(format!("user:{i:05}").as_bytes()))
        .collect();
    pids.sort_unstable();
    pids.dedup();
    let mut out = Vec::new();
    for pid in pids {
        let d = bucket_digests(store, pid).await.unwrap();
        out.push((pid, root_of(&d)));
    }
    out
}

fn flush(store: &Arc<Store>) {
    store.db.flush_memtable(&store.data).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn different_layouts_have_identical_roots() {
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let stores: Vec<_> = ["lz4", "zstd", "graduated"]
        .iter()
        .zip(&dirs)
        .map(|(layout, dir)| open(dir, layout))
        .collect();
    for s in &stores {
        load(s).await;
    }
    let base = roots(&stores[0]).await;
    assert!(
        base.iter().all(|(_, r)| *r != 0),
        "every partition has data"
    );
    for s in &stores[1..] {
        assert_eq!(roots(s).await, base, "memtable");
    }
    for s in &stores {
        flush(s);
    }
    for s in &stores {
        assert_eq!(roots(s).await, base, "after flush");
    }
}
