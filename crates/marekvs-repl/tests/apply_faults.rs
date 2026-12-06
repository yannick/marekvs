//! Replicated applies and storage faults (plan 10, review of #28).
//!
//! `apply_op_from` runs in a fault scope of its own and reports whether the
//! record landed. The read-through fetch grants a lease only when every
//! fetched record applied: a lease over a record a fault left unapplied
//! would serve (and let read-modify-writes overwrite) the stale local copy.

use std::sync::Arc;
use std::time::Duration;

use marekvs_cluster::{Cluster, ClusterConfig};
use marekvs_core::envelope::{Envelope, RecordType};
use marekvs_core::ikey;
use marekvs_engine::store::{self, fault, Store, StoreConfig};
use marekvs_engine::Engine;
use marekvs_proto::ReplOp;
use marekvs_repl::ReplEngine;

async fn standalone() -> (tempfile::TempDir, Arc<Store>, Arc<ReplEngine>) {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(&StoreConfig {
        data_dir: dir.path().to_string_lossy().into_owned(),
        node_id: 1,
        shard_threads: 2,
        sync_mode: ondadb::SyncMode::Interval,
    })
    .unwrap();
    let engine = Engine::new(store.clone());
    let gossip = std::net::UdpSocket::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap();
    let mesh = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mesh_addr = mesh.local_addr().unwrap();
    let cluster = Cluster::spawn(ClusterConfig {
        node_id: 1,
        cluster_name: "apply-faults".into(),
        gossip_listen: gossip,
        gossip_advertise: gossip,
        mesh_advertise: mesh_addr,
        resp_advertise: "127.0.0.1:1".parse().unwrap(),
        seeds: Vec::new(),
        replicas_n: 1,
        gossip_interval: Duration::from_millis(200),
    })
    .await
    .unwrap();
    let repl = ReplEngine::start(store.clone(), engine, cluster, mesh, true).await;
    (dir, store, repl)
}

fn op(user: &[u8], hlc: u64, v: &[u8]) -> ReplOp {
    ReplOp {
        ikey: ikey::string_key(user),
        value: Envelope::new(RecordType::String, hlc, 2).encode_with(v),
    }
}

async fn local(store: &Arc<Store>, user: &[u8]) -> Option<Vec<u8>> {
    let k = ikey::string_key(user);
    store
        .run_key(user, move |ctx| store::try_get_raw(ctx, &k).unwrap())
        .await
}

#[tokio::test]
async fn apply_reports_faults_and_ignores_the_commands() {
    let (_d, store, repl) = standalone().await;

    // A command that has already faulted (e.g. on an earlier prefetch) does
    // not fence a replicated apply: the apply is not built on its reads.
    let (applied, cmd_fault) = fault::scoped(async {
        fault::report(Some("earlier fault".into()));
        repl.apply_op_from(op(b"af:ok", 10, b"v"), Some(2)).await
    })
    .await;
    assert!(applied);
    assert!(cmd_fault.is_some());
    assert!(local(&store, b"af:ok").await.is_some());

    // An apply whose own read faults returns false, writes nothing, and
    // fails the command it runs in.
    store.faults.fail_reads_matching(b"af:bad");
    let (applied, cmd_fault) =
        fault::scoped(repl.apply_op_from(op(b"af:bad", 10, b"v"), Some(2))).await;
    store.faults.clear();
    assert!(!applied);
    assert!(cmd_fault.is_some(), "the fault must reach the command");
    assert_eq!(local(&store, b"af:bad").await, None);
}
