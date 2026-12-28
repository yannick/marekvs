//! Multi-node tests on loopback: real gossip and a real mesh in one process.
//! Their own test binary, so their three-node clusters do not load the
//! timing-sensitive unit tests of the library.
//!
//! - crash-repair delay (docs/membership.md "Crash handling");
//! - the replication sender's linger (an ignored benchmark: run with
//!   `cargo test -p marekvs-repl --release --test cluster_repair -- --ignored --nocapture`).

use std::sync::Arc;
use std::time::{Duration, Instant};

use marekvs_cluster::NodePhase;
use marekvs_core::envelope::{Envelope, RecordType};
use marekvs_core::ikey::{self, Pid};
use marekvs_core::NodeId;
use marekvs_engine::store::{self, Store};
use marekvs_engine::{Engine, ReadThrough};
use marekvs_proto::ReplOp;
use marekvs_repl::{ReplEngine, AE_ROUND};
use tokio::net::TcpListener;

struct Node {
    _dir: tempfile::TempDir,
    repl: Arc<ReplEngine>,
    gossip: std::net::SocketAddr,
}

fn free_udp() -> std::net::SocketAddr {
    std::net::UdpSocket::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
}

async fn node(id: NodeId, n: usize, seeds: Vec<String>, cluster: &str) -> Node {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(&store::StoreConfig {
        data_dir: dir.path().to_string_lossy().into_owned(),
        node_id: id,
        shard_threads: 2,
        sync_mode: ondadb::SyncMode::Interval,
    })
    .unwrap();
    let engine = Engine::new(store.clone());
    let gossip = free_udp();
    let mesh = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mesh_addr = mesh.local_addr().unwrap();
    let cluster = marekvs_cluster::Cluster::spawn(marekvs_cluster::ClusterConfig {
        node_id: id,
        cluster_name: cluster.into(),
        gossip_listen: gossip,
        gossip_advertise: gossip,
        mesh_advertise: mesh_addr,
        resp_advertise: "127.0.0.1:1".parse().unwrap(),
        seeds,
        replicas_n: n,
        gossip_interval: Duration::from_millis(100),
    })
    .await
    .unwrap();
    let repl = ReplEngine::start(store, engine, cluster, mesh, false).await;
    Node {
        _dir: dir,
        repl,
        gossip,
    }
}

/// `count` nodes with ids 1..=count, all Active once every node sees
/// every other one Active.
async fn cluster(count: u16, n: usize, name: &str) -> Vec<Node> {
    let first = node(1, n, Vec::new(), name).await;
    let seed = vec![first.gossip.to_string()];
    let mut nodes = vec![first];
    for id in 2..=count {
        nodes.push(node(id, n, seed.clone(), name).await);
    }
    for nd in &nodes {
        nd.repl.cluster.set_phase(NodePhase::Active).await;
        nd.repl.mark_join_complete().await;
    }
    wait_until(
        Duration::from_secs(30),
        "all members Active everywhere",
        || {
            nodes.iter().all(|nd| {
                let v = nd.repl.cluster.view();
                v.members.len() == count as usize
                    && v.members.iter().all(|m| m.phase == NodePhase::Active)
            })
        },
    )
    .await;
    // Mesh dials follow the view watcher, whose first passes walk every
    // partition (slow in debug builds).
    wait_until(Duration::from_secs(120), "full mesh", || {
        nodes
            .iter()
            .all(|nd| nd.repl.mesh.connected_peers().len() == count as usize - 1)
    })
    .await;
    nodes
}

async fn wait_until(limit: Duration, what: &str, mut f: impl FnMut() -> bool) {
    let deadline = Instant::now() + limit;
    while !f() {
        assert!(Instant::now() < deadline, "timed out waiting for: {what}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

fn key_in(pid: Pid, name: &[u8]) -> Vec<u8> {
    let mut k = ikey::string_key(name);
    k[..2].copy_from_slice(&pid.to_be_bytes());
    k
}

/// A user key whose own partition is `pid` (so reads route to it).
fn user_key_in(pid: Pid, prefix: &str) -> Vec<u8> {
    (0u32..)
        .map(|i| format!("{prefix}{i}").into_bytes())
        .find(|k| marekvs_core::pid_of(k) == pid)
        .unwrap()
}

fn record(pid: Pid, name: &[u8]) -> ReplOp {
    ReplOp {
        ikey: key_in(pid, name),
        value: Envelope::new(RecordType::String, 10 << 16, 3).encode_with(b"value"),
    }
}

async fn has(repl: &ReplEngine, ikey: Vec<u8>) -> bool {
    let pid = ikey::parse(&ikey).unwrap().pid;
    repl.store
        .run(pid, move |ctx| store::get_raw(ctx, &ikey).is_some())
        .await
}

/// A pid owned by {2, 3} among {1, 2, 3}: node 1 gains it when 3 drops
/// out of placement (N = 2).
fn pid_gained_by_1(skip: usize) -> Pid {
    let all: Vec<_> = [1, 2, 3]
        .iter()
        .map(|n| marekvs_cluster::Candidate::new(*n, true))
        .collect();
    (0..marekvs_core::PARTITIONS)
        .filter(|p| {
            let o = marekvs_cluster::owners_for(&all, *p, 2);
            o.contains(&2) && o.contains(&3)
        })
        .nth(skip)
        .unwrap()
}

fn delay(repl: &ReplEngine, ms: u64) {
    repl.set_repair_delay(Duration::from_millis(ms), Duration::ZERO);
}

/// Node 3 restarts (back as Joining): node 1 gains its partitions but
/// neither streams nor exchanges them; it reads through the survivor.
/// Node 3 turning Active again cancels the delay with nothing copied.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn gained_partitions_wait_and_a_quick_return_cancels_the_repair() {
    let nodes = cluster(3, 2, "repair-delay-cancel").await;
    for nd in &nodes {
        delay(&nd.repl, 60_000);
    }
    let (n1, n2, n3) = (&nodes[0].repl, &nodes[1].repl, &nodes[2].repl);
    let p = pid_gained_by_1(0);
    let q = pid_gained_by_1(1);
    assert!(!n1.cluster.is_home(p));
    let read_me = user_key_in(p, "read-me");
    let mut fetched = record(p, b"");
    fetched.ikey = ikey::string_key(&read_me);
    assert!(n2.apply_op_from(fetched.clone(), Some(3)).await);
    assert!(n2.apply_op_from(record(q, b"untouched"), Some(3)).await);

    n3.cluster.set_phase(NodePhase::Joining).await;
    wait_until(Duration::from_secs(90), "node 1 owns p", || {
        n1.cluster.is_home(p) && n1.repair_state(p).0
    })
    .await;
    assert!(n1.repair_state(p).1 && n1.repair_state(q).1);
    wait_until(
        Duration::from_secs(90),
        "survivor knows node 1 is delaying",
        || n2.peer_repair_delayed(p, 1),
    )
    .await;

    // A read on node 1 goes to the survivor and caches the key.
    assert!(!has(n1, fetched.ikey.clone()).await);
    assert!(n1.fetch(&read_me).await, "read-through to the survivor");
    assert!(has(n1, fetched.ikey.clone()).await);
    // Nothing repaired q: no stream, no exchange (AE rounds are 5-7 s).
    tokio::time::sleep(AE_ROUND + Duration::from_secs(3)).await;
    assert!(!has(n1, key_in(q, b"untouched")).await);
    assert!(n1.repair_state(q).0);

    n3.cluster.set_phase(NodePhase::Active).await;
    wait_until(Duration::from_secs(90), "delay cancelled on node 1", || {
        !n1.repair_state(p).0 && !n1.repair_state(q).1
    })
    .await;
    assert!(!n1.cluster.is_home(p));
    let m = &n1.engine.metrics.repair_delay_partitions_total;
    assert!(m.with_label_values(&["cancelled"]).get() > 0);
    assert_eq!(m.with_label_values(&["released"]).get(), 0);
    assert!(!has(n1, key_in(q, b"untouched")).await);
}

/// When the lost owner stays away, the delay ends and the gained empty
/// partition is streamed from the survivor; reads stay read-through
/// until the stream completes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn gained_partitions_are_repaired_after_the_delay() {
    let nodes = cluster(3, 2, "repair-delay-release").await;
    for nd in &nodes {
        delay(&nd.repl, 2_000);
    }
    let (n1, n2, n3) = (&nodes[0].repl, &nodes[1].repl, &nodes[2].repl);
    let q = pid_gained_by_1(0);
    for i in 0..50u32 {
        let name = format!("k{i}");
        assert!(n2.apply_op_from(record(q, name.as_bytes()), Some(3)).await);
    }

    n3.cluster.set_phase(NodePhase::Joining).await;
    wait_until(Duration::from_secs(90), "node 1 delays q", || {
        n1.repair_state(q).0
    })
    .await;
    let gained_at = Instant::now();
    wait_until(Duration::from_secs(90), "q repaired on node 1", || {
        !n1.repair_state(q).1
    })
    .await;
    assert!(
        gained_at.elapsed() >= Duration::from_millis(1_500),
        "repaired before the delay: {:?}",
        gained_at.elapsed()
    );
    for i in 0..50u32 {
        assert!(has(n1, key_in(q, format!("k{i}").as_bytes())).await);
    }
    let m = &n1.engine.metrics.repair_delay_partitions_total;
    assert!(m.with_label_values(&["released"]).get() > 0);
    assert!(n1.engine.metrics.bootstraps_completed_total.get() > 0);
}

/// Writes committed on node 1 for a partition it shares with node 2,
/// one per commit. Returns (frames sent, ops sent).
async fn burst(from: &ReplEngine, pid: Pid, tag: &str, count: u32) -> (u64, u64) {
    let m = &from.engine.metrics;
    let (b0, o0) = (m.repl_batches_sent_total.get(), m.repl_ops_sent_total.get());
    // Concurrent writers, one record per commit: the shape the linger
    // is for (many small commits faster than one frame each).
    const WRITERS: u32 = 16;
    let mut tasks = Vec::new();
    for w in 0..WRITERS {
        let store = from.store.clone();
        let tag = tag.to_string();
        tasks.push(tokio::spawn(async move {
            for i in (w..count).step_by(WRITERS as usize) {
                let k = key_in(pid, format!("{tag}{i}").as_bytes());
                store
                    .run(pid, move |ctx| {
                        let v = store::new_lww(ctx, RecordType::String, b"x", 0);
                        store::put_raw(ctx, &k, &v);
                    })
                    .await;
            }
        }));
    }
    for t in tasks {
        t.await.unwrap();
    }
    wait_until(Duration::from_secs(90), "burst shipped", || {
        from.pending_backlog() == 0
    })
    .await;
    (
        m.repl_batches_sent_total.get() - b0,
        m.repl_ops_sent_total.get() - o0,
    )
}

/// Delivery latency of single writes, one at a time (µs, sorted).
async fn single_write_latencies(
    from: &ReplEngine,
    to: &ReplEngine,
    pid: Pid,
    tag: &str,
) -> Vec<u128> {
    let mut out = Vec::new();
    for i in 0..100u32 {
        let k = key_in(pid, format!("{tag}{i}").as_bytes());
        let kk = k.clone();
        let t = Instant::now();
        from.store
            .run(pid, move |ctx| {
                let v = store::new_lww(ctx, RecordType::String, b"x", 0);
                store::put_raw(ctx, &kk, &v);
            })
            .await;
        loop {
            if has(to, k.clone()).await {
                break;
            }
            assert!(t.elapsed() < Duration::from_secs(5), "write never arrived");
            tokio::task::yield_now().await;
        }
        out.push(t.elapsed().as_micros());
    }
    out.sort_unstable();
    out
}

/// The linger fills frames under load and costs a single write at most
/// the linger. A timing benchmark: run it in release,
/// `cargo test -p marekvs-repl --release linger_batches -- --ignored --nocapture`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "timing benchmark; run with --release --ignored"]
async fn linger_batches_bursts_and_bounds_single_write_latency() {
    let nodes = cluster(2, 2, "repl-linger").await;
    let (n1, n2) = (&nodes[0].repl, &nodes[1].repl);
    const PID: Pid = 9;
    wait_until(Duration::from_secs(10), "peers connected", || {
        !n1.mesh.connected_peers().is_empty()
    })
    .await;
    // Warm up the flow (the first pump starts the cursor at the head).
    let _ = burst(n1, PID, "warm", 10).await;

    let mut report = Vec::new();
    for linger_us in [0u64, 2000] {
        n1.set_repl_linger(Duration::from_micros(linger_us));
        let lat = single_write_latencies(n1, n2, PID, &format!("s{linger_us}-")).await;
        let (frames, ops) = burst(n1, PID, &format!("b{linger_us}-"), 5_000).await;
        let p50 = lat[lat.len() / 2];
        let p99 = lat[lat.len() * 99 / 100];
        println!(
            "linger={linger_us}us single-write p50={p50}us p99={p99}us | \
             burst: {ops} ops in {frames} frames ({:.1} ops/frame)",
            ops as f64 / frames.max(1) as f64
        );
        report.push((linger_us, p50, frames, ops));
    }
    let (_, p50_off, frames_off, _) = report[0];
    let (_, p50_on, frames_on, ops_on) = report[1];
    // The linger ends at its deadline: a lone write pays at most ~2 ms
    // more (generous slack for a loaded CI host).
    assert!(
        p50_on <= p50_off + 2_000 + 3_000,
        "single-write p50 {p50_on}us vs {p50_off}us without linger"
    );
    assert!(ops_on >= 5_000);
    assert!(
        frames_on < frames_off,
        "linger should cut frames: {frames_on} vs {frames_off}"
    );
}
