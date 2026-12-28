//! Consumer groups across a real two-node cluster (gossip + mesh in one
//! process): commands sent to either node run on the stream's primary home,
//! so consumers attached to different nodes are never handed the same new
//! entry while both nodes are up.

use std::collections::HashSet;
use std::sync::Arc;
use std::time::{Duration, Instant};

use marekvs_cluster::{Cluster, ClusterConfig, NodePhase};
use marekvs_engine::store::{Store, StoreConfig};
use marekvs_engine::Engine;
use marekvs_repl::ReplEngine;
use tokio::net::TcpListener;

struct Node {
    _dir: tempfile::TempDir,
    engine: Arc<Engine>,
    repl: Arc<ReplEngine>,
}

fn free_udp() -> std::net::SocketAddr {
    std::net::UdpSocket::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
}

async fn start(node_id: u16, gossip: std::net::SocketAddr, seeds: Vec<String>) -> Node {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(&StoreConfig {
        data_dir: dir.path().to_string_lossy().into_owned(),
        node_id,
        shard_threads: 2,
        sync_mode: ondadb::SyncMode::Interval,
    })
    .unwrap();
    let engine = Engine::new(store.clone());
    let mesh = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let cluster = Cluster::spawn(ClusterConfig {
        node_id,
        cluster_name: "stream-groups".into(),
        gossip_listen: gossip,
        gossip_advertise: gossip,
        mesh_advertise: mesh.local_addr().unwrap(),
        resp_advertise: "127.0.0.1:1".parse().unwrap(),
        seeds,
        replicas_n: 2,
        gossip_interval: Duration::from_millis(100),
    })
    .await
    .unwrap();
    let repl = ReplEngine::start(store, engine.clone(), cluster.clone(), mesh, false).await;
    // The server's join sequence: hold Joining until the join gate opens (a
    // cold cohort waits out the settle window), then go Active.
    {
        let repl = repl.clone();
        tokio::spawn(async move {
            repl.wait_join_ready(None).await;
            cluster.set_phase(NodePhase::Active).await;
            repl.mark_join_complete().await;
        });
    }
    Node {
        _dir: dir,
        engine,
        repl,
    }
}

/// Run a command and return the RESP2 reply with `\r\n` as spaces.
async fn cmd(n: &Node, line: &str) -> String {
    let args: Vec<Vec<u8>> = line.split(' ').map(|s| s.as_bytes().to_vec()).collect();
    let out = n.engine.dispatch_data(false, args).await;
    String::from_utf8_lossy(&out)
        .replace("\r\n", " ")
        .trim_end()
        .to_string()
}

async fn wait_for(what: &str, secs: u64, mut ok: impl AsyncFnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(secs);
    while !ok().await {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// Entry ids in an XREADGROUP reply.
fn ids(reply: &str) -> Vec<String> {
    reply
        .split(' ')
        .filter(|t| t.ends_with("-0") && t.chars().next().is_some_and(|c| c.is_ascii_digit()))
        .map(str::to_string)
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn group_commands_are_served_by_the_primary_home() {
    let (g1, g2) = (free_udp(), free_udp());
    let a = start(1, g1, vec![g2.to_string()]).await;
    let b = start(2, g2, vec![g1.to_string()]).await;
    let both = [&a, &b];

    wait_for(
        "both nodes active and meshed with STREAM_GROUPS",
        60,
        async || {
            both.iter().all(|n| {
                let other = if n.repl.store.node_id == 1 { 2 } else { 1 };
                n.repl.cluster.phase() == NodePhase::Active
                    && n.repl.cluster.view().members.len() == 2
                    && n.repl
                        .cluster
                        .view()
                        .members
                        .iter()
                        .all(|m| m.phase == NodePhase::Active)
                    && n.repl
                        .mesh
                        .peer_features(other)
                        .is_some_and(|f| f & marekvs_proto::features::STREAM_GROUPS != 0)
            })
        },
    )
    .await;

    let key = "orders";
    let h1 = a
        .repl
        .cluster
        .h1(marekvs_core::pid_of(key.as_bytes()))
        .unwrap();
    let (home, other) = if h1 == 1 { (&a, &b) } else { (&b, &a) };
    assert_eq!(
        home.repl.cluster.h1(marekvs_core::pid_of(key.as_bytes())),
        Some(h1)
    );

    // Entries written on the non-home node replicate to the home.
    for i in 1..=30 {
        assert_eq!(
            cmd(other, &format!("XADD {key} {i}-0 f {i}")).await,
            format!("${} {i}-0", format!("{i}-0").len())
        );
    }
    wait_for("entries on the home", 10, async || {
        cmd(home, &format!("XLEN {key}")).await == ":30"
    })
    .await;

    // Created through the non-home node, the group exists on the home at once.
    assert_eq!(cmd(other, &format!("XGROUP CREATE {key} g 0")).await, "+OK");
    assert!(cmd(home, &format!("XINFO GROUPS {key}"))
        .await
        .starts_with("*1 "));

    // Many consumers on both nodes, concurrently: every entry goes to exactly
    // one of them.
    let mut tasks = Vec::new();
    for i in 0..12 {
        let n = if i % 2 == 0 {
            home.engine.clone()
        } else {
            other.engine.clone()
        };
        tasks.push(tokio::spawn(async move {
            let args: Vec<Vec<u8>> = format!("XREADGROUP GROUP g c{i} COUNT 3 STREAMS {key} >")
                .split(' ')
                .map(|s| s.as_bytes().to_vec())
                .collect();
            let out = n.dispatch_data(false, args).await;
            ids(&String::from_utf8_lossy(&out).replace("\r\n", " "))
        }));
    }
    let mut seen = Vec::new();
    for t in tasks {
        seen.extend(t.await.unwrap());
    }
    let unique: HashSet<&String> = seen.iter().collect();
    assert_eq!(
        unique.len(),
        seen.len(),
        "an entry was delivered twice: {seen:?}"
    );
    assert_eq!(seen.len(), 30, "12 × COUNT 3 covers all 30 entries");

    // The non-home node forwarded (CREATE + its 6 reads); the home served
    // them and forwarded nothing itself.
    let forwarded = |n: &Node| {
        n.engine
            .metrics
            .stream_group_forwards_total
            .with_label_values(&["ok"])
            .get()
    };
    assert_eq!(forwarded(other), 7);
    assert_eq!(forwarded(home), 0);
    assert_eq!(home.engine.metrics.stream_group_served_total.get(), 7);

    // Both nodes answer the same PEL (XPENDING runs on the home too).
    let p1 = cmd(home, &format!("XPENDING {key} g")).await;
    let p2 = cmd(other, &format!("XPENDING {key} g")).await;
    assert_eq!(p1, p2);
    assert!(p1.starts_with("*4 :30 $3 1-0 $4 30-0"), "{p1}");

    // XACK through either node.
    assert_eq!(cmd(other, &format!("XACK {key} g 1-0 2-0")).await, ":2");
    assert_eq!(cmd(home, &format!("XACK {key} g 2-0 3-0")).await, ":1");

    // A reader blocked on the non-home node is woken by an XADD on the home.
    let reader = {
        let e = other.engine.clone();
        tokio::spawn(async move {
            let args: Vec<Vec<u8>> = format!("XREADGROUP GROUP g late BLOCK 5000 STREAMS {key} >")
                .split(' ')
                .map(|s| s.as_bytes().to_vec())
                .collect();
            String::from_utf8_lossy(&e.dispatch_data(false, args).await).replace("\r\n", " ")
        })
    };
    tokio::time::sleep(Duration::from_millis(200)).await;
    cmd(home, &format!("XADD {key} 31-0 f 31")).await;
    let woke = reader.await.unwrap();
    assert_eq!(ids(&woke), vec!["31-0".to_string()], "{woke}");

    // The group records replicate to the other home replica too.
    wait_for("group state on the second replica", 10, async || {
        let s = other.repl.store.clone();
        let k = key.as_bytes().to_vec();
        s.run_key(&k.clone(), move |ctx| {
            let mut pel = 0;
            marekvs_engine::store::scan_prefix(
                ctx,
                &marekvs_core::ikey::stream_group_sub_prefix(
                    &k,
                    marekvs_core::ikey::SG_PEL,
                    b"g",
                    None,
                ),
                |_, v| {
                    pel +=
                        usize::from(!marekvs_core::Envelope::decode(v).unwrap().0.is_tombstone());
                    true
                },
            )
            .unwrap();
            pel == 28
        })
        .await
    })
    .await;
}
