//! MOVED redirects for self-identified Redis Cluster clients (design/15).
//!
//! The placement view is faked: this node owns the even pids, and every odd
//! pid is mastered by a node at `10.0.0.2:7000`.

use std::net::SocketAddr;
use std::sync::Arc;

use marekvs_core::{pid_of, slot_of};
use marekvs_engine::store::{Store, StoreConfig};
use marekvs_engine::{Engine, Session, Topology, TopologyNode};
use marekvs_resp::ReplyBuf;
use ondadb::SyncMode;

const MASTER: &str = "10.0.0.2:7000";

fn engine_with(route_to: Option<SocketAddr>) -> (tempfile::TempDir, Arc<Engine>) {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(&StoreConfig {
        data_dir: dir.path().to_string_lossy().into_owned(),
        node_id: 1,
        shard_threads: 2,
        sync_mode: SyncMode::Interval,
    })
    .unwrap();
    let e = Engine::new(store);
    e.set_cluster_topology(Arc::new(|| Topology {
        self_id: 1,
        epoch: 1,
        nodes: vec![TopologyNode {
            id: 1,
            resp_addr: Some("10.0.0.1:7000".parse().unwrap()),
            gossip_port: 7946,
            generation: 1,
            state: "active".into(),
        }],
        pid_owners: vec![vec![1]; marekvs_core::PARTITIONS as usize],
    }));
    if let Some(addr) = route_to {
        e.set_cluster_route(Arc::new(move |pid| (pid % 2 == 1).then_some(addr)));
    }
    (dir, e)
}

fn engine() -> (tempfile::TempDir, Arc<Engine>) {
    engine_with(Some(MASTER.parse().unwrap()))
}

fn session() -> Session {
    let (tx, _rx) = tokio::sync::mpsc::unbounded_channel();
    // The receiver is dropped: no test here subscribes.
    Session::new(1, tx)
}

/// Run one command through the top-level dispatcher (the path a client
/// connection uses) and return the raw RESP reply.
async fn run(e: &Arc<Engine>, s: &mut Session, args: &[&str]) -> String {
    let mut out = ReplyBuf::new(false);
    let argv = args.iter().map(|a| a.as_bytes().to_vec()).collect();
    e.dispatch(s, argv, &mut out).await;
    String::from_utf8_lossy(&out.take()).into_owned()
}

/// A key whose pid this node owns (`even`) or does not own.
fn key(even: bool, prefix: &str) -> String {
    (0..)
        .map(|i| format!("{prefix}{i}"))
        .find(|k| pid_of(k.as_bytes()).is_multiple_of(2) == even)
        .unwrap()
}

fn moved(k: &str) -> String {
    format!("-MOVED {} {MASTER}\r\n", slot_of(k.as_bytes()))
}

#[tokio::test]
async fn plain_clients_are_never_redirected() {
    let (_d, e) = engine();
    let mut s = session();
    let far = key(false, "far");
    assert_eq!(run(&e, &mut s, &["SET", &far, "v"]).await, "+OK\r\n");
    assert_eq!(run(&e, &mut s, &["GET", &far]).await, "$1\r\nv\r\n");
    // Monitoring reads of the topology do not mark the connection.
    run(&e, &mut s, &["CLUSTER", "MEMBERS"]).await;
    run(&e, &mut s, &["CLUSTER", "PARTITIONS"]).await;
    run(&e, &mut s, &["CLUSTER", "INFO"]).await;
    run(&e, &mut s, &["CLUSTER", "MYID"]).await;
    run(&e, &mut s, &["CLUSTER", "KEYSLOT", &far]).await;
    assert_eq!(run(&e, &mut s, &["GET", &far]).await, "$1\r\nv\r\n");
    assert!(!s.cluster_client);
}

#[tokio::test]
async fn slot_map_requests_and_cluster_verbs_mark_the_connection() {
    let (_d, e) = engine();
    let far = key(false, "far");
    for cmd in [
        &["CLUSTER", "SLOTS"][..],
        &["CLUSTER", "SHARDS"],
        &["CLUSTER", "NODES"],
        &["cluster", "slots"],
    ] {
        let mut s = session();
        run(&e, &mut s, cmd).await;
        assert_eq!(
            run(&e, &mut s, &["GET", &far]).await,
            moved(&far),
            "{cmd:?}"
        );
    }
    for verb in ["READONLY", "READWRITE", "ASKING", "readonly"] {
        let mut s = session();
        assert_eq!(run(&e, &mut s, &[verb]).await, "+OK\r\n", "{verb}");
        assert_eq!(run(&e, &mut s, &["GET", &far]).await, moved(&far), "{verb}");
    }
}

#[tokio::test]
async fn owned_keys_are_served_and_others_moved() {
    let (_d, e) = engine();
    let mut s = session();
    run(&e, &mut s, &["CLUSTER", "SLOTS"]).await;
    let near = key(true, "near");
    let far = key(false, "far");
    assert_eq!(run(&e, &mut s, &["SET", &near, "v"]).await, "+OK\r\n");
    assert_eq!(run(&e, &mut s, &["GET", &near]).await, "$1\r\nv\r\n");
    assert_eq!(run(&e, &mut s, &["SET", &far, "v"]).await, moved(&far));
    assert_eq!(
        run(&e, &mut s, &["HSET", &far, "f", "v"]).await,
        moved(&far)
    );
    assert_eq!(run(&e, &mut s, &["BLPOP", &far, "0"]).await, moved(&far));
    // A malformed command gets its own error, not a redirect.
    assert!(run(&e, &mut s, &["SET", &far])
        .await
        .starts_with("-ERR wrong number"));
    assert!(run(&e, &mut s, &["GET", &far, "x"])
        .await
        .starts_with("-ERR wrong number"));
    // Nothing was written by the redirected SET.
    let mut plain = session();
    assert_eq!(run(&e, &mut plain, &["EXISTS", &far]).await, ":0\r\n");
}

#[tokio::test]
async fn multi_key_commands_follow_the_slot_rule() {
    let (_d, e) = engine();
    let mut s = session();
    run(&e, &mut s, &["CLUSTER", "SLOTS"]).await;
    // Hash tags put several keys in one slot: redirected as a unit.
    let tag = key(false, "tag");
    let (a, b) = (format!("{{{tag}}}:a"), format!("{{{tag}}}:b"));
    assert_eq!(slot_of(a.as_bytes()), slot_of(b.as_bytes()));
    assert_eq!(run(&e, &mut s, &["MGET", &a, &b]).await, moved(&a));
    assert_eq!(
        run(&e, &mut s, &["MSET", &a, "1", &b, "2"]).await,
        moved(&a)
    );
    // Keys in different slots are served here (no CROSSSLOT), even when
    // none of them is owned: no single node a client could be sent to.
    let far1 = key(false, "x");
    let far2 = (0..)
        .map(|i| format!("y{i}"))
        .find(|k| {
            pid_of(k.as_bytes()) % 2 == 1 && slot_of(k.as_bytes()) != slot_of(far1.as_bytes())
        })
        .unwrap();
    assert_eq!(
        run(&e, &mut s, &["MSET", &far1, "1", &far2, "2"]).await,
        "+OK\r\n"
    );
    assert_eq!(
        run(&e, &mut s, &["MGET", &far1, &far2]).await,
        "*2\r\n$1\r\n1\r\n$1\r\n2\r\n"
    );
}

#[tokio::test]
async fn keyless_commands_transactions_and_scripts_are_served() {
    let (_d, e) = engine();
    let mut s = session();
    run(&e, &mut s, &["CLUSTER", "SLOTS"]).await;
    let far = key(false, "far");
    assert_eq!(run(&e, &mut s, &["PING"]).await, "+PONG\r\n");
    assert_eq!(run(&e, &mut s, &["DBSIZE"]).await, ":0\r\n");
    assert_eq!(run(&e, &mut s, &["PUBLISH", &far, "m"]).await, ":0\r\n");
    assert!(run(&e, &mut s, &["SCAN", "0"]).await.starts_with("*2\r\n"));

    // MULTI/EXEC: queued commands are neither redirected at queue time nor
    // when EXEC runs them.
    assert_eq!(run(&e, &mut s, &["MULTI"]).await, "+OK\r\n");
    assert_eq!(run(&e, &mut s, &["SET", &far, "tx"]).await, "+QUEUED\r\n");
    assert_eq!(run(&e, &mut s, &["GET", &far]).await, "+QUEUED\r\n");
    assert_eq!(
        run(&e, &mut s, &["EXEC"]).await,
        "*2\r\n+OK\r\n$2\r\ntx\r\n"
    );

    // A script is routed by its declared keys like any keyed command...
    let script = "return redis.call('GET', KEYS[1])";
    assert_eq!(
        run(&e, &mut s, &["EVAL", script, "1", &far]).await,
        moved(&far)
    );
    // ...but what it calls inside is never redirected: two declared keys in
    // different slots (scripts need one partition, so: the same pid) keep
    // the script here, and its calls on keys this node does not own are
    // served.
    let other = (0..)
        .map(|i| format!("o{i}"))
        .find(|k| {
            pid_of(k.as_bytes()) == pid_of(far.as_bytes())
                && slot_of(k.as_bytes()) != slot_of(far.as_bytes())
        })
        .unwrap();
    let both = "redis.call('SET', KEYS[2], 'w'); return redis.call('GET', KEYS[1])";
    assert_eq!(
        run(&e, &mut s, &["EVAL", both, "2", &far, &other]).await,
        "$2\r\ntx\r\n"
    );
    assert_eq!(
        run(&e, &mut session(), &["GET", &other]).await,
        "$1\r\nw\r\n"
    );
}

#[tokio::test]
async fn reset_and_the_global_switch_turn_redirects_off() {
    let (_d, e) = engine();
    let far = key(false, "far");
    let mut s = session();
    run(&e, &mut s, &["CLUSTER", "SLOTS"]).await;
    assert_eq!(run(&e, &mut s, &["GET", &far]).await, moved(&far));

    assert_eq!(
        run(&e, &mut s, &["CONFIG", "SET", "cluster-redirects", "no"]).await,
        "+OK\r\n"
    );
    assert!(run(&e, &mut s, &["CONFIG", "GET", "cluster-redirects"])
        .await
        .contains("no"));
    assert_eq!(run(&e, &mut s, &["GET", &far]).await, "$-1\r\n");
    assert_eq!(
        run(&e, &mut s, &["CONFIG", "SET", "cluster-redirects", "yes"]).await,
        "+OK\r\n"
    );
    assert_eq!(run(&e, &mut s, &["GET", &far]).await, moved(&far));
    assert!(
        run(&e, &mut s, &["CONFIG", "SET", "cluster-redirects", "maybe"])
            .await
            .starts_with("-ERR")
    );

    assert_eq!(run(&e, &mut s, &["RESET"]).await, "+RESET\r\n");
    assert_eq!(run(&e, &mut s, &["GET", &far]).await, "$-1\r\n");
}

#[tokio::test]
async fn batched_commands_carry_the_flag() {
    let (_d, e) = engine();
    let far = key(false, "far");
    let get = || vec![b"GET".to_vec(), far.as_bytes().to_vec()];
    let r = e.dispatch_data_as(false, true, get()).await;
    assert_eq!(String::from_utf8_lossy(&r), moved(&far));
    let r = e.dispatch_data(false, get()).await;
    assert_eq!(String::from_utf8_lossy(&r), "$-1\r\n");
}

#[tokio::test]
async fn redirects_are_counted() {
    let (_d, e) = engine();
    let far = key(false, "far");
    let mut s = session();
    run(&e, &mut s, &["READONLY"]).await;
    let before = e.metrics.cluster_redirects_total.get();
    run(&e, &mut s, &["GET", &far]).await;
    run(&e, &mut s, &["GET", &key(true, "near")]).await;
    assert_eq!(e.metrics.cluster_redirects_total.get(), before + 1);
}

#[tokio::test]
async fn ipv6_targets_use_redis_endpoint_format() {
    let (_d, e) = engine_with(Some("[fd00::2]:7000".parse().unwrap()));
    let far = key(false, "far");
    let mut s = session();
    run(&e, &mut s, &["CLUSTER", "SLOTS"]).await;
    assert_eq!(
        run(&e, &mut s, &["GET", &far]).await,
        format!("-MOVED {} fd00::2:7000\r\n", slot_of(far.as_bytes()))
    );
}

#[tokio::test]
async fn no_route_means_no_redirect() {
    // A topology but no route lookup (or one that never answers): serve.
    let (_d, e) = engine_with(None);
    let far = key(false, "far");
    let mut s = session();
    run(&e, &mut s, &["CLUSTER", "SLOTS"]).await;
    assert_eq!(run(&e, &mut s, &["GET", &far]).await, "$-1\r\n");
}

#[tokio::test]
async fn cluster_verbs_without_cluster_support() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(&StoreConfig {
        data_dir: dir.path().to_string_lossy().into_owned(),
        node_id: 1,
        shard_threads: 1,
        sync_mode: SyncMode::Interval,
    })
    .unwrap();
    let e = Engine::new(store);
    let mut s = session();
    for verb in ["READONLY", "READWRITE", "ASKING"] {
        assert_eq!(
            run(&e, &mut s, &[verb]).await,
            "-ERR This instance has cluster support disabled\r\n"
        );
    }
    assert!(!s.cluster_client);
}
