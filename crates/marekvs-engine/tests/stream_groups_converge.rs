//! Consumer-group convergence across replicas: two independent engines run
//! concurrent group commands on the same stream, then exchange their stored
//! records exactly as replication, anti-entropy and bootstrap do (merge, not
//! overwrite), in both delivery orders. They must end with byte-identical
//! records and the same group state, with the documented winners: an ack
//! beats a concurrent claim, DESTROY beats concurrent work on the incarnation
//! it ended, SETID beats a concurrent advance, and a re-created group never
//! sees the old incarnation's records.

use std::sync::Arc;

use marekvs_core::ikey::{self, Tag};
use marekvs_engine::reply::Reply;
use marekvs_engine::store::{self, Store, StoreConfig};
use marekvs_engine::{Engine, Session};
use marekvs_resp::ReplyBuf;

fn engine(node_id: u16) -> (tempfile::TempDir, Arc<Engine>) {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(&StoreConfig {
        data_dir: dir.path().to_string_lossy().into_owned(),
        node_id,
        shard_threads: 2,
        ..StoreConfig::default()
    })
    .unwrap();
    (dir, Engine::new(store))
}

async fn run(e: &Arc<Engine>, cmd: &str) -> Reply {
    let args: Vec<Vec<u8>> = cmd.split(' ').map(|s| s.as_bytes().to_vec()).collect();
    let name = String::from_utf8_lossy(&args[0]).to_uppercase();
    let (tx, _rx) = tokio::sync::mpsc::unbounded_channel();
    let mut sess = Session::new(1, tx);
    let mut out = ReplyBuf::new(false);
    marekvs_engine::cmd::dispatch(e, &mut sess, &name, args, &mut out).await
}

type Records = Vec<(Vec<u8>, Vec<u8>)>;

/// Every stored record of stream `key`: head, entries and group records.
async fn records(e: &Arc<Engine>, key: &str) -> Records {
    let k = key.as_bytes().to_vec();
    e.store
        .run_key(&k.clone(), move |ctx| {
            let mut out = Vec::new();
            if let Some(h) = store::get_raw(ctx, &ikey::head_key(&k)) {
                out.push((ikey::head_key(&k), h));
            }
            for tag in [Tag::StreamEntry, Tag::StreamGroup] {
                store::scan_prefix(ctx, &ikey::collection_prefix(tag, &k), |ik, v| {
                    out.push((ik.to_vec(), v.to_vec()));
                    true
                })
                .unwrap();
            }
            out
        })
        .await
}

async fn apply(e: &Arc<Engine>, key: &str, mut recs: Records, reverse: bool) {
    if reverse {
        recs.reverse();
    }
    let k = key.as_bytes().to_vec();
    e.store
        .run_key(&k, move |ctx| {
            for (ik, v) in &recs {
                store::write_merged(ctx, ik, v);
            }
        })
        .await;
}

/// Ship every record each way, in opposite orders.
async fn exchange(a: &Arc<Engine>, b: &Arc<Engine>, key: &str) {
    let (ra, rb) = (records(a, key).await, records(b, key).await);
    apply(b, key, ra, false).await;
    apply(a, key, rb, true).await;
}

async fn assert_converged(a: &Arc<Engine>, b: &Arc<Engine>, key: &str) {
    let (ra, rb) = (records(a, key).await, records(b, key).await);
    assert_eq!(ra, rb, "replicas hold different bytes for {key}");
    for cmd in [
        format!("XPENDING {key} g"),
        format!("XINFO GROUPS {key}"),
        format!("XPENDING {key} g - + 100"),
    ] {
        let (x, y) = (run(a, &cmd).await, run(b, &cmd).await);
        assert_eq!(strip_idle(x), strip_idle(y), "{cmd} differs");
    }
}

/// XPENDING's extended form carries idle times measured at the call: zero
/// them so two calls compare.
fn strip_idle(r: Reply) -> Reply {
    match r {
        Reply::Array(items) => Reply::Array(
            items
                .into_iter()
                .map(|i| match i {
                    Reply::Array(mut v) if v.len() == 4 && matches!(v[2], Reply::Int(_)) => {
                        v[2] = Reply::Int(0);
                        Reply::Array(v)
                    }
                    other => other,
                })
                .collect(),
        ),
        other => other,
    }
}

fn pending_ids(r: Reply) -> Vec<(String, String)> {
    let Reply::Array(items) = r else {
        panic!("expected Array, got {r:?}")
    };
    items
        .into_iter()
        .map(|i| match i {
            Reply::Array(v) => match (&v[0], &v[1]) {
                (Reply::Bulk(id), Reply::Bulk(owner)) => (
                    String::from_utf8(id.clone()).unwrap(),
                    String::from_utf8(owner.clone()).unwrap(),
                ),
                _ => panic!("bad pending entry {v:?}"),
            },
            other => panic!("bad pending entry {other:?}"),
        })
        .collect()
}

fn group_field(r: &Reply, name: &str) -> Reply {
    let Reply::Array(gs) = r else { panic!("{r:?}") };
    let Reply::Map(pairs) = &gs[0] else {
        panic!("{r:?}")
    };
    pairs
        .iter()
        .find(|(k, _)| *k == Reply::Bulk(name.as_bytes().to_vec()))
        .map(|(_, v)| v.clone())
        .unwrap()
}

/// Two replicas of a 3-entry stream with group `g`, already in sync.
async fn pair() -> (
    (tempfile::TempDir, Arc<Engine>),
    (tempfile::TempDir, Arc<Engine>),
) {
    let a = engine(1);
    let b = engine(2);
    for i in 1..=3 {
        run(&a.1, &format!("XADD s {i}-0 f {i}")).await;
    }
    assert_eq!(run(&a.1, "XGROUP CREATE s g 0").await, Reply::Simple("OK"));
    exchange(&a.1, &b.1, "s").await;
    assert_converged(&a.1, &b.1, "s").await;
    (a, b)
}

#[tokio::test]
async fn concurrent_reads_on_two_nodes_converge_to_one_owner_per_entry() {
    let ((_da, a), (_db, b)) = pair().await;
    // The fallback case: both replicas serve `>` before hearing of each
    // other, so both hand out 1-0..3-0 (at-least-once across nodes).
    assert!(matches!(
        run(&a, "XREADGROUP GROUP g alice STREAMS s >").await,
        Reply::PairMap(_)
    ));
    assert!(matches!(
        run(&b, "XREADGROUP GROUP g bob STREAMS s >").await,
        Reply::PairMap(_)
    ));
    exchange(&a, &b, "s").await;
    assert_converged(&a, &b, "s").await;
    let pending = pending_ids(run(&a, "XPENDING s g - + 100").await);
    assert_eq!(
        pending.len(),
        3,
        "each entry pending exactly once: {pending:?}"
    );
    let groups = run(&a, "XINFO GROUPS s").await;
    assert_eq!(
        group_field(&groups, "last-delivered-id"),
        Reply::Bulk(b"3-0".to_vec())
    );
    // Neither node delivers those entries again.
    assert_eq!(
        run(&a, "XREADGROUP GROUP g alice STREAMS s >").await,
        Reply::NullArray
    );
    assert_eq!(
        run(&b, "XREADGROUP GROUP g bob STREAMS s >").await,
        Reply::NullArray
    );
    // Both consumers exist on both nodes.
    let Reply::Array(cs) = run(&b, "XINFO CONSUMERS s g").await else {
        panic!()
    };
    assert_eq!(cs.len(), 2);
}

#[tokio::test]
async fn ack_beats_a_concurrent_claim() {
    let ((_da, a), (_db, b)) = pair().await;
    run(&a, "XREADGROUP GROUP g alice STREAMS s >").await;
    exchange(&a, &b, "s").await;
    // A acks 1-0 while B (later in wall time) claims it for bob.
    assert_eq!(run(&a, "XACK s g 1-0").await, Reply::Int(1));
    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    assert!(matches!(run(&b, "XCLAIM s g bob 0 1-0").await, Reply::Array(v) if v.len() == 1));
    exchange(&a, &b, "s").await;
    assert_converged(&a, &b, "s").await;
    let pending = pending_ids(run(&b, "XPENDING s g - + 100").await);
    assert_eq!(
        pending,
        vec![
            ("2-0".into(), "alice".into()),
            ("3-0".into(), "alice".into())
        ]
    );
}

#[tokio::test]
async fn destroy_beats_concurrent_work_and_recreation_starts_clean() {
    let ((_da, a), (_db, b)) = pair().await;
    let before_destroy = records(&b, "s").await;
    assert_eq!(run(&a, "XGROUP DESTROY s g").await, Reply::Int(1));
    run(&b, "XREADGROUP GROUP g bob STREAMS s >").await;
    run(&b, "XGROUP CREATECONSUMER s g carol").await;
    let concurrent = records(&b, "s").await;
    exchange(&a, &b, "s").await;
    assert_eq!(records(&a, "s").await, records(&b, "s").await);
    assert_eq!(run(&a, "XINFO GROUPS s").await, Reply::Array(vec![]));
    assert_eq!(run(&b, "XINFO GROUPS s").await, Reply::Array(vec![]));

    // Re-create on A; then B's stale records of the old incarnation arrive
    // again (a lagging replica, anti-entropy) — they must stay invisible.
    assert_eq!(run(&a, "XGROUP CREATE s g 0").await, Reply::Simple("OK"));
    exchange(&a, &b, "s").await;
    apply(&a, "s", concurrent.clone(), false).await;
    apply(&b, "s", before_destroy, true).await;
    apply(&b, "s", concurrent, true).await;
    exchange(&a, &b, "s").await;
    assert_converged(&a, &b, "s").await;
    assert_eq!(
        run(&a, "XPENDING s g").await,
        Reply::Array(vec![
            Reply::Int(0),
            Reply::Null,
            Reply::Null,
            Reply::NullArray
        ])
    );
    assert_eq!(run(&b, "XINFO CONSUMERS s g").await, Reply::Array(vec![]));
    let groups = run(&b, "XINFO GROUPS s").await;
    assert_eq!(
        group_field(&groups, "last-delivered-id"),
        Reply::Bulk(b"0-0".to_vec())
    );
}

#[tokio::test]
async fn setid_beats_a_concurrent_advance() {
    let ((_da, a), (_db, b)) = pair().await;
    run(&a, "XREADGROUP GROUP g alice COUNT 1 STREAMS s >").await;
    exchange(&a, &b, "s").await;
    // B rewinds; A concurrently reads on.
    assert_eq!(run(&b, "XGROUP SETID s g 0").await, Reply::Simple("OK"));
    run(&a, "XREADGROUP GROUP g alice STREAMS s >").await;
    exchange(&a, &b, "s").await;
    assert_converged(&a, &b, "s").await;
    let groups = run(&a, "XINFO GROUPS s").await;
    assert_eq!(
        group_field(&groups, "last-delivered-id"),
        Reply::Bulk(b"0-0".to_vec())
    );
    // The rewound group re-delivers, re-assigning the pending entries.
    run(&a, "XREADGROUP GROUP g zoe STREAMS s >").await;
    let pending = pending_ids(run(&a, "XPENDING s g - + 100").await);
    assert!(
        pending.iter().all(|(_, owner)| owner == "zoe"),
        "{pending:?}"
    );
}

#[tokio::test]
async fn concurrent_creates_pick_one_incarnation() {
    let a = engine(1);
    let b = engine(2);
    for e in [&a.1, &b.1] {
        run(e, "XADD s 1-0 f v").await;
    }
    exchange(&a.1, &b.1, "s").await;
    assert_eq!(run(&a.1, "XGROUP CREATE s g 0").await, Reply::Simple("OK"));
    assert_eq!(run(&b.1, "XGROUP CREATE s g $").await, Reply::Simple("OK"));
    run(&a.1, "XREADGROUP GROUP g alice STREAMS s >").await;
    exchange(&a.1, &b.1, "s").await;
    assert_converged(&a.1, &b.1, "s").await;
    let Reply::Array(gs) = run(&a.1, "XINFO GROUPS s").await else {
        panic!()
    };
    assert_eq!(gs.len(), 1);
}

#[tokio::test]
async fn delconsumer_beats_a_concurrent_claim_of_its_entries() {
    let ((_da, a), (_db, b)) = pair().await;
    run(&a, "XREADGROUP GROUP g alice STREAMS s >").await;
    exchange(&a, &b, "s").await;
    assert_eq!(run(&a, "XGROUP DELCONSUMER s g alice").await, Reply::Int(3));
    run(&b, "XCLAIM s g bob 0 1-0").await;
    exchange(&a, &b, "s").await;
    assert_converged(&a, &b, "s").await;
    assert_eq!(
        run(&a, "XPENDING s g").await,
        Reply::Array(vec![
            Reply::Int(0),
            Reply::Null,
            Reply::Null,
            Reply::NullArray
        ])
    );
}

/// A long random interleaving of group commands on two replicas with
/// partial exchanges, then a full exchange: the replicas must agree on every
/// stored byte (what anti-entropy compares) no matter what ran where.
#[tokio::test]
async fn random_interleavings_converge() {
    let mut seed: u64 = 0x5eed_c0ff_ee12_3457;
    let mut next = move |n: u64| {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        seed % n
    };
    for round in 0..6 {
        let a = engine(1);
        let b = engine(2);
        let nodes = [&a.1, &b.1];
        run(&a.1, "XGROUP CREATE s g 0 MKSTREAM").await;
        exchange(&a.1, &b.1, "s").await;
        let mut id = 1;
        for _ in 0..60 {
            let e = nodes[next(2) as usize];
            let c = ["alice", "bob", "carol"][next(3) as usize];
            let pick = format!("{}-0", 1 + next(id.max(2)));
            let cmd = match next(10) {
                0 | 1 => {
                    id += 1;
                    format!("XADD s {id}-0 f v")
                }
                2 | 3 => format!("XREADGROUP GROUP g {c} COUNT 2 STREAMS s >"),
                4 => format!("XACK s g {pick}"),
                5 => format!("XCLAIM s g {c} 0 {pick}"),
                6 => format!("XAUTOCLAIM s g {c} 0 0 COUNT 2"),
                7 => format!("XGROUP DELCONSUMER s g {c}"),
                8 => match next(4) {
                    0 => "XGROUP SETID s g 0".to_string(),
                    1 => "XGROUP DESTROY s g".to_string(),
                    2 => "XGROUP CREATE s g 0".to_string(),
                    _ => format!("XDEL s {pick}"),
                },
                _ => format!("XREADGROUP GROUP g {c} STREAMS s 0"),
            };
            run(e, &cmd).await;
            if next(5) == 0 {
                // A partial sync: one direction only.
                let (from, to) = if next(2) == 0 {
                    (&a.1, &b.1)
                } else {
                    (&b.1, &a.1)
                };
                let recs = records(from, "s").await;
                apply(to, "s", recs, next(2) == 0).await;
            }
        }
        exchange(&a.1, &b.1, "s").await;
        exchange(&a.1, &b.1, "s").await;
        let (ra, rb) = (records(&a.1, "s").await, records(&b.1, "s").await);
        assert_eq!(ra, rb, "round {round}: replicas diverged");
        let (x, y) = (
            run(&a.1, "XINFO GROUPS s").await,
            run(&b.1, "XINFO GROUPS s").await,
        );
        assert_eq!(x, y, "round {round}");
        let (x, y) = (
            run(&a.1, "XPENDING s g").await,
            run(&b.1, "XPENDING s g").await,
        );
        assert_eq!(x, y, "round {round}");
    }
}

#[tokio::test]
async fn acknowledged_entries_are_tombstones_for_gc() {
    let ((_da, a), _b) = pair().await;
    run(&a, "XREADGROUP GROUP g alice STREAMS s >").await;
    run(&a, "XACK s g 1-0").await;
    let recs = records(&a, "s").await;
    let pel: Vec<_> = recs
        .iter()
        .filter(|(k, _)| {
            ikey::parse(k).is_some_and(|p| p.tag == b'g' && p.suffix.first() == Some(&ikey::SG_PEL))
        })
        .map(|(_, v)| marekvs_core::Envelope::decode(v).unwrap().0.is_tombstone())
        .collect();
    // 1-0 acked (tombstone, so it gets the gc_grace TTL), 2-0/3-0 live.
    assert_eq!(pel, vec![true, false, false]);
}
