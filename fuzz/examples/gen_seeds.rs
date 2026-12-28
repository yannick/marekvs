//! Writes the seed corpora under `fuzz/seeds/<target>/` (`just fuzz-seeds`).
//!
//! RESP seeds are client traffic captured from redis-cli / redis-benchmark
//! against a listener (`fuzz/captures/*.resp`) plus hand-written shapes the
//! captures do not cover. Peer seeds are frames built with the real encoder
//! from message shapes the mesh sends: the handshake, replication batches,
//! acks, anti-entropy, bootstrap, budgets and a fragmented message.

use std::fs;
use std::path::{Path, PathBuf};

use marekvs_fuzz::encode_input;
use marekvs_proto::{
    encode, features, fragment_frames_sized, BudgetErrKind, BudgetGrantWire, BudgetTokenId,
    ConnKind, PeerMsg, ReplBatch, ReplOp, SeedRange, PROTO_VERSION,
};

fn ikey(pid: u16, tag: u8, key: &[u8]) -> Vec<u8> {
    let mut k = pid.to_be_bytes().to_vec();
    k.push(tag);
    k.extend_from_slice(key);
    k
}

/// A 19-byte envelope (type, HLC, origin, flags) in front of a payload.
fn value(hlc: u64, payload: &[u8]) -> Vec<u8> {
    let mut v = vec![1u8];
    v.extend_from_slice(&hlc.to_be_bytes());
    v.extend_from_slice(&2u16.to_be_bytes());
    v.extend_from_slice(&[0u8; 8]);
    v.extend_from_slice(payload);
    v
}

fn peer_messages() -> Vec<(&'static str, Vec<PeerMsg>)> {
    let hello = |kind| PeerMsg::Hello {
        node: 2,
        kind,
        proto: PROTO_VERSION,
        features: features::ALL,
    };
    let hlc = 0x0001_8f3a_5c00_0001u64;
    let ops: Vec<ReplOp> = (0..4u8)
        .map(|i| ReplOp {
            ikey: ikey(17, b's', format!("user:{i}").as_bytes()),
            value: value(hlc + i as u64, b"{\"name\":\"ada\"}"),
        })
        .collect();
    vec![
        ("handshake_ctl", vec![hello(ConnKind::Ctl)]),
        (
            "handshake_auth",
            vec![
                hello(ConnKind::Bulk),
                PeerMsg::AuthChallenge { nonce: [0x5a; 32] },
                PeerMsg::AuthProof { mac: [0xa5; 32] },
            ],
        ),
        (
            "repl_batch",
            vec![
                PeerMsg::Repl(ReplBatch {
                    origin: 2,
                    first_seq: 1041,
                    last_seq: 1044,
                    ops: ops.clone(),
                    implicit_sub: false,
                }),
                PeerMsg::AckSeq {
                    origin: 2,
                    seq: 1044,
                },
                PeerMsg::ResumeFrom {
                    origin: 0,
                    seq: 977,
                },
            ],
        ),
        (
            "fetch",
            vec![
                PeerMsg::Fetch {
                    id: 7,
                    ikey: ikey(3, b's', b"session:42"),
                },
                PeerMsg::FetchResp {
                    id: 7,
                    value: Some(value(hlc, b"token")),
                    lease_ms: 30_000,
                },
                PeerMsg::FetchCollection {
                    id: 8,
                    userkey: b"cart:9".to_vec(),
                },
                PeerMsg::FetchCollectionResp {
                    id: 8,
                    ops: ops[..2].to_vec(),
                    lease_ms: 30_000,
                },
                PeerMsg::Check {
                    id: 9,
                    ikey: ikey(3, b's', b"session:42"),
                    hlc,
                },
                PeerMsg::CheckResp {
                    id: 9,
                    newer: None,
                    lease_ms: 30_000,
                },
                PeerMsg::InterestRenew {
                    pid: 3,
                    keys: vec![b"session:42".to_vec(), b"cart:9".to_vec()],
                },
            ],
        ),
        (
            "anti_entropy",
            vec![
                PeerMsg::MerkleRoot {
                    pid: 17,
                    root: 0xdead_beef,
                },
                PeerMsg::MerkleRootMatch { pid: 18 },
                PeerMsg::MerkleBuckets {
                    pid: 17,
                    digests: (0..16).map(|i| i * 0x9e37_79b9).collect(),
                },
                PeerMsg::BucketKeys {
                    pid: 17,
                    bucket: 4,
                    entries: vec![(11, hlc, 99), (12, hlc + 1, 100)],
                    no_backfill: true,
                },
                PeerMsg::RequestKeys {
                    pid: 17,
                    bucket: 4,
                    ikey_hashes: vec![11, 12],
                },
                PeerMsg::RepairOps {
                    pid: 17,
                    ops: ops[..1].to_vec(),
                },
                PeerMsg::ColdProofRequest {
                    pid: 17,
                    nonce: [3; 24],
                },
                PeerMsg::ColdProofResponse {
                    pid: 17,
                    nonce: [3; 24],
                    root: 0xdead_beef,
                },
            ],
        ),
        (
            "bootstrap_seed_sync",
            vec![
                PeerMsg::BootstrapReq { pid: 5 },
                PeerMsg::BootstrapChunk {
                    pid: 5,
                    ops: ops.clone(),
                },
                PeerMsg::BootstrapDone {
                    pid: 5,
                    as_of_seq: 2000,
                },
                PeerMsg::SeedSyncReq { pid: 5, id: 1 },
                PeerMsg::SeedDigests {
                    pid: 5,
                    id: 1,
                    after: Vec::new(),
                    ranges: vec![SeedRange {
                        end: ikey(5, b's', b"m"),
                        count: 128,
                        digest: 77,
                    }],
                    done: true,
                },
                PeerMsg::SeedRangeReq {
                    pid: 5,
                    id: 1,
                    after: Vec::new(),
                    upto: ikey(5, b's', b"m"),
                },
                PeerMsg::SeedRangeData {
                    pid: 5,
                    id: 1,
                    after: Vec::new(),
                    upto: ikey(5, b's', b"m"),
                    ops: ops[..2].to_vec(),
                    last: true,
                },
                PeerMsg::SeedSyncAbort {
                    pid: 6,
                    id: 2,
                    reason: "not an owner".into(),
                },
            ],
        ),
        (
            "pubsub_liveness",
            vec![
                PeerMsg::Publish {
                    channel: b"news".to_vec(),
                    payload: b"hello subscribers".to_vec(),
                },
                PeerMsg::Ping { nonce: 1 },
                PeerMsg::Pong { nonce: 1 },
            ],
        ),
        (
            "budgets",
            vec![
                PeerMsg::BudgetReserve {
                    id: 4,
                    key: b"api-quota".to_vec(),
                    amount: 10,
                    ttl_ms: 0,
                    reqid: 99,
                },
                PeerMsg::BudgetReserveResp {
                    id: 4,
                    result: Ok(BudgetGrantWire {
                        token: b"1-18f3a5c-2-1".to_vec(),
                        amount: 10,
                        deadline_ms: 1_767_000_000_000,
                    }),
                },
                PeerMsg::BudgetClose {
                    id: 5,
                    key: b"api-quota".to_vec(),
                    token: BudgetTokenId {
                        gen: 1,
                        hlc,
                        node: 2,
                        epoch: 1,
                    },
                    spent: Some(7),
                    draw: None,
                    release: false,
                },
                PeerMsg::BudgetCloseResp {
                    id: 5,
                    result: Err(BudgetErrKind::TokenExpired),
                },
            ],
        ),
    ]
}

fn write(dir: &Path, name: &str, bytes: &[u8]) {
    fs::create_dir_all(dir).unwrap();
    fs::write(dir.join(name), bytes).unwrap();
}

fn main() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let seeds = root.join("seeds");

    // ---- RESP ----
    let mut resp: Vec<(String, Vec<u8>)> = Vec::new();
    let mut caps: Vec<_> = fs::read_dir(root.join("captures"))
        .unwrap()
        .map(|e| e.unwrap().path())
        .collect();
    caps.sort();
    for p in caps {
        let name = p.file_stem().unwrap().to_string_lossy().into_owned();
        resp.push((format!("capture_{name}"), fs::read(&p).unwrap()));
    }
    let mut bench = Vec::new();
    for i in 0..8 {
        marekvs_fuzz::to_multibulk(
            &[
                b"SET".to_vec(),
                format!("key:{i:012}").into_bytes(),
                vec![b'x'; 3],
            ],
            &mut bench,
        );
        marekvs_fuzz::to_multibulk(
            &[b"GET".to_vec(), format!("key:{i:012}").into_bytes()],
            &mut bench,
        );
    }
    resp.push(("benchmark_pipeline".into(), bench));
    resp.push((
        "inline_ping".into(),
        b"PING\r\nPING\n\r\n  ECHO  hi  \r\n".to_vec(),
    ));
    resp.push((
        "empty_frames".into(),
        b"*0\r\n\r\n*1\r\n$4\r\nPING\r\n".to_vec(),
    ));
    resp.push((
        "binary_bulk".into(),
        b"*3\r\n$3\r\nSET\r\n$1\r\n\x00\r\n$4\r\n\r\n\r\n\r\n".to_vec(),
    ));
    resp.push(("errors".into(), b"*1\r\n$-1\r\n*-1\r\n$3\r\nfoo".to_vec()));
    for (name, stream) in &resp {
        // one-shot parse: default limits, then small limits, then restricted
        write(
            &seeds.join("resp_parse"),
            name,
            &encode_input(0, &[], stream),
        );
        write(
            &seeds.join("resp_parse"),
            &format!("{name}_small"),
            &encode_input(0x16, &[], stream),
        );
        write(
            &seeds.join("resp_parse"),
            &format!("{name}_unauth"),
            &encode_input(0x01, &[], stream),
        );
        // incremental: cut into a few reads
        let len = stream.len() as u16;
        let cuts = [1, len / 3, len / 2, len.saturating_sub(1)];
        write(
            &seeds.join("resp_parse_incremental"),
            name,
            &encode_input(0, &cuts, stream),
        );
    }

    // ---- peer frames ----
    for (name, msgs) in peer_messages() {
        let mut wire = Vec::new();
        for m in &msgs {
            wire.extend(encode(m).unwrap());
        }
        let len = wire.len() as u16;
        write(
            &seeds.join("peer_frame_decode"),
            name,
            &encode_input(0, &[3, len / 2], &wire),
        );
        // round-trip target input is `arbitrary`-shaped; raw postcard bodies
        // are still useful starting points for its byte mutations.
        write(
            &seeds.join("peer_frame_roundtrip"),
            name,
            &postcard::to_allocvec(&msgs[0]).unwrap(),
        );
    }
    // a message split into fragments, as the mesh sends a > MAX_FRAME record
    let msg = PeerMsg::Repl(ReplBatch {
        origin: 1,
        first_seq: 1,
        last_seq: 1,
        ops: vec![ReplOp {
            ikey: ikey(9, b's', b"blob"),
            value: value(1, &[0xab; 200]),
        }],
        implicit_sub: true,
    });
    let body = postcard::to_allocvec(&msg).unwrap();
    let mut wire = encode(&PeerMsg::Ping { nonce: 9 }).unwrap();
    for f in fragment_frames_sized(42, &body, 64) {
        wire.extend(f);
    }
    write(
        &seeds.join("peer_frame_decode"),
        "fragmented_repl",
        &encode_input(0, &[5, 100, 180], &wire),
    );
    println!("seed corpora written to {}", seeds.display());
}
