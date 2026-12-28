//! marekvs-proto — peer mesh wire messages and framing (design/04 §Transport).
//!
//! Framing: `[len: u32 LE][postcard body]`, max frame 8 MiB. The body is a
//! single `PeerMsg` enum; postcard varint discriminants replace the manual
//! msg-type byte from the design (one enum = one registry, still compact).
//! `ReplOp` values are raw bytes copied verbatim from/to ondaDB — zero
//! re-encode on the hot path.

use serde::{Deserialize, Serialize};

pub type NodeId = u16;
pub type Pid = u16;

pub const MAX_FRAME: usize = 8 * 1024 * 1024;

/// Largest message (encoded) that may be carried as [`PeerMsg::Fragment`]s.
/// Sits above the 512 MiB RESP bulk limit so one maximal value plus its key
/// and envelope still replicates; also bounds what a peer can make us buffer.
pub const MAX_MESSAGE: usize = 640 * 1024 * 1024;

/// Payload bytes per fragment frame (comfortably below [`MAX_FRAME`]).
pub const FRAGMENT_CHUNK: usize = 4 * 1024 * 1024;

#[derive(Debug, thiserror::Error)]
pub enum ProtoError {
    #[error("frame exceeds MAX_FRAME: {0} bytes")]
    TooLarge(usize),
    #[error("bad fragment stream: {0}")]
    BadFragment(&'static str),
    #[error("postcard: {0}")]
    Codec(#[from] postcard::Error),
}

/// One replicated operation: full internal key + verbatim stored value
/// (19-byte envelope + payload).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[cfg_attr(feature = "arbitrary", derive(arbitrary::Arbitrary))]
pub struct ReplOp {
    pub ikey: Vec<u8>,
    pub value: Vec<u8>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[cfg_attr(feature = "arbitrary", derive(arbitrary::Arbitrary))]
pub struct ReplBatch {
    pub origin: NodeId,
    /// Origin's ondaDB commit sequence of the first op (cursor resume).
    pub first_seq: u64,
    /// Highest ring seq this batch COVERS on the sender — including entries
    /// filtered out for this peer. The receiver acks and persists THIS value:
    /// acking `first_seq + ops.len() - 1` would never equal the sender's
    /// cursor under interest-filtered traffic, so flow-control windows would
    /// never drain and ResumeFrom would rewind too far.
    pub last_seq: u64,
    pub ops: Vec<ReplOp>,
    /// Sender wants to be registered as an interest subscriber for these
    /// keys' partitions (write-implies-subscribe).
    pub implicit_sub: bool,
}

/// Mesh wire version. Bumped only for a layout change that older nodes cannot
/// parse; `features` handles everything additive.
pub const PROTO_VERSION: u16 = 2;

/// Capability bits announced in [`PeerMsg::Hello`].
///
/// A sender must not emit data a peer cannot merge. Bits are permanent once
/// allocated — never reuse one for a different meaning, or a mixed-version
/// mesh silently mis-merges. Allocate a bit in the same change that starts
/// emitting the thing it guards, so `ALL` never over-promises.
pub mod features {
    /// The peer understands `RecordType::CounterField`: a hash field whose
    /// value is PN-counter state rather than opaque bytes (T2-12). Without
    /// this bit a peer decodes the record type as `String` and would hand the
    /// counter payload to a client verbatim, so HINCRBY stays LWW until every
    /// peer announces it.
    pub const COUNTER_FIELD: u32 = 1 << 0;

    /// Everything this build can do.
    /// Correlated, generation-bound evidence for node-local cold cleanup.
    /// Legacy Merkle acknowledgements never authorize destructive cleanup.
    pub const COLD_PROOF: u32 = 1 << 1;
    /// The peer serves and understands the seed-sync messages
    /// ([`PeerMsg::SeedSyncReq`] .. [`PeerMsg::SeedSyncAbort`]): a node joining
    /// from a checkpoint verifies each partition it will own against a live
    /// co-owner range by range. An older peer cannot decode those variants, so
    /// a joiner sends them only to peers announcing this bit and streams the
    /// partition (`BootstrapReq`) from anyone else.
    pub const SEED_SYNC: u32 = 1 << 2;
    /// The peer reassembles [`PeerMsg::Fragment`]s into one message. A
    /// message whose encoding exceeds [`MAX_FRAME`](crate::MAX_FRAME) (one
    /// record carrying a multi-MiB value) is split across fragment frames,
    /// but only for a peer announcing this bit; an older peer would drop the
    /// connection on the unknown variant.
    pub const FRAGMENT: u32 = 1 << 3;
    /// The peer understands stream consumer-group records (`Tag::StreamGroup`,
    /// merged by `marekvs_core::streamgroup::merge_stream_group`) and serves
    /// forwarded consumer-group commands ([`PeerMsg::StreamGroupCmd`]). An
    /// older peer would merge those records as plain LWW and diverge, so no
    /// node writes one until every member of the view announces this bit.
    pub const STREAM_GROUPS: u32 = 1 << 4;
    pub const ALL: u32 = COUNTER_FIELD | COLD_PROOF | SEED_SYNC | FRAGMENT | STREAM_GROUPS;
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[cfg_attr(feature = "arbitrary", derive(arbitrary::Arbitrary))]
pub enum PeerMsg {
    /// First message on every connection: identify the dialer and announce
    /// what it can speak.
    ///
    /// `proto`/`features` exist so a data-format change can roll out instead
    /// of requiring a flag day: a sender must not emit anything the peer has
    /// not announced. New `PeerMsg` variants are **appended, never reordered**
    /// (postcard encodes the discriminant positionally), and new record types
    /// are gated on a feature bit.
    Hello {
        node: NodeId,
        kind: ConnKind,
        proto: u16,
        features: u32,
    },

    // --- replication (ctl) ---
    Repl(ReplBatch),
    AckSeq {
        origin: NodeId,
        seq: u64,
    },
    ResumeFrom {
        origin: NodeId,
        seq: u64,
    },

    // --- fetch / interest (ctl) ---
    Fetch {
        id: u64,
        ikey: Vec<u8>,
    },
    /// value = None: key unknown to the home either.
    FetchResp {
        id: u64,
        value: Option<Vec<u8>>,
        lease_ms: u64,
    },
    FetchCollection {
        id: u64,
        userkey: Vec<u8>,
    },
    /// Streamed collection fetch: one message with all element records
    /// (head first when present); simple v1, chunking is future work.
    FetchCollectionResp {
        id: u64,
        ops: Vec<ReplOp>,
        lease_ms: u64,
    },
    Check {
        id: u64,
        ikey: Vec<u8>,
        hlc: u64,
    },
    /// newer = None: local copy is fresh; Some(value): merged newer record.
    CheckResp {
        id: u64,
        newer: Option<Vec<u8>>,
        lease_ms: u64,
    },
    InterestRenew {
        pid: Pid,
        keys: Vec<Vec<u8>>,
    },

    // --- anti-entropy (bulk) ---
    MerkleRoot {
        pid: Pid,
        root: u64,
    },
    /// Reply to a MerkleRoot whose root EQUALS ours: the sender's copy of
    /// `pid` is confirmed in sync. Consumed by the gc_grace rejoin driver
    /// as its per-partition completion signal; harmless elsewhere.
    MerkleRootMatch {
        pid: Pid,
    },
    MerkleBuckets {
        pid: Pid,
        digests: Vec<u64>,
    },
    BucketKeys {
        pid: Pid,
        bucket: u8,
        entries: Vec<(u64, u64, u64)>,
        /// True when the sender is NOT an owner of `pid` (stranded-record
        /// offer): the receiver must only REQUEST what it lacks, never push
        /// backfill — a non-owner's cache must not accumulate the partition.
        no_backfill: bool,
    }, // (ikey_hash, hlc, value_hash)
    /// Repair payload in either direction.
    RepairOps {
        pid: Pid,
        ops: Vec<ReplOp>,
    },
    /// Ask peer to send full records for these ikey hashes of a bucket.
    RequestKeys {
        pid: Pid,
        bucket: u8,
        ikey_hashes: Vec<u64>,
    },

    // --- bootstrap (bulk) ---
    BootstrapReq {
        pid: Pid,
    },
    BootstrapChunk {
        pid: Pid,
        ops: Vec<ReplOp>,
    },
    BootstrapDone {
        pid: Pid,
        as_of_seq: u64,
    },

    // --- pub/sub (ctl) ---
    Publish {
        channel: Vec<u8>,
        payload: Vec<u8>,
    },

    // --- liveness (ctl) ---
    Ping {
        nonce: u64,
    },
    Pong {
        nonce: u64,
    },

    // --- budgets (ctl, design/13) ---
    // NOTE: postcard discriminants are positional — this enum is APPEND-ONLY.
    /// Ask the receiver to grant from ITS OWN escrow slot (forwarded
    /// BG.RESERVE). `ttl_ms = 0` = receiver applies its defaults.
    BudgetReserve {
        id: u64,
        key: Vec<u8>,
        amount: u64,
        ttl_ms: u64,
        reqid: u64,
    },
    BudgetReserveResp {
        id: u64,
        result: Result<BudgetGrantWire, BudgetErrKind>,
    },
    /// Forwarded BG.COMMIT / BG.RELEASE / BG.DRAW — the receiver must be the
    /// token's issuer. `draw` Some(n) = incremental draw; `release` =
    /// RELEASE; else COMMIT with `spent` (None = accept the drawn total).
    BudgetClose {
        id: u64,
        key: Vec<u8>,
        token: BudgetTokenId,
        spent: Option<u64>,
        draw: Option<u64>,
        release: bool,
    },
    /// Ok = credited amount (COMMIT/RELEASE) or remaining (DRAW).
    BudgetCloseResp {
        id: u64,
        result: Result<u64, BudgetErrKind>,
    },
    // APPEND ONLY: retain every existing postcard discriminant. Send only
    // after the peer advertises features::COLD_PROOF in Hello.
    ColdProofRequest {
        pid: Pid,
        nonce: [u8; 24],
    },
    ColdProofResponse {
        pid: Pid,
        nonce: [u8; 24],
        root: u64,
    },

    // --- seed sync (bulk), design/06 §Join from a checkpoint ---
    // APPEND ONLY. Send only to a peer that advertises features::SEED_SYNC.
    /// Joiner → donor: describe partition `pid` as key-ordered ranges. `id`
    /// names this attempt; every reply carries it, so replies to an abandoned
    /// attempt are recognised and dropped.
    SeedSyncReq {
        pid: Pid,
        id: u64,
    },
    /// Donor → joiner: the next ranges of the partition, in key order. The
    /// first range starts after `after` (empty = the partition start); each
    /// range ends at, and includes, its `end` internal key; an empty `end`
    /// is the partition end, so the last range covers whatever the joiner
    /// holds past the donor's last key. `done` marks the final batch.
    SeedDigests {
        pid: Pid,
        id: u64,
        after: Vec<u8>,
        ranges: Vec<SeedRange>,
        done: bool,
    },
    /// Joiner → donor: send the current records of `(after, upto]` (empty
    /// bounds as in [`PeerMsg::SeedDigests`]).
    SeedRangeReq {
        pid: Pid,
        id: u64,
        after: Vec<u8>,
        upto: Vec<u8>,
    },
    /// Donor → joiner: every record the donor holds in `(after, upto]`. The
    /// joiner merges them and deletes its own records in that interval that
    /// are not among them. A range is answered as consecutive chunks that
    /// tile it; `last` marks the chunk whose `upto` is the requested one.
    SeedRangeData {
        pid: Pid,
        id: u64,
        after: Vec<u8>,
        upto: Vec<u8>,
        ops: Vec<ReplOp>,
        last: bool,
    },
    /// Donor → joiner: the attempt cannot be served (not an owner, scan
    /// failure). The joiner retries with another co-owner or gives up on
    /// seeding the partition.
    SeedSyncAbort {
        pid: Pid,
        id: u64,
        reason: String,
    },
    /// One slice of a message whose encoding is larger than [`MAX_FRAME`].
    /// Fragments of one message are written back to back on one connection,
    /// ending with `last`; the receiver concatenates the `data` and decodes
    /// the result as a [`PeerMsg`]. Gated on [`features::FRAGMENT`].
    Fragment {
        id: u64,
        last: bool,
        data: Vec<u8>,
    },
    /// Mesh authentication (opt-in, `MAREKVS_CLUSTER_SECRET`): a fresh random
    /// nonce, sent by the dialer right after its `Hello` and answered by the
    /// acceptor with its own. Only ever sent by a node that has a secret; a
    /// cluster without one never emits it, so mixed-version clusters keep
    /// working. See `marekvs-repl` `auth`.
    AuthChallenge {
        nonce: [u8; 32],
    },
    /// HMAC-SHA256 over both nonces, both node ids and the connection kind,
    /// keyed by the cluster secret and bound to the sender's role.
    AuthProof {
        mac: [u8; 32],
    },
    // APPEND ONLY. Send only to a peer that advertises features::STREAM_GROUPS.
    /// Run one consumer-group command (`XREADGROUP`, `XACK`, `XGROUP` …) on
    /// the receiver, which is the primary home of the stream's partition:
    /// the per-stream serialization point that keeps concurrent consumers on
    /// different nodes from being handed the same new entries.
    StreamGroupCmd {
        id: u64,
        args: Vec<Vec<u8>>,
    },
    /// The reply, encoded with `marekvs_engine::reply::Reply::encode_wire`.
    StreamGroupResp {
        id: u64,
        reply: Vec<u8>,
    },
}

/// One range of a [`PeerMsg::SeedDigests`] batch.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[cfg_attr(feature = "arbitrary", derive(arbitrary::Arbitrary))]
pub struct SeedRange {
    /// Last internal key of the range (inclusive); empty = partition end.
    pub end: Vec<u8>,
    /// Records in the range.
    pub count: u32,
    /// XOR of the per-record anti-entropy hashes (ikey, hlc, value hash).
    pub digest: u64,
}

/// Token identity on the wire (client form is `gen-hlc-node-epoch` hex).
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[cfg_attr(feature = "arbitrary", derive(arbitrary::Arbitrary))]
pub struct BudgetTokenId {
    pub gen: u64,
    pub hlc: u64,
    pub node: NodeId,
    pub epoch: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[cfg_attr(feature = "arbitrary", derive(arbitrary::Arbitrary))]
pub struct BudgetGrantWire {
    /// Client-facing token id string bytes.
    pub token: Vec<u8>,
    pub amount: u64,
    /// Absolute deadline stamped by the ISSUER's clock.
    pub deadline_ms: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[cfg_attr(feature = "arbitrary", derive(arbitrary::Arbitrary))]
pub enum BudgetErrKind {
    Exhausted,
    NoBudget,
    TryAgain,
    TokenExpired,
    TokenUsed,
    Other(String),
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[cfg_attr(feature = "arbitrary", derive(arbitrary::Arbitrary))]
pub enum ConnKind {
    Ctl,
    Bulk,
}

pub fn encode(msg: &PeerMsg) -> Result<Vec<u8>, ProtoError> {
    let body = postcard::to_allocvec(msg)?;
    if body.len() > MAX_FRAME {
        return Err(ProtoError::TooLarge(body.len()));
    }
    let mut frame = Vec::with_capacity(4 + body.len());
    frame.extend_from_slice(&(body.len() as u32).to_le_bytes());
    frame.extend_from_slice(&body);
    Ok(frame)
}

/// A message encoded for the wire.
pub enum Encoded {
    /// A complete frame (length prefix + body), at most `MAX_FRAME`.
    Frame(Vec<u8>),
    /// The body is larger than `MAX_FRAME`: it must go out as fragments (see
    /// [`fragment_frames`]) and only to a peer announcing
    /// [`features::FRAGMENT`].
    Oversize(Vec<u8>),
}

/// Like [`encode`], but an over-`MAX_FRAME` message is returned as
/// [`Encoded::Oversize`] instead of an error. Fails only above [`MAX_MESSAGE`].
pub fn encode_any(msg: &PeerMsg) -> Result<Encoded, ProtoError> {
    let body = postcard::to_allocvec(msg)?;
    if body.len() > MAX_MESSAGE {
        return Err(ProtoError::TooLarge(body.len()));
    }
    if body.len() > MAX_FRAME {
        return Ok(Encoded::Oversize(body));
    }
    let mut frame = Vec::with_capacity(4 + body.len());
    frame.extend_from_slice(&(body.len() as u32).to_le_bytes());
    frame.extend_from_slice(&body);
    Ok(Encoded::Frame(frame))
}

/// Split an encoded message body into ready-to-write fragment frames.
pub fn fragment_frames(id: u64, body: &[u8]) -> impl Iterator<Item = Vec<u8>> + '_ {
    fragment_frames_sized(id, body, FRAGMENT_CHUNK)
}

/// [`fragment_frames`] with an explicit payload size per fragment (at most
/// [`FRAGMENT_CHUNK`]; the fuzz round-trip target uses tiny chunks so that a
/// small message still crosses several fragments). An empty body yields one
/// empty `last` fragment.
pub fn fragment_frames_sized(
    id: u64,
    body: &[u8],
    chunk: usize,
) -> impl Iterator<Item = Vec<u8>> + '_ {
    let chunk = chunk.clamp(1, FRAGMENT_CHUNK);
    let n = body.len().div_ceil(chunk).max(1);
    (0..n).map(move |i| {
        let from = (i * chunk).min(body.len());
        let to = (from + chunk).min(body.len());
        encode(&PeerMsg::Fragment {
            id,
            last: i + 1 == n,
            data: body[from..to].to_vec(),
        })
        .expect("a fragment is always below MAX_FRAME")
    })
}

/// Receiver side of fragmentation: at most one message is in flight per
/// connection (the writer emits a message's fragments contiguously), so a
/// peer cannot make us hold more than [`MAX_MESSAGE`].
#[derive(Default)]
pub struct Reassembler {
    cur: Option<(u64, Vec<u8>)>,
}

impl Reassembler {
    /// Feed one fragment; returns the complete message after the last one.
    /// Any inconsistency (interleaved ids, over-size, nested fragment) is an
    /// error: the connection must be dropped.
    pub fn push(
        &mut self,
        id: u64,
        last: bool,
        data: Vec<u8>,
    ) -> Result<Option<PeerMsg>, ProtoError> {
        let (cur_id, buf) = self.cur.get_or_insert_with(|| (id, Vec::new()));
        if *cur_id != id {
            self.cur = None;
            return Err(ProtoError::BadFragment("interleaved fragment ids"));
        }
        if buf.len() + data.len() > MAX_MESSAGE {
            self.cur = None;
            return Err(ProtoError::BadFragment("reassembled message too large"));
        }
        buf.extend_from_slice(&data);
        if !last {
            return Ok(None);
        }
        let (_, body) = self.cur.take().expect("set above");
        let msg: PeerMsg = postcard::from_bytes(&body)?;
        if matches!(msg, PeerMsg::Fragment { .. }) {
            return Err(ProtoError::BadFragment("nested fragment"));
        }
        Ok(Some(msg))
    }
}

/// Try to decode one frame from `buf`. Returns (msg, consumed) or None if
/// more bytes are needed.
pub fn decode(buf: &[u8]) -> Result<Option<(PeerMsg, usize)>, ProtoError> {
    if buf.len() < 4 {
        return Ok(None);
    }
    let len = u32::from_le_bytes(buf[..4].try_into().unwrap()) as usize;
    if len > MAX_FRAME {
        return Err(ProtoError::TooLarge(len));
    }
    if buf.len() < 4 + len {
        return Ok(None);
    }
    let msg = postcard::from_bytes(&buf[4..4 + len])?;
    Ok(Some((msg, 4 + len)))
}

/// Streaming receive side of one mesh connection: socket bytes in, whole
/// messages out, with [`PeerMsg::Fragment`]s reassembled.
///
/// Consumed frames are dropped from the front of the buffer only once they
/// make up at least half of it, so the bytes moved by compaction never exceed
/// the bytes consumed. Draining after every frame instead is quadratic in the
/// number of frames per read: one 64 KiB read holding two thousand small acks
/// moved the remaining buffer two thousand times.
#[derive(Default)]
pub struct FrameDecoder {
    buf: Vec<u8>,
    /// Start of the first unconsumed byte in `buf`.
    start: usize,
    reassembly: Reassembler,
    /// Bytes moved by compaction (amortization regression test).
    #[cfg(test)]
    moved: usize,
}

impl FrameDecoder {
    /// An empty decoder.
    pub fn new() -> Self {
        Self::default()
    }

    /// A decoder whose stream starts with `preread` (bytes read past the
    /// handshake).
    pub fn with_buffer(preread: Vec<u8>) -> Self {
        FrameDecoder {
            buf: preread,
            ..Self::default()
        }
    }

    /// Append socket bytes.
    pub fn feed(&mut self, data: &[u8]) {
        self.compact();
        self.buf.extend_from_slice(data);
    }

    /// Bytes received but not yet consumed.
    pub fn buffered(&self) -> usize {
        self.buf.len() - self.start
    }

    /// The next complete frame as sent, fragments included. `Ok(None)` means
    /// more bytes are needed. After an error the stream cannot be
    /// resynchronized: drop the connection.
    pub fn next_frame(&mut self) -> Result<Option<PeerMsg>, ProtoError> {
        match decode(&self.buf[self.start..])? {
            Some((msg, used)) => {
                self.start += used;
                Ok(Some(msg))
            }
            None => Ok(None),
        }
    }

    /// The next complete message: a plain frame, or the message carried by a
    /// finished run of fragments.
    pub fn next_msg(&mut self) -> Result<Option<PeerMsg>, ProtoError> {
        loop {
            match self.next_frame()? {
                None => return Ok(None),
                Some(PeerMsg::Fragment { id, last, data }) => {
                    if let Some(whole) = self.reassembly.push(id, last, data)? {
                        return Ok(Some(whole));
                    }
                }
                Some(msg) => return Ok(Some(msg)),
            }
        }
    }

    fn compact(&mut self) {
        if self.start == 0 {
            return;
        }
        if self.start == self.buf.len() {
            self.buf.clear();
            self.start = 0;
        } else if self.start >= self.buf.len() - self.start {
            #[cfg(test)]
            {
                self.moved += self.buf.len() - self.start;
            }
            self.buf.drain(..self.start);
            self.start = 0;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn roundtrip() {
        let msg = PeerMsg::Repl(ReplBatch {
            origin: 3,
            first_seq: 42,
            last_seq: 45,
            ops: vec![ReplOp {
                ikey: vec![1, 2, 3],
                value: vec![9; 32],
            }],
            implicit_sub: true,
        });
        let frame = encode(&msg).unwrap();
        let (decoded, consumed) = decode(&frame).unwrap().unwrap();
        assert_eq!(consumed, frame.len());
        assert_eq!(decoded, msg);
    }

    #[test]
    fn stream_group_forwarding_roundtrips() {
        for msg in [
            PeerMsg::StreamGroupCmd {
                id: 11,
                args: vec![b"".to_vec(), b"XACK".to_vec(), b"s".to_vec(), b"g".to_vec()],
            },
            PeerMsg::StreamGroupResp {
                id: 11,
                reply: vec![3, 0, 0, 0, 0, 0, 0, 0, 1],
            },
        ] {
            let frame = encode(&msg).unwrap();
            let (decoded, consumed) = decode(&frame).unwrap().unwrap();
            assert_eq!(consumed, frame.len());
            assert_eq!(decoded, msg);
        }
    }

    #[test]
    fn budget_roundtrips() {
        for msg in [
            PeerMsg::BudgetReserve {
                id: 9,
                key: b"budget".to_vec(),
                amount: 100,
                ttl_ms: 30_000,
                reqid: 7,
            },
            PeerMsg::BudgetReserveResp {
                id: 9,
                result: Ok(BudgetGrantWire {
                    token: b"1-2-3-4".to_vec(),
                    amount: 100,
                    deadline_ms: 123,
                }),
            },
            PeerMsg::BudgetReserveResp {
                id: 9,
                result: Err(BudgetErrKind::Exhausted),
            },
            PeerMsg::BudgetClose {
                id: 10,
                key: b"budget".to_vec(),
                token: BudgetTokenId {
                    gen: 1,
                    hlc: 2,
                    node: 3,
                    epoch: 4,
                },
                spent: Some(50),
                draw: None,
                release: false,
            },
            PeerMsg::BudgetCloseResp {
                id: 10,
                result: Err(BudgetErrKind::Other("boom".into())),
            },
        ] {
            let frame = encode(&msg).unwrap();
            let (decoded, consumed) = decode(&frame).unwrap().unwrap();
            assert_eq!(consumed, frame.len());
            assert_eq!(decoded, msg);
        }
    }

    #[test]
    fn partial_frame() {
        let frame = encode(&PeerMsg::Ping { nonce: 7 }).unwrap();
        assert!(decode(&frame[..frame.len() - 1]).unwrap().is_none());
        assert!(decode(&frame[..2]).unwrap().is_none());
    }

    #[test]
    fn two_frames_in_buffer() {
        let mut buf = encode(&PeerMsg::Ping { nonce: 1 }).unwrap();
        buf.extend(encode(&PeerMsg::Pong { nonce: 2 }).unwrap());
        let (m1, n1) = decode(&buf).unwrap().unwrap();
        assert_eq!(m1, PeerMsg::Ping { nonce: 1 });
        let (m2, n2) = decode(&buf[n1..]).unwrap().unwrap();
        assert_eq!(m2, PeerMsg::Pong { nonce: 2 });
        assert_eq!(n1 + n2, buf.len());
    }
}

#[cfg(test)]
mod proto_tests {
    use super::*;

    /// Hello carries the version/feature negotiation (P0). Round-tripping it
    /// is the guard against the frame layout drifting silently — a mismatch
    /// here is a mesh that cannot form.
    #[test]
    fn hello_round_trips_with_capabilities() {
        let h = PeerMsg::Hello {
            node: 7,
            kind: ConnKind::Ctl,
            proto: PROTO_VERSION,
            features: features::ALL,
        };
        let bytes = encode(&h).expect("encode");
        let (got, consumed) = decode(&bytes).expect("decode").expect("a whole frame");
        assert_eq!(got, h);
        assert_eq!(consumed, bytes.len(), "Hello must consume its whole frame");
    }

    /// `ALL` must never announce a bit this build does not actually honour:
    /// a peer trusting it would send data this node mis-merges. Update this
    /// only together with the code that honours the new bit.
    ///
    /// `FRAGMENT` is honoured by [`Reassembler`] and the mesh reader/writer.
    ///
    /// `COUNTER_FIELD` is honoured by `RecordType::CounterField` +
    /// `merge::counter_field_value` (marekvs-core) and gated for writing by
    /// `Engine::counter_fields` (set from `update_counter_field_gate`).
    #[test]
    fn announced_features_are_implemented() {
        assert_eq!(
            features::ALL,
            features::COUNTER_FIELD
                | features::COLD_PROOF
                | features::SEED_SYNC
                | features::FRAGMENT
                | features::STREAM_GROUPS,
            "a capability bit was added to ALL — confirm the code that honours \
             it landed in the same change"
        );
    }
}

#[cfg(test)]
mod cold_proof_wire_tests {
    use super::*;
    #[test]
    fn correlated_cold_proof_round_trips_without_changing_legacy_messages() {
        for message in [
            PeerMsg::ColdProofRequest {
                pid: 4095,
                nonce: [7; 24],
            },
            PeerMsg::ColdProofResponse {
                pid: 4095,
                nonce: [7; 24],
                root: 123,
            },
            PeerMsg::MerkleRoot { pid: 17, root: 123 },
            PeerMsg::MerkleRootMatch { pid: 17 },
        ] {
            let bytes = encode(&message).unwrap();
            let (decoded, consumed) = decode(&bytes).unwrap().unwrap();
            assert_eq!(decoded, message);
            assert_eq!(consumed, bytes.len());
        }
    }
}

#[cfg(test)]
mod seed_sync_wire_tests {
    use super::*;

    #[test]
    fn seed_sync_messages_round_trip() {
        for message in [
            PeerMsg::SeedSyncReq { pid: 4095, id: 7 },
            PeerMsg::SeedDigests {
                pid: 1,
                id: 7,
                after: vec![0, 1, b's', 3],
                ranges: vec![
                    SeedRange {
                        end: vec![0, 1, b's', 9],
                        count: 512,
                        digest: u64::MAX,
                    },
                    SeedRange {
                        end: Vec::new(),
                        count: 3,
                        digest: 1,
                    },
                ],
                done: true,
            },
            PeerMsg::SeedRangeReq {
                pid: 1,
                id: 7,
                after: Vec::new(),
                upto: vec![0, 1, 2],
            },
            PeerMsg::SeedRangeData {
                pid: 1,
                id: 7,
                after: Vec::new(),
                upto: vec![0, 1, 2],
                ops: vec![ReplOp {
                    ikey: vec![0, 1, 2],
                    value: vec![9; 40],
                }],
                last: true,
            },
            PeerMsg::SeedSyncAbort {
                pid: 1,
                id: 7,
                reason: "not an owner".into(),
            },
        ] {
            let bytes = encode(&message).unwrap();
            let (decoded, consumed) = decode(&bytes).unwrap().unwrap();
            assert_eq!(decoded, message);
            assert_eq!(consumed, bytes.len());
        }
    }

    /// The new variants are appended: every existing discriminant keeps its
    /// encoding, so an older peer still parses everything it parsed before
    /// (it is never sent the new ones; see `features::SEED_SYNC`).
    #[test]
    fn appending_seed_sync_keeps_existing_discriminants() {
        let bytes = postcard::to_allocvec(&PeerMsg::ColdProofResponse {
            pid: 0,
            nonce: [0; 24],
            root: 0,
        })
        .unwrap();
        assert_eq!(bytes[0], 28, "ColdProofResponse moved");
        let bytes = postcard::to_allocvec(&PeerMsg::SeedSyncReq { pid: 0, id: 0 }).unwrap();
        assert_eq!(bytes[0], 29);
    }
}

#[cfg(test)]
mod fragment_tests {
    use super::*;

    fn big_repl(bytes: usize) -> PeerMsg {
        PeerMsg::Repl(ReplBatch {
            origin: 1,
            first_seq: 1,
            last_seq: 1,
            ops: vec![ReplOp {
                ikey: vec![7; 8],
                value: (0..bytes).map(|i| (i % 251) as u8).collect(),
            }],
            implicit_sub: false,
        })
    }

    #[test]
    fn plain_encode_rejects_oversize_but_encode_any_defers_it() {
        let msg = big_repl(MAX_FRAME + 1);
        assert!(matches!(encode(&msg), Err(ProtoError::TooLarge(_))));
        assert!(matches!(encode_any(&msg), Ok(Encoded::Oversize(_))));
        assert!(matches!(encode_any(&big_repl(1024)), Ok(Encoded::Frame(_))));
    }

    #[test]
    fn oversize_message_round_trips_through_fragments() {
        let msg = big_repl(MAX_FRAME * 2 + 12345);
        let Encoded::Oversize(body) = encode_any(&msg).unwrap() else {
            panic!("expected oversize");
        };
        let mut wire = Vec::new();
        for f in fragment_frames(9, &body) {
            assert!(f.len() <= MAX_FRAME + 4);
            wire.extend_from_slice(&f);
        }
        let mut re = Reassembler::default();
        let mut got = None;
        let mut buf = wire.as_slice();
        while let Some((m, used)) = decode(buf).unwrap() {
            buf = &buf[used..];
            let PeerMsg::Fragment { id, last, data } = m else {
                panic!("not a fragment");
            };
            assert!(got.is_none(), "message completed before the last fragment");
            got = re.push(id, last, data).unwrap();
        }
        assert_eq!(got, Some(msg));
    }

    #[test]
    fn reassembler_rejects_interleaving_and_nesting() {
        let mut re = Reassembler::default();
        assert!(re.push(1, false, vec![1]).unwrap().is_none());
        assert!(matches!(
            re.push(2, false, vec![1]),
            Err(ProtoError::BadFragment(_))
        ));
        let nested = postcard::to_allocvec(&PeerMsg::Fragment {
            id: 1,
            last: true,
            data: vec![],
        })
        .unwrap();
        assert!(matches!(
            Reassembler::default().push(5, true, nested),
            Err(ProtoError::BadFragment(_))
        ));
    }

    #[test]
    fn appending_fragment_keeps_existing_discriminants() {
        let seed_abort = postcard::to_allocvec(&PeerMsg::SeedSyncAbort {
            pid: 0,
            id: 0,
            reason: String::new(),
        })
        .unwrap();
        let frag = postcard::to_allocvec(&PeerMsg::Fragment {
            id: 0,
            last: true,
            data: vec![],
        })
        .unwrap();
        assert_eq!(
            frag[0],
            seed_abort[0] + 1,
            "Fragment must follow the seed messages"
        );
        let challenge = postcard::to_allocvec(&PeerMsg::AuthChallenge { nonce: [0; 32] }).unwrap();
        let proof = postcard::to_allocvec(&PeerMsg::AuthProof { mac: [0; 32] }).unwrap();
        assert_eq!(challenge[0], frag[0] + 1);
        assert_eq!(proof[0], frag[0] + 2);
    }
}

#[cfg(test)]
mod frame_decoder_tests {
    use super::*;

    fn acks(n: u64) -> Vec<u8> {
        let mut wire = Vec::new();
        for seq in 0..n {
            wire.extend(encode(&PeerMsg::AckSeq { origin: 1, seq }).unwrap());
        }
        wire
    }

    /// Regression: the mesh reader drained its buffer after every frame, so a
    /// read holding k small frames moved O(k * buffer) bytes. Compaction must
    /// move at most as many bytes as were consumed, however the stream is cut.
    #[test]
    fn compaction_is_amortized() {
        let wire = acks(20_000);
        for read in [1usize, 7, 64 * 1024, wire.len()] {
            let mut d = FrameDecoder::new();
            let mut got = 0u64;
            for piece in wire.chunks(read) {
                d.feed(piece);
                while let Some(msg) = d.next_msg().unwrap() {
                    assert_eq!(
                        msg,
                        PeerMsg::AckSeq {
                            origin: 1,
                            seq: got
                        }
                    );
                    got += 1;
                }
            }
            assert_eq!(got, 20_000);
            assert_eq!(d.buffered(), 0);
            assert!(
                d.moved <= wire.len(),
                "read size {read}: compaction moved {} bytes for a {}-byte stream",
                d.moved,
                wire.len()
            );
        }
    }

    #[test]
    fn preread_bytes_and_fragments_reassemble() {
        let msg = PeerMsg::Publish {
            channel: b"news".to_vec(),
            payload: (0..=255).collect(),
        };
        let body = postcard::to_allocvec(&msg).unwrap();
        let mut wire = encode(&PeerMsg::Ping { nonce: 3 }).unwrap();
        for f in fragment_frames_sized(7, &body, 10) {
            wire.extend(f);
        }
        wire.extend(encode(&PeerMsg::Pong { nonce: 4 }).unwrap());
        let (head, tail) = wire.split_at(5);
        let mut d = FrameDecoder::with_buffer(head.to_vec());
        assert_eq!(d.next_msg().unwrap(), None);
        d.feed(tail);
        assert_eq!(d.next_msg().unwrap(), Some(PeerMsg::Ping { nonce: 3 }));
        assert_eq!(d.next_msg().unwrap(), Some(msg));
        assert_eq!(d.next_msg().unwrap(), Some(PeerMsg::Pong { nonce: 4 }));
        assert_eq!(d.next_msg().unwrap(), None);
    }

    #[test]
    fn empty_body_is_one_last_fragment() {
        let frames: Vec<_> = fragment_frames_sized(1, &[], 4).collect();
        assert_eq!(frames.len(), 1);
        let (m, _) = decode(&frames[0]).unwrap().unwrap();
        assert_eq!(
            m,
            PeerMsg::Fragment {
                id: 1,
                last: true,
                data: vec![]
            }
        );
    }
}
