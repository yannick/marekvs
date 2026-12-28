//! decode(encode(m)) == m for arbitrary peer messages, as one frame and as a
//! run of fragments of an arbitrary size, through the mesh `FrameDecoder`.
#![no_main]

use libfuzzer_sys::fuzz_target;
use marekvs_proto::{decode, encode_any, fragment_frames_sized, Encoded, FrameDecoder, PeerMsg};

fuzz_target!(|input: (PeerMsg, u8, u64, u8)| {
    let (msg, chunk, id, read) = input;
    let Ok(Encoded::Frame(frame)) = encode_any(&msg) else {
        // Above MAX_FRAME: not reachable with fuzzer-sized inputs.
        return;
    };
    let (back, used) = decode(&frame).expect("decodes").expect("complete");
    assert_eq!(used, frame.len());
    assert_eq!(back, msg);
    // next_frame, not next_msg: a Fragment frame is handed to reassembly.
    let mut d = FrameDecoder::new();
    d.feed(&frame);
    assert_eq!(d.next_frame().expect("decodes").as_ref(), Some(&msg));
    assert_eq!(d.buffered(), 0);

    // The same message as fragments, delivered in `read`-byte socket reads.
    let body = postcard::to_allocvec(&msg).expect("serializes");
    let mut wire = Vec::new();
    for f in fragment_frames_sized(id, &body, chunk as usize + 1) {
        wire.extend(f);
    }
    let mut d = FrameDecoder::new();
    let mut got = Vec::new();
    let mut err = None;
    'feed: for piece in wire.chunks(read as usize + 1) {
        d.feed(piece);
        loop {
            match d.next_msg() {
                Ok(Some(m)) => got.push(m),
                Ok(None) => break,
                Err(e) => {
                    err = Some(e);
                    break 'feed;
                }
            }
        }
    }
    if matches!(msg, PeerMsg::Fragment { .. }) {
        // A fragment carried inside fragments is refused, by design.
        assert!(err.is_some(), "nested fragment accepted");
    } else {
        assert!(err.is_none(), "fragmented message failed: {err:?}");
        assert_eq!(got, vec![msg]);
        assert_eq!(d.buffered(), 0);
    }
});
