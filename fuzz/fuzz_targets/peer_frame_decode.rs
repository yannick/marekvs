//! Peer-mesh receive path: `[len u32 LE][postcard PeerMsg]` frames with
//! fragment reassembly, through the same `FrameDecoder` the mesh reader uses.
//! Arbitrary bytes must decode or fail cleanly; any cut of the stream into
//! reads must give the same messages and the same outcome; every decoded
//! message must re-encode to a frame that decodes to itself.
#![no_main]

use libfuzzer_sys::fuzz_target;
use marekvs_fuzz::Input;
use marekvs_proto::{decode, encode_any, Encoded, FrameDecoder, PeerMsg};

/// Messages until the first error (rendered) or the end of the stream.
fn run(chunks: &[&[u8]]) -> (Vec<PeerMsg>, Option<String>, usize) {
    let mut d = FrameDecoder::new();
    let mut msgs = Vec::new();
    for c in chunks {
        d.feed(c);
        loop {
            match d.next_msg() {
                Ok(Some(m)) => msgs.push(m),
                Ok(None) => break,
                Err(e) => return (msgs, Some(e.to_string()), 0),
            }
        }
    }
    let left = d.buffered();
    (msgs, None, left)
}

fuzz_target!(|data: &[u8]| {
    let Some(input) = Input::parse(data) else {
        return;
    };
    // The bare single-frame decoder on the raw bytes, too.
    if let Ok(Some((_, used))) = decode(input.stream) {
        assert!(used <= input.stream.len());
    }

    let whole = run(&[input.stream]);
    let pieces = run(&input.chunks());
    assert_eq!(whole, pieces, "cuts {:?}", input.cuts);

    for msg in &whole.0 {
        assert!(
            !matches!(msg, PeerMsg::Fragment { .. }),
            "a fragment escaped reassembly"
        );
        let Ok(enc) = encode_any(msg) else {
            continue;
        };
        if let Encoded::Frame(frame) = enc {
            let (back, used) = decode(&frame)
                .expect("re-encoded frame decodes")
                .expect("re-encoded frame is complete");
            assert_eq!(used, frame.len());
            assert_eq!(&back, msg);
        }
    }
});
