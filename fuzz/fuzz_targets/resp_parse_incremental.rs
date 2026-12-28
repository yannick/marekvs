//! Incremental RESP parsing: the same stream delivered in arbitrary reads
//! must yield exactly what the one-shot parse yields — the same commands, the
//! same error, the same leftover bytes. The parser keeps its scan position
//! between reads; this checks that bookkeeping against the trivial parse.
#![no_main]

use libfuzzer_sys::fuzz_target;
use marekvs_fuzz::{limits, parse_chunks, Input};

fuzz_target!(|data: &[u8]| {
    let Some(input) = Input::parse(data) else {
        return;
    };
    let restricted = input.flags & 0x01 != 0;
    let lim = limits(input.flags, false);
    let whole = parse_chunks(lim, restricted, &[input.stream]);
    let pieces = parse_chunks(lim, restricted, &input.chunks());
    assert_eq!(whole.commands, pieces.commands, "cuts {:?}", input.cuts);
    assert_eq!(whole.error, pieces.error, "cuts {:?}", input.cuts);
    if whole.error.is_none() {
        assert_eq!(whole.buffered, pieces.buffered, "cuts {:?}", input.cuts);
    }
    // Byte-at-a-time is the harshest cut; only for short inputs.
    if input.stream.len() <= 512 {
        let bytes: Vec<&[u8]> = input.stream.chunks(1).collect();
        let single = parse_chunks(lim, restricted, &bytes);
        assert_eq!(whole.commands, single.commands);
        assert_eq!(whole.error, single.error);
    }
});
