//! One-shot RESP request parsing: arbitrary bytes must produce commands or a
//! protocol error, never a panic, and every command must survive a
//! re-serialization round trip unchanged.
#![no_main]

use libfuzzer_sys::fuzz_target;
use marekvs_fuzz::{limits, parse_chunks, to_multibulk, Input};
use marekvs_resp::{ParserLimits, MAX_ARGS, UNAUTH_MAX_ARGS};

fuzz_target!(|data: &[u8]| {
    let Some(input) = Input::parse(data) else {
        return;
    };
    let restricted = input.flags & 0x01 != 0;
    let lim = limits(input.flags, true);
    let parsed = parse_chunks(lim, restricted, &[input.stream]);

    let mut wire = Vec::new();
    for cmd in &parsed.commands {
        assert!(!cmd.is_empty(), "empty command returned");
        assert!(cmd.len() <= MAX_ARGS);
        for arg in cmd {
            // A multibulk argument is capped by max_bulk, an inline one by
            // the line limit.
            assert!(
                arg.len() <= lim.max_bulk.max(lim.max_inline),
                "argument of {} bytes passed the limits {lim:?}",
                arg.len()
            );
        }
        to_multibulk(cmd, &mut wire);
    }
    if restricted {
        // Inline commands are bounded by the line, multibulk by the arg cap.
        for cmd in &parsed.commands {
            assert!(cmd.len() <= UNAUTH_MAX_ARGS.max(lim.max_inline));
        }
    }
    if parsed.error.is_none() {
        assert!(parsed.buffered <= input.stream.len());
    }

    // Round trip: what the parser produced, sent again as multibulk, parses
    // to exactly the same commands with nothing left over.
    let again = parse_chunks(ParserLimits::default(), false, &[&wire]);
    assert_eq!(again.error, None, "re-serialized commands failed to parse");
    assert_eq!(again.buffered, 0);
    assert_eq!(again.commands, parsed.commands);
});
