//! Integration tests for the RESP request parser, driven only through the
//! public [`RespParser`] API.

use marekvs_resp::{RespError, RespParser, MAX_ARGS, MAX_BULK};

fn args(v: &[&[u8]]) -> Vec<Vec<u8>> {
    v.iter().map(|s| s.to_vec()).collect()
}

#[test]
fn pipelined_commands_in_one_feed() {
    let mut p = RespParser::new();
    p.feed(b"*1\r\n$4\r\nPING\r\n*2\r\n$3\r\nGET\r\n$1\r\nx\r\n*3\r\n$3\r\nSET\r\n$1\r\nx\r\n$1\r\ny\r\n");

    assert_eq!(p.next_command().unwrap().unwrap(), args(&[b"PING"]));
    assert_eq!(p.next_command().unwrap().unwrap(), args(&[b"GET", b"x"]));
    assert_eq!(
        p.next_command().unwrap().unwrap(),
        args(&[b"SET", b"x", b"y"])
    );
    assert_eq!(p.next_command().unwrap(), None);
    assert_eq!(p.buffered(), 0);
}

#[test]
fn byte_at_a_time_multibulk() {
    let full = b"*2\r\n$5\r\nhello\r\n$5\r\nworld\r\n";
    let mut p = RespParser::new();
    // Feed one byte at a time; only the final byte should complete the command.
    for (i, &byte) in full.iter().enumerate() {
        p.feed(&[byte]);
        let res = p.next_command().unwrap();
        if i + 1 == full.len() {
            assert_eq!(res.unwrap(), args(&[b"hello", b"world"]));
        } else {
            assert_eq!(res, None, "unexpected command after {} bytes", i + 1);
        }
    }
    assert_eq!(p.buffered(), 0);
}

#[test]
fn chunked_feed_across_boundaries() {
    let mut p = RespParser::new();
    p.feed(b"*2\r\n$3\r\nGE");
    assert_eq!(p.next_command().unwrap(), None);
    p.feed(b"T\r\n$3\r\nf");
    assert_eq!(p.next_command().unwrap(), None);
    p.feed(b"oo\r\n");
    assert_eq!(p.next_command().unwrap().unwrap(), args(&[b"GET", b"foo"]));
}

#[test]
fn inline_command_crlf() {
    let mut p = RespParser::new();
    p.feed(b"PING\r\n");
    assert_eq!(p.next_command().unwrap().unwrap(), args(&[b"PING"]));
}

#[test]
fn inline_command_lf_only() {
    let mut p = RespParser::new();
    p.feed(b"PING\n");
    assert_eq!(p.next_command().unwrap().unwrap(), args(&[b"PING"]));
}

#[test]
fn inline_multiple_args_and_whitespace() {
    let mut p = RespParser::new();
    p.feed(b"   SET   foo   bar  \r\n");
    assert_eq!(
        p.next_command().unwrap().unwrap(),
        args(&[b"SET", b"foo", b"bar"])
    );
}

#[test]
fn empty_inline_line_is_skipped() {
    let mut p = RespParser::new();
    p.feed(b"\r\n   \r\nPING\r\n");
    assert_eq!(p.next_command().unwrap().unwrap(), args(&[b"PING"]));
    assert_eq!(p.next_command().unwrap(), None);
}

#[test]
fn inline_mixed_with_typed() {
    let mut p = RespParser::new();
    p.feed(b"PING\r\n*2\r\n$3\r\nGET\r\n$1\r\nk\r\nECHO hi\n");
    assert_eq!(p.next_command().unwrap().unwrap(), args(&[b"PING"]));
    assert_eq!(p.next_command().unwrap().unwrap(), args(&[b"GET", b"k"]));
    assert_eq!(p.next_command().unwrap().unwrap(), args(&[b"ECHO", b"hi"]));
    assert_eq!(p.next_command().unwrap(), None);
}

#[test]
fn binary_safe_bulk_payload() {
    // Bulk strings must be length-prefixed and binary safe (embedded CRLF, NUL).
    let mut p = RespParser::new();
    // 5-byte payload containing CRLF and a NUL byte, then the framing CRLF.
    p.feed(b"*1\r\n$5\r\na\r\nb\x00\r\n");
    assert_eq!(p.next_command().unwrap().unwrap(), args(&[b"a\r\nb\x00"]));
}

#[test]
fn oversized_bulk_is_too_large() {
    let mut p = RespParser::new();
    p.feed(format!("*1\r\n${}\r\n", MAX_BULK + 1).as_bytes());
    assert_eq!(p.next_command(), Err(RespError::TooLarge));
}

#[test]
fn max_bulk_boundary_is_accepted_when_data_present() {
    // A bulk of exactly MAX_BULK is allowed by the limit check (we only feed the
    // header here, so it stays incomplete rather than erroring).
    let mut p = RespParser::new();
    p.feed(format!("*1\r\n${}\r\n", MAX_BULK).as_bytes());
    assert_eq!(p.next_command().unwrap(), None);
}

#[test]
fn oversized_argc_is_too_large() {
    let mut p = RespParser::new();
    p.feed(format!("*{}\r\n", MAX_ARGS + 1).as_bytes());
    assert_eq!(p.next_command(), Err(RespError::TooLarge));
}

#[test]
fn negative_bulk_length_is_protocol_error() {
    let mut p = RespParser::new();
    p.feed(b"*1\r\n$-1\r\n");
    assert!(matches!(p.next_command(), Err(RespError::Protocol(_))));
}

#[test]
fn negative_multibulk_length_is_protocol_error() {
    let mut p = RespParser::new();
    p.feed(b"*-1\r\n");
    assert!(matches!(p.next_command(), Err(RespError::Protocol(_))));
}

#[test]
fn non_dollar_element_is_protocol_error() {
    let mut p = RespParser::new();
    p.feed(b"*1\r\n:5\r\n");
    assert!(matches!(p.next_command(), Err(RespError::Protocol(_))));
}

#[test]
fn missing_crlf_after_bulk_is_protocol_error() {
    let mut p = RespParser::new();
    // Payload "foo" is followed by "XX" instead of CRLF.
    p.feed(b"*1\r\n$3\r\nfooXX");
    assert!(matches!(p.next_command(), Err(RespError::Protocol(_))));
}

#[test]
fn bare_lf_in_typed_frame_is_protocol_error() {
    let mut p = RespParser::new();
    // Multibulk count line terminated by LF only (strict CRLF required).
    p.feed(b"*1\n");
    assert!(matches!(p.next_command(), Err(RespError::Protocol(_))));
}

#[test]
fn non_numeric_length_is_protocol_error() {
    let mut p = RespParser::new();
    p.feed(b"*abc\r\n");
    assert!(matches!(p.next_command(), Err(RespError::Protocol(_))));
}

#[test]
fn buffered_tracks_unconsumed_bytes() {
    let mut p = RespParser::new();
    p.feed(b"*1\r\n$4\r\nPING\r\n*1\r\n$2\r\nhi");
    assert_eq!(p.next_command().unwrap().unwrap(), args(&[b"PING"]));
    // The second, incomplete command's bytes remain buffered.
    assert_eq!(p.next_command().unwrap(), None);
    assert_eq!(p.buffered(), "*1\r\n$2\r\nhi".len());
}

#[test]
fn many_commands_compaction_stays_correct() {
    // Push far more than the compaction threshold through the parser to exercise
    // the buffer drain path and confirm no bytes are lost or duplicated.
    let mut p = RespParser::new();
    let mut expected = 0usize;
    for i in 0..5000u32 {
        let val = i.to_string();
        p.feed(format!("*2\r\n$3\r\nGET\r\n${}\r\n{}\r\n", val.len(), val).as_bytes());
        expected += 1;
    }
    let mut seen = 0usize;
    while let Some(cmd) = p.next_command().unwrap() {
        assert_eq!(cmd[0], b"GET");
        assert_eq!(cmd[1], seen.to_string().into_bytes());
        seen += 1;
    }
    assert_eq!(seen, expected);
    assert_eq!(p.buffered(), 0);
}

// ---- limits and incremental parsing ----

use marekvs_resp::{ParserLimits, MAX_INLINE, UNAUTH_MAX_ARGS, UNAUTH_MAX_BULK};

fn protocol_msg(r: Result<Option<Vec<Vec<u8>>>, RespError>) -> String {
    match r {
        Err(RespError::Protocol(m)) => m,
        other => panic!("expected protocol error, got {other:?}"),
    }
}

#[test]
fn inline_without_newline_is_capped() {
    let mut p = RespParser::new();
    let chunk = vec![b'a'; 4096];
    let mut err = None;
    for _ in 0..64 {
        p.feed(&chunk);
        match p.next_command() {
            Ok(None) => {}
            other => {
                err = Some(other);
                break;
            }
        }
    }
    assert_eq!(
        protocol_msg(err.expect("must error before 256 KiB")),
        "too big inline request"
    );
    assert!(p.buffered() <= MAX_INLINE + 4096);
}

#[test]
fn multibulk_header_without_crlf_is_capped() {
    let mut p = RespParser::new();
    p.feed(b"*");
    p.feed(&[b'1'; MAX_INLINE + 1]);
    assert_eq!(protocol_msg(p.next_command()), "too big mbulk count string");
    let mut p = RespParser::new();
    p.feed(b"*1\r\n$");
    p.feed(&[b'1'; MAX_INLINE + 1]);
    assert_eq!(protocol_msg(p.next_command()), "too big bulk count string");
}

#[test]
fn query_buffer_limit_applies_to_pending_bulk() {
    let mut p = RespParser::with_limits(ParserLimits {
        max_query_buf: 1000,
        ..ParserLimits::default()
    });
    p.feed(b"*1\r\n$100000\r\n");
    assert_eq!(p.next_command().unwrap(), None);
    p.feed(&[b'x'; 900]);
    assert_eq!(p.next_command().unwrap(), None);
    p.feed(&[b'x'; 200]);
    assert_eq!(
        protocol_msg(p.next_command()),
        "client query buffer limit exceeded"
    );
}

#[test]
fn query_buffer_limit_counts_parsed_args() {
    let mut p = RespParser::with_limits(ParserLimits {
        max_query_buf: 1000,
        ..ParserLimits::default()
    });
    let mut req = b"*20\r\n".to_vec();
    for _ in 0..19 {
        req.extend_from_slice(b"$100\r\n");
        req.extend_from_slice(&[b'y'; 100]);
        req.extend_from_slice(b"\r\n");
    }
    // 19 args parsed (1900 payload bytes) while the 20th is missing.
    let mut got = None;
    for chunk in req.chunks(50) {
        p.feed(chunk);
        match p.next_command() {
            Ok(None) => {}
            other => {
                got = Some(other);
                break;
            }
        }
    }
    assert_eq!(
        protocol_msg(got.expect("limit must trip")),
        "client query buffer limit exceeded"
    );
}

#[test]
fn restricted_caps_unauthenticated_requests() {
    let mut p = RespParser::new();
    p.set_restricted(true);
    p.feed(format!("*{}\r\n", UNAUTH_MAX_ARGS + 1).as_bytes());
    assert_eq!(
        protocol_msg(p.next_command()),
        "unauthenticated multibulk length"
    );

    let mut p = RespParser::new();
    p.set_restricted(true);
    p.feed(format!("*1\r\n${}\r\n", UNAUTH_MAX_BULK + 1).as_bytes());
    assert_eq!(
        protocol_msg(p.next_command()),
        "unauthenticated bulk length"
    );

    // At the cap is fine, and lifting the restriction allows more.
    let mut p = RespParser::new();
    p.set_restricted(true);
    p.feed(format!("*1\r\n${}\r\n", UNAUTH_MAX_BULK).as_bytes());
    assert_eq!(p.next_command().unwrap(), None);
    let mut p = RespParser::new();
    p.set_restricted(true);
    p.set_restricted(false);
    p.feed(format!("*1\r\n${}\r\n", UNAUTH_MAX_BULK + 1).as_bytes());
    assert_eq!(p.next_command().unwrap(), None);
}

#[test]
fn configurable_bulk_limit() {
    let mut p = RespParser::with_limits(ParserLimits {
        max_bulk: 10,
        ..ParserLimits::default()
    });
    p.feed(b"*1\r\n$11\r\n");
    assert_eq!(p.next_command(), Err(RespError::TooLarge));
}

fn sample_stream() -> (Vec<u8>, Vec<Vec<Vec<u8>>>) {
    let cmds: Vec<Vec<Vec<u8>>> = vec![
        args(&[b"SET", b"k", b"v\r\nbin\x00"]),
        args(&[b"PING"]),
        args(&[b"MSET", b"a", b"", b"b", b"22"]),
        args(&[b"INLINE", b"x"]),
    ];
    let mut s = Vec::new();
    for (i, c) in cmds.iter().enumerate() {
        if i == 3 {
            s.extend_from_slice(b"INLINE   x\r\n");
            continue;
        }
        s.extend_from_slice(format!("*{}\r\n", c.len()).as_bytes());
        for a in c {
            s.extend_from_slice(format!("${}\r\n", a.len()).as_bytes());
            s.extend_from_slice(a);
            s.extend_from_slice(b"\r\n");
        }
        if i == 1 {
            s.extend_from_slice(b"*0\r\n\r\n");
        }
    }
    (s, cmds)
}

#[test]
fn every_two_way_split_point_parses_identically() {
    let (stream, cmds) = sample_stream();
    for cut in 0..=stream.len() {
        let mut p = RespParser::new();
        let mut got = Vec::new();
        for part in [&stream[..cut], &stream[cut..]] {
            p.feed(part);
            while let Some(c) = p.next_command().unwrap() {
                got.push(c);
            }
        }
        assert_eq!(got, cmds, "split at {cut}");
        assert_eq!(p.buffered(), 0);
    }
}

#[test]
fn every_chunk_size_parses_identically() {
    let (stream, cmds) = sample_stream();
    for size in 1..=stream.len() {
        let mut p = RespParser::new();
        let mut got = Vec::new();
        for part in stream.chunks(size) {
            p.feed(part);
            while let Some(c) = p.next_command().unwrap() {
                got.push(c);
            }
        }
        assert_eq!(got, cmds, "chunk size {size}");
    }
}

#[test]
fn buffered_delta_spans_partial_feeds() {
    // The replication stream accounts offsets from buffered() deltas; a
    // command delivered in pieces must still report its full length.
    let req = b"*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$1\r\nv\r\n";
    let mut p = RespParser::new();
    p.feed(&req[..10]);
    assert_eq!(p.next_command().unwrap(), None);
    p.feed(&req[10..]);
    let before = p.buffered();
    assert!(p.next_command().unwrap().is_some());
    assert_eq!(before - p.buffered(), req.len());
}

#[test]
fn many_args_in_tiny_pieces_is_not_quadratic() {
    // 50k single-byte args delivered 7 bytes at a time: re-parsing from the
    // request start on every read (the old behavior) re-copied every earlier
    // argument ~50k * 50k / 2 times and took minutes.
    const N: usize = 50_000;
    let mut req = format!("*{N}\r\n").into_bytes();
    for _ in 0..N {
        req.extend_from_slice(b"$1\r\nx\r\n");
    }
    let started = std::time::Instant::now();
    let mut p = RespParser::with_limits(ParserLimits::default());
    let mut out = None;
    for piece in req.chunks(7) {
        p.feed(piece);
        if let Some(c) = p.next_command().unwrap() {
            out = Some(c);
        }
    }
    let out = out.expect("complete");
    assert_eq!(out.len(), N);
    assert!(
        started.elapsed() < std::time::Duration::from_secs(10),
        "took {:?}",
        started.elapsed()
    );
}
