//! Shared input decoding for the marekvs fuzz targets.
//!
//! Stream targets read a small header in front of the bytes under test, so
//! one input carries both the stream and how it is cut into socket reads:
//!
//! ```text
//! [flags: u8] [cuts: u8] [cut offset: u16 LE] * (cuts % 32) [stream ...]
//! ```
//!
//! Seeds in `corpus/<target>/` start with this header (see `gen_seeds`).

use marekvs_resp::{ParserLimits, RespError, RespParser};

/// A fuzz input split into its header and the stream under test.
pub struct Input<'a> {
    pub flags: u8,
    /// Sorted, deduplicated cut positions inside `stream` (exclusive of 0 and
    /// `stream.len()`).
    pub cuts: Vec<usize>,
    pub stream: &'a [u8],
}

impl<'a> Input<'a> {
    pub fn parse(data: &'a [u8]) -> Option<Input<'a>> {
        let (&flags, rest) = data.split_first()?;
        let (&ncuts, mut rest) = rest.split_first()?;
        let mut raw = Vec::new();
        for _ in 0..(ncuts % 32) {
            if rest.len() < 2 {
                break;
            }
            raw.push(u16::from_le_bytes([rest[0], rest[1]]) as usize);
            rest = &rest[2..];
        }
        let stream = rest;
        let mut cuts: Vec<usize> = raw
            .into_iter()
            .map(|c| c % (stream.len() + 1))
            .filter(|&c| c > 0 && c < stream.len())
            .collect();
        cuts.sort_unstable();
        cuts.dedup();
        Some(Input {
            flags,
            cuts,
            stream,
        })
    }

    /// The stream as the reads a socket would deliver at `cuts`.
    pub fn chunks(&self) -> Vec<&'a [u8]> {
        let mut out = Vec::with_capacity(self.cuts.len() + 1);
        let mut from = 0;
        for &c in &self.cuts {
            out.push(&self.stream[from..c]);
            from = c;
        }
        out.push(&self.stream[from..]);
        out
    }
}

/// Small limits picked by `flags`, so the limit checks are reachable with
/// fuzzer-sized inputs. `query_buf` is left at its default when false: that
/// limit legitimately depends on how the stream is cut (as in Redis).
pub fn limits(flags: u8, query_buf: bool) -> ParserLimits {
    let mut l = ParserLimits::default();
    if flags & 0x02 != 0 {
        l.max_inline = 8 + (flags as usize >> 4) * 8;
        l.max_bulk = (flags as usize >> 2 & 0x3) * 64;
        if query_buf {
            l.max_query_buf = 256 + (flags as usize >> 4) * 64;
        }
    }
    l
}

/// What a parser produced for a whole stream.
#[derive(Debug, PartialEq, Eq)]
pub struct Parsed {
    pub commands: Vec<Vec<Vec<u8>>>,
    /// `Some` when parsing stopped at an error.
    pub error: Option<RespError>,
    /// Unconsumed bytes left at the end (only meaningful without an error).
    pub buffered: usize,
}

/// Drain every command currently parseable; false once an error was hit.
pub fn drain(p: &mut RespParser, out: &mut Parsed) -> bool {
    loop {
        match p.next_command() {
            Ok(Some(cmd)) => out.commands.push(cmd),
            Ok(None) => return true,
            Err(e) => {
                out.error = Some(e);
                return false;
            }
        }
    }
}

/// Parse `chunks` as successive socket reads.
pub fn parse_chunks(limits: ParserLimits, restricted: bool, chunks: &[&[u8]]) -> Parsed {
    let mut p = RespParser::with_limits(limits);
    p.set_restricted(restricted);
    let mut out = Parsed {
        commands: Vec::new(),
        error: None,
        buffered: 0,
    };
    for c in chunks {
        p.feed(c);
        if !drain(&mut p, &mut out) {
            return out;
        }
    }
    out.buffered = p.buffered();
    out
}

/// Serialize a command the way clients send it (RESP multibulk).
pub fn to_multibulk(cmd: &[Vec<u8>], out: &mut Vec<u8>) {
    out.extend_from_slice(format!("*{}\r\n", cmd.len()).as_bytes());
    for a in cmd {
        out.extend_from_slice(format!("${}\r\n", a.len()).as_bytes());
        out.extend_from_slice(a);
        out.extend_from_slice(b"\r\n");
    }
}

/// Build a stream-target input from a stream and the reads to cut it into.
pub fn encode_input(flags: u8, cuts: &[u16], stream: &[u8]) -> Vec<u8> {
    let mut v = vec![flags, cuts.len().min(31) as u8];
    for c in cuts.iter().take(31) {
        v.extend_from_slice(&c.to_le_bytes());
    }
    v.extend_from_slice(stream);
    v
}
