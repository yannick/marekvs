//! RESP2/RESP3 protocol codec for marekvs.
//!
//! Pure protocol logic — no I/O, no async, std only.
//!
//! Two halves:
//!
//! * [`RespParser`] — an incremental request parser. Raw socket bytes are fed
//!   in via [`RespParser::feed`]; complete commands are pulled out with
//!   [`RespParser::next_command`]. It understands RESP multi-bulk arrays
//!   (`*N\r\n` then N bulk strings) and inline commands (a bare line split on
//!   ASCII whitespace, for telnet / health-check compatibility).
//! * [`ReplyBuf`] — a reply serializer that is RESP3-aware and applies the
//!   standard RESP2 downgrades automatically (map → flat array, set → array,
//!   `_` null → `$-1`, double → bulk string, and so on).

/// A protocol-level failure while parsing a client request.
#[derive(Debug, PartialEq, Eq)]
pub enum RespError {
    /// Malformed input. The connection should send the error and then close —
    /// the byte stream can no longer be resynchronized.
    Protocol(String),
    /// A bulk string or multi-bulk array exceeded the configured limits
    /// ([`MAX_BULK`] / [`MAX_ARGS`]).
    TooLarge,
}

impl std::fmt::Display for RespError {
    /// The text after Redis's `-ERR Protocol error: ` prefix.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            RespError::Protocol(m) => f.write_str(m),
            RespError::TooLarge => f.write_str("invalid bulk or multibulk length"),
        }
    }
}

/// Maximum size of a single bulk string in a request (512 MiB).
pub const MAX_BULK: usize = 512 * 1024 * 1024;

/// Maximum number of arguments in a single multi-bulk request.
pub const MAX_ARGS: usize = 1024 * 1024;

/// Longest inline command line, and longest `*N` / `$N` header line (64 KiB,
/// as in Redis `PROTO_INLINE_MAX_SIZE`).
pub const MAX_INLINE: usize = 64 * 1024;

/// Default cap on one connection's unparsed query buffer (Redis
/// `client-query-buffer-limit`, 1 GiB).
pub const DEFAULT_QUERY_BUF_LIMIT: usize = 1024 * 1024 * 1024;

/// Before authentication Redis accepts multibulk requests of at most this many
/// arguments ...
pub const UNAUTH_MAX_ARGS: usize = 10;

/// ... and bulk arguments of at most this many bytes.
pub const UNAUTH_MAX_BULK: usize = 16 * 1024;

/// Compact the parser buffer once this many consumed bytes have accumulated.
const COMPACT_THRESHOLD: usize = 8192;

/// Resource limits enforced by [`RespParser`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ParserLimits {
    /// Longest inline command / `*N` / `$N` header line.
    pub max_inline: usize,
    /// Largest single bulk string (Redis `proto-max-bulk-len`).
    pub max_bulk: usize,
    /// Cap on buffered-but-unparsed bytes plus already-parsed arguments of the
    /// command in flight (Redis `client-query-buffer-limit`).
    pub max_query_buf: usize,
}

impl Default for ParserLimits {
    fn default() -> Self {
        ParserLimits {
            max_inline: MAX_INLINE,
            max_bulk: MAX_BULK,
            max_query_buf: DEFAULT_QUERY_BUF_LIMIT,
        }
    }
}

/// A multibulk request in flight.
#[derive(Debug)]
struct Multibulk {
    remaining: usize,
    args: Vec<Vec<u8>>,
    /// Payload length of the bulk whose header was already parsed.
    bulk_len: Option<usize>,
    /// Total bytes copied into `args` so far.
    arg_bytes: usize,
}

/// Incremental request parser. Feed raw socket bytes, pull complete commands.
///
/// The parser keeps unconsumed bytes in an internal buffer. The bytes of the
/// command in flight stay buffered (so [`buffered`](Self::buffered) deltas
/// measure whole commands) but the parse position is remembered between
/// calls: a request delivered in many small reads is scanned and copied once,
/// not once per read. Consumed bytes are dropped amortized.
///
/// Memory is bounded by [`ParserLimits`]; with
/// [`set_restricted`](Self::set_restricted) the stricter pre-authentication
/// caps apply (multibulk ≤ [`UNAUTH_MAX_ARGS`], bulk ≤ [`UNAUTH_MAX_BULK`]).
#[derive(Debug)]
pub struct RespParser {
    buf: Vec<u8>,
    /// Start of the command in flight.
    head: usize,
    /// Parse progress within the command in flight, relative to `head`.
    pos: usize,
    /// Bytes after `head + pos` already searched for `\n` without a hit.
    scanned: usize,
    mb: Option<Multibulk>,
    limits: ParserLimits,
    restricted: bool,
    /// Bytes moved by compaction (amortization regression test).
    #[cfg(test)]
    moved: usize,
}

impl RespParser {
    /// Create an empty parser with default limits.
    pub fn new() -> Self {
        Self::with_limits(ParserLimits::default())
    }

    /// Create an empty parser with explicit limits.
    pub fn with_limits(limits: ParserLimits) -> Self {
        RespParser {
            buf: Vec::new(),
            head: 0,
            pos: 0,
            scanned: 0,
            mb: None,
            limits,
            restricted: false,
            #[cfg(test)]
            moved: 0,
        }
    }

    /// Apply (`true`) or lift (`false`) the pre-authentication caps. Takes
    /// effect for headers parsed from now on.
    pub fn set_restricted(&mut self, restricted: bool) {
        self.restricted = restricted;
    }

    /// Append incoming bytes to the internal buffer.
    pub fn feed(&mut self, data: &[u8]) {
        self.buf.extend_from_slice(data);
    }

    /// Try to parse the next complete command.
    ///
    /// * `Ok(Some(args))` — one complete command; `args[0]` is the command name
    ///   as raw bytes, followed by its arguments. The consumed bytes are
    ///   removed from the buffer.
    /// * `Ok(None)` — need more data; the buffer is left intact.
    /// * `Err(_)` — a protocol error or exceeded limit; the connection should
    ///   be closed.
    ///
    /// Empty inline lines and empty (`*0`) arrays carry no command and are
    /// skipped transparently.
    pub fn next_command(&mut self) -> Result<Option<Vec<Vec<u8>>>, RespError> {
        let r = loop {
            match self.step()? {
                Step::NeedMore => break None,
                Step::Skip => {}
                Step::Command(args) => break Some(args),
            }
        };
        if r.is_none() {
            let held = self.buf.len() - self.head + self.mb.as_ref().map_or(0, |m| m.arg_bytes);
            if held > self.limits.max_query_buf {
                return Err(RespError::Protocol(
                    "client query buffer limit exceeded".into(),
                ));
            }
        }
        self.maybe_compact();
        Ok(r)
    }

    /// Bytes currently buffered but not yet consumed (for metrics/backpressure).
    pub fn buffered(&self) -> usize {
        self.buf.len() - self.head
    }

    /// Mark the command in flight as finished at `head + pos`.
    fn finish_frame(&mut self) {
        self.head += self.pos;
        self.pos = 0;
        self.scanned = 0;
    }

    /// Find the end of the line starting at the parse position, searching
    /// only bytes not searched before. `Ok(Some(i))` is the offset (relative
    /// to the parse position) of the `\n`.
    fn find_line(&mut self, what: &'static str) -> Result<Option<usize>, RespError> {
        let start = self.head + self.pos;
        let data = &self.buf[start..];
        let from = self.scanned.min(data.len());
        match data[from..].iter().position(|&b| b == b'\n') {
            Some(rel) => {
                let nl = from + rel;
                if nl > self.limits.max_inline {
                    return Err(RespError::Protocol(what.into()));
                }
                Ok(Some(nl))
            }
            None => {
                if data.len() > self.limits.max_inline {
                    return Err(RespError::Protocol(what.into()));
                }
                self.scanned = data.len();
                Ok(None)
            }
        }
    }

    /// Strict-CRLF line ending at `nl` (offset relative to the parse
    /// position); returns the content length.
    fn crlf_content(&self, nl: usize) -> Result<usize, RespError> {
        let start = self.head + self.pos;
        if nl == 0 || self.buf[start + nl - 1] != b'\r' {
            return Err(RespError::Protocol("expected CRLF".into()));
        }
        Ok(nl - 1)
    }

    fn step(&mut self) -> Result<Step, RespError> {
        if self.mb.is_none() {
            let Some(&first) = self.buf.get(self.head) else {
                return Ok(Step::NeedMore);
            };
            if first != b'*' {
                return self.step_inline();
            }
            return self.step_multibulk_header();
        }
        self.step_bulk()
    }

    /// Inline command: everything up to the next `\n`, split on ASCII
    /// whitespace. Accepts `\n` or `\r\n`.
    fn step_inline(&mut self) -> Result<Step, RespError> {
        let Some(nl) = self.find_line("too big inline request")? else {
            return Ok(Step::NeedMore);
        };
        let start = self.head;
        let mut end = nl;
        if end > 0 && self.buf[start + end - 1] == b'\r' {
            end -= 1;
        }
        let args: Vec<Vec<u8>> = self.buf[start..start + end]
            .split(|&b| b.is_ascii_whitespace())
            .filter(|tok| !tok.is_empty())
            .map(<[u8]>::to_vec)
            .collect();
        self.pos = nl + 1;
        self.finish_frame();
        Ok(if args.is_empty() {
            Step::Skip
        } else {
            Step::Command(args)
        })
    }

    /// `*N\r\n`
    fn step_multibulk_header(&mut self) -> Result<Step, RespError> {
        // The leading '*' is part of the line; search/consume it with it.
        let Some(nl) = self.find_line("too big mbulk count string")? else {
            return Ok(Step::NeedMore);
        };
        let content = self.crlf_content(nl)?;
        let start = self.head + self.pos;
        let count = parse_int(&self.buf[start + 1..start + content])?;
        if count < 0 {
            // *-1 (null array) is not a valid request: clients don't send nulls.
            return Err(RespError::Protocol("invalid multibulk length".into()));
        }
        let count = count as usize;
        if count > MAX_ARGS {
            return Err(RespError::TooLarge);
        }
        if self.restricted && count > UNAUTH_MAX_ARGS {
            return Err(RespError::Protocol(
                "unauthenticated multibulk length".into(),
            ));
        }
        self.pos += nl + 1;
        self.scanned = 0;
        if count == 0 {
            self.finish_frame();
            return Ok(Step::Skip);
        }
        self.mb = Some(Multibulk {
            remaining: count,
            args: Vec::with_capacity(count.min(1024)),
            bulk_len: None,
            arg_bytes: 0,
        });
        Ok(Step::Skip)
    }

    /// `$len\r\n<bytes>\r\n` for the next element of the multibulk in flight.
    fn step_bulk(&mut self) -> Result<Step, RespError> {
        let bulk_len = self.mb.as_ref().and_then(|m| m.bulk_len);
        let Some(blen) = bulk_len else {
            let start = self.head + self.pos;
            let Some(&first) = self.buf.get(start) else {
                return Ok(Step::NeedMore);
            };
            if first != b'$' {
                return Err(RespError::Protocol(format!(
                    "expected '$', got '{}'",
                    first as char
                )));
            }
            let Some(nl) = self.find_line("too big bulk count string")? else {
                return Ok(Step::NeedMore);
            };
            let content = self.crlf_content(nl)?;
            let blen = parse_int(&self.buf[start + 1..start + content])?;
            if blen < 0 {
                // $-1 (null bulk) inside a request is invalid.
                return Err(RespError::Protocol("invalid bulk length".into()));
            }
            let blen = blen as usize;
            if blen > self.limits.max_bulk {
                return Err(RespError::TooLarge);
            }
            if self.restricted && blen > UNAUTH_MAX_BULK {
                return Err(RespError::Protocol("unauthenticated bulk length".into()));
            }
            self.pos += nl + 1;
            self.scanned = 0;
            if let Some(m) = self.mb.as_mut() {
                m.bulk_len = Some(blen);
            }
            return Ok(Step::Skip);
        };
        // Need the payload plus its trailing CRLF.
        let start = self.head + self.pos;
        if start + blen + 2 > self.buf.len() {
            return Ok(Step::NeedMore);
        }
        if self.buf[start + blen] != b'\r' || self.buf[start + blen + 1] != b'\n' {
            return Err(RespError::Protocol("expected CRLF after bulk".into()));
        }
        let arg = self.buf[start..start + blen].to_vec();
        self.pos += blen + 2;
        let Some(m) = self.mb.as_mut() else {
            return Ok(Step::NeedMore);
        };
        m.arg_bytes += blen;
        m.args.push(arg);
        m.bulk_len = None;
        m.remaining -= 1;
        if m.remaining > 0 {
            return Ok(Step::Skip);
        }
        let args = std::mem::take(&mut m.args);
        self.mb = None;
        self.finish_frame();
        Ok(Step::Command(args))
    }

    /// Drop consumed bytes from the front of the buffer. Only once they are
    /// at least half of it: the bytes moved then never exceed the bytes
    /// consumed. Draining at a fixed threshold alone moved the whole
    /// remainder every `COMPACT_THRESHOLD` consumed bytes — quadratic in the
    /// size of one large pipelined feed.
    fn maybe_compact(&mut self) {
        if self.head == self.buf.len() {
            self.buf.clear();
            self.head = 0;
        } else if self.head >= COMPACT_THRESHOLD && self.head >= self.buf.len() - self.head {
            #[cfg(test)]
            {
                self.moved += self.buf.len() - self.head;
            }
            self.buf.drain(0..self.head);
            self.head = 0;
        }
    }
}

impl Default for RespParser {
    fn default() -> Self {
        Self::new()
    }
}

/// Outcome of one parser step.
enum Step {
    NeedMore,
    /// Progress made (or an empty frame skipped); call again.
    Skip,
    Command(Vec<Vec<u8>>),
}

/// Parse a signed base-10 integer from ASCII digits (optional leading `-`).
fn parse_int(s: &[u8]) -> Result<i64, RespError> {
    let (neg, digits) = match s.first() {
        Some(b'-') => (true, &s[1..]),
        _ => (false, s),
    };
    if digits.is_empty() {
        return Err(RespError::Protocol("invalid integer".into()));
    }
    let mut val: i64 = 0;
    for &b in digits {
        if !b.is_ascii_digit() {
            return Err(RespError::Protocol("invalid integer".into()));
        }
        val = val
            .checked_mul(10)
            .and_then(|v| v.checked_add((b - b'0') as i64))
            .ok_or_else(|| RespError::Protocol("integer overflow".into()))?;
    }
    Ok(if neg { -val } else { val })
}

/// Reply buffer capacity a connection keeps between flushes. Enough for a
/// burst of pipelined small replies; a larger reply grows the buffer for that
/// flush only (see [`ReplyBuf::reset`]). Kept small because every idle
/// connection holds this much: 10k connections pin at most 160 MiB.
pub const REPLY_RETAIN_BYTES: usize = 16 * 1024;

/// Reply serializer. RESP3-aware with automatic RESP2 downgrades.
///
/// Set [`resp3`](Self::resp3) from the connection's negotiated protocol
/// (`HELLO`). Each method appends one frame to an internal buffer; drain the
/// accumulated bytes with [`take`](Self::take).
#[derive(Debug)]
pub struct ReplyBuf {
    /// Whether to emit native RESP3 frames. When `false`, RESP2 downgrades are
    /// applied automatically.
    pub resp3: bool,
    buf: Vec<u8>,
}

impl ReplyBuf {
    /// Create an empty reply buffer for the given protocol version.
    pub fn new(resp3: bool) -> Self {
        ReplyBuf {
            resp3,
            buf: Vec::new(),
        }
    }

    /// Simple string: `+s\r\n`.
    pub fn simple(&mut self, s: &str) {
        self.buf.push(b'+');
        self.buf.extend_from_slice(s.as_bytes());
        self.crlf();
    }

    /// Error: `-msg\r\n`. `msg` must already include the error code, e.g.
    /// `"ERR unknown command"`.
    pub fn error(&mut self, msg: &str) {
        self.buf.push(b'-');
        self.buf.extend_from_slice(msg.as_bytes());
        self.crlf();
    }

    /// Integer: `:i\r\n`.
    pub fn int(&mut self, i: i64) {
        self.buf.push(b':');
        self.write_i64(i);
        self.crlf();
    }

    /// Bulk string: `$len\r\n<bytes>\r\n`.
    pub fn bulk(&mut self, b: &[u8]) {
        self.header(b'$', b.len());
        self.buf.extend_from_slice(b);
        self.crlf();
    }

    /// Bulk string from a `&str` (convenience over [`bulk`](Self::bulk)).
    pub fn bulk_str(&mut self, s: &str) {
        self.bulk(s.as_bytes());
    }

    /// Null. RESP3: `_\r\n`. RESP2: `$-1\r\n`.
    pub fn null(&mut self) {
        if self.resp3 {
            self.buf.extend_from_slice(b"_\r\n");
        } else {
            self.buf.extend_from_slice(b"$-1\r\n");
        }
    }

    /// Null array. RESP3: `_\r\n`. RESP2: `*-1\r\n`.
    pub fn null_array(&mut self) {
        if self.resp3 {
            self.buf.extend_from_slice(b"_\r\n");
        } else {
            self.buf.extend_from_slice(b"*-1\r\n");
        }
    }

    /// Array header only: `*len\r\n`. Caller emits `len` elements after.
    pub fn array(&mut self, len: usize) {
        self.header(b'*', len);
    }

    /// Map header. RESP3: `%pairs\r\n`. RESP2: `*(2*pairs)\r\n` (flat array).
    /// Caller emits `2*pairs` elements (key, value, …) after.
    pub fn map(&mut self, pairs: usize) {
        if self.resp3 {
            self.header(b'%', pairs);
        } else {
            self.header(b'*', pairs * 2);
        }
    }

    /// Set header. RESP3: `~len\r\n`. RESP2: `*len\r\n`.
    pub fn set(&mut self, len: usize) {
        if self.resp3 {
            self.header(b'~', len);
        } else {
            self.header(b'*', len);
        }
    }

    /// Push header. RESP3: `>len\r\n`. RESP2: `*len\r\n`.
    pub fn push(&mut self, len: usize) {
        if self.resp3 {
            self.header(b'>', len);
        } else {
            self.header(b'*', len);
        }
    }

    /// Double. RESP3: `,f\r\n`. RESP2: bulk string of the same formatting.
    ///
    /// Formatted like Redis: no trailing `.0` for integral values, `inf` /
    /// `-inf` for infinities, `nan` for NaN.
    pub fn double(&mut self, f: f64) {
        let s = fmt_double(f);
        if self.resp3 {
            self.buf.push(b',');
            self.buf.extend_from_slice(s.as_bytes());
            self.crlf();
        } else {
            self.bulk_str(&s);
        }
    }

    /// Boolean. RESP3: `#t\r\n` / `#f\r\n`. RESP2: `:1\r\n` / `:0\r\n`.
    pub fn boolean(&mut self, b: bool) {
        if self.resp3 {
            self.buf
                .extend_from_slice(if b { b"#t\r\n" } else { b"#f\r\n" });
        } else {
            self.buf
                .extend_from_slice(if b { b":1\r\n" } else { b":0\r\n" });
        }
    }

    /// Verbatim string. RESP3: `=len\r\ntxt:s\r\n` (len counts the `txt:`
    /// prefix). RESP2: plain bulk string.
    pub fn verbatim(&mut self, s: &str) {
        if self.resp3 {
            self.header(b'=', s.len() + 4);
            self.buf.extend_from_slice(b"txt:");
            self.buf.extend_from_slice(s.as_bytes());
            self.crlf();
        } else {
            self.bulk_str(s);
        }
    }

    /// Whether nothing has been serialized yet.
    pub fn is_empty(&self) -> bool {
        self.buf.is_empty()
    }

    /// Bytes serialized so far.
    pub fn len(&self) -> usize {
        self.buf.len()
    }

    /// Drain and return everything serialized so far, leaving the buffer empty.
    pub fn take(&mut self) -> Vec<u8> {
        std::mem::take(&mut self.buf)
    }

    /// Empty the buffer after its bytes were written out, keeping the
    /// allocation for the next replies unless it grew past `max_retain`
    /// bytes, in which case it is freed. A server that writes
    /// [`as_slice`](Self::as_slice) and then calls this does not regrow the
    /// buffer from empty for every flush.
    pub fn reset(&mut self, max_retain: usize) {
        if self.buf.capacity() > max_retain {
            self.buf = Vec::new();
        } else {
            self.buf.clear();
        }
    }

    /// Append pre-serialized RESP bytes (e.g. replies produced by a
    /// concurrent dispatcher) verbatim.
    pub fn extend_raw(&mut self, bytes: &[u8]) {
        self.buf.extend_from_slice(bytes);
    }

    /// Borrow the bytes serialized so far without draining.
    pub fn as_slice(&self) -> &[u8] {
        &self.buf
    }

    fn header(&mut self, prefix: u8, n: usize) {
        self.buf.push(prefix);
        self.write_usize(n);
        self.crlf();
    }

    fn crlf(&mut self) {
        self.buf.extend_from_slice(b"\r\n");
    }

    fn write_i64(&mut self, i: i64) {
        let mut tmp = itoa_buf();
        self.buf.extend_from_slice(fmt_i64(i, &mut tmp));
    }

    fn write_usize(&mut self, n: usize) {
        self.write_i64(n as i64);
    }
}

/// A stack scratch buffer large enough for any base-10 i64 (`-` + 19 digits).
fn itoa_buf() -> [u8; 20] {
    [0u8; 20]
}

/// Format `i` into `buf` and return the written slice. Avoids a heap
/// allocation on the reply hot path.
fn fmt_i64(i: i64, buf: &mut [u8; 20]) -> &[u8] {
    // Work with the magnitude as u64 to handle i64::MIN without overflow.
    let neg = i < 0;
    let mut mag = if neg {
        (i as i128).unsigned_abs() as u64
    } else {
        i as u64
    };
    let mut idx = buf.len();
    loop {
        idx -= 1;
        buf[idx] = b'0' + (mag % 10) as u8;
        mag /= 10;
        if mag == 0 {
            break;
        }
    }
    if neg {
        idx -= 1;
        buf[idx] = b'-';
    }
    &buf[idx..]
}

/// Redis-compatible double formatting.
fn fmt_double(f: f64) -> String {
    if f.is_nan() {
        "nan".to_string()
    } else if f.is_infinite() {
        if f > 0.0 {
            "inf".to_string()
        } else {
            "-inf".to_string()
        }
    } else {
        // Rust's default `{}` renders integral values without a trailing `.0`
        // (e.g. `3`, not `3.0`) and uses the shortest round-tripping form.
        format!("{}", f)
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn reset_keeps_small_buffers_and_frees_large_ones() {
        let mut out = ReplyBuf::new(false);
        out.bulk(b"hello");
        let cap = out.buf.capacity();
        out.reset(REPLY_RETAIN_BYTES);
        assert!(out.is_empty());
        assert_eq!(out.buf.capacity(), cap);
        out.bulk(b"hi");
        assert_eq!(out.as_slice(), b"$2\r\nhi\r\n");

        out.bulk(&vec![b'x'; REPLY_RETAIN_BYTES + 1]);
        out.reset(REPLY_RETAIN_BYTES);
        assert!(out.is_empty());
        assert_eq!(out.buf.capacity(), 0);
        out.int(7);
        assert_eq!(out.as_slice(), b":7\r\n");

        // A 40 KiB reply (capacity grows to 64 KiB) is not kept.
        out.reset(REPLY_RETAIN_BYTES);
        out.bulk(&vec![b'y'; 40 * 1024]);
        out.reset(REPLY_RETAIN_BYTES);
        assert_eq!(out.buf.capacity(), 0);

        // A burst of small pipelined replies keeps its buffer.
        for _ in 0..100 {
            out.bulk(&[b'z'; 100]);
        }
        let cap = out.buf.capacity();
        assert!(cap <= REPLY_RETAIN_BYTES, "capacity {cap}");
        out.reset(REPLY_RETAIN_BYTES);
        assert_eq!(out.buf.capacity(), cap);
    }

    use super::*;

    // ---- ReplyBuf goldens: RESP2 vs RESP3 ----

    fn r3() -> ReplyBuf {
        ReplyBuf::new(true)
    }
    fn r2() -> ReplyBuf {
        ReplyBuf::new(false)
    }

    #[test]
    fn simple_and_error() {
        let mut b = r3();
        b.simple("OK");
        assert_eq!(b.as_slice(), b"+OK\r\n");
        let mut b = r2();
        b.error("ERR bad thing");
        assert_eq!(b.as_slice(), b"-ERR bad thing\r\n");
    }

    #[test]
    fn integers() {
        let mut b = r3();
        b.int(0);
        b.int(42);
        b.int(-1);
        b.int(i64::MIN);
        b.int(i64::MAX);
        assert_eq!(
            b.take(),
            format!(":0\r\n:42\r\n:-1\r\n:{}\r\n:{}\r\n", i64::MIN, i64::MAX).into_bytes()
        );
    }

    #[test]
    fn bulk_strings() {
        let mut b = r3();
        b.bulk(b"hello");
        assert_eq!(b.as_slice(), b"$5\r\nhello\r\n");
        let mut b = r3();
        b.bulk(b"");
        assert_eq!(b.as_slice(), b"$0\r\n\r\n");
        let mut b = r3();
        b.bulk(b"a\r\nb");
        assert_eq!(b.as_slice(), b"$4\r\na\r\nb\r\n");
    }

    #[test]
    fn nulls() {
        let mut b = r3();
        b.null();
        assert_eq!(b.as_slice(), b"_\r\n");
        let mut b = r2();
        b.null();
        assert_eq!(b.as_slice(), b"$-1\r\n");

        let mut b = r3();
        b.null_array();
        assert_eq!(b.as_slice(), b"_\r\n");
        let mut b = r2();
        b.null_array();
        assert_eq!(b.as_slice(), b"*-1\r\n");
    }

    #[test]
    fn arrays_maps_sets_push() {
        let mut b = r3();
        b.array(3);
        assert_eq!(b.as_slice(), b"*3\r\n");

        let mut b = r3();
        b.map(2);
        assert_eq!(b.as_slice(), b"%2\r\n");
        let mut b = r2();
        b.map(2);
        assert_eq!(b.as_slice(), b"*4\r\n");

        let mut b = r3();
        b.set(3);
        assert_eq!(b.as_slice(), b"~3\r\n");
        let mut b = r2();
        b.set(3);
        assert_eq!(b.as_slice(), b"*3\r\n");

        let mut b = r3();
        b.push(2);
        assert_eq!(b.as_slice(), b">2\r\n");
        let mut b = r2();
        b.push(2);
        assert_eq!(b.as_slice(), b"*2\r\n");
    }

    #[test]
    fn booleans() {
        let mut b = r3();
        b.boolean(true);
        b.boolean(false);
        assert_eq!(b.as_slice(), b"#t\r\n#f\r\n");
        let mut b = r2();
        b.boolean(true);
        b.boolean(false);
        assert_eq!(b.as_slice(), b":1\r\n:0\r\n");
    }

    #[test]
    fn doubles_resp3() {
        let cases: &[(f64, &str)] = &[
            (3.0, ",3\r\n"),
            (3.5, ",3.5\r\n"),
            (-0.5, ",-0.5\r\n"),
            (0.0, ",0\r\n"),
            (f64::INFINITY, ",inf\r\n"),
            (f64::NEG_INFINITY, ",-inf\r\n"),
            (f64::NAN, ",nan\r\n"),
        ];
        for (f, want) in cases {
            let mut b = r3();
            b.double(*f);
            assert_eq!(b.as_slice(), want.as_bytes(), "double {f} resp3");
        }
    }

    #[test]
    fn doubles_resp2_are_bulk() {
        let mut b = r2();
        b.double(3.0);
        assert_eq!(b.as_slice(), b"$1\r\n3\r\n");
        let mut b = r2();
        b.double(3.25);
        assert_eq!(b.as_slice(), b"$4\r\n3.25\r\n");
        let mut b = r2();
        b.double(f64::INFINITY);
        assert_eq!(b.as_slice(), b"$3\r\ninf\r\n");
    }

    #[test]
    fn verbatim_strings() {
        let mut b = r3();
        b.verbatim("hello");
        assert_eq!(b.as_slice(), b"=9\r\ntxt:hello\r\n");
        let mut b = r2();
        b.verbatim("hello");
        assert_eq!(b.as_slice(), b"$5\r\nhello\r\n");
    }

    #[test]
    fn take_and_len_and_empty() {
        let mut b = r3();
        assert!(b.is_empty());
        assert_eq!(b.len(), 0);
        b.simple("OK");
        assert_eq!(b.len(), 5);
        assert!(!b.is_empty());
        let out = b.take();
        assert_eq!(out, b"+OK\r\n");
        assert!(b.is_empty());
        assert_eq!(b.len(), 0);
    }

    // ---- parser unit tests (more in tests/parser.rs) ----

    #[test]
    fn basic_multibulk() {
        let mut p = RespParser::new();
        p.feed(b"*2\r\n$3\r\nGET\r\n$3\r\nfoo\r\n");
        let cmd = p.next_command().unwrap().unwrap();
        assert_eq!(cmd, vec![b"GET".to_vec(), b"foo".to_vec()]);
        assert_eq!(p.next_command().unwrap(), None);
        assert_eq!(p.buffered(), 0);
    }

    #[test]
    fn incomplete_returns_none() {
        let mut p = RespParser::new();
        p.feed(b"*2\r\n$3\r\nGET\r\n$3\r\nfo");
        assert_eq!(p.next_command().unwrap(), None);
        assert!(p.buffered() > 0);
    }

    #[test]
    fn empty_array_is_skipped() {
        let mut p = RespParser::new();
        p.feed(b"*0\r\n*1\r\n$4\r\nPING\r\n");
        let cmd = p.next_command().unwrap().unwrap();
        assert_eq!(cmd, vec![b"PING".to_vec()]);
    }

    #[test]
    fn oversized_bulk_rejected() {
        let mut p = RespParser::new();
        p.feed(format!("*1\r\n${}\r\n", MAX_BULK + 1).as_bytes());
        assert_eq!(p.next_command(), Err(RespError::TooLarge));
    }

    #[test]
    fn oversized_argc_rejected() {
        let mut p = RespParser::new();
        p.feed(format!("*{}\r\n", MAX_ARGS + 1).as_bytes());
        assert_eq!(p.next_command(), Err(RespError::TooLarge));
    }

    #[test]
    fn null_bulk_in_request_is_protocol_error() {
        let mut p = RespParser::new();
        p.feed(b"*1\r\n$-1\r\n");
        assert!(matches!(p.next_command(), Err(RespError::Protocol(_))));
    }

    /// Regression: compaction at a fixed 8 KiB threshold moved the whole
    /// unparsed remainder each time, so one large pipelined feed (a REPLICAOF
    /// stream's leftover, a client writing megabytes at once) cost
    /// O(feed² / 8 KiB) memmove. The bytes moved must stay below the bytes fed.
    #[test]
    fn compaction_is_amortized_for_one_large_feed() {
        let cmd = b"*3\r\n$3\r\nSET\r\n$3\r\nkey\r\n$5\r\nvalue\r\n";
        let n = 200_000;
        let mut p = RespParser::new();
        p.feed(&cmd.repeat(n));
        let mut got = 0;
        while let Some(args) = p.next_command().unwrap() {
            assert_eq!(args[0], b"SET");
            got += 1;
        }
        assert_eq!(got, n);
        assert_eq!(p.buffered(), 0);
        let fed = cmd.len() * n;
        assert!(
            p.moved <= fed,
            "compaction moved {} bytes for {fed} fed",
            p.moved
        );
    }

    #[test]
    fn negative_multibulk_is_protocol_error() {
        let mut p = RespParser::new();
        p.feed(b"*-1\r\n");
        assert!(matches!(p.next_command(), Err(RespError::Protocol(_))));
    }
}
