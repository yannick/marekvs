//! Command results, decoupled from the wire: handlers build `Reply`, the
//! connection layer serializes it into a RESP2/RESP3 `ReplyBuf`.

use marekvs_resp::ReplyBuf;

#[derive(Debug, Clone, PartialEq)]
pub enum Reply {
    Simple(&'static str),
    SimpleOwned(String),
    Err(String),
    Int(i64),
    Bulk(Vec<u8>),
    Null,
    NullArray,
    Array(Vec<Reply>),
    Map(Vec<(Reply, Reply)>),
    /// A keyed reply that RESP3 sends as a map and RESP2 as an array of
    /// `[key, value]` pairs — the shape of `XREAD` / `XREADGROUP` (a plain
    /// [`Reply::Map`] flattens to `[k1, v1, k2, v2]` in RESP2 instead).
    PairMap(Vec<(Reply, Reply)>),
    Set(Vec<Reply>),
    Double(f64),
    Bool(bool),
    Verbatim(String),
    /// Nothing is written (e.g. handled out-of-band, like SUBSCRIBE frames).
    None,
}

impl Reply {
    pub fn ok() -> Reply {
        Reply::Simple("OK")
    }

    pub fn err(msg: impl Into<String>) -> Reply {
        Reply::Err(msg.into())
    }

    pub fn wrongtype() -> Reply {
        Reply::Err("WRONGTYPE Operation against a key holding the wrong kind of value".into())
    }

    pub fn wrong_args(cmd: &str) -> Reply {
        Reply::Err(format!(
            "ERR wrong number of arguments for '{}' command",
            cmd.to_lowercase()
        ))
    }

    pub fn not_int() -> Reply {
        Reply::Err("ERR value is not an integer or out of range".into())
    }

    pub fn not_float() -> Reply {
        Reply::Err("ERR value is not a valid float".into())
    }

    pub fn syntax() -> Reply {
        Reply::Err("ERR syntax error".into())
    }

    pub fn bulk_str(s: impl Into<String>) -> Reply {
        Reply::Bulk(s.into().into_bytes())
    }

    pub fn write(self, out: &mut ReplyBuf) {
        match self {
            Reply::Simple(s) => out.simple(s),
            Reply::SimpleOwned(s) => out.simple(&s),
            Reply::Err(e) => out.error(&e),
            Reply::Int(i) => out.int(i),
            Reply::Bulk(b) => out.bulk(&b),
            Reply::Null => out.null(),
            Reply::NullArray => out.null_array(),
            Reply::Array(items) => {
                out.array(items.len());
                for item in items {
                    item.write(out);
                }
            }
            Reply::Map(pairs) => {
                out.map(pairs.len());
                for (k, v) in pairs {
                    k.write(out);
                    v.write(out);
                }
            }
            Reply::PairMap(pairs) => {
                if out.resp3 {
                    out.map(pairs.len());
                } else {
                    out.array(pairs.len());
                }
                for (k, v) in pairs {
                    if !out.resp3 {
                        out.array(2);
                    }
                    k.write(out);
                    v.write(out);
                }
            }
            Reply::Set(items) => {
                out.set(items.len());
                for item in items {
                    item.write(out);
                }
            }
            Reply::Double(f) => out.double(f),
            Reply::Bool(b) => out.boolean(b),
            Reply::Verbatim(s) => out.verbatim(&s),
            Reply::None => {}
        }
    }
}

// ---------------------------------------------------------------------------
// Wire form for forwarded commands
// ---------------------------------------------------------------------------
//
// A consumer-group command forwarded to the stream's primary home comes back
// as a `Reply`, not as RESP bytes, so the client's node can still render it
// in the client's protocol (RESP2 or RESP3) and merge per-stream results.
// One tag byte per node, then varint lengths / big-endian scalars.

const W_SIMPLE: u8 = 1;
const W_ERR: u8 = 2;
const W_INT: u8 = 3;
const W_BULK: u8 = 4;
const W_NULL: u8 = 5;
const W_NULL_ARRAY: u8 = 6;
const W_ARRAY: u8 = 7;
const W_MAP: u8 = 8;
const W_PAIR_MAP: u8 = 9;
const W_SET: u8 = 10;
const W_DOUBLE: u8 = 11;
const W_BOOL: u8 = 12;
const W_VERBATIM: u8 = 13;
const W_NONE: u8 = 14;

/// Deepest nesting [`Reply::decode_wire`] accepts; replies built by command
/// handlers are a handful of levels deep.
const W_MAX_DEPTH: usize = 32;

fn w_varint(out: &mut Vec<u8>, mut v: u64) {
    loop {
        let b = (v & 0x7F) as u8;
        v >>= 7;
        if v == 0 {
            out.push(b);
            return;
        }
        out.push(b | 0x80);
    }
}

fn w_bytes(out: &mut Vec<u8>, b: &[u8]) {
    w_varint(out, b.len() as u64);
    out.extend_from_slice(b);
}

struct WireReader<'a>(&'a [u8]);

impl WireReader<'_> {
    fn u8(&mut self) -> Option<u8> {
        let (&b, rest) = self.0.split_first()?;
        self.0 = rest;
        Some(b)
    }
    fn varint(&mut self) -> Option<u64> {
        let mut v = 0u64;
        for shift in (0..64).step_by(7) {
            let b = self.u8()?;
            v |= u64::from(b & 0x7F) << shift;
            if b & 0x80 == 0 {
                return Some(v);
            }
        }
        None
    }
    fn bytes(&mut self) -> Option<Vec<u8>> {
        let n = usize::try_from(self.varint()?).ok()?;
        if n > self.0.len() {
            return None;
        }
        let (head, rest) = self.0.split_at(n);
        self.0 = rest;
        Some(head.to_vec())
    }
    fn string(&mut self) -> Option<String> {
        String::from_utf8(self.bytes()?).ok()
    }
    fn u64(&mut self) -> Option<u64> {
        let (head, rest) = self.0.split_first_chunk::<8>()?;
        self.0 = rest;
        Some(u64::from_be_bytes(*head))
    }
    /// A container length, bounded by the bytes left (every item takes at
    /// least one), so a corrupt length cannot reserve unbounded memory.
    fn len(&mut self) -> Option<usize> {
        let n = usize::try_from(self.varint()?).ok()?;
        (n <= self.0.len()).then_some(n)
    }
}

impl Reply {
    /// Encode for a forwarded-command response (see [`Reply::decode_wire`]).
    pub fn encode_wire(&self) -> Vec<u8> {
        let mut out = Vec::new();
        self.encode_wire_to(&mut out);
        out
    }

    fn encode_wire_to(&self, out: &mut Vec<u8>) {
        match self {
            Reply::Simple(s) => {
                out.push(W_SIMPLE);
                w_bytes(out, s.as_bytes());
            }
            Reply::SimpleOwned(s) => {
                out.push(W_SIMPLE);
                w_bytes(out, s.as_bytes());
            }
            Reply::Err(e) => {
                out.push(W_ERR);
                w_bytes(out, e.as_bytes());
            }
            Reply::Int(i) => {
                out.push(W_INT);
                out.extend_from_slice(&i.to_be_bytes());
            }
            Reply::Bulk(b) => {
                out.push(W_BULK);
                w_bytes(out, b);
            }
            Reply::Null => out.push(W_NULL),
            Reply::NullArray => out.push(W_NULL_ARRAY),
            Reply::Array(items) | Reply::Set(items) => {
                out.push(if matches!(self, Reply::Set(_)) {
                    W_SET
                } else {
                    W_ARRAY
                });
                w_varint(out, items.len() as u64);
                for item in items {
                    item.encode_wire_to(out);
                }
            }
            Reply::Map(pairs) | Reply::PairMap(pairs) => {
                out.push(if matches!(self, Reply::Map(_)) {
                    W_MAP
                } else {
                    W_PAIR_MAP
                });
                w_varint(out, pairs.len() as u64);
                for (k, v) in pairs {
                    k.encode_wire_to(out);
                    v.encode_wire_to(out);
                }
            }
            Reply::Double(f) => {
                out.push(W_DOUBLE);
                out.extend_from_slice(&f.to_bits().to_be_bytes());
            }
            Reply::Bool(b) => {
                out.push(W_BOOL);
                out.push(u8::from(*b));
            }
            Reply::Verbatim(s) => {
                out.push(W_VERBATIM);
                w_bytes(out, s.as_bytes());
            }
            Reply::None => out.push(W_NONE),
        }
    }

    /// Decode [`Reply::encode_wire`] output. `None` on malformed input,
    /// trailing bytes, or nesting deeper than any handler produces.
    pub fn decode_wire(buf: &[u8]) -> Option<Reply> {
        let mut r = WireReader(buf);
        let reply = Self::decode_wire_from(&mut r, 0)?;
        r.0.is_empty().then_some(reply)
    }

    fn decode_wire_from(r: &mut WireReader<'_>, depth: usize) -> Option<Reply> {
        if depth > W_MAX_DEPTH {
            return None;
        }
        Some(match r.u8()? {
            W_SIMPLE => Reply::SimpleOwned(r.string()?),
            W_ERR => Reply::Err(r.string()?),
            W_INT => Reply::Int(r.u64()? as i64),
            W_BULK => Reply::Bulk(r.bytes()?),
            W_NULL => Reply::Null,
            W_NULL_ARRAY => Reply::NullArray,
            tag @ (W_ARRAY | W_SET) => {
                let n = r.len()?;
                let mut items = Vec::with_capacity(n);
                for _ in 0..n {
                    items.push(Self::decode_wire_from(r, depth + 1)?);
                }
                if tag == W_SET {
                    Reply::Set(items)
                } else {
                    Reply::Array(items)
                }
            }
            tag @ (W_MAP | W_PAIR_MAP) => {
                let n = r.len()?;
                let mut pairs = Vec::with_capacity(n);
                for _ in 0..n {
                    let k = Self::decode_wire_from(r, depth + 1)?;
                    let v = Self::decode_wire_from(r, depth + 1)?;
                    pairs.push((k, v));
                }
                if tag == W_MAP {
                    Reply::Map(pairs)
                } else {
                    Reply::PairMap(pairs)
                }
            }
            W_DOUBLE => Reply::Double(f64::from_bits(r.u64()?)),
            W_BOOL => Reply::Bool(r.u8()? != 0),
            W_VERBATIM => Reply::Verbatim(r.string()?),
            W_NONE => Reply::None,
            _ => return None,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn render(r: Reply, resp3: bool) -> Vec<u8> {
        let mut out = ReplyBuf::new(resp3);
        r.write(&mut out);
        out.take()
    }

    #[test]
    fn pair_map_is_a_map_in_resp3_and_pairs_in_resp2() {
        let r = Reply::PairMap(vec![(
            Reply::bulk_str("s"),
            Reply::Array(vec![Reply::Int(1)]),
        )]);
        assert_eq!(
            render(r.clone(), true),
            b"%1\r\n$1\r\ns\r\n*1\r\n:1\r\n".to_vec()
        );
        assert_eq!(
            render(r, false),
            b"*1\r\n*2\r\n$1\r\ns\r\n*1\r\n:1\r\n".to_vec()
        );
    }

    #[test]
    fn wire_roundtrip_preserves_every_variant() {
        let r = Reply::Array(vec![
            Reply::Simple("OK"),
            Reply::Err("NOGROUP x".into()),
            Reply::Int(-7),
            Reply::Bulk(b"\x00bin".to_vec()),
            Reply::Null,
            Reply::NullArray,
            Reply::Map(vec![(
                Reply::bulk_str("k"),
                Reply::Set(vec![Reply::Int(1)]),
            )]),
            Reply::PairMap(vec![(Reply::bulk_str("s"), Reply::Array(vec![]))]),
            Reply::Double(1.5),
            Reply::Bool(true),
            Reply::Verbatim("txt".into()),
            Reply::None,
        ]);
        let back = Reply::decode_wire(&r.encode_wire()).unwrap();
        // Simple(&'static) comes back owned; render both to compare.
        assert_eq!(render(back.clone(), true), render(r.clone(), true));
        assert_eq!(render(back, false), render(r, false));
    }

    #[test]
    fn wire_rejects_garbage() {
        assert!(Reply::decode_wire(&[]).is_none());
        assert!(Reply::decode_wire(&[99]).is_none());
        assert!(Reply::decode_wire(&[W_ARRAY, 0xFF, 0xFF, 0xFF, 0x0F]).is_none());
        let mut trailing = Reply::Int(1).encode_wire();
        trailing.push(0);
        assert!(Reply::decode_wire(&trailing).is_none());
        let deep = [W_ARRAY, 1].repeat(64);
        assert!(Reply::decode_wire(&deep).is_none());
    }
}
