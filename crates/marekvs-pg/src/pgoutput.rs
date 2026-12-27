//! Decoder for the `pgoutput` messages of protocol version 1
//! (PostgreSQL docs, "Logical Replication Message Formats"). The replication
//! client handles Begin, Commit and logical decoding messages itself.

use bytes::{Buf, Bytes};

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
#[error("malformed pgoutput message: {0}")]
pub struct DecodeError(&'static str);

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Relation {
    pub id: u32,
    pub schema: String,
    pub name: String,
    pub columns: Vec<RelColumn>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RelColumn {
    pub name: String,
    pub type_oid: u32,
}

/// One column of a row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Cell {
    Null,
    /// A TOASTed value the change did not touch; the value is not sent.
    Unchanged,
    Text(Bytes),
}

pub type Tuple = Vec<Cell>;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Message {
    Relation(Relation),
    Insert {
        rel: u32,
        new: Tuple,
    },
    Update {
        rel: u32,
        old: Option<Tuple>,
        new: Tuple,
    },
    Delete {
        rel: u32,
        old: Tuple,
    },
    Truncate {
        rels: Vec<u32>,
    },
    /// Origin and Type: nothing to do.
    Other,
}

struct Reader(Bytes);

impl Reader {
    fn need(&self, n: usize) -> Result<(), DecodeError> {
        if self.0.remaining() < n {
            return Err(DecodeError("truncated"));
        }
        Ok(())
    }
    fn u8(&mut self) -> Result<u8, DecodeError> {
        self.need(1)?;
        Ok(self.0.get_u8())
    }
    fn count(&mut self) -> Result<usize, DecodeError> {
        self.need(2)?;
        usize::try_from(self.0.get_i16()).map_err(|_| DecodeError("negative count"))
    }
    fn u32(&mut self) -> Result<u32, DecodeError> {
        self.need(4)?;
        Ok(self.0.get_u32())
    }
    fn text(&mut self) -> Result<String, DecodeError> {
        let end = self
            .0
            .iter()
            .position(|b| *b == 0)
            .ok_or(DecodeError("unterminated string"))?;
        let s = self.0.split_to(end);
        self.0.advance(1);
        String::from_utf8(s.to_vec()).map_err(|_| DecodeError("name is not UTF-8"))
    }
    fn tuple(&mut self) -> Result<Tuple, DecodeError> {
        let n = self.count()?;
        let mut out = Vec::with_capacity(n);
        for _ in 0..n {
            out.push(match self.u8()? {
                b'n' => Cell::Null,
                b'u' => Cell::Unchanged,
                b't' => {
                    let len = self.u32()? as usize;
                    self.need(len)?;
                    Cell::Text(self.0.split_to(len))
                }
                b'b' => return Err(DecodeError("binary value was not requested")),
                _ => return Err(DecodeError("unknown column kind")),
            });
        }
        Ok(out)
    }
}

pub fn decode(data: Bytes) -> Result<Message, DecodeError> {
    let mut r = Reader(data);
    let msg = match r.u8()? {
        b'R' => {
            let id = r.u32()?;
            let schema = match r.text()? {
                s if s.is_empty() => "pg_catalog".to_string(),
                s => s,
            };
            let name = r.text()?;
            r.u8()?; // replica identity setting
            let n = r.count()?;
            let mut columns = Vec::with_capacity(n);
            for _ in 0..n {
                r.u8()?; // key flag
                let name = r.text()?;
                let type_oid = r.u32()?;
                r.u32()?; // type modifier
                columns.push(RelColumn { name, type_oid });
            }
            Message::Relation(Relation {
                id,
                schema,
                name,
                columns,
            })
        }
        b'I' => {
            let rel = r.u32()?;
            if r.u8()? != b'N' {
                return Err(DecodeError("insert without a new row"));
            }
            Message::Insert {
                rel,
                new: r.tuple()?,
            }
        }
        b'U' => {
            let rel = r.u32()?;
            let mut kind = r.u8()?;
            let mut old = None;
            if matches!(kind, b'K' | b'O') {
                old = Some(r.tuple()?);
                kind = r.u8()?;
            }
            if kind != b'N' {
                return Err(DecodeError("update without a new row"));
            }
            Message::Update {
                rel,
                old,
                new: r.tuple()?,
            }
        }
        b'D' => {
            let rel = r.u32()?;
            if !matches!(r.u8()?, b'K' | b'O') {
                return Err(DecodeError("delete without an old row"));
            }
            Message::Delete {
                rel,
                old: r.tuple()?,
            }
        }
        b'T' => {
            let n = r.u32()? as usize;
            r.u8()?; // CASCADE / RESTART IDENTITY
            r.need(n.saturating_mul(4))?;
            Message::Truncate {
                rels: (0..n).map(|_| r.u32()).collect::<Result<_, _>>()?,
            }
        }
        b'O' | b'Y' => Message::Other,
        _ => return Err(DecodeError("unknown message type")),
    };
    Ok(msg)
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    fn tuple(cells: &[Cell]) -> Vec<u8> {
        let mut b = (cells.len() as i16).to_be_bytes().to_vec();
        for c in cells {
            match c {
                Cell::Null => b.push(b'n'),
                Cell::Unchanged => b.push(b'u'),
                Cell::Text(t) => {
                    b.push(b't');
                    b.extend((t.len() as i32).to_be_bytes());
                    b.extend_from_slice(t);
                }
            }
        }
        b
    }

    fn cell() -> impl Strategy<Value = Cell> {
        prop_oneof![
            Just(Cell::Null),
            Just(Cell::Unchanged),
            proptest::collection::vec(any::<u8>(), 0..40).prop_map(|v| Cell::Text(v.into())),
        ]
    }

    #[test]
    fn relation() {
        let mut b = vec![b'R'];
        b.extend(9u32.to_be_bytes());
        b.extend(b"public\0users\0d");
        b.extend(1i16.to_be_bytes());
        b.push(1);
        b.extend(b"id\0");
        b.extend(23u32.to_be_bytes());
        b.extend((-1i32).to_be_bytes());
        let Message::Relation(r) = decode(b.into()).unwrap() else {
            panic!()
        };
        assert_eq!(
            (r.id, r.schema.as_str(), r.name.as_str()),
            (9, "public", "users")
        );
        assert_eq!(
            r.columns,
            [RelColumn {
                name: "id".into(),
                type_oid: 23
            }]
        );
    }

    #[test]
    fn truncate_count_is_bounded() {
        let mut b = vec![b'T'];
        b.extend(u32::MAX.to_be_bytes());
        b.push(0);
        assert!(decode(b.into()).is_err());
    }

    proptest! {
        #[test]
        fn update_roundtrip(old in proptest::option::of(proptest::collection::vec(cell(), 0..8)),
                            new in proptest::collection::vec(cell(), 0..8)) {
            let mut b = vec![b'U', 0, 0, 0, 5];
            if let Some(o) = &old { b.push(b'O'); b.extend(tuple(o)); }
            b.push(b'N');
            b.extend(tuple(&new));
            prop_assert_eq!(decode(b.into()).unwrap(), Message::Update { rel: 5, old, new });
        }

        #[test]
        fn garbage_never_panics(b in proptest::collection::vec(any::<u8>(), 0..200)) {
            let _ = decode(b.into());
        }
    }
}
