//! From PostgreSQL rows to marekvs keys and values.

use bytes::Bytes;
use marekvs_core::envelope::head;
use serde_json::Value;

use crate::config::{Format, Table};
use crate::pgoutput::{Cell, Relation};
use crate::sql;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Column {
    pub name: String,
    pub type_oid: u32,
}

/// A configured table as the database has it.
#[derive(Debug, Clone)]
pub struct TableInfo {
    pub cfg: Table,
    pub oid: u32,
    pub partitioned: bool,
    /// The replicated columns, in the order the initial copy selects them.
    pub columns: Vec<Column>,
    /// The publication's row filter, as PostgreSQL prints it.
    pub filter: Option<String>,
}

/// How the tuples of one relation message (or of the copy) map to keys.
#[derive(Debug)]
pub struct Layout {
    pub table: TableInfo,
    /// By tuple position; `None` for a column that is not wanted.
    columns: Vec<Option<Column>>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Op {
    /// The row is now `cells`; `moved` when its key was another one before.
    Put {
        key: Vec<u8>,
        cells: Vec<Cell>,
        moved: bool,
    },
    Delete {
        key: Vec<u8>,
    },
}

impl Op {
    pub fn key(&self) -> &[u8] {
        match self {
            Op::Put { key, .. } | Op::Delete { key } => key,
        }
    }

    pub fn size(&self) -> usize {
        match self {
            Op::Delete { key } => key.len(),
            Op::Put { key, cells, .. } => {
                key.len()
                    + cells
                        .iter()
                        .map(|c| match c {
                            Cell::Text(t) => t.len() + 32,
                            _ => 32,
                        })
                        .sum::<usize>()
            }
        }
    }
}

impl Layout {
    /// For rows selected by the initial copy.
    pub fn of_copy(table: TableInfo) -> Layout {
        Layout {
            columns: table.columns.iter().cloned().map(Some).collect(),
            table,
        }
    }

    /// For the tuples that follow relation message `rel`.
    pub fn of_relation(table: TableInfo, rel: &Relation) -> Result<Layout, String> {
        let has = |c: &str| rel.columns.iter().any(|r| r.name == c);
        let missing = table
            .cfg
            .columns
            .iter()
            .flatten()
            .map(String::as_str)
            .chain(table.cfg.key.columns())
            .find(|c| !has(c));
        if let Some(c) = missing {
            return Err(format!(
                "{}.{} is replicated without its column '{c}'",
                rel.schema, rel.name
            ));
        }
        let wanted = |c: &str| {
            table
                .cfg
                .columns
                .as_ref()
                .is_none_or(|l| l.iter().any(|w| w == c))
        };
        let columns = rel
            .columns
            .iter()
            .map(|c| {
                wanted(&c.name).then(|| Column {
                    name: c.name.clone(),
                    type_oid: c.type_oid,
                })
            })
            .collect();
        Ok(Layout { table, columns })
    }

    pub fn ctype(&self) -> u8 {
        match self.table.cfg.format {
            Format::Hash => head::CTYPE_HASH,
            Format::Json => head::CTYPE_JSON,
        }
    }

    fn cells<'a>(&'a self, cells: &'a [Cell]) -> impl Iterator<Item = (&'a Column, &'a Cell)> {
        self.columns
            .iter()
            .zip(cells)
            .filter_map(|(c, v)| Some((c.as_ref()?, v)))
    }

    fn key_cell<'a>(&'a self, cells: &'a [Cell], name: &str) -> Option<&'a Bytes> {
        self.cells(cells).find_map(|(c, v)| match v {
            Cell::Text(t) if c.name == name => Some(t),
            _ => None,
        })
    }

    pub fn key(&self, cells: &[Cell]) -> Result<Vec<u8>, String> {
        self.table
            .cfg
            .key
            .render(|c| self.key_cell(cells, c).map(|b| &b[..]))
            .ok_or_else(|| {
                format!(
                    "a row of {}.{} arrived without its key columns",
                    self.table.cfg.schema, self.table.cfg.name
                )
            })
    }

    pub fn insert(&self, cells: Vec<Cell>) -> Result<Vec<Op>, String> {
        Ok(vec![Op::Put {
            key: self.key(&cells)?,
            cells,
            moved: false,
        }])
    }

    pub fn update(&self, old: Option<Vec<Cell>>, mut new: Vec<Cell>) -> Result<Vec<Op>, String> {
        let Some(old) = old else {
            return self.insert(new);
        };
        // REPLICA IDENTITY FULL sends the old value of an unchanged one; a
        // long key column is there as well.
        for (n, o) in new.iter_mut().zip(&old) {
            if *n == Cell::Unchanged && matches!(o, Cell::Text(_)) {
                *n = o.clone();
            }
        }
        let (before, key) = (self.key(&old)?, self.key(&new)?);
        let moved = before != key;
        let mut ops = Vec::new();
        if moved {
            ops.push(Op::Delete { key: before });
        }
        ops.push(Op::Put {
            key,
            cells: new,
            moved,
        });
        Ok(ops)
    }

    pub fn delete(&self, old: Vec<Cell>) -> Result<Vec<Op>, String> {
        Ok(vec![Op::Delete {
            key: self.key(&old)?,
        }])
    }

    /// Names of the wanted columns whose value was not sent.
    pub fn unchanged(&self, cells: &[Cell]) -> Vec<String> {
        self.cells(cells)
            .filter(|(_, v)| **v == Cell::Unchanged)
            .map(|(c, _)| c.name.clone())
            .collect()
    }

    pub fn nulls(&self, cells: &[Cell]) -> Vec<Vec<u8>> {
        self.cells(cells)
            .filter(|(_, v)| **v == Cell::Null)
            .map(|(c, _)| c.name.clone().into_bytes())
            .collect()
    }

    pub fn hash_fields(&self, cells: &[Cell]) -> Vec<(Vec<u8>, Vec<u8>)> {
        self.cells(cells)
            .filter_map(|(c, v)| match v {
                Cell::Text(t) => Some((c.name.clone().into_bytes(), t.to_vec())),
                _ => None,
            })
            .collect()
    }

    pub fn json_fields(&self, cells: &[Cell]) -> Vec<(String, Value)> {
        self.cells(cells)
            .filter_map(|(c, v)| match v {
                Cell::Text(t) => Some((c.name.clone(), json_value(c.type_oid, t))),
                Cell::Null => Some((c.name.clone(), Value::Null)),
                Cell::Unchanged => None,
            })
            .collect()
    }

    /// Reads the current version of the row `cells` belongs to, with the
    /// columns in the order of [`Layout::of_copy`].
    pub fn reread(&self, cells: &[Cell]) -> String {
        let conds: Vec<String> = self
            .table
            .cfg
            .key
            .columns()
            .iter()
            .filter_map(|c| {
                let v = self.key_cell(cells, c)?;
                Some(format!(
                    "{} = {}",
                    sql::ident(c),
                    sql::literal(&String::from_utf8_lossy(v))
                ))
            })
            .collect();
        self.table.select(&conds.join(" AND "))
    }
}

impl TableInfo {
    pub fn select(&self, extra: &str) -> String {
        let names: Vec<String> = self.columns.iter().map(|c| c.name.clone()).collect();
        sql::select(
            &self.cfg,
            self.partitioned,
            &names,
            self.filter.as_deref(),
            extra,
        )
    }
}

pub fn cells_of(row: Vec<Option<Bytes>>) -> Vec<Cell> {
    row.into_iter()
        .map(|c| c.map_or(Cell::Null, Cell::Text))
        .collect()
}

/// Numbers, booleans and JSON keep their type. `numeric` stays text, as JSON
/// numbers would lose digits, and so does everything else.
fn json_value(type_oid: u32, raw: &[u8]) -> Value {
    let s = String::from_utf8_lossy(raw);
    let typed = match type_oid {
        16 => match &*s {
            "t" => Some(Value::Bool(true)),
            "f" => Some(Value::Bool(false)),
            _ => None,
        },
        20 | 21 | 23 | 26 => s.parse::<i64>().ok().map(Value::from),
        700 | 701 => s
            .parse::<f64>()
            .ok()
            .and_then(serde_json::Number::from_f64)
            .map(Value::Number),
        114 | 3802 => serde_json::from_str(&s).ok(),
        _ => None,
    };
    typed.unwrap_or_else(|| Value::String(s.into_owned()))
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::pgoutput::RelColumn;

    fn t(s: &str) -> Cell {
        Cell::Text(Bytes::copy_from_slice(s.as_bytes()))
    }

    fn layout(columns: &str) -> Layout {
        let cfg = crate::config::parse(&format!(
            "[[source]]\nname='s'\nhost='h'\nuser='u'\ndatabase='d'\n[[source.table]]\n\
             table='users'\nkey='user:{{id}}'\n{columns}"
        ))
        .unwrap()[0]
            .tables[0]
            .clone();
        let cols = [("id", 23), ("name", 25), ("secret", 25)];
        let info = TableInfo {
            cfg,
            oid: 1,
            partitioned: false,
            columns: vec![],
            filter: Some("(id > 5)".into()),
        };
        let rel = Relation {
            id: 1,
            schema: "public".into(),
            name: "users".into(),
            columns: cols
                .iter()
                .map(|(n, o)| RelColumn {
                    name: n.to_string(),
                    type_oid: *o,
                })
                .collect(),
        };
        Layout::of_relation(info, &rel).unwrap()
    }

    #[test]
    fn unlisted_columns_are_dropped() {
        let l = layout("columns=['id','name']");
        let row = [t("7"), t("ann"), t("x")];
        assert_eq!(l.key(&row).unwrap(), b"user:7");
        assert_eq!(l.hash_fields(&row).len(), 2);
    }

    #[test]
    fn key_change_moves_the_row() {
        let l = layout("");
        let ops = l
            .update(
                Some(vec![t("7"), Cell::Null, Cell::Null]),
                vec![t("8"), t("ann"), Cell::Unchanged],
            )
            .unwrap();
        assert_eq!(
            ops[0],
            Op::Delete {
                key: b"user:7".to_vec()
            }
        );
        assert!(matches!(&ops[1], Op::Put { key, moved: true, .. } if key == b"user:8"));
    }

    #[test]
    fn full_identity_fills_unchanged_values() {
        let l = layout("");
        let ops = l
            .update(
                Some(vec![t("7"), t("ann"), t("big")]),
                vec![t("7"), t("bob"), Cell::Unchanged],
            )
            .unwrap();
        let Op::Put { cells, moved, .. } = &ops[0] else {
            panic!()
        };
        assert!(!moved && l.unchanged(cells).is_empty());
        assert_eq!(cells[2], t("big"));
    }

    #[test]
    fn json_types() {
        let v = |oid, s: &str| json_value(oid, s.as_bytes()).to_string();
        assert_eq!(v(16, "t"), "true");
        assert_eq!(v(20, "9007199254740993"), "9007199254740993");
        assert_eq!(v(701, "NaN"), "\"NaN\"");
        assert_eq!(v(1700, "1.10"), "\"1.10\"");
        assert_eq!(v(3802, "{\"a\": [1]}"), "{\"a\":[1]}");
    }

    #[test]
    fn reread_quotes() {
        let l = layout("");
        let q = l.reread(&[t("7'x"), Cell::Null, Cell::Null]);
        assert!(q.ends_with("WHERE ((id > 5)) AND \"id\" = '7''x'"), "{q}");
    }
}
