//! SQL text: quoting and the statements a managed source runs.

use crate::config::{Setup, Source, Table};

pub fn ident(s: &str) -> String {
    format!("\"{}\"", s.replace('"', "\"\""))
}

/// `standard_conforming_strings` is pinned on for every session.
pub fn literal(s: &str) -> String {
    format!("'{}'", s.replace('\'', "''"))
}

pub fn table(t: &Table) -> String {
    format!("{}.{}", ident(&t.schema), ident(&t.name))
}

fn column_list(cols: &[String]) -> String {
    cols.iter().map(|c| ident(c)).collect::<Vec<_>>().join(", ")
}

/// The table list of CREATE/ALTER PUBLICATION.
pub fn publication_tables(s: &Source, with_columns: bool) -> String {
    s.tables
        .iter()
        .map(|t| {
            // ONLY: inheritance children are tables of their own. Partitions
            // always belong to their partitioned table.
            let mut out = format!("ONLY {}", table(t));
            if let Some(cols) = t.columns.as_ref().filter(|_| with_columns) {
                out += &format!(" ({})", column_list(cols));
            }
            if let Some(f) = &t.filter {
                out += &format!(" WHERE ({f})");
            }
            out
        })
        .collect::<Vec<_>>()
        .join(", ")
}

pub const PUBLICATION_OPTIONS: &str =
    "publish = 'insert, update, delete, truncate', publish_via_partition_root = true";

pub fn create_publication(s: &Source, with_columns: bool) -> String {
    format!(
        "CREATE PUBLICATION {} FOR TABLE {} WITH ({PUBLICATION_OPTIONS})",
        ident(&s.publication),
        publication_tables(s, with_columns)
    )
}

pub fn create_slot(s: &Source) -> String {
    format!(
        "CREATE_REPLICATION_SLOT {} LOGICAL pgoutput (SNAPSHOT 'nothing', FAILOVER true)",
        ident(&s.slot)
    )
}

pub fn select(
    t: &Table,
    partitioned: bool,
    columns: &[String],
    filter: Option<&str>,
    extra: &str,
) -> String {
    let mut conds: Vec<String> = Vec::new();
    conds.extend(filter.map(|f| format!("({f})")));
    if !extra.is_empty() {
        conds.push(extra.to_string());
    }
    let only = if partitioned { "" } else { "ONLY " };
    let mut out = format!("SELECT {} FROM {only}{}", column_list(columns), table(t));
    if !conds.is_empty() {
        out += &format!(" WHERE {}", conds.join(" AND "));
    }
    out
}

/// What `PG.PLAN` prints.
pub fn plan(s: &Source) -> Vec<String> {
    let mut out = vec![format!(
        "-- source {}: {}:{}/{} as {}",
        s.name, s.host, s.port, s.database, s.user
    )];
    match s.setup {
        Setup::Managed => {
            out.push(format!("{};", create_publication(s, true)));
            out.push(format!("{}; -- replication command", create_slot(s)));
        }
        Setup::External => out.push(format!(
            "-- setup = \"external\": publication {} and slot {} must exist",
            s.publication, s.slot
        )),
    }
    for t in &s.tables {
        let cols = t
            .columns
            .as_ref()
            .map_or("*".to_string(), |c| column_list(c));
        let filter = t
            .filter
            .as_ref()
            .map_or(String::new(), |f| format!(" WHERE ({f})"));
        out.push(format!(
            "SELECT {cols} FROM {}{filter}; -- initial copy",
            table(t)
        ));
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn quoting() {
        assert_eq!(ident("a\"b"), "\"a\"\"b\"");
        assert_eq!(literal("it's"), "'it''s'");
    }

    #[test]
    fn plan_text() {
        let s = crate::config::parse(
            "[[source]]\nname='s'\nhost='h'\nuser='u'\ndatabase='d'\n[[source.table]]\n\
             table='users'\nkey='user:{id}'\ncolumns=['id','name']\nwhere='id > 5'",
        )
        .unwrap();
        let p = plan(&s[0]);
        assert_eq!(
            p[1],
            "CREATE PUBLICATION \"marekvs_s\" FOR TABLE ONLY \"public\".\"users\" (\"id\", \"name\") \
             WHERE (id > 5) WITH (publish = 'insert, update, delete, truncate', \
             publish_via_partition_root = true);"
        );
        assert!(p[2].contains("FAILOVER true"));
    }
}
