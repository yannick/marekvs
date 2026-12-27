//! Checks and prepares the PostgreSQL side of a source.

use std::collections::BTreeSet;
use std::time::Duration;

use pgwire_replication::Lsn;

use crate::config::{Setup, Source, Table};
use crate::conn::{text, Conn, PgError};
use crate::rows::{Column, TableInfo};
use crate::sql::{self, ident, literal};

/// Creating a slot waits for every transaction that is running.
const SLOT_TIMEOUT: Duration = Duration::from_secs(600);
/// Marks a publication as created by marekvs.
const MARK: &str = "marekvs ";

pub struct Prepared {
    pub tables: Vec<TableInfo>,
    pub system: String,
    /// The publication was created or changed: what was copied before may not
    /// match it.
    pub changed: bool,
    pub warnings: Vec<String>,
}

pub struct Slot {
    pub active: bool,
    pub confirmed: u64,
    /// Why the slot cannot be used, if so.
    pub lost: Option<String>,
}

fn setup<T>(msg: impl Into<String>) -> Result<T, PgError> {
    Err(PgError::Setup(msg.into()))
}

async fn one(conn: &mut Conn, sql: &str) -> Result<String, PgError> {
    Ok(conn
        .texts(sql)
        .await?
        .into_iter()
        .next()
        .unwrap_or_default())
}

pub async fn prepare(conn: &mut Conn, s: &Source) -> Result<Prepared, PgError> {
    let mut warnings = Vec::new();
    let version: u32 = one(conn, "SHOW server_version_num")
        .await?
        .parse()
        .unwrap_or(0);
    if version < 170_000 {
        return setup(format!(
            "PostgreSQL 17 or newer is required, the server reports {version}"
        ));
    }
    if one(conn, "SELECT pg_is_in_recovery()").await? == "t" {
        return setup("the server is a standby; connect to the primary");
    }
    let wal_level = one(conn, "SHOW wal_level").await?;
    if wal_level != "logical" && !(version >= 190_000 && wal_level == "replica") {
        return setup(format!(
            "wal_level is '{wal_level}'; set it to 'logical' and restart PostgreSQL"
        ));
    }
    if one(conn, "SHOW max_slot_wal_keep_size").await? == "-1" {
        warnings.push(
            "max_slot_wal_keep_size is unlimited: while marekvs is away, retained WAL can fill \
             PostgreSQL's disk"
                .to_string(),
        );
    }
    let system = conn
        .query("IDENTIFY_SYSTEM")
        .await?
        .first()
        .and_then(|r| text(r.first()?.as_ref()))
        .unwrap_or_default();

    let mut found = Vec::new();
    for t in &s.tables {
        found.push(inspect(conn, t, &mut warnings).await?);
    }
    let changed = match s.setup {
        Setup::Managed => ensure_publication(conn, s, &found).await?,
        Setup::External => {
            check_external(conn, s).await?;
            false
        }
    };
    let mut tables = Vec::new();
    for f in found {
        tables.push(published(conn, s, f).await?);
    }
    Ok(Prepared {
        tables,
        system,
        changed,
        warnings,
    })
}

struct Found {
    cfg: Table,
    oid: u32,
    partitioned: bool,
    /// Columns PostgreSQL sends for the old row; `None`: all (FULL).
    identity: Option<BTreeSet<String>>,
    columns: Vec<Column>,
}

async fn inspect(conn: &mut Conn, t: &Table, warnings: &mut Vec<String>) -> Result<Found, PgError> {
    let at = format!("{}.{}", t.schema, t.name);
    let rows = conn
        .query(&format!(
            "SELECT c.oid, c.relkind, c.relreplident, c.relpersistence \
             FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace \
             WHERE n.nspname = {} AND c.relname = {}",
            literal(&t.schema),
            literal(&t.name)
        ))
        .await?;
    let Some(row) = rows.first() else {
        return setup(format!("table {at} does not exist"));
    };
    let get = |i: usize| text(row.get(i).and_then(Option::as_ref)).unwrap_or_default();
    let (oid, kind, ident_kind) = (get(0).parse::<u32>().unwrap_or(0), get(1), get(2));
    if kind != "r" && kind != "p" {
        return setup(format!("{at} is not a table"));
    }
    if get(3) != "p" {
        return setup(format!(
            "{at} is temporary or unlogged; it has no WAL to replicate"
        ));
    }
    let columns: Vec<Column> = conn
        .query(&format!(
            "SELECT attname, atttypid FROM pg_attribute \
             WHERE attrelid = {oid} AND attnum > 0 AND NOT attisdropped ORDER BY attnum"
        ))
        .await?
        .iter()
        .filter_map(|r| {
            Some(Column {
                name: text(r.first()?.as_ref())?,
                type_oid: text(r.get(1)?.as_ref())?.parse().ok()?,
            })
        })
        .collect();
    let known = |c: &str| columns.iter().any(|k| k.name == c);
    if let Some(c) = t
        .columns
        .iter()
        .flatten()
        .map(String::as_str)
        .chain(t.key.columns())
        .find(|c| !known(c))
    {
        return setup(format!("{at} has no column '{c}'"));
    }
    let index = match ident_kind.as_str() {
        "i" => "indisreplident",
        "n" => {
            return setup(format!(
                "{at} has REPLICA IDENTITY NOTHING, so updates and deletes cannot be \
                 replicated; use ALTER TABLE {} REPLICA IDENTITY DEFAULT",
                sql::table(t)
            ))
        }
        _ => "indisprimary",
    };
    let key: BTreeSet<String> = conn
        .texts(&format!(
            "SELECT a.attname FROM pg_index i JOIN pg_attribute a ON a.attrelid = i.indrelid \
             WHERE i.indrelid = {oid} AND i.{index} AND EXISTS (SELECT 1 FROM \
             generate_series(0, i.indnkeyatts - 1) k WHERE i.indkey[k] = a.attnum)"
        ))
        .await?
        .into_iter()
        .collect();
    if key.is_empty() {
        return setup(format!(
            "{at} has no primary key; add one, or a unique index and ALTER TABLE {} REPLICA \
             IDENTITY USING INDEX",
            sql::table(t)
        ));
    }
    let used: BTreeSet<String> = t.key.columns().iter().map(|c| c.to_string()).collect();
    if used != key {
        return setup(format!(
            "the key of {at} must use exactly its identity columns ({}), it uses ({})",
            join(&key),
            join(&used)
        ));
    }
    let full = ident_kind == "f";
    if full && t.columns.is_some() {
        return setup(format!(
            "{at} has REPLICA IDENTITY FULL; PostgreSQL then rejects updates of a table with a \
             column list. Remove `columns` or change the replica identity"
        ));
    }
    // int2/4/8, oid, bool, uuid, date: their text cannot contain a separator.
    let free_text = columns
        .iter()
        .filter(|c| key.contains(&c.name))
        .filter(|c| ![16, 20, 21, 23, 26, 1082, 2950].contains(&c.type_oid))
        .count();
    if free_text > 1 {
        warnings.push(format!(
            "the key of {at} joins {free_text} free-text columns: if their values contain the \
             separator, two rows can share a key"
        ));
    }
    Ok(Found {
        cfg: t.clone(),
        oid,
        partitioned: kind == "p",
        identity: (!full).then_some(key),
        columns,
    })
}

fn join(s: &BTreeSet<String>) -> String {
    s.iter().cloned().collect::<Vec<_>>().join(", ")
}

async fn publication_mark(conn: &mut Conn, s: &Source) -> Result<Option<String>, PgError> {
    Ok(conn
        .texts(&format!(
            "SELECT coalesce(obj_description(oid, 'pg_publication'), '') FROM pg_publication \
             WHERE pubname = {}",
            literal(&s.publication)
        ))
        .await?
        .into_iter()
        .next())
}

/// Returns whether the publication was created or changed.
async fn ensure_publication(conn: &mut Conn, s: &Source, found: &[Found]) -> Result<bool, PgError> {
    let mark = format!("{MARK}{}", s.fingerprint());
    let existing = publication_mark(conn, s).await?;
    if let Some(m) = &existing {
        if !m.starts_with(MARK) {
            return setup(format!(
                "publication {} exists but was not created by marekvs; choose another name or \
                 use setup = \"external\"",
                s.publication
            ));
        }
        let oids: BTreeSet<String> = conn
            .texts(&format!(
                "SELECT pr.prrelid FROM pg_publication_rel pr JOIN pg_publication p \
                 ON p.oid = pr.prpubid WHERE p.pubname = {}",
                literal(&s.publication)
            ))
            .await?
            .into_iter()
            .collect();
        if *m == mark && oids == found.iter().map(|f| f.oid.to_string()).collect() {
            return Ok(false);
        }
    }
    conn.query("BEGIN").await?;
    match write_publication(conn, s, found, existing.is_some(), &mark).await {
        Ok(()) => {
            conn.query("COMMIT").await?;
            Ok(true)
        }
        Err(e) => {
            let _ = conn.query("ROLLBACK").await;
            Err(e)
        }
    }
}

/// A row filter on a column outside the replica identity makes PostgreSQL
/// reject the *application's* updates. Such a publication must never commit,
/// so the filters go in first, without column lists, and PostgreSQL's own
/// dependency records tell which columns they use.
async fn write_publication(
    conn: &mut Conn,
    s: &Source,
    found: &[Found],
    exists: bool,
    mark: &str,
) -> Result<(), PgError> {
    let name = ident(&s.publication);
    let set_tables = |with_columns| {
        format!(
            "ALTER PUBLICATION {name} SET TABLE {}",
            sql::publication_tables(s, with_columns)
        )
    };
    if exists {
        conn.query(&format!(
            "ALTER PUBLICATION {name} SET ({})",
            sql::PUBLICATION_OPTIONS
        ))
        .await?;
        conn.query(&set_tables(false)).await?;
    } else {
        conn.query(&sql::create_publication(s, false)).await?;
    }
    for f in found {
        let Some(identity) = &f.identity else {
            continue;
        };
        let used = conn
            .texts(&format!(
                "SELECT a.attname FROM pg_publication_rel pr \
                 JOIN pg_publication p ON p.oid = pr.prpubid \
                 JOIN pg_depend d ON d.classid = 'pg_publication_rel'::regclass \
                  AND d.objid = pr.oid AND d.refclassid = 'pg_class'::regclass \
                  AND d.refobjid = pr.prrelid AND d.refobjsubid > 0 \
                 JOIN pg_attribute a ON a.attrelid = pr.prrelid AND a.attnum = d.refobjsubid \
                 WHERE p.pubname = {} AND pr.prrelid = {}",
                literal(&s.publication),
                f.oid
            ))
            .await?;
        if let Some(c) = used.iter().find(|c| !identity.contains(*c)) {
            let t = sql::table(&f.cfg);
            return setup(format!(
                "the filter of {}.{} uses '{c}', which is not part of the replica identity ({}); \
                 PostgreSQL would then reject updates and deletes on the table. Filter on \
                 identity columns, or use ALTER TABLE {t} REPLICA IDENTITY FULL (no `columns` \
                 then, and more WAL)",
                f.cfg.schema,
                f.cfg.name,
                join(identity)
            ));
        }
    }
    conn.query(&set_tables(true)).await?;
    conn.query(&format!(
        "COMMENT ON PUBLICATION {name} IS {}",
        literal(mark)
    ))
    .await?;
    Ok(())
}

async fn check_external(conn: &mut Conn, s: &Source) -> Result<(), PgError> {
    let rows = conn
        .query(&format!(
            "SELECT pubinsert AND pubupdate AND pubdelete AND pubtruncate, pubviaroot \
             FROM pg_publication WHERE pubname = {}",
            literal(&s.publication)
        ))
        .await?;
    let Some(r) = rows.first() else {
        return setup(format!("publication {} does not exist", s.publication));
    };
    let is = |i: usize| {
        r.get(i)
            .and_then(Option::as_ref)
            .is_some_and(|b| &b[..] == b"t")
    };
    if !is(0) {
        return setup(format!(
            "publication {} must publish insert, update, delete and truncate",
            s.publication
        ));
    }
    if !is(1) {
        let partitioned = conn
            .texts(&format!(
                "SELECT 1 FROM pg_publication_tables t JOIN pg_namespace n \
                 ON n.nspname = t.schemaname JOIN pg_class c ON c.relnamespace = n.oid \
                 AND c.relname = t.tablename WHERE t.pubname = {} AND c.relispartition LIMIT 1",
                literal(&s.publication)
            ))
            .await?;
        if !partitioned.is_empty() {
            return setup(format!(
                "publication {} contains partitions; set publish_via_partition_root = true",
                s.publication
            ));
        }
    }
    Ok(())
}

/// Columns and filter as PostgreSQL publishes them.
async fn published(conn: &mut Conn, s: &Source, f: Found) -> Result<TableInfo, PgError> {
    let rows = conn
        .query(&format!(
            "SELECT a.name, p.rowfilter FROM pg_publication_tables p, unnest(p.attnames) a(name) \
             WHERE p.pubname = {} AND p.schemaname = {} AND p.tablename = {}",
            literal(&s.publication),
            literal(&f.cfg.schema),
            literal(&f.cfg.name)
        ))
        .await?;
    let at = format!("{}.{}", f.cfg.schema, f.cfg.name);
    if rows.is_empty() {
        return setup(format!(
            "publication {} does not contain {at}",
            s.publication
        ));
    }
    let names: BTreeSet<String> = rows
        .iter()
        .filter_map(|r| text(r.first()?.as_ref()))
        .collect();
    let mut wanted = f.cfg.columns.iter().flatten().map(String::as_str);
    if let Some(c) = wanted
        .by_ref()
        .chain(f.cfg.key.columns())
        .find(|c| !names.contains(*c))
    {
        return setup(format!(
            "publication {} leaves out column '{c}' of {at}",
            s.publication
        ));
    }
    let columns = f
        .columns
        .into_iter()
        .filter(|c| match &f.cfg.columns {
            Some(l) => l.contains(&c.name),
            None => names.contains(&c.name),
        })
        .collect();
    Ok(TableInfo {
        filter: rows[0].get(1).and_then(|v| text(v.as_ref())),
        cfg: f.cfg,
        oid: f.oid,
        partitioned: f.partitioned,
        columns,
    })
}

pub async fn slot(conn: &mut Conn, s: &Source) -> Result<Option<Slot>, PgError> {
    let rows = conn
        .query(&format!(
            "SELECT active, coalesce(confirmed_flush_lsn::text, '0/0'), \
             coalesce(invalidation_reason, CASE WHEN wal_status = 'lost' THEN 'wal removed' END), \
             plugin, database = current_database() \
             FROM pg_replication_slots WHERE slot_name = {}",
            literal(&s.slot)
        ))
        .await?;
    let Some(r) = rows.first() else {
        return Ok(None);
    };
    let get = |i: usize| text(r.get(i).and_then(Option::as_ref));
    if get(3).as_deref() != Some("pgoutput") || get(4).as_deref() != Some("t") {
        return setup(format!(
            "slot {} exists for another plugin or database; choose another name",
            s.slot
        ));
    }
    Ok(Some(Slot {
        active: get(0).as_deref() == Some("t"),
        confirmed: get(1).and_then(|l| Lsn::parse(&l).ok()).map_or(0, |l| l.0),
        lost: get(2),
    }))
}

pub async fn create_slot(conn: &mut Conn, s: &Source) -> Result<(), PgError> {
    conn.query_within(SLOT_TIMEOUT, &sql::create_slot(s))
        .await?;
    Ok(())
}

pub async fn drop_slot(conn: &mut Conn, s: &Source) -> Result<(), PgError> {
    conn.query(&format!(
        "SELECT pg_drop_replication_slot({})",
        literal(&s.slot)
    ))
    .await?;
    Ok(())
}

/// Remove what a managed source created.
pub async fn teardown(conn: &mut Conn, s: &Source) -> Result<(), PgError> {
    if slot(conn, s).await?.is_some() {
        drop_slot(conn, s).await?;
    }
    if publication_mark(conn, s)
        .await?
        .is_some_and(|m| m.starts_with(MARK))
    {
        conn.query(&format!("DROP PUBLICATION {}", ident(&s.publication)))
            .await?;
    }
    Ok(())
}

pub async fn current_lsn(conn: &mut Conn) -> Result<u64, PgError> {
    let l = one(conn, "SELECT pg_current_wal_lsn()").await?;
    Ok(Lsn::parse(&l).map_or(0, |l| l.0))
}
