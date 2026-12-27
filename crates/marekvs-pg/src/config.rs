//! The TOML file named by `MAREKVS_PG_CONFIG`.

use std::collections::HashSet;
use std::path::{Path, PathBuf};

use marekvs_engine::mirror::OnFlush;
use pgwire_replication::config::SslMode;
use serde::Deserialize;

#[derive(Debug, thiserror::Error)]
#[error("{0}")]
pub struct ConfigError(pub String);

fn bad<T>(msg: impl Into<String>) -> Result<T, ConfigError> {
    Err(ConfigError(msg.into()))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Setup {
    /// marekvs creates and updates the publication and the slot.
    #[default]
    Managed,
    /// Both exist already; marekvs only checks them.
    External,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Format {
    #[default]
    Hash,
    Json,
}

#[derive(Debug, Clone, Copy, Default, Deserialize)]
#[serde(rename_all = "lowercase")]
enum RawFlush {
    #[default]
    Skip,
    Drop,
    Clear,
}

#[derive(Debug, Clone, Copy, Default, Deserialize)]
#[serde(rename_all = "kebab-case")]
enum RawTls {
    Disable,
    Require,
    VerifyCa,
    #[default]
    VerifyFull,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawFile {
    #[serde(default)]
    source: Vec<RawSource>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawSource {
    name: String,
    host: String,
    port: Option<u16>,
    user: String,
    database: String,
    password_env: Option<String>,
    password_file: Option<PathBuf>,
    #[serde(default)]
    tls: RawTls,
    ca_file: Option<PathBuf>,
    cert_file: Option<PathBuf>,
    key_file: Option<PathBuf>,
    #[serde(default)]
    setup: Setup,
    #[serde(default)]
    on_flush: RawFlush,
    publication: Option<String>,
    slot: Option<String>,
    #[serde(default)]
    table: Vec<RawTable>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawTable {
    table: String,
    columns: Option<Vec<String>>,
    #[serde(rename = "where")]
    filter: Option<String>,
    key: String,
    #[serde(default)]
    format: Format,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Secret {
    None,
    Env(String),
    File(PathBuf),
}

#[derive(Debug, Clone)]
pub struct Source {
    pub name: String,
    pub host: String,
    pub port: u16,
    pub user: String,
    pub database: String,
    pub password: Secret,
    pub tls: SslMode,
    pub ca_file: Option<PathBuf>,
    pub client_cert: Option<(PathBuf, PathBuf)>,
    pub setup: Setup,
    pub on_flush: OnFlush,
    pub publication: String,
    pub slot: String,
    pub tables: Vec<Table>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Table {
    pub schema: String,
    pub name: String,
    /// `None`: every column that is not generated.
    pub columns: Option<Vec<String>>,
    pub filter: Option<String>,
    pub key: KeyTemplate,
    pub format: Format,
}

impl Source {
    /// Read at every connection attempt, so a rotated secret is picked up.
    pub fn read_password(&self) -> Result<String, ConfigError> {
        match &self.password {
            Secret::None => Ok(String::new()),
            Secret::Env(v) => {
                std::env::var(v).map_err(|_| ConfigError(format!("password_env: {v} is not set")))
            }
            Secret::File(p) => std::fs::read_to_string(p)
                .map(|s| s.trim_end_matches(['\r', '\n']).to_string())
                .map_err(|e| ConfigError(format!("password_file {}: {e}", p.display()))),
        }
    }

    /// Changes when the copied data or its mapping would change, which makes a
    /// new copy necessary. Connection details and `on_flush` do not count.
    pub fn fingerprint(&self) -> String {
        let text = format!(
            "{:?}|{}|{}|{}|{:?}",
            self.setup, self.database, self.publication, self.slot, self.tables
        );
        format!("{:016x}", xxhash_rust::xxh3::xxh3_64(text.as_bytes()))
    }
}

/// `user:{id}`: literal text with column names in braces; `{{` and `}}` are
/// literal braces (for cluster hash tags).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KeyTemplate {
    text: String,
    parts: Vec<Part>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Part {
    Literal(String),
    Column(String),
}

impl KeyTemplate {
    pub fn parse(text: &str) -> Result<KeyTemplate, ConfigError> {
        let mut parts = Vec::new();
        let mut lit = String::new();
        let mut it = text.chars().peekable();
        while let Some(c) = it.next() {
            match c {
                '{' if it.peek() == Some(&'{') => {
                    it.next();
                    lit.push('{');
                }
                '}' if it.peek() == Some(&'}') => {
                    it.next();
                    lit.push('}');
                }
                '{' => {
                    let mut col = String::new();
                    loop {
                        match it.next() {
                            Some('}') => break,
                            Some(c) => col.push(c),
                            None => return bad(format!("key '{text}': unclosed '{{'")),
                        }
                    }
                    if col.is_empty() {
                        return bad(format!("key '{text}': empty column name"));
                    }
                    if !lit.is_empty() {
                        parts.push(Part::Literal(std::mem::take(&mut lit)));
                    } else if matches!(parts.last(), Some(Part::Column(_))) {
                        return bad(format!(
                            "key '{text}': put a separator between two columns, or different \
                             rows could share a key"
                        ));
                    }
                    parts.push(Part::Column(col));
                }
                '}' => return bad(format!("key '{text}': unmatched '}}'")),
                c => lit.push(c),
            }
        }
        if !lit.is_empty() {
            parts.push(Part::Literal(lit));
        }
        let t = KeyTemplate {
            text: text.to_string(),
            parts,
        };
        let prefix = t.prefix();
        if prefix.is_empty() || prefix.starts_with('\0') {
            return bad(format!(
                "key '{text}' must start with a fixed prefix, such as 'user:{{id}}'"
            ));
        }
        if prefix.starts_with("doc:{") || prefix.starts_with("diff:{") {
            return bad(format!("key '{text}': the prefix is reserved for DIFF.*"));
        }
        let cols = t.columns();
        if cols.is_empty() {
            return bad(format!("key '{text}' names no column"));
        }
        if cols.iter().collect::<HashSet<_>>().len() != cols.len() {
            return bad(format!("key '{text}' names a column twice"));
        }
        Ok(t)
    }

    /// The fixed text every key of the table starts with.
    pub fn prefix(&self) -> &str {
        match self.parts.first() {
            Some(Part::Literal(l)) => l,
            _ => "",
        }
    }

    pub fn columns(&self) -> Vec<&str> {
        self.parts
            .iter()
            .filter_map(|p| match p {
                Part::Column(c) => Some(c.as_str()),
                Part::Literal(_) => None,
            })
            .collect()
    }

    /// Fill in the template; `None` when `value` has no value for a column.
    pub fn render<'a>(&self, value: impl Fn(&str) -> Option<&'a [u8]>) -> Option<Vec<u8>> {
        let mut out = Vec::new();
        for p in &self.parts {
            match p {
                Part::Literal(l) => out.extend_from_slice(l.as_bytes()),
                Part::Column(c) => out.extend_from_slice(value(c)?),
            }
        }
        Some(out)
    }
}

fn valid_ident(s: &str) -> bool {
    (1..=63).contains(&s.len())
        && s.bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
}

pub fn load(path: &Path) -> Result<Vec<Source>, ConfigError> {
    let text = std::fs::read_to_string(path)
        .map_err(|e| ConfigError(format!("{}: {e}", path.display())))?;
    parse(&text).map_err(|e| ConfigError(format!("{}: {e}", path.display())))
}

pub fn parse(text: &str) -> Result<Vec<Source>, ConfigError> {
    let raw: RawFile = toml::from_str(text).map_err(|e| ConfigError(e.to_string()))?;
    let sources = raw
        .source
        .into_iter()
        .map(|s| {
            let name = s.name.clone();
            source(s).map_err(|e| ConfigError(format!("source '{name}': {e}")))
        })
        .collect::<Result<Vec<_>, _>>()?;
    let mut names = HashSet::new();
    let mut slots = HashSet::new();
    let mut prefixes: Vec<(&str, String)> = Vec::new();
    for s in &sources {
        if !names.insert(&s.name) {
            return bad(format!("two sources are named '{}'", s.name));
        }
        if !slots.insert((&s.host, s.port, &s.slot)) {
            return bad(format!("two sources use slot '{}'", s.slot));
        }
        for t in &s.tables {
            let p = t.key.prefix();
            let at = format!("{}.{}", t.schema, t.name);
            if let Some((q, other)) = prefixes
                .iter()
                .find(|(q, _)| q.starts_with(p) || p.starts_with(q))
            {
                return bad(format!(
                    "key prefixes '{q}' ({other}) and '{p}' ({at}) overlap; every table needs \
                     its own"
                ));
            }
            prefixes.push((p, at));
        }
    }
    Ok(sources)
}

fn source(s: RawSource) -> Result<Source, ConfigError> {
    if !valid_ident(&s.name) || s.name.len() > 48 {
        return bad("the name must be 1-48 characters from a-z, 0-9 and _");
    }
    let publication = s.publication.unwrap_or(format!("marekvs_{}", s.name));
    let slot = s.slot.unwrap_or(format!("marekvs_{}", s.name));
    // The replication client puts both into START_REPLICATION as they are.
    if !valid_ident(&publication) || !valid_ident(&slot) {
        return bad("publication and slot names may only contain a-z, 0-9 and _");
    }
    let password = match (s.password_env, s.password_file) {
        (Some(_), Some(_)) => return bad("set password_env or password_file, not both"),
        (Some(v), None) => Secret::Env(v),
        (None, Some(f)) => Secret::File(f),
        (None, None) => Secret::None,
    };
    let client_cert = match (s.cert_file, s.key_file) {
        (Some(c), Some(k)) => Some((c, k)),
        (None, None) => None,
        _ => return bad("cert_file and key_file belong together"),
    };
    if s.table.is_empty() {
        return bad("no [[source.table]]");
    }
    let mut seen = HashSet::new();
    let mut tables = Vec::new();
    for t in s.table {
        let (schema, name) = match t.table.split_once('.') {
            Some((s, n)) => (s.to_string(), n.to_string()),
            None => ("public".to_string(), t.table.clone()),
        };
        if schema.is_empty() || name.is_empty() {
            return bad(format!("bad table name '{}'", t.table));
        }
        if !seen.insert((schema.clone(), name.clone())) {
            return bad(format!("table '{}' is listed twice", t.table));
        }
        if s.setup == Setup::External && t.filter.is_some() {
            return bad(format!(
                "table '{}': with setup = \"external\" the row filter comes from the publication",
                t.table
            ));
        }
        let key = KeyTemplate::parse(&t.key)?;
        if let Some(cols) = &t.columns {
            for k in key.columns() {
                if !cols.iter().any(|c| c == k) {
                    return bad(format!(
                        "table '{}': columns must include '{k}', which the key uses",
                        t.table
                    ));
                }
            }
        }
        tables.push(Table {
            schema,
            name,
            columns: t.columns,
            filter: t.filter,
            key,
            format: t.format,
        });
    }
    Ok(Source {
        port: s.port.unwrap_or(5432),
        name: s.name,
        host: s.host,
        user: s.user,
        database: s.database,
        password,
        tls: match s.tls {
            RawTls::Disable => SslMode::Disable,
            RawTls::Require => SslMode::Require,
            RawTls::VerifyCa => SslMode::VerifyCa,
            RawTls::VerifyFull => SslMode::VerifyFull,
        },
        ca_file: s.ca_file,
        client_cert,
        setup: s.setup,
        on_flush: match s.on_flush {
            RawFlush::Skip => OnFlush::Skip,
            RawFlush::Drop => OnFlush::Drop,
            RawFlush::Clear => OnFlush::Clear,
        },
        publication,
        slot,
        tables,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn one(table: &str) -> Result<Vec<Source>, ConfigError> {
        parse(&format!(
            "[[source]]\nname='s'\nhost='h'\nuser='u'\ndatabase='d'\n{table}"
        ))
    }

    #[test]
    fn defaults() {
        let s = &one("[[source.table]]\ntable='users'\nkey='user:{id}'").unwrap()[0];
        assert_eq!((s.slot.as_str(), s.port), ("marekvs_s", 5432));
        assert_eq!(s.tls, SslMode::VerifyFull);
        assert_eq!(s.on_flush, OnFlush::Skip);
        assert_eq!(s.tables[0].schema, "public");
        assert_eq!(s.tables[0].format, Format::Hash);
    }

    #[test]
    fn key_templates() {
        let t = KeyTemplate::parse("o:{{{shop}}}:{id}").unwrap();
        assert_eq!(t.prefix(), "o:{");
        assert_eq!(t.columns(), ["shop", "id"]);
        let get = |c: &str| Some(if c == "id" { &b"7"[..] } else { &b"a"[..] });
        assert_eq!(t.render(get).unwrap(), b"o:{a}:7");
        assert!(t.render(|_| None).is_none());
        for bad in [
            "{id}",
            "user:",
            "u:{id",
            "u:id}",
            "u:{}",
            "u:{a}{b}",
            "u:{a}:{a}",
            "doc:{{{a}}}",
        ] {
            assert!(KeyTemplate::parse(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn rejects_mistakes() {
        let t = "[[source.table]]\n";
        for (text, want) in [
            (String::new(), "no [[source.table]]"),
            (
                format!("{t}table='a'\nkey='a:{{id}}'\ncolumns=['x']"),
                "must include 'id'",
            ),
            (
                format!("{t}table='a'\nkey='a:{{id}}'\n{t}table='b'\nkey='a:b:{{id}}'"),
                "overlap",
            ),
            (
                format!("{t}table='a'\nkey='a:{{id}}'\nwhat=1"),
                "unknown field",
            ),
            (
                format!("setup='external'\n{t}table='a'\nkey='a:{{id}}'\nwhere='x'"),
                "external",
            ),
        ] {
            let e = one(&text).unwrap_err().to_string();
            assert!(e.contains(want), "{e}");
        }
    }

    #[test]
    fn fingerprint_follows_the_mapping_only() {
        let base = one("[[source.table]]\ntable='a'\nkey='a:{id}'").unwrap();
        let flush = one("on_flush='drop'\n[[source.table]]\ntable='a'\nkey='a:{id}'").unwrap();
        let filter = one("[[source.table]]\ntable='a'\nkey='a:{id}'\nwhere='x'").unwrap();
        assert_eq!(base[0].fingerprint(), flush[0].fingerprint());
        assert_ne!(base[0].fingerprint(), filter[0].fingerprint());
    }
}
