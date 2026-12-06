//! Backup destinations: `MAREKVS_BACKUP_URL` parsing, the object layout, and
//! building the ondaDB [`Storage`] the checkpoint is written through.
//!
//! Layout (shared with plan 02, which reads it from joining nodes):
//!
//! ```text
//! <base>/<cluster>/node-<id>/gen-<yyyymmddThhmmssZ>/
//!     MANIFEST                 ondaDB commit marker, written last by ondaDB
//!     cf-data/<id>.klog|.vlog
//!     cf-meta/<id>.klog|.vlog
//!     marekvs-backup.json      written after MANIFEST (see `catalog`)
//! ```
//!
//! Keys handed to a [`Storage`] are what that backend expects: absolute paths
//! for `file://` (ondaDB's [`LocalStorage`] takes absolute paths), bucket keys
//! without a leading `/` for `s3://`.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use ondadb::Storage;

/// Name of the per-generation catalog object.
pub const SIDECAR: &str = "marekvs-backup.json";
/// Name of ondaDB's commit marker inside a generation.
pub const MANIFEST: &str = "MANIFEST";
/// Generation directory prefix.
pub const GEN_PREFIX: &str = "gen-";

/// Where backups go.
#[derive(Clone, PartialEq, Eq)]
pub enum Target {
    /// A local (or network-mounted) filesystem directory.
    File { root: PathBuf },
    /// An S3-compatible bucket. Credentials are never part of this value:
    /// ondaDB's default chain reads them from the standard `AWS_*`
    /// environment, the shared credentials file, or web identity.
    S3 {
        bucket: String,
        /// Key prefix inside the bucket, without leading or trailing `/`.
        base: String,
        endpoint: String,
        region: String,
        path_style: bool,
    },
}

/// Environment lookup, injectable for tests.
pub trait Env {
    fn var(&self, name: &str) -> Option<String>;
}

/// The process environment.
pub struct ProcessEnv;

impl Env for ProcessEnv {
    fn var(&self, name: &str) -> Option<String> {
        std::env::var(name).ok().filter(|v| !v.trim().is_empty())
    }
}

impl Target {
    /// Parse `MAREKVS_BACKUP_URL` (`s3://bucket[/base]` or `file:///abs/path`),
    /// reading the S3 connection knobs from `env`.
    pub fn parse(url: &str, env: &dyn Env) -> anyhow::Result<Target> {
        let url = url.trim();
        if let Some(rest) = url.strip_prefix("file://") {
            anyhow::ensure!(
                rest.starts_with('/'),
                "MAREKVS_BACKUP_URL {url:?}: a file:// destination must be an absolute \
                 path (file:///abs/path)"
            );
            let root = rest.trim_end_matches('/');
            anyhow::ensure!(
                !root.is_empty(),
                "MAREKVS_BACKUP_URL {url:?}: refusing to back up into the filesystem root"
            );
            anyhow::ensure!(
                !root.split('/').any(|c| c == ".."),
                "MAREKVS_BACKUP_URL {url:?}: `..` is not allowed in the path"
            );
            return Ok(Target::File {
                root: PathBuf::from(root),
            });
        }
        if let Some(rest) = url.strip_prefix("s3://") {
            let (bucket, base) = match rest.split_once('/') {
                Some((b, p)) => (b, p.trim_matches('/')),
                None => (rest, ""),
            };
            anyhow::ensure!(
                !bucket.is_empty(),
                "MAREKVS_BACKUP_URL {url:?}: missing bucket name (s3://bucket/prefix)"
            );
            anyhow::ensure!(
                base.is_empty()
                    || !base
                        .split('/')
                        .any(|c| c.is_empty() || c == "." || c == ".."),
                "MAREKVS_BACKUP_URL {url:?}: the key prefix has an empty, `.` or `..` component"
            );
            let region = env
                .var("MAREKVS_BACKUP_S3_REGION")
                .unwrap_or_else(|| "us-east-1".to_string());
            let endpoint = env
                .var("MAREKVS_BACKUP_S3_ENDPOINT")
                .unwrap_or_else(|| format!("https://s3.{region}.amazonaws.com"));
            anyhow::ensure!(
                endpoint.starts_with("http://") || endpoint.starts_with("https://"),
                "MAREKVS_BACKUP_S3_ENDPOINT {endpoint:?} must be a full http:// or https:// URL"
            );
            let path_style = match env.var("MAREKVS_BACKUP_S3_PATH_STYLE").as_deref() {
                None => false,
                Some(v) => parse_bool(v).ok_or_else(|| {
                    anyhow::anyhow!(
                        "MAREKVS_BACKUP_S3_PATH_STYLE must be true or false (got {v:?})"
                    )
                })?,
            };
            return Ok(Target::S3 {
                bucket: bucket.to_string(),
                base: base.to_string(),
                endpoint: endpoint.trim_end_matches('/').to_string(),
                region,
                path_style,
            });
        }
        anyhow::bail!("MAREKVS_BACKUP_URL {url:?} must start with s3:// or file://")
    }

    /// A stable, secret-free description of the destination. Recorded in the
    /// local backup state so that pointing a node at a different destination
    /// starts a new generation instead of naming objects that are not there.
    pub fn describe(&self) -> String {
        match self {
            Target::File { root } => format!("file://{}", root.display()),
            Target::S3 {
                bucket,
                base,
                endpoint,
                ..
            } => {
                let endpoint = redact_userinfo(endpoint);
                if base.is_empty() {
                    format!("s3://{bucket} @ {endpoint}")
                } else {
                    format!("s3://{bucket}/{base} @ {endpoint}")
                }
            }
        }
    }

    /// `<base>/<cluster>`, in this backend's key syntax: where every node's
    /// prefix lives (seed source discovery lists it).
    pub fn cluster_prefix(&self, cluster: &str) -> String {
        match self {
            Target::File { root } => format!("{}/{cluster}", root.display()),
            Target::S3 { base, .. } if base.is_empty() => cluster.to_string(),
            Target::S3 { base, .. } => format!("{base}/{cluster}"),
        }
    }

    /// `<base>/<cluster>/node-<id>`, in this backend's key syntax.
    pub fn node_prefix(&self, cluster: &str, node_id: u16) -> String {
        let rel = format!("{cluster}/node-{node_id}");
        match self {
            Target::File { root } => format!("{}/{rel}", root.display()),
            Target::S3 { base, .. } if base.is_empty() => rel,
            Target::S3 { base, .. } => format!("{base}/{rel}"),
        }
    }

    /// Build the storage backend. **Blocking-thread only**: the S3 backend
    /// owns a private tokio runtime and `block_on`s every request, which
    /// panics inside a runtime worker — and so does dropping its last handle.
    pub fn open(&self) -> anyhow::Result<Arc<dyn Storage>> {
        match self {
            Target::File { .. } => Ok(ondadb::LocalStorage::new(
                Arc::new(ondadb::cache::FileCache::new(64)),
                false,
            )),
            #[cfg(feature = "s3")]
            Target::S3 {
                bucket,
                endpoint,
                region,
                path_style,
                ..
            } => {
                // Empty keys: ondaDB's default credential chain applies
                // (AWS_* environment, shared file, web identity, instance
                // metadata). marekvs never handles a secret itself.
                let cfg = ondadb::S3Config {
                    bucket: bucket.clone(),
                    region: region.clone(),
                    endpoint: endpoint.clone(),
                    path_style: *path_style,
                    ..ondadb::S3Config::default()
                };
                let s3 = ondadb::S3Storage::new(&cfg)
                    .map_err(|e| anyhow::anyhow!("building the S3 client: {e:?}"))?;
                Ok(s3)
            }
            #[cfg(not(feature = "s3"))]
            Target::S3 { .. } => anyhow::bail!(
                "this marekvs was built without the `s3` feature; only file:// backup \
                 destinations are supported"
            ),
        }
    }

    /// Refuse, at start-up, a destination this build cannot reach.
    pub fn check_supported(&self) -> anyhow::Result<()> {
        if matches!(self, Target::S3 { .. }) && !cfg!(feature = "s3") {
            anyhow::bail!(
                "MAREKVS_BACKUP_URL is s3:// but this marekvs was built without the `s3` \
                 feature; only file:// destinations are supported"
            );
        }
        Ok(())
    }

    /// Remove an empty directory left behind after deleting a generation's
    /// objects. Object stores have no directories; `file://` does, and an
    /// empty `gen-*` directory would otherwise keep listing as a generation.
    pub fn remove_empty_dir(&self, prefix: &str) {
        if let Target::File { .. } = self {
            let _ = std::fs::remove_dir(prefix);
        }
    }
}

impl std::fmt::Debug for Target {
    /// The redacted description: a derived `Debug` would print an endpoint's
    /// embedded credentials.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Target({})", self.describe())
    }
}

/// `scheme://user:pass@host/...` with the userinfo replaced by `***`, so an
/// endpoint that embeds credentials never reaches a log, `INFO` or the local
/// backup state.
pub fn redact_userinfo(url: &str) -> String {
    let Some(scheme_end) = url.find("://") else {
        return url.to_string();
    };
    let rest = &url[scheme_end + 3..];
    let authority_end = rest.find('/').unwrap_or(rest.len());
    match rest[..authority_end].rfind('@') {
        Some(at) => format!("{}***@{}", &url[..scheme_end + 3], &rest[at + 1..]),
        None => url.to_string(),
    }
}

pub fn join(prefix: &str, rest: &str) -> String {
    let p = prefix.trim_end_matches('/');
    if p.is_empty() {
        rest.to_string()
    } else {
        format!("{p}/{rest}")
    }
}

/// Last path component of a listed prefix (`a/b/gen-x` → `gen-x`).
pub fn leaf(prefix: &str) -> &str {
    prefix
        .trim_end_matches('/')
        .rsplit('/')
        .next()
        .unwrap_or(prefix)
}

fn parse_bool(v: &str) -> Option<bool> {
    match v.trim() {
        "1" | "true" | "TRUE" | "yes" | "on" => Some(true),
        "0" | "false" | "FALSE" | "no" | "off" => Some(false),
        _ => None,
    }
}

/// Cluster names become a key component, so they must not carry separators.
pub fn check_cluster_name(name: &str) -> anyhow::Result<()> {
    anyhow::ensure!(
        !name.is_empty()
            && name != "."
            && name != ".."
            && name
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.')),
        "MAREKVS_CLUSTER {name:?} cannot name a backup prefix: use letters, digits, `-`, `_` \
         and `.` only"
    );
    Ok(())
}

/// `gen-<yyyymmddThhmmssZ>` for a UTC wall-clock time in milliseconds.
pub fn generation_name(unix_ms: u64) -> String {
    format!("{GEN_PREFIX}{}", utc_compact(unix_ms / 1000))
}

/// Whether `name` is a generation directory name this code wrote.
pub fn is_generation_name(name: &str) -> bool {
    parse_generation_secs(name).is_some()
}

/// The UTC second a generation name encodes.
pub fn parse_generation_secs(name: &str) -> Option<u64> {
    let ts = name.strip_prefix(GEN_PREFIX)?;
    let b = ts.as_bytes();
    if b.len() != 16 || b[8] != b'T' || b[15] != b'Z' {
        return None;
    }
    let digits = |r: std::ops::Range<usize>| -> Option<u64> {
        let s = std::str::from_utf8(&b[r]).ok()?;
        s.bytes()
            .all(|c| c.is_ascii_digit())
            .then(|| s.parse().ok())?
    };
    let (y, mo, d) = (digits(0..4)?, digits(4..6)?, digits(6..8)?);
    let (h, mi, s) = (digits(9..11)?, digits(11..13)?, digits(13..15)?);
    if !(1..=12).contains(&mo) || !(1..=31).contains(&d) || h > 23 || mi > 59 || s > 59 {
        return None;
    }
    let days = days_from_civil(y as i64, mo as u32, d as u32);
    if days < 0 {
        return None;
    }
    let secs = days as u64 * 86_400 + h * 3600 + mi * 60 + s;
    // Reject dates that do not round-trip (e.g. Feb 30).
    (utc_compact(secs) == ts).then_some(secs)
}

/// `yyyymmddThhmmssZ`.
pub fn utc_compact(unix_secs: u64) -> String {
    let days = (unix_secs / 86_400) as i64;
    let rem = unix_secs % 86_400;
    let (y, m, d) = civil_from_days(days);
    format!(
        "{y:04}{m:02}{d:02}T{:02}{:02}{:02}Z",
        rem / 3600,
        (rem % 3600) / 60,
        rem % 60
    )
}

/// Howard Hinnant's `civil_from_days`: days since 1970-01-01 → (y, m, d).
fn civil_from_days(z: i64) -> (i64, u32, u32) {
    let z = z + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let m = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    (if m <= 2 { y + 1 } else { y }, m, d)
}

/// Inverse of [`civil_from_days`].
fn days_from_civil(y: i64, m: u32, d: u32) -> i64 {
    let y = if m <= 2 { y - 1 } else { y };
    let era = y.div_euclid(400);
    let yoe = y.rem_euclid(400);
    let m = m as i64;
    let doy = (153 * (if m > 2 { m - 3 } else { m + 9 }) + 2) / 5 + d as i64 - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

/// `<data_dir>/tmp`, the scratch directory `TMPDIR` points at when backups are
/// configured (ondaDB stages the checkpoint MANIFEST in the system temp dir,
/// and the production image has no writable `/tmp`).
pub fn scratch_dir(data_dir: &Path) -> PathBuf {
    data_dir.join("tmp")
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    struct MapEnv(HashMap<&'static str, &'static str>);
    impl Env for MapEnv {
        fn var(&self, name: &str) -> Option<String> {
            self.0.get(name).map(|v| v.to_string())
        }
    }
    fn env(pairs: &[(&'static str, &'static str)]) -> MapEnv {
        MapEnv(pairs.iter().copied().collect())
    }

    #[test]
    fn parses_file_urls() {
        let t = Target::parse("file:///var/backups/mkv/", &env(&[])).unwrap();
        assert_eq!(
            t,
            Target::File {
                root: PathBuf::from("/var/backups/mkv")
            }
        );
        assert_eq!(t.node_prefix("prod", 3), "/var/backups/mkv/prod/node-3");
        assert!(Target::parse("file://relative/path", &env(&[])).is_err());
        assert!(Target::parse("file:///", &env(&[])).is_err());
        assert!(Target::parse("file:///a/../b", &env(&[])).is_err());
    }

    #[test]
    fn parses_s3_urls_with_defaults() {
        let t = Target::parse("s3://bucket/some/base/", &env(&[])).unwrap();
        assert_eq!(
            t,
            Target::S3 {
                bucket: "bucket".into(),
                base: "some/base".into(),
                endpoint: "https://s3.us-east-1.amazonaws.com".into(),
                region: "us-east-1".into(),
                path_style: false,
            }
        );
        assert_eq!(t.node_prefix("prod", 0), "some/base/prod/node-0");
        let bare = Target::parse("s3://bucket", &env(&[])).unwrap();
        assert_eq!(bare.node_prefix("c", 1), "c/node-1");
    }

    #[test]
    fn parses_s3_knobs() {
        let t = Target::parse(
            "s3://b/p",
            &env(&[
                ("MAREKVS_BACKUP_S3_REGION", "eu-west-1"),
                ("MAREKVS_BACKUP_S3_ENDPOINT", "http://minio:9000/"),
                ("MAREKVS_BACKUP_S3_PATH_STYLE", "true"),
            ]),
        )
        .unwrap();
        match t {
            Target::S3 {
                endpoint,
                region,
                path_style,
                ..
            } => {
                assert_eq!(endpoint, "http://minio:9000");
                assert_eq!(region, "eu-west-1");
                assert!(path_style);
            }
            other => panic!("{other:?}"),
        }
        // Region alone derives the AWS endpoint.
        match Target::parse(
            "s3://b",
            &env(&[("MAREKVS_BACKUP_S3_REGION", "ap-south-1")]),
        )
        .unwrap()
        {
            Target::S3 { endpoint, .. } => {
                assert_eq!(endpoint, "https://s3.ap-south-1.amazonaws.com")
            }
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn rejects_bad_urls() {
        for bad in [
            "",
            "http://x",
            "s3://",
            "s3:///x",
            "s3://b/a//c",
            "s3://b/a/../c",
            "gs://b/x",
        ] {
            assert!(Target::parse(bad, &env(&[])).is_err(), "{bad:?} accepted");
        }
        assert!(Target::parse(
            "s3://b",
            &env(&[("MAREKVS_BACKUP_S3_ENDPOINT", "minio:9000")])
        )
        .is_err());
        assert!(
            Target::parse("s3://b", &env(&[("MAREKVS_BACKUP_S3_PATH_STYLE", "maybe")])).is_err()
        );
    }

    #[test]
    fn describe_carries_no_secrets_and_distinguishes_destinations() {
        let a = Target::parse("s3://b/x", &env(&[])).unwrap();
        let b = Target::parse("s3://b/y", &env(&[])).unwrap();
        assert_ne!(a.describe(), b.describe());
        assert_eq!(
            a.describe(),
            "s3://b/x @ https://s3.us-east-1.amazonaws.com"
        );
    }

    #[test]
    fn s3_without_the_feature_is_refused_up_front() {
        let t = Target::parse("s3://b/x", &env(&[])).unwrap();
        assert_eq!(t.check_supported().is_ok(), cfg!(feature = "s3"));
        let f = Target::parse("file:///x", &env(&[])).unwrap();
        assert!(f.check_supported().is_ok());
    }

    #[test]
    fn cluster_names() {
        assert!(check_cluster_name("marekvs").is_ok());
        assert!(check_cluster_name("prod-eu_1.a").is_ok());
        for bad in ["", ".", "..", "a/b", "a b"] {
            assert!(check_cluster_name(bad).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn generation_names_round_trip_and_sort() {
        // 2026-12-06T12:34:56Z
        let secs = 1_796_560_496;
        let name = generation_name(secs * 1000 + 999);
        assert_eq!(name, "gen-20261206T123456Z");
        assert_eq!(parse_generation_secs(&name), Some(secs));
        assert!(is_generation_name(&name));
        assert_eq!(generation_name(0), "gen-19700101T000000Z");
        // Leap day and year boundaries.
        let leap = parse_generation_secs("gen-20240229T235959Z").unwrap();
        assert_eq!(utc_compact(leap + 1), "20240301T000000Z");
        assert_eq!(
            utc_compact(parse_generation_secs("gen-20251231T235959Z").unwrap() + 1),
            "20260101T000000Z"
        );
        for bad in [
            "gen-20240230T000000Z",
            "gen-2024022T000000Z",
            "gen-20240229T240000Z",
            "gen-20240229X000000Z",
            "gen-2024022a000000Z",
            "20240229T000000Z",
            "gen-20240229T000000",
        ] {
            assert!(!is_generation_name(bad), "{bad}");
        }
        // Lexicographic order == time order.
        let mut v = [
            generation_name(3_000_000_000_000),
            generation_name(1_000),
            generation_name(1_700_000_000_000),
        ];
        v.sort();
        assert_eq!(v[0], generation_name(1_000));
        assert_eq!(v[2], generation_name(3_000_000_000_000));
    }

    #[test]
    fn leaf_and_join() {
        assert_eq!(leaf("a/b/gen-x/"), "gen-x");
        assert_eq!(leaf("gen-x"), "gen-x");
        assert_eq!(join("a/b/", "c"), "a/b/c");
        assert_eq!(join("", "c"), "c");
    }

    #[test]
    fn endpoint_credentials_are_redacted() {
        assert_eq!(
            redact_userinfo("https://AKIA:secret@minio.local:9000/x"),
            "https://***@minio.local:9000/x"
        );
        assert_eq!(redact_userinfo("http://minio:9000"), "http://minio:9000");
        assert_eq!(redact_userinfo("http://h/p@q"), "http://h/p@q");
        let t = Target::S3 {
            bucket: "b".into(),
            base: String::new(),
            endpoint: "http://u:pw@minio:9000".into(),
            region: "r".into(),
            path_style: true,
        };
        assert_eq!(t.describe(), "s3://b @ http://***@minio:9000");
        assert!(!format!("{t:?}").contains("pw"));
    }
}
