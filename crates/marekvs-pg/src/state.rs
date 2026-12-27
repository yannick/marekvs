//! Cluster-wide records, kept in hidden replicated hashes (one field per
//! source or key prefix, JSON values). Every node polls them.

use std::collections::BTreeMap;
use std::sync::Arc;

use marekvs_engine::{mirror, Engine};
use serde::{de::DeserializeOwned, Deserialize, Serialize};

pub const WANT: &[u8] = b"\0pg:want";
pub const STATE: &[u8] = b"\0pg:state";
pub const PURGE: &[u8] = b"\0pg:purge";

/// What the operator asked for, by command or by `FLUSHALL`. Absent: run.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Want {
    pub dropped: bool,
    pub delete_data: bool,
    /// Raised by every request; a consumer that sees a new one starts over.
    pub epoch: u64,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Phase {
    #[default]
    Starting,
    Copying,
    Streaming,
    /// Keys are released; slot and publication are still to be dropped.
    Dropping,
    Dropped,
}

impl Phase {
    pub fn as_str(self) -> &'static str {
        match self {
            Phase::Starting => "starting",
            Phase::Copying => "copying",
            Phase::Streaming => "streaming",
            Phase::Dropping => "dropping",
            Phase::Dropped => "dropped",
        }
    }
}

/// What the consumer reports.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct State {
    pub phase: Phase,
    /// The [`Want::epoch`] this state answers.
    pub epoch: u64,
    pub fingerprint: String,
    /// PostgreSQL's system identifier: another one is another database.
    pub system: String,
    /// Written before the position is confirmed to PostgreSQL, so a slot that
    /// is ahead of it was not advanced by marekvs.
    pub lsn: u64,
    /// The consumer's clock. A successor must not write below it.
    pub hlc: u64,
    pub node: u16,
    pub error: String,
    pub warnings: Vec<String>,
    pub prefixes: Vec<String>,
    /// `skip`, `drop` or `clear`, for nodes that lack the source's config.
    pub on_flush: String,
}

impl State {
    /// The keys no longer belong to the source.
    pub fn released(&self, want: &Want) -> bool {
        want.dropped
            && self.epoch == want.epoch
            && matches!(self.phase, Phase::Dropping | Phase::Dropped)
    }
}

/// Every record under the prefix older than `before` is deleted.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Purge {
    pub before: u64,
    pub origin: u16,
}

pub async fn load<T: DeserializeOwned>(
    engine: &Arc<Engine>,
    key: &'static [u8],
) -> Result<BTreeMap<String, T>, String> {
    Ok(mirror::sys_all(engine, key)
        .await?
        .into_iter()
        .filter_map(|(f, v)| Some((String::from_utf8(f).ok()?, serde_json::from_slice(&v).ok()?)))
        .collect())
}

pub async fn save<T: Serialize>(
    engine: &Arc<Engine>,
    key: &'static [u8],
    field: &str,
    value: &T,
) -> Result<(), String> {
    let v = serde_json::to_vec(value).map_err(|e| e.to_string())?;
    mirror::sys_set(engine, key, field, v).await
}
