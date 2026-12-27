//! One authenticated session for SQL and replication commands. A replication
//! connection runs plain SQL too, so setup, the initial copy and the stream
//! all share one client, one TLS configuration and one set of pinned settings:
//! a value is printed the same way by a copy and by the stream.

use std::time::Duration;

use bytes::Bytes;
use pgwire_replication::config::{ReplicationConfig, TlsConfig};
use pgwire_replication::{PgWireError, ReplicationClient};

use crate::config::Source;

pub type Row = Vec<Option<Bytes>>;

#[derive(Debug, thiserror::Error)]
pub enum PgError {
    #[error("{0}")]
    Config(#[from] crate::config::ConfigError),
    #[error("{0}")]
    Pg(#[from] PgWireError),
    #[error("{0}")]
    Decode(#[from] crate::pgoutput::DecodeError),
    #[error("PostgreSQL did not answer within {0:?}: {1}")]
    Timeout(Duration, String),
    /// The database or the configuration needs a change by hand.
    #[error("{0}")]
    Setup(String),
    #[error("{0}")]
    Store(String),
}

/// Pinned so that values print the same whatever the server or role defaults.
const OPTIONS: &str = "-c datestyle=ISO -c intervalstyle=postgres -c timezone=UTC \
     -c extra_float_digits=1 -c bytea_output=hex -c standard_conforming_strings=on \
     -c statement_timeout=0 -c idle_in_transaction_session_timeout=0";

pub const QUERY_TIMEOUT: Duration = Duration::from_secs(30);

pub fn client_config(s: &Source) -> Result<ReplicationConfig, PgError> {
    let mut tls = TlsConfig::disabled();
    tls.mode = s.tls;
    tls.ca_pem_path = s.ca_file.clone();
    if let Some((cert, key)) = &s.client_cert {
        tls = tls.with_client_cert(cert, key);
    }
    Ok(ReplicationConfig::new(
        s.host.clone(),
        s.user.clone(),
        s.read_password()?,
        s.database.clone(),
        s.slot.clone(),
        s.publication.as_str(),
    )
    .with_port(s.port)
    .with_tls(tls)
    .with_options(OPTIONS)
    .with_status_interval(Duration::from_secs(1))
    .with_buffer_size(1024)
    .with_application_name(format!("marekvs-{}", s.name)))
}

pub struct Conn(ReplicationClient);

impl Conn {
    pub async fn open(s: &Source) -> Result<Conn, PgError> {
        let mut c = Conn(ReplicationClient::connect_gated(client_config(s)?).await?);
        c.query("SELECT 1").await?; // reports connect and login errors here
        Ok(c)
    }

    pub async fn query(&mut self, sql: &str) -> Result<Vec<Row>, PgError> {
        self.query_within(QUERY_TIMEOUT, sql).await
    }

    pub async fn query_within(&mut self, limit: Duration, sql: &str) -> Result<Vec<Row>, PgError> {
        match tokio::time::timeout(limit, self.0.simple_query(sql)).await {
            Ok(r) => Ok(r?),
            Err(_) => {
                // The reply would answer the next query: end the session.
                self.0.abort();
                Err(PgError::Timeout(limit, sql.chars().take(80).collect()))
            }
        }
    }

    /// The first column of every row, as text; NULLs are left out.
    pub async fn texts(&mut self, sql: &str) -> Result<Vec<String>, PgError> {
        Ok(self
            .query(sql)
            .await?
            .into_iter()
            .filter_map(|r| text(r.first()?.as_ref()))
            .collect())
    }
}

pub fn text(v: Option<&Bytes>) -> Option<String> {
    v.map(|b| String::from_utf8_lossy(b).into_owned())
}

/// A running stream. A dropped client winds its worker down in the background,
/// still holding the slot; aborting frees the slot at once.
pub struct Stream(ReplicationClient);

impl Conn {
    /// Turn the session into the change stream of the source's slot.
    pub async fn stream(mut self) -> Result<Stream, PgError> {
        self.0.start().await?;
        let mut s = Stream(self.0);
        match tokio::time::timeout(QUERY_TIMEOUT, s.0.wait_started()).await {
            Ok(r) => r?,
            Err(_) => {
                return Err(PgError::Timeout(QUERY_TIMEOUT, "START_REPLICATION".into()));
            }
        }
        Ok(s)
    }
}

impl std::ops::Deref for Stream {
    type Target = ReplicationClient;
    fn deref(&self) -> &ReplicationClient {
        &self.0
    }
}

impl std::ops::DerefMut for Stream {
    fn deref_mut(&mut self) -> &mut ReplicationClient {
        &mut self.0
    }
}

impl Drop for Stream {
    fn drop(&mut self) {
        self.0.abort();
    }
}
