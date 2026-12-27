//! The consumer of one source: set up, copy if needed, stream, confirm.

use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use pgwire_replication::client::ReplicationEvent;
use pgwire_replication::Lsn;
use tokio::time::{sleep, MissedTickBehavior};

use crate::apply::{Lanes, SideConn};
use crate::config::{Setup, Source};
use crate::conn::{text, Conn, PgError};
use crate::metrics::SourceMetrics;
use crate::pgoutput::{self, Message};
use crate::rows::{cells_of, Layout, TableInfo};
use crate::setup;
use crate::state::{Phase, State, Want};
use crate::{flush_name, PgMirror, POLL};

const FETCH_TIMEOUT: Duration = Duration::from_secs(600);
const MONITOR_EVERY: Duration = Duration::from_secs(15);
const RECORD_WAIT: Duration = Duration::from_secs(30);
const MAX_BACKOFF: Duration = Duration::from_secs(30);
/// Aim for one page of the copy.
const PAGE_BYTES: usize = 4 << 20;

pub struct Consumer {
    pub ctl: Arc<PgMirror>,
    pub name: String,
    pub source: Option<Arc<Source>>,
    pub want: Want,
    pub metrics: SourceMetrics,
}

impl Drop for Consumer {
    fn drop(&mut self) {
        self.metrics.set_connected(false);
    }
}

impl Consumer {
    /// Runs until aborted, or until a drop is complete.
    pub async fn run(self) {
        let mut wait = Duration::from_secs(1);
        loop {
            let began = tokio::time::Instant::now();
            let r = match (&self.source, self.want.dropped) {
                (_, true) => match self.drop_source().await {
                    Ok(()) => return,
                    Err(e) => Err(e),
                },
                (Some(s), false) => self.replicate(s).await,
                (None, false) => return,
            };
            self.metrics.set_connected(false);
            let Err(e) = r else { continue };
            self.metrics.errors.inc();
            tracing::warn!(source = self.name, %e, "PostgreSQL replication interrupted; retrying");
            let mut st = self.ctl.state_of(&self.name);
            if st.error != e.to_string() {
                st.error = e.to_string();
                st.node = self.ctl.engine.store.node_id;
                let _ = self.ctl.save_state(&self.name, st).await;
            }
            if began.elapsed() > MAX_BACKOFF {
                wait = Duration::from_secs(1);
            }
            sleep(wait).await;
            wait = (wait * 2).min(MAX_BACKOFF);
        }
    }

    async fn save(&self, st: &mut State) -> Result<(), PgError> {
        st.hlc = self.ctl.engine.store.hlc.now();
        st.node = self.ctl.engine.store.node_id;
        self.ctl
            .save_state(&self.name, st.clone())
            .await
            .map_err(PgError::Store)
    }

    async fn drop_source(&self) -> Result<(), PgError> {
        let mut st = self.ctl.load_state(&self.name).await?;
        if !st.released(&self.want) {
            // A previous consumer on another node stops at its next poll.
            sleep(2 * POLL).await;
            if self.want.delete_data {
                let mut prefixes = st.prefixes.clone();
                prefixes.extend(self.source.iter().flat_map(|s| prefixes_of(s)));
                self.ctl.purge(&prefixes).await.map_err(PgError::Store)?;
            }
            st.epoch = self.want.epoch;
            st.phase = Phase::Dropping;
            st.error.clear();
            st.warnings.clear();
            self.save(&mut st).await?;
        }
        if st.phase == Phase::Dropped {
            return Ok(());
        }
        match &self.source {
            Some(s) if s.setup == Setup::Managed => {
                let mut conn = Conn::open(s).await?;
                setup::teardown(&mut conn, s).await?;
            }
            Some(s) => st.warnings.push(format!(
                "slot {} was not created by marekvs and still retains WAL; drop it in PostgreSQL",
                s.slot
            )),
            None => st.warnings.push(
                "the source is not in this node's config: drop its slot and publication in \
                 PostgreSQL by hand"
                    .to_string(),
            ),
        }
        for w in &st.warnings {
            tracing::warn!(source = self.name, "{w}");
        }
        st.phase = Phase::Dropped;
        st.error.clear();
        self.save(&mut st).await?;
        tracing::info!(source = self.name, "PostgreSQL replication dropped");
        Ok(())
    }

    async fn replicate(&self, s: &Arc<Source>) -> Result<(), PgError> {
        let engine = &self.ctl.engine;
        let mut st = self.ctl.load_state(&self.name).await?;
        // The predecessor may have written for a moment after its last report.
        // `observe` limits this to the cluster's allowed clock drift.
        if st.hlc > 0 {
            engine.store.hlc.observe(st.hlc + (5_000 << 16));
        }
        let mut conn = Conn::open(s).await?;
        let ready = setup::prepare(&mut conn, s).await?;
        for w in ready.warnings.iter().filter(|w| !st.warnings.contains(w)) {
            tracing::warn!(source = self.name, "{w}");
        }
        st.warnings = ready.warnings.clone();
        st.on_flush = flush_name(s.on_flush).to_string();

        let mut slot = setup::slot(&mut conn, s).await?;
        // After a restart this node's copy of the record may be old, and an
        // old record looks like a slot that skipped changes. Give the current
        // one time to arrive before paying for a new copy.
        let known = st.phase == Phase::Streaming && st.epoch == self.want.epoch;
        let patience = tokio::time::Instant::now() + RECORD_WAIT;
        while known
            && self.ctl.cluster.view().members.len() > 1
            && slot.as_ref().is_none_or(|x| x.confirmed > st.lsn)
            && tokio::time::Instant::now() < patience
        {
            sleep(POLL).await;
            let seen = self.ctl.load_state(&self.name).await?;
            (st.lsn, st.hlc, st.phase) = (seen.lsn, seen.hlc, seen.phase);
            slot = setup::slot(&mut conn, s).await?;
        }
        engine.store.hlc.observe(st.hlc);
        if slot.as_ref().is_some_and(|x| x.active) {
            return Err(PgError::Setup(format!(
                "slot {} is in use; waiting for the other consumer to disconnect",
                s.slot
            )));
        }
        let reason = match &slot {
            None => Some("there is no slot".to_string()),
            Some(x) if x.lost.is_some() => {
                Some(format!("the slot was lost: {}", x.lost.as_deref().unwrap()))
            }
            _ if st.phase != Phase::Streaming => Some("no complete copy yet".into()),
            _ if st.epoch != self.want.epoch => Some("requested".into()),
            _ if ready.changed || st.fingerprint != s.fingerprint() => {
                Some("the configuration changed".into())
            }
            _ if st.system != ready.system => Some("this is another database".into()),
            Some(x) if x.confirmed > st.lsn => Some("the slot skipped changes".into()),
            Some(_) if setup::current_lsn(&mut conn).await? < st.lsn => {
                Some("the server is behind what was already replicated".into())
            }
            Some(_) => None,
        };
        let side = Arc::new(SideConn::new(s.clone()));
        let lanes = Lanes::new(engine.clone(), side.clone(), self.metrics.clone());
        if let Some(reason) = reason {
            tracing::info!(source = self.name, reason, "copying from PostgreSQL");
            self.metrics.resyncs.inc();
            match s.setup {
                Setup::Managed => {
                    if slot.is_some() {
                        setup::drop_slot(&mut conn, s).await?;
                    }
                    setup::create_slot(&mut conn, s).await?;
                    slot = setup::slot(&mut conn, s).await?;
                }
                Setup::External => match &slot {
                    None => {
                        return Err(PgError::Setup(format!(
                            "slot {} does not exist; create it with: {}",
                            s.slot,
                            crate::sql::create_slot(s)
                        )))
                    }
                    Some(x) if x.lost.is_some() => {
                        return Err(PgError::Setup(format!(
                            "slot {} was lost; drop it and create it again",
                            s.slot
                        )))
                    }
                    Some(_) => {}
                },
            }
            st.phase = Phase::Copying;
            st.epoch = self.want.epoch;
            st.fingerprint = s.fingerprint();
            st.system = ready.system.clone();
            st.lsn = slot.map_or(0, |x| x.confirmed);
            st.prefixes = prefixes_of(s);
            st.error.clear();
            self.save(&mut st).await?;
            self.copy(&mut conn, &ready.tables, &lanes, &mut st).await?;
        }
        st.phase = Phase::Streaming;
        st.error.clear();
        self.save(&mut st).await?;
        self.stream(s, conn, ready.tables, lanes, side, st).await
    }

    /// Copy every table, then delete what the copy did not write. The slot is
    /// older than the copy, so the stream replays whatever changes meanwhile.
    async fn copy(
        &self,
        conn: &mut Conn,
        tables: &[TableInfo],
        lanes: &Lanes,
        st: &mut State,
    ) -> Result<(), PgError> {
        let before = self.ctl.engine.store.hlc.now();
        let mut saved = tokio::time::Instant::now();
        for t in tables {
            let layout = Arc::new(Layout::of_copy(t.clone()));
            conn.query("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")
                .await?;
            conn.query(&format!(
                "DECLARE marekvs_copy NO SCROLL CURSOR FOR {}",
                t.select("")
            ))
            .await?;
            let mut page = 100;
            loop {
                let rows = conn
                    .query_within(FETCH_TIMEOUT, &format!("FETCH {page} FROM marekvs_copy"))
                    .await?;
                if rows.is_empty() {
                    break;
                }
                let n = rows.len();
                let mut bytes = 0;
                for row in rows {
                    for op in layout.insert(cells_of(row)).map_err(PgError::Setup)? {
                        bytes += op.size();
                        lanes.push(&layout, op).await?;
                    }
                }
                self.metrics.copied.inc_by(n as u64);
                page = (PAGE_BYTES / (bytes / n).max(1)).clamp(10, 5000);
                if saved.elapsed() > Duration::from_secs(1) {
                    self.save(st).await?;
                    saved = tokio::time::Instant::now();
                }
            }
            conn.query("COMMIT").await?;
        }
        lanes.barrier().await?.await?;
        let prefixes: Vec<String> = tables
            .iter()
            .map(|t| t.cfg.key.prefix().to_string())
            .collect();
        self.ctl
            .purge_before(&prefixes, before)
            .await
            .map_err(PgError::Store)
    }

    async fn stream(
        &self,
        s: &Arc<Source>,
        conn: Conn,
        tables: Vec<TableInfo>,
        lanes: Lanes,
        side: Arc<SideConn>,
        mut st: State,
    ) -> Result<(), PgError> {
        let mut stream = conn.stream().await?;
        self.metrics.set_connected(true);
        tracing::info!(
            source = self.name,
            slot = s.slot,
            "streaming from PostgreSQL"
        );
        let tables: HashMap<u32, TableInfo> = tables.into_iter().map(|t| (t.oid, t)).collect();
        let mut layouts: HashMap<u32, Arc<Layout>> = HashMap::new();
        let mut monitor = Box::pin(monitor(s.clone(), side, self.metrics.clone()));
        let mut tick = tokio::time::interval(Duration::from_secs(1));
        tick.set_missed_tick_behavior(MissedTickBehavior::Delay);

        let mut in_transaction = false;
        // Everything up to here is in the lanes.
        let mut received = 0u64;
        let mut dirty = false;
        type Confirm = Pin<Box<dyn Future<Output = Result<u64, PgError>> + Send>>;
        let mut confirm: Option<Confirm> = None;
        loop {
            tokio::select! {
                e = &mut monitor => return Err(e),
                r = async { confirm.as_mut().expect("guarded").await }, if confirm.is_some() => {
                    confirm = None;
                    let lsn = r?;
                    // First the record, then PostgreSQL (see State::lsn).
                    st.lsn = lsn;
                    self.save(&mut st).await?;
                    dirty = false;
                    stream.update_applied_lsn(Lsn(lsn));
                }
                _ = tick.tick() => {
                    if dirty {
                        self.save(&mut st).await?;
                        dirty = false;
                    }
                    if confirm.is_none() && received > st.lsn {
                        let written = lanes.barrier().await?;
                        confirm = Some(Box::pin(settled(self.ctl.clone(), written, received)));
                    }
                }
                ev = stream.recv() => {
                    let Some(ev) = ev? else {
                        return Err(PgError::Store("PostgreSQL ended the stream".into()));
                    };
                    match ev {
                        ReplicationEvent::Begin { .. } => in_transaction = true,
                        ReplicationEvent::Commit { end_lsn, .. } => {
                            in_transaction = false;
                            received = received.max(end_lsn.0);
                        }
                        ReplicationEvent::KeepAlive { wal_end, .. } if !in_transaction => {
                            received = received.max(wal_end.0);
                        }
                        ReplicationEvent::XLogData { data, .. } => {
                            dirty = true;
                            self.change(pgoutput::decode(data)?, &tables, &mut layouts, &lanes)
                                .await?;
                        }
                        _ => {}
                    }
                }
            }
        }
    }

    async fn change(
        &self,
        msg: Message,
        tables: &HashMap<u32, TableInfo>,
        layouts: &mut HashMap<u32, Arc<Layout>>,
        lanes: &Lanes,
    ) -> Result<(), PgError> {
        // An external publication may hold tables that are not configured.
        let (rel, op, ops) = match msg {
            Message::Relation(r) => {
                if let Some(t) = tables.get(&r.id) {
                    let l = Layout::of_relation(t.clone(), &r).map_err(PgError::Setup)?;
                    layouts.insert(r.id, Arc::new(l));
                }
                return Ok(());
            }
            Message::Truncate { rels } => {
                let prefixes: Vec<String> = rels
                    .iter()
                    .filter_map(|r| Some(tables.get(r)?.cfg.key.prefix().to_string()))
                    .collect();
                self.metrics.change("truncate");
                // Rows before the TRUNCATE must be older than the purge.
                lanes.barrier().await?.await?;
                return self.ctl.purge(&prefixes).await.map_err(PgError::Store);
            }
            Message::Other => return Ok(()),
            Message::Insert { rel, new } => {
                let Some(l) = layouts.get(&rel) else {
                    return Ok(());
                };
                (l, "insert", l.insert(new))
            }
            Message::Update { rel, old, new } => {
                let Some(l) = layouts.get(&rel) else {
                    return Ok(());
                };
                (l, "update", l.update(old, new))
            }
            Message::Delete { rel, old } => {
                let Some(l) = layouts.get(&rel) else {
                    return Ok(());
                };
                (l, "delete", l.delete(old))
            }
        };
        self.metrics.change(op);
        for op in ops.map_err(PgError::Setup)? {
            lanes.push(rel, op).await?;
        }
        Ok(())
    }
}

pub fn prefixes_of(s: &Source) -> Vec<String> {
    s.tables
        .iter()
        .map(|t| t.key.prefix().to_string())
        .collect()
}

/// `lsn`, once all writes before it are on disk here and held by a second
/// home replica.
async fn settled(
    ctl: Arc<PgMirror>,
    written: impl Future<Output = Result<(), PgError>> + Send,
    lsn: u64,
) -> Result<u64, PgError> {
    written.await?;
    let seq = ctl.peers.ring_seq();
    let store = ctl.engine.store.clone();
    tokio::task::spawn_blocking(move || store.db.sync_wal())
        .await
        .map_err(|e| PgError::Store(e.to_string()))?
        .map_err(|e| PgError::Store(format!("WAL sync: {e}")))?;
    while !ctl.peers.replicated_through(seq) {
        sleep(Duration::from_millis(50)).await;
    }
    Ok(lsn)
}

/// Reports lag. An idle stream carries no traffic from the server, so this is
/// also what notices a dead connection.
async fn monitor(s: Arc<Source>, side: Arc<SideConn>, metrics: SourceMetrics) -> PgError {
    let sql = format!(
        "SELECT pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn)::bigint, \
         pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)::bigint \
         FROM pg_replication_slots WHERE slot_name = {}",
        crate::sql::literal(&s.slot)
    );
    loop {
        match side.query(&sql).await {
            Ok(rows) => {
                let get = |i: usize| -> i64 {
                    rows.first()
                        .and_then(|r| text(r.get(i)?.as_ref()))
                        .and_then(|v| v.parse().ok())
                        .unwrap_or(0)
                };
                metrics.set_wal(get(0), get(1));
            }
            Err(e) => return e,
        }
        sleep(MONITOR_EVERY).await;
    }
}
