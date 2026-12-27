//! Applies row changes: in order per key, in parallel across keys, with
//! bounded memory. A failed write is retried until it succeeds.

use std::sync::atomic::Ordering::Relaxed;
use std::sync::Arc;
use std::time::Duration;

use marekvs_engine::{mirror, Engine};
use tokio::sync::{mpsc, oneshot, Mutex, OwnedSemaphorePermit, Semaphore};
use tokio::task::JoinSet;

use crate::config::{Format, Source};
use crate::conn::{Conn, PgError};
use crate::metrics::SourceMetrics;
use crate::rows::{cells_of, Layout, Op};

const LANES: usize = 64;
const QUEUE: usize = 256;
/// Row data waiting in all lanes, in KiB.
const MEMORY_KIB: usize = 64 * 1024;

/// The second session: re-reads rows and watches the slot.
pub struct SideConn {
    source: Arc<Source>,
    conn: Mutex<Option<Conn>>,
}

impl SideConn {
    pub fn new(source: Arc<Source>) -> SideConn {
        SideConn {
            source,
            conn: Mutex::new(None),
        }
    }

    pub async fn query(&self, sql: &str) -> Result<Vec<crate::conn::Row>, PgError> {
        let mut guard = self.conn.lock().await;
        // Taken out while in use: a cancelled or failed query leaves no
        // half-used session behind.
        let mut conn = match guard.take() {
            Some(c) => c,
            None => Conn::open(&self.source).await?,
        };
        let r = conn.query(sql).await;
        let usable = match &r {
            Ok(_) => true,
            Err(PgError::Pg(e)) => e.is_server(),
            Err(_) => false,
        };
        if usable {
            *guard = Some(conn);
        }
        r
    }
}

enum Msg {
    Row(Arc<Layout>, Op, OwnedSemaphorePermit),
    Barrier(oneshot::Sender<()>),
}

pub struct Lanes {
    tx: Vec<mpsc::Sender<Msg>>,
    memory: Arc<Semaphore>,
    /// Dropping the set aborts the lanes.
    _tasks: JoinSet<()>,
}

fn gone<T>(_: T) -> PgError {
    PgError::Store("a writer task ended unexpectedly".into())
}

impl Lanes {
    pub fn new(engine: Arc<Engine>, side: Arc<SideConn>, metrics: SourceMetrics) -> Lanes {
        let mut tasks = JoinSet::new();
        let tx = (0..LANES)
            .map(|_| {
                let (tx, mut rx) = mpsc::channel(QUEUE);
                let (engine, side, metrics) = (engine.clone(), side.clone(), metrics.clone());
                tasks.spawn(async move {
                    while let Some(msg) = rx.recv().await {
                        match msg {
                            Msg::Barrier(done) => {
                                let _ = done.send(());
                            }
                            Msg::Row(layout, op, _memory) => {
                                persist(&engine, &side, &metrics, &layout, &op).await;
                            }
                        }
                    }
                });
                tx
            })
            .collect();
        Lanes {
            tx,
            memory: Arc::new(Semaphore::new(MEMORY_KIB)),
            _tasks: tasks,
        }
    }

    pub async fn push(&self, layout: &Arc<Layout>, op: Op) -> Result<(), PgError> {
        let kib = (op.size() / 1024 + 1).min(MEMORY_KIB) as u32;
        let permit = self
            .memory
            .clone()
            .acquire_many_owned(kib)
            .await
            .map_err(gone)?;
        let lane = xxhash_rust::xxh3::xxh3_64(op.key()) as usize % LANES;
        self.tx[lane]
            .send(Msg::Row(layout.clone(), op, permit))
            .await
            .map_err(gone)
    }

    /// Resolves once everything pushed before this call is written.
    pub async fn barrier(
        &self,
    ) -> Result<impl std::future::Future<Output = Result<(), PgError>> + Send + 'static, PgError>
    {
        let mut waits = Vec::with_capacity(LANES);
        for tx in &self.tx {
            let (done, wait) = oneshot::channel();
            tx.send(Msg::Barrier(done)).await.map_err(gone)?;
            waits.push(wait);
        }
        Ok(async move {
            for w in waits {
                w.await.map_err(gone)?;
            }
            Ok(())
        })
    }
}

async fn persist(
    engine: &Arc<Engine>,
    side: &SideConn,
    metrics: &SourceMetrics,
    layout: &Layout,
    op: &Op,
) {
    let mut wait = Duration::from_millis(100);
    loop {
        // The same stops that refuse client writes (cmd::dispatch).
        while engine.write_stopped.load(Relaxed)
            || engine.compaction_stopped.load(Relaxed)
            || engine.shutting_down.load(Relaxed)
        {
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
        match write(engine, side, layout, op).await {
            Ok(()) => return,
            Err(e) => {
                metrics.errors.inc();
                tracing::warn!(
                    source = side.source.name,
                    key = %String::from_utf8_lossy(op.key()),
                    %e,
                    "could not write a replicated row; retrying"
                );
                tokio::time::sleep(wait).await;
                wait = (wait * 2).min(Duration::from_secs(10));
            }
        }
    }
}

async fn write(
    engine: &Arc<Engine>,
    side: &SideConn,
    layout: &Layout,
    op: &Op,
) -> Result<(), PgError> {
    let (key, cells, moved) = match op {
        Op::Delete { key } => {
            return mirror::delete(engine, key.clone(), layout.ctype())
                .await
                .map_err(PgError::Store)
        }
        Op::Put { key, cells, moved } => (key, cells, *moved),
    };
    let unchanged = layout.unchanged(cells);
    if unchanged.is_empty() {
        return replace(engine, layout, key, cells).await;
    }
    if !moved {
        let patched = match layout.table.cfg.format {
            Format::Hash => {
                let must = unchanged.into_iter().map(String::into_bytes).collect();
                let set = layout.hash_fields(cells);
                mirror::patch_hash(engine, key.clone(), set, layout.nulls(cells), must).await
            }
            Format::Json => {
                let set = layout.json_fields(cells);
                mirror::patch_json(engine, key.clone(), set, unchanged).await
            }
        };
        if patched.map_err(PgError::Store)? {
            return Ok(());
        }
    }
    // The unsent value is not here (a NULL looks the same in a hash): read the
    // row. It may already be newer than this change; the changes in between
    // follow and lead to the same end.
    let rows = side.query(&layout.reread(cells)).await?;
    match rows.into_iter().next() {
        Some(row) => {
            let copy = Layout::of_copy(layout.table.clone());
            replace(engine, &copy, key, &cells_of(row)).await
        }
        None => mirror::delete(engine, key.clone(), layout.ctype())
            .await
            .map_err(PgError::Store),
    }
}

async fn replace(
    engine: &Arc<Engine>,
    layout: &Layout,
    key: &[u8],
    cells: &[crate::pgoutput::Cell],
) -> Result<(), PgError> {
    match layout.table.cfg.format {
        Format::Hash => mirror::replace_hash(engine, key.to_vec(), layout.hash_fields(cells)).await,
        Format::Json => {
            let doc = layout.json_fields(cells).into_iter().collect();
            mirror::replace_json(engine, key.to_vec(), serde_json::Value::Object(doc)).await
        }
    }
    .map_err(PgError::Store)
}
