//! Storage faults must fail the command, never read as "absent".
//!
//! A point read that fails in ondaDB (I/O error, checksum mismatch, a reader
//! that cannot be reopened, an unreachable remote tier) used to be logged and
//! reported as a miss. A miss is an answer: `GET` returned nil, `EXISTS` 0,
//! `SET NX` overwrote, `INCR` restarted from zero, a collection head looked
//! absent and was recreated. This module replaces that policy.
//!
//! # Fault scopes
//!
//! The Redis command helpers return plain values (`Option<..>`, `bool`,
//! counts) through many layers, as the scan helpers do (see
//! [`super::scan_prefix_cmd`]). Rather than thread a `Result` through every
//! one, a failed read is recorded in the scope it happened in. There are two
//! levels:
//!
//! - a **command scope** for every command dispatched through
//!   `cmd::dispatch` ([`scoped`]), held in a tokio task-local;
//! - a **job scope** for every shard job, held in a thread-local of the shard
//!   thread. [`super::Store::run`] opens one per job (inline jobs, which Lua
//!   uses, included), starts it failed if the command already is, and reports
//!   a fault back to the command scope when the job ends. Jobs that belong to
//!   no command (replication apply, read-through serving, expiry, seed) get a
//!   job scope from the shard loop.
//!
//! Once a job scope has recorded a fault:
//!
//! 1. **No further write lands in it.** Every write primitive in
//!    [`super`] ([`super::put_raw`], [`super::del_raw`],
//!    [`super::put_many_lww`], [`super::write_merged`], and the direct puts in
//!    the command layer) checks [`writes_fenced`] and refuses. A
//!    read-before-write that failed therefore writes nothing, whatever the
//!    handler goes on to compute from the default it was handed. Later jobs
//!    of the same command start fenced, so a multi-key command whose check
//!    failed on one shard writes nothing on the others either.
//! 2. **The reply becomes an error.** `cmd::dispatch` replaces the handler's
//!    reply with [`ioerr_reply_text`]. Inside MULTI/EXEC that is the queued
//!    command's own reply; from Lua, `redis.call` raises it.
//!
//! The Option-returning helpers record through [`fault_on_error`]. The
//! `try_*` and `with_*` helpers return the error instead and record nothing:
//! a caller that handles the error itself (the replication apply path,
//! read-through serving, anti-entropy) uses those and is not fenced by a
//! fault it already dealt with.
//!
//! Writes that happened *before* the failed read in the same command are not
//! undone; that is the same contract as a dropped connection (the client must
//! re-read to learn the outcome), and the error text says so.
//!
//! Nothing here allocates unless a fault happens: both scopes live inline in
//! a task-local and a thread-local, and a job's fault travels back to its
//! command with the job's result.
//!
//! # Fault injection
//!
//! [`Injector`] fails point reads of chosen keys with an `Io` error, so tests
//! can exercise these paths without corrupting files. It is one relaxed
//! atomic load per read when unarmed.

use std::cell::{Cell, RefCell};
use std::future::Future;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

/// Process-wide count of point reads (`get`, `get_into`, one key of a
/// `multi_get`) that failed with anything other than `NotFound`. Polled into
/// `marekvs_storage_read_errors_total`.
static READ_ERRORS: AtomicU64 = AtomicU64::new(0);
/// Writes (puts, deletes, batch commits) that ondaDB refused. Polled into
/// `marekvs_storage_write_errors_total`.
static WRITE_ERRORS: AtomicU64 = AtomicU64::new(0);
/// Writes skipped because their scope had already seen a storage fault.
/// Polled into `marekvs_storage_writes_fenced_total`.
static WRITES_FENCED: AtomicU64 = AtomicU64::new(0);
/// Commands whose reply was replaced by a storage error. Polled into
/// `marekvs_storage_fault_replies_total`.
static FAULT_REPLIES: AtomicU64 = AtomicU64::new(0);

pub fn read_errors_total() -> u64 {
    READ_ERRORS.load(Ordering::Relaxed)
}

pub fn write_errors_total() -> u64 {
    WRITE_ERRORS.load(Ordering::Relaxed)
}

pub fn writes_fenced_total() -> u64 {
    WRITES_FENCED.load(Ordering::Relaxed)
}

pub fn fault_replies_total() -> u64 {
    FAULT_REPLIES.load(Ordering::Relaxed)
}

/// Count one failed point read. Called by the read primitives for every
/// error, whether or not the caller then handles it.
pub(crate) fn count_read_error() {
    READ_ERRORS.fetch_add(1, Ordering::Relaxed);
}

/// Count a write that ondaDB refused, for callers that propagate the error.
pub(crate) fn count_write_error() {
    WRITE_ERRORS.fetch_add(1, Ordering::Relaxed);
}

// ---------------------------------------------------------------------------
// command scope
// ---------------------------------------------------------------------------

/// One command's storage-fault state.
#[derive(Debug, Default)]
struct CommandScope {
    failed: AtomicBool,
    /// The first fault, for the error reply.
    first: RefCell<Option<String>>,
}

tokio::task_local! {
    /// The scope of the command being dispatched by this task.
    static COMMAND: CommandScope;
}

/// Run `fut` in a fresh command scope. Returns its output and, if a storage
/// fault happened while serving it, the first fault's description.
/// `cmd::dispatch` wraps every command in one; so does every other entry
/// point that turns storage reads into an answer for someone else (the
/// budget peer handlers, the proto binding warmer).
pub async fn scoped<F: Future>(fut: F) -> (F::Output, Option<String>) {
    scoped_with(None, fut).await
}

/// [`scoped`], starting failed with `prior` when it is `Some`.
async fn scoped_with<F: Future>(prior: Option<String>, fut: F) -> (F::Output, Option<String>) {
    let scope = CommandScope {
        failed: AtomicBool::new(prior.is_some()),
        first: RefCell::new(prior),
    };
    COMMAND
        .scope(scope, async {
            let out = fut.await;
            let fault = COMMAND.with(|s| {
                s.failed
                    .load(Ordering::Relaxed)
                    .then(|| s.first.borrow_mut().take().unwrap_or_default())
            });
            (out, fault)
        })
        .await
}

/// Run `fut`, a future the current command hands to `tokio::spawn` or a
/// `JoinSet`, in a scope of its own, and return its fault with its output so
/// the command can [`report`] it: a task-local does not cross a spawn. The
/// child scope starts failed when the command already is, so a spawned
/// read-then-write stays fenced.
pub fn inherit<F: Future>(fut: F) -> impl Future<Output = (F::Output, Option<String>)> {
    scoped_with(command_fault(), fut)
}

/// Record a fault that a spawned part of the current command reported (see
/// [`inherit`]), or that a shard job of it brought back.
pub fn report(fault: Option<String>) {
    if let Some(detail) = fault {
        let _ = COMMAND.try_with(|s| {
            s.first.borrow_mut().get_or_insert(detail);
            s.failed.store(true, Ordering::Relaxed);
        });
    }
}

/// True when this task is dispatching a command (inside [`scoped`]).
pub fn in_command() -> bool {
    COMMAND.try_with(|_| ()).is_ok()
}

/// True when the command this task is dispatching has already hit a storage
/// fault. Polling loops (blocking pops) check it so that a fault ends the
/// wait at once instead of being retried until the timeout.
pub fn command_failed() -> bool {
    COMMAND
        .try_with(|s| s.failed.load(Ordering::Relaxed))
        .unwrap_or(false)
}

// ---------------------------------------------------------------------------
// job scope
// ---------------------------------------------------------------------------

thread_local! {
    /// The running shard job's fault, if any (`JOB_FAILED` and its first
    /// description). Saved and restored by [`Enter`], so jobs nest.
    static JOB_FAILED: Cell<bool> = const { Cell::new(false) };
    static JOB_DETAIL: RefCell<Option<String>> = const { RefCell::new(None) };
}

/// Guard for one job scope; restores the enclosing job's state on drop.
pub struct Enter {
    prev_failed: bool,
    prev_detail: Option<String>,
}

impl Drop for Enter {
    fn drop(&mut self) {
        JOB_FAILED.with(|c| c.set(self.prev_failed));
        let prev = self.prev_detail.take();
        JOB_DETAIL.with(|d| *d.borrow_mut() = prev);
    }
}

/// Open a clean job scope: for one shard job that does not belong to a
/// command, or for one independent unit of work inside a job (one record of
/// a replicated batch), until the guard drops.
pub fn enter_job() -> Enter {
    enter_job_with(None)
}

/// Open a job scope that starts failed when the command it belongs to
/// already is (`prior`), so its writes are fenced from the start.
pub(crate) fn enter_job_with(prior: Option<&str>) -> Enter {
    let prev_failed = JOB_FAILED.with(|c| c.replace(prior.is_some()));
    let prev_detail = JOB_DETAIL.with(|d| d.replace(prior.map(str::to_owned)));
    Enter {
        prev_failed,
        prev_detail,
    }
}

/// The current job's fault, to carry back to its command.
pub(crate) fn job_fault() -> Option<String> {
    if JOB_FAILED.with(Cell::get) {
        Some(JOB_DETAIL.with(|d| d.borrow().clone().unwrap_or_default()))
    } else {
        None
    }
}

/// The current command's fault, to start one of its jobs failed. `Some` only
/// when the command has failed.
pub(crate) fn command_fault() -> Option<String> {
    COMMAND
        .try_with(|s| {
            s.failed
                .load(Ordering::Relaxed)
                .then(|| s.first.borrow().clone().unwrap_or_default())
        })
        .ok()
        .flatten()
}

/// Record a storage fault in the running job's scope. Its writes are fenced
/// from now on, and the command it belongs to fails.
///
/// The fault is a failed read; [`record_write_error`] records a failed
/// write. The kind leads the description the client sees.
pub fn record(what: &str, e: &dyn std::fmt::Debug) {
    record_kind("read", what, e);
}

pub(crate) fn record_kind(kind: &str, what: &str, e: &dyn std::fmt::Debug) {
    let detail = format!("{kind} failed: {what}: {e:?}");
    if JOB_FAILED.with(|c| c.replace(true)) {
        // Already failed: the first fault is the one reported.
        tracing::debug!(%detail, "further storage fault in a failed job");
        return;
    }
    tracing::error!(%detail, "storage fault; failing the command and fencing its writes");
    JOB_DETAIL.with(|d| {
        d.borrow_mut().get_or_insert(detail);
    });
}

/// Count a write that ondaDB refused and record it as a fault: a write the
/// client is told succeeded must have landed.
pub fn record_write_error(what: &str, e: &dyn std::fmt::Debug) {
    count_write_error();
    record_kind("write", what, e);
}

/// True when the running job has seen a storage fault, counting the refused
/// write. Write primitives check this and refuse.
pub fn writes_fenced() -> bool {
    let fenced = JOB_FAILED.with(Cell::get);
    if fenced {
        WRITES_FENCED.fetch_add(1, Ordering::Relaxed);
    }
    fenced
}

/// True when the running job has seen a storage fault, without counting
/// anything. For callers that act on or report the fault themselves.
pub fn job_failed() -> bool {
    JOB_FAILED.with(Cell::get)
}

/// The point-read error policy of the Option-returning helpers: record the
/// fault in the running job's scope (which fences its writes and fails its
/// command) and hand back `T::default()` so the caller's code path continues
/// to a reply that `cmd::dispatch` then replaces. The default is never the
/// answer: see the module docs.
pub fn fault_on_error<T: Default>(r: Result<T, ondadb::OndaError>) -> T {
    r.unwrap_or_else(|e| {
        record("point read", &e);
        T::default()
    })
}

/// The reply text for a command that hit a storage fault (`detail` as
/// returned by [`scoped`]).
pub fn ioerr_reply_text(detail: &str) -> String {
    FAULT_REPLIES.fetch_add(1, Ordering::Relaxed);
    format!(
        "IOERR storage {detail}; the command was not applied from that point on, \
         and earlier writes of a multi-key command may have landed; retry (see \
         marekvs_storage_read_errors_total and marekvs_storage_write_errors_total)"
    )
}

// ---------------------------------------------------------------------------
// injection
// ---------------------------------------------------------------------------

/// Test hook: fail point reads of keys that contain a registered needle.
#[derive(Debug, Default)]
pub struct Injector {
    armed: AtomicBool,
    needles: parking_lot::Mutex<Vec<Vec<u8>>>,
}

impl Injector {
    /// Fail every point read of an internal key that contains `needle`
    /// (usually a distinctive user key) until [`Injector::clear`].
    pub fn fail_reads_matching(&self, needle: &[u8]) {
        self.needles.lock().push(needle.to_vec());
        self.armed.store(true, Ordering::Relaxed);
    }

    pub fn clear(&self) {
        self.needles.lock().clear();
        self.armed.store(false, Ordering::Relaxed);
    }

    /// `Err` when a read of `ikey` must fail.
    #[inline]
    pub(crate) fn check(&self, ikey: &[u8]) -> Result<(), ondadb::OndaError> {
        if !self.armed.load(Ordering::Relaxed) {
            return Ok(());
        }
        let hit = self
            .needles
            .lock()
            .iter()
            .any(|n| !n.is_empty() && ikey.windows(n.len()).any(|w| w == n.as_slice()));
        if hit {
            Err(ondadb::OndaError::Io(std::io::Error::other(
                "injected read fault",
            )))
        } else {
            Ok(())
        }
    }
}
