//! [`BackupSink`]: the [`Storage`] a checkpoint is uploaded through.
//!
//! `DB::checkpoint_to_object_store` has no cancellation, progress reporting,
//! throttle, or retry for HTTP failures (it runs to completion or to the first
//! error). The `Storage` it is handed is the only lever, so this wrapper adds
//! them around every `put_object`:
//!
//! - **cancel**: a flag checked before each object (and between retries and
//!   while throttled). A cancelled upload fails the checkpoint, which releases
//!   ondaDB's deletion pause. In-flight PUTs are not interrupted: cancellation
//!   takes effect once they return.
//! - **progress**: uploaded objects and bytes, for `BACKUP STATUS` and metrics.
//! - **rate limit**: an optional bytes-per-second pace shared by all upload
//!   workers.
//! - **retry**: bounded retry with exponential backoff for retryable failures
//!   (5xx, 408, 429, transport errors). ondaDB's S3 backend only retries
//!   transport errors, a few times within ~200 ms, so a single 503 SlowDown
//!   would otherwise fail a whole backup.
//!
//! Reads (`open_read`, and `size` / `read_exact_at` on the handle it returns)
//! get the same retry, so a restore survives a 503 or a dropped connection
//! too. Everything else delegates to the wrapped store.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use ondadb::storage::{ReadHandle, StorageWriter};
use ondadb::{CreateOutcome, ObjectInfo, OndaError, PrefixPage, Storage};

/// Upload counters shared with the status surface.
#[derive(Debug, Default)]
pub struct Progress {
    pub objects_done: AtomicU64,
    pub bytes_done: AtomicU64,
    /// Retries performed (all objects).
    pub retries: AtomicU64,
}

impl Progress {
    pub fn reset(&self) {
        self.objects_done.store(0, Ordering::Relaxed);
        self.bytes_done.store(0, Ordering::Relaxed);
        self.retries.store(0, Ordering::Relaxed);
    }
}

/// Retry schedule for one object.
#[derive(Debug, Clone, Copy)]
pub struct RetryPolicy {
    /// Total attempts, including the first.
    pub attempts: u32,
    /// Delay before the first retry; doubled each time.
    pub base_delay: Duration,
}

impl Default for RetryPolicy {
    fn default() -> Self {
        Self {
            attempts: 5,
            base_delay: Duration::from_millis(500),
        }
    }
}

/// Byte-rate pacing shared by every upload worker: each object reserves
/// `len / bps` seconds of the link and waits for its slot.
#[derive(Debug)]
struct Pacer {
    bps: u64,
    next_free: parking_lot::Mutex<Instant>,
}

impl Pacer {
    /// The instant this `len`-byte object may start.
    fn reserve(&self, len: u64) -> Instant {
        let cost = Duration::from_secs_f64(len as f64 / self.bps as f64);
        let mut next = self.next_free.lock();
        let now = Instant::now();
        let start = (*next).max(now);
        *next = start + cost;
        start
    }
}

#[derive(Debug)]
pub struct BackupSink {
    inner: Arc<dyn Storage>,
    retrier: Arc<Retrier>,
    pacer: Option<Pacer>,
}

/// Cancellation and retry, shared by the sink and the read handles it hands
/// out.
#[derive(Debug)]
struct Retrier {
    cancel: Arc<AtomicBool>,
    progress: Arc<Progress>,
    retry: RetryPolicy,
}

impl Retrier {
    fn check_cancel(&self) -> ondadb::Result<()> {
        if self.cancel.load(Ordering::Relaxed) {
            Err(cancelled_error())
        } else {
            Ok(())
        }
    }

    /// Sleep until `until`, waking every 100 ms to honour cancellation.
    fn sleep_until(&self, until: Instant) -> ondadb::Result<()> {
        loop {
            self.check_cancel()?;
            let now = Instant::now();
            if now >= until {
                return Ok(());
            }
            std::thread::sleep((until - now).min(Duration::from_millis(100)));
        }
    }

    /// Run `op` under the retry policy. Cancellation is checked before every
    /// attempt and during every backoff sleep.
    fn run<T>(&self, what: &str, mut op: impl FnMut() -> ondadb::Result<T>) -> ondadb::Result<T> {
        let mut attempt = 0u32;
        loop {
            self.check_cancel()?;
            attempt += 1;
            match op() {
                Ok(v) => return Ok(v),
                Err(e) if attempt < self.retry.attempts && is_retryable(&e) => {
                    self.progress.retries.fetch_add(1, Ordering::Relaxed);
                    let delay = self.retry.base_delay * (1u32 << (attempt - 1).min(6));
                    tracing::warn!(attempt, ?delay, error = ?e, what, "object store request failed; retrying");
                    self.sleep_until(Instant::now() + delay)?;
                }
                Err(e) => return Err(e),
            }
        }
    }
}

/// A read handle whose requests retry like the sink's.
struct RetryHandle {
    inner: Arc<dyn ReadHandle>,
    path: String,
    retrier: Arc<Retrier>,
}

impl ReadHandle for RetryHandle {
    fn read_exact_at(&self, buf: &mut [u8], offset: u64) -> ondadb::Result<()> {
        self.retrier
            .run(&self.path, || self.inner.read_exact_at(buf, offset))
    }

    fn size(&self) -> ondadb::Result<u64> {
        self.retrier.run(&self.path, || self.inner.size())
    }
}

/// The error a cancelled upload fails with. Recognised by [`is_cancelled`].
const CANCELLED: &str = "marekvs backup cancelled";

pub fn cancelled_error() -> OndaError {
    OndaError::Io(std::io::Error::new(
        std::io::ErrorKind::Interrupted,
        CANCELLED,
    ))
}

/// Whether `e` (or its rendering, after ondaDB re-wrapped it) is the
/// cancellation error.
pub fn is_cancelled(e: &OndaError) -> bool {
    format!("{e:?}").contains(CANCELLED)
}

impl BackupSink {
    pub fn new(
        inner: Arc<dyn Storage>,
        cancel: Arc<AtomicBool>,
        progress: Arc<Progress>,
        bytes_per_second: u64,
        retry: RetryPolicy,
    ) -> BackupSink {
        BackupSink {
            inner,
            retrier: Arc::new(Retrier {
                cancel,
                progress,
                retry,
            }),
            pacer: (bytes_per_second > 0).then(|| Pacer {
                bps: bytes_per_second,
                next_free: parking_lot::Mutex::new(Instant::now()),
            }),
        }
    }

    fn check_cancel(&self) -> ondadb::Result<()> {
        self.retrier.check_cancel()
    }

    fn sleep_until(&self, until: Instant) -> ondadb::Result<()> {
        self.retrier.sleep_until(until)
    }

    fn with_retry<T>(
        &self,
        what: &str,
        op: impl FnMut() -> ondadb::Result<T>,
    ) -> ondadb::Result<T> {
        self.retrier.run(what, op)
    }

    fn uploaded(&self, len: usize) {
        let p = &self.retrier.progress;
        p.objects_done.fetch_add(1, Ordering::Relaxed);
        p.bytes_done.fetch_add(len as u64, Ordering::Relaxed);
    }
}

/// Whether an upload failure is worth retrying: server-side and throttling
/// statuses, and transport errors. Client errors (403, 404, ...), local
/// refusals and integrity failures are not.
pub fn is_retryable(e: &OndaError) -> bool {
    match e {
        OndaError::Io(io) => {
            use std::io::ErrorKind::*;
            if matches!(
                io.kind(),
                NotFound | PermissionDenied | InvalidInput | InvalidData | Interrupted
            ) {
                return false;
            }
            match http_status(&io.to_string()) {
                Some(code) => code >= 500 || code == 408 || code == 429,
                None => true,
            }
        }
        _ => false,
    }
}

/// The HTTP status in an ondaDB S3 error message: `... status 503 for key` or
/// rust-s3's `Got HTTP 503 with content ...`.
fn http_status(msg: &str) -> Option<u16> {
    for marker in ["status ", "HTTP "] {
        if let Some(i) = msg.find(marker) {
            let rest = &msg[i + marker.len()..];
            let digits: String = rest.chars().take_while(|c| c.is_ascii_digit()).collect();
            if digits.len() == 3 {
                return digits.parse().ok();
            }
        }
    }
    None
}

impl Storage for BackupSink {
    fn open_read(&self, path: &str) -> ondadb::Result<Arc<dyn ReadHandle>> {
        let inner = self.with_retry(path, || self.inner.open_read(path))?;
        Ok(Arc::new(RetryHandle {
            inner,
            path: path.to_string(),
            retrier: self.retrier.clone(),
        }))
    }

    fn create(&self, path: &str) -> ondadb::Result<Box<dyn StorageWriter>> {
        // ondaDB's checkpoint only uses put_object; a streaming writer would
        // bypass cancel/retry, so it is refused rather than half-supported.
        Err(OndaError::InvalidArgs(format!(
            "backup sink: streaming writes are not supported ({path})"
        )))
    }

    fn ensure_dir(&self, dir: &str) -> ondadb::Result<()> {
        self.inner.ensure_dir(dir)
    }

    fn delete(&self, path: &str) -> ondadb::Result<()> {
        self.with_retry(path, || self.inner.delete(path))
    }

    fn rename(&self, from: &str, to: &str) -> ondadb::Result<()> {
        self.inner.rename(from, to)
    }

    fn list(&self, dir: &str) -> ondadb::Result<Vec<String>> {
        self.with_retry(dir, || self.inner.list(dir))
    }

    fn supports_mmap(&self) -> bool {
        false
    }

    fn release(&self, path: &str) {
        self.inner.release(path)
    }

    fn put_object(&self, path: &str, data: &[u8]) -> ondadb::Result<ObjectInfo> {
        self.check_cancel()?;
        if let Some(p) = &self.pacer {
            let start = p.reserve(data.len() as u64);
            self.sleep_until(start)?;
        }
        let info = self.with_retry(path, || self.inner.put_object(path, data))?;
        self.uploaded(data.len());
        Ok(info)
    }

    fn create_if_absent(&self, path: &str, data: &[u8]) -> ondadb::Result<CreateOutcome> {
        self.check_cancel()?;
        let out = self.with_retry(path, || self.inner.create_if_absent(path, data))?;
        self.uploaded(data.len());
        Ok(out)
    }

    fn list_prefixes(
        &self,
        prefix: &str,
        token: Option<&str>,
        limit: usize,
    ) -> ondadb::Result<PrefixPage> {
        self.with_retry(prefix, || self.inner.list_prefixes(prefix, token, limit))
    }

    fn is_read_only(&self) -> bool {
        self.inner.is_read_only()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicU32;

    /// A store whose `put_object` fails a scripted number of times.
    #[derive(Debug)]
    struct Flaky {
        inner: Arc<dyn Storage>,
        fail_next: AtomicU32,
        error: fn() -> OndaError,
        puts: AtomicU32,
    }

    impl Flaky {
        // `fetch_update` is deprecated in favour of `try_update` on newer
        // toolchains, but `try_update` is unavailable on our MSRV (1.89).
        #[allow(deprecated)]
        fn trip(&self) -> ondadb::Result<()> {
            if self
                .fail_next
                .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1))
                .is_ok()
            {
                return Err((self.error)());
            }
            Ok(())
        }
    }

    /// A handle whose reads fail while its store's `fail_next` lasts.
    struct FlakyHandle {
        inner: Arc<dyn ReadHandle>,
        store: Arc<Flaky>,
    }

    impl ReadHandle for FlakyHandle {
        fn read_exact_at(&self, buf: &mut [u8], offset: u64) -> ondadb::Result<()> {
            self.store.trip()?;
            self.inner.read_exact_at(buf, offset)
        }
        fn size(&self) -> ondadb::Result<u64> {
            self.store.trip()?;
            self.inner.size()
        }
    }

    /// Reads through a [`Flaky`] (the trait's `open_read` cannot hand out an
    /// `Arc` of the store itself).
    #[derive(Debug)]
    struct FlakyReads(Arc<Flaky>);

    impl Storage for FlakyReads {
        fn open_read(&self, p: &str) -> ondadb::Result<Arc<dyn ReadHandle>> {
            self.0.trip()?;
            Ok(Arc::new(FlakyHandle {
                inner: self.0.inner.open_read(p)?,
                store: self.0.clone(),
            }))
        }
        fn create(&self, p: &str) -> ondadb::Result<Box<dyn StorageWriter>> {
            self.0.create(p)
        }
        fn ensure_dir(&self, d: &str) -> ondadb::Result<()> {
            self.0.ensure_dir(d)
        }
        fn delete(&self, p: &str) -> ondadb::Result<()> {
            self.0.delete(p)
        }
        fn rename(&self, a: &str, b: &str) -> ondadb::Result<()> {
            self.0.rename(a, b)
        }
        fn list(&self, d: &str) -> ondadb::Result<Vec<String>> {
            self.0.list(d)
        }
        fn supports_mmap(&self) -> bool {
            false
        }
        fn release(&self, p: &str) {
            self.0.release(p)
        }
    }

    #[test]
    fn reads_retry_like_uploads() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("obj").to_string_lossy().into_owned();
        local().put_object(&path, b"hello world").unwrap();
        let flaky = Arc::new(Flaky {
            inner: local(),
            fail_next: AtomicU32::new(0),
            error: slow_down,
            puts: AtomicU32::new(0),
        });
        let progress = Arc::new(Progress::default());
        let sink = BackupSink::new(
            Arc::new(FlakyReads(flaky.clone())),
            Arc::new(AtomicBool::new(false)),
            progress.clone(),
            0,
            fast_retry(),
        );
        // open, size and read each fail once before succeeding.
        flaky.fail_next.store(1, Ordering::SeqCst);
        let h = sink.open_read(&path).unwrap();
        flaky.fail_next.store(1, Ordering::SeqCst);
        assert_eq!(h.size().unwrap(), 11);
        flaky.fail_next.store(1, Ordering::SeqCst);
        let mut buf = [0u8; 5];
        h.read_exact_at(&mut buf, 6).unwrap();
        assert_eq!(&buf, b"world");
        assert_eq!(progress.retries.load(Ordering::SeqCst), 3);
        // Fatal errors are not retried.
        flaky.fail_next.store(1, Ordering::SeqCst);
        let flaky2 = Arc::new(Flaky {
            inner: local(),
            fail_next: AtomicU32::new(1),
            error: forbidden,
            puts: AtomicU32::new(0),
        });
        let sink2 = BackupSink::new(
            Arc::new(FlakyReads(flaky2)),
            Arc::new(AtomicBool::new(false)),
            Arc::new(Progress::default()),
            0,
            fast_retry(),
        );
        assert!(sink2.open_read(&path).is_err());
    }

    impl Storage for Flaky {
        fn open_read(&self, p: &str) -> ondadb::Result<Arc<dyn ReadHandle>> {
            self.inner.open_read(p)
        }
        fn create(&self, p: &str) -> ondadb::Result<Box<dyn StorageWriter>> {
            self.inner.create(p)
        }
        fn ensure_dir(&self, d: &str) -> ondadb::Result<()> {
            self.inner.ensure_dir(d)
        }
        fn delete(&self, p: &str) -> ondadb::Result<()> {
            self.inner.delete(p)
        }
        fn rename(&self, a: &str, b: &str) -> ondadb::Result<()> {
            self.inner.rename(a, b)
        }
        fn list(&self, d: &str) -> ondadb::Result<Vec<String>> {
            self.inner.list(d)
        }
        fn supports_mmap(&self) -> bool {
            false
        }
        fn release(&self, p: &str) {
            self.inner.release(p)
        }
        // `fetch_update` is deprecated in favour of `try_update` on newer
        // toolchains, but `try_update` is unavailable on our MSRV (1.89).
        #[allow(deprecated)]
        fn put_object(&self, p: &str, data: &[u8]) -> ondadb::Result<ObjectInfo> {
            self.puts.fetch_add(1, Ordering::SeqCst);
            if self
                .fail_next
                .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1))
                .is_ok()
            {
                return Err((self.error)());
            }
            self.inner.put_object(p, data)
        }
    }

    fn local() -> Arc<dyn Storage> {
        ondadb::LocalStorage::new(Arc::new(ondadb::cache::FileCache::new(8)), false)
    }

    fn fast_retry() -> RetryPolicy {
        RetryPolicy {
            attempts: 4,
            base_delay: Duration::from_millis(1),
        }
    }

    fn slow_down() -> OndaError {
        OndaError::Io(std::io::Error::other(
            "s3 put: Got HTTP 503 with content 'SlowDown'",
        ))
    }

    fn forbidden() -> OndaError {
        OndaError::Io(std::io::Error::other("s3 put: status 403 for k"))
    }

    fn sink_over(
        flaky: Arc<Flaky>,
        cancel: Arc<AtomicBool>,
        bps: u64,
    ) -> (BackupSink, Arc<Progress>) {
        let progress = Arc::new(Progress::default());
        (
            BackupSink::new(flaky, cancel, progress.clone(), bps, fast_retry()),
            progress,
        )
    }

    #[test]
    fn classifies_errors() {
        assert!(is_retryable(&slow_down()));
        assert!(is_retryable(&OndaError::Io(std::io::Error::other(
            "s3 put: status 429 for k"
        ))));
        assert!(is_retryable(&OndaError::Io(std::io::Error::other(
            "s3 put: connection closed before message completed"
        ))));
        assert!(!is_retryable(&forbidden()));
        assert!(!is_retryable(&OndaError::Io(std::io::Error::new(
            std::io::ErrorKind::NotFound,
            "x"
        ))));
        assert!(!is_retryable(&OndaError::Corruption("x".into())));
        assert!(!is_retryable(&cancelled_error()));
        assert!(is_cancelled(&cancelled_error()));
        assert_eq!(http_status("s3 put: status 503 for k"), Some(503));
        assert_eq!(http_status("no code here"), None);
    }

    #[test]
    fn retries_retryable_failures_and_counts_progress() {
        let dir = tempfile::tempdir().unwrap();
        let flaky = Arc::new(Flaky {
            inner: local(),
            fail_next: AtomicU32::new(2),
            error: slow_down,
            puts: AtomicU32::new(0),
        });
        let (sink, progress) = sink_over(flaky.clone(), Arc::new(AtomicBool::new(false)), 0);
        let path = dir.path().join("obj");
        sink.put_object(path.to_str().unwrap(), b"hello").unwrap();
        assert_eq!(std::fs::read(&path).unwrap(), b"hello");
        assert_eq!(flaky.puts.load(Ordering::SeqCst), 3);
        assert_eq!(progress.objects_done.load(Ordering::SeqCst), 1);
        assert_eq!(progress.bytes_done.load(Ordering::SeqCst), 5);
        assert_eq!(progress.retries.load(Ordering::SeqCst), 2);
    }

    #[test]
    fn gives_up_after_the_attempt_budget_and_on_fatal_errors() {
        let dir = tempfile::tempdir().unwrap();
        let flaky = Arc::new(Flaky {
            inner: local(),
            fail_next: AtomicU32::new(100),
            error: slow_down,
            puts: AtomicU32::new(0),
        });
        let (sink, progress) = sink_over(flaky.clone(), Arc::new(AtomicBool::new(false)), 0);
        let path = dir.path().join("obj");
        assert!(sink.put_object(path.to_str().unwrap(), b"x").is_err());
        assert_eq!(flaky.puts.load(Ordering::SeqCst), 4);
        assert_eq!(progress.objects_done.load(Ordering::SeqCst), 0);

        let fatal = Arc::new(Flaky {
            inner: local(),
            fail_next: AtomicU32::new(1),
            error: forbidden,
            puts: AtomicU32::new(0),
        });
        let (sink, _) = sink_over(fatal.clone(), Arc::new(AtomicBool::new(false)), 0);
        assert!(sink.put_object(path.to_str().unwrap(), b"x").is_err());
        assert_eq!(
            fatal.puts.load(Ordering::SeqCst),
            1,
            "403 must not be retried"
        );
    }

    #[test]
    fn cancel_refuses_new_objects() {
        let dir = tempfile::tempdir().unwrap();
        let flaky = Arc::new(Flaky {
            inner: local(),
            fail_next: AtomicU32::new(0),
            error: slow_down,
            puts: AtomicU32::new(0),
        });
        let cancel = Arc::new(AtomicBool::new(false));
        let (sink, _) = sink_over(flaky.clone(), cancel.clone(), 0);
        let path = dir.path().join("obj");
        sink.put_object(path.to_str().unwrap(), b"x").unwrap();
        cancel.store(true, Ordering::SeqCst);
        let err = sink.put_object(path.to_str().unwrap(), b"y").unwrap_err();
        assert!(is_cancelled(&err));
        assert_eq!(flaky.puts.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn rate_limit_paces_uploads() {
        let dir = tempfile::tempdir().unwrap();
        let flaky = Arc::new(Flaky {
            inner: local(),
            fail_next: AtomicU32::new(0),
            error: slow_down,
            puts: AtomicU32::new(0),
        });
        // 10 KiB/s, three 1 KiB objects: the first starts immediately, the
        // third no earlier than 2 x 100 ms later.
        let (sink, _) = sink_over(flaky, Arc::new(AtomicBool::new(false)), 10 * 1024);
        let started = Instant::now();
        for i in 0..3 {
            let p = dir.path().join(format!("o{i}"));
            sink.put_object(p.to_str().unwrap(), &[0u8; 1024]).unwrap();
        }
        assert!(started.elapsed() >= Duration::from_millis(190));
    }

    #[test]
    fn cancel_interrupts_a_throttled_wait() {
        let dir = tempfile::tempdir().unwrap();
        let flaky = Arc::new(Flaky {
            inner: local(),
            fail_next: AtomicU32::new(0),
            error: slow_down,
            puts: AtomicU32::new(0),
        });
        let cancel = Arc::new(AtomicBool::new(false));
        // 1 byte/s: the second 64-byte object would wait ~64 s.
        let (sink, _) = sink_over(flaky, cancel.clone(), 1);
        let p = dir.path().join("o");
        sink.put_object(p.to_str().unwrap(), &[0u8; 64]).unwrap();
        let c = cancel.clone();
        let t = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(150));
            c.store(true, Ordering::SeqCst);
        });
        let started = Instant::now();
        let err = sink
            .put_object(p.to_str().unwrap(), &[0u8; 64])
            .unwrap_err();
        t.join().unwrap();
        assert!(is_cancelled(&err));
        assert!(started.elapsed() < Duration::from_secs(5));
    }
}
