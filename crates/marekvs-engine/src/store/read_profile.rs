//! Database-wide read profiling (ondaDB `ReadStats`), behind a runtime switch.
//!
//! ondaDB keeps one profiler per open database, shared by both families. While
//! it is on, every point read, `multi_get` and iterator positioning call runs
//! inside a private perf scope whose counters are folded into shared atomics.
//! While it is off a point read pays one relaxed load. It is **off by
//! default** (`MAREKVS_READ_PROFILING`); `CONFIG SET read-profiling` and
//! `DEBUG READPROFILE` turn it on and off at runtime.
//!
//! ondaDB has no reset call: enabling zeroes every counter, even when already
//! on. marekvs therefore makes "on while on" a no-op, so two operators cannot
//! reset each other's window, and offers an explicit reset instead.
//!
//! The counters are mirrored into Prometheus counters
//! (`marekvs_db_read_profile_*_total`) by delta against the last value seen.
//! Every path that zeroes the engine counters mirrors first, under the same
//! lock as the 2 s tick, so a reset never drops counts that were already
//! taken. Counts are statistics, not a ledger: a read in flight while the
//! counters are zeroed may be lost or land in the new window.

use std::time::Duration;

use ondadb::{PerfContext, ReadStats};
use parking_lot::Mutex;

use super::Store;
use crate::metrics::Metrics;

/// Number of counters in a [`ReadStats`]: four operation counts and the
/// twenty-two `PerfContext` fields.
pub const FIELDS: usize = 26;

/// Field names, in [`flatten`] order. Also the metric name stems:
/// `marekvs_db_read_profile_<name>_total`.
pub const NAMES: [&str; FIELDS] = [
    "point_reads",
    "multi_get_calls",
    "multi_get_keys",
    "iterator_ops",
    "bloom_probes",
    "bloom_negatives",
    "memtable_probes",
    "sstable_probes",
    "index_seeks",
    "block_cache_hits",
    "block_misses",
    "block_read_bytes",
    "bytes_decompressed",
    "vlog_reads",
    "vlog_read_bytes",
    "vlog_cache_hits",
    "iterator_seeks",
    "iterator_steps",
    "multiget_blocks_deduped",
    "range_sources",
    "range_masked",
    "multiget_parallel_reads",
    "multiget_io_waits",
    "table_open_requests",
    "table_open_bytes",
    "table_open_overread_bytes",
];

/// The counters as an array in [`NAMES`] order. Destructures exhaustively, so
/// a field ondaDB adds is a compile error here instead of a counter silently
/// left out.
pub fn flatten(s: &ReadStats) -> [u64; FIELDS] {
    let ReadStats {
        point_reads,
        multi_get_calls,
        multi_get_keys,
        iterator_ops,
        perf,
    } = *s;
    let PerfContext {
        bloom_probes,
        bloom_negatives,
        memtable_probes,
        sstable_probes,
        index_seeks,
        block_cache_hits,
        block_misses,
        block_read_bytes,
        bytes_decompressed,
        vlog_reads,
        vlog_read_bytes,
        vlog_cache_hits,
        iterator_seeks,
        iterator_steps,
        multiget_blocks_deduped,
        range_sources,
        range_masked,
        multiget_parallel_reads,
        multiget_io_waits,
        table_open_requests,
        table_open_bytes,
        table_open_overread_bytes,
    } = perf;
    [
        point_reads,
        multi_get_calls,
        multi_get_keys,
        iterator_ops,
        bloom_probes,
        bloom_negatives,
        memtable_probes,
        sstable_probes,
        index_seeks,
        block_cache_hits,
        block_misses,
        block_read_bytes,
        bytes_decompressed,
        vlog_reads,
        vlog_read_bytes,
        vlog_cache_hits,
        iterator_seeks,
        iterator_steps,
        multiget_blocks_deduped,
        range_sources,
        range_masked,
        multiget_parallel_reads,
        multiget_io_waits,
        table_open_requests,
        table_open_bytes,
        table_open_overread_bytes,
    ]
}

/// Derived ratios, one definition shared by `INFO readprofile` and the PromQL
/// in docs/performance.md. A zero denominator gives 0.
pub fn ratios(s: &ReadStats) -> [(&'static str, f64); 6] {
    let p = &s.perf;
    let div = |a: u64, b: u64| if b == 0 { 0.0 } else { a as f64 / b as f64 };
    let keys = s.point_reads + s.multi_get_keys;
    let ops = keys + s.iterator_ops;
    [
        (
            "block_cache_hit_rate",
            div(p.block_cache_hits, p.block_cache_hits + p.block_misses),
        ),
        (
            "bloom_negative_rate",
            div(p.bloom_negatives, p.bloom_probes),
        ),
        ("tables_considered_per_key", div(p.bloom_probes, keys)),
        ("sstable_probes_per_key", div(p.sstable_probes, keys)),
        ("block_fetches_per_op", div(p.block_misses, ops)),
        ("vlog_reads_per_key", div(p.vlog_reads, keys)),
    ]
}

/// The mirror's state: the engine values last added to the Prometheus
/// counters. Its lock also serialises toggles and resets with the tick.
#[derive(Default)]
pub struct ReadProfile {
    last: Mutex<[u64; FIELDS]>,
}

impl ReadProfile {
    /// Add what the engine counted since the last pass to the Prometheus
    /// counters. Runs every stats tick whether or not profiling is on, which
    /// also picks up iterators created while on that keep counting after off.
    pub fn mirror(&self, store: &Store, m: &Metrics) {
        let mut last = self.last.lock();
        mirror_locked(store, m, &mut last);
    }

    /// Turn profiling on or off. Returns whether the state changed: asking
    /// for the current state is a no-op, so "on" never zeroes a window
    /// somebody else opened.
    pub fn set_enabled(&self, store: &Store, m: &Metrics, on: bool) -> bool {
        let mut last = self.last.lock();
        if store.db.read_profiling_enabled() == on {
            return false;
        }
        mirror_locked(store, m, &mut last);
        store.db.enable_read_profiling(on);
        if on {
            *last = [0; FIELDS];
        }
        m.db_read_profile_enabled.set(i64::from(on));
        tracing::info!(enabled = on, "read profiling switched");
        true
    }

    /// Zero the engine counters, keeping profiling on. Returns `false`, and
    /// does nothing, while off: the only way to zero then is to enable, which
    /// already starts from zero.
    pub fn reset(&self, store: &Store, m: &Metrics) -> bool {
        let mut last = self.last.lock();
        if !store.db.read_profiling_enabled() {
            return false;
        }
        mirror_locked(store, m, &mut last);
        store.db.enable_read_profiling(true);
        *last = [0; FIELDS];
        true
    }

    /// Profile for `window`, then switch off and return what was counted.
    /// `None` when profiling was already on: a sample never closes a window
    /// somebody else opened.
    pub async fn sample(&self, store: &Store, m: &Metrics, window: Duration) -> Option<ReadStats> {
        if !self.set_enabled(store, m, true) {
            return None;
        }
        tokio::time::sleep(window).await;
        let stats = store.db.read_stats();
        self.set_enabled(store, m, false);
        Some(stats)
    }
}

fn mirror_locked(store: &Store, m: &Metrics, last: &mut [u64; FIELDS]) {
    let cur = flatten(&store.db.read_stats());
    for ((c, prev), now) in m.db_read_profile.iter().zip(last.iter_mut()).zip(cur) {
        // Below the last value means the engine zeroed the counters behind
        // this lock's back (it cannot, today, but a direct DB call could):
        // everything now on the counter is new.
        let delta = if now >= *prev { now - *prev } else { now };
        c.inc_by(delta);
        *prev = now;
    }
    m.db_read_profile_enabled
        .set(i64::from(store.db.read_profiling_enabled()));
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn flatten_follows_names() {
        let mut s = ReadStats {
            point_reads: 1,
            multi_get_keys: 3,
            ..Default::default()
        };
        s.perf.multiget_io_waits = 23;
        s.perf.bloom_probes = 5;
        s.perf.table_open_overread_bytes = 26;
        let f = flatten(&s);
        let at = |n: &str| f[NAMES.iter().position(|x| *x == n).unwrap()];
        assert_eq!(at("point_reads"), 1);
        assert_eq!(at("multi_get_keys"), 3);
        assert_eq!(at("bloom_probes"), 5);
        assert_eq!(at("multiget_io_waits"), 23);
        assert_eq!(at("table_open_overread_bytes"), 26);
        let uniq: std::collections::HashSet<_> = NAMES.iter().collect();
        assert_eq!(uniq.len(), FIELDS);
    }

    #[test]
    fn ratios_guard_zero_denominators() {
        assert!(ratios(&ReadStats::default()).iter().all(|(_, v)| *v == 0.0));
        let mut s = ReadStats {
            point_reads: 10,
            ..Default::default()
        };
        s.perf.block_cache_hits = 3;
        s.perf.block_misses = 1;
        s.perf.bloom_probes = 20;
        let r = ratios(&s);
        assert_eq!(r[0], ("block_cache_hit_rate", 0.75));
        assert_eq!(r[2], ("tables_considered_per_key", 2.0));
    }
}
