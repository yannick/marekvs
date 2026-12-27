//! Prometheus metrics per source.

use prometheus::{IntCounter, IntCounterVec, IntGaugeVec, Opts, Registry};

#[derive(Clone)]
pub struct Metrics {
    connected: IntGaugeVec,
    lag: IntGaugeVec,
    retained: IntGaugeVec,
    changes: IntCounterVec,
    copied: IntCounterVec,
    errors: IntCounterVec,
    resyncs: IntCounterVec,
}

#[derive(Clone)]
pub struct SourceMetrics {
    name: String,
    all: Metrics,
    pub copied: IntCounter,
    pub errors: IntCounter,
    pub resyncs: IntCounter,
}

impl Metrics {
    pub fn register(registry: &Registry) -> Metrics {
        let gauge = |name: &str, help: &str| {
            let g = IntGaugeVec::new(Opts::new(name, help), &["source"]).unwrap();
            let _ = registry.register(Box::new(g.clone()));
            g
        };
        let counter = |name: &str, help: &str, labels: &[&str]| {
            let c = IntCounterVec::new(Opts::new(name, help), labels).unwrap();
            let _ = registry.register(Box::new(c.clone()));
            c
        };
        Metrics {
            connected: gauge(
                "marekvs_pg_connected",
                "1 while this node streams changes from the PostgreSQL source.",
            ),
            lag: gauge(
                "marekvs_pg_lag_bytes",
                "WAL written by PostgreSQL but not yet confirmed by marekvs (consumer node only).",
            ),
            retained: gauge(
                "marekvs_pg_retained_wal_bytes",
                "WAL PostgreSQL keeps on disk for the replication slot (consumer node only).",
            ),
            changes: counter(
                "marekvs_pg_changes_total",
                "Row changes received from PostgreSQL.",
                &["source", "op"],
            ),
            copied: counter(
                "marekvs_pg_rows_copied_total",
                "Rows read by initial copies.",
                &["source"],
            ),
            errors: counter(
                "marekvs_pg_errors_total",
                "Failed sessions and failed row writes; both are retried.",
                &["source"],
            ),
            resyncs: counter(
                "marekvs_pg_resyncs_total",
                "Full copies started.",
                &["source"],
            ),
        }
    }

    pub fn source(&self, name: &str) -> SourceMetrics {
        SourceMetrics {
            name: name.to_string(),
            all: self.clone(),
            copied: self.copied.with_label_values(&[name]),
            errors: self.errors.with_label_values(&[name]),
            resyncs: self.resyncs.with_label_values(&[name]),
        }
    }
}

impl SourceMetrics {
    pub fn change(&self, op: &str) {
        self.all
            .changes
            .with_label_values(&[self.name.as_str(), op])
            .inc();
    }

    pub fn set_connected(&self, on: bool) {
        self.all
            .connected
            .with_label_values(&[&self.name])
            .set(on.into());
        if !on {
            let _ = self.all.lag.remove_label_values(&[&self.name]);
            let _ = self.all.retained.remove_label_values(&[&self.name]);
        }
    }

    pub fn set_wal(&self, lag: i64, retained: i64) {
        self.all.lag.with_label_values(&[&self.name]).set(lag);
        self.all
            .retained
            .with_label_values(&[&self.name])
            .set(retained);
    }

    /// `(connected, lag, retained)` as last set on this node.
    pub fn snapshot(&self) -> (bool, i64, i64) {
        let l = &[&self.name];
        let on = self.all.connected.with_label_values(l).get() == 1;
        if !on {
            return (false, 0, 0);
        }
        (
            on,
            self.all.lag.with_label_values(l).get(),
            self.all.retained.with_label_values(l).get(),
        )
    }
}
