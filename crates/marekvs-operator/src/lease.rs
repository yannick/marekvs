//! Leader election over a `coordination.k8s.io/Lease` (T2-16).
//!
//! Two controller replicas would fight: both server-side-apply the same
//! children under the same field manager, and both run the scale stepper, so
//! one could scale down while the other scales up. Today's mitigation is
//! "run 1 replica" by convention (`k8s/operator/deployment.yaml`) — real, but
//! self-inflicted the moment someone edits the Deployment.
//!
//! The contract is deliberately blunt: acquire or wait, and **exit the process
//! on any loss of the lease**. A follower that keeps running while unsure is
//! exactly the split-brain this prevents, and the Deployment restarts the
//! process as a follower within seconds. Fail-fast beats fail-ambiguous.

use std::sync::Arc;
use std::time::{Duration, Instant};

use k8s_openapi::api::coordination::v1::Lease;
use kube::api::{Api, Patch, PatchParams, PostParams};
use kube::Client;
use serde_json::json;

/// How long a lease is honoured after its last renewal.
pub const LEASE_DURATION: Duration = Duration::from_secs(15);
/// How often the holder renews. Comfortably inside `LEASE_DURATION` so a
/// single slow API call cannot cost the lease.
pub const RENEW_INTERVAL: Duration = Duration::from_secs(10);
/// How often a follower re-checks whether the lease went stale.
pub const RETRY_INTERVAL: Duration = Duration::from_secs(2);

pub const LEASE_NAME: &str = "marekvs-operator-leader";

/// Decides whether a lease someone else holds has gone stale.
///
/// Expiry is judged on OUR monotonic clock, never by comparing the holder's
/// `renewTime` (its wall clock) with ours: a follower whose clock runs ahead
/// by more than the lease duration would otherwise steal a live lease and
/// run two controllers (client-go's leaderelection does the same). The lease
/// counts as expired once its `(holder, renewTime)` record has been seen
/// unchanged for a full `duration`. The price is that a fresh process waits
/// one duration before taking over a dead leader's lease.
#[derive(Debug, Default)]
pub struct Observer {
    record: Option<(String, Option<String>)>,
    since: Option<Instant>,
}

impl Observer {
    /// Feed the lease as just read; true when it may be taken.
    pub fn expired(
        &mut self,
        holder: &str,
        renew: Option<&str>,
        now: Instant,
        duration: Duration,
    ) -> bool {
        // Nobody holds it (released, or never renewed): free immediately.
        if holder.is_empty() || renew.is_none() {
            return true;
        }
        let rec = (holder.to_string(), renew.map(str::to_string));
        if self.record.as_ref() != Some(&rec) {
            self.record = Some(rec);
            self.since = Some(now);
            return false;
        }
        let since = *self.since.get_or_insert(now);
        now.saturating_duration_since(since) >= duration
    }
}

/// `MicroTime` wire format: RFC3339 with exactly six fractional digits (the
/// API server parses it with a fixed-width layout; jiff's default `Display`
/// prints however many digits the clock yields).
fn micro_time(ts: k8s_openapi::jiff::Timestamp) -> String {
    ts.strftime("%Y-%m-%dT%H:%M:%S.%6fZ").to_string()
}

fn now_micros_rfc3339() -> String {
    micro_time(k8s_openapi::jiff::Timestamp::now())
}

/// Block until this process holds the lease, then keep renewing it in a
/// background task. Returns once leadership is acquired.
///
/// `identity` must be unique per replica — the pod name is the natural choice.
pub async fn acquire_and_keep(client: Client, ns: &str, identity: &str) -> anyhow::Result<()> {
    let leases: Api<Lease> = Api::namespaced(client, ns);

    let mut observer = Observer::default();
    loop {
        match try_acquire(&leases, identity, &mut observer).await {
            Ok(true) => break,
            Ok(false) => {}
            Err(e) => tracing::warn!(%e, "lease acquisition attempt failed"),
        }
        tokio::time::sleep(RETRY_INTERVAL).await;
    }
    tracing::info!(identity, "acquired leadership");

    let leases = Arc::new(leases);
    let identity = identity.to_string();
    tokio::spawn(async move {
        let mut observer = Observer::default();
        loop {
            tokio::time::sleep(RENEW_INTERVAL).await;
            match try_acquire(&leases, &identity, &mut observer).await {
                Ok(true) => {}
                Ok(false) => {
                    // Someone else holds it: we were partitioned or paused
                    // long enough to lose it. Never keep reconciling.
                    tracing::error!(identity, "lost leadership; exiting");
                    std::process::exit(0);
                }
                Err(e) => {
                    tracing::error!(%e, identity, "lease renewal failed; exiting");
                    std::process::exit(1);
                }
            }
        }
    });
    Ok(())
}

/// One acquire/renew attempt. `Ok(true)` = we hold the lease.
async fn try_acquire(
    leases: &Api<Lease>,
    identity: &str,
    observer: &mut Observer,
) -> anyhow::Result<bool> {
    let existing = leases.get_opt(LEASE_NAME).await?;

    let Some(lease) = existing else {
        // No lease yet: create it. A concurrent creator makes this fail with
        // AlreadyExists, and the next pass sees theirs — no lost update.
        let body: Lease = serde_json::from_value(json!({
            "apiVersion": "coordination.k8s.io/v1",
            "kind": "Lease",
            "metadata": {"name": LEASE_NAME},
            "spec": {
                "holderIdentity": identity,
                "leaseDurationSeconds": LEASE_DURATION.as_secs() as i32,
                "acquireTime": now_micros_rfc3339(),
                "renewTime": now_micros_rfc3339(),
            }
        }))?;
        return match leases.create(&PostParams::default(), &body).await {
            Ok(_) => Ok(true),
            Err(kube::Error::Api(e)) if e.code == 409 => Ok(false),
            Err(e) => Err(e.into()),
        };
    };

    let spec = lease.spec.clone().unwrap_or_default();
    let holder = spec.holder_identity.clone().unwrap_or_default();
    let duration = i64::from(
        spec.lease_duration_seconds
            .unwrap_or(LEASE_DURATION.as_secs() as i32),
    );
    let renewed = spec.renew_time.as_ref().map(|t| t.0.to_string());

    let ours = holder == identity;
    if !ours
        && !observer.expired(
            &holder,
            renewed.as_deref(),
            Instant::now(),
            Duration::from_secs(duration.max(1) as u64),
        )
    {
        return Ok(false);
    }

    // Ours to renew, or expired and free to take. resourceVersion makes this
    // a compare-and-swap: a competing replica that took it since our GET makes
    // this patch fail with a conflict rather than silently stealing it back.
    let mut patch = json!({
        "spec": {
            "holderIdentity": identity,
            "leaseDurationSeconds": duration,
            "renewTime": now_micros_rfc3339(),
        }
    });
    if !ours {
        patch["spec"]["acquireTime"] = json!(now_micros_rfc3339());
    }
    patch["metadata"] = json!({"resourceVersion": lease.metadata.resource_version});

    match leases
        .patch(LEASE_NAME, &PatchParams::default(), &Patch::Merge(&patch))
        .await
    {
        Ok(_) => Ok(true),
        Err(kube::Error::Api(e)) if e.code == 409 => Ok(false),
        Err(e) => Err(e.into()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const D: Duration = Duration::from_secs(15);

    #[test]
    fn a_lease_with_no_holder_or_renewal_is_free() {
        let mut o = Observer::default();
        let t = Instant::now();
        assert!(o.expired("", Some("x"), t, D));
        assert!(o.expired("a", None, t, D));
    }

    /// The first sight of a lease never counts as expired, however old its
    /// stamp looks: only OUR clock decides.
    #[test]
    fn first_observation_waits_a_full_duration() {
        let mut o = Observer::default();
        let t = Instant::now();
        assert!(!o.expired("a", Some("2001-01-01T00:00:00.000000Z"), t, D));
        assert!(!o.expired("a", Some("2001-01-01T00:00:00.000000Z"), t + D / 2, D));
        assert!(o.expired("a", Some("2001-01-01T00:00:00.000000Z"), t + D, D));
    }

    /// A holder whose wall clock is far behind ours but which keeps renewing
    /// (the stamp keeps changing) is never stolen from.
    #[test]
    fn a_renewing_holder_is_never_expired_whatever_its_clock_says() {
        let mut o = Observer::default();
        let t = Instant::now();
        for i in 0..10u32 {
            let stamp = format!("1999-01-01T00:00:{:02}.000000Z", i);
            assert!(!o.expired("a", Some(&stamp), t + D * i, D));
        }
    }

    #[test]
    fn a_new_holder_restarts_the_clock() {
        let mut o = Observer::default();
        let t = Instant::now();
        assert!(!o.expired("a", Some("s"), t, D));
        assert!(!o.expired("b", Some("s"), t + D, D));
        assert!(o.expired("b", Some("s"), t + D * 2, D));
    }

    #[test]
    fn micro_time_has_six_fraction_digits() {
        let ts = k8s_openapi::jiff::Timestamp::from_second(1_000_000_000).unwrap();
        assert_eq!(micro_time(ts), "2001-09-09T01:46:40.000000Z");
        let ts = k8s_openapi::jiff::Timestamp::from_nanosecond(1_500_000_000_123_456_789).unwrap();
        assert_eq!(micro_time(ts), "2017-07-14T02:40:00.123456Z");
    }
}
