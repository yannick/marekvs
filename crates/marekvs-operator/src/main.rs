//! marekvs-operator — Kubernetes controller for `MarekvsCluster` resources.
//!
//! Reconcile loop (design/12):
//! 1. Server-side-apply the child objects (StatefulSet, Services, PDB).
//! 2. Scrape every pod's :9121/metrics — ops rate, worst
//!    underreplicated-partitions value, data-volume usage.
//! 3. Decide the node-count target: spec.nodes, or the autoscaler (command
//!    rate and disk fill).
//! 4. Step the StatefulSet toward it under the safety rules (up freely,
//!    down one node at a time, only while fully replicated and while the
//!    remaining disks have room).
//! 5. Optionally reclaim PVCs of retired ordinals; publish status.
//!
//! `marekvs-operator crd` prints the CRD YAML (k8s/operator/crd.yaml is
//! generated from it — `just operator-crd`).

mod lease;
mod promtext;
mod resources;
mod scale;
mod types;

use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use futures::StreamExt;
use k8s_openapi::api::apps::v1::StatefulSet;
use k8s_openapi::api::core::v1::{PersistentVolumeClaim, Pod, Service};
use k8s_openapi::api::policy::v1::PodDisruptionBudget;
use kube::api::{Api, ListParams, Patch, PatchParams};
use kube::runtime::controller::{Action, Controller};
use kube::runtime::watcher;
use kube::{Client, CustomResourceExt, ResourceExt};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

use scale::{
    autoscale_bounds, autoscale_target, disk_guard, fold_disk, gate_underreplicated,
    high_water_pct, may_reclaim, membership_converged, next_replicas, ops_rate, retired_ordinal,
    rollout_step, sts_converged, BlockReason, Observed, ReclaimObserved, Rollout, RolloutObserved,
    Step, StsObserved,
};
use types::{Condition, MarekvsCluster, MarekvsClusterStatus};

const MANAGER: &str = "marekvs-operator";
const RECONCILE_EVERY: Duration = Duration::from_secs(30);

#[derive(thiserror::Error, Debug)]
enum Error {
    #[error("kube api: {0}")]
    Kube(#[from] kube::Error),
}

struct Ctx {
    client: Client,
}

/// Upper bound on a scraped response (the real body is a few tens of KiB).
const MAX_METRICS_BYTES: u64 = 8 * 1024 * 1024;

/// The body of a `200` response; `None` for any other status or a response
/// without a header terminator. A 503 error page must not count as a scrape.
fn parse_http_body(resp: &str) -> Option<&str> {
    let (head, body) = resp.split_once("\r\n\r\n")?;
    let status = head.lines().next()?;
    let mut parts = status.split_whitespace();
    let proto = parts.next()?;
    (proto.starts_with("HTTP/") && parts.next() == Some("200")).then_some(body)
}

/// Plain HTTP GET against a pod IP (the image is scratch; the metrics
/// endpoint speaks minimal HTTP/1.1 — no TLS, no client library needed).
async fn fetch_metrics(ip: &str, port: u16) -> Option<String> {
    let fut = async {
        let mut s = tokio::net::TcpStream::connect((ip, port)).await.ok()?;
        s.write_all(
            format!("GET /metrics HTTP/1.1\r\nHost: {ip}\r\nConnection: close\r\n\r\n").as_bytes(),
        )
        .await
        .ok()?;
        let mut buf = Vec::with_capacity(64 * 1024);
        // Bounded: a misbehaving endpoint must not exhaust operator memory.
        (&mut s)
            .take(MAX_METRICS_BYTES)
            .read_to_end(&mut buf)
            .await
            .ok()?;
        parse_http_body(&String::from_utf8_lossy(&buf)).map(str::to_string)
    };
    tokio::time::timeout(Duration::from_secs(3), fut)
        .await
        .ok()?
}

struct ClusterMetrics {
    ops_total: Option<f64>,
    /// Per scraped pod: `marekvs_cluster_underreplicated_partitions`.
    under_samples: Vec<Option<i64>>,
    /// Per scraped pod: `marekvs_cluster_members` (its gossip view size).
    member_samples: Vec<Option<i64>>,
    /// Per scraped pod: `(marekvs_disk_total_bytes, marekvs_disk_avail_bytes)`,
    /// None unless the pod exported both.
    disk_samples: Vec<Option<(i64, i64)>>,
    scraped: usize,
    /// Pods that were eligible to scrape (have an IP). `scraped` out of this
    /// many answered — the difference is what the MetricsAvailable condition
    /// reports, instead of an empty result that looks like a healthy zero.
    eligible: usize,
    /// Why listing pods failed, when it did.
    list_error: Option<String>,
    /// Per scraped pod: `marekvs_backup_last_success_timestamp_seconds`
    /// (None when the pod does not export it, 0 when it never succeeded).
    backup_last_success: Vec<(String, Option<i64>)>,
}

async fn scrape(client: &Client, cr: &MarekvsCluster) -> ClusterMetrics {
    let ns = cr.namespace().unwrap_or_default();
    let pods: Api<Pod> = Api::namespaced(client.clone(), &ns);
    let lp = ListParams::default().labels(&format!("app={}", cr.name_any()));
    let list = match pods.list(&lp).await {
        Ok(l) => l,
        Err(e) => {
            // Previously swallowed: an API failure and a genuinely empty
            // cluster produced the identical all-None result.
            tracing::warn!(%e, "listing pods for metrics scrape failed");
            return ClusterMetrics {
                ops_total: None,
                under_samples: Vec::new(),
                member_samples: Vec::new(),
                disk_samples: Vec::new(),
                scraped: 0,
                eligible: 0,
                list_error: Some(e.to_string()),
                backup_last_success: Vec::new(),
            };
        }
    };
    let mut ops = 0.0;
    let mut got_ops = false;
    let mut under_samples = Vec::new();
    let mut member_samples = Vec::new();
    let mut disk_samples = Vec::new();
    let mut scraped = 0;
    let mut eligible = 0;
    let mut backup_last_success = Vec::new();
    for pod in &list.items {
        let Some(ip) = pod.status.as_ref().and_then(|s| s.pod_ip.clone()) else {
            // A terminating pod that lost its IP still holds data and a
            // membership slot until it is gone: it must block, not vanish.
            if pod.metadata.deletion_timestamp.is_some() {
                eligible += 1;
            }
            continue;
        };
        eligible += 1;
        let Some(body) = fetch_metrics(&ip, 9121).await else {
            continue;
        };
        scraped += 1;
        if let Some(v) = promtext::sum_metric(&body, "marekvs_commands_total") {
            ops += v;
            got_ops = true;
        }
        under_samples.push(promtext::gauge(
            &body,
            "marekvs_cluster_underreplicated_partitions",
        ));
        member_samples.push(promtext::gauge(&body, "marekvs_cluster_members"));
        disk_samples.push(
            promtext::gauge(&body, "marekvs_disk_total_bytes")
                .zip(promtext::gauge(&body, "marekvs_disk_avail_bytes")),
        );
        backup_last_success.push((
            pod.name_any(),
            promtext::gauge(&body, "marekvs_backup_last_success_timestamp_seconds"),
        ));
    }
    ClusterMetrics {
        ops_total: got_ops.then_some(ops),
        under_samples,
        member_samples,
        disk_samples,
        scraped,
        eligible,
        list_error: None,
        backup_last_success,
    }
}

/// `status.lastBackupTime` and the `BackupHealthy` condition (plan 01).
///
/// The nodes schedule their own backups; the operator only reads
/// `marekvs_backup_last_success_timestamp_seconds` from each pod. Healthy
/// means every scraped pod completed a backup within three intervals. Returns
/// no condition when backups are not configured.
fn backup_health(
    backup: Option<&types::BackupSpec>,
    samples: &[(String, Option<i64>)],
    now: i64,
) -> (Option<String>, Option<Condition>) {
    let Some(b) = backup else {
        return (None, None);
    };
    let missing: Vec<&str> = samples
        .iter()
        .filter(|(_, ts)| ts.unwrap_or(0) <= 0)
        .map(|(pod, _)| pod.as_str())
        .collect();
    let oldest = if samples.is_empty() || !missing.is_empty() {
        None
    } else {
        samples.iter().filter_map(|(_, ts)| *ts).min()
    };
    let last_time = oldest.and_then(|t| {
        k8s_openapi::jiff::Timestamp::from_second(t)
            .ok()
            .map(|t| t.to_string())
    });
    let interval = b.interval_seconds.unwrap_or(0);
    let cond = if samples.is_empty() {
        Condition::new(
            Condition::BACKUP_HEALTHY,
            false,
            "NoMetrics",
            "no pod reported backup metrics",
        )
    } else if !missing.is_empty() {
        Condition::new(
            Condition::BACKUP_HEALTHY,
            false,
            "NoBackupYet",
            format!("no successful backup on {}", missing.join(", ")),
        )
    } else if interval <= 0 {
        Condition::new(
            Condition::BACKUP_HEALTHY,
            true,
            "Unscheduled",
            "no backup schedule (intervalSeconds unset); backups run on BACKUP",
        )
    } else {
        let age = now - oldest.unwrap_or(now);
        Condition::new(
            Condition::BACKUP_HEALTHY,
            age <= 3 * interval,
            if age <= 3 * interval {
                "Recent"
            } else {
                "Stale"
            },
            format!("oldest last successful backup is {age}s old (interval {interval}s)"),
        )
    };
    (last_time, Some(cond))
}

fn now_epoch() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs() as i64
}

/// RFC3339 `lastTransitionTime` for status conditions. `jiff` rides in with
/// k8s-openapi (its `Time` wraps it), so this needs no extra dependency.
fn rfc3339_now() -> String {
    k8s_openapi::jiff::Timestamp::now().to_string()
}

async fn reconcile(cr: Arc<MarekvsCluster>, ctx: Arc<Ctx>) -> Result<Action, Error> {
    let client = &ctx.client;
    let ns = cr.namespace().unwrap_or_default();
    let name = cr.name_any();
    let ssapply = PatchParams::apply(MANAGER).force();

    let stss: Api<StatefulSet> = Api::namespaced(client.clone(), &ns);
    let svcs: Api<Service> = Api::namespaced(client.clone(), &ns);
    let pdbs: Api<PodDisruptionBudget> = Api::namespaced(client.clone(), &ns);
    let crs: Api<MarekvsCluster> = Api::namespaced(client.clone(), &ns);

    // ── children that don't depend on the scaling decision ──────────────
    let headless = resources::headless_service(&cr);
    svcs.patch(&headless.name_any(), &ssapply, &Patch::Apply(&headless))
        .await?;
    let svc = resources::client_service(&cr);
    svcs.patch(&svc.name_any(), &ssapply, &Patch::Apply(&svc))
        .await?;
    let pdb = resources::pdb(&cr);
    pdbs.patch(&pdb.name_any(), &ssapply, &Patch::Apply(&pdb))
        .await?;

    // ── observe ──────────────────────────────────────────────────────────
    let existing = stss.get_opt(&name).await?;
    let current = existing
        .as_ref()
        .and_then(|s| s.spec.as_ref())
        .and_then(|s| s.replicas)
        .unwrap_or(0);
    let ready = existing
        .as_ref()
        .and_then(|s| s.status.as_ref())
        .and_then(|s| s.ready_replicas)
        .unwrap_or(0);

    let m = scrape(client, &cr).await;
    // The safety gate: every pod that should exist must have answered (see
    // `gate_underreplicated`). A partial scrape is "unknown", never "0".
    let underreplicated = gate_underreplicated(current, m.eligible, m.scraped, &m.under_samples);
    let sts_ok = existing.as_ref().is_some_and(|s| {
        let st = s.status.as_ref();
        sts_converged(&StsObserved {
            generation: s.metadata.generation,
            observed_generation: st.and_then(|x| x.observed_generation),
            spec_replicas: current,
            status_replicas: st.map_or(0, |x| x.replicas),
            ready_replicas: ready,
            revision_pending: match st {
                Some(x) => match (&x.update_revision, &x.current_revision) {
                    (Some(u), Some(c)) => u != c,
                    _ => true,
                },
                None => true,
            },
        })
    });
    let members_ok = membership_converged(current, m.eligible, m.scraped, &m.member_samples);
    let disk = fold_disk(current, m.eligible, m.scraped, &m.disk_samples);
    let rf = cr.spec.replication_factor;
    let guard = disk_guard(
        cr.spec
            .autoscale
            .as_ref()
            .and_then(|a| a.target_disk_used_percent),
        high_water_pct(&cr.spec.extra_env),
    );
    let now = now_epoch();
    let prev = cr.status.clone().unwrap_or_default();
    let rate = match m.ops_total {
        Some(total) => ops_rate(prev.last_ops_total, prev.last_sample_epoch, total, now),
        None => None,
    };

    let obs = Observed {
        current,
        ready,
        underreplicated,
        ops_per_second: rate,
        now_epoch: now,
        last_scale_epoch: prev.last_scale_epoch,
        sts_converged: sts_ok,
        membership_converged: members_ok,
        rf,
        disk,
        disk_guard: Some(guard),
    };

    // ── decide ───────────────────────────────────────────────────────────
    let target = match &cr.spec.autoscale {
        // No StatefulSet yet: spec.nodes is the initial size.
        Some(a) if existing.is_none() => {
            let (floor, ceil) = autoscale_bounds(a, rf);
            cr.spec.nodes.clamp(floor, ceil)
        }
        Some(a) => autoscale_target(a, rf, &obs),
        None => cr.spec.nodes.max(rf + 1),
    };
    // First reconcile: no StatefulSet yet → create at the full target.
    let step = if existing.is_none() {
        Step::Set(target)
    } else {
        next_replicas(target, &obs)
    };

    let (replicas, phase, message) = match step {
        Step::Set(n) => {
            let phase = if existing.is_none() {
                "Reconciling"
            } else if n > current {
                "ScalingUp"
            } else {
                "ScalingDown"
            };
            (
                n,
                phase,
                format!("replicas {current} → {n} (target {target})"),
            )
        }
        Step::Hold => (current, "Healthy", format!("at target {target}")),
        Step::Blocked(why) => {
            let msg = match why {
                BlockReason::Underreplicated => format!(
                    "scale-down to {target} deferred: {} partitions under-replicated",
                    underreplicated.unwrap_or(-1)
                ),
                BlockReason::NotAllReady => {
                    format!("scale-down to {target} deferred: {ready}/{current} pods ready")
                }
                BlockReason::StatefulSetSettling => format!(
                    "scale-down to {target} deferred: StatefulSet has not converged on its spec"
                ),
                BlockReason::MembershipSettling => format!(
                    "scale-down to {target} deferred: a removed node is still in a peer's membership view"
                ),
                BlockReason::Cooldown => format!(
                    "scale-down to {target} deferred: previous scale step less than {}s ago",
                    scale::SCALE_DOWN_STEP_COOLDOWN_SECS
                ),
                BlockReason::DiskFull => format!(
                    "scale-down to {target} deferred: {} nodes would be at {:.1}% disk used (limit {:.0}%)",
                    current - 1,
                    disk.map_or(0.0, |d| d.projected_fraction_at(rf, current - 1) * 100.0),
                    guard.ceiling * 100.0
                ),
                BlockReason::NoDiskMetrics => format!(
                    "scale-down to {target} deferred: disk usage incomplete ({}/{} pods scraped, {current} expected, each must export marekvs_disk_total_bytes and marekvs_disk_avail_bytes)",
                    m.scraped, m.eligible
                ),
                BlockReason::NoMetrics => format!(
                    "scale-down to {target} deferred: metrics incomplete ({}/{} pods scraped, {current} expected)",
                    m.scraped, m.eligible
                ),
            };
            (current, "Blocked", msg)
        }
    };

    // ── health-gated rollout (T2-15) ─────────────────────────────────────
    // A pod-template change (usually spec.image) is walked pod by pod through
    // rollingUpdate.partition instead of letting k8s roll on readiness alone,
    // which does not know about replication.
    let sts_status = existing.as_ref().and_then(|s| s.status.as_ref());
    let ro = RolloutObserved {
        replicas,
        ready,
        underreplicated,
        revision_changed: match (
            sts_status.and_then(|s| s.update_revision.as_deref()),
            sts_status.and_then(|s| s.current_revision.as_deref()),
        ) {
            (Some(u), Some(c)) => u != c,
            _ => false,
        },
        updated: sts_status.and_then(|s| s.updated_replicas).unwrap_or(0),
        partition: prev.rollout_partition,
    };
    let rollout = rollout_step(&ro);
    let partition = match rollout {
        Rollout::Idle | Rollout::Done => 0,
        Rollout::Blocked(p) | Rollout::Advance(p) => p,
    };
    let rollout_partition = match rollout {
        Rollout::Idle | Rollout::Done => None,
        Rollout::Blocked(p) | Rollout::Advance(p) => Some(p),
    };
    // A rollout in flight overrides the scaling phase: it is the thing an
    // operator is watching, and it is the thing that can get stuck.
    let (phase, message) = match rollout {
        Rollout::Advance(p) => (
            "Updating",
            format!(
                "rollout: releasing ordinal {p} ({}/{} pods updated)",
                ro.updated, replicas
            ),
        ),
        Rollout::Blocked(p) => {
            let why = if underreplicated.is_none() {
                "metrics unreachable".to_string()
            } else if underreplicated != Some(0) {
                format!(
                    "{} partitions under-replicated",
                    underreplicated.unwrap_or(-1)
                )
            } else if ready < replicas {
                format!("{ready}/{replicas} pods ready")
            } else {
                "waiting for the released pod to report updated".to_string()
            };
            (
                "Updating",
                format!(
                    "rollout held at ordinal {p} ({}/{} updated): {why}",
                    ro.updated, replicas
                ),
            )
        }
        Rollout::Idle | Rollout::Done => (phase, message),
    };

    // ── act ──────────────────────────────────────────────────────────────
    let sts = resources::statefulset(&cr, replicas, partition);
    stss.patch(&name, &ssapply, &Patch::Apply(&sts)).await?;

    // Reclaim PVCs of retired ordinals once the cluster is provably whole.
    // Delete failures used to be discarded, so a PVC that never went away —
    // a stuck finalizer, an RBAC gap — looked exactly like a successful
    // reclaim. Failures are now reported and retried next reconcile.
    let mut reclaim_failures: Vec<String> = Vec::new();
    if cr.spec.reclaim_pvcs
        && matches!(step, Step::Hold)
        && may_reclaim(&ReclaimObserved {
            replicas,
            ready,
            underreplicated,
            sts_converged: sts_ok,
            membership_converged: members_ok,
            now_epoch: now,
            last_scale_epoch: prev.last_scale_epoch,
        })
    {
        let pvcs: Api<PersistentVolumeClaim> = Api::namespaced(client.clone(), &ns);
        let lp = ListParams::default().labels(&format!("app={name}"));
        for pvc in pvcs.list(&lp).await?.items {
            let pn = pvc.name_any();
            if retired_ordinal(&name, &pn, replicas).is_some() {
                tracing::info!(pvc = %pn, "reclaiming PVC of retired ordinal");
                if let Err(e) = pvcs.delete(&pn, &Default::default()).await {
                    tracing::warn!(pvc = %pn, %e, "PVC reclaim failed");
                    reclaim_failures.push(format!("{pn}: {e}"));
                }
            }
        }
    }

    // ── publish status ───────────────────────────────────────────────────
    let scaled = replicas != current;
    let mut conds = vec![
        match (&m.list_error, m.eligible) {
            (Some(e), _) => Condition::new(
                Condition::METRICS_AVAILABLE,
                false,
                "PodListFailed",
                format!("listing pods failed: {e}"),
            ),
            (None, 0) => Condition::new(
                Condition::METRICS_AVAILABLE,
                false,
                "NoPods",
                "no pods with an IP to scrape",
            ),
            (None, eligible) if m.scraped < eligible => Condition::new(
                Condition::METRICS_AVAILABLE,
                false,
                "ScrapeFailed",
                format!("{}/{} pods scraped", m.scraped, eligible),
            ),
            (None, eligible) => Condition::new(
                Condition::METRICS_AVAILABLE,
                true,
                "AllScraped",
                format!("{}/{} pods scraped", m.scraped, eligible),
            ),
        },
        Condition::new(
            Condition::RECONCILE_SUCCEEDED,
            true,
            "Reconciled",
            message.clone(),
        ),
    ];
    if !matches!(rollout, Rollout::Idle) {
        conds.push(Condition::new(
            Condition::ROLLOUT_HEALTHY,
            !matches!(rollout, Rollout::Blocked(_)) || underreplicated == Some(0),
            match rollout {
                Rollout::Done => "Complete",
                Rollout::Advance(_) => "Progressing",
                _ => "Held",
            },
            message.clone(),
        ));
    }
    let (last_backup_time, backup_cond) =
        backup_health(cr.spec.backup.as_ref(), &m.backup_last_success, now);
    if let Some(c) = backup_cond {
        conds.push(c);
    }
    if !reclaim_failures.is_empty() {
        conds.push(Condition::new(
            Condition::PVC_RECLAIM,
            false,
            "DeleteFailed",
            reclaim_failures.join("; "),
        ));
    } else if cr.spec.reclaim_pvcs {
        conds.push(Condition::new(
            Condition::PVC_RECLAIM,
            true,
            "UpToDate",
            "no retired PVCs pending reclaim",
        ));
    }
    let mut conditions = types::merge_conditions(&prev.conditions, conds, &rfc3339_now());
    if cr.spec.backup.is_none() {
        // merge_conditions keeps conditions this reconcile did not speak to;
        // a removed backup spec must not leave a stale BackupHealthy behind.
        conditions.retain(|c| c.r#type != Condition::BACKUP_HEALTHY);
    }
    let status = MarekvsClusterStatus {
        phase: Some(phase.into()),
        message: Some(message.clone()),
        desired_nodes: Some(target),
        ready_nodes: Some(ready),
        underreplicated_partitions: underreplicated,
        ops_per_second: rate.map(|r| format!("{r:.1}")),
        disk_used_percent: disk.map(|d| format!("{:.1}", d.worst_fraction * 100.0)),
        current_nodes: Some(replicas),
        selector: Some(format!("app={name}")),
        last_scale_epoch: if scaled {
            Some(now)
        } else {
            prev.last_scale_epoch
        },
        last_ops_total: m.ops_total.or(prev.last_ops_total),
        last_sample_epoch: if m.ops_total.is_some() {
            Some(now)
        } else {
            prev.last_sample_epoch
        },
        conditions,
        rollout_partition,
        updated_nodes: Some(ro.updated),
        last_backup_time: last_backup_time
            .or(prev.last_backup_time.filter(|_| cr.spec.backup.is_some())),
    };
    crs.patch_status(
        &name,
        &PatchParams::default(),
        &Patch::Merge(serde_json::json!({ "status": status.to_merge_patch() })),
    )
    .await?;

    tracing::info!(cluster = %name, phase, %message, "reconciled");
    // Drive the partition walk promptly instead of waiting out the normal
    // reconcile period between pods.
    Ok(Action::requeue(if matches!(rollout, Rollout::Idle) {
        RECONCILE_EVERY
    } else {
        Duration::from_secs(15)
    }))
}

fn error_policy(_cr: Arc<MarekvsCluster>, err: &Error, _ctx: Arc<Ctx>) -> Action {
    tracing::warn!(%err, "reconcile failed");
    Action::requeue(Duration::from_secs(10))
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    if std::env::args().nth(1).as_deref() == Some("crd") {
        print!("{}", serde_saphyr::to_string(&MarekvsCluster::crd())?);
        return Ok(());
    }
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "info,kube=warn".into()),
        )
        .init();

    let client = Client::try_default().await?;

    // Leader election (T2-16): only the holder runs the controller stream, so
    // two replicas cannot both server-side-apply the same children or race the
    // scale stepper. Loss of the lease exits the process.
    let ns = std::env::var("POD_NAMESPACE").unwrap_or_else(|_| "default".into());
    let identity = std::env::var("POD_NAME")
        .or_else(|_| std::env::var("HOSTNAME"))
        .unwrap_or_else(|_| "marekvs-operator".into());
    tracing::info!(%ns, %identity, "waiting for leadership");
    lease::acquire_and_keep(client.clone(), &ns, &identity).await?;

    let crs: Api<MarekvsCluster> = Api::all(client.clone());
    let stss: Api<StatefulSet> = Api::all(client.clone());
    tracing::info!("marekvs-operator starting");

    Controller::new(crs, watcher::Config::default())
        .owns(stss, watcher::Config::default())
        .shutdown_on_signal()
        .run(reconcile, error_policy, Arc::new(Ctx { client }))
        .for_each(|res| async move {
            if let Err(e) = res {
                tracing::warn!(?e, "controller event error");
            }
        })
        .await;
    Ok(())
}

#[cfg(test)]
mod backup_health_tests {
    use super::*;

    fn spec(interval: Option<i64>) -> types::BackupSpec {
        types::BackupSpec {
            destination: "s3://b".into(),
            interval_seconds: interval,
            ..Default::default()
        }
    }

    fn samples(v: &[(&str, Option<i64>)]) -> Vec<(String, Option<i64>)> {
        v.iter().map(|(p, t)| (p.to_string(), *t)).collect()
    }

    #[test]
    fn off_without_a_backup_spec() {
        assert_eq!(
            backup_health(None, &samples(&[("a", Some(5))]), 10),
            (None, None)
        );
    }

    #[test]
    fn healthy_when_every_pod_is_recent() {
        let s = spec(Some(3600));
        let (t, c) = backup_health(
            Some(&s),
            &samples(&[("p0", Some(1_000_000)), ("p1", Some(1_000_500))]),
            1_000_000 + 3 * 3600,
        );
        let c = c.unwrap();
        assert_eq!(
            (c.status.as_str(), c.reason.as_deref()),
            ("True", Some("Recent"))
        );
        assert_eq!(
            t.as_deref(),
            Some("1970-01-12T13:46:40Z"),
            "the oldest pod's time"
        );
    }

    #[test]
    fn stale_missing_and_unscheduled() {
        let s = spec(Some(60));
        let (_, c) = backup_health(Some(&s), &samples(&[("p0", Some(100))]), 100 + 181);
        assert_eq!(c.unwrap().reason.as_deref(), Some("Stale"));
        let (t, c) = backup_health(
            Some(&s),
            &samples(&[("p0", Some(100)), ("p1", Some(0))]),
            120,
        );
        let c = c.unwrap();
        assert_eq!(
            (c.status.as_str(), c.reason.as_deref()),
            ("False", Some("NoBackupYet"))
        );
        assert!(c.message.unwrap().contains("p1"));
        assert!(t.is_none());
        let (_, c) = backup_health(Some(&s), &samples(&[("p0", None)]), 120);
        assert_eq!(c.unwrap().reason.as_deref(), Some("NoBackupYet"));
        let (_, c) = backup_health(Some(&s), &[], 120);
        assert_eq!(c.unwrap().reason.as_deref(), Some("NoMetrics"));
        let manual = spec(None);
        let (_, c) = backup_health(Some(&manual), &samples(&[("p0", Some(5))]), 1_000_000);
        let c = c.unwrap();
        assert_eq!(
            (c.status.as_str(), c.reason.as_deref()),
            ("True", Some("Unscheduled"))
        );
    }
}

#[cfg(test)]
mod http_tests {
    use super::parse_http_body;

    #[test]
    fn only_a_200_is_a_scrape() {
        assert_eq!(
            parse_http_body("HTTP/1.1 200 OK\r\nA: b\r\n\r\nx 1\n"),
            Some("x 1\n")
        );
        assert_eq!(
            parse_http_body("HTTP/1.1 503 Service Unavailable\r\n\r\nmarekvs_cluster_underreplicated_partitions 0\n"),
            None
        );
        assert_eq!(parse_http_body("HTTP/1.1 200 OK\r\nno terminator"), None);
        assert_eq!(parse_http_body(""), None);
    }
}
