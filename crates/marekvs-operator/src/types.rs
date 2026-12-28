//! The `MarekvsCluster` custom resource — the operator's declarative API.
//!
//! One CR describes one marekvs cluster; the controller materializes it as
//! a StatefulSet + Services + PodDisruptionBudget and then keeps the
//! observed cluster converged with the spec, applying the safety rules from
//! k8s/README.md (scale down one node at a time, never below RF+1, only
//! while `marekvs_cluster_underreplicated_partitions == 0`).

use kube::CustomResource;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

#[derive(CustomResource, Clone, Debug, Serialize, Deserialize, JsonSchema)]
#[kube(
    group = "marekvs.io",
    version = "v1alpha1",
    kind = "MarekvsCluster",
    namespaced,
    status = "MarekvsClusterStatus",
    shortname = "mkv",
    printcolumn = r#"{"name":"Desired","type":"integer","jsonPath":".status.desiredNodes"}"#,
    printcolumn = r#"{"name":"Ready","type":"integer","jsonPath":".status.readyNodes"}"#,
    printcolumn = r#"{"name":"Underrep","type":"integer","jsonPath":".status.underreplicatedPartitions"}"#,
    printcolumn = r#"{"name":"Ops/s","type":"string","jsonPath":".status.opsPerSecond"}"#,
    printcolumn = r#"{"name":"Disk%","type":"string","jsonPath":".status.diskUsedPercent"}"#,
    printcolumn = r#"{"name":"Phase","type":"string","jsonPath":".status.phase"}"#,
    scale(
        spec_replicas_path = ".spec.nodes",
        status_replicas_path = ".status.currentNodes",
        label_selector_path = ".status.selector"
    )
)]
#[serde(rename_all = "camelCase")]
// Admission rules (CEL, enforced by the apiserver; rules that use `oldSelf`
// only run on update). They make `kubectl scale` fail loudly instead of being
// silently overridden: while `autoscale` is set the controller owns the node
// count, so a change to `nodes` is rejected. The floor rule only fires when
// `nodes` changes, so an existing object below the floor stays updatable.
#[schemars(extend("x-kubernetes-validations" = [
    {
        "rule": "!has(self.autoscale) || self.nodes == oldSelf.nodes",
        "message": "spec.nodes cannot be changed while spec.autoscale is set: the autoscaler owns the node count. Change spec.autoscale.minNodes/maxNodes, or remove spec.autoscale to size the cluster by hand."
    },
    {
        "rule": "self.nodes == oldSelf.nodes || self.nodes >= self.replicationFactor + 1",
        "message": "spec.nodes must be at least spec.replicationFactor + 1"
    }
]))]
pub struct MarekvsClusterSpec {
    /// Container image for the marekvs nodes.
    pub image: String,

    /// Desired node count, and the field the scale subresource sets
    /// (`kubectl scale --replicas`). With `autoscale` set this is only the
    /// initial size (clamped to [minNodes, maxNodes]); the controller then
    /// owns the count and the apiserver rejects changes to this field.
    #[serde(default = "default_nodes")]
    pub nodes: i32,

    /// MAREKVS_REPLICAS_N: how many nodes hold each partition. The
    /// controller never lets the cluster shrink below replicationFactor+1.
    #[serde(default = "default_rf")]
    pub replication_factor: i32,

    #[serde(default)]
    pub storage: StorageSpec,

    /// Container resources (memory request is also used as the limit — no
    /// burst-OOM surprises; CPU is a request only, never a limit).
    #[serde(default)]
    pub resources: ResourcesSpec,

    /// Enable autoscaling on command rate and, optionally, disk fill.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub autoscale: Option<AutoscaleSpec>,

    /// Delete the PVCs of scaled-away ordinals once the cluster is fully
    /// replicated again. Default false: volumes are kept so a later
    /// scale-up resumes from existing data.
    #[serde(default)]
    pub reclaim_pvcs: bool,

    /// Extra environment for the marekvs container (e.g. RUST_LOG).
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub extra_env: std::collections::BTreeMap<String, String>,

    /// Restrict marekvs pods to nodes with these labels.
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub node_selector: std::collections::BTreeMap<String, String>,

    /// Tolerations for the marekvs pods (e.g. dedicated node pools).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tolerations: Vec<Toleration>,

    /// `whenUnsatisfiable` for the per-hostname topology spread constraint.
    /// Default is ScheduleAnyway (best-effort one pod per node). Set to
    /// DoNotSchedule to make one-per-node a hard guarantee: excess pods stay
    /// Pending, which lets a cluster-autoscaler add nodes instead of
    /// doubling up. Untolerated-tainted nodes are excluded from the skew
    /// calculation (nodeTaintsPolicy: Honor) so e.g. control-plane nodes
    /// don't count as empty domains and wedge scheduling.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hostname_spread_when_unsatisfiable: Option<String>,

    /// Online per-node backups to an object store (docs/backup.md). The
    /// operator only renders the configuration into the pods; the nodes
    /// schedule their own backups.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub backup: Option<BackupSpec>,

    /// Whole-cluster recovery: every pod that starts on an empty volume
    /// restores its own latest backup from `backup.destination` first (pods
    /// whose volume holds a database ignore it). Each node restores at most
    /// once per `restore.id`: a pod replaced later, or a node added by a
    /// scale-up, starts empty and bootstraps from its peers, so leaving the
    /// block in place is safe. Remove it once the cluster has recovered.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub restore: Option<RestoreSpec>,

    /// ServiceAccount for the marekvs pods, e.g. one annotated for
    /// web-identity (IRSA) object-store credentials.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub service_account_name: Option<String>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct BackupSpec {
    /// `s3://bucket[/prefix]` or `file:///path`. The operator appends
    /// `/<namespace>/<name>`, so clusters sharing a bucket never share a
    /// prefix (every operator-managed cluster gossips as `marekvs`).
    pub destination: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub s3: Option<BackupS3Spec>,
    /// Secret exposed to the pods as environment (`envFrom`), holding
    /// `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY` (/ `AWS_SESSION_TOKEN`).
    /// Leave unset for web-identity credentials via `serviceAccountName`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub credentials_secret: Option<String>,
    /// MAREKVS_BACKUP_INTERVAL_SECS; unset or 0 = backups only on `BACKUP`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub interval_seconds: Option<i64>,
    /// MAREKVS_BACKUP_FULL_INTERVAL_SECS.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub full_interval_seconds: Option<i64>,
    /// MAREKVS_BACKUP_RETAIN_GENERATIONS.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retain_generations: Option<i32>,
    /// Join from a backup instead of streaming every partition from the
    /// peers: a pod that starts on an empty volume first downloads the best
    /// matching backup in an init container, then verifies every partition it
    /// will own against a live co-owner before it serves (docs/backup.md,
    /// "Seeding a node"). Ignored while `restore` is set.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub seed: Option<SeedSpec>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct SeedSpec {
    /// Off unless true.
    #[serde(default)]
    pub enabled: bool,
    /// MAREKVS_SEED_MAX_AGE_SECS: older backups are not used (default 86400).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_age_seconds: Option<i64>,
    /// MAREKVS_SEED_MIN_COVERAGE_PCT: below this estimated share of the
    /// node's future partitions the pod starts empty (default 50).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min_coverage_percent: Option<i32>,
    /// MAREKVS_SEED_PEER_WAIT_SECS (default 600): a seeding pod that sees no
    /// Active member this long drops its seed and starts empty. Seeding needs
    /// a live cluster; when every pod starts empty (the whole cluster lost),
    /// none could ever verify, so the wait must be finite. Recover a whole
    /// cluster with `restore` (cluster mode) instead.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub peer_wait_seconds: Option<i64>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct BackupS3Spec {
    /// Full endpoint URL; AWS's regional endpoint when unset.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub endpoint: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub region: Option<String>,
    /// Path-style addressing (MinIO).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub path_style: Option<bool>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct RestoreSpec {
    /// `latest` or a generation name (`gen-20261206T120000Z`).
    pub from: String,
    /// `cluster`: every node restored together. To restore one node into a
    /// live cluster use `backup.seed` instead (a node replaced on an empty
    /// volume then seeds from its own backup or a peer's and verifies it).
    pub mode: String,
    /// Names this recovery (1-64 of `[A-Za-z0-9._-]`, e.g. the date). Each
    /// node runs a given id once; use a new id for a new recovery.
    pub id: String,
    /// Restore backups cut more than half their gc_grace ago, accepting that
    /// keys deleted between the nodes' cuts may come back (docs/backup.md).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub allow_expired_tombstones: Option<bool>,
}

/// core/v1 Toleration, restated locally: the CRD schema needs JsonSchema,
/// which k8s-openapi types don't derive without its `schemars` feature.
/// Field names serialize to the exact core/v1 wire shape.
#[derive(Clone, Debug, Default, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct Toleration {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub key: Option<String>,
    /// Equal | Exists
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub operator: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub value: Option<String>,
    /// NoSchedule | PreferNoSchedule | NoExecute
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub effect: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub toleration_seconds: Option<i64>,
}

#[derive(Clone, Debug, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct StorageSpec {
    /// PVC size per node.
    #[serde(default = "default_storage_size")]
    pub size: String,
    /// StorageClass; cluster default when unset. Prefer local NVMe.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub class_name: Option<String>,
}

impl Default for StorageSpec {
    fn default() -> Self {
        Self {
            size: default_storage_size(),
            class_name: None,
        }
    }
}

#[derive(Clone, Debug, Default, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct ResourcesSpec {
    /// CPU request (no limit is ever set — throttling hurts tail latency).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cpu: Option<String>,
    /// Memory request AND limit.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub memory: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct AutoscaleSpec {
    /// Floor. Clamped up to replicationFactor+1 regardless of this value.
    pub min_nodes: i32,
    /// Ceiling.
    pub max_nodes: i32,
    /// Sustained commands/sec one node should carry. The controller sizes
    /// the cluster as ceil(total_ops / target) with hysteresis.
    pub target_ops_per_node: f64,
    /// How long the load must stay low before removing a node (also the
    /// minimum gap between two scale-downs).
    #[serde(default = "default_stabilization")]
    pub scale_down_stabilization_seconds: i64,
    /// Minimum gap between two scale-ups.
    #[serde(default = "default_up_cooldown")]
    pub scale_up_cooldown_seconds: i64,
    /// Second sizing signal: the used percentage of each node's data volume
    /// to stay under. The cluster gets enough nodes that its data, spread
    /// evenly, stays below it, and a node is only removed when the remaining
    /// nodes would stay below it too. Unset: command rate only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(range(min = 1, max = 99))]
    pub target_disk_used_percent: Option<f64>,
    /// Minimum gap between the last scale step and a disk-driven scale-up.
    /// Disk use lags a scale-out: the old nodes keep the partitions they gave
    /// up until the cold purge drops them (15 minutes by default) and reclaim
    /// frees the space, so a shorter gap would size again from stale bytes.
    #[serde(default = "default_disk_up_cooldown")]
    pub disk_scale_up_cooldown_seconds: i64,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct MarekvsClusterStatus {
    /// Reconciling | Healthy | ScalingUp | ScalingDown | Blocked
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub phase: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
    /// The controller's current node-count target (spec.nodes or the
    /// autoscaler's decision).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub desired_nodes: Option<i32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ready_nodes: Option<i32>,
    /// Worst value observed across nodes; 0 = safe to scale down.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub underreplicated_partitions: Option<i64>,
    /// Cluster-wide command rate from the last two metric samples,
    /// stringified to keep the CRD schema integer-free (printer column).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ops_per_second: Option<String>,
    /// Highest used percentage of any node's data volume (filesystem used
    /// over size, from `marekvs_disk_total_bytes` and
    /// `marekvs_disk_avail_bytes`), stringified like `opsPerSecond`. Absent
    /// unless every pod reported both gauges.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub disk_used_percent: Option<String>,
    /// StatefulSet replicas as set by the last reconcile: the scale
    /// subresource's `status.replicas`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub current_nodes: Option<i32>,
    /// Label selector of the cluster's pods (`app=<name>`): the scale
    /// subresource's `status.selector`, which an HPA needs to find the pods.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub selector: Option<String>,
    /// Unix seconds of the last completed scale operation; gates the
    /// autoscaler's cooldown/stabilization windows.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_scale_epoch: Option<i64>,
    /// Rate-sample state (survives controller restarts).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_ops_total: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_sample_epoch: Option<i64>,
    /// Standard k8s conditions — the operator's failure surface (T2-14).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub conditions: Vec<Condition>,
    /// StatefulSet `rollingUpdate.partition` the controller is currently
    /// holding during a health-gated image rollout (T2-15). Absent when no
    /// rollout is in flight.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rollout_partition: Option<i32>,
    /// Pods already carrying the target pod template.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub updated_nodes: Option<i32>,
    /// Oldest "last successful backup" across the scraped pods (RFC3339);
    /// absent until every scraped pod has completed one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_backup_time: Option<String>,
}

impl MarekvsClusterStatus {
    /// Every optional status field, camelCase as serialized.
    const OPTIONAL_FIELDS: &'static [&'static str] = &[
        "phase",
        "message",
        "desiredNodes",
        "readyNodes",
        "underreplicatedPartitions",
        "opsPerSecond",
        "lastScaleEpoch",
        "lastOpsTotal",
        "lastSampleEpoch",
        "rolloutPartition",
        "updatedNodes",
        "lastBackupTime",
        "diskUsedPercent",
        "currentNodes",
        "selector",
    ];

    /// The JSON merge patch that makes the stored status equal `self`.
    ///
    /// Fields are `skip_serializing_if = None`, and a JSON merge patch leaves
    /// absent keys untouched, so a plain serialization can never CLEAR a
    /// field. That left `rolloutPartition: 0` behind after a rollout finished;
    /// the next rollout then read it as "already released" and skipped the
    /// freeze, letting Kubernetes replace pods ungated. Absent optionals are
    /// therefore sent as explicit `null`, which deletes them.
    pub fn to_merge_patch(&self) -> serde_json::Value {
        let mut v = serde_json::to_value(self).expect("status serializes");
        if let Some(o) = v.as_object_mut() {
            for k in Self::OPTIONAL_FIELDS {
                o.entry(*k).or_insert(serde_json::Value::Null);
            }
        }
        v
    }
}

/// A standard Kubernetes status condition.
///
/// The operator used to fail invisibly: metric scrapes returned empty on
/// error, PVC-reclaim deletes were `let _ =` discarded, and reconcile errors
/// only reached the operator's own log. An operator whose failures are
/// invisible is worse than none — these make `kubectl describe mkv` the
/// debugging entry point.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct Condition {
    /// `MetricsAvailable` | `ReconcileSucceeded` | `PvcReclaim` |
    /// `RolloutHealthy` | `BackupHealthy`.
    pub r#type: String,
    /// `"True"` | `"False"` | `"Unknown"` (k8s uses strings, not bools).
    pub status: String,
    /// CamelCase machine-readable cause.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
    /// RFC3339. Only rewritten when `status` actually changes, so it means
    /// "since when", which is what makes it useful in a describe.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_transition_time: Option<String>,
}

impl Condition {
    pub const METRICS_AVAILABLE: &'static str = "MetricsAvailable";
    pub const RECONCILE_SUCCEEDED: &'static str = "ReconcileSucceeded";
    pub const PVC_RECLAIM: &'static str = "PvcReclaim";
    pub const ROLLOUT_HEALTHY: &'static str = "RolloutHealthy";
    pub const BACKUP_HEALTHY: &'static str = "BackupHealthy";

    pub fn new(r#type: &str, ok: bool, reason: &str, message: impl Into<String>) -> Condition {
        Condition {
            r#type: r#type.into(),
            status: if ok { "True" } else { "False" }.into(),
            reason: Some(reason.into()),
            message: Some(message.into()),
            last_transition_time: None,
        }
    }
}

/// Merge `next` into `prev`, preserving `lastTransitionTime` for conditions
/// whose `status` did not change.
///
/// Kubernetes semantics: the timestamp marks the last *transition*, not the
/// last observation. Rewriting it every reconcile would make every condition
/// look like it just changed and destroy the signal.
pub fn merge_conditions(prev: &[Condition], next: Vec<Condition>, now: &str) -> Vec<Condition> {
    let mut out: Vec<Condition> = next
        .into_iter()
        .map(|mut c| {
            let carried = prev
                .iter()
                .find(|p| p.r#type == c.r#type)
                .filter(|p| p.status == c.status)
                .and_then(|p| p.last_transition_time.clone());
            c.last_transition_time = Some(carried.unwrap_or_else(|| now.to_string()));
            c
        })
        .collect();
    // Keep any condition this reconcile did not speak to.
    for p in prev {
        if !out.iter().any(|c| c.r#type == p.r#type) {
            out.push(p.clone());
        }
    }
    out.sort_by(|a, b| a.r#type.cmp(&b.r#type));
    out
}

pub fn default_nodes() -> i32 {
    3
}
pub fn default_rf() -> i32 {
    2
}
fn default_storage_size() -> String {
    "10Gi".into()
}
pub fn default_stabilization() -> i64 {
    300
}
pub fn default_up_cooldown() -> i64 {
    60
}
pub fn default_disk_up_cooldown() -> i64 {
    1800
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn merge_patch_clears_absent_optionals() {
        let patch = MarekvsClusterStatus::default().to_merge_patch();
        assert!(patch["rolloutPartition"].is_null());
        assert!(patch.as_object().unwrap().contains_key("rolloutPartition"));
    }

    /// Guards `OPTIONAL_FIELDS` against a new `Option` status field that
    /// would silently become impossible to clear.
    #[test]
    fn merge_patch_covers_every_optional_field() {
        let full = MarekvsClusterStatus {
            phase: Some("p".into()),
            message: Some("m".into()),
            desired_nodes: Some(1),
            ready_nodes: Some(1),
            underreplicated_partitions: Some(1),
            ops_per_second: Some("1".into()),
            last_scale_epoch: Some(1),
            last_ops_total: Some(1.0),
            last_sample_epoch: Some(1),
            conditions: vec![Condition::default()],
            rollout_partition: Some(1),
            updated_nodes: Some(1),
            last_backup_time: Some("t".into()),
            disk_used_percent: Some("1".into()),
            current_nodes: Some(1),
            selector: Some("app=x".into()),
        };
        let populated = serde_json::to_value(&full).unwrap();
        let cleared = MarekvsClusterStatus::default().to_merge_patch();
        for k in populated.as_object().unwrap().keys() {
            if k != "conditions" {
                assert!(
                    cleared.as_object().unwrap().contains_key(k),
                    "{k} cannot be cleared by a merge patch"
                );
            }
        }
    }

    fn crd_json() -> serde_json::Value {
        use kube::CustomResourceExt;
        serde_json::to_value(MarekvsCluster::crd()).unwrap()
    }

    /// k8s/operator/crd.yaml is generated (`just operator-crd`); this fails
    /// when the types changed and the file was not regenerated. Compared as
    /// data, so a YAML serializer's quoting style is not drift.
    #[test]
    fn checked_in_crd_matches_the_types() {
        let raw = include_str!("../../../k8s/operator/crd.yaml");
        let file: serde_json::Value = serde_saphyr::from_str(raw).unwrap();
        assert!(
            file == crd_json(),
            "k8s/operator/crd.yaml is stale: run `just operator-crd`"
        );
    }

    /// The JSON schema at a `.a.b` path under the version's openAPIV3Schema.
    fn schema_at<'a>(crd: &'a serde_json::Value, path: &str) -> &'a serde_json::Value {
        let mut s = &crd["spec"]["versions"][0]["schema"]["openAPIV3Schema"];
        for part in path.trim_start_matches('.').split('.') {
            s = &s["properties"][part];
        }
        s
    }

    /// `kubectl scale` / an HPA go through the scale subresource; every path
    /// it names must exist in the schema with the type the apiserver expects.
    #[test]
    fn scale_subresource_points_at_real_fields() {
        let crd = crd_json();
        let v = &crd["spec"]["versions"][0];
        let scale = &v["subresources"]["scale"];
        assert_eq!(scale["specReplicasPath"], ".spec.nodes");
        assert_eq!(scale["statusReplicasPath"], ".status.currentNodes");
        assert_eq!(scale["labelSelectorPath"], ".status.selector");
        assert!(
            v["subresources"]["status"].is_object(),
            "scale needs status"
        );
        for key in ["specReplicasPath", "statusReplicasPath"] {
            let path = scale[key].as_str().unwrap();
            assert_eq!(schema_at(&crd, path)["type"], "integer", "{path}");
        }
        assert_eq!(schema_at(&crd, ".status.selector")["type"], "string");
    }

    #[test]
    fn crd_guards_spec_nodes_with_cel() {
        let crd = crd_json();
        let rules: Vec<String> = schema_at(&crd, ".spec")["x-kubernetes-validations"]
            .as_array()
            .expect("validations on spec")
            .iter()
            .map(|r| {
                assert!(r["message"].as_str().is_some_and(|m| !m.is_empty()));
                r["rule"].as_str().unwrap().to_string()
            })
            .collect();
        assert!(rules.contains(&"!has(self.autoscale) || self.nodes == oldSelf.nodes".into()));
        assert!(rules
            .iter()
            .any(|r| r.contains("self.replicationFactor + 1")));
        // The rules dereference these without has(): both must be defaulted.
        assert_eq!(schema_at(&crd, ".spec.nodes")["default"], 3);
        assert_eq!(schema_at(&crd, ".spec.replicationFactor")["default"], 2);
    }

    #[test]
    fn crd_exposes_disk_fields() {
        let crd = crd_json();
        let t = schema_at(&crd, ".spec.autoscale.targetDiskUsedPercent");
        assert_eq!(
            (t["minimum"].as_f64(), t["maximum"].as_f64()),
            (Some(1.0), Some(99.0))
        );
        assert_eq!(
            schema_at(&crd, ".spec.autoscale.diskScaleUpCooldownSeconds")["default"],
            1800
        );
        let cols = crd["spec"]["versions"][0]["additionalPrinterColumns"]
            .as_array()
            .unwrap();
        assert!(cols
            .iter()
            .any(|c| c["jsonPath"] == ".status.diskUsedPercent"));
    }

    /// The shipped example must always parse with the real types — this is
    /// the drift guard between k8s/operator/example-cluster.yaml and the CRD.
    #[test]
    fn example_cluster_parses() {
        let raw = include_str!("../../../k8s/operator/example-cluster.yaml");
        let doc: serde_json::Value = serde_saphyr::from_str(raw).unwrap();
        let spec: MarekvsClusterSpec = serde_json::from_value(doc["spec"].clone()).unwrap();
        assert_eq!(spec.replication_factor, 2);
        let a = spec.autoscale.expect("example demonstrates autoscaling");
        assert_eq!((a.min_nodes, a.max_nodes), (3, 8));
        assert_eq!(a.target_ops_per_node, 5000.0);
        assert_eq!(a.scale_down_stabilization_seconds, 300);
        assert_eq!(a.target_disk_used_percent, Some(75.0));
        assert_eq!(a.disk_scale_up_cooldown_seconds, 1800);
        assert!(!spec.reclaim_pvcs);
        let b = spec.backup.expect("example demonstrates backups");
        assert!(b.destination.starts_with("s3://"));
        assert_eq!(b.interval_seconds, Some(3600));
        assert!(spec.restore.is_none(), "the example must not restore");
    }
}
