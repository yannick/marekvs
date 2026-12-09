//! Builders for the child objects of a MarekvsCluster. Kept in lockstep
//! with the hand-written example in k8s/ (the operator is its automation).

use k8s_openapi::api::apps::v1::StatefulSet;
use k8s_openapi::api::core::v1::Service;
use k8s_openapi::api::policy::v1::PodDisruptionBudget;
use kube::api::Resource;
use kube::ResourceExt;
use serde_json::json;

use crate::types::{BackupSpec, MarekvsCluster};

fn owner_ref(cr: &MarekvsCluster) -> serde_json::Value {
    let oref = cr.controller_owner_ref(&()).expect("cr has uid");
    serde_json::to_value(&oref).expect("owner ref serializes")
}

fn labels(cr: &MarekvsCluster) -> serde_json::Value {
    json!({
        "app": cr.name_any(),
        "app.kubernetes.io/name": "marekvs",
        "app.kubernetes.io/instance": cr.name_any(),
        "app.kubernetes.io/managed-by": "marekvs-operator",
    })
}

/// `partition` holds back every pod with a **lower** ordinal from updating, so
/// `partition == replicas` freezes the rollout entirely and `0` lets it finish.
/// The controller walks it down one step at a time, gated on cluster health —
/// see `rollout_partition` in main.rs (T2-15).
pub fn statefulset(cr: &MarekvsCluster, replicas: i32, partition: i32) -> StatefulSet {
    let name = cr.name_any();
    let ns = cr.namespace().unwrap_or_default();
    let spec = &cr.spec;
    let mut env = vec![
        json!({"name": "MAREKVS_SEEDS",
               "value": format!("{name}-headless.{ns}.svc.cluster.local:7946")}),
        json!({"name": "MAREKVS_ADVERTISE_IP", "value": "auto"}),
        json!({"name": "MAREKVS_REPLICAS_N",
               "value": spec.replication_factor.to_string()}),
        json!({"name": "MAREKVS_DATA_DIR", "value": "/data"}),
    ];
    if let Some(b) = &spec.backup {
        env.extend(backup_env(b, &ns, &name));
        if let Some(sd) = b
            .seed
            .as_ref()
            .filter(|s| s.enabled && spec.restore.is_none())
        {
            env.push(json!({"name": "MAREKVS_SEED_PEER_WAIT_SECS",
                            "value": sd.peer_wait_seconds.unwrap_or(600).max(1).to_string()}));
        }
        if let Some(r) = &spec.restore {
            env.push(json!({"name": "MAREKVS_RESTORE_FROM", "value": r.from}));
            env.push(json!({"name": "MAREKVS_RESTORE_MODE", "value": r.mode}));
            env.push(json!({"name": "MAREKVS_RESTORE_ID", "value": r.id}));
            if r.allow_expired_tombstones == Some(true) {
                env.push(
                    json!({"name": "MAREKVS_RESTORE_ALLOW_EXPIRED_TOMBSTONES", "value": "true"}),
                );
            }
        }
    }
    for (k, v) in &spec.extra_env {
        env.push(json!({"name": k, "value": v}));
    }
    let memory = spec
        .resources
        .memory
        .clone()
        .unwrap_or_else(|| "1Gi".into());
    let cpu = spec.resources.cpu.clone().unwrap_or_else(|| "500m".into());
    // Seeding (plan 02): the download runs in an init container, without
    // probes, and leaves `restore.pending` (mode seed) for the server, whose
    // `Store::open` scrubs the node state the checkpoint carries. A cluster
    // restore takes precedence.
    let seed_init = spec
        .backup
        .as_ref()
        .and_then(|b| b.seed.as_ref().filter(|s| s.enabled))
        .filter(|_| spec.restore.is_none())
        .map(|s| {
            let mut init_env = env.clone();
            let mut push = |k: &str, v: String| init_env.push(json!({"name": k, "value": v}));
            push("MAREKVS_RESTORE_FROM", "latest".into());
            push("MAREKVS_RESTORE_MODE", "seed".into());
            push("MAREKVS_RESTORE_ONLY", "true".into());
            if let Some(v) = s.max_age_seconds {
                push("MAREKVS_SEED_MAX_AGE_SECS", v.max(0).to_string());
            }
            if let Some(v) = s.min_coverage_percent {
                push("MAREKVS_SEED_MIN_COVERAGE_PCT", v.clamp(0, 100).to_string());
            }
            json!({
                "name": "marekvs-seed",
                "image": spec.image,
                "env": init_env,
                "volumeMounts": [{"name": "data", "mountPath": "/data"}],
                "resources": {
                    "requests": {"cpu": cpu, "memory": memory},
                    "limits": {"memory": memory},
                },
            })
        });
    let mut pvc_spec = json!({
        "accessModes": ["ReadWriteOnce"],
        "resources": {"requests": {"storage": spec.storage.size}},
    });
    if let Some(class) = &spec.storage.class_name {
        pvc_spec["storageClassName"] = json!(class);
    }
    let mut hostname_spread = json!({
        "maxSkew": 1, "topologyKey": "kubernetes.io/hostname",
        "whenUnsatisfiable": "ScheduleAnyway",
        "labelSelector": {"matchLabels": {"app": name}},
    });
    if let Some(when) = &spec.hostname_spread_when_unsatisfiable {
        hostname_spread["whenUnsatisfiable"] = json!(when);
        // Without Honor, nodes the pods can never land on (untolerated
        // taints, e.g. control planes) count as zero-pod domains and a
        // DoNotSchedule maxSkew=1 spread wedges after the first pod.
        hostname_spread["nodeTaintsPolicy"] = json!("Honor");
    }

    let mut sts = json!({
        "apiVersion": "apps/v1",
        "kind": "StatefulSet",
        "metadata": {
            "name": name,
            "namespace": ns,
            "labels": labels(cr),
            "ownerReferences": [owner_ref(cr)],
        },
        "spec": {
            "serviceName": format!("{name}-headless"),
            "replicas": replicas,
            "podManagementPolicy": "Parallel",
            "updateStrategy": {
                "type": "RollingUpdate",
                "rollingUpdate": {"partition": partition.clamp(0, replicas.max(0))},
            },
            "selector": {"matchLabels": {"app": name}},
            "template": {
                "metadata": {"labels": labels(cr)},
                "spec": {
                    "terminationGracePeriodSeconds": 60,
                    "securityContext": {
                        "runAsNonRoot": true,
                        "runAsUser": 65534,
                        "runAsGroup": 65534,
                        "fsGroup": 65534,
                    },
                    "topologySpreadConstraints": [
                        hostname_spread,
                        {"maxSkew": 1, "topologyKey": "topology.kubernetes.io/zone",
                         "whenUnsatisfiable": "ScheduleAnyway",
                         "labelSelector": {"matchLabels": {"app": name}}},
                    ],
                    "containers": [{
                        "name": "marekvs",
                        "image": spec.image,
                        "ports": [
                            {"containerPort": 6379, "name": "resp"},
                            {"containerPort": 7373, "name": "mesh"},
                            {"containerPort": 7946, "name": "gossip", "protocol": "UDP"},
                            {"containerPort": 9121, "name": "metrics"},
                        ],
                        "env": env,
                        "volumeMounts": [{"name": "data", "mountPath": "/data"}],
                        "resources": {
                            "requests": {"cpu": cpu, "memory": memory},
                            "limits": {"memory": memory},
                        },
                        "lifecycle": {"preStop": {"httpGet": {"port": "metrics", "path": "/drain"}}},
                        // Startup gates liveness only. On `/alive`, a join that
                        // takes longer than the probe budget (a large
                        // bootstrap, a seed sync) is no longer restarted;
                        // readiness still holds traffic until it is done.
                        "startupProbe": {
                            "httpGet": {"port": "metrics", "path": "/alive"},
                            "failureThreshold": 180, "periodSeconds": 2,
                        },
                        "readinessProbe": {
                            "httpGet": {"port": "metrics", "path": "/ready"},
                            "periodSeconds": 2,
                        },
                        "livenessProbe": {
                            "httpGet": {"port": "metrics", "path": "/alive"},
                            "initialDelaySeconds": 10, "periodSeconds": 5,
                        },
                    }],
                },
            },
            "volumeClaimTemplates": [{
                "metadata": {"name": "data", "labels": labels(cr)},
                "spec": pvc_spec,
            }],
        },
    });
    let pod = &mut sts["spec"]["template"]["spec"];
    if let Some(secret) = spec
        .backup
        .as_ref()
        .and_then(|b| b.credentials_secret.as_ref())
    {
        pod["containers"][0]["envFrom"] = json!([{"secretRef": {"name": secret}}]);
    }
    if let Some(mut init) = seed_init {
        if let Some(from) = pod["containers"][0].get("envFrom").cloned() {
            init["envFrom"] = from;
        }
        pod["initContainers"] = json!([init]);
    }
    if let Some(sa) = &spec.service_account_name {
        pod["serviceAccountName"] = json!(sa);
    }
    if !spec.node_selector.is_empty() {
        pod["nodeSelector"] = json!(spec.node_selector);
    }
    if !spec.tolerations.is_empty() {
        pod["tolerations"] =
            serde_json::to_value(&spec.tolerations).expect("tolerations serialize");
    }
    serde_json::from_value(sts).expect("statefulset json is valid")
}

/// The `MAREKVS_BACKUP_*` environment for `spec.backup`. The destination gets
/// `/<namespace>/<name>` appended: every operator-managed cluster gossips under
/// the default cluster name, so without it two clusters sharing a bucket would
/// write `node-0` into the same prefix. (`TMPDIR` is left to the server, which
/// points it at `<data_dir>/tmp` and clears stale staging there.)
fn backup_env(b: &BackupSpec, ns: &str, name: &str) -> Vec<serde_json::Value> {
    let url = format!("{}/{ns}/{name}", b.destination.trim_end_matches('/'));
    let mut env = vec![json!({"name": "MAREKVS_BACKUP_URL", "value": url})];
    let mut push = |k: &str, v: String| env.push(json!({"name": k, "value": v}));
    if let Some(s3) = &b.s3 {
        if let Some(e) = &s3.endpoint {
            push("MAREKVS_BACKUP_S3_ENDPOINT", e.clone());
        }
        if let Some(r) = &s3.region {
            push("MAREKVS_BACKUP_S3_REGION", r.clone());
        }
        if let Some(p) = s3.path_style {
            push("MAREKVS_BACKUP_S3_PATH_STYLE", p.to_string());
        }
    }
    if let Some(v) = b.interval_seconds {
        push("MAREKVS_BACKUP_INTERVAL_SECS", v.max(0).to_string());
    }
    if let Some(v) = b.full_interval_seconds {
        push("MAREKVS_BACKUP_FULL_INTERVAL_SECS", v.max(1).to_string());
    }
    if let Some(v) = b.retain_generations {
        push("MAREKVS_BACKUP_RETAIN_GENERATIONS", v.max(0).to_string());
    }
    env
}

pub fn client_service(cr: &MarekvsCluster) -> Service {
    let name = cr.name_any();
    serde_json::from_value(json!({
        "apiVersion": "v1",
        "kind": "Service",
        "metadata": {
            "name": name,
            "namespace": cr.namespace().unwrap_or_default(),
            "labels": labels(cr),
            "ownerReferences": [owner_ref(cr)],
        },
        "spec": {
            "selector": {"app": name},
            "ports": [{"port": 6379, "targetPort": "resp", "name": "resp"}],
            "trafficDistribution": "PreferClose",
        },
    }))
    .expect("service json is valid")
}

pub fn headless_service(cr: &MarekvsCluster) -> Service {
    let name = cr.name_any();
    serde_json::from_value(json!({
        "apiVersion": "v1",
        "kind": "Service",
        "metadata": {
            "name": format!("{name}-headless"),
            "namespace": cr.namespace().unwrap_or_default(),
            "labels": labels(cr),
            "ownerReferences": [owner_ref(cr)],
        },
        "spec": {
            "clusterIP": "None",
            "publishNotReadyAddresses": true,
            "selector": {"app": name},
            "ports": [
                {"port": 7946, "name": "gossip", "protocol": "UDP"},
                {"port": 7373, "name": "mesh"},
                {"port": 9121, "name": "metrics"},
            ],
        },
    }))
    .expect("service json is valid")
}

pub fn pdb(cr: &MarekvsCluster) -> PodDisruptionBudget {
    let name = cr.name_any();
    serde_json::from_value(json!({
        "apiVersion": "policy/v1",
        "kind": "PodDisruptionBudget",
        "metadata": {
            "name": name,
            "namespace": cr.namespace().unwrap_or_default(),
            "labels": labels(cr),
            "ownerReferences": [owner_ref(cr)],
        },
        "spec": {
            "maxUnavailable": 1,
            "selector": {"matchLabels": {"app": name}},
        },
    }))
    .expect("pdb json is valid")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::MarekvsClusterSpec;

    fn cr() -> MarekvsCluster {
        let mut cr = MarekvsCluster::new(
            "demo",
            MarekvsClusterSpec {
                image: "marekvs:test".into(),
                nodes: 3,
                replication_factor: 2,
                storage: Default::default(),
                resources: Default::default(),
                autoscale: None,
                reclaim_pvcs: false,
                extra_env: Default::default(),
                node_selector: Default::default(),
                tolerations: Default::default(),
                hostname_spread_when_unsatisfiable: None,
                backup: None,
                restore: None,
                service_account_name: None,
            },
        );
        cr.metadata.namespace = Some("ns1".into());
        cr.metadata.uid = Some("uid-1".into());
        cr
    }

    fn env_of(sts: &StatefulSet) -> std::collections::BTreeMap<String, String> {
        sts.spec
            .as_ref()
            .unwrap()
            .template
            .spec
            .as_ref()
            .unwrap()
            .containers[0]
            .env
            .clone()
            .unwrap_or_default()
            .into_iter()
            .map(|e| (e.name, e.value.unwrap_or_default()))
            .collect()
    }

    #[test]
    fn statefulset_renders_no_backup_by_default() {
        let sts = statefulset(&cr(), 3, 0);
        let env = env_of(&sts);
        assert!(!env
            .keys()
            .any(|k| k.starts_with("MAREKVS_BACKUP") || k.starts_with("MAREKVS_RESTORE")));
        let pod = sts.spec.unwrap().template.spec.unwrap();
        assert!(pod.service_account_name.is_none());
        assert!(pod.containers[0].env_from.is_none());
    }

    #[test]
    fn statefulset_renders_backup_and_restore() {
        let mut c = cr();
        c.spec.backup = Some(BackupSpec {
            destination: "s3://bkt/base/".into(),
            s3: Some(crate::types::BackupS3Spec {
                endpoint: Some("http://minio:9000".into()),
                region: Some("eu-west-1".into()),
                path_style: Some(true),
            }),
            credentials_secret: Some("mkv-backup".into()),
            interval_seconds: Some(3600),
            full_interval_seconds: Some(86400),
            retain_generations: Some(3),
            seed: None,
        });
        c.spec.restore = Some(crate::types::RestoreSpec {
            from: "latest".into(),
            mode: "cluster".into(),
            id: "dr-1".into(),
            allow_expired_tombstones: Some(true),
        });
        c.spec.service_account_name = Some("mkv".into());
        let sts = statefulset(&c, 3, 0);
        let env = env_of(&sts);
        let get = |k: &str| env.get(k).map(String::as_str);
        assert_eq!(get("MAREKVS_BACKUP_URL"), Some("s3://bkt/base/ns1/demo"));
        assert_eq!(get("MAREKVS_BACKUP_S3_ENDPOINT"), Some("http://minio:9000"));
        assert_eq!(get("MAREKVS_BACKUP_S3_REGION"), Some("eu-west-1"));
        assert_eq!(get("MAREKVS_BACKUP_S3_PATH_STYLE"), Some("true"));
        assert_eq!(get("MAREKVS_BACKUP_INTERVAL_SECS"), Some("3600"));
        assert_eq!(get("MAREKVS_BACKUP_FULL_INTERVAL_SECS"), Some("86400"));
        assert_eq!(get("MAREKVS_BACKUP_RETAIN_GENERATIONS"), Some("3"));
        assert_eq!(get("MAREKVS_RESTORE_FROM"), Some("latest"));
        assert_eq!(get("MAREKVS_RESTORE_MODE"), Some("cluster"));
        assert_eq!(get("MAREKVS_RESTORE_ID"), Some("dr-1"));
        assert_eq!(
            get("MAREKVS_RESTORE_ALLOW_EXPIRED_TOMBSTONES"),
            Some("true")
        );
        let pod = sts.spec.unwrap().template.spec.unwrap();
        assert_eq!(pod.service_account_name.as_deref(), Some("mkv"));
        let from = pod.containers[0].env_from.clone().unwrap();
        assert_eq!(from[0].secret_ref.as_ref().unwrap().name, "mkv-backup");

        // A restore without a backup destination renders nothing.
        let mut c = cr();
        c.spec.restore = Some(crate::types::RestoreSpec {
            from: "latest".into(),
            mode: "cluster".into(),
            id: "dr-1".into(),
            allow_expired_tombstones: None,
        });
        assert!(!env_of(&statefulset(&c, 3, 0)).contains_key("MAREKVS_RESTORE_FROM"));
    }

    #[test]
    fn statefulset_renders_a_seed_init_container() {
        let mut c = cr();
        c.spec.backup = Some(BackupSpec {
            destination: "s3://bkt".into(),
            credentials_secret: Some("mkv-backup".into()),
            seed: Some(crate::types::SeedSpec {
                enabled: true,
                max_age_seconds: Some(3600),
                min_coverage_percent: Some(30),
                peer_wait_seconds: None,
            }),
            ..Default::default()
        });
        let sts = statefulset(&c, 3, 0);
        let pod = sts.spec.unwrap().template.spec.unwrap();
        let init = &pod.init_containers.as_ref().unwrap()[0];
        assert_eq!(init.name, "marekvs-seed");
        assert_eq!(init.image.as_deref(), Some("marekvs:test"));
        let env: std::collections::BTreeMap<String, String> = init
            .env
            .clone()
            .unwrap()
            .into_iter()
            .map(|e| (e.name, e.value.unwrap_or_default()))
            .collect();
        let get = |k: &str| env.get(k).map(String::as_str);
        assert_eq!(get("MAREKVS_RESTORE_MODE"), Some("seed"));
        assert_eq!(get("MAREKVS_RESTORE_FROM"), Some("latest"));
        assert_eq!(get("MAREKVS_RESTORE_ONLY"), Some("true"));
        assert_eq!(get("MAREKVS_SEED_MAX_AGE_SECS"), Some("3600"));
        assert_eq!(get("MAREKVS_SEED_MIN_COVERAGE_PCT"), Some("30"));
        assert_eq!(get("MAREKVS_BACKUP_URL"), Some("s3://bkt/ns1/demo"));
        assert_eq!(get("MAREKVS_DATA_DIR"), Some("/data"));
        assert_eq!(
            init.env_from.as_ref().unwrap()[0]
                .secret_ref
                .as_ref()
                .unwrap()
                .name,
            "mkv-backup"
        );
        // The server finds the seed through the marker the init container
        // leaves; it does not download again.
        let main: std::collections::BTreeMap<String, String> = pod.containers[0]
            .env
            .clone()
            .unwrap()
            .into_iter()
            .map(|e| (e.name, e.value.unwrap_or_default()))
            .collect();
        assert!(!main.contains_key("MAREKVS_RESTORE_FROM"));
        // A seed needs a live cluster: when every pod starts empty (a whole
        // cluster lost) none would ever finish. The server drops the seed
        // after a finite wait; the default operator wait is 10 minutes.
        assert_eq!(
            main.get("MAREKVS_SEED_PEER_WAIT_SECS").map(String::as_str),
            Some("600")
        );
        let mut c2 = c.clone();
        c2.spec
            .backup
            .as_mut()
            .unwrap()
            .seed
            .as_mut()
            .unwrap()
            .peer_wait_seconds = Some(30);
        let pod = statefulset(&c2, 3, 0).spec.unwrap().template.spec.unwrap();
        assert!(pod.containers[0].env.as_ref().unwrap().iter().any(|e| {
            e.name == "MAREKVS_SEED_PEER_WAIT_SECS" && e.value.as_deref() == Some("30")
        }));

        // Disabled, or overridden by a cluster restore: no init container.
        let mut off = c.clone();
        off.spec
            .backup
            .as_mut()
            .unwrap()
            .seed
            .as_mut()
            .unwrap()
            .enabled = false;
        let pod = statefulset(&off, 3, 0).spec.unwrap().template.spec.unwrap();
        assert!(pod.init_containers.is_none());
        let mut restoring = c.clone();
        restoring.spec.restore = Some(crate::types::RestoreSpec {
            from: "latest".into(),
            mode: "cluster".into(),
            id: "dr-1".into(),
            allow_expired_tombstones: None,
        });
        let pod = statefulset(&restoring, 3, 0)
            .spec
            .unwrap()
            .template
            .spec
            .unwrap();
        assert!(pod.init_containers.is_none());
    }

    #[test]
    fn startup_probe_does_not_restart_long_joins() {
        let pod = statefulset(&cr(), 3, 0)
            .spec
            .unwrap()
            .template
            .spec
            .unwrap();
        let c = &pod.containers[0];
        let path = |p: &Option<k8s_openapi::api::core::v1::Probe>| {
            p.as_ref()
                .unwrap()
                .http_get
                .as_ref()
                .unwrap()
                .path
                .clone()
                .unwrap()
        };
        assert_eq!(path(&c.startup_probe), "/alive");
        assert_eq!(path(&c.readiness_probe), "/ready");
    }

    #[test]
    fn statefulset_wires_identity_and_rf() {
        let sts = statefulset(&cr(), 3, 0);
        let spec = sts.spec.unwrap();
        assert_eq!(spec.replicas, Some(3));
        assert_eq!(spec.service_name.as_deref(), Some("demo-headless"));
        let env = spec.template.spec.unwrap().containers[0]
            .env
            .clone()
            .unwrap();
        let get = |n: &str| {
            env.iter()
                .find(|e| e.name == n)
                .and_then(|e| e.value.clone())
                .unwrap()
        };
        assert_eq!(get("MAREKVS_REPLICAS_N"), "2");
        assert_eq!(
            get("MAREKVS_SEEDS"),
            "demo-headless.ns1.svc.cluster.local:7946"
        );
    }

    #[test]
    fn children_carry_owner_refs() {
        for owners in [
            statefulset(&cr(), 3, 0).metadata.owner_references,
            client_service(&cr()).metadata.owner_references,
            headless_service(&cr()).metadata.owner_references,
            pdb(&cr()).metadata.owner_references,
        ] {
            let o = &owners.unwrap()[0];
            assert_eq!(o.kind, "MarekvsCluster");
            assert!(o.controller.unwrap());
        }
    }

    #[test]
    fn statefulset_omits_scheduling_when_unset() {
        let pod = statefulset(&cr(), 3, 0)
            .spec
            .unwrap()
            .template
            .spec
            .unwrap();
        assert!(pod.node_selector.is_none());
        assert!(pod.tolerations.is_none());
        let spread = pod.topology_spread_constraints.unwrap();
        assert_eq!(spread[0].when_unsatisfiable, "ScheduleAnyway");
        assert!(spread[0].node_taints_policy.is_none());
    }

    #[test]
    fn statefulset_carries_scheduling() {
        let mut cr = cr();
        cr.spec.node_selector = [("disk".to_string(), "nvme".to_string())].into();
        cr.spec.tolerations = vec![crate::types::Toleration {
            key: Some("dedicated".into()),
            operator: Some("Equal".into()),
            value: Some("caching".into()),
            effect: Some("NoSchedule".into()),
            ..Default::default()
        }];
        cr.spec.hostname_spread_when_unsatisfiable = Some("DoNotSchedule".into());

        let pod = statefulset(&cr, 3, 0).spec.unwrap().template.spec.unwrap();
        assert_eq!(pod.node_selector.unwrap()["disk"], "nvme");
        let tol = &pod.tolerations.unwrap()[0];
        assert_eq!(tol.key.as_deref(), Some("dedicated"));
        assert_eq!(tol.value.as_deref(), Some("caching"));
        assert_eq!(tol.effect.as_deref(), Some("NoSchedule"));
        let spread = pod.topology_spread_constraints.unwrap();
        assert_eq!(spread[0].topology_key, "kubernetes.io/hostname");
        assert_eq!(spread[0].when_unsatisfiable, "DoNotSchedule");
        assert_eq!(spread[0].node_taints_policy.as_deref(), Some("Honor"));
        // the zone spread stays soft
        assert_eq!(spread[1].when_unsatisfiable, "ScheduleAnyway");
    }

    /// `minAvailable = RF` lets a drain evict `N - RF` pods at once (5 nodes,
    /// RF=2: three), which can take every replica of some partition. One
    /// pod at a time keeps at least RF-1 copies of every partition alive
    /// and lets the cluster re-replicate between evictions.
    #[test]
    fn pdb_allows_one_voluntary_disruption() {
        use k8s_openapi::apimachinery::pkg::util::intstr::IntOrString;
        let p = pdb(&cr()).spec.unwrap();
        assert_eq!(p.max_unavailable, Some(IntOrString::Int(1)));
        assert_eq!(p.min_available, None);
    }

    /// Under OwnerReferencesPermissionEnforcement (OpenShift, hardened
    /// clusters) an ownerReference with `blockOwnerDeletion: true` needs
    /// `update` on `marekvsclusters/finalizers`, which rbac.yaml does not
    /// grant. kube's `controller_owner_ref` leaves it unset, so creation is
    /// admitted; this pins that coupling. If it ever flips, add the RBAC rule.
    #[test]
    fn owner_refs_do_not_need_finalizers_rbac() {
        let o = owner_ref(&cr());
        assert!(
            o.get("blockOwnerDeletion")
                .is_none_or(|v| v.is_null() || v == false),
            "blockOwnerDeletion set: grant update on marekvsclusters/finalizers in k8s/operator/rbac.yaml"
        );
    }
}
