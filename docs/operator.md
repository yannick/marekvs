---
title: Operator
description: The marekvs-operator and the MarekvsCluster CRD — reconcile loop, safe one-at-a-time scaling, autoscaling on ops/s and disk fill, and kubectl scale.
---

marekvs ships a Kubernetes operator (`crates/marekvs-operator`, manifests in
[`k8s/operator/`](https://github.com/yannick/marekvs/tree/main/k8s/operator))
that manages clusters through a single custom resource. It reconciles the
Services, PodDisruptionBudget and StatefulSet you would otherwise write by hand
(see [Kubernetes](../kubernetes/)), and — crucially — it encodes the scale-down
runbook that plain YAML cannot express.

## Why an operator at all

marekvs needs *less* from an operator than most stateful systems: gossip
membership, HRW placement and Merkle anti-entropy already self-manage the data
plane, and a bare StatefulSet works. What cannot be expressed in YAML is the
**scale-down runbook**:

> scale down one node at a time, never below `RF + 1`, and only while
> `marekvs_cluster_underreplicated_partitions == 0`.

A human can follow that; an HPA cannot. The operator turns the runbook into a
reconcile loop — which is also the precondition for safe autoscaling, since an
autoscaler is only safe if every step it takes passes those same guards.

## The `MarekvsCluster` CRD

One custom resource describes one cluster. Group/version is
`marekvs.io/v1alpha1`, kind `MarekvsCluster`, short name `mkv`, namespaced. The
CRD YAML is generated from the Rust types (`marekvs-operator crd`, or
`just operator-crd`), and a unit test fails when the checked-in
`k8s/operator/crd.yaml` no longer matches them, so the schema cannot drift
from the controller.

Here is the shipped example ([`k8s/operator/example-cluster.yaml`](https://github.com/yannick/marekvs/blob/main/k8s/operator/example-cluster.yaml))
— an autoscaling cluster sized between 3 and 8 nodes at ~5000 commands/sec per
node, with every data volume kept under 75 % full:

```yaml
apiVersion: marekvs.io/v1alpha1
kind: MarekvsCluster
metadata:
  name: demo
spec:
  image: ghcr.io/yannick/marekvs:latest
  replicationFactor: 2
  storage:
    size: 10Gi
    # className: local-nvme
  resources:
    cpu: "1"
    memory: 1Gi
  autoscale:
    minNodes: 3
    maxNodes: 8
    targetOpsPerNode: 5000
    scaleDownStabilizationSeconds: 300
    scaleUpCooldownSeconds: 60
    targetDiskUsedPercent: 75
    diskScaleUpCooldownSeconds: 1800
  # Keep volumes of scaled-away nodes (default). Set true to have the
  # operator delete them once the cluster is fully replicated again.
  reclaimPvcs: false
  extraEnv:
    RUST_LOG: info
```

The fields, and how the controller reads them:

| Field | Default | Meaning |
|---|---|---|
| `image` | *(required)* | Container image for the marekvs nodes. |
| `nodes` | `3` | Fixed node count, and the field [`kubectl scale`](#kubectl-scale-and-the-scale-subresource) sets. With `autoscale` set, only the initial size (clamped to `[minNodes, maxNodes]`); the controller then owns the count and the apiserver rejects changes to `nodes`. |
| `replicationFactor` | `2` | `MAREKVS_REPLICAS_N`. The controller never shrinks below `replicationFactor + 1`. |
| `storage.size` / `storage.className` | `10Gi` / cluster default | PVC size and StorageClass per node. |
| `resources.cpu` / `resources.memory` | — | CPU is a **request only** (no limit — throttling hurts tail latency); memory is used as **both request and limit** (no burst-OOM). |
| `autoscale` | *(unset)* | Omit for a fixed-size cluster; set to size the cluster on command rate and, with `targetDiskUsedPercent`, disk fill ([below](#autoscaling)). |
| `reclaimPvcs` | `false` | Delete PVCs of scaled-away ordinals once fully replicated again. Default keeps them so a later scale-up resumes from existing data. |
| `extraEnv` | `{}` | Extra environment for the marekvs container (e.g. `RUST_LOG`). |
| `backup` | *(unset)* | Online per-node backups ([Backup & restore](../backup/)): `destination` (`s3://...` or `file://...`; the operator appends `/<namespace>/<name>`), `s3.endpoint` / `s3.region` / `s3.pathStyle`, `credentialsSecret` (exposed to the pods via `envFrom`; keys `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`), `intervalSeconds`, `fullIntervalSeconds`, `retainGenerations`. |
| `backup.seed` | *(unset)* | Seed mode ([Seeding a node](../backup/#seeding-a-node-from-a-backup)): `enabled`, `maxAgeSeconds`, `minCoveragePercent`, `peerWaitSeconds` (default 600: a pod that sees no `Active` member this long drops its seed and joins empty, so a cluster whose pods all start empty comes up instead of hanging; recover such a cluster with `restore`). A pod that starts on an empty volume downloads the best-covering backup in a `marekvs-seed` init container (no probes during the download), then verifies it against its live peers before it serves. A pod whose volume holds data is unaffected. Ignored while `restore` is set. |
| `restore` | *(unset)* | Whole-cluster recovery: `from` (`latest` or a generation), `mode` (`cluster`, required), `id` (required, names the recovery) and `allowExpiredTombstones`. Pods that start on an empty volume restore from `backup.destination` first; each node does so once per `id`, so a pod replaced later or a node added by a scale-up starts empty and bootstraps from its peers (or seeds, with `backup.seed`). Remove it once the recovery is done. Needs `backup`. |
| `serviceAccountName` | *(unset)* | ServiceAccount for the pods, e.g. one annotated for web-identity object-store credentials. |

The startup probe is `/alive` (the process is up); readiness stays on
`/ready`. A long join, streamed or seeded, therefore holds the pod unready
instead of being restarted by the startup budget.

To **replace a node** with `backup.seed.enabled`: delete the pod and its PVC;
the new pod seeds from its own (or the best) backup. To **scale up**, raise
`nodes`; each new pod seeds when a backup covers at least
`minCoveragePercent` of its partitions and streams otherwise. Neither works
without a live cluster: for a whole-cluster recovery use `restore`.

The operator only renders `backup` and `restore` into the pod template; the
nodes schedule their own backups, so the operator needs neither a RESP client
nor the object-store credentials. A change to either field is a pod-template
change and rolls through the health-gated rollout. The status gains
`lastBackupTime` (the oldest last successful backup across the pods) and a
`BackupHealthy` condition, false when a pod has never completed a backup or
when the oldest one is more than three intervals old.

Apply it and watch the printer columns fed by `.status`:

```sh
just operator-apply                               # CRD + RBAC + controller
kubectl apply -f k8s/operator/example-cluster.yaml
kubectl get mkv
# NAME   DESIRED  READY  UNDERREP  OPS/S    DISK%  PHASE
# demo   3        3      0         4231.0   41.7   Healthy
```

`phase` is one of `Reconciling`, `Healthy`, `ScalingUp`, `ScalingDown`,
`Updating`, or `Blocked`. `DISK%` is `status.diskUsedPercent`, the fullest
node's data volume (used over size). The status also carries `currentNodes`
(the StatefulSet's replicas) and `selector` (`app=<name>`), which back the
[scale subresource](#kubectl-scale-and-the-scale-subresource).

## The reconcile loop

The controller reconciles on every CR or StatefulSet change and every 30 s
([`main.rs`](https://github.com/yannick/marekvs/blob/main/crates/marekvs-operator/src/main.rs)):

1. **Apply children.** Server-side apply (field manager `marekvs-operator`) of
   the headless + client Services, the PDB (`maxUnavailable: 1`),
   and the StatefulSet. All children carry owner references — deleting the CR
   garbage-collects everything **except** PVCs, so data outlives the API object
   on purpose.
2. **Observe.** Read the StatefulSet's `replicas` / `readyReplicas`, then scrape
   every pod's `:9121/metrics` over plain HTTP against the pod IP (the same
   endpoint the probes use — no TLS, no client library). It sums
   `marekvs_commands_total` across pods for the ops counter and takes the
   **worst** (max) per-node `marekvs_cluster_underreplicated_partitions` — each
   node computes its own view, and the conservative merge is the maximum. The
   value only counts when **every** expected pod answered: if fewer pods were
   scraped than exist (or fewer pods exist than `replicas`), the reading is
   "unknown" and all safety gates stay closed. It also reads each pod's
   `marekvs_cluster_members` (gossip view size), `marekvs_disk_total_bytes`
   and `marekvs_disk_avail_bytes` (the data volume; same every-pod rule), and
   the StatefulSet status.
3. **Decide the target.** `spec.nodes` (fixed) or the autoscaler (below). Either
   way the floor is `replicationFactor + 1`.
4. **Step toward the target** — the safety stepper (`scale.rs::next_replicas`,
   unit-tested):
   - target **>** current → jump straight there (adding nodes never removes data
     copies; `podManagementPolicy: Parallel` boots them concurrently);
   - target **<** current → **one** ordinal per step, and only if
     `underreplicated == 0` **and** every pod is ready **and** metrics were
     scraped from every pod **and** the StatefulSet has converged on its spec
     (`observedGeneration` caught up, `status.replicas == spec.replicas`, no
     template rollout pending) **and** every peer's membership view already
     excludes the previously removed node (`marekvs_cluster_members ==
     replicas` everywhere) **and** the remaining nodes' disks have room for
     the data they inherit (the [disk guard](#the-disk-guard)) **and** at least
     60 s passed since the last scale step (`status.lastScaleEpoch`). Patching `replicas` triggers an immediate
     reconcile in which readiness and the gauge still describe the old state;
     these gates stop it from stepping down again before the first step took
     effect (with `podManagementPolicy: Parallel` two pods would otherwise
     terminate together). Otherwise the CR reports `phase: Blocked` with the
     reason, and the next reconcile retries.
5. **Reclaim PVCs** (only when `reclaimPvcs: true`): once the cluster is at
   target, fully ready, StatefulSet-converged, fully scraped, fully replicated,
   every peer's view excludes the retired node, **and** 5 minutes have passed
   since the last scale step, PVCs of ordinals `≥ replicas` are deleted
   (the gauge shows ownership, not finished data copying; the grace covers the
   gap). Default keeps them.
6. **Publish status** and requeue.

## Safe scaling

The stepper is a pure function — no Kubernetes types, fully unit-tested — that
answers a single question: *what may the StatefulSet be set to right now?* Its
logic is exactly the runbook:

```rust
pub fn next_replicas(target: i32, obs: &Observed) -> Step {
    match target.cmp(&obs.current) {
        Equal   => Step::Hold,
        Greater => Step::Set(target),              // up in one jump
        Less    => match step_down_blocker(obs) {
            Some(why) => Step::Blocked(why),   // NoMetrics, Underreplicated,
                                               // NotAllReady, DiskFull, ...
            None      => Step::Set(obs.current - 1), // one node only
        },
    }
}
```

So a scale-down proceeds one ordinal at a time and stalls — visibly, as
`phase: Blocked` with a reason — whenever the cluster is not provably safe:
metrics unreachable, some partition under-replicated, a pod not yet ready, or
the remaining disks too full. It never drops below `replicationFactor + 1`,
because the target itself is clamped to that floor before the stepper ever
sees it.

### The disk guard

Data per node grows as nodes leave: every partition keeps its
`replicationFactor` copies, and HRW spreads them over fewer volumes. So before
**each** single step, not once for the target, the stepper projects the used
fraction of the `current - 1` nodes that would remain and refuses the step
(`Blocked: ... nodes would be at N% disk used`) when the projection reaches the
ceiling:

```text
used_i       = marekvs_disk_total_bytes - marekvs_disk_avail_bytes   (pod i)
mean(m)      = Σ used_i / max(m, RF) / min_i(total_i)
fullest(m)   = max_i(used_i / total_i) × max(n, RF) / max(m, RF)
projected(m) = max(mean(m), fullest(m))
```

`Σ used_i` already holds every replica, so the replication factor only matters
below `RF` nodes, where every node holds every partition. The fullest-node term
keeps today's imbalance (HRW variance, or a node still holding partitions it
gave up) instead of assuming a perfect spread. The ceiling is
`autoscale.targetDiskUsedPercent` when set; otherwise it is the nodes'
write-stop mark (`MAREKVS_DISK_HIGH_WATER_PCT` from `extraEnv`, default 90),
because a step that makes the survivors refuse writes is never wanted,
whoever lowered the count. With `targetDiskUsedPercent` set, a scale-down
also blocks when any pod did not report both disk gauges; without it, a
missing reading leaves the decision to the other gates.

## Autoscaling

With `spec.autoscale` set, the target node count is the larger of two
signals: the cluster-wide command rate and, with `targetDiskUsedPercent`, the
disk fill. Either signal can grow the cluster, and a node goes only when both
agree it may.

| Field | Default | Meaning |
|---|---|---|
| `minNodes` | *(required)* | Floor; clamped up to `replicationFactor + 1`. |
| `maxNodes` | *(required)* | Ceiling. |
| `targetOpsPerNode` | *(required)* | Sustained commands/sec one node should carry. |
| `scaleUpCooldownSeconds` | `60` | Minimum gap between a scale step and an ops-driven scale-up. |
| `scaleDownStabilizationSeconds` | `300` | Minimum gap between a scale step and the next scale-down. |
| `targetDiskUsedPercent` | *(unset)* | 1–99. Keep each node's data volume under this percentage full. Unset: command rate only. |
| `diskScaleUpCooldownSeconds` | `1800` | Minimum gap between a scale step and a disk-driven scale-up. |

### Command rate

The rate is computed operator-side from two consecutive `marekvs_commands_total`
samples. The sample state (`lastOpsTotal`, `lastSampleEpoch`) lives in the CR
**status**, so an operator restart loses at most one interval and never
mis-computes a rate; a counter reset (pod restart makes the sum drop) discards
the sample and re-baselines rather than reporting a bogus negative rate.

The sizing decision (`scale.rs::autoscale_target`, unit-tested):

```text
ideal = ceil(total_ops_per_sec / targetOpsPerNode)
floor = max(minNodes, replicationFactor + 1)
ceil  = maxNodes
```

- **Up:** whenever `ideal > current` and `scaleUpCooldownSeconds` has passed
  since the last scale — undersized clusters hurt immediately, so the jump goes
  straight to `ideal`.
- **Down:** at most one node per `scaleDownStabilizationSeconds` window, and only
  when the load would stay **< 60 % of target after the removal** — the
  hysteresis band that stops the cluster flapping around the threshold. The
  safety stepper then still gates the actual removal on full replication.
- **No signal** (bootstrap, scrape failure): hold position. Autoscaling degrades
  to "do nothing", never to "guess".

Worked example — `targetOpsPerNode: 5000`, 3 nodes: load rises to 22 k ops/s →
`ideal = 5`, cluster scales 3→5 in one step. Load falls to 6 k → `ideal = 2`,
floor = 3; `6000 / 4 = 1500 < 3000` (the 60 % band) → 5→4 after the
stabilization window, then 4→3 after another window, each step waiting for
`underreplicated == 0`.

### Disk fill

With `targetDiskUsedPercent` set, the operator reads each pod's
`marekvs_disk_total_bytes` and `marekvs_disk_avail_bytes` (the statvfs of the
filesystem holding the data directory, the same figures the node's own
write-stop uses) and uses the projections from [the disk guard](#the-disk-guard)
with `target = targetDiskUsedPercent / 100`:

- **Up:** to `ideal = ceil(Σ used_i / (target × min_i(total_i)))`, the fewest
  nodes at which the data, spread evenly, sits at or under the target, once
  `diskScaleUpCooldownSeconds` has passed since the last scale step.
- **Down:** the disk never asks for a removal by itself. It permits the one the
  command rate wants only when `projected(current - 1) < 0.9 × target` (the
  10 % band keeps a removal from landing right at the target), and the stepper
  checks `projected(current - 1) < target` again before the step.
- **No complete reading** (a pod did not answer or lacks a gauge): hold. Ops can
  still grow the cluster; nothing shrinks it.

Sizing up uses the mean, not the fullest node, and waits longer than an
ops-driven scale-up, because disk use lags a scale-out. The old nodes keep
the partitions they gave up until the cold purge drops them (15 minutes by
default, see [Disk reclaim](../disk-reclaim/)), and the space only returns
once reclaim has excised or compacted it. Sized from the fullest node, or
again a minute later, the stale bytes would add nodes again and again; the
mean counts them only once, and the cooldown gives the purge and reclaim time
to run before the next disk reading counts. On stores where excise frees little
(below roughly 64 GiB per node), set `MAREKVS_RECLAIM_MODE=compact` in
`extraEnv`, or the old nodes stay full and the next disk reading after the
cooldown overestimates the data.

Worked example — `targetDiskUsedPercent: 75`, `replicationFactor: 2`, 3 nodes
with 100 GiB volumes at 82 % each: `Σ used = 246 GiB`, `ideal = ceil(246 / 75)
= 4`, so the cluster grows 3→4 (spread evenly: 61.5 % each). Later the command
rate wants 4→3: `projected(3) = 82 %`, over `0.9 × 75 % = 67.5 %`, so the
cluster stays at 4.

"Used" is the whole filesystem: the operator assumes the volume holds only
the node's data directory, as the PVCs it creates do. It counts space
reserved for root as used, like the node's write-stop does. Keep
`targetDiskUsedPercent` below `MAREKVS_DISK_HIGH_WATER_PCT` (default 90) so
the cluster grows before nodes refuse writes.

Without `spec.autoscale` the operator manages a fixed `spec.nodes` — you still
get the safe stepping, the disk guard, PVC handling, and status reporting.

## `kubectl scale` and the scale subresource

The CRD exposes the scale subresource, so the usual tools work on a
`MarekvsCluster`:

| Scale field | CR field |
|---|---|
| `spec.replicas` | `spec.nodes` |
| `status.replicas` | `status.currentNodes` (the StatefulSet's replicas) |
| `status.selector` | `status.selector` (`app=<name>`) |

```sh
kubectl scale mkv/demo --replicas=5
kubectl get --raw /apis/marekvs.io/v1alpha1/namespaces/default/marekvsclusters/demo/scale
```

`kubectl scale` only writes `spec.nodes`; the controller then steps toward it
like it does for any edit: up in one jump, down one node at a time behind every
gate of the stepper, including the disk guard. An HPA (or KEDA) can target
the resource the same way, with the same guarantees.

Two admission rules (CEL `x-kubernetes-validations` on `spec`, enforced by the
apiserver) keep the subresource honest instead of letting it report success
for a count that will never happen:

- **While `spec.autoscale` is set, `spec.nodes` cannot change.** The built-in
  autoscaler owns the count, and a second writer would be silently overridden
  at the next reconcile. `kubectl scale` fails with *"spec.nodes cannot be
  changed while spec.autoscale is set: the autoscaler owns the node count"*;
  an HPA pointed at such a cluster reports a failed rescale. Change
  `minNodes`/`maxNodes` instead, or remove `spec.autoscale` (in the same update
  as a new `nodes`, if you like) to size by hand or hand the cluster to an HPA.
- **A changed `spec.nodes` must be at least `replicationFactor + 1`.** The
  controller would clamp a lower count anyway; rejecting it tells you so. The
  rule only fires when `nodes` changes, so an existing object below the floor
  stays editable.

Both are transition rules, so they never block creating an object.

## Failure modes

The controller is designed to fail safe: the data plane never depends on it, and
every uncertain situation blocks a scale-down rather than risking data.

| Failure | Behavior |
|---|---|
| Metrics unreachable, or only some pods answered | Scale-downs, rollout steps and PVC reclaim blocked (`Blocked: metrics incomplete`); scale-ups and fixed-size reconciliation unaffected. |
| A pod without disk gauges (statvfs failed) | With `targetDiskUsedPercent`: no disk-driven scaling and scale-downs blocked (`Blocked: disk usage incomplete`). Without it: the disk guard is skipped; the other gates still apply. |
| Remaining disks would be too full | That scale-down step blocked (`Blocked: ... nodes would be at N% disk used`) until disk use falls or the target changes. |
| Operator down | Nothing scales; the data plane is untouched. |
| Operator restarts mid-scale-down | State lives in the CR status + the cluster, not in memory; it re-observes and continues. |
| Pod restart during sampling | Counter sum drops → sample discarded, re-baselined. |
| CR deleted | Children GC'd via owner refs; PVCs survive. Recreate the CR with the same name to re-adopt the data. |
| Two operators running | Only the Lease holder reconciles (see Leader election). |

## RBAC

The operator runs under a dedicated ServiceAccount with a cluster-scoped watch
and namespaced children ([`rbac.yaml`](https://github.com/yannick/marekvs/blob/main/k8s/operator/rbac.yaml)):

- `marekvsclusters` + `marekvsclusters/status` — `get`, `list`, `watch`,
  `patch`, `update`.
- `statefulsets`, `services`, `poddisruptionbudgets` — `get`, `list`, `watch`,
  `create`, `patch`.
- `pods` — `get`, `list`, `watch` (the metrics scrape needs pod IPs).
- `persistentvolumeclaims` — `get`, `list`, `delete` (PVC reclaim).

No secrets, no `exec`, no node access.

## Leader election

Replicas elect a leader through a `coordination.k8s.io` Lease
(`marekvs-operator-leader`); only the holder runs the controller, and a process
that loses or cannot renew the lease exits and restarts as a follower. A
follower considers the lease stale only after it has seen the holder's
`renewTime` unchanged for a full lease duration on its **own** monotonic clock,
so clock skew between nodes cannot make it steal a live lease. A fresh process
therefore waits one lease duration (15 s) before taking over from a dead leader.

Image changes are rolled out pod by pod through `rollingUpdate.partition`,
advancing only while every partition is fully replicated and every pod is
ready.

## Where to go next

- The hand-run equivalent, and the manifests the operator generates:
  [Kubernetes](../kubernetes/).
- Every environment variable the container reads: [Build & deploy](../build-deploy/#configuration).
