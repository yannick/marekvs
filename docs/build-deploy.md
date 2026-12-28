---
title: Build & deploy
description: How the marekvs image is built — static musl binary, FROM scratch, multi-arch CI — plus the complete MAREKVS_* configuration reference.
---

marekvs builds to a single static binary and ships in a `FROM scratch`
container: no OS, no shell, no libc in the image — just the binary. This page
covers the build (workspace, static link, release profile, Dockerfile), the CI
image pipeline, and the full environment-variable reference.

marekvs is version **0.7.1** ([release notes](../releases/0.7.1/)). It is source-available under the Elastic License 2.0.

## Cargo workspace

The [root `Cargo.toml`](https://github.com/yannick/marekvs/blob/main/Cargo.toml)
is a workspace of eight crates — the pure core (`marekvs-core`), the RESP and
peer-wire codecs, the engine, cluster and replication crates, and the two
binaries `marekvs-server` and `marekvs-operator`. ondaDB is a `git` dependency,
overridden by a `[patch]` to a sibling `../ondadb` checkout when you have one
(the `just` recipes generate it).

The release profile is tuned for a small, fast binary:

```toml
[profile.release]
lto = "thin"
codegen-units = 1
panic = "abort"
strip = "symbols"

[profile.release.package."*"]
opt-level = 3
```

`panic = "abort"` drops the unwinding tables, `strip = "symbols"` removes the
symbol table, and thin LTO with `codegen-units = 1` trims dead code across the
whole graph — all of which shrink the shipped binary.

## Static binary

The image builds on `rust:1-alpine`, whose host target is musl, so
`cargo build --release` produces a **fully static** binary with no dynamic libc
— exactly what a `FROM scratch` runtime needs. The dependency tree is pure Rust
or vendored-static, so the static link is straightforward on both `amd64` and
`arm64`.

```note title="Allocator"
Design note [08-build-deploy.md](https://github.com/yannick/marekvs/blob/main/design/08-build-deploy.md)
calls for linking **mimalloc** as the `#[global_allocator]` to avoid musl's slow
multithreaded malloc. That swap is not wired into the workspace yet — the current
binary uses the default system (musl) allocator. Treat mimalloc as an intended
optimization, benchmarked in the performance notes, not as a shipped fact.
```

## Dockerfile — multi-stage, FROM scratch

The [`Dockerfile`](https://github.com/yannick/marekvs/blob/main/Dockerfile)
compiles once and copies both binaries into a scratch image:

```dockerfile
# ---- build stage ----------------------------------------------------------
FROM rust:1-alpine AS build
RUN apk add --no-cache musl-dev build-base ca-certificates
WORKDIR /src
COPY ondadb/ ondadb/
COPY marekvs/ marekvs/
WORKDIR /src/marekvs
RUN cargo build --release -p marekvs-server -p marekvs-operator \
 && cp target/release/marekvs-server /marekvs \
 && cp target/release/marekvs-operator /marekvs-operator

# ---- runtime stage --------------------------------------------------------
FROM scratch
COPY --from=build /marekvs /marekvs
COPY --from=build /marekvs-operator /marekvs-operator
COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt
EXPOSE 6379 7373 7946/udp 9121
ENTRYPOINT ["/marekvs"]
```

Notes on the shape:

- The **same image carries both binaries.** The default entrypoint is
  `/marekvs` (the server); operator Deployments set
  `command: ["/marekvs-operator"]`.
- **`FROM scratch`, not distroless.** distroless still ships a filesystem tree
  (tzdata, `/etc`); marekvs needs no tzdata (all times are UTC ms). The one
  file added is the Alpine CA bundle, which [backups](../backup/) need to reach
  `https://` object stores; the peer mesh itself is unencrypted. Expected image
  size after strip is **8–15 MiB** plus the binary's S3 client.
- **The `s3` cargo feature** (default-on in `marekvs-server`) carries that S3
  client (rust-s3, hyper, rustls). `cargo build -p marekvs-server
  --no-default-features` leaves it out; such a build accepts only `file://`
  backup destinations.
- **No `USER` is baked in.** Docker named volumes mount root-owned and scratch
  has no way to `chown`; Kubernetes sets `runAsUser` / `fsGroup` via
  `securityContext` instead (see [Kubernetes](../kubernetes/)).
- **Debugging** a scratch container uses ephemeral containers
  (`kubectl debug --image=busybox --target=marekvs`) — never bake tools into the
  production image.

The build context must be the **parent** directory (so the `../ondadb` path
dependency resolves); `just docker-build` stages a clean context for you.

## CI image pipeline

The [`docker` workflow](https://github.com/yannick/marekvs/blob/main/.github/workflows/docker.yml)
publishes to `ghcr.io/yannick/marekvs` on every push to `main` and on `v*` tags.

The multi-arch build deliberately **avoids QEMU** — an emulated musl Rust build
is far too slow. Instead each platform compiles on a **native runner**
(`ubuntu-24.04` for `amd64`, `ubuntu-24.04-arm` for `arm64`), pushes its image
**by digest**, and a `merge` job stitches the per-arch digests into manifest
lists. Each build job checks out both `marekvs` and `ondadb` side by side and
writes the same cargo `[patch]` the `Justfile` generates locally.

The production manifest list is tagged:

| Tag | Source | When |
|---|---|---|
| `latest` | raw | default branch (`main`) |
| `sha-<sha>` | `type=sha` | every build |
| `vX.Y.Z` | `type=semver` | on `v*` tags |
| `<branch>-<sha7>-<unix-ts>` | raw, Flux-sortable | default branch — the trailing timestamp makes tags numerically sortable for Flux image automation |

A **separate `:debug` image** is built from
[`Dockerfile.debug`](https://github.com/yannick/marekvs/blob/main/Dockerfile.debug)
in the same run: the *identical* build stage over a small `alpine:3.20` userland
with `iptables` (grudge partitions), `tc`/`iproute2` (netem packet faults) and
GNU `coreutils` (clock faults). It exists **only for the chaos harness**
(`CHAOS_DEBUG=1`, run with `NET_ADMIN`/`SYS_TIME`) and must never run in
production. Its tags mirror the production set with a `debug` prefix
(`debug`, `debug-sha-<sha>`, `debug-<version>`, `debug-<branch>-<sha7>-<ts>`).

```tip
For Flux image automation, filter on the sortable tag and extract the trailing
timestamp — see the `ImagePolicy` example in
[`k8s/README.md`](https://github.com/yannick/marekvs/blob/main/k8s/README.md).
```

## Configuration

A node is configured entirely through environment variables (12-factor,
Kubernetes-friendly). Every variable read by `marekvs-server`, with its real
default:

| Variable | Default | Meaning |
|---|---|---|
| `MAREKVS_DATA_DIR` | `.data/n0` | Data directory (mount a PVC/volume for durability). The ondaDB database lives in its `db/` subdirectory — see below. |
| `MAREKVS_NODE_ID` | hostname ordinal, else `0` | Stable `u16` node id. Unset in a StatefulSet — parsed from the pod hostname (`marekvs-3` → `3`). |
| `MAREKVS_RESP_ADDR` | `0.0.0.0:6379` | Redis client (RESP2/RESP3) listener. |
| `MAREKVS_MESH_ADDR` | `0.0.0.0:7373` | Peer replication-mesh listener. |
| `MAREKVS_GOSSIP_ADDR` | `0.0.0.0:7946` | chitchat gossip (UDP) listener. |
| `MAREKVS_METRICS_ADDR` | `0.0.0.0:9121` | Health-probe + Prometheus-metrics listener. |
| `MAREKVS_ADVERTISE_IP` | `127.0.0.1` | IP or hostname peers should dial; `auto` self-detects the primary-interface IP. |
| `MAREKVS_SEEDS` | *(empty)* | Comma-separated gossip seeds, `host:7946`. One DNS name suffices — chitchat re-resolves it. Empty + `REPLICAS_N=1` = standalone. |
| `MAREKVS_REPLICAS_N` | `3` | Home replicas per partition. `1` for a single node. |
| `MAREKVS_CLUSTER_SECRET` | *(empty — mesh open)* | Shared secret for mesh peer authentication; must be identical on every node. When set, every mesh connection runs a mutual HMAC-SHA256 challenge-response and unauthenticated peers are dropped. Enabling it is **not** rolling-safe — see [Securing the mesh](../replication/#securing-the-mesh). |
| `MAREKVS_BOOTSTRAP_MAX_STREAMS` | `8` | Partition streams (and seed-sync serves) a donor runs concurrently; further requests queue. Each is paced by `MAREKVS_BOOTSTRAP_RATE_MB` (64 MiB/s). |
| `MAREKVS_REPAIR_DELAY_MS` | `30000` | How long a node waits before repairing partitions it gained because an owner dropped out of placement (crash, restart, exit after a drain); `0` repairs at once. See [crash handling](../membership/#crash-handling). |
| `MAREKVS_REPAIR_DELAY_JITTER_MS` | `10000` | Upper bound of the uniform per-partition jitter added to the repair delay. |
| `MAREKVS_TTL_SKEW_GRACE_MS` | `5000` | How long past a TTL deadline the expiry sweep waits before writing the expiry tombstone (reads expire at the deadline). Keep it uniform and above inter-node clock skew. See [TTL convergence](../consistency/#ttl-convergence). |
| `MAREKVS_REPL_LINGER_US` | `2000` | After a write, how long the replication sender waits for a batch to fill (a full batch is sent at once); `0` = send on every write. |
| `MAREKVS_REQUIREPASS` | *(empty — auth off)* | `AUTH` password. Live-settable via `CONFIG SET requirepass`. |
| `MAREKVS_SHARDS` | auto (`available_parallelism`) | Shard-thread count; defaults to the number of CPU cores. |
| `MAREKVS_SCRIPT_TIME_LIMIT_MS` | `20` | `EVAL`/`EVALSHA` wall-clock budget in ms. Live-settable via `CONFIG SET lua-time-limit`. |
| `MAREKVS_CLUSTER_REDIRECTS` | `on` | `off` stops `MOVED` redirects for every connection; then every node serves every key to every client. Redirects only ever go to connections that identified as Redis Cluster clients — see [Cluster protocol](../cluster-protocol/#moved-redirects). Live-settable via `CONFIG SET cluster-redirects`. |
| `MAREKVS_CLUSTER_REDIRECT_SETTLE_MS` | `5000` | How long the membership view must be unchanged before this node sends `MOVED` again, so views that briefly disagree do not bounce clients between nodes. |
| `MAREKVS_REPLICAOF` | *(unset)* | `host:port` of an upstream Redis to replicate from at boot (the `REPLICAOF` live-migration path). |
| `MAREKVS_PG_CONFIG` | *(unset)* | Path of the TOML file with the [PostgreSQL sources](../postgresql/) to replicate from; the same on every node. A mistake in it stops the start. |
| `MAREKVS_MAXCLIENTS` | `10000` | Redis `maxclients`. Connections beyond it get `-ERR max number of clients reached` and are closed. |
| `MAREKVS_CLIENT_QUERY_BUFFER_LIMIT` | `1073741824` (1 GiB) | Redis `client-query-buffer-limit`, in bytes: a connection whose unparsed request exceeds it is sent a protocol error and closed. Inline commands and `*N`/`$N` header lines are separately capped at 64 KiB, and before `AUTH` (when `MAREKVS_REQUIREPASS` is set) requests are limited to 10 arguments and 16 KiB per argument, as in Redis. |
| `MAREKVS_PROTO_MAX_BULK_LEN` | `536870912` (512 MiB) | Redis `proto-max-bulk-len`, in bytes: largest single argument a client may send. |
| `MAREKVS_PUBSUB_OUTPUT_BUFFER_LIMIT` | `33554432` (32 MiB) | Redis `client-output-buffer-limit pubsub` hard limit, in bytes: a subscriber with more undelivered messages than this is disconnected. Publishers never block on a slow subscriber. |
| `MAREKVS_REPL_TIMEOUT_SECS` | `60` | Redis `repl-timeout`: connect/read/write timeout toward an upstream Redis master (`REPLICAOF`), and the longest the live stream may stay silent before the link is dropped and re-established. |
| `MAREKVS_ADMIN_TOKEN` | *(unset — open)* | When set, `/drain` and `/undrain` on the metrics port require `Authorization: Bearer <token>`. Kubernetes `httpGet` hooks (the operator's preStop) cannot send that header unless the manifest adds `httpHeaders`, so enable it only where the hook is configured accordingly. |
| `MAREKVS_BACKUP_URL` | *(unset — backups off)* | Backup destination, `s3://bucket[/prefix]` or `file:///abs/path`. The other `MAREKVS_BACKUP_*` and `MAREKVS_RESTORE_*` variables are listed on [Backup & restore](../backup/). |

```note
A few settings are **live-reconfigurable** at runtime via `CONFIG SET`, without
a restart: `requirepass`, `lua-time-limit` (alias `busy-reply-threshold`,
backing `MAREKVS_SCRIPT_TIME_LIMIT_MS`), `loglevel` (which reloads the
`RUST_LOG` filter), and `cluster-redirects` (backing
`MAREKVS_CLUSTER_REDIRECTS`). The environment values are re-applied on the next restart.
```

```note title="Data directory layout (0.3.5)"
The ondaDB database lives in `$MAREKVS_DATA_DIR/db`, one level below the
directory the volume is mounted at. ondaDB's format upgrades rebuild a database
next to it and swap it in by renaming the directory, which cannot work on a
mount point. On its first start, 0.3.5 moves a flat (≤ 0.3.4) data directory
into `db/` by same-filesystem renames — nothing is copied, and a crash mid-move
is finished by the next start. It refuses to move a database another process
has open, and refuses a directory holding both layouts. **Rolling back** to
≤ 0.3.4 after that first start requires moving the contents of `db/` back up
one level first; an older binary would otherwise start with an empty database.
```

```note title="On-disk format upgrade (ondaDB 0.23)"
marekvs ≤ 0.3.6 ran ondaDB 0.9. From 0.4.0 it runs ondaDB 0.23,
whose on-disk format (yoloDB format epoch 1) a 0.9 binary cannot read. On its
first start over an older data directory the node **rebuilds the database**
into `$MAREKVS_DATA_DIR/.db.yolo-upgrade-<nonce>`, verifies it against the
original, swaps it in by rename, and keeps the original as
`$MAREKVS_DATA_DIR/.db.pre-yolo-<nonce>`. A crash at any point is finished or
rolled back by the next start, and the original is never written to.

- **Free space:** the rebuild needs about the database's size again on the
  same volume, and the kept backup holds that space until you delete it. Too
  little space fails the start before anything is written.
- **Time:** every byte is read and rewritten, then read again by the default
  verify. The node does not serve until it is done, so upgrade one node at a
  time and allow for it in startup probes.
- **Rollback:** stop the node, move `db/` aside, rename `.db.pre-yolo-<nonce>`
  back to `db`, start the old binary. Writes made after the upgrade are not in
  the backup; the node gets them back from its peers.
- **Knobs:** `MAREKVS_FORMAT_UPGRADE=forbid` refuses to start over an old
  database, `MAREKVS_FORMAT_UPGRADE_VERIFY=counts` skips the entry-by-entry
  compare, `MAREKVS_FORMAT_UPGRADE_KEEP_BACKUP=0` deletes the backup once the
  upgraded database has opened.
- **Deadline:** ondaDB 0.28 removes the 0.9 readers. Every data directory,
  including nodes that were offline and archived volumes, must have been
  started once on a marekvs built on ondaDB 0.10–0.27 before marekvs moves
  past that. An upgraded `db/MANIFEST` starts with `YOLODBMF`, an old one with
  `FMVW`.
- **Keys deleted before the upgrade** that ondaDB 0.9 had already brought back
  (a tombstone dropped by a racing compaction) stay back; the upgrade stops
  new ones.
```

```note title="Licensing"
marekvs is **Copyright © 2026 Yannick Koechlin** and source-available under the
**Elastic License 2.0** (ELv2), in `LICENSE` at the repo root. You may use,
modify and redistribute it, but not offer it to third parties as a hosted or
managed service. ELv2 has no crates.io SPDX id, so `Cargo.toml` uses
`license-file = "LICENSE"`.
```

## Where to go next

- Get a node running from these images in one command: [Quickstart](../quickstart/).
- Deploy the image on Kubernetes: [Kubernetes](../kubernetes/) and the
  [operator](../operator/).
