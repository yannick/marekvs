<p align="center">
  <a href="https://marekvs.com">
    <picture>
      <source media="(prefers-color-scheme: dark)" srcset="crates/docsgen/theme/brand/marekvs-logo-dark.svg">
      <img src="crates/docsgen/theme/brand/marekvs-logo.svg" alt="marekvs" width="420">
    </picture>
  </a>
</p>

<p align="center">
  <b>A distributed, Redis-compatible key-value database.</b><br>
  AP by design · coordination-free · disk-native · Kubernetes-native
</p>

<p align="center">
  <a href="https://github.com/yannick/marekvs/actions/workflows/docker.yml"><img src="https://github.com/yannick/marekvs/actions/workflows/docker.yml/badge.svg" alt="CI"></a>
  <a href="https://github.com/yannick/marekvs/actions/workflows/pages.yml"><img src="https://github.com/yannick/marekvs/actions/workflows/pages.yml/badge.svg" alt="Docs"></a>
  <img src="https://img.shields.io/badge/rust-1.89%2B-CE422B?logo=rust&logoColor=white" alt="Rust 1.89+">
  <img src="https://img.shields.io/badge/API-Redis%20RESP2%2F3-DC382D?logo=redis&logoColor=white" alt="Redis RESP2/3">
  <img src="https://img.shields.io/badge/Kubernetes-operator-326CE5?logo=kubernetes&logoColor=white" alt="Kubernetes operator">
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-ELv2-blue" alt="License: Elastic License 2.0"></a>
</p>

<p align="center">
  <a href="https://marekvs.com"><b>Website</b></a> ·
  <a href="docs/quickstart.md">Quickstart</a> ·
  <a href="design/03-redis-api.md">Redis API</a> ·
  <a href="design/README.md">Design docs</a> ·
  <a href="#run-from-published-images-ghcrio">Docker / k8s</a>
</p>

---

A distributed key-value database server with a Redis-compatible API, written
in Rust. AP by design (eventually consistent, coordination-free), disk-native
via the [ondaDB](https://github.com/yannick/ondadb) LSM engine — no in-memory dataset.

- **Redis protocol**: RESP2 + RESP3, strings / hashes / sets / sorted sets /
  lists / streams / pub-sub / JSON documents ([coverage matrix](design/03-redis-api.md))
- **Convergent replication**: hybrid logical clocks + per-element ORSWOT
  merges; concurrent `SADD`s on different nodes both survive, deletes never
  resurrect ([data model](design/02-data-model.md))
- **JSON documents** (`JSON.*`): the full RedisJSON v2 surface stored as a
  per-path CRDT — concurrent editors on different nodes merge structurally
  instead of clobbering whole documents ([JSON](design/16-json.md))
- **Document comparison** (`DIFF.*`, experimental): immutable snapshots,
  independent move/edit suggestions, replicated review decisions, three-way
  merges, and identity-preserving import ([command reference](docs/diff.md),
  [design](design/19-diff.md))
- **Protobuf schema store** (`PROTO.*`): upload `.proto` schemas (compiled
  server-side), bind them to key prefixes, store validated messages with
  server-side field access, JSON projection, and **field-level CRDT merge** —
  two nodes writing different fields of the same message both win
  ([protobuf](design/17-protobuf.md), [field merge](design/18-proto-field-crdt.md))
- **Dynamic replication**: any node serves any key; a node that reads a
  remote key caches it and subscribes to its updates
  ([replication](design/04-replication.md))
- **Bounded staleness**: sequence-cursor resume + Merkle anti-entropy repair
  divergence within seconds ([anti-entropy](design/05-consistency-anti-entropy.md))
- **Kubernetes-native**: gossip membership (chitchat) with DNS-seeded
  discovery; nodes come and go ([membership](design/06-cluster-membership.md),
  [k8s](design/07-kubernetes.md))
- **Lua scripting**: EVAL/EVALSHA with Redis-grade atomicity for scripts
  whose keys co-locate (hash tags `{...}`); script *effects* replicate, never
  the script ([scripting](design/11-lua-scripting.md))
- **Distributed budgets** (`BG.*`): escrow-based reserve/commit tokens with a
  hard never-overspend invariant — fail-closed under partition, crash, and
  split-brain ([budgets](design/13-budget.md))
- **Kubernetes operator**: `MarekvsCluster` CRD with safe one-node-at-a-time
  scale-down and ops/s-based autoscaling ([operator](design/12-operator.md))
- **PostgreSQL replication**: streams chosen tables, columns and rows from
  PostgreSQL 17+ into read-only hashes or JSON documents, with automatic
  takeover when a node fails ([setup guide](docs/postgresql-setup.md),
  [reference](docs/postgresql.md))
- **Backup, restore and seeded joins**: online per-node backups to S3 or a
  filesystem; whole-cluster restore; a new or replaced node joins from a
  backup and fetches only what its live co-owners say differs
  ([backup](docs/backup.md))
- **Disk reclaim**: after a scale-out, nodes purge the partitions they gave
  up and a reclaim worker returns the space ([disk reclaim](docs/disk-reclaim.md))
- **Live engine tuning**: compression, periodic compaction and other
  column-family settings apply to existing data directories on restart
- **Observability**: engine metrics for caches, compaction and every setting
  in force ([metrics](docs/metrics.md)), plus on-demand read profiling
- **Monitoring UI**: [marekvs-ui](https://github.com/yannick/marekvs-ui) shows the
  fleet, live metrics and the partition map, and explores the keyspace by size
- **OS-less images**: static binary in a `FROM scratch` container

📖 **Documentation** lives at **[marekvs.com](https://marekvs.com)** (source in
[`docs/`](docs/), built by `crates/docsgen` and published to GitHub Pages).
Lower-level design internals live in [`design/`](design/README.md).
What changed in each release is in [`CHANGELOG.md`](CHANGELOG.md), also
published at [marekvs.com/docs/changelog](https://marekvs.com/docs/changelog/).

## Quickstart

Everything runs through [just](https://github.com/casey/just):

```sh
just build          # debug build
just test           # unit + property tests (merge laws!)
just test-smoke     # end-to-end single node via redis-cli
just run            # single local node on :6379

just run-cluster    # local 3-node cluster on :6379/:6380/:6381

just docker-build   # FROM-scratch image
                    # plain cargo builds fall back to the ondadb git dep
                    # (github.com/yannick/ondadb)
just docker-test    # 3-node compose cluster + convergence tests
just apple-build    # same image via Apple's `container` CLI
just apple-test     # 3-node apple-container cluster + convergence tests

just ci             # fmt-check + clippy + tests

just k8s-apply      # example Kubernetes deployment (see k8s/README.md
just k8s-status     # for safe dynamic scale-up/down without data loss)
just operator-apply # CRD-based operator with autoscaling (design/12)

just bench          # benchmark vs KeyDB (both in docker) → bench/report.md
just bench-report   # re-render the report from accumulated results
```

Try it:

```sh
just run &
redis-cli set greeting hello
redis-cli get greeting
redis-cli sadd tags rust distributed redis
redis-cli smembers tags
```

Typed values that **merge instead of clobber** — two clients on two different
nodes edit the same protobuf message concurrently, and both edits survive:

```sh
just run-cluster &            # 3 nodes on :6379 / :6380 / :6381

redis-cli -p 6379 proto.schema set acme/user.proto SOURCE '
  syntax = "proto3"; package acme;
  message User { string name = 1; int32 age = 2; repeated string tags = 3; }'
redis-cli -p 6379 proto.bind "user:" acme.User
redis-cli -p 6379 proto.setjson user:1 '{"name":"seed","age":1}'

# client A on node 1 and client B on node 2, at the same time:
redis-cli -p 6380 proto.setfield user:1 name ada     # ← client A
redis-cli -p 6381 proto.setfield user:1 age 42       # ← client B

redis-cli -p 6379 proto.getjson user:1
# {"name":"ada","age":42}      ← BOTH edits, on every node
```

Each field is its own CRDT record: same-field races are last-writer-wins,
concurrent appends to a `repeated` field all survive in contiguous runs, and
JSON documents (`JSON.SET doc $.a …` vs `JSON.SET doc $.b …`) merge the same
way. Details: [docs/protobuf.md](docs/protobuf.md), [docs/json.md](docs/json.md).

## Run from published images (ghcr.io)

No checkout required — pull the `FROM scratch` image straight from the GitHub
Container Registry (swap in your own owner/org if you run a fork). Full
walkthrough (env vars, ports, verification): [`docs/quickstart.md`](docs/quickstart.md).

**Single node — Docker:**

```sh
docker run -d --name marekvs -p 6379:6379 -p 9121:9121 \
  -e MAREKVS_NODE_ID=0 -e MAREKVS_REPLICAS_N=1 -e MAREKVS_DATA_DIR=/data \
  -v marekvs-data:/data ghcr.io/yannick/marekvs:latest
redis-cli -p 6379 ping     # PONG
```

**Three nodes — Docker Compose:** point `deploy/compose.yaml` at
`ghcr.io/yannick/marekvs:latest` and `docker compose up -d` — three nodes on a
fixed subnet seed off each other with `MAREKVS_REPLICAS_N=2` (client ports
`16379`/`16380`/`16381`). From a checkout, `just docker-up` does this locally.

**Single node — Apple `container`:** Apple containers get their own IP instead
of host ports, so read it back and connect directly:

```sh
container system start
container run -d --name marekvs -e MAREKVS_NODE_ID=0 -e MAREKVS_REPLICAS_N=1 \
  -e MAREKVS_ADVERTISE_IP=auto -e MAREKVS_DATA_DIR=/data ghcr.io/yannick/marekvs:latest
IP=$(container inspect marekvs | python3 -c 'import json,sys;print(json.load(sys.stdin)[0]["status"]["networks"][0]["ipv4Address"].split("/")[0])')
redis-cli -h "$IP" ping    # PONG
```

**Three nodes — Apple `container`:** with `MAREKVS_ADVERTISE_IP=auto`, only the
seed must be known — start node 0, then seed nodes 1 and 2 off its IP (exactly
what `just apple-up` automates via `tests/apple_cluster.sh`).

## Configuration (environment)

| Variable | Default | Meaning |
|---|---|---|
| `MAREKVS_DATA_DIR` | `.data/n0` | ondaDB directory (PVC in k8s) |
| `MAREKVS_NODE_ID` | hostname ordinal | u16 node id (StatefulSet ordinal) |
| `MAREKVS_RESP_ADDR` | `0.0.0.0:6379` | client listener |
| `MAREKVS_MESH_ADDR` | `0.0.0.0:7373` | peer replication listener |
| `MAREKVS_GOSSIP_ADDR` | `0.0.0.0:7946` | chitchat UDP |
| `MAREKVS_ADVERTISE_IP` | `127.0.0.1` | IP/hostname peers should use |
| `MAREKVS_SEEDS` | — | comma-separated gossip seeds (`host:7946`) |
| `MAREKVS_REPLICAS_N` | `3` | home replicas per partition |
| `MAREKVS_ZONE` | — | failure domain, gossiped for zone-aware placement |
| `MAREKVS_ZONE_AWARE` | `0` | spread a partition's replicas across zones; **must be identical cluster-wide** |
| `MAREKVS_REQUIREPASS` | — | optional AUTH password |
| `MAREKVS_MAXCLIENTS` | `10000` | max client connections (Redis `maxclients`) |
| `MAREKVS_CLIENT_QUERY_BUFFER_LIMIT` | `1073741824` | per-connection unparsed-request cap, bytes (Redis `client-query-buffer-limit`) |
| `MAREKVS_PROTO_MAX_BULK_LEN` | `536870912` | largest single client argument, bytes (Redis `proto-max-bulk-len`) |
| `MAREKVS_PUBSUB_OUTPUT_BUFFER_LIMIT` | `33554432` | pub/sub subscriber backlog before disconnect, bytes |
| `MAREKVS_REPL_TIMEOUT_SECS` | `60` | timeout toward an upstream Redis master (`REPLICAOF`) |
| `MAREKVS_PG_CONFIG` | unset (off) | TOML file with the PostgreSQL sources to replicate from ([docs](docs/postgresql.md)) |
| `MAREKVS_ADMIN_TOKEN` | — | optional bearer token for `/drain` and `/undrain` on the metrics port |

### Storage engine (ondaDB)

marekvs is disk-native — the memtable, the block cache and the OS page cache are
its only memory tiers — so these are pinned explicitly rather than inherited,
and they move with ondaDB releases. Defaults below are ondaDB 0.8.0's.

| Variable | Default | Meaning |
|---|---|---|
| `MAREKVS_BLOCK_CACHE_BYTES` | `67108864` (64 MiB) | ondaDB block cache |
| `MAREKVS_MAX_OPEN_READERS` | `512` | SSTable readers held open (the `max_open_files` analogue) |
| `MAREKVS_MAX_OPEN_READER_BYTES` | `1073741824` (1 GiB) | resident ceiling for those readers' index + bloom; `0` disables the byte bound |
| `MAREKVS_FLUSH_THREADS` | `4` | ondaDB background flush threads |
| `MAREKVS_COMPACTION_THREADS` | `2` | ondaDB background compaction threads |
| `MAREKVS_FINISH_COMPACTIONS_ON_CLOSE` | `0` | drain the compaction backlog during shutdown |
| `MAREKVS_COMPACTION_DEBT_HIGH_BYTES` | `6442450944` (6 GiB) | refuse client writes above this compaction backlog; `0` disables the guard |
| `MAREKVS_COMPACTION_DEBT_LOW_BYTES` | `4294967296` (4 GiB) | accept them again below this (clamped under high) |
| `MAREKVS_CLOSE_TIMEOUT_SECS` | `30` | budget for closing storage during shutdown (up to half of it waiting for an in-flight reclaim `compact_range`, the rest for `db.close()`); overrunning it exits and leaves the WAL to replay |
| `MAREKVS_PERIODIC_COMPACTION_SECS` | `86400` (24 h) | revisit a table this long after its last compaction so an idle family still reclaims; `0` disables |
| `MAREKVS_PREFIX_DELTA_KEYS` | `0` | store data-block keys as deltas against their predecessor; measured at only ~4.7% on a hash-heavy store, and the capability it claims is one-way |
| `MAREKVS_TOMBSTONE_DENSITY_TRIGGER` | `0` (off) | compact a `data` table once this fraction of its entries are engine tombstones. Only sorted-set score changes produce those (DEL, expiry and CRDT deletes are puts), and a flushed table of pure score churn is about one third tombstones, so `0.5` rarely fires; see [performance](docs/performance.md#tombstone-density-compaction) |
| `MAREKVS_TOMBSTONE_DENSITY_MIN_ENTRIES` | `4096` | ignore tables with fewer entries; read only when the trigger is on |
| `MAREKVS_COMPRESSION` | `lz4` | codec layout of the `data` family: `lz4`, `graduated` (L0 raw, L1 LZ4, L2+ Zstd), `lz4,lz4,zstd`, `zstd`, `none`, or any comma list of `none`/`lz4`/`zstd` per level (the last entry repeats). An unknown value refuses to start. See [performance](docs/performance.md#compression). Applies to data written after the change |
| `MAREKVS_CF_RECONCILE` | `apply` | `apply`: at start, change an existing data directory's column-family settings to what the variables above ask for. `report`: only report differences, as 0.4.0 did. See the upgrade note below |
| `MAREKVS_BACKGROUND_IO_BPS` | `0` (off) | ceiling on background (flush + compaction) IO, so it cannot monopolise a shared device |
| `MAREKVS_BACKGROUND_IO_BURST_BYTES` | `0` (off) | burst allowance for the above |
| `MAREKVS_OBSOLETE_DELETE_BPS` | `0` (off) | ceiling on the paced obsolete-file deletion worker |
| `MAREKVS_READ_PROFILING` | `false` | start with ondaDB read profiling on (`marekvs_db_read_profile_*`); also `CONFIG SET read-profiling` at runtime |
| `MAREKVS_VLOG_VALUE_CACHE_BYTES` | `0` (off) | cache decoded vlog values; values above `klog_value_threshold` (512 B) live there |
| `MAREKVS_FORMAT_UPGRADE` | `auto` | what to do with a database written by marekvs ≤ 0.3.6 (ondaDB 0.9 format): `auto` converts it on start, `forbid` refuses to start |
| `MAREKVS_FORMAT_UPGRADE_VERIFY` | `scan` | how the conversion is checked before it is swapped in: `scan` compares every entry, `counts` only entry counts and the highest sequence |
| `MAREKVS_RECLAIM_MODE` | `excise` | disk reclaim after a cold-partition purge: `off`, `excise` (flush + excise per purge sweep) or `compact` (also chunked `compact_range`); see [disk reclaim](docs/disk-reclaim.md) for this and the other `MAREKVS_RECLAIM_*` knobs |
| `MAREKVS_FORMAT_UPGRADE_KEEP_BACKUP` | `1` | keep the old database as `<data_dir>/.db.pre-yolo-<nonce>` after the conversion; `0` deletes it once the new one has opened |

`MAREKVS_PERIODIC_COMPACTION_SECS`, `MAREKVS_PREFIX_DELTA_KEYS`,
`MAREKVS_VLOG_VALUE_CACHE_BYTES`, `MAREKVS_COMPRESSION` and the two
tombstone-density variables are column-family settings that ondaDB persists in
the data directory. Changing one and restarting applies it to an existing
directory as well (ondaDB 0.23.1 `alter_column_family`): the open logs each
change at `info` with the old and new value, and an unchanged environment
changes nothing. Codec and prefix-delta changes apply to data written
afterwards; existing tables convert as compaction rewrites them, or at once
with `DEBUG RECLAIM ALL [FORCE]`, which rewrites nearly the whole store.
`INFO persistence` lists every value in force as `cf_<family>_<field>`, plus
`_requested` for any that still differs (a create-only setting, or a value
ondaDB refused, which is also logged as a warning), and
`marekvs_db_cf_config{family,field}` / `marekvs_db_cf_config_mismatch` export
the same (`marekvs_db_cf_config_info{family,field,value}` for the non-numeric
`sync_mode` and `compression`). Create-only settings marekvs does not set
itself, whose persisted value differs only because ondaDB's defaults moved
since the directory was created, are not mismatches. They are logged at
`info` with their persisted values and counted in
`marekvs_db_cf_config_create_only_drift{family}`.
`MAREKVS_CF_RECONCILE=report` turns the alter off.

**Upgrading from 0.4.0 or earlier.** 0.4.0 only reported these differences.
0.5.0 applies them on the first start, so a setting that was silently
ignored before becomes active.

- **Periodic compaction on old directories.** A data directory first created
  by marekvs 0.3.0 or 0.3.1 persisted `MAREKVS_PERIODIC_COMPACTION_SECS` as
  `0` (off). The first start of 0.5.0 switches it to the 24 h default
  on both families. Every table older than 24 h then becomes eligible, so the
  node rewrites most of its store soon after the restart. Before upgrading,
  check `marekvs_db_cf_config_mismatch{field="periodic_compaction_secs"}` on
  0.4.0 (or `INFO persistence`, `cf_data_periodic_compaction_secs:0`). If it
  shows 0 against 86400, pick one of these:
  1. Set `MAREKVS_CF_RECONCILE=report` to keep 0.4.0's behaviour.
  2. Pin `MAREKVS_PERIODIC_COMPACTION_SECS=0`, then raise it later, one pod at
     a time.
  3. Accept the rewrite, one pod at a time, optionally bounded with
     `MAREKVS_BACKGROUND_IO_BPS`.
- **Settings set while they were no-ops.** Any of these variables set on an
  existing node (for example through the operator's `extraEnv`) while it had
  no effect takes effect at this upgrade. Check
  `marekvs_db_cf_config_mismatch` before upgrading: every 1 there is a change
  the upgrade will apply.
- **Rolling back to 0.4.0** keeps the altered values. They are persisted in
  the data directory, and 0.4.0 reads them and only reports differences from
  its environment. Revert a setting with 0.5.0 first (unset or reset
  the variable and restart) if the old value matters.

### Backup and restore

Online per-node backups to S3 or a filesystem path; see
[docs/backup.md](docs/backup.md) for commands, runbooks and metrics.

| Variable | Default | Meaning |
|---|---|---|
| `MAREKVS_BACKUP_URL` | unset (off) | `s3://bucket[/prefix]` or `file:///abs/path`; credentials from the standard `AWS_*` chain |
| `MAREKVS_BACKUP_S3_ENDPOINT` | `https://s3.<region>.amazonaws.com` | full endpoint URL |
| `MAREKVS_BACKUP_S3_REGION` | `us-east-1` | |
| `MAREKVS_BACKUP_S3_PATH_STYLE` | `false` | required by MinIO |
| `MAREKVS_BACKUP_INTERVAL_SECS` | `0` (no schedule) | scheduled backups, aligned to wall-clock multiples across nodes |
| `MAREKVS_BACKUP_FULL_INTERVAL_SECS` | `604800` (7 d) | age at which a new generation (full backup) starts |
| `MAREKVS_BACKUP_RETAIN_GENERATIONS` | `2` | generations kept per node; `0` keeps all |
| `MAREKVS_BACKUP_UPLOAD_CONCURRENCY` | `4` | parallel uploads, each buffering one table file; lowered to fit the memory budget |
| `MAREKVS_BACKUP_MEMORY_BYTES` | `536870912` | budget for upload buffers (concurrency × largest table) |
| `MAREKVS_BACKUP_BPS` | `0` (unlimited) | upload byte-rate limit |
| `MAREKVS_BACKUP_ABORT_DISK_PCT` | high-water − 3 | cancel a running backup at this disk usage (it pauses obsolete-file deletion) |
| `MAREKVS_BACKUP_PRUNE_GRACE_SECS` | `86400` | keep objects an incremental dropped this long (at least one interval) |
| `MAREKVS_BACKUP_MAX_OBJECT_BYTES` | `1073741824` | refuse when a table file is larger (whole-object uploads) |
| `MAREKVS_RESTORE_FROM` | unset | `latest` or a generation name; restores only into an empty data directory |
| `MAREKVS_RESTORE_MODE` | unset | required with `MAREKVS_RESTORE_FROM`: `cluster` (every node restored together), `seed` (join a live cluster from the best-covering backup, verified against live co-owners) or `node` (`seed` from this node's own backup) |
| `MAREKVS_RESTORE_ID` | unset | Names the recovery (required with `cluster`); each node restores once per id, so later pods on empty volumes start empty |
| `MAREKVS_SEED_SOURCE` | `auto` | seed mode: `auto`, `self` or a node id |
| `MAREKVS_SEED_MAX_AGE_SECS` | `86400` | seed mode: older backups are not used |
| `MAREKVS_SEED_MIN_COVERAGE_PCT` | `50` | seed mode: below this share of the node's future partitions, join by streaming |
| `MAREKVS_SEED_SYNC_PARALLEL` | `4` | seed mode: partitions verified at once |
| `MAREKVS_SEED_SYNC_RETRIES` | `3` | seed mode: failed verifications before a partition is streamed instead |
| `MAREKVS_SEED_PEER_WAIT_SECS` | `0` (forever) | seed mode: wait for an `Active` member this long, then drop the seed and join empty |
| `MAREKVS_SEED_DEADLINE_SECS` | `7200` | seed mode: then drop every unverified partition and stream it (`0` = no limit) |
| `MAREKVS_SEED_SYNC_RATE_MB` | `256` | donor scan pacing for seed verification, MiB/s (`0` = unlimited) |
| `MAREKVS_RESTORE_ALLOW_EXPIRED_TOMBSTONES` | `false` | Restore a backup cut more than half its `gc_grace` ago, accepting that deletes between the nodes' cuts may come back |
| `MAREKVS_RESTORE_ONLY` | `false` | exit after restoring, without serving |

Reader memory is the one to watch: before ondaDB 0.7 it was unbounded and grew
with *total stored bytes* rather than working set. `marekvs_db_reader_resident_bytes`
against `marekvs_db_reader_budget_bytes` shows the headroom, and
`marekvs_db_bloom_skips_total` / `marekvs_db_sst_probes_total` show whether bloom
filters are actually filtering. Since ondaDB 0.10 a point read stops at tables
older than the version it already found, and those count as neither, so the
skip ratio is low on a workload that mostly reads keys that exist; that is
healthy. The broken-filter signal is zero skips while probes climb on a
workload with many misses. `marekvs_db_block_cache_*` show whether the block
cache holds the working set; [docs/metrics.md](docs/metrics.md) lists every
series.

**Compaction backlog** is the second. ondaDB 0.8.0 paces writers against
`marekvs_db_compaction_debt_bytes` and, at its own hard ceiling (8 GiB), blocks
the commit outright — on a shard thread, which head-of-line blocks every key on
that shard with no timeout anywhere above it. marekvs therefore refuses client
writes with a `MISCONF` one step earlier, at
`MAREKVS_COMPACTION_DEBT_HIGH_BYTES`, and says so on
`marekvs_db_compaction_write_stopped`. Replication, anti-entropy and bootstrap
keep applying throughout — refusing a merge is divergence, not backpressure.

`MAREKVS_FINISH_COMPACTIONS_ON_CLOSE` is a shutdown/restart trade, and the
numbers are lopsided. Measured on 10M x 400 B records with ~2 GB of compaction
debt outstanding: **off** (the default) closes in **0.58 s**; **on** was still
draining after **30 s** and hit `MAREKVS_CLOSE_TIMEOUT_SECS`. Off, the restarted
pod serves reads over a deeper L0, and because L0 files overlap every one of
them is probed per point read — that is what you buy for the prompt shutdown.
Turn it on only where a fully merged restart matters more, and only after
checking the close fits `terminationGracePeriodSeconds: 60` minus the ~9 s the
SIGTERM handler already spends gossiping and draining. The close is bounded
precisely so overrunning that budget costs a WAL replay instead of a SIGKILL
landing mid-close.

## Workspace layout

| Crate | Contents |
|---|---|
| `marekvs-core` | partitioning, HLC, envelopes, key layouts, merge rules (pure, property-tested) |
| `marekvs-resp` | RESP2/3 parser + reply builder |
| `marekvs-diff` | bounded structured-document comparison, merge and application |
| `marekvs-proto` | peer wire messages (postcard) |
| `marekvs-engine` | shard-threaded storage over ondaDB, command families, pub/sub |
| `marekvs-cluster` | chitchat gossip, HRW placement |
| `marekvs-repl` | replication ring, peer mesh, interest leases, Merkle anti-entropy, bootstrap |
| `marekvs-server` | binary: config + wiring |
| `marekvs-operator` | binary: Kubernetes operator — `MarekvsCluster` CRD, safe scaling, autoscaling |

## Consistency notes (read before production use)

marekvs is AP: reads on one connection see that connection's writes and never
go backward, but two clients on two nodes can briefly observe different
values. Lists are per-element LWW registers: two nodes pushing to the same
position can drop one push — a bounded, per-collision loss, not a whole-list
clobber. INCR/DECR/INCRBY/DECRBY are PN counters: concurrent increments
across nodes are never lost (an explicit SET resets). Lua scripts are atomic
per node/shard when all KEYS share a partition — they are NOT a distributed
lock primitive; see [11-lua-scripting.md](design/11-lua-scripting.md). See
[00-overview.md](design/00-overview.md#published-guarantees-what-we-tell-users).

## License

marekvs is **source-available** under the [Elastic License 2.0](LICENSE) (ELv2).
You may use, modify and redistribute it, including commercially and inside your
own products. You may **not** offer it to third parties as a hosted or managed
service (for example, "marekvs as a service"). ELv2 is not an OSI-approved
open-source license.
