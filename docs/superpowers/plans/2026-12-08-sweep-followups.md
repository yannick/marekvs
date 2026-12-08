# Codebase sweep follow-ups (2026-12-08)

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Finish what the December 2026 sweep (bugs, dependencies, refactoring) left open: decisions only the maintainer can make, limitations the fixes knowingly kept, areas that were never reviewed, and the refactorings it identified.

**Context:** The sweep branch `sweep/integration` contains:
- a `Cargo.lock` refresh that clears 14 of 22 RustSec advisories;
- about 45 bug fixes across engine, resp/server, repl/cluster and operator, each with a regression test;
- opt-in mesh authentication (`MAREKVS_CLUSTER_SECRET`);
- upgrades to chitchat 0.14 (gossip pinned to wire V0), mlua 0.12 and protox 0.10;
- removal of four unused dependencies, and serde_yaml replaced by serde-saphyr;
- `maxUnavailable: 1` PDBs everywhere.

At the time of writing, the full workspace suite passes: 926 tests, plus fmt and clippy with `-D warnings`.

**Global constraints:**
- Rust floor 1.89, unless decision D1 raises it.
- Every change gets a regression test that fails without it.
- Do not run chaos or load tests against the live Annotix stack. Use disposable clusters.

## Decisions for the maintainer

- [ ] **D1 — Raise the MSRV from 1.89 to 1.95?**
  - CI already uses 1.97.1.
  - What it unlocks: kube 5.3 with k8s-openapi 0.29 (Kubernetes 1.37 API), and parking_lot 0.13.
  - Cost: anyone building on Rust older than 1.95 can no longer build.
  - Neither upgrade fixes a security issue: kube 4.2.1 is already patched for RUSTSEC-2026-0600.
- [ ] **D2 — Admin token and the operator's preStop hook.**
  - With `MAREKVS_ADMIN_TOKEN` set, `/drain` needs `Authorization: Bearer`.
  - The operator's and `k8s/statefulset.yaml`'s `httpGet` preStop sends no header, so it gets a 401.
  - An `httpGet` header can't read a Secret, and the image is `FROM scratch` with no shell for an `exec` hook.
  - Options:
    1. The operator renders the token literally into the pod spec. It is then visible to anyone who can read pods.
    2. Add a `marekvs-server drain` subcommand for an `exec` hook that reads the token from a mounted Secret.
    3. Leave the token off when running under the operator, and rely on a NetworkPolicy instead.
  - Recommendation: option 2.
- [ ] **D3 — Mesh transport encryption.**
  - `MAREKVS_CLUSTER_SECRET` authenticates peers at connect time only. Traffic is plaintext, and anyone who holds the secret can claim any node id.
  - Choose between mTLS (rustls, per-node certificates) and "rely on the network (WireGuard/CNI encryption)".
  - Document the choice in `docs/replication.md`.
- [ ] **D4 — postcard 2.** `postcard` 1 pulls in `heapless` 0.7, which has nine unsoundness advisories, none known to be reachable from our use. `postcard` 2 is still a release candidate. Wait for the stable release, then upgrade and re-run the wire-compat tests.

## Release prerequisites (do before tagging the next marekvs)

- [ ] **R1 — ondaDB: rust-s3 0.35 → 0.39 and lru 0.12 → latest.**
  - Branch `deps/rust-s3-0.39` in ondaDB.
  - The remaining 8 marekvs advisories (rustls 0.21, rustls-webpki 0.101, quick-xml 0.32) and the `lru` unsoundness warnings all come from there.
  - Steps: merge it, tag ondaDB (after v0.23.2), bump the `ondadb` tag in marekvs `Cargo.toml`, then confirm `cargo audit` shows no vulnerabilities.
  - Also align ondaDB's `zstd` with chitchat's `zstd` 0.14, so the binary links only one zstd C library.
  - Before tagging ondaDB, run its `s3_tier` integration tests (`ONDADB_S3_ENDPOINT/_BUCKET/_KEY/_SECRET/_REGION`) against a disposable S3 server. The branch's clippy and unit tests pass, but these were never run against a real server.
  - `minio/minio` can no longer be pulled publicly (401 from Docker Hub and quay). `rustfs/rustfs` and `chrislusf/seaweedfs` pull fine.
  - Also investigate `onda09::yolodb_upgrades_a_09_directory_with_byte_order_fragments`. Under `--features unsafe-fastpath` it intermittently fails with "built without `legacy-onda`" (2 of ~4 full runs). It's unrelated to S3, but it's a flaky test in ondaDB's gate.
- [ ] **R1b — Build the release image from the sweep branch** (static musl, `FROM scratch`), so the new dependencies are known to link: hmac/sha2/getrandom, the second zstd from chitchat 0.14, and rust-s3 0.39 once R1 lands.
  - Stage the CI layout: parent directory with `marekvs/` and `ondadb/` at the locked revision, plus `.cargo/config.toml` patching `ondadb` to `../ondadb`.
  - The Apple `container` builder's default 2 CPU / 2 GB VM ran out of memory in the final LTO link and wedged the runtime. Use Docker, or start the builder with `container builder start --cpus 8 --memory 16g`.
  - Smoke-test the image: start a node, `PING`, `SET`/`GET`, and `/metrics`.
- [ ] **R2 — Run the chaos suites against the sweep build.**
  - Commands: `just chaos-docker`, `just chaos-debug` (partitions plus netem) and `just chaos-clock`.
  - Harness: `tests/chaos/`.
  - Why: replication changed a lot. Fragmented frames, byte-bounded bootstrap, streams pinned to one connection, AE-lane drop on full, and newest-generation membership are covered by unit and integration tests, but not by multi-node fault runs.
- [ ] **R3 — Exercise the operator on a disposable cluster (kind or k3d).**
  - Scale down 5→2 with `REPLICAS_N=2`, and confirm one step at a time with the cooldown, and no PVC reclaim before convergence plus the 5-minute grace.
  - Do a rolling update and confirm the `rolloutPartition` status is cleared afterwards.
  - Run two operator replicas with a skewed clock on one, and confirm a single leader.
- [ ] **R4 — Rolling-upgrade test.**
  - Mixed old and new nodes with `MAREKVS_CLUSTER_SECRET` unset: gossip V0 interop and the `FRAGMENT` feature bit.
  - A value over 8 MiB written during the upgrade must replicate once every node is upgraded.

## Known limitations kept by the fixes

- [ ] **L1 — Blind `SET` over a collection only shadows it.**
  - Plain `SET`, `SET EX`, `SETEX` and `MSET` stay read-free by design (pinned in `tests/storage_faults.rs`), so they hide an existing hash, set or list rather than delete it.
  - When the string's TTL expires, the collection reappears.
  - Fix options: delete the shadowed collection during string expiry (expiry already reads the head), or record a type tombstone on blind writes.
- [ ] **L2 — PN-counter slot exhaustion.** Once one node's cumulative INCR plus DECR magnitude passes 2^64, that node gets "increment or decrement would overflow" until `SET` or `DEL`. Consider a counter epoch that rebases slots safely under the pointwise-max merge (design note required).
- [ ] **L3 — `SMOVE`/`LMOVE` across shards are not atomic.** On a wrong-type destination the element is put back at its original end, but a concurrent reader can briefly see it missing. Same-shard moves are atomic. Decide whether cross-shard moves need a two-phase protocol.
- [ ] **L4 — REPLICAOF snapshot copy:**
  - (a) stream commands whose keys aren't in the static command table (EVAL, numkeys-style) can be applied twice inside a key's copy window;
  - (b) an upstream without `master_repl_offset` can't snapshot;
  - (c) there's no end-to-end test against a scripted fake Redis master;
  - (d) every reconnect re-copies every key.
- [ ] **L5 — Pub/sub output buffer.** Only Redis's hard limit is implemented, not the soft limit with its time window.
- [ ] **L6 — Gossip is unauthenticated.** chitchat 0.14 has no auth hook. Ship a NetworkPolicy example in `k8s/` and in the operator, restricting UDP 7946 and TCP 7373 to cluster pods.
- [ ] **L7 — Values over 640 MiB never replicate** (the fragment reassembly cap). RESP already limits bulks to 512 MiB, so this needs no action unless `MAREKVS_PROTO_MAX_BULK_LEN` is raised. Guard against that combination at startup.
- [ ] **L8 — HSCAN/SSCAN/ZSCAN are single-pass**, as documented in design/03. COUNT is validated but doesn't page. Revisit if clients time out on very large collections.

## Not yet reviewed for bugs

Run the same verified-findings review used in the sweep: read the code path, reproduce on a debug build where possible, and add regression tests.

- [ ] **U1 — engine `cmd/diff/*`, `cmd/proto/*`, `proto/*`.** Parsers of client-supplied documents and protobuf descriptors: depth and size limits, panics.
- [ ] **U2 — engine `backup/*`, `store/reclaim.rs`, `store/read_view.rs`.** Swallowed storage errors, and inferring absence from incomplete scans (see the 2026-09-14 plan's constraints).
- [ ] **U3 — engine `cmd/hll.rs`, `cmd/pubsub.rs`, `cmd/cluster.rs`, `metrics.rs`, and `cmd/budget.rs`** (possible MAXTTL overflow, not yet verified).
- [ ] **U4 — `marekvs-core`:** HLC drift clamp, merge commutativity and idempotence (property tests), and envelope decode on malformed input.
- [ ] **U5 — `marekvs-diff`:** `plan_bounded` (336 lines) and `merge3` bounds.

## Refactorings (ranked by payoff/effort)

The line numbers below refer to commit `f22c8ad`; re-locate them before starting.

- [ ] **F1 — One command registry (M).**
  - Derive `is_write_command`, `parallel_safe`, `script_safe` and the diff guard from `command_docs::TABLE`, using private flags.
  - Replace the linear `find()` with a lookup built once.
  - The six lists agree exactly today. A test asserting that the dispatch set equals TABLE keeps them in step.
- [ ] **F2 — Arity check once in dispatch, from the catalog (M).** Removes about 200 per-handler `wrong_args` checks. First add a test that runs every command with too few arguments.
- [ ] **F3 — Shared option parsers (S–M).**
  - The sweep already centralised expiry deadlines (`expire_deadline`) and timeouts (`parse_timeout`).
  - Still to do: one `ScanArgs` parser for the five MATCH/COUNT sites, and finishing the move of the SET/GETEX/PROTO.SET option loops onto one `ExpiryOpt` parser.
- [ ] **F4 — One range normaliser (S).** `resolve_range(start, stop, len)` on top of the tested `clamp_range`, used by LRANGE, ZRANGE by index, GETRANGE and the JSON array ops. Keep ARRINDEX's `stop <= 0` behaviour as a flag.
- [ ] **F5 — Split `marekvs-repl/src/lib.rs` (L).**
  - It is about 4.3k lines and grew further in the sweep.
  - Split it into interest map, join gate, cold proof, `PeerFlow`, the engine, and adapters.
  - Turn `ReplEngine::handle` (573 lines) into a dispatch to `on_<msg>` methods.
- [ ] **F6 — A typed `WrongType` error (S–M).** Replaces `Result<_, ()>`: 14 functions and 43 match sites. Add error-code constants for the ~70 `DIFF*`/`BUDGET`/`TOKEN*` codes.
- [ ] **F7 — One `env` config module (M).** 118 `MAREKVS_*` variables are read in 18 files, plus six more added by the sweep. `env_u64` is defined four times. Group them into the existing `*Config` structs, and generate the docs table from the module.
- [ ] **F8 — `marekvs_core::varint` (S).** One module replacing six identical copies. It's an on-disk format, so add a round-trip and golden-bytes test first.
- [ ] **F9 — `tests/common/` fixtures for engine integration tests (S).** Covers the 17 copies of `fn engine()`, 14 of `fn a()`, and 42 hand-built `StoreConfig`s.
- [ ] **F10 — Small cleanups (S).**
  - Stale `#[allow(dead_code)]` on `json/doc.rs` `load_doc` and `json/path.rs` `eid_at`.
  - The misplaced doc line in the server's shutdown code.
  - The 30-line SHUTDOWN arm in dispatch, which should move to `server::shutdown`.
  - `glob_match` should move out of `pubsub.rs`.
  - Rename one of the two "proto" concepts (crate `marekvs-proto` for the peer wire vs `engine::proto` for Protobuf values).
- [ ] **F11 — Clippy pedantic, selectively.** Fix redundant closures (35), items after statements (21), identical match arms (12) and needless pass-by-value (16) in one pass. Leave the cast and doc lints for case-by-case review.
