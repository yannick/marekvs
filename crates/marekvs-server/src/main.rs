//! marekvs-server — process wiring: config, storage, cluster, replication,
//! RESP frontend (design/01 §Startup sequence).

mod http;
mod redisrepl;

use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use marekvs_cluster::{Cluster, ClusterConfig, NodePhase};
use marekvs_engine::backup::restore::{self, RestoreMode};
use marekvs_engine::backup::BackupConfig;
use marekvs_engine::store::{Store, StoreConfig};
use marekvs_engine::{Engine, Session};
use marekvs_repl::ReplEngine;
use marekvs_resp::{ReplyBuf, RespParser, REPLY_RETAIN_BYTES};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc;

fn env_or(key: &str, default: &str) -> String {
    std::env::var(key).unwrap_or_else(|_| default.to_string())
}

/// Split a `host:port` bootstrap target (IPv4/hostname only, matching the
/// REPLICAOF command surface).
fn parse_host_port(s: &str) -> Option<(String, u16)> {
    let (host, port) = s.rsplit_once(':')?;
    let port: u16 = port.trim().parse().ok()?;
    if host.is_empty() || port == 0 {
        return None;
    }
    Some((host.to_string(), port))
}

fn node_id_from_env() -> u16 {
    if let Ok(v) = std::env::var("MAREKVS_NODE_ID") {
        return v.parse().expect("MAREKVS_NODE_ID must be a u16");
    }
    // StatefulSet convention: hostname "marekvs-3" → ordinal 3 (design/07).
    if let Ok(hostname) = std::env::var("HOSTNAME") {
        if let Some(ord) = hostname.rsplit('-').next().and_then(|s| s.parse().ok()) {
            return ord;
        }
    }
    0
}

/// Local primary-interface IP via the UDP-connect trick (no packet is sent).
fn detect_local_ip() -> anyhow::Result<std::net::IpAddr> {
    let sock = std::net::UdpSocket::bind("0.0.0.0:0")?;
    sock.connect("8.8.8.8:80")?;
    Ok(sock.local_addr()?.ip())
}

async fn resolve(host: &str, port: u16) -> anyhow::Result<SocketAddr> {
    if host == "auto" {
        return Ok(SocketAddr::new(detect_local_ip()?, port));
    }
    if let Ok(addr) = format!("{host}:{port}").parse() {
        return Ok(addr);
    }
    let mut last_err = None;
    for _ in 0..30 {
        match tokio::net::lookup_host((host, port)).await {
            Ok(mut addrs) => {
                if let Some(addr) = addrs.find(|a| a.is_ipv4()).or(None) {
                    return Ok(addr);
                }
            }
            Err(e) => last_err = Some(e),
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    anyhow::bail!("cannot resolve advertise host {host}: {last_err:?}")
}

fn main() -> anyhow::Result<()> {
    // Backup staging: TMPDIR is set here, before the runtime's worker threads
    // exist, because `set_var` is only sound while no other thread can read
    // the environment.
    let scratch = if std::env::var_os("MAREKVS_BACKUP_URL").is_some() {
        prepare_scratch_dir(std::path::Path::new(&env_or(
            "MAREKVS_DATA_DIR",
            ".data/n0",
        )))?
    } else {
        None
    };
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?
        .block_on(run(scratch))
}

async fn run(scratch: Option<std::path::PathBuf>) -> anyhow::Result<()> {
    // Reloadable log filter: seeded from RUST_LOG, live-adjustable via
    // CONFIG SET loglevel (the hook is installed on the engine below).
    let log_spec = std::env::var("RUST_LOG").unwrap_or_else(|_| "info,chitchat=warn".into());
    let log_filter = tracing_subscriber::EnvFilter::try_new(&log_spec)
        .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info,chitchat=warn"));
    let (log_filter, log_reload) = tracing_subscriber::reload::Layer::new(log_filter);
    {
        use tracing_subscriber::layer::SubscriberExt;
        use tracing_subscriber::util::SubscriberInitExt;
        tracing_subscriber::registry()
            .with(log_filter)
            .with(tracing_subscriber::fmt::layer())
            .init();
    }

    let node_id = node_id_from_env();
    let data_dir = env_or("MAREKVS_DATA_DIR", ".data/n0");
    let resp_addr: SocketAddr = env_or("MAREKVS_RESP_ADDR", "0.0.0.0:6379").parse()?;
    let mesh_addr: SocketAddr = env_or("MAREKVS_MESH_ADDR", "0.0.0.0:7373").parse()?;
    let gossip_addr: SocketAddr = env_or("MAREKVS_GOSSIP_ADDR", "0.0.0.0:7946").parse()?;
    let metrics_addr: SocketAddr = env_or("MAREKVS_METRICS_ADDR", "0.0.0.0:9121").parse()?;
    let advertise_ip = env_or("MAREKVS_ADVERTISE_IP", "127.0.0.1");
    let env_seeds: Vec<String> = env_or("MAREKVS_SEEDS", "")
        .split(',')
        .filter(|s| !s.is_empty())
        .map(|s| s.trim().to_string())
        .collect();
    let replicas_n: usize = env_or("MAREKVS_REPLICAS_N", "3").parse()?;
    let seeds_empty = env_seeds.is_empty();

    // The advertise address may be a hostname (compose service, pod DNS) —
    // resolve it to an IP once at startup.
    let gossip_advertise = resolve(&advertise_ip, gossip_addr.port()).await?;
    let mesh_advertise = resolve(&advertise_ip, mesh_addr.port()).await?;
    let resp_advertise = resolve(&advertise_ip, resp_addr.port()).await?;

    tracing::info!(
        node_id,
        %resp_addr,
        %mesh_advertise,
        %gossip_advertise,
        seeds = ?env_seeds,
        replicas_n,
        "marekvs starting"
    );

    // Backups (plan 01): parsed before anything touches the data directory, so
    // a bad MAREKVS_BACKUP_URL fails the start instead of the first backup.
    let backup_cfg = BackupConfig::from_env(node_id)?;
    if let Some(dir) = &scratch {
        tracing::info!(tmpdir = %dir.display(), "TMPDIR set for backup staging");
    }
    // Restore start-up mode: download a backup into an empty data directory
    // before the store opens it. Blocking (the S3 client owns its own runtime).
    let mut seed_restore_failures = 0u64;
    if let Some(cfg) = backup_cfg.clone() {
        if let Some(req) = cfg.restore.clone() {
            if req.mode == RestoreMode::Seed {
                tracing::info!(
                    "MAREKVS_RESTORE_MODE=seed: joining from a backup; every partition is \
                     verified against a live co-owner before this node serves"
                );
            }
            if req.mode == RestoreMode::Cluster {
                tracing::warn!(
                    "MAREKVS_RESTORE_MODE=cluster: this node will rejoin as an authority. \
                     Only correct when EVERY node of the cluster is being restored together; \
                     a single node restored this way into a live cluster can resurrect deletes"
                );
            }
            let dir = std::path::PathBuf::from(&data_dir);
            let outcome =
                tokio::task::spawn_blocking(move || restore::restore_if_requested(&cfg, &dir))
                    .await??;
            let restored = match &outcome {
                restore::RestoreOutcome::Restored {
                    generation,
                    failed_attempts,
                    ..
                } => {
                    tracing::info!(generation, "data directory restored from backup");
                    seed_restore_failures += u64::from(*failed_attempts);
                    true
                }
                restore::RestoreOutcome::SeedFailed { attempts, .. } => {
                    seed_restore_failures += u64::from(*attempts);
                    false
                }
                _ => false,
            };
            if req.only {
                tracing::info!(restored, "MAREKVS_RESTORE_ONLY: exiting without serving");
                return Ok(());
            }
        }
    }

    // Storage + engine.
    let mut store_cfg = StoreConfig {
        data_dir,
        node_id,
        ..StoreConfig::default()
    };
    if let Ok(v) = std::env::var("MAREKVS_SHARDS") {
        store_cfg.shard_threads = v.parse().expect("MAREKVS_SHARDS must be a number");
    }
    let store = Store::open(&store_cfg)?;

    // Last-known peer gossip addresses from the previous run: merged into
    // the seed list so a restarted node can rejoin even when the configured
    // seeds are stale (no static IPs / no DNS — e.g. Apple containers hand
    // out a fresh IP on every restart; k8s covers this with DNS seeds).
    let persisted_seeds: Vec<String> = {
        let store = store.clone();
        store
            .run(0, |ctx| match ctx.db.get(&ctx.meta, b"peers:last") {
                Ok(v) => String::from_utf8_lossy(&v)
                    .lines()
                    .map(str::to_owned)
                    .collect(),
                Err(_) => Vec::new(),
            })
            .await
    };
    if !persisted_seeds.is_empty() {
        tracing::info!(
            ?persisted_seeds,
            "merging last-known peer addresses into seeds"
        );
    }
    let mut seeds = env_seeds.clone();
    for p in persisted_seeds {
        if !seeds.contains(&p) {
            seeds.push(p);
        }
    }
    let engine = Engine::new(store.clone());
    engine
        .metrics
        .seed_restore_failures_total
        .inc_by(seed_restore_failures);
    if let Some(cfg) = backup_cfg {
        tracing::info!(
            destination = %cfg.target.describe(),
            prefix = cfg.node_prefix(),
            interval_secs = cfg.interval.as_secs(),
            full_interval_secs = cfg.full_interval.as_secs(),
            retain_generations = cfg.retain_generations,
            "backups enabled"
        );
        engine.backup.configure(cfg, &store.data_dir);
    }
    if let Some(m) = &store.restored {
        engine
            .backup
            .mark_restored(m.completed_unix_ms.unwrap_or(m.started_unix_ms));
    }
    // Binding/descriptor warmer (design/17 availability): pull the hidden
    // registry records + compiled pools onto THIS node while the mesh is
    // healthy, so typed writes keep working here through partitions.
    marekvs_engine::proto::registry::spawn_warmer(engine.clone());
    engine.set_log_reload(
        log_spec,
        Arc::new(move |spec: &str| {
            let f = tracing_subscriber::EnvFilter::try_new(spec).map_err(|e| e.to_string())?;
            log_reload.reload(f).map_err(|e| e.to_string())
        }),
    );

    // Cluster membership.
    let cluster = Cluster::spawn(ClusterConfig {
        node_id,
        cluster_name: env_or("MAREKVS_CLUSTER", "marekvs"),
        gossip_listen: gossip_addr,
        gossip_advertise,
        mesh_advertise,
        resp_advertise,
        seeds,
        replicas_n,
        gossip_interval: Duration::from_millis(500),
    })
    .await?;

    // Persist every OTHER member's gossip address on view changes — the
    // "peers:last" fallback seeds read at boot (see above).
    {
        let cluster = cluster.clone();
        let store = store.clone();
        tokio::spawn(async move {
            let mut watch = cluster.watch();
            let mut last: String = String::new();
            loop {
                if watch.changed().await.is_err() {
                    return;
                }
                let view = cluster.view();
                let mut addrs: Vec<String> = view
                    .members
                    .iter()
                    .filter(|m| m.node != node_id)
                    .map(|m| m.gossip_addr.to_string())
                    .collect();
                addrs.sort();
                addrs.dedup();
                let joined = addrs.join("\n");
                if joined.is_empty() || joined == last {
                    continue;
                }
                last = joined.clone();
                store
                    .run(0, move |ctx| {
                        let _ =
                            ctx.db
                                .put(&ctx.meta, b"peers:last", joined.as_bytes(), Duration::ZERO);
                    })
                    .await;
            }
        });
    }

    // Replication over the peer mesh.
    let mesh_listener = TcpListener::bind(mesh_addr).await?;
    // Standalone = statically configured single node (no seeds, N=1): only
    // then may the replication ring skip buffering (see ring.rs).
    let standalone_cfg = seeds_empty && replicas_n <= 1;
    let repl = ReplEngine::start(
        store.clone(),
        engine.clone(),
        cluster.clone(),
        mesh_listener,
        standalone_cfg,
    )
    .await;

    // INFO replication: seed mode (plan 02).
    {
        let repl = repl.clone();
        engine.set_replication_info(Arc::new(move || repl.seed_info()));
    }

    // INFO cluster section.
    {
        let cluster = cluster.clone();
        engine.set_cluster_info(Arc::new(move || {
            let s = cluster.cluster_stats();
            format!(
                "cluster_enabled:1\r\ncluster_members:{}\r\ncluster_degraded:{}\r\n\
                 underreplicated_partitions:{}\r\neffective_rf_min:{}\r\n",
                s.members, s.degraded as u8, s.underreplicated_partitions, s.effective_rf_min
            )
        }));
    }

    // Placement at a backup's cut, recorded in its catalog for restore
    // pre-checks and for bootstrap-from-checkpoint (plan 02); `serving` gates
    // scheduled backups.
    {
        let cluster = cluster.clone();
        let metrics_engine = engine.clone();
        engine.backup.set_cluster_snapshot(Arc::new(move || {
            let view = cluster.view();
            marekvs_engine::backup::catalog::ClusterSnapshot {
                replicas_n: cluster.replicas_n,
                members: view
                    .members
                    .iter()
                    .map(|m| marekvs_engine::backup::catalog::MemberRec {
                        node: m.node,
                        zone: m.zone.clone(),
                        phase: m.phase.as_str().to_string(),
                    })
                    .collect(),
                owned_pids: cluster.owned_pids(),
                serving: cluster.phase() == NodePhase::Active
                    && metrics_engine.metrics.rejoin_active.get() == 0
                    && metrics_engine.metrics.seed_active.get() == 0,
            }
        }));
    }

    // CLUSTER SLOTS/NODES topology provider (design/15).
    {
        let cluster = cluster.clone();
        engine.set_cluster_topology(Arc::new(move || {
            let view = cluster.view();
            let n = cluster.replicas_n;
            let nodes = view
                .members
                .iter()
                .map(|m| marekvs_engine::TopologyNode {
                    id: m.node,
                    resp_addr: m.resp_addr,
                    gossip_port: m.gossip_addr.port(),
                    generation: m.generation,
                    state: m.phase.as_str().to_string(),
                })
                .collect();
            let pid_owners = (0..marekvs_core::PARTITIONS)
                .map(|pid| {
                    let mut owners = view.owners(pid, n);
                    // H1 (first Active owner) first — it is the range master.
                    if let Some(h1) = view.h1(pid, n) {
                        if let Some(pos) = owners.iter().position(|o| *o == h1) {
                            owners.swap(0, pos);
                        }
                    }
                    owners
                })
                .collect();
            marekvs_engine::Topology {
                self_id: node_id,
                epoch: view.epoch,
                nodes,
                pid_owners,
            }
        }));
    }

    // Upstream-Redis replication (REPLICAOF live-migration path). Install the
    // control hook, then bootstrap from MAREKVS_REPLICAOF="host:port" if set.
    {
        let redis_repl = redisrepl::RedisRepl::new(engine.clone(), resp_addr.port());
        engine.set_replicaof(redis_repl.clone());
        if let Ok(target) = std::env::var("MAREKVS_REPLICAOF") {
            let target = target.trim();
            if !target.is_empty() {
                match parse_host_port(target) {
                    Some((host, port)) => {
                        use marekvs_engine::ReplicaOfCtl;
                        redis_repl.replicaof(host, port);
                    }
                    None => tracing::error!(target, "MAREKVS_REPLICAOF must be host:port"),
                }
            }
        }
    }

    // Graceful drain on SIGTERM: enter Leaving (gossiped; peers stop
    // targeting us), then hold until the replication ring is fully shipped —
    // exiting with unshipped entries strands acked writes on this node only
    // (chaos finding; the boot re-offer is the backstop, but a removed node
    // never boots again). Bounded by a hard cap for hung peers.
    {
        let cluster = cluster.clone();
        let repl = repl.clone();
        let engine = engine.clone();
        tokio::spawn(async move {
            let mut sigterm =
                tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
                    .expect("sigterm handler");
            sigterm.recv().await;
            tracing::info!("SIGTERM: entering Leaving phase");
            cluster.set_phase(NodePhase::Leaving).await;
            // Minimum window for the phase to gossip out.
            tokio::time::sleep(Duration::from_secs(2)).await;
            let deadline = tokio::time::Instant::now() + Duration::from_secs(7);
            loop {
                let backlog = repl.pending_backlog();
                if backlog == 0 || tokio::time::Instant::now() >= deadline {
                    tracing::info!(backlog, "drain complete; exiting");
                    break;
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            // A running backup uploads from the database about to close and
            // holds its deletion pause: cancel it first. Bounded, like the
            // close, by the pod's termination grace period.
            engine.backup.shutdown(Duration::from_secs(10)).await;
            close_storage(&engine).await;
            std::process::exit(0);
        });
    }

    // Probes + Prometheus metrics (design/07): started BEFORE the join gate
    // and the RESP listener — /ready and /metrics (join_gate_pending_pids)
    // must be observable WHILE a long bootstrap holds the node Joining, or
    // kubelet and operators watch a black box.
    {
        let http_listener = TcpListener::bind(metrics_addr).await?;
        tracing::info!(%metrics_addr, "probes + metrics listening");
        let engine = engine.clone();
        let cluster = cluster.clone();
        tokio::spawn(async move {
            if let Err(e) = http::serve(http_listener, engine, cluster).await {
                tracing::error!(?e, "http probe server exited");
            }
        });
    }

    // Join sequence (design/06): give gossip a moment to find peers, then
    // hold phase Joining — invisible to HRW, /ready 503 — until every
    // future-owned partition is bootstrapped (or the cluster is confirmed
    // cold/empty). The old fixed 2 s sleep let a scale-up node go Active
    // with an empty store: HRW immediately routed ~1/n of partitions to it
    // and its reads AND other nodes' read-throughs served nils until AE.
    tokio::time::sleep(Duration::from_secs(2)).await;
    if standalone_cfg {
        cluster.set_phase(NodePhase::Active).await;
        repl.mark_join_complete().await;
    } else {
        // 0 = wait forever (default): a node that cannot finish bootstrap
        // must stay unready rather than serve empty reads. The env is an
        // operator escape hatch, not a normal path.
        let timeout_secs: u64 = env_or("MAREKVS_JOIN_TIMEOUT_SECS", "0").parse()?;
        let timeout = (timeout_secs > 0).then(|| Duration::from_secs(timeout_secs));
        if !repl.wait_join_ready(timeout).await {
            tracing::error!(
                timeout_secs,
                "JOIN GATE TIMEOUT: going Active with incomplete bootstrap — \
                 reads may be empty/stale until anti-entropy converges"
            );
            engine.metrics.join_gate_timeouts_total.inc();
            // Never go Active as an authority for unverified checkpoint data:
            // drop it first (empty partitions are what a timeout means).
            if repl.seed_active()
                && !repl
                    .abandon_seed(marekvs_repl::seed::Demotion::Timeout)
                    .await
            {
                // Unverified seed data could not be dropped: going Active
                // would serve it. Exit instead (the restart resumes seed
                // mode and retries the drop).
                anyhow::bail!(
                    "join gate timeout in seed mode: unverified partitions could not be \
                     dropped; refusing to go Active"
                );
            }
        }
        cluster.set_phase(NodePhase::Active).await;
        // Join complete: clear the crash-resume marker so a later healthy
        // restart recovers via ring resume + AE, not a re-bootstrap.
        repl.mark_join_complete().await;
        // Writes that landed on donors during the join are healed by the
        // regular AE rounds (≤ ~15 s, bounded AP staleness) — see the note
        // in marekvs-repl on why an eager per-pid AE kick was reverted.
    }

    // Scheduled backups (no-op unless MAREKVS_BACKUP_INTERVAL_SECS > 0).
    marekvs_engine::backup::spawn_scheduler(engine.clone());

    // RESP frontend — only after Active (readiness = port open).
    let listener = TcpListener::bind(resp_addr).await?;
    engine
        .tcp_port
        .store(resp_addr.port(), std::sync::atomic::Ordering::Relaxed);
    tracing::info!(%resp_addr, "ready to serve");
    let session_ids = Arc::new(AtomicU64::new(1));
    loop {
        let (socket, addr) = listener.accept().await?;
        let engine = engine.clone();
        let id = session_ids.fetch_add(1, Ordering::Relaxed);
        tokio::spawn(async move {
            engine
                .clients
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            engine.metrics.connections_accepted_total.inc();
            if let Err(e) = serve_client(engine.clone(), socket, id).await {
                tracing::debug!(%addr, ?e, "client connection ended");
            }
            engine
                .clients
                .fetch_sub(1, std::sync::atomic::Ordering::Relaxed);
            engine.metrics.connections_closed_total.inc();
        });
    }
}

/// Point `TMPDIR` at `<data_dir>/tmp` (unless the operator set it) and clear
/// what a crashed backup left there.
///
/// ondaDB stages an object-store checkpoint's MANIFEST in the system temp
/// directory, and the production image has no `/tmp` and a root filesystem the
/// server's uid cannot write, so without this every backup fails before its
/// first upload.
fn prepare_scratch_dir(data_dir: &std::path::Path) -> anyhow::Result<Option<std::path::PathBuf>> {
    if std::env::var_os("TMPDIR").is_some() {
        return Ok(None);
    }
    let dir = marekvs_engine::backup::target::scratch_dir(data_dir);
    std::fs::create_dir_all(&dir)?;
    if let Ok(entries) = std::fs::read_dir(&dir) {
        for e in entries.flatten() {
            if e.file_name().to_string_lossy().starts_with("ondadb-") {
                let _ = std::fs::remove_dir_all(e.path());
            }
        }
    }
    // SAFETY (soundness of set_var): called from `main` before the tokio
    // runtime or any other thread exists, so nothing reads the environment
    // concurrently.
    std::env::set_var("TMPDIR", &dir);
    Ok(Some(dir))
}

/// Batchable = parallel-safe data command (see `Engine::parallel_safe`).
/// Close ondaDB cleanly before the process exits.
///
/// **Both exit paths in this binary are `std::process::exit`, which runs no
/// destructors** — so `Store::drop`, and with it `db.close()`, never ran. Every
/// shutdown therefore left the memtable unflushed and the manifest unpersisted,
/// relying on WAL replay at the next open, and made
/// `MAREKVS_FINISH_COMPACTIONS_ON_CLOSE` a setting with nothing to act on.
/// Measured before this: a node holding 1.97 GB of compaction debt with the
/// flag ON shut down in 2.02 s, exactly like the flag off — draining 2 GB
/// cannot happen in 20 ms.
///
/// `DB::close` takes `&self` and is idempotent (an internal `closing` swap), so
/// calling it here is safe even though `Store::drop` may also run later.
///
/// Bounded, because the close is what the k8s grace period has to accommodate:
/// `terminationGracePeriodSeconds: 60` less the ~9 s this handler already spends
/// gossiping and draining. Overrunning the budget and being SIGKILLed mid-close
/// is worse than abandoning the close — an abandoned one costs a WAL replay,
/// which is what happened on every shutdown before this anyway.
async fn close_storage(engine: &Arc<Engine>) {
    // Refuse client writes first so the flush this close is about is not racing
    // a fresh stream of commits. Peers, AE and bootstrap are already handled by
    // the Leaving phase and the ring drain above.
    // `shutting_down`, not `write_stopped`: the disk guard owns the latter
    // and clears it within 2 s whenever the disk is below low water.
    engine
        .shutting_down
        .store(true, std::sync::atomic::Ordering::Relaxed);

    let budget = marekvs_engine::store::close_timeout();
    let secs = budget.as_secs();
    let store = engine.store.clone();
    let started = std::time::Instant::now();
    // spawn_blocking: Store::close waits for an in-flight reclaim call (a
    // compact_range ondaDB's close would not wait for), then DB::close parks
    // on the flush queue and joins the ondaDB worker threads — none of which
    // may happen on a runtime worker. The outer timeout bounds the two
    // together; a reclaim call still running at the deadline means the
    // database is left open and the WAL replays at the next start.
    // Half the budget for the reclaim wait, so a long compact_range cannot
    // leave db.close() (the memtable flush this close exists for) no time.
    let close = tokio::task::spawn_blocking(move || store.close(budget / 2));
    match tokio::time::timeout(budget, close).await {
        Ok(Ok(Ok(()))) => {
            tracing::info!(
                elapsed_ms = started.elapsed().as_millis() as u64,
                "storage closed"
            )
        }
        Ok(Ok(Err(e))) => tracing::error!(%e, "storage close failed; exiting anyway"),
        Ok(Err(e)) => tracing::error!(%e, "storage close task panicked; exiting anyway"),
        Err(_) => tracing::warn!(
            timeout_secs = secs,
            "storage close exceeded its budget; exiting and leaving the WAL to replay"
        ),
    }
}

fn is_batchable(args: &[Vec<u8>]) -> bool {
    let Some(name) = args.first() else {
        return false;
    };
    // Uppercase without allocating for the common already-upper case.
    if name.len() > 16 {
        return false;
    }
    let mut upper = [0u8; 16];
    for (i, b) in name.iter().enumerate() {
        upper[i] = b.to_ascii_uppercase();
    }
    let Ok(name) = std::str::from_utf8(&upper[..name.len()]) else {
        return false;
    };
    Engine::parallel_safe(name)
}

/// Write everything in `out` to the client and empty it, keeping its
/// allocation for the next write unless it grew past `max_retain`.
async fn write_reply(
    engine: &Engine,
    socket: &mut TcpStream,
    out: &mut ReplyBuf,
    max_retain: usize,
) -> std::io::Result<()> {
    engine
        .metrics
        .net_output_bytes_total
        .inc_by(out.len() as u64);
    socket.write_all(out.as_slice()).await?;
    out.reset(max_retain);
    Ok(())
}

async fn serve_client(engine: Arc<Engine>, mut socket: TcpStream, id: u64) -> anyhow::Result<()> {
    socket.set_nodelay(true)?;
    let (push_tx, mut push_rx) = mpsc::unbounded_channel();
    let mut sess = Session::new(id, push_tx);
    sess.authenticated = engine.requirepass.read().is_empty();
    let mut parser = RespParser::new();
    let mut out = ReplyBuf::new(false);
    let mut buf = vec![0u8; 64 * 1024];

    loop {
        tokio::select! {
            n = socket.read(&mut buf) => {
                let n = n?;
                if n == 0 {
                    break;
                }
                engine.metrics.net_input_bytes_total.inc_by(n as u64);
                parser.feed(&buf[..n]);
                // Drain every complete command first so pipelined batches
                // can fan out across shards instead of paying one serial
                // shard round-trip each (the pipeline-16 gap in bench/).
                let mut pending: std::collections::VecDeque<Vec<Vec<u8>>> =
                    std::collections::VecDeque::new();
                loop {
                    match parser.next_command() {
                        Ok(Some(args)) => pending.push_back(args),
                        Ok(None) => break,
                        Err(e) => {
                            out.error(&format!("ERR Protocol error: {e:?}"));
                            write_reply(&engine, &mut socket, &mut out, REPLY_RETAIN_BYTES).await?;
                            return Ok(());
                        }
                    }
                }
                while let Some(args) = pending.pop_front() {
                    out.resp3 = sess.resp3;
                    let batchable = sess.authenticated
                        && sess.multi.is_none()
                        && sess.sub_count() == 0
                        && !pending.is_empty()
                        && is_batchable(&args);
                    if !batchable {
                        engine.dispatch(&mut sess, args, &mut out).await;
                        if sess.should_close {
                            write_reply(&engine, &mut socket, &mut out, REPLY_RETAIN_BYTES).await?;
                            return Ok(());
                        }
                        continue;
                    }
                    // Greedy batch: consecutive parallel-safe commands whose
                    // argument sets are pairwise disjoint (same-key commands
                    // stay ordered by cutting the batch — per-key ordering
                    // and read-your-writes are preserved).
                    let mut batch = vec![args];
                    let mut seen: std::collections::HashSet<Vec<u8>> =
                        batch[0][1..].iter().cloned().collect();
                    while let Some(next) = pending.front() {
                        if !is_batchable(next)
                            || next[1..].iter().any(|a| seen.contains(a))
                        {
                            break;
                        }
                        seen.extend(next[1..].iter().cloned());
                        batch.push(pending.pop_front().unwrap());
                    }
                    if batch.len() == 1 {
                        engine.dispatch(&mut sess, batch.pop().unwrap(), &mut out).await;
                        continue;
                    }
                    let mut tasks = tokio::task::JoinSet::new();
                    for (i, cmd) in batch.into_iter().enumerate() {
                        let engine = engine.clone();
                        let resp3 = sess.resp3;
                        tasks.spawn(async move { (i, engine.dispatch_data(resp3, cmd).await) });
                    }
                    let mut replies: Vec<Option<Vec<u8>>> = Vec::new();
                    while let Some(Ok((i, bytes))) = tasks.join_next().await {
                        if replies.len() <= i {
                            replies.resize(i + 1, None);
                        }
                        replies[i] = Some(bytes);
                    }
                    for r in replies.into_iter().flatten() {
                        out.extend_raw(&r);
                    }
                }
                if !out.is_empty() {
                    write_reply(&engine, &mut socket, &mut out, REPLY_RETAIN_BYTES).await?;
                }
            }
            Some(msg) = push_rx.recv() => {
                // Built per message and not retained: most connections never
                // subscribe, and an idle one should not pin a second buffer.
                let mut push = ReplyBuf::new(sess.resp3);
                match &msg.pattern {
                    None => {
                        push.push(3);
                        push.bulk_str("message");
                        push.bulk(&msg.channel);
                        push.bulk(&msg.payload);
                    }
                    Some(pat) => {
                        push.push(4);
                        push.bulk_str("pmessage");
                        push.bulk(pat);
                        push.bulk(&msg.channel);
                        push.bulk(&msg.payload);
                    }
                }
                write_reply(&engine, &mut socket, &mut push, 0).await?;
            }
        }
    }

    engine.pubsub.drop_session(sess.id, &sess.subs, &sess.psubs);
    Ok(())
}
