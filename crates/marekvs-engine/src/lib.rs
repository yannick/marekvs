//! marekvs-engine — command engine: shard-threaded storage over ondaDB plus
//! the Redis command families (design/01, design/03).

pub mod backup;
pub mod cmd;
pub mod metrics;
pub mod mirror;
pub mod proto;
pub mod pubsub;
pub mod reply;
pub mod seed;
pub mod store;
pub mod topology;

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use marekvs_resp::ReplyBuf;
use pubsub::{PubMessage, PubSub};
use store::Store;
use tokio::sync::mpsc::UnboundedSender;

pub use topology::{RouteFn, Topology, TopologyFn, TopologyNode};

/// Read-through hook installed by the replication layer: fetch `userkey`
/// (string + collection records) from a home replica into the local store.
/// Returns true if anything was fetched (caller re-reads locally).
pub trait ReadThrough: Send + Sync {
    fn fetch<'a>(&'a self, userkey: &'a [u8]) -> Pin<Box<dyn Future<Output = bool> + Send + 'a>>;
}

/// A successful budget grant (design/13): what BG.RESERVE returns and what
/// forwarded grants carry back over the mesh.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BudgetGrant {
    /// Client-facing token id (`gen-hlc-node-epoch`, hex).
    pub token: String,
    pub amount: u64,
    /// Absolute wall-clock deadline stamped by the ISSUER's clock.
    pub deadline_ms: u64,
}

/// Error surface shared by local and forwarded budget operations.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BudgetErr {
    /// No reachable escrow can cover the reservation (fail closed).
    Exhausted,
    NoBudget,
    /// Transient: boot fence unsatisfied / issuer unreachable — retry.
    TryAgain(&'static str),
    TokenExpired,
    TokenUsed,
    Other(String),
}

impl BudgetErr {
    pub fn reply(&self) -> crate::reply::Reply {
        use crate::reply::Reply;
        match self {
            BudgetErr::Exhausted => {
                Reply::err("BUDGETEXHAUSTED insufficient reservable funds; retry later")
            }
            BudgetErr::NoBudget => Reply::err("NOBUDGET no such budget"),
            BudgetErr::TryAgain(why) => Reply::err(format!("TRYAGAIN {why}")),
            BudgetErr::TokenExpired => {
                Reply::err("TOKENEXPIRED token past its deadline or from an old generation")
            }
            BudgetErr::TokenUsed => Reply::err("TOKENUSED token already committed or released"),
            BudgetErr::Other(msg) => Reply::err(msg.clone()),
        }
    }
}

/// Budget peer surface installed by the replication layer (design/13):
/// forward grants/closes to the node that can safely execute them, and
/// fetch a budget's records for the boot grant-fence. Absent in embedded /
/// single-node use — handlers then act purely locally.
pub trait BudgetPeer: Send + Sync {
    /// Ask `node` to grant from ITS OWN escrow slot.
    fn reserve_remote<'a>(
        &'a self,
        node: u16,
        key: &'a [u8],
        amount: u64,
        ttl_ms: u64,
        reqid: u64,
    ) -> Pin<Box<dyn Future<Output = Result<BudgetGrant, BudgetErr>> + Send + 'a>>;
    /// Forward COMMIT/RELEASE/DRAW to the token's issuer. `draw` Some(n) =
    /// incremental draw; `release` = RELEASE; else COMMIT with `spent`
    /// (None = accept whatever was drawn). Returns the credited (or, for
    /// draws, remaining) amount.
    fn close_remote<'a>(
        &'a self,
        node: u16,
        key: &'a [u8],
        token: &'a [u8],
        spent: Option<u64>,
        draw: Option<u64>,
        release: bool,
    ) -> Pin<Box<dyn Future<Output = Result<u64, BudgetErr>> + Send + 'a>>;
    /// Fetch the budget collection from a reachable home replica (boot
    /// grant-fence). Returns true when a fetch succeeded.
    fn fetch_budget<'a>(&'a self, key: &'a [u8])
        -> Pin<Box<dyn Future<Output = bool> + Send + 'a>>;
    /// Current home owners of the key's partition (BG.CREATE's default
    /// escrow split). Empty = caller falls back to self only.
    fn owners_for(&self, key: &[u8]) -> Vec<u16>;
}

/// Why a forwarded consumer-group command did not run on its target.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ForwardErr {
    /// The request could not be sent (no connection to the target). Nothing
    /// ran there; the caller runs the command locally.
    Unreachable,
    /// The request was sent but no answer came in time. It may have run.
    Timeout,
}

/// Routing for stream consumer-group commands, installed by the replication
/// layer (docs/data-model.md §Consumer groups). Every command that reads or
/// writes group state runs on the stream partition's **primary home**, so
/// consumers attached to different nodes are still served from one cursor
/// and one pending list. Absent in embedded / single-node use.
pub trait GroupRouter: Send + Sync {
    /// The node that should run consumer-group commands for `key`, when that
    /// is not this node and the node can take them. `None` = run locally.
    fn route(&self, key: &[u8]) -> Option<u16>;
    /// Whether this node may write consumer-group records: every member of
    /// the cluster has shown it understands them (`features::STREAM_GROUPS`).
    /// An older node would merge them as plain LWW and diverge.
    fn writable(&self) -> bool;
    /// Run `args` on `node` and return its reply.
    fn forward<'a>(
        &'a self,
        node: u16,
        args: Vec<Vec<u8>>,
    ) -> Pin<Box<dyn Future<Output = Result<crate::reply::Reply, ForwardErr>> + Send + 'a>>;
}

/// Ring-publish hook for the durable-before-publish budget write pipeline
/// (design/13): the repl layer pushes these (ikey, value) pairs into the
/// replication ring AFTER the WAL sync. Installed next to the commit hook.
pub type BudgetPublishFn = Arc<dyn Fn(Vec<(Vec<u8>, Vec<u8>)>) + Send + Sync>;

/// Control surface for following an upstream *Redis* master (the `REPLICAOF`
/// live-migration path). Installed by the server via
/// [`Engine::set_replicaof`], kept as a trait so `marekvs-engine` need not
/// depend on the server's tokio replication code — the same indirection the
/// `cluster_info` hook uses.
pub trait ReplicaOfCtl: Send + Sync {
    /// Start, or restart against a new target, following `host:port`.
    fn replicaof(&self, host: String, port: u16);
    /// Stop following but keep all data (`REPLICAOF NO ONE`).
    fn stop(&self);
    /// Current status for the `INFO replication` section.
    fn info(&self) -> ReplicaOfInfo;
}

/// Log-filter reload hook: applies a tracing filter spec to the live
/// subscriber (`CONFIG SET loglevel`).
pub type LogReloadFn = Arc<dyn Fn(&str) -> Result<(), String> + Send + Sync>;

/// Snapshot of upstream-replication status for `INFO replication`.
#[derive(Default)]
pub struct ReplicaOfInfo {
    /// True while a master is configured (role reports `slave`).
    pub active: bool,
    /// Pre-formatted `key:value\r\n` lines to splice into the section.
    pub lines: String,
}

/// Per-connection state, owned by the server's connection task.
pub struct Session {
    pub id: u64,
    pub resp3: bool,
    pub name: String,
    pub subs: Vec<Vec<u8>>,
    pub psubs: Vec<Vec<u8>>,
    pub push_tx: UnboundedSender<PubMessage>,
    pub authenticated: bool,
    pub should_close: bool,
    /// MULTI queue (v1.1): Some = transaction open; the bool flags a queueing
    /// error (EXEC must abort).
    pub multi: Option<(Vec<Vec<Vec<u8>>>, bool)>,
    /// Internal apply path (REPLICAOF upstream writes): exempt from client
    /// guards like the disk write-stop — refusing applies would silently
    /// diverge a follower, and convergent merges are how the node heals.
    pub internal: bool,
    /// The connection identified itself as a Redis Cluster client (it asked
    /// for the slot map with `CLUSTER SLOTS`/`SHARDS`/`NODES`, or sent
    /// `READONLY`/`READWRITE`/`ASKING`): keyed commands for partitions this
    /// node does not own get `-MOVED` (design/15). Cleared by `RESET`.
    pub cluster_client: bool,
}

impl Session {
    pub fn new(id: u64, push_tx: UnboundedSender<PubMessage>) -> Self {
        Self {
            id,
            resp3: false,
            name: String::new(),
            subs: Vec::new(),
            psubs: Vec::new(),
            push_tx,
            authenticated: true,
            should_close: false,
            multi: None,
            internal: false,
            cluster_client: false,
        }
    }

    pub fn sub_count(&self) -> usize {
        self.subs.len() + self.psubs.len()
    }
}

pub struct Engine {
    pub diff: cmd::diff::pool::DiffState,
    pub store: Arc<Store>,
    pub pubsub: Arc<PubSub>,
    pub read_through: parking_lot::RwLock<Option<Arc<dyn ReadThrough>>>,
    /// Password for AUTH; empty = auth disabled. Seeded from
    /// `MAREKVS_REQUIREPASS`, live-settable via `CONFIG SET requirepass`
    /// (Redis semantics: already-authenticated sessions stay authenticated;
    /// the env value is re-applied on restart).
    pub requirepass: parking_lot::RwLock<String>,
    /// EVAL/EVALSHA wall-clock budget in ms. Seeded from
    /// `MAREKVS_SCRIPT_TIME_LIMIT_MS`, live-settable via
    /// `CONFIG SET lua-time-limit` (alias `busy-reply-threshold`).
    pub script_time_limit_ms: std::sync::atomic::AtomicU64,
    /// Live log-filter reload hook installed by the server
    /// (`CONFIG SET loglevel`); absent in embedded/test use.
    pub log_reload: parking_lot::RwLock<Option<LogReloadFn>>,
    /// Currently applied log-filter directives (`CONFIG GET loglevel`).
    pub log_filter: parking_lot::RwLock<String>,
    pub started_at_ms: u64,
    /// INFO-visible cluster stats provider installed by the server.
    pub cluster_info: parking_lot::RwLock<Option<Arc<dyn Fn() -> String + Send + Sync>>>,
    /// Extra `INFO replication` lines (seed mode, plan 02) installed by the
    /// server; each line ends in `\r\n`.
    pub replication_info: parking_lot::RwLock<Option<Arc<dyn Fn() -> String + Send + Sync>>>,
    /// Topology provider for the CLUSTER command family (design/15),
    /// installed by the server; None in embedded/single-node use — the
    /// CLUSTER family then answers KEYSLOT only and errors otherwise.
    pub cluster_topology: parking_lot::RwLock<Option<TopologyFn>>,
    /// Per-pid MOVED lookup (design/15), installed with the topology
    /// provider; None = never redirect.
    pub cluster_route: parking_lot::RwLock<Option<RouteFn>>,
    /// `MAREKVS_CLUSTER_REDIRECTS` (default on), live-settable via
    /// `CONFIG SET cluster-redirects`: whether cluster clients get `-MOVED`
    /// for keys this node does not own. Off = every node serves every key
    /// to everyone through read-through, as before redirects existed.
    pub cluster_redirects: std::sync::atomic::AtomicBool,
    /// Upstream-Redis replication control (REPLICAOF), installed by the server.
    pub replicaof: parking_lot::RwLock<Option<Arc<dyn ReplicaOfCtl>>>,
    /// Actual RESP listen port (INFO tcp_port), set by the server at boot.
    pub tcp_port: std::sync::atomic::AtomicU16,
    /// Live client-connection count (INFO connected_clients), maintained by
    /// the server's connection loop.
    pub clients: std::sync::atomic::AtomicI64,
    /// Disk high-water write stop (design item: disk-full is THE
    /// unrecoverable LSM failure — ondadb write errors wedge the node
    /// mid-compaction). Set/cleared with hysteresis by the stats task;
    /// checked in cmd::dispatch for client write commands only — peer
    /// replication, AE and bootstrap apply via `apply_op_from` (bypasses
    /// dispatch) and REPLICAOF applies with `Session.internal`.
    pub write_stopped: Arc<std::sync::atomic::AtomicBool>,
    /// Set once by a shutdown (SIGTERM or `SHUTDOWN`) before storage closes;
    /// never cleared. Refuses client writes like
    /// [`write_stopped`](Self::write_stopped) but is a separate flag because
    /// the disk guard owns that one and clears it every 2 s when the disk is
    /// below its low-water mark — which used to undo the shutdown's write
    /// refusal while the close was still flushing.
    pub shutting_down: std::sync::atomic::AtomicBool,
    /// Compaction-debt write stop. Same mechanism and the same exemptions as
    /// [`write_stopped`](Self::write_stopped), a different cause.
    ///
    /// ondaDB 0.8.0 paces writers against compaction debt: past
    /// `soft_pending_compaction_bytes` each commit is delayed, and past
    /// `hard_pending_compaction_bytes` a commit **blocks until a compaction
    /// completes**. That block lands inside `db.put`/commit on a *shard thread*,
    /// which is marekvs' serialization point — so it head-of-line blocks every
    /// pid on that shard, `Store::run` awaits its oneshot with no timeout, and
    /// once the shard's bounded queue fills, `Store::spawn_on` blocks a tokio
    /// worker too. Correct backpressure, but it reaches clients as an opaque
    /// latency cliff.
    ///
    /// So marekvs stops client writes cleanly *below* ondaDB's hard ceiling and
    /// says why. Set/cleared with hysteresis by the repl stats task.
    pub compaction_stopped: Arc<std::sync::atomic::AtomicBool>,
    /// Every peer in the current view announces `features::COUNTER_FIELD`
    /// (T2-12), so HINCRBY may write counter-valued hash fields.
    ///
    /// False until the replication layer proves it: a pre-T2-12 node decodes
    /// the record type as `String` and would render the counter payload to a
    /// client as opaque bytes, so a single un-upgraded peer keeps the whole
    /// cluster on the old LWW behaviour. Set by the repl stats task.
    pub counter_fields: std::sync::atomic::AtomicBool,
    /// Where consumer-group commands run (see [`GroupRouter`]).
    pub group_router: parking_lot::RwLock<Option<Arc<dyn GroupRouter>>>,
    /// Stable per-boot run id (40 hex chars, Redis convention).
    pub run_id: String,
    /// Prometheus registry + handles (design/07 §Observability).
    pub metrics: metrics::Metrics,
    /// Lua script cache: sha1 hex → source (design/11; also persisted as
    /// hidden replicated system records for cross-node EVALSHA).
    pub scripts: parking_lot::RwLock<std::collections::HashMap<String, String>>,
    /// Budget ring-publish hook (durable-before-publish pipeline, design/13).
    pub budget_publish: parking_lot::RwLock<Option<BudgetPublishFn>>,
    /// Budget peer surface (grant forwarding / issuer routing / boot fence).
    pub budget_peer: parking_lot::RwLock<Option<Arc<dyn BudgetPeer>>>,
    /// BG.RESERVE default TTL when the client passes none.
    pub budget_default_ttl_ms: std::sync::atomic::AtomicU64,
    /// Upper bound on client-requested token TTLs.
    pub budget_max_ttl_ms: std::sync::atomic::AtomicU64,
    /// Clock-skew grace added to a token deadline before the issuer
    /// auto-reclaims it.
    pub budget_reclaim_grace_ms: std::sync::atomic::AtomicU64,
    /// BG.RESERVE REQID dedup: (budget key, reqid) → grant, issuer-local,
    /// in-memory LRU (crash forgets it; orphans bounded by token deadlines).
    pub budget_reqids: parking_lot::Mutex<cmd::budget::ReqidLru>,
    /// Budgets this boot has cleared the grant-fence for (design/13 fix 4).
    pub budget_grant_ready: parking_lot::Mutex<std::collections::HashSet<Vec<u8>>>,
    /// Protobuf registry/typed-value state (design/17): limits, descriptor-
    /// pool LRU, binding cache.
    pub proto: proto::ProtoState,
    /// Online backups to an object store (plan 01). Unconfigured until the
    /// server calls `configure` with `MAREKVS_BACKUP_URL` set.
    pub backup: backup::BackupManager,
    /// Keys mirrored from an external database: read-only rules and the
    /// `PG.*` control hook.
    pub mirror: mirror::Mirror,
}

fn env_u64(key: &str, default: u64) -> u64 {
    std::env::var(key)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

/// `MAREKVS_CLUSTER_REDIRECTS`: `on`/`off` (also `yes`/`no`, `1`/`0`),
/// default on. An unparseable value keeps the default, loudly.
fn cluster_redirects_from_env() -> bool {
    let Ok(v) = std::env::var("MAREKVS_CLUSTER_REDIRECTS") else {
        return true;
    };
    match cmd::server::parse_switch(&v) {
        Some(b) => b,
        None => {
            tracing::warn!(
                value = %v,
                "MAREKVS_CLUSTER_REDIRECTS must be on or off; keeping the default (on)"
            );
            true
        }
    }
}

impl Engine {
    pub fn new(store: Arc<Store>) -> Arc<Engine> {
        // 40-hex run id from boot time + node id (unique enough per boot;
        // Redis semantics only need it stable for the process lifetime).
        let metrics = metrics::Metrics::new(store.node_id);
        store.maintenance.metrics.register(&metrics.registry);
        store.views.metrics.register(&metrics.registry);
        metrics.observe_format_upgrade(store.format_upgrade.as_ref());
        metrics
            .db_read_profile_enabled
            .set(i64::from(store.db.read_profiling_enabled()));
        let backup = backup::BackupManager::new(&metrics.registry);
        let now = store::now_ms();
        let run_id = format!(
            "{:016x}{:016x}{:08x}",
            now,
            now.rotate_left(29) ^ 0x9e37_79b9_7f4a_7c15,
            store.node_id as u32
        );
        // Shared with the read-view registry: no snapshot is pinned while
        // either write stop is set (see store::read_view).
        let write_stopped = store.views.disk_stop.clone();
        let compaction_stopped = store.views.compaction_stop.clone();
        Arc::new(Engine {
            diff: cmd::diff::pool::DiffState::new(&metrics.registry),
            store,
            pubsub: PubSub::new(),
            read_through: parking_lot::RwLock::new(None),
            requirepass: parking_lot::RwLock::new(
                std::env::var("MAREKVS_REQUIREPASS").unwrap_or_default(),
            ),
            script_time_limit_ms: std::sync::atomic::AtomicU64::new(
                std::env::var("MAREKVS_SCRIPT_TIME_LIMIT_MS")
                    .ok()
                    .and_then(|v| v.parse().ok())
                    .unwrap_or(20),
            ),
            log_reload: parking_lot::RwLock::new(None),
            log_filter: parking_lot::RwLock::new(String::new()),
            started_at_ms: store::now_ms(),
            cluster_info: parking_lot::RwLock::new(None),
            replication_info: parking_lot::RwLock::new(None),
            cluster_topology: parking_lot::RwLock::new(None),
            cluster_route: parking_lot::RwLock::new(None),
            cluster_redirects: std::sync::atomic::AtomicBool::new(cluster_redirects_from_env()),
            replicaof: parking_lot::RwLock::new(None),
            write_stopped,
            shutting_down: std::sync::atomic::AtomicBool::new(false),
            compaction_stopped,
            counter_fields: std::sync::atomic::AtomicBool::new(false),
            group_router: parking_lot::RwLock::new(None),
            tcp_port: std::sync::atomic::AtomicU16::new(6379),
            clients: std::sync::atomic::AtomicI64::new(0),
            metrics,
            run_id,
            scripts: parking_lot::RwLock::new(std::collections::HashMap::new()),
            budget_publish: parking_lot::RwLock::new(None),
            budget_peer: parking_lot::RwLock::new(None),
            budget_default_ttl_ms: std::sync::atomic::AtomicU64::new(env_u64(
                "MAREKVS_BUDGET_DEFAULT_TTL_MS",
                30_000,
            )),
            budget_max_ttl_ms: std::sync::atomic::AtomicU64::new(env_u64(
                "MAREKVS_BUDGET_MAX_TTL_MS",
                3_600_000,
            )),
            budget_reclaim_grace_ms: std::sync::atomic::AtomicU64::new(env_u64(
                "MAREKVS_BUDGET_RECLAIM_GRACE_MS",
                marekvs_core::hlc::MAX_CLOCK_DRIFT_MS,
            )),
            budget_reqids: parking_lot::Mutex::new(cmd::budget::ReqidLru::new(env_u64(
                "MAREKVS_BUDGET_REQID_LRU",
                4096,
            )
                as usize)),
            budget_grant_ready: parking_lot::Mutex::new(std::collections::HashSet::new()),
            proto: proto::ProtoState::from_env(),
            backup,
            mirror: mirror::Mirror::default(),
        })
    }

    pub fn set_budget_publish(&self, f: BudgetPublishFn) {
        *self.budget_publish.write() = Some(f);
    }

    pub fn set_budget_peer(&self, p: Arc<dyn BudgetPeer>) {
        *self.budget_peer.write() = Some(p);
    }

    pub fn set_group_router(&self, r: Arc<dyn GroupRouter>) {
        *self.group_router.write() = Some(r);
    }

    pub fn set_read_through(&self, rt: Arc<dyn ReadThrough>) {
        *self.read_through.write() = Some(rt);
    }

    pub fn set_cluster_info(&self, f: Arc<dyn Fn() -> String + Send + Sync>) {
        *self.cluster_info.write() = Some(f);
    }

    pub fn set_replication_info(&self, f: Arc<dyn Fn() -> String + Send + Sync>) {
        *self.replication_info.write() = Some(f);
    }

    pub fn set_cluster_topology(&self, f: TopologyFn) {
        *self.cluster_topology.write() = Some(f);
    }

    /// Install the per-pid MOVED lookup (see [`RouteFn`]).
    pub fn set_cluster_route(&self, f: RouteFn) {
        *self.cluster_route.write() = Some(f);
    }

    pub fn set_replicaof(&self, ctl: Arc<dyn ReplicaOfCtl>) {
        *self.replicaof.write() = Some(ctl);
    }

    /// Install the live log-filter reload hook (server wires this to the
    /// tracing reload handle) and record the initially applied directives.
    pub fn set_log_reload(&self, initial: String, f: LogReloadFn) {
        *self.log_filter.write() = initial;
        *self.log_reload.write() = Some(f);
    }

    /// Status of upstream-Redis replication for `INFO` (default when unset).
    pub fn replicaof_info(&self) -> ReplicaOfInfo {
        self.replicaof
            .read()
            .as_ref()
            .map(|c| c.info())
            .unwrap_or_default()
    }

    /// Give the replication layer a chance to fetch/refresh this key from a
    /// home replica. The hook itself decides based on ownership, local
    /// presence, and lease freshness (design/04 §Read path) — the engine
    /// just offers the opportunity before serving a read.
    pub async fn ensure_local(&self, userkey: &[u8]) {
        let rt = self.read_through.read().clone();
        if let Some(rt) = rt {
            rt.fetch(userkey).await;
        }
    }

    /// Commands refused while the disk write-stop is engaged. ALL mutating
    /// commands, deliberately including DEL/UNLINK/EXPIRE/FLUSHALL: LSM
    /// deletes write tombstones and GROW disk until compaction reclaims —
    /// the escape hatch at high-water is operator action (grow the volume),
    /// not more writes. EVAL/EVALSHA may write (Redis blocks them under OOM
    /// for the same reason).
    pub fn is_write_command(name: &str) -> bool {
        matches!(
            name,
            "DIFF.SNAPSHOT"
                | "DIFF.FORK"
                | "DIFF.COMPARE"
                | "DIFF.IMPORT"
                | "DIFF.DECIDE"
                | "DIFF.APPLY"
                | "DIFF.MERGE3"
                | "SET"
                | "SETNX"
                | "SETEX"
                | "PSETEX"
                | "GETSET"
                | "GETDEL"
                | "GETEX"
                | "APPEND"
                | "INCR"
                | "DECR"
                | "INCRBY"
                | "DECRBY"
                | "INCRBYFLOAT"
                | "MSET"
                | "MSETNX"
                | "SETRANGE"
                | "DEL"
                | "UNLINK"
                | "FLUSHALL"
                | "FLUSHDB"
                | "EXPIRE"
                | "PEXPIRE"
                | "EXPIREAT"
                | "PEXPIREAT"
                | "EXPIREMEMBER"
                | "EXPIREMEMBERAT"
                | "PEXPIREMEMBERAT"
                | "PERSIST"
                | "RENAME"
                | "RENAMENX"
                | "COPY"
                | "HSET"
                | "HSETNX"
                | "HMSET"
                | "HDEL"
                | "HGETDEL"
                | "HEXPIRE"
                | "HPEXPIRE"
                | "HEXPIREAT"
                | "HPEXPIREAT"
                | "HPERSIST"
                | "HGETEX"
                | "HSETEX"
                | "HINCRBY"
                | "HINCRBYFLOAT"
                | "SADD"
                | "SREM"
                | "SPOP"
                | "SMOVE"
                | "SUNIONSTORE"
                | "SINTERSTORE"
                | "SDIFFSTORE"
                | "ZADD"
                | "ZINCRBY"
                | "ZREM"
                | "ZPOPMIN"
                | "ZPOPMAX"
                | "BZPOPMIN"
                | "BZPOPMAX"
                | "ZMPOP"
                | "BZMPOP"
                | "ZRANGESTORE"
                | "ZREMRANGEBYSCORE"
                | "ZREMRANGEBYRANK"
                | "ZREMRANGEBYLEX"
                | "ZUNIONSTORE"
                | "ZINTERSTORE"
                | "ZDIFFSTORE"
                | "LPUSH"
                | "RPUSH"
                | "LPUSHX"
                | "RPUSHX"
                | "LPOP"
                | "RPOP"
                | "LSET"
                | "LREM"
                | "LTRIM"
                | "LINSERT"
                | "LMOVE"
                | "RPOPLPUSH"
                | "LMPOP"
                | "BLPOP"
                | "BRPOP"
                | "BLMOVE"
                | "BRPOPLPUSH"
                | "BLMPOP"
                | "XADD"
                | "XDEL"
                | "XTRIM"
                | "XSETID"
                | "XGROUP"
                | "XREADGROUP"
                | "XACK"
                | "XCLAIM"
                | "XAUTOCLAIM"
                | "PFADD"
                | "PFMERGE"
                | "EVAL"
                | "EVALSHA"
                | "BG.CREATE"
                | "BG.TOPUP"
                | "BG.RESERVE"
                | "BG.COMMIT"
                | "BG.RELEASE"
                | "BG.DRAW"
                | "BG.RECLAIM"
                | "JSON.SET"
                | "JSON.MSET"
                | "JSON.DEL"
                | "JSON.FORGET"
                | "JSON.NUMINCRBY"
                | "JSON.NUMMULTBY"
                | "JSON.STRAPPEND"
                | "JSON.ARRAPPEND"
                | "JSON.ARRINSERT"
                | "JSON.ARRPOP"
                | "JSON.ARRTRIM"
                | "JSON.TOGGLE"
                | "JSON.CLEAR"
                | "JSON.MERGE"
                | "PROTO.BIND"
                | "PROTO.UNBIND"
                | "PROTO.SET"
                | "PROTO.SETFIELD"
                | "PROTO.CLEARFIELD"
                | "PROTO.SETJSON"
                | "PROTO.HSET"
                | "PROTO.SADD"
        )
    }

    /// Whether a command is safe for concurrent pipeline dispatch: pure data
    /// ops that never read or mutate Session state (no MULTI/pub-sub/HELLO/
    /// AUTH/blocking/etc.). The server fans batches of these out across
    /// shards; per-key ordering still holds because the batcher never puts
    /// two commands that share an argument in the same batch.
    pub fn parallel_safe(name: &str) -> bool {
        matches!(
            name,
            "GET"
                | "SET"
                | "SETNX"
                | "SETEX"
                | "PSETEX"
                | "GETSET"
                | "GETDEL"
                | "GETEX"
                | "APPEND"
                | "STRLEN"
                | "INCR"
                | "DECR"
                | "INCRBY"
                | "DECRBY"
                | "INCRBYFLOAT"
                | "MGET"
                | "MSET"
                | "MSETNX"
                | "SETRANGE"
                | "GETRANGE"
                | "SUBSTR"
                | "DEL"
                | "UNLINK"
                | "EXISTS"
                | "TYPE"
                | "TTL"
                | "PTTL"
                | "EXPIRE"
                | "PEXPIRE"
                | "EXPIREAT"
                | "PEXPIREAT"
                | "EXPIRETIME"
                | "PEXPIRETIME"
                | "EXPIREMEMBER"
                | "EXPIREMEMBERAT"
                | "PEXPIREMEMBERAT"
                | "PFADD"
                | "PFCOUNT"
                | "PFMERGE"
                | "PERSIST"
                | "COPY"
                | "TOUCH"
                | "SADD"
                | "SREM"
                | "SCARD"
                | "SISMEMBER"
                | "SMISMEMBER"
                | "SMEMBERS"
                | "SPOP"
                | "SRANDMEMBER"
                | "SSCAN"
                | "SMOVE"
                | "SUNION"
                | "SINTER"
                | "SDIFF"
                | "SUNIONSTORE"
                | "SINTERSTORE"
                | "SDIFFSTORE"
                | "SINTERCARD"
                | "HSET"
                | "HMSET"
                | "HSETNX"
                | "HGET"
                | "HMGET"
                | "HGETALL"
                | "HDEL"
                | "HGETDEL"
                | "HEXPIRE"
                | "HPEXPIRE"
                | "HEXPIREAT"
                | "HPEXPIREAT"
                | "HTTL"
                | "HPTTL"
                | "HEXPIRETIME"
                | "HPEXPIRETIME"
                | "HPERSIST"
                | "HGETEX"
                | "HSETEX"
                | "HEXISTS"
                | "HLEN"
                | "HKEYS"
                | "HVALS"
                | "HSTRLEN"
                | "HINCRBY"
                | "HINCRBYFLOAT"
                | "HRANDFIELD"
                | "HSCAN"
                | "ZADD"
                | "ZSCORE"
                | "ZMSCORE"
                | "ZCARD"
                | "ZINCRBY"
                | "ZREM"
                | "ZRANGE"
                | "ZRANGEBYSCORE"
                | "ZREVRANGEBYSCORE"
                | "ZREVRANGE"
                | "ZRANK"
                | "ZREVRANK"
                | "ZCOUNT"
                | "ZLEXCOUNT"
                | "ZPOPMIN"
                | "ZPOPMAX"
                | "ZMPOP"
                | "ZRANDMEMBER"
                | "ZRANGESTORE"
                | "ZRANGEBYLEX"
                | "ZREVRANGEBYLEX"
                | "ZREMRANGEBYSCORE"
                | "ZREMRANGEBYRANK"
                | "ZREMRANGEBYLEX"
                | "ZUNION"
                | "ZINTER"
                | "ZDIFF"
                | "ZUNIONSTORE"
                | "ZINTERSTORE"
                | "ZDIFFSTORE"
                | "ZINTERCARD"
                | "ZSCAN"
                | "LPUSH"
                | "RPUSH"
                | "LPUSHX"
                | "RPUSHX"
                | "LPOP"
                | "RPOP"
                | "LLEN"
                | "LRANGE"
                | "LINDEX"
                | "LSET"
                | "LREM"
                | "LTRIM"
                | "LINSERT"
                | "LPOS"
                | "LMOVE"
                | "RPOPLPUSH"
                | "LMPOP"
                | "XADD"
                | "XLEN"
                | "XRANGE"
                | "XREVRANGE"
                | "XDEL"
                | "XTRIM"
                | "XSETID"
                | "XINFO"
                | "XGROUP"
                | "XACK"
                | "XCLAIM"
                | "XAUTOCLAIM"
                | "XPENDING"
                | "BG.RESERVE"
                | "BG.COMMIT"
                | "BG.RELEASE"
                | "BG.DRAW"
                | "BG.INFO"
                | "JSON.SET"
                | "JSON.GET"
                | "JSON.MGET"
                | "JSON.MSET"
                | "JSON.DEL"
                | "JSON.FORGET"
                | "JSON.TYPE"
                | "JSON.NUMINCRBY"
                | "JSON.NUMMULTBY"
                | "JSON.STRAPPEND"
                | "JSON.STRLEN"
                | "JSON.ARRAPPEND"
                | "JSON.ARRINDEX"
                | "JSON.ARRINSERT"
                | "JSON.ARRLEN"
                | "JSON.ARRPOP"
                | "JSON.ARRTRIM"
                | "JSON.OBJKEYS"
                | "JSON.OBJLEN"
                | "JSON.TOGGLE"
                | "JSON.CLEAR"
                | "JSON.MERGE"
                | "JSON.RESP"
                | "PROTO.BIND"
                | "PROTO.UNBIND"
                | "PROTO.SET"
                | "PROTO.SETFIELD"
                | "PROTO.CLEARFIELD"
                | "PROTO.SETJSON"
                | "PROTO.HSET"
                | "PROTO.SADD"
                | "PING"
                | "ECHO"
        )
    }

    /// Dispatch one data command with a throwaway session (used by the
    /// server's concurrent pipeline batcher for `parallel_safe` commands
    /// only). Returns the serialized reply bytes.
    pub async fn dispatch_data(self: &Arc<Self>, resp3: bool, args: Vec<Vec<u8>>) -> Vec<u8> {
        self.dispatch_data_as(resp3, false, args).await
    }

    /// [`dispatch_data`](Self::dispatch_data) for a connection that may be a
    /// cluster client: a batched command gets the same MOVED check as one
    /// the connection runs on its own session.
    pub async fn dispatch_data_as(
        self: &Arc<Self>,
        resp3: bool,
        cluster_client: bool,
        args: Vec<Vec<u8>>,
    ) -> Vec<u8> {
        let (tx, _rx) = tokio::sync::mpsc::unbounded_channel();
        let mut sess = Session::new(u64::MAX, tx);
        sess.resp3 = resp3;
        sess.cluster_client = cluster_client;
        sess.authenticated = true; // batcher only runs on authed connections
        let mut out = ReplyBuf::new(resp3);
        self.dispatch(&mut sess, args, &mut out).await;
        out.take()
    }

    /// Dispatch one parsed command. Writes the reply (or push frames) to `out`.
    pub async fn dispatch(
        self: &Arc<Self>,
        sess: &mut Session,
        args: Vec<Vec<u8>>,
        out: &mut ReplyBuf,
    ) {
        if args.is_empty() {
            return;
        }
        let name = String::from_utf8_lossy(&args[0]).to_uppercase();

        // AUTH / HELLO must work pre-auth.
        if !sess.authenticated && !matches!(name.as_str(), "AUTH" | "HELLO" | "QUIT" | "RESET") {
            out.error("NOAUTH Authentication required.");
            return;
        }

        // MULTI/EXEC (v1.1): queue commands per connection; EXEC runs them
        // sequentially. No atomicity beyond per-key shard serialization —
        // documented in design/03. WATCH is unsupported (no CAS in AP v1.1).
        match name.as_str() {
            "MULTI" => {
                if sess.multi.is_some() {
                    out.error("ERR MULTI calls can not be nested");
                } else {
                    sess.multi = Some((Vec::new(), false));
                    out.simple("OK");
                }
                return;
            }
            "DISCARD" => {
                if sess.multi.take().is_some() {
                    out.simple("OK");
                } else {
                    out.error("ERR DISCARD without MULTI");
                }
                return;
            }
            "WATCH" | "UNWATCH" => {
                out.error("ERR WATCH is not supported (marekvs is AP; no transactional CAS)");
                return;
            }
            "EXEC" => {
                let Some((queued, aborted)) = sess.multi.take() else {
                    out.error("ERR EXEC without MULTI");
                    return;
                };
                if aborted {
                    out.error("EXECABORT Transaction discarded because of previous errors.");
                    return;
                }
                out.array(queued.len());
                for cmd_args in queued {
                    let cmd_name = String::from_utf8_lossy(&cmd_args[0]).to_uppercase();
                    let reply = cmd::dispatch(self, sess, &cmd_name, cmd_args, out).await;
                    reply.write(out);
                }
                return;
            }
            _ if sess.multi.is_some() => {
                // Queue everything else; refuse commands that need the
                // connection out-of-band (pub/sub frames inside EXEC).
                if matches!(
                    name.as_str(),
                    "SUBSCRIBE" | "UNSUBSCRIBE" | "PSUBSCRIBE" | "PUNSUBSCRIBE" | "RESET"
                ) {
                    sess.multi.as_mut().unwrap().1 = true;
                    out.error(&format!("ERR {name} is not allowed in transactions"));
                } else {
                    sess.multi.as_mut().unwrap().0.push(args);
                    out.simple("QUEUED");
                }
                return;
            }
            _ => {}
        }

        // Redis Cluster redirect (design/15), for top-level commands only:
        // MULTI queues returned above, EXEC and Lua run their commands
        // through cmd::dispatch, so neither is ever redirected. Internal
        // sessions (REPLICAOF apply) never identify as cluster clients.
        if sess.cluster_client && !sess.internal {
            if let Some(moved) = cmd::cluster::moved(self, &name, &args) {
                moved.write(out);
                return;
            }
        }

        let start = std::time::Instant::now();
        let reply = cmd::dispatch(self, sess, &name, args, out).await;
        let errored = matches!(reply, crate::reply::Reply::Err(_));
        self.metrics
            .observe_command(&name, start.elapsed().as_secs_f64(), errored);
        reply.write(out);
    }
}

#[cfg(test)]
mod write_command_tests {
    use super::Engine;

    #[test]
    fn writes_are_classified() {
        for c in [
            "SET",
            "DEL",
            "UNLINK",
            "FLUSHALL",
            "EXPIRE",
            "SADD",
            "SPOP",
            "HSET",
            "HINCRBY",
            "ZADD",
            "ZPOPMIN",
            "LPUSH",
            "RPOPLPUSH",
            "BLPOP",
            "XADD",
            "XTRIM",
            "PFADD",
            "PFMERGE",
            "EVAL",
            "EVALSHA",
            "INCRBYFLOAT",
            "GETDEL",
            "GETEX",
            "RENAME",
            "COPY",
            "MSETNX",
            "HGETDEL",
            "HEXPIRE",
            "HPERSIST",
            "HGETEX",
            "HSETEX",
            "ZRANGESTORE",
            "ZREMRANGEBYRANK",
            "ZUNIONSTORE",
            "ZMPOP",
            "BZPOPMIN",
            "LMPOP",
            "BLMPOP",
            "XSETID",
            "XGROUP",
            "XREADGROUP",
            "XACK",
            "XCLAIM",
            "XAUTOCLAIM",
            "BG.CREATE",
            "BG.TOPUP",
            "BG.RESERVE",
            "BG.COMMIT",
            "BG.RELEASE",
            "BG.DRAW",
            "JSON.SET",
            "JSON.MSET",
            "JSON.DEL",
            "JSON.FORGET",
            "JSON.NUMINCRBY",
            "JSON.NUMMULTBY",
            "JSON.STRAPPEND",
            "JSON.ARRAPPEND",
            "JSON.ARRINSERT",
            "JSON.ARRPOP",
            "JSON.ARRTRIM",
            "JSON.TOGGLE",
            "JSON.CLEAR",
            "JSON.MERGE",
            "PROTO.BIND",
            "PROTO.UNBIND",
            "PROTO.SET",
            "PROTO.SETFIELD",
            "PROTO.CLEARFIELD",
            "PROTO.SETJSON",
            "PROTO.HSET",
            "PROTO.SADD",
        ] {
            assert!(Engine::is_write_command(c), "{c} must be write-gated");
        }
    }

    #[test]
    fn reads_and_admin_pass() {
        for c in [
            "GET",
            "MGET",
            "EXISTS",
            "TTL",
            "SCAN",
            "KEYS",
            "SMEMBERS",
            "HGETALL",
            "ZRANGE",
            "ZRANDMEMBER",
            "ZINTERCARD",
            "LRANGE",
            "XRANGE",
            "XINFO",
            "OBJECT",
            "XPENDING",
            "MEMORY",
            "PFCOUNT",
            "INFO",
            "CONFIG",
            "PING",
            "AUTH",
            "SUBSCRIBE",
            "PUBLISH",
            "DBSIZE",
            "SCRIPT",
            "COMMAND",
            "CLIENT",
            "SHUTDOWN",
            "REPLICAOF",
            "BG.INFO",
            "JSON.GET",
            "JSON.MGET",
            "JSON.TYPE",
            "JSON.STRLEN",
            "JSON.ARRINDEX",
            "JSON.ARRLEN",
            "JSON.OBJKEYS",
            "JSON.OBJLEN",
            "JSON.RESP",
            "JSON.DEBUG",
            "PROTO.SCHEMA",
            "PROTO.BINDINGS",
            "PROTO.GET",
            "PROTO.INFO",
            "PROTO.GETFIELD",
            "PROTO.GETJSON",
            "PROTO.HGETJSON",
            "PROTO.HGETFIELD",
        ] {
            assert!(!Engine::is_write_command(c), "{c} must not be write-gated");
        }
    }
}
