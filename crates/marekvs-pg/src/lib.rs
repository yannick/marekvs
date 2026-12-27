//! PostgreSQL → marekvs change streaming.
//!
//! Every node runs a [`PgMirror`]: it keeps the read-only rules current, runs
//! purges over its own records, and serves `PG.*`. For each source exactly one
//! node, the first Active owner of the partition the source's name hashes to,
//! also runs the consumer ([`session`]). PostgreSQL allows one connection per
//! slot, which settles the moments when two nodes both think it is them.

mod apply;
pub mod config;
mod conn;
mod metrics;
pub mod pgoutput;
mod rows;
mod session;
mod setup;
mod sql;
mod state;

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;
use std::time::{Duration, Instant};

use marekvs_cluster::{Cluster, NodePhase};
use marekvs_core::{pid_of, NodeId};
use marekvs_engine::mirror::{self, BoxFuture, MirrorCtl, OnFlush, Rule};
use marekvs_engine::reply::Reply;
use marekvs_engine::Engine;
use parking_lot::Mutex;
use tokio::sync::Notify;
use tokio::task::JoinHandle;

use config::Source;
use conn::PgError;
use state::{Purge, State, Want};

const POLL: Duration = Duration::from_secs(1);
/// Without any source, nodes only look whether the cluster has one.
const IDLE_POLL: Duration = Duration::from_secs(10);
/// How long a node must be the chosen consumer before it starts: while a
/// cluster forms, each node at first sees only itself.
const SETTLE: Duration = Duration::from_secs(3);

/// What the consumer needs to know from the replication layer.
pub trait Peers: Send + Sync {
    fn ring_seq(&self) -> u64;
    fn replicated_through(&self, seq: u64) -> bool;
    fn connected_peers(&self) -> Vec<NodeId>;
}

#[derive(Default)]
struct Shared {
    want: BTreeMap<String, Want>,
    state: BTreeMap<String, State>,
    purge: BTreeMap<String, Purge>,
}

pub struct PgMirror {
    engine: Arc<Engine>,
    cluster: Arc<Cluster>,
    peers: Arc<dyn Peers>,
    sources: BTreeMap<String, Arc<Source>>,
    shared: Mutex<Shared>,
    metrics: metrics::Metrics,
    poll_now: Notify,
    purge_now: Notify,
}

fn flush_name(f: OnFlush) -> &'static str {
    match f {
        OnFlush::Skip => "skip",
        OnFlush::Drop => "drop",
        OnFlush::Clear => "clear",
    }
}

fn flush_of(name: &str) -> OnFlush {
    match name {
        "drop" => OnFlush::Drop,
        "clear" => OnFlush::Clear,
        _ => OnFlush::Skip,
    }
}

impl PgMirror {
    /// Runs on every node, also without a config: the cluster's replicated
    /// keys are read-only on all of them.
    pub fn start(
        engine: Arc<Engine>,
        cluster: Arc<Cluster>,
        peers: Arc<dyn Peers>,
        sources: Vec<Source>,
    ) -> Arc<PgMirror> {
        let me = Arc::new(PgMirror {
            metrics: metrics::Metrics::register(&engine.metrics.registry),
            engine,
            cluster,
            peers,
            sources: sources
                .into_iter()
                .map(|s| (s.name.clone(), Arc::new(s)))
                .collect(),
            shared: Mutex::default(),
            poll_now: Notify::new(),
            purge_now: Notify::new(),
        });
        me.apply_rules();
        me.engine.mirror.set_ctl(Arc::new(Ctl(me.clone())));
        tokio::spawn(me.clone().poll_loop());
        tokio::spawn(me.clone().purge_loop());
        me
    }

    fn names(&self) -> BTreeSet<String> {
        let sh = self.shared.lock();
        self.sources
            .keys()
            .chain(sh.state.keys())
            .cloned()
            .collect()
    }

    fn want_of(&self, name: &str) -> Want {
        self.shared
            .lock()
            .want
            .get(name)
            .cloned()
            .unwrap_or_default()
    }

    fn state_of(&self, name: &str) -> State {
        self.shared
            .lock()
            .state
            .get(name)
            .cloned()
            .unwrap_or_default()
    }

    /// The read-only prefixes: what this node's config says plus what the
    /// consumer reports, minus the sources that were dropped.
    fn apply_rules(&self) {
        let mut rules: Vec<Rule> = Vec::new();
        for name in self.names() {
            let (want, st) = (self.want_of(&name), self.state_of(&name));
            if st.released(&want) {
                continue;
            }
            let cfg = self.sources.get(&name);
            let on_flush = cfg.map_or_else(|| flush_of(&st.on_flush), |s| s.on_flush);
            let prefixes: BTreeSet<String> = cfg
                .iter()
                .flat_map(|s| session::prefixes_of(s))
                .chain(st.prefixes)
                .collect();
            rules.extend(prefixes.into_iter().map(|p| Rule {
                prefix: p.into_bytes(),
                source: name.clone(),
                on_flush,
            }));
        }
        self.engine.mirror.set_rules(rules);
    }

    /// Whether finding no record under `key` means there is none: this node
    /// is a home of it, or a home was there to be asked.
    fn authoritative(&self, key: &[u8]) -> bool {
        if self.cluster.phase() != NodePhase::Active {
            return false;
        }
        let owners = self.cluster.owners(pid_of(key));
        let up = self.peers.connected_peers();
        owners
            .iter()
            .any(|o| *o == self.engine.store.node_id || up.contains(o))
    }

    async fn refresh(&self) -> Result<(), String> {
        let want: BTreeMap<String, Want> = state::load(&self.engine, state::WANT).await?;
        let state: BTreeMap<String, State> = state::load(&self.engine, state::STATE).await?;
        let purge: BTreeMap<String, Purge> = state::load(&self.engine, state::PURGE).await?;
        // A clock that runs behind must not write below these.
        for hlc in state
            .values()
            .map(|s| s.hlc)
            .chain(purge.values().map(|p| p.before))
        {
            self.engine.store.hlc.observe(hlc);
        }
        let mut news = false;
        {
            let mut sh = self.shared.lock();
            // Records are never removed, so a missing one was not found, and
            // an older one comes from a replica that lags.
            for (k, v) in want {
                if sh.want.get(&k).is_none_or(|o| o.epoch <= v.epoch) {
                    sh.want.insert(k, v);
                }
            }
            for (k, v) in state {
                if sh.state.get(&k).is_none_or(|o| o.hlc <= v.hlc) {
                    sh.state.insert(k, v);
                }
            }
            for (k, v) in purge {
                if sh.purge.get(&k).is_none_or(|o| o.before < v.before) {
                    sh.purge.insert(k, v);
                    news = true;
                }
            }
        }
        if news {
            self.purge_now.notify_one();
        }
        self.apply_rules();
        Ok(())
    }

    async fn poll_loop(self: Arc<Self>) {
        let mut running: HashMap<String, (Want, JoinHandle<()>)> = HashMap::new();
        let mut chosen: HashMap<String, Instant> = HashMap::new();
        let mut view = self.cluster.watch();
        loop {
            match self.refresh().await {
                Ok(()) => self.reconcile(&mut running, &mut chosen).await,
                Err(e) => tracing::warn!(%e, "could not read the PostgreSQL replication records"),
            }
            let idle = self.names().is_empty();
            tokio::select! {
                _ = tokio::time::sleep(if idle { IDLE_POLL } else { POLL }) => {}
                _ = self.poll_now.notified() => {}
                r = view.changed() => if r.is_err() { return },
            }
        }
    }

    async fn reconcile(
        self: &Arc<Self>,
        running: &mut HashMap<String, (Want, JoinHandle<()>)>,
        chosen: &mut HashMap<String, Instant>,
    ) {
        let me = self.engine.store.node_id;
        let ready = self.authoritative(state::WANT) && self.authoritative(state::STATE);
        for name in self.names() {
            let want = self.want_of(&name);
            let mine = self.cluster.phase() == NodePhase::Active
                && self.cluster.h1(pid_of(name.as_bytes())) == Some(me);
            if running.get(&name).is_some_and(|(w, _)| !mine || *w != want) {
                let (_, task) = running.remove(&name).expect("just seen");
                task.abort();
                let _ = task.await;
                tracing::info!(source = name, "PostgreSQL consumer stopped on this node");
            }
            if !mine {
                chosen.remove(&name);
                continue;
            }
            let since = *chosen.entry(name.clone()).or_insert_with(Instant::now);
            if ready && since.elapsed() >= SETTLE && !running.contains_key(&name) {
                let c = session::Consumer {
                    ctl: self.clone(),
                    source: self.sources.get(&name).cloned(),
                    want: want.clone(),
                    metrics: self.metrics.source(&name),
                    name: name.clone(),
                };
                running.insert(name, (want, tokio::spawn(c.run())));
            }
        }
    }

    async fn load_state(&self, name: &str) -> Result<State, PgError> {
        self.refresh().await.map_err(PgError::Store)?;
        Ok(self.state_of(name))
    }

    async fn save_state(&self, name: &str, mut st: State) -> Result<(), String> {
        st.hlc = st.hlc.max(self.engine.store.hlc.now());
        state::save(&self.engine, state::STATE, name, &st).await?;
        self.shared.lock().state.insert(name.to_string(), st);
        self.apply_rules();
        Ok(())
    }

    /// Delete everything written so far under `prefixes`, on every node.
    async fn purge(&self, prefixes: &[String]) -> Result<(), String> {
        let now = self.engine.store.hlc.now();
        self.purge_before(prefixes, now).await
    }

    async fn purge_before(&self, prefixes: &[String], before: u64) -> Result<(), String> {
        for p in prefixes {
            let rec = Purge {
                before,
                origin: self.engine.store.node_id,
            };
            let newer = |sh: &Shared| sh.purge.get(p).is_some_and(|o| o.before >= before);
            if newer(&self.shared.lock()) {
                continue;
            }
            state::save(&self.engine, state::PURGE, p, &rec).await?;
            self.shared.lock().purge.insert(p.clone(), rec);
        }
        self.purge_now.notify_one();
        Ok(())
    }

    async fn purge_loop(self: Arc<Self>) {
        let mut done: HashMap<String, u64> = HashMap::new();
        loop {
            let todo = self.shared.lock().purge.clone();
            let mut failed = false;
            for (prefix, p) in todo {
                let mark = match done.get(&prefix) {
                    Some(m) => *m,
                    None => mirror::purge_mark(&self.engine, prefix.as_bytes()).await,
                };
                if mark >= p.before {
                    done.insert(prefix, mark);
                    continue;
                }
                match mirror::purge_prefix(&self.engine, prefix.as_bytes(), p.before, p.origin)
                    .await
                {
                    Ok(n) => {
                        tracing::info!(prefix, keys = n, "purged replicated keys");
                        mirror::set_purge_mark(&self.engine, prefix.as_bytes(), p.before).await;
                        done.insert(prefix, p.before);
                    }
                    Err(e) => {
                        tracing::warn!(prefix, %e, "purge failed; retrying");
                        failed = true;
                    }
                }
            }
            if failed {
                tokio::time::sleep(POLL).await;
            } else {
                self.purge_now.notified().await;
            }
        }
    }

    async fn request(&self, name: &str, dropped: bool, delete_data: bool) -> Result<(), String> {
        self.refresh().await?;
        let want = Want {
            dropped,
            delete_data,
            epoch: self.want_of(name).epoch + 1,
        };
        state::save(&self.engine, state::WANT, name, &want).await?;
        self.shared.lock().want.insert(name.to_string(), want);
        self.apply_rules();
        self.poll_now.notify_one();
        Ok(())
    }

    async fn command(&self, args: Vec<Vec<u8>>) -> Reply {
        let cmd = String::from_utf8_lossy(&args[0]).to_uppercase();
        let name = args.get(1).map(|n| String::from_utf8_lossy(n).into_owned());
        let max = if cmd == "PG.STATUS" { 1 } else { 2 };
        if args.len() > max || (name.is_none() && matches!(&*cmd, "PG.RESYNC" | "PG.DROP")) {
            return Reply::wrong_args(&cmd);
        }
        let unknown = |n: &str| Reply::err(format!("ERR no PostgreSQL source '{n}'"));
        let outcome = match (cmd.as_str(), name) {
            ("PG.STATUS", _) => {
                return Reply::Array(self.names().iter().map(|n| self.status(n)).collect())
            }
            ("PG.PLAN", name) => {
                let chosen: Vec<_> = self
                    .sources
                    .values()
                    .filter(|s| name.as_ref().is_none_or(|n| *n == s.name))
                    .collect();
                return match (chosen.is_empty(), name) {
                    (true, Some(n)) => unknown(&n),
                    _ => Reply::Array(
                        chosen
                            .iter()
                            .flat_map(|s| sql::plan(s))
                            .map(Reply::bulk_str)
                            .collect(),
                    ),
                };
            }
            ("PG.RESYNC", Some(n)) if self.sources.contains_key(&n) => {
                self.request(&n, false, false).await
            }
            ("PG.DROP", Some(n)) if self.names().contains(&n) => {
                self.request(&n, true, false).await
            }
            (_, n) => return unknown(&n.unwrap_or_default()),
        };
        match outcome {
            Ok(()) => Reply::ok(),
            Err(e) => Reply::err(format!("ERR {e}")),
        }
    }

    fn status(&self, name: &str) -> Reply {
        let (want, st) = (self.want_of(name), self.state_of(name));
        let (connected, lag, retained) = self.metrics.source(name).snapshot();
        let s = |v: &str| Reply::bulk_str(v);
        let mut out = vec![
            (s("source"), s(name)),
            (s("phase"), s(phase(&want, &st))),
            (s("node"), Reply::Int(st.node.into())),
            (
                s("confirmed_lsn"),
                s(&pgwire_replication::Lsn(st.lsn).to_pg_string()),
            ),
            (s("on_flush"), s(&st.on_flush)),
            (
                s("read_only_prefixes"),
                Reply::Array(
                    self.engine
                        .mirror
                        .rules()
                        .iter()
                        .filter(|r| r.source == name)
                        .map(|r| Reply::Bulk(r.prefix.clone()))
                        .collect(),
                ),
            ),
            (s("error"), s(&st.error)),
            (
                s("warnings"),
                Reply::Array(st.warnings.iter().map(|w| s(w)).collect()),
            ),
        ];
        if connected {
            out.push((s("lag_bytes"), Reply::Int(lag)));
            out.push((s("retained_wal_bytes"), Reply::Int(retained)));
        }
        Reply::Map(out)
    }

    async fn flushed(&self, sources: Vec<(String, OnFlush)>) -> Result<(), String> {
        for (name, how) in sources {
            let mut prefixes = self.state_of(&name).prefixes;
            prefixes.extend(
                self.sources
                    .get(&name)
                    .iter()
                    .flat_map(|s| session::prefixes_of(s)),
            );
            if how == OnFlush::Drop {
                self.request(&name, true, true).await?;
            }
            self.purge(&prefixes).await?;
        }
        Ok(())
    }

    fn info(&self) -> String {
        let mut out = format!("pg_sources:{}\r\n", self.names().len());
        for name in self.names() {
            let (want, st) = (self.want_of(&name), self.state_of(&name));
            let (connected, lag, retained) = self.metrics.source(&name).snapshot();
            out += &format!(
                "pg_source_{name}:phase={},node={},connected_here={},error={}",
                phase(&want, &st),
                st.node,
                u8::from(connected),
                u8::from(!st.error.is_empty()),
            );
            if connected {
                out += &format!(",lag_bytes={lag},retained_wal_bytes={retained}");
            }
            out += "\r\n";
        }
        out
    }
}

/// The phase, unless a newer request makes the last report outdated.
fn phase(want: &Want, st: &State) -> &'static str {
    match (want.dropped, st.released(want)) {
        (true, false) => "dropping",
        (false, _) if st.epoch != want.epoch => "starting",
        _ => st.phase.as_str(),
    }
}

/// Breaks the type cycle between the engine's hook and this crate.
struct Ctl(Arc<PgMirror>);

impl MirrorCtl for Ctl {
    fn command(&self, args: Vec<Vec<u8>>) -> BoxFuture<Reply> {
        let me = self.0.clone();
        Box::pin(async move { me.command(args).await })
    }
    fn flushed(&self, sources: Vec<(String, OnFlush)>) -> BoxFuture<Result<(), String>> {
        let me = self.0.clone();
        Box::pin(async move { me.flushed(sources).await })
    }
    fn info(&self) -> String {
        self.0.info()
    }
}
