//! Keys mirrored from an external database (PostgreSQL logical replication,
//! `crates/marekvs-pg`): the engine-side half.
//!
//! - [`Mirror`] holds the read-only rules. [`crate::cmd::dispatch`] refuses
//!   client writes to a mirrored key; `FLUSHALL` skips them.
//! - [`replace_hash`] and friends are the row writes. A mirrored row is
//!   replaced as a whole and **blindly**: the consumer node usually is not a
//!   home of the row's partition, so reading first would cost a round trip
//!   per row. All records go in one commit, the fields first and then a head
//!   whose delete clock is older than those fields and newer than everything
//!   before them, so a replica never shows a row without its fields.
//! - [`purge_prefix`] removes what is older than a point in time. Every node
//!   runs it over its own records and all of them write the same tombstone,
//!   stamped with that point in time, so a row written after it survives
//!   whatever order the two arrive in.

use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use marekvs_core::envelope::{head, Envelope, RecordType, COLLECTION_HEAD, TOMBSTONE};
use marekvs_core::ikey::{self, Tag};
use marekvs_core::json::{push_seg, Seg};
use marekvs_core::merge::element_add;
use parking_lot::RwLock;

use crate::cmd::json::doc;
use crate::reply::Reply;
use crate::store::{self, fault, get_head, write_merged, write_merged_batch, ShardCtx};
use crate::Engine;

/// What `FLUSHALL`/`FLUSHDB` does to a source's keys.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum OnFlush {
    /// Leave them alone.
    #[default]
    Skip,
    /// Delete them and end the replication.
    Drop,
    /// Delete them and keep replicating.
    Clear,
}

/// One read-only key prefix.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Rule {
    pub prefix: Vec<u8>,
    pub source: String,
    pub on_flush: OnFlush,
}

pub type BoxFuture<T> = Pin<Box<dyn Future<Output = T> + Send>>;

/// Control surface installed by the replication side (same indirection as
/// [`crate::ReplicaOfCtl`], so the engine does not depend on it).
pub trait MirrorCtl: Send + Sync {
    /// Serve a `PG.*` command.
    fn command(&self, args: Vec<Vec<u8>>) -> BoxFuture<Reply>;
    /// `FLUSHALL` reached these sources, whose rule is `Drop` or `Clear`.
    fn flushed(&self, sources: Vec<(String, OnFlush)>) -> BoxFuture<Result<(), String>>;
    /// `INFO postgres` lines, each ending in `\r\n`.
    fn info(&self) -> String;
}

#[derive(Default)]
pub struct Mirror {
    /// Fast path: false while there is no rule at all.
    active: AtomicBool,
    rules: RwLock<Arc<Vec<Rule>>>,
    ctl: RwLock<Option<Arc<dyn MirrorCtl>>>,
}

impl Mirror {
    pub fn set_rules(&self, rules: Vec<Rule>) {
        let mut cur = self.rules.write();
        if **cur == rules {
            return;
        }
        self.active.store(!rules.is_empty(), Ordering::Release);
        *cur = Arc::new(rules);
    }

    pub fn rules(&self) -> Arc<Vec<Rule>> {
        self.rules.read().clone()
    }

    pub fn set_ctl(&self, ctl: Arc<dyn MirrorCtl>) {
        *self.ctl.write() = Some(ctl);
    }

    pub fn ctl(&self) -> Option<Arc<dyn MirrorCtl>> {
        self.ctl.read().clone()
    }

    /// Refuse a client command that would write a mirrored key.
    pub fn check_write(&self, name: &str, args: &[Vec<u8>]) -> Result<(), Reply> {
        if !self.active.load(Ordering::Acquire) {
            return Ok(());
        }
        let rules = self.rules();
        for key in crate::cmd::diff::keys::written_keys(name, args) {
            if let Some(r) = rule_for(&rules, key) {
                return Err(Reply::err(format!(
                    "READONLY key is replicated from PostgreSQL source '{}'",
                    r.source
                )));
            }
        }
        Ok(())
    }
}

pub fn rule_for<'a>(rules: &'a [Rule], key: &[u8]) -> Option<&'a Rule> {
    rules.iter().find(|r| key.starts_with(&r.prefix))
}

/// Run a storage job on `key`'s shard; a storage fault becomes an error
/// instead of a silently incomplete write.
async fn on_key<T: Send + 'static>(
    engine: &Arc<Engine>,
    key: &[u8],
    f: impl FnOnce(&ShardCtx) -> T + Send + 'static,
) -> Result<T, String> {
    let (out, fault) = fault::scoped(engine.store.run_key(key, f)).await;
    match fault {
        Some(e) => Err(format!("storage error: {e}")),
        None => Ok(out),
    }
}

type Record = (Vec<u8>, Vec<u8>);

/// A string record would shadow the collection written under the same key.
fn string_tombstone(ctx: &ShardCtx, key: &[u8]) -> Option<Record> {
    let ik = ikey::string_key(key);
    store::read_lww(ctx, &ik, 0)?;
    let tomb = store::new_tombstone(ctx, RecordType::String);
    Some((ik, tomb))
}

fn head_record(ctx: &ShardCtx, key: &[u8], ctype: u8, del_hlc: u64) -> Record {
    let env = Envelope::head(ctx.hlc.now(), ctx.node_id);
    (
        ikey::head_key(key),
        env.encode_with(&head::encode(ctype, del_hlc)),
    )
}

fn field_record(ctx: &ShardCtx, key: &[u8], field: &[u8], value: &[u8]) -> Record {
    let rec = element_add(RecordType::HashField, ctx.hlc.now(), ctx.node_id, value);
    (ikey::hash_field_key(key, field), rec)
}

/// Make `key` a hash of exactly `fields`, whatever it was before.
pub async fn replace_hash(
    engine: &Arc<Engine>,
    key: Vec<u8>,
    fields: Vec<(Vec<u8>, Vec<u8>)>,
) -> Result<(), String> {
    on_key(engine, &key.clone(), move |ctx| {
        let del = ctx.hlc.now();
        let mut recs: Vec<Record> = string_tombstone(ctx, &key).into_iter().collect();
        recs.extend(fields.iter().map(|(f, v)| field_record(ctx, &key, f, v)));
        recs.push(head_record(ctx, &key, head::CTYPE_HASH, del));
        write_merged_batch(ctx, &recs);
    })
    .await
}

/// Set and remove single fields of a mirrored hash, provided every field in
/// `must_exist` is there; otherwise nothing is written and the result is
/// `false` (the caller re-reads the whole row).
pub async fn patch_hash(
    engine: &Arc<Engine>,
    key: Vec<u8>,
    set: Vec<(Vec<u8>, Vec<u8>)>,
    remove: Vec<Vec<u8>>,
    must_exist: Vec<Vec<u8>>,
) -> Result<bool, String> {
    engine.ensure_local(&key).await;
    on_key(engine, &key.clone(), move |ctx| {
        let Ok(del) = crate::cmd::hash::hash_del_hlc(ctx, &key) else {
            return false;
        };
        let have =
            |f: &Vec<u8>| store::read_element(ctx, &ikey::hash_field_key(&key, f), del).is_some();
        if !must_exist.iter().all(have) {
            return false;
        }
        for f in &remove {
            crate::cmd::hash::remove_field(ctx, &key, f, del);
        }
        let mut recs: Vec<Record> = set
            .iter()
            .map(|(f, v)| field_record(ctx, &key, f, v))
            .collect();
        // A fresh head marks the whole row as newer than a purge that this
        // node has not heard of yet.
        recs.push(head_record(ctx, &key, head::CTYPE_HASH, del));
        write_merged_batch(ctx, &recs);
        true
    })
    .await
}

/// Make `key` the JSON document `value`, whatever it was before.
pub async fn replace_json(
    engine: &Arc<Engine>,
    key: Vec<u8>,
    value: serde_json::Value,
) -> Result<(), String> {
    on_key(engine, &key.clone(), move |ctx| {
        let del = ctx.hlc.now();
        let mut recs: Vec<Record> = string_tombstone(ctx, &key).into_iter().collect();
        recs.extend(doc::doc_records(ctx, &key, &value));
        recs.push(head_record(ctx, &key, head::CTYPE_JSON, del));
        write_merged_batch(ctx, &recs);
    })
    .await
}

/// [`patch_hash`] for the top-level fields of a mirrored JSON document.
pub async fn patch_json(
    engine: &Arc<Engine>,
    key: Vec<u8>,
    set: Vec<(String, serde_json::Value)>,
    must_exist: Vec<String>,
) -> Result<bool, String> {
    engine.ensure_local(&key).await;
    on_key(engine, &key.clone(), move |ctx| {
        let Some((d, del)) = doc::load_doc(ctx, &key) else {
            return false;
        };
        let Some(fields) = d.value.as_object() else {
            return false;
        };
        if !must_exist.iter().all(|f| fields.contains_key(f)) {
            return false;
        }
        for (f, v) in &set {
            let mut path = Vec::new();
            push_seg(&mut path, &Seg::Field(f.as_bytes().to_vec()));
            doc::replace_subtree(ctx, &key, &path, v, &d.index, del);
        }
        let (ik, rec) = head_record(ctx, &key, head::CTYPE_JSON, del);
        write_merged(ctx, &ik, &rec);
        true
    })
    .await
}

/// Delete `key` without reading it first: the consumer may not hold it.
pub async fn delete(engine: &Arc<Engine>, key: Vec<u8>, ctype: u8) -> Result<(), String> {
    on_key(engine, &key.clone(), move |ctx| {
        let mut recs: Vec<Record> = string_tombstone(ctx, &key).into_iter().collect();
        let ctype = get_head(ctx, &key).map_or(ctype, |(_, t, _)| t);
        let tomb = head_tombstone(ctype, ctx.hlc.now(), ctx.node_id);
        recs.push((ikey::head_key(&key), tomb));
        write_merged_batch(ctx, &recs);
    })
    .await
}

fn head_tombstone(ctype: u8, hlc: u64, origin: u16) -> Vec<u8> {
    Envelope {
        flags: COLLECTION_HEAD | TOMBSTONE,
        hlc,
        origin,
        ttl_deadline_ms: 0,
    }
    .encode_with(&head::encode(ctype, hlc))
}

/// Delete this node's records under `prefix` that are older than `before`.
/// `(before, origin)` is the version every node stamps on its tombstones.
/// Returns how many keys were deleted here.
pub async fn purge_prefix(
    engine: &Arc<Engine>,
    prefix: &[u8],
    before: u64,
    origin: u16,
) -> Result<u64, String> {
    const CHUNK: usize = 4096;
    let prefix: Arc<[u8]> = prefix.into();
    let mut start = Vec::new();
    let mut deleted = 0;
    loop {
        type Found = (Vec<(Vec<u8>, Vec<u8>)>, Option<Vec<u8>>, Arc<[u8]>, u64);
        let state: Found = (Vec::new(), None, prefix.clone(), before);
        let (batch, next, _, _) = store::read_view::walk_keyspace(
            &engine.store,
            start,
            state,
            |(batch, next, prefix, before), k, v| {
                let Some(p) = ikey::parse(k) else { return true };
                let is_key = p.tag == Tag::Head as u8 || p.tag == Tag::String as u8;
                if !is_key || !p.userkey.starts_with(prefix) {
                    return true;
                }
                if Envelope::decode(v).is_some_and(|(e, _)| !e.is_tombstone() && e.hlc < *before) {
                    batch.push((k.to_vec(), p.userkey.to_vec()));
                }
                if batch.len() >= CHUNK {
                    *next = Some([k, &[0]].concat());
                    return false;
                }
                true
            },
        )
        .await
        .map_err(|e| e.to_string())?;
        // The walk is in key order, so a partition's keys are neighbours.
        for group in batch.chunk_by(|a, b| a.0[..2] == b.0[..2]) {
            let keys: Vec<Vec<u8>> = group.iter().map(|(ik, _)| ik.clone()).collect();
            let gone = on_key(engine, &group[0].1, move |ctx| {
                let tombs: Vec<Record> = keys
                    .into_iter()
                    .filter_map(|ik| {
                        let raw = store::get_raw(ctx, &ik)?;
                        let (env, pay) = Envelope::decode(&raw)?;
                        if env.is_tombstone() || env.hlc >= before {
                            return None;
                        }
                        let tomb = match head::decode(pay) {
                            Some((ctype, _)) if env.is_head() => {
                                head_tombstone(ctype, before, origin)
                            }
                            _ => Envelope::tombstone(RecordType::String, before, origin)
                                .encode_with(&[]),
                        };
                        Some((ik, tomb))
                    })
                    .collect();
                write_merged_batch(ctx, &tombs)
            })
            .await?;
            deleted += gone as u64;
        }
        match next {
            Some(n) => start = n,
            None => return Ok(deleted),
        }
    }
}

// ---------------------------------------------------------------------------
// replicated system records and node-local progress
// ---------------------------------------------------------------------------

/// All fields of a hidden, replicated system hash.
pub async fn sys_all(
    engine: &Arc<Engine>,
    key: &'static [u8],
) -> Result<Vec<(Vec<u8>, Vec<u8>)>, String> {
    let (all, fault) =
        fault::scoped(crate::proto::registry::hgetall_sys(engine, key.to_vec())).await;
    fault.map_or(Ok(all), Err)
}

/// Set one field of a hidden, replicated system hash.
pub async fn sys_set(
    engine: &Arc<Engine>,
    key: &'static [u8],
    field: &str,
    value: Vec<u8>,
) -> Result<(), String> {
    let ((), fault) = fault::scoped(crate::proto::registry::hset_sys(
        engine,
        key.to_vec(),
        field.as_bytes().to_vec(),
        value,
    ))
    .await;
    fault.map_or(Ok(()), Err)
}

fn purge_mark_key(prefix: &[u8]) -> Vec<u8> {
    [b"mirror:purged:", prefix].concat()
}

/// Up to which point this node has already purged `prefix`.
pub async fn purge_mark(engine: &Arc<Engine>, prefix: &[u8]) -> u64 {
    let key = purge_mark_key(prefix);
    engine
        .store
        .run(0, move |ctx| {
            ctx.db
                .get(&ctx.meta, &key)
                .ok()
                .and_then(|v| Some(u64::from_be_bytes(v.as_slice().try_into().ok()?)))
                .unwrap_or(0)
        })
        .await
}

pub async fn set_purge_mark(engine: &Arc<Engine>, prefix: &[u8], hlc: u64) {
    let key = purge_mark_key(prefix);
    engine
        .store
        .run(0, move |ctx| {
            if let Err(e) = ctx.db.put(
                &ctx.meta,
                &key,
                &hlc.to_be_bytes(),
                std::time::Duration::ZERO,
            ) {
                tracing::warn!(%e, "could not persist the purge mark; the purge repeats at boot");
            }
        })
        .await;
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cmd::dispatch;
    use crate::store::{Store, StoreConfig};
    use crate::Session;

    fn engine(dir: &tempfile::TempDir) -> Arc<Engine> {
        let store = Store::open(&StoreConfig {
            data_dir: dir.path().to_string_lossy().into_owned(),
            node_id: 1,
            shard_threads: 2,
            ..StoreConfig::default()
        })
        .unwrap();
        let e = Engine::new(store);
        e.mirror.set_rules(vec![Rule {
            prefix: b"row:".to_vec(),
            source: "s".into(),
            on_flush: OnFlush::Skip,
        }]);
        e
    }

    async fn run(e: &Arc<Engine>, line: &str) -> Reply {
        let (tx, _rx) = tokio::sync::mpsc::unbounded_channel();
        let mut sess = Session::new(1, tx);
        let args: Vec<Vec<u8>> = line.split(' ').map(|a| a.as_bytes().to_vec()).collect();
        let name = line.split(' ').next().unwrap();
        let mut out = marekvs_resp::ReplyBuf::new(false);
        dispatch(e, &mut sess, name, args, &mut out).await
    }

    fn pairs(p: &[(&str, &str)]) -> Vec<(Vec<u8>, Vec<u8>)> {
        p.iter()
            .map(|(k, v)| (k.as_bytes().to_vec(), v.as_bytes().to_vec()))
            .collect()
    }

    #[tokio::test]
    async fn clients_cannot_write_mirrored_keys() {
        let dir = tempfile::tempdir().unwrap();
        let e = engine(&dir);
        replace_hash(&e, b"row:1".to_vec(), pairs(&[("a", "1")]))
            .await
            .unwrap();
        run(&e, "SET free 1").await;
        for cmd in [
            "SET row:1 x",
            "HSET row:1 a 2",
            "HDEL row:1 a",
            "DEL free row:1",
            "RENAME free row:9",
            "RENAME row:1 free",
            "COPY free row:9",
            "EXPIRE row:1 10",
            "MSET free 2 row:9 1",
            "LMPOP 2 free row:1 LEFT",
            "SDIFFSTORE row:9 free",
        ] {
            let r = run(&e, cmd).await;
            assert!(
                matches!(&r, Reply::Err(m) if m.starts_with("READONLY")),
                "{cmd}: {r:?}"
            );
        }
        assert_eq!(run(&e, "GET free").await, Reply::Bulk(b"1".to_vec()));
        assert_eq!(run(&e, "COPY row:1 mine").await, Reply::Int(1));
        run(&e, "FLUSHALL").await;
        assert_eq!(run(&e, "EXISTS mine").await, Reply::Int(0));
        assert_eq!(run(&e, "HGET row:1 a").await, Reply::Bulk(b"1".to_vec()));
        e.mirror.set_rules(vec![]);
        assert_eq!(run(&e, "DEL row:1").await, Reply::Int(1));
    }

    #[tokio::test]
    async fn rows_are_replaced_as_a_whole() {
        let dir = tempfile::tempdir().unwrap();
        let e = engine(&dir);
        let key = b"row:1".to_vec();
        e.mirror.set_rules(vec![]);
        run(&e, "SET row:1 old").await;
        replace_hash(&e, key.clone(), pairs(&[("a", "1"), ("b", "2")]))
            .await
            .unwrap();
        assert_eq!(run(&e, "HLEN row:1").await, Reply::Int(2));
        replace_hash(&e, key.clone(), pairs(&[("a", "3")]))
            .await
            .unwrap();
        assert_eq!(run(&e, "HLEN row:1").await, Reply::Int(1));
        // Another format, and back.
        replace_json(&e, key.clone(), serde_json::json!({"a": 1, "big": [1, 2]}))
            .await
            .unwrap();
        let set = vec![("a".to_string(), serde_json::json!({"x": null}))];
        assert!(patch_json(&e, key.clone(), set.clone(), vec!["big".into()])
            .await
            .unwrap());
        assert!(!patch_json(&e, key.clone(), set, vec!["gone".into()])
            .await
            .unwrap());
        let Reply::Bulk(doc) = run(&e, "JSON.GET row:1").await else {
            panic!()
        };
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&doc).unwrap(),
            serde_json::json!({"a": {"x": null}, "big": [1, 2]})
        );
        replace_hash(&e, key.clone(), pairs(&[("a", "4"), ("b", "5")]))
            .await
            .unwrap();
        let patched = patch_hash(
            &e,
            key.clone(),
            pairs(&[("a", "6")]),
            vec![],
            vec![b"b".to_vec()],
        );
        assert!(patched.await.unwrap());
        assert_eq!(run(&e, "HGET row:1 b").await, Reply::Bulk(b"5".to_vec()));
        delete(&e, key.clone(), head::CTYPE_HASH).await.unwrap();
        assert_eq!(run(&e, "EXISTS row:1").await, Reply::Int(0));
        let patched = patch_hash(&e, key, pairs(&[("a", "7")]), vec![], vec![b"b".to_vec()]);
        assert!(!patched.await.unwrap(), "no row from a partial change");
    }

    #[tokio::test]
    async fn purge_spares_newer_rows() {
        let dir = tempfile::tempdir().unwrap();
        let e = engine(&dir);
        for k in ["row:1", "row:2", "rowing"] {
            replace_hash(&e, k.into(), pairs(&[("a", "1")]))
                .await
                .unwrap();
        }
        let before = e.store.hlc.now();
        replace_hash(&e, b"row:2".to_vec(), pairs(&[("a", "2")]))
            .await
            .unwrap();
        assert_eq!(purge_prefix(&e, b"row:", before, 9).await.unwrap(), 1);
        assert_eq!(run(&e, "EXISTS row:1").await, Reply::Int(0));
        assert_eq!(run(&e, "HGET row:2 a").await, Reply::Bulk(b"2".to_vec()));
        assert_eq!(run(&e, "EXISTS rowing").await, Reply::Int(1));
        assert_eq!(purge_prefix(&e, b"row:", before, 9).await.unwrap(), 0);
    }
}
