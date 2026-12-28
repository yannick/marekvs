//! Stream consumer groups: XGROUP, XREADGROUP, XACK, XPENDING, XCLAIM,
//! XAUTOCLAIM and XINFO (docs/data-model.md §Consumer groups,
//! docs/redis-api.md §Streams).
//!
//! ## Storage
//! Group state is three record kinds under `Tag::StreamGroup` in the
//! stream's partition, merged by `marekvs_core::streamgroup`:
//! a group record (incarnation + cursor), and one consumer record and one
//! pending-entry (PEL) record per `(group incarnation, consumer / entry id)`.
//! A group is visible while the stream head is live and the group's
//! incarnation is newer than the head's delete clock, so `DEL` of the stream
//! (or its expiry) takes every group with it, and records of a destroyed
//! incarnation are never read as part of a re-created group.
//!
//! ## Where commands run
//! Every command here reads or writes group state, and all of them run on
//! the stream partition's **primary home** (`Engine::group_router`): the
//! receiving node forwards the command there and relays the reply. One node
//! per stream owns the cursor, so consumers attached to different nodes are
//! not handed the same new entries. Only when that node is unreachable (or
//! inside a Lua script, which cannot wait for the network) does a node run
//! the command on its own replica — then two nodes can deliver the same new
//! entry before their records converge: delivery is at-least-once.
//!
//! Each command's work for one stream is one shard job, so it is atomic
//! against every other command on that stream on the same node.

use std::collections::BTreeMap;
use std::sync::Arc;

use crate::cmd::eq_ignore_case;
use crate::cmd::stream::{
    collect_entries, effective_last_id, entries_after, entry_payload, entry_reply, fmt_id,
    live_stream_head, next_id, parse_block_ms, write_stream_head, StreamMeta, BLOCK_POLL_MS,
};
use crate::reply::Reply;
use crate::store::{self, check_type, ensure_head, get_raw, now_ms, scan_prefix_cmd, ShardCtx};
use crate::{Engine, ForwardErr, Session};
use marekvs_core::envelope::head;
use marekvs_core::ikey::{self, SG_CONSUMER, SG_GROUP, SG_PEL};
use marekvs_core::merge::Dot;
use marekvs_core::streamgroup::{
    decode_consumer_record, decode_group_record, decode_pel_record, encode_consumer_record,
    encode_group_record, encode_pel_record, ConsumerState, Cursor, GroupState, PelState,
    ENTRIES_READ_INVALID,
};

type Id = (u64, u64);
type Inc = (u64, u16);

const MAX_ID: Id = (u64::MAX, u64::MAX);

const ERR_INVALID_ID: &str = "ERR Invalid stream ID specified as stream command argument";
const ERR_GATE: &str = "ERR consumer groups are unavailable until every cluster member \
                        supports them (rolling upgrade in progress)";

// ---------------------------------------------------------------------------
// call context and routing
// ---------------------------------------------------------------------------

/// How the current command reached this node.
#[derive(Clone, Copy, Default)]
struct CallCtx {
    /// Forwarded by another node: run here, never forward again.
    forwarded: bool,
    /// A repeated attempt of a blocked `XREADGROUP`: do not refresh the
    /// consumer's seen-time unless entries are delivered, and report a
    /// vanished stream or group the way Redis reports it to blocked clients.
    poll: bool,
}

tokio::task_local! {
    static CALL: CallCtx;
}

fn call_ctx() -> CallCtx {
    CALL.try_with(|c| *c).unwrap_or_default()
}

/// First element of a forwarded command: flags, then the command itself.
const FLAG_POLL: &[u8] = b"poll";

/// The commands a peer may forward (and this module serves).
pub fn is_group_command(name: &str) -> bool {
    matches!(
        name,
        "XGROUP" | "XREADGROUP" | "XACK" | "XPENDING" | "XCLAIM" | "XAUTOCLAIM" | "XINFO"
    )
}

/// Run a consumer-group command forwarded by another node (the replication
/// layer calls this for `PeerMsg::StreamGroupCmd`). `wire` is
/// `[flags, command, args...]`.
pub async fn serve_forwarded(engine: &Arc<Engine>, mut wire: Vec<Vec<u8>>) -> Reply {
    if wire.len() < 2 {
        return Reply::err("ERR malformed forwarded consumer-group command");
    }
    let flags = wire.remove(0);
    let name = String::from_utf8_lossy(&wire[0]).to_uppercase();
    if !is_group_command(&name) {
        return Reply::err(format!("ERR '{name}' cannot be forwarded"));
    }
    let ctx = CallCtx {
        forwarded: true,
        poll: flags == FLAG_POLL,
    };
    engine.metrics.stream_group_served_total.inc();
    let (tx, _rx) = tokio::sync::mpsc::unbounded_channel();
    let mut sess = Session::new(u64::MAX, tx);
    sess.authenticated = true;
    let mut out = marekvs_resp::ReplyBuf::new(true);
    CALL.scope(ctx, async {
        crate::cmd::dispatch(engine, &mut sess, &name, wire, &mut out).await
    })
    .await
}

/// The node `key`'s consumer-group commands should run on, when that is not
/// this node: `None` = run here.
fn route_target(engine: &Engine, key: &[u8]) -> Option<u16> {
    if call_ctx().forwarded || store::suspend_forbidden() {
        return None;
    }
    let router = engine.group_router.read().clone()?;
    router.route(key)
}

/// Forward `args` to `target`. `None` = run locally (no target, or it could
/// not be reached so nothing ran there).
async fn forward(
    engine: &Engine,
    target: Option<u16>,
    args: &[Vec<u8>],
    poll: bool,
) -> Option<Reply> {
    let node = target?;
    let router = engine.group_router.read().clone()?;
    let mut wire = Vec::with_capacity(args.len() + 1);
    wire.push(if poll { FLAG_POLL.to_vec() } else { Vec::new() });
    wire.extend(args.iter().cloned());
    let result = router.forward(node, wire).await;
    let label = match &result {
        Ok(_) => "ok",
        Err(ForwardErr::Unreachable) => "unreachable",
        Err(ForwardErr::Timeout) => "timeout",
    };
    engine
        .metrics
        .stream_group_forwards_total
        .with_label_values(&[label])
        .inc();
    match result {
        Ok(reply) => Some(reply),
        // It may have run there: answering from this node's replica could
        // hand the same entries out twice, so let the client retry instead.
        Err(ForwardErr::Timeout) => Some(Reply::err(format!(
            "TRYAGAIN the stream's consumer-group owner (node {node}) did not answer in time; \
             the command may have run there"
        ))),
        Err(ForwardErr::Unreachable) => None,
    }
}

/// Forward a single-stream command to its owner, if it has a remote one.
async fn routed(engine: &Engine, key: &[u8], args: &[Vec<u8>]) -> Option<Reply> {
    let target = route_target(engine, key)?;
    forward(engine, Some(target), args, call_ctx().poll).await
}

/// Consumer-group records may be written here (always, without a
/// replication layer; see `GroupRouter::writable`).
fn groups_enabled(engine: &Engine) -> bool {
    engine
        .group_router
        .read()
        .as_ref()
        .is_none_or(|r| r.writable())
}

// ---------------------------------------------------------------------------
// argument parsing
// ---------------------------------------------------------------------------

fn digits(s: &str) -> Option<u64> {
    if s.is_empty() || !s.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    s.parse().ok()
}

/// `ms-seq` or `ms` (seq = `missing_seq`); `-`/`+` when `allow_special`.
fn parse_id(b: &[u8], missing_seq: u64, allow_special: bool) -> Option<Id> {
    let s = std::str::from_utf8(b).ok()?;
    if allow_special {
        if s == "-" {
            return Some((0, 0));
        }
        if s == "+" {
            return Some(MAX_ID);
        }
    }
    match s.split_once('-') {
        None => Some((digits(s)?, missing_seq)),
        Some((ms, seq)) => Some((digits(ms)?, digits(seq)?)),
    }
}

/// Redis `streamParseStrictIDOrReply`: no `-`, `+`.
fn parse_strict_id(b: &[u8]) -> Result<Id, Reply> {
    parse_id(b, 0, false).ok_or_else(|| Reply::err(ERR_INVALID_ID))
}

/// Redis `streamGenericParseIDOrReply` for ranges: `-`, `+`, and an
/// exclusive `(id`. Returns the inclusive bound.
fn parse_range_bound(b: &[u8], is_start: bool) -> Result<Id, Reply> {
    let (exclusive, body) = match b.split_first() {
        Some((b'(', rest)) => (true, rest),
        _ => (false, b),
    };
    let missing_seq = if is_start { 0 } else { u64::MAX };
    let id = parse_id(body, missing_seq, true).ok_or_else(|| Reply::err(ERR_INVALID_ID))?;
    if !exclusive {
        return Ok(id);
    }
    if is_start {
        next_id(id).ok_or_else(|| Reply::err("ERR invalid start ID for the interval"))
    } else {
        prev_id(id).ok_or_else(|| Reply::err("ERR invalid end ID for the interval"))
    }
}

fn prev_id((ms, seq): Id) -> Option<Id> {
    match seq.checked_sub(1) {
        Some(seq) => Some((ms, seq)),
        None => ms.checked_sub(1).map(|ms| (ms, u64::MAX)),
    }
}

fn parse_int(b: &[u8]) -> Option<i64> {
    crate::cmd::parse_i64(b)
}

fn subcommand_syntax(cmd: &str, sub: &[u8]) -> Reply {
    Reply::err(format!(
        "ERR unknown subcommand or wrong number of arguments for '{}'. Try {cmd} HELP.",
        String::from_utf8_lossy(sub)
    ))
}

fn id_reply(id: Id) -> Reply {
    Reply::Bulk(fmt_id(id.0, id.1))
}

// ---------------------------------------------------------------------------
// records on the shard
// ---------------------------------------------------------------------------

fn dot_now(ctx: &ShardCtx) -> Dot {
    Dot {
        hlc: ctx.hlc.now(),
        origin: ctx.node_id,
    }
}

/// A fresh dot from this node that is strictly above `floor` — for an
/// incarnation that must beat a delete clock or a prior lifecycle event even
/// if the local clock is behind it (a clamped remote HLC).
fn dot_after(ctx: &ShardCtx, floor: u64) -> Dot {
    let now = ctx.hlc.now();
    Dot {
        hlc: now.max(floor.saturating_add(1)),
        origin: ctx.node_id,
    }
}

fn inc_of(d: Dot) -> Inc {
    (d.hlc, d.origin)
}

/// A live stream on this node.
struct Stream {
    del: u64,
    meta: StreamMeta,
}

/// `Err` = WRONGTYPE; `Ok(None)` = no live stream.
fn open_stream(ctx: &ShardCtx, key: &[u8]) -> Result<Option<Stream>, Reply> {
    if check_type(ctx, key, head::CTYPE_STREAM).is_err() {
        return Err(Reply::wrongtype());
    }
    Ok(live_stream_head(ctx, key).map(|(_, del, meta)| Stream { del, meta }))
}

#[derive(Clone)]
struct Group {
    name: Vec<u8>,
    inc: Inc,
    state: GroupState,
}

impl Group {
    fn cursor(&self) -> Cursor {
        self.state.cursor().unwrap_or(Cursor {
            id: (0, 0),
            entries_read: ENTRIES_READ_INVALID,
        })
    }
}

/// Decode a stored group record, visible against the stream's delete clock.
fn visible_group(name: &[u8], value: &[u8], del: u64) -> Option<Group> {
    let (_, st) = decode_group_record(value)?;
    if !st.is_live() || st.inc().hlc <= del {
        return None;
    }
    Some(Group {
        name: name.to_vec(),
        inc: inc_of(st.inc()),
        state: st,
    })
}

fn load_group(ctx: &ShardCtx, key: &[u8], s: &Stream, name: &[u8]) -> Option<Group> {
    let raw = get_raw(ctx, &ikey::stream_group_key(key, name))?;
    visible_group(name, &raw, s.del)
}

/// Every visible group of the stream, ordered by name.
fn list_groups(ctx: &ShardCtx, key: &[u8], s: &Stream) -> Vec<Group> {
    let mut out = Vec::new();
    scan_prefix_cmd(ctx, &ikey::stream_groups_prefix(key), |k, v| {
        if let Some(p) = ikey::parse(k) {
            if let Some(sg) = ikey::parse_stream_group_suffix(p.suffix) {
                if let Some(g) = visible_group(sg.group, v, s.del) {
                    out.push(g);
                }
            }
        }
        true
    });
    out
}

fn save_group(ctx: &ShardCtx, key: &[u8], name: &[u8], st: &GroupState) {
    store::write_merged(
        ctx,
        &ikey::stream_group_key(key, name),
        &encode_group_record(dot_now(ctx), st),
    );
}

fn consumer_raw(ctx: &ShardCtx, key: &[u8], g: &Group, name: &[u8]) -> Option<ConsumerState> {
    let raw = get_raw(ctx, &ikey::stream_consumer_key(key, &g.name, g.inc, name))?;
    decode_consumer_record(&raw).map(|(_, st)| st)
}

/// Live consumer records of the group's incarnation, by name.
fn consumer_records(ctx: &ShardCtx, key: &[u8], g: &Group) -> BTreeMap<Vec<u8>, ConsumerState> {
    let mut out = BTreeMap::new();
    let prefix = ikey::stream_group_sub_prefix(key, SG_CONSUMER, &g.name, Some(g.inc));
    scan_prefix_cmd(ctx, &prefix, |k, v| {
        if let (Some(name), Some((_, st))) = (k.get(prefix.len()..), decode_consumer_record(v)) {
            if !st.deleted {
                out.insert(name.to_vec(), st);
            }
        }
        true
    });
    out
}

/// Record an interaction of consumer `name`, creating it when absent or
/// deleted. `seen`/`active` choose which times move to `now`. Returns true
/// when this created the consumer.
fn touch_consumer(
    ctx: &ShardCtx,
    key: &[u8],
    g: &Group,
    name: &[u8],
    now: u64,
    seen: bool,
    active: bool,
) -> bool {
    let prior = consumer_raw(ctx, key, g, name);
    let (st, created) = match prior {
        Some(c) if !c.deleted => (
            ConsumerState {
                seen_ms: if seen { c.seen_ms.max(now) } else { c.seen_ms },
                active_ms: if active {
                    c.active_ms.max(now)
                } else {
                    c.active_ms
                },
                ..c
            },
            false,
        ),
        _ => (
            ConsumerState {
                // Re-creating after an observed delete starts the next epoch,
                // which beats that delete.
                epoch: prior.map_or(0, |c| c.epoch.saturating_add(1)),
                deleted: false,
                seen_ms: now,
                active_ms: if active { now } else { 0 },
            },
            true,
        ),
    };
    if prior != Some(st) {
        store::write_merged(
            ctx,
            &ikey::stream_consumer_key(key, &g.name, g.inc, name),
            &encode_consumer_record(dot_now(ctx), &st),
        );
    }
    created
}

fn pel_raw(ctx: &ShardCtx, key: &[u8], g: &Group, id: Id) -> Option<PelState> {
    let raw = get_raw(ctx, &ikey::stream_pel_key(key, &g.name, g.inc, id))?;
    decode_pel_record(&raw).map(|(_, st)| st)
}

fn pel_live(ctx: &ShardCtx, key: &[u8], g: &Group, id: Id) -> Option<PelState> {
    pel_raw(ctx, key, g, id).filter(|p| !p.acked)
}

/// Visit live pending entries with id >= `start`, in id order, until `f`
/// returns false.
fn pel_scan(
    ctx: &ShardCtx,
    key: &[u8],
    g: &Group,
    start: Id,
    mut f: impl FnMut(Id, PelState) -> bool,
) {
    let prefix = ikey::stream_group_sub_prefix(key, SG_PEL, &g.name, Some(g.inc));
    let from = ikey::stream_pel_key(key, &g.name, g.inc, start);
    store::scan_from_cmd(ctx, &from, &prefix, |k, v| {
        let Some(rest) = k.get(prefix.len()..).filter(|r| r.len() == 16) else {
            return true;
        };
        let id = (
            u64::from_be_bytes(rest[..8].try_into().unwrap()),
            u64::from_be_bytes(rest[8..].try_into().unwrap()),
        );
        match decode_pel_record(v) {
            Some((_, st)) if !st.acked => f(id, st),
            _ => true,
        }
    });
}

fn pel_all(ctx: &ShardCtx, key: &[u8], g: &Group) -> Vec<(Id, PelState)> {
    let mut out = Vec::new();
    pel_scan(ctx, key, g, (0, 0), |id, st| {
        out.push((id, st));
        true
    });
    out
}

fn pel_write(ctx: &ShardCtx, key: &[u8], g: &Group, id: Id, st: &PelState) {
    store::write_merged(
        ctx,
        &ikey::stream_pel_key(key, &g.name, g.inc, id),
        &encode_pel_record(dot_now(ctx), st),
    );
}

/// One delivery of a pending entry: to whom, when, and its delivery count.
struct Delivery<'a> {
    owner: &'a [u8],
    at_ms: u64,
    count: u64,
}

/// Make `d.owner` the holder of pending entry `id`. `prior` is the stored
/// record (live, acked or absent): a delivery over an ack this node has seen
/// starts the next epoch, so it beats that ack everywhere.
fn pel_deliver(
    ctx: &ShardCtx,
    key: &[u8],
    g: &Group,
    id: Id,
    prior: Option<&PelState>,
    d: Delivery,
) {
    let epoch = match prior {
        Some(p) if p.acked => p.epoch.saturating_add(1),
        Some(p) => p.epoch,
        None => 0,
    };
    pel_write(
        ctx,
        key,
        g,
        id,
        &PelState {
            epoch,
            acked: false,
            owner: d.owner.to_vec(),
            delivery_ms: d.at_ms,
            delivery_count: d.count,
        },
    );
}

/// Acknowledge (remove from the PEL) a live pending entry.
fn pel_ack(ctx: &ShardCtx, key: &[u8], g: &Group, id: Id, prior: &PelState) {
    pel_write(ctx, key, g, id, &PelState::acked(prior.epoch));
}

/// Tombstone every live consumer and pending record of group `name` — all
/// incarnations, or all but `keep`. Used by DESTROY and CREATE so records of
/// dead incarnations (which can still arrive from a lagging replica) do not
/// accumulate.
fn sweep_group_records(ctx: &ShardCtx, key: &[u8], name: &[u8], keep: Option<Inc>) {
    let mut writes: Vec<(Vec<u8>, Vec<u8>)> = Vec::new();
    for kind in [SG_CONSUMER, SG_PEL] {
        let prefix = ikey::stream_group_sub_prefix(key, kind, name, None);
        scan_prefix_cmd(ctx, &prefix, |k, v| {
            let inc = ikey::parse(k)
                .and_then(|p| ikey::parse_stream_group_suffix(p.suffix).and_then(|s| s.inc));
            if inc.is_none() || inc == keep {
                return true;
            }
            if kind == SG_CONSUMER {
                if let Some((_, st)) = decode_consumer_record(v).filter(|(_, st)| !st.deleted) {
                    let rec =
                        encode_consumer_record(dot_now(ctx), &ConsumerState::deleted(st.epoch));
                    writes.push((k.to_vec(), rec));
                }
            } else if let Some((_, st)) = decode_pel_record(v).filter(|(_, st)| !st.acked) {
                writes.push((
                    k.to_vec(),
                    encode_pel_record(dot_now(ctx), &PelState::acked(st.epoch)),
                ));
            }
            true
        });
    }
    for (k, v) in writes {
        store::write_merged(ctx, &k, &v);
    }
}

// ---------------------------------------------------------------------------
// entries-read and lag (Redis 7 t_stream.c semantics)
// ---------------------------------------------------------------------------

/// Lazily computed stream facts for the entries-read bookkeeping.
struct Stats<'a> {
    ctx: &'a ShardCtx,
    key: &'a [u8],
    s: &'a Stream,
    first: Option<Option<Id>>,
    length: Option<u64>,
    last: Option<Id>,
}

impl<'a> Stats<'a> {
    fn new(ctx: &'a ShardCtx, key: &'a [u8], s: &'a Stream) -> Self {
        Stats {
            ctx,
            key,
            s,
            first: None,
            length: None,
            last: None,
        }
    }

    fn first_id(&mut self) -> Option<Id> {
        if self.first.is_none() {
            let first = entries_after(self.ctx, self.key, self.s.del, (0, 0), 1)
                .first()
                .map(|(ms, seq, _)| (*ms, *seq));
            self.first = Some(first);
        }
        self.first.flatten()
    }

    fn length(&mut self) -> u64 {
        if self.length.is_none() {
            self.length = Some(collect_entries(self.ctx, self.key, self.s.del).len() as u64);
        }
        self.length.unwrap_or(0)
    }

    fn last_id(&mut self) -> Id {
        if self.last.is_none() {
            self.last = Some(effective_last_id(self.ctx, self.key, self.s.meta).unwrap_or((0, 0)));
        }
        self.last.unwrap_or((0, 0))
    }

    /// `streamRangeHasTombstones(s, start, NULL)`.
    fn has_tombstones_from(&mut self, start: Id) -> bool {
        let maxdel = self.s.meta.max_deleted_id;
        if maxdel == (0, 0) {
            return false;
        }
        match self.first_id() {
            None => false, // empty stream
            Some(first) if first > maxdel => false,
            Some(_) => start <= maxdel,
        }
    }

    /// `streamEstimateDistanceFromFirstEverEntry`.
    fn estimate(&mut self, id: Id) -> i64 {
        let added = self.s.meta.entries_added as i64;
        if added == 0 {
            return 0;
        }
        let length = self.length() as i64;
        let last = self.last_id();
        if length == 0 && id <= last {
            return added;
        }
        if id == last {
            return added;
        }
        if id > last {
            return ENTRIES_READ_INVALID;
        }
        let Some(first) = self.first_id() else {
            return ENTRIES_READ_INVALID;
        };
        let maxdel = self.s.meta.max_deleted_id;
        if maxdel == (0, 0) || maxdel < first {
            if id < first {
                return (added - length).max(0);
            }
            if id == first {
                return (added - length + 1).max(0);
            }
        }
        ENTRIES_READ_INVALID
    }

    /// The group's lag, `None` when it cannot be known (Redis replies nil).
    fn lag(&mut self, c: Cursor) -> Option<i64> {
        let added = self.s.meta.entries_added as i64;
        if added == 0 {
            return Some(0);
        }
        if c.entries_read != ENTRIES_READ_INVALID && !self.has_tombstones_from(c.id) {
            return Some((added - c.entries_read).max(0));
        }
        let er = self.estimate(c.id);
        (er != ENTRIES_READ_INVALID).then(|| (added - er).max(0))
    }

    /// The cursor after delivering entry `id` (`streamReplyWithRange`).
    fn advance(&mut self, c: Cursor, id: Id) -> Cursor {
        if id <= c.id {
            return c;
        }
        let entries_read =
            if c.entries_read != ENTRIES_READ_INVALID && !self.has_tombstones_from(id) {
                c.entries_read + 1
            } else if self.s.meta.entries_added != 0 {
                self.estimate(id)
            } else {
                c.entries_read
            };
        Cursor { id, entries_read }
    }
}

fn opt_int(v: Option<i64>) -> Reply {
    v.map_or(Reply::Null, Reply::Int)
}

fn entries_read_reply(c: Cursor) -> Reply {
    opt_int((c.entries_read != ENTRIES_READ_INVALID).then_some(c.entries_read))
}

// ---------------------------------------------------------------------------
// XGROUP
// ---------------------------------------------------------------------------

const XGROUP_HELP: &[&str] = &[
    "XGROUP <subcommand> [<arg> [value] [opt] ...]. Subcommands are:",
    "CREATE <key> <groupname> <id|$> [option]",
    "    Create a new consumer group. Options are:",
    "    * MKSTREAM",
    "      Create the empty stream if it does not exist.",
    "    * ENTRIESREAD entries_read",
    "      Set the group's entries_read counter (internal use).",
    "CREATECONSUMER <key> <groupname> <consumer>",
    "    Create a new consumer in the specified group.",
    "DELCONSUMER <key> <groupname> <consumer>",
    "    Remove the specified consumer.",
    "DESTROY <key> <groupname>",
    "    Remove the specified group.",
    "SETID <key> <groupname> <id|$> [ENTRIESREAD entries_read]",
    "    Set the current group ID and entries_read counter.",
    "HELP",
    "    Print this help.",
];

const XINFO_HELP: &[&str] = &[
    "XINFO <subcommand> [<arg> [value] [opt] ...]. Subcommands are:",
    "CONSUMERS <key> <groupname>",
    "    Show consumers of <groupname>.",
    "GROUPS <key>",
    "    Show the stream consumer groups.",
    "STREAM <key> [FULL [COUNT <count>]",
    "    Show information about the stream.",
    "HELP",
    "    Print this help.",
];

fn help(lines: &[&str]) -> Reply {
    Reply::Array(lines.iter().map(|l| Reply::bulk_str(*l)).collect())
}

fn parse_entries_read(b: &[u8]) -> Result<i64, Reply> {
    let n = parse_int(b).ok_or_else(Reply::not_int)?;
    if n < 0 && n != ENTRIES_READ_INVALID {
        return Err(Reply::err(
            "ERR value for ENTRIESREAD must be positive or -1",
        ));
    }
    Ok(n)
}

pub async fn xgroup(engine: &Arc<Engine>, args: &[Vec<u8>]) -> Reply {
    if args.len() < 2 {
        return Reply::wrong_args("xgroup");
    }
    let sub = String::from_utf8_lossy(&args[1]).to_uppercase();
    let arity_ok = match sub.as_str() {
        "HELP" => {
            return if args.len() == 2 {
                help(XGROUP_HELP)
            } else {
                Reply::wrong_args("xgroup|help")
            };
        }
        "CREATE" | "SETID" => args.len() >= 5,
        "DESTROY" => args.len() == 4,
        "CREATECONSUMER" | "DELCONSUMER" => args.len() == 5,
        _ => {
            return Reply::err(format!(
                "ERR unknown subcommand '{}'. Try XGROUP HELP.",
                String::from_utf8_lossy(&args[1])
            ))
        }
    };
    if !arity_ok {
        return Reply::wrong_args(&format!("xgroup|{}", sub.to_lowercase()));
    }
    let key = args[2].clone();
    if let Some(r) = routed(engine, &key, args).await {
        return r;
    }
    if !groups_enabled(engine) {
        return Reply::err(ERR_GATE);
    }
    engine.ensure_local(&key).await;
    let args = args.to_vec();
    engine
        .store
        .run_key(&key, move |ctx| xgroup_local(ctx, &sub, &args))
        .await
}

fn xgroup_local(ctx: &ShardCtx, sub: &str, args: &[Vec<u8>]) -> Reply {
    let key = &args[2];
    let gname = &args[3];
    let mut mkstream = false;
    let mut entries_read = ENTRIES_READ_INVALID;
    if sub == "CREATE" && args.len() >= 6 {
        let mut i = 5;
        while i < args.len() {
            if eq_ignore_case(&args[i], "MKSTREAM") {
                mkstream = true;
                i += 1;
            } else if eq_ignore_case(&args[i], "ENTRIESREAD") && i + 1 < args.len() {
                match parse_entries_read(&args[i + 1]) {
                    Ok(n) => entries_read = n,
                    Err(r) => return r,
                }
                i += 2;
            } else {
                return subcommand_syntax("XGROUP", &args[1]);
            }
        }
    }
    let stream = match open_stream(ctx, key) {
        Ok(s) => s,
        Err(r) => return r,
    };
    if stream.is_none() && !mkstream {
        return Reply::err(
            "ERR The XGROUP subcommand requires the key to exist. Note that for CREATE you may \
             want to use the MKSTREAM option to create an empty stream automatically.",
        );
    }
    let group = stream.as_ref().and_then(|s| load_group(ctx, key, s, gname));
    let no_group = || {
        Reply::err(format!(
            "NOGROUP No such consumer group '{}' for key name '{}'",
            String::from_utf8_lossy(gname),
            String::from_utf8_lossy(key)
        ))
    };
    if group.is_none() && matches!(sub, "SETID" | "CREATECONSUMER" | "DELCONSUMER") {
        return no_group();
    }
    let now = now_ms();
    match sub {
        "CREATE" => {
            if args.len() > 8 {
                return subcommand_syntax("XGROUP", &args[1]);
            }
            let id = if args[4] == b"$" {
                match &stream {
                    Some(s) => effective_last_id(ctx, key, s.meta).unwrap_or((0, 0)),
                    None => (0, 0),
                }
            } else {
                match parse_strict_id(&args[4]) {
                    Ok(id) => id,
                    Err(r) => return r,
                }
            };
            if group.is_some() {
                return Reply::err("BUSYGROUP Consumer Group name already exists");
            }
            let del = match stream {
                Some(s) => s.del,
                None => {
                    // MKSTREAM: an empty stream, which exists while its head
                    // is live (store::existence).
                    let del = ensure_head(ctx, key, head::CTYPE_STREAM);
                    write_stream_head(ctx, key, 0, del, StreamMeta::default());
                    del
                }
            };
            // The incarnation must beat the stream's delete clock and any
            // earlier lifecycle event of this group name stored here.
            let prior_life = get_raw(ctx, &ikey::stream_group_key(key, gname))
                .and_then(|raw| decode_group_record(&raw))
                .map_or(0, |(env, st)| match st {
                    GroupState::Destroyed { life, .. } => life.hlc.max(env.hlc),
                    GroupState::Live { inc, .. } => inc.hlc,
                });
            let inc = dot_after(ctx, del.max(prior_life));
            let st = GroupState::Live {
                inc,
                set_v: inc,
                set: Cursor { id, entries_read },
                adv: None,
            };
            save_group(ctx, key, gname, &st);
            sweep_group_records(ctx, key, gname, Some(inc_of(inc)));
            Reply::ok()
        }
        "SETID" => {
            if args.len() != 5 && args.len() != 7 {
                return subcommand_syntax("XGROUP", &args[1]);
            }
            let (Some(s), Some(g)) = (stream, group) else {
                return no_group();
            };
            let id = if args[4] == b"$" {
                effective_last_id(ctx, key, s.meta).unwrap_or((0, 0))
            } else {
                match parse_id(&args[4], 0, true) {
                    Some(id) => id,
                    None => return Reply::err(ERR_INVALID_ID),
                }
            };
            let mut er = ENTRIES_READ_INVALID;
            if args.len() == 7 {
                if !eq_ignore_case(&args[5], "ENTRIESREAD") {
                    return subcommand_syntax("XGROUP", &args[1]);
                }
                match parse_entries_read(&args[6]) {
                    Ok(n) => er = n,
                    Err(r) => return r,
                }
            }
            let GroupState::Live { inc, set_v, .. } = g.state else {
                return no_group();
            };
            let st = GroupState::Live {
                inc,
                set_v: dot_after(ctx, set_v.hlc),
                set: Cursor {
                    id,
                    entries_read: er,
                },
                adv: None,
            };
            save_group(ctx, key, gname, &st);
            Reply::ok()
        }
        "DESTROY" => {
            let Some(g) = group else {
                return Reply::Int(0);
            };
            let inc = g.state.inc();
            let st = GroupState::Destroyed {
                inc,
                life: dot_after(ctx, inc.hlc),
            };
            save_group(ctx, key, gname, &st);
            sweep_group_records(ctx, key, gname, None);
            Reply::Int(1)
        }
        "CREATECONSUMER" => {
            let Some(g) = group else {
                return no_group();
            };
            let cname = &args[4];
            let owns_pending = pel_all(ctx, key, &g).iter().any(|(_, p)| p.owner == *cname);
            let created = touch_consumer(ctx, key, &g, cname, now, true, false);
            Reply::Int(i64::from(created && !owns_pending))
        }
        "DELCONSUMER" => {
            let Some(g) = group else {
                return no_group();
            };
            let cname = &args[4];
            let mut pending = 0;
            for (id, p) in pel_all(ctx, key, &g) {
                if p.owner == *cname {
                    pel_ack(ctx, key, &g, id, &p);
                    pending += 1;
                }
            }
            if let Some(c) = consumer_raw(ctx, key, &g, cname) {
                if !c.deleted {
                    store::write_merged(
                        ctx,
                        &ikey::stream_consumer_key(key, &g.name, g.inc, cname),
                        &encode_consumer_record(dot_now(ctx), &ConsumerState::deleted(c.epoch)),
                    );
                }
            }
            Reply::Int(pending)
        }
        _ => subcommand_syntax("XGROUP", &args[1]),
    }
}

// ---------------------------------------------------------------------------
// XREADGROUP
// ---------------------------------------------------------------------------

#[derive(Clone)]
struct ReadGroup {
    group: Vec<u8>,
    consumer: Vec<u8>,
    /// None = no limit.
    count: Option<usize>,
    /// Some(None) = BLOCK 0 (forever).
    block: Option<Option<std::time::Duration>>,
    noack: bool,
    keys: Vec<Vec<u8>>,
    ids: Vec<Vec<u8>>,
}

impl ReadGroup {
    /// The command for a subset of the streams, without BLOCK.
    fn command(&self, keys: &[Vec<u8>], ids: &[Vec<u8>]) -> Vec<Vec<u8>> {
        let mut out = vec![
            b"XREADGROUP".to_vec(),
            b"GROUP".to_vec(),
            self.group.clone(),
            self.consumer.clone(),
        ];
        if let Some(n) = self.count {
            out.push(b"COUNT".to_vec());
            out.push(n.to_string().into_bytes());
        }
        if self.noack {
            out.push(b"NOACK".to_vec());
        }
        out.push(b"STREAMS".to_vec());
        out.extend(keys.iter().cloned());
        out.extend(ids.iter().cloned());
        out
    }
}

fn parse_xreadgroup(args: &[Vec<u8>]) -> Result<ReadGroup, Reply> {
    if args.len() < 7 {
        return Err(Reply::wrong_args("xreadgroup"));
    }
    let mut r = ReadGroup {
        group: Vec::new(),
        consumer: Vec::new(),
        count: None,
        block: None,
        noack: false,
        keys: Vec::new(),
        ids: Vec::new(),
    };
    let mut have_group = false;
    let mut streams_at = None;
    let mut i = 1;
    while i < args.len() {
        let moreargs = args.len() - i - 1;
        let o = &args[i];
        if eq_ignore_case(o, "BLOCK") && moreargs > 0 {
            if store::suspend_forbidden() {
                return Err(Reply::err(format!(
                    "ERR {} command is not allowed with BLOCK option from scripts",
                    String::from_utf8_lossy(&args[0])
                )));
            }
            r.block = Some(parse_block_ms(&args[i + 1])?);
            i += 2;
        } else if eq_ignore_case(o, "COUNT") && moreargs > 0 {
            let n = parse_int(&args[i + 1]).ok_or_else(Reply::not_int)?;
            r.count = (n > 0).then_some(n as usize);
            i += 2;
        } else if eq_ignore_case(o, "STREAMS") && moreargs > 0 {
            streams_at = Some(i + 1);
            break;
        } else if eq_ignore_case(o, "GROUP") && moreargs >= 2 {
            r.group = args[i + 1].clone();
            r.consumer = args[i + 2].clone();
            have_group = true;
            i += 3;
        } else if eq_ignore_case(o, "NOACK") {
            r.noack = true;
            i += 1;
        } else {
            return Err(Reply::syntax());
        }
    }
    let Some(at) = streams_at else {
        return Err(Reply::syntax());
    };
    let tail = &args[at..];
    if !tail.len().is_multiple_of(2) {
        return Err(Reply::err(
            "ERR Unbalanced 'xreadgroup' list of streams: for each stream key an ID or '>' must \
             be specified.",
        ));
    }
    if !have_group {
        return Err(Reply::err("ERR Missing GROUP option for XREADGROUP"));
    }
    let n = tail.len() / 2;
    r.keys = tail[..n].to_vec();
    r.ids = tail[n..].to_vec();
    Ok(r)
}

pub async fn xreadgroup(engine: &Arc<Engine>, args: &[Vec<u8>]) -> Reply {
    let rg = match parse_xreadgroup(args) {
        Ok(r) => r,
        Err(e) => return e,
    };
    let deadline = rg.block.flatten().map(|d| std::time::Instant::now() + d);
    let mut poll = call_ctx().poll;
    loop {
        match read_once(engine, &rg, poll).await {
            Reply::NullArray => {}
            // A forwarded poll that got no answer: keep waiting.
            Reply::Err(e) if poll && e.starts_with("TRYAGAIN") => {}
            other => return other,
        }
        if rg.block.is_none()
            || store::fault::command_failed()
            || deadline.is_some_and(|d| std::time::Instant::now() >= d)
        {
            return Reply::NullArray;
        }
        poll = true;
        tokio::time::sleep(std::time::Duration::from_millis(BLOCK_POLL_MS)).await;
    }
}

/// One non-blocking attempt over every stream of the command.
async fn read_once(engine: &Arc<Engine>, rg: &ReadGroup, poll: bool) -> Reply {
    let targets: Vec<Option<u16>> = rg.keys.iter().map(|k| route_target(engine, k)).collect();
    if targets.windows(2).all(|w| w[0] == w[1]) {
        // Every stream has the same owner (the common case: one stream, or
        // hash-tagged streams): the whole command runs there, atomically per
        // stream and with Redis's all-or-nothing argument checks.
        if let Some(r) = forward(engine, targets[0], &rg.command(&rg.keys, &rg.ids), poll).await {
            return r;
        }
        return read_local(engine, rg, &rg.keys, &rg.ids, poll).await;
    }
    // Streams owned by different nodes: one call per stream, in order. A
    // stream that fails (WRONGTYPE / NOGROUP) fails the command, but entries
    // already delivered from earlier streams stay in the consumer's PEL.
    let mut pairs = Vec::new();
    for (i, key) in rg.keys.iter().enumerate() {
        let (keys, ids) = (std::slice::from_ref(key), std::slice::from_ref(&rg.ids[i]));
        let r = match forward(engine, targets[i], &rg.command(keys, ids), poll).await {
            Some(r) => r,
            None => read_local(engine, rg, keys, ids, poll).await,
        };
        match r {
            Reply::NullArray => {}
            Reply::PairMap(p) => pairs.extend(p),
            other => return other,
        }
    }
    if pairs.is_empty() {
        Reply::NullArray
    } else {
        Reply::PairMap(pairs)
    }
}

/// Run XREADGROUP for `keys` on this node's replicas.
async fn read_local(
    engine: &Arc<Engine>,
    rg: &ReadGroup,
    keys: &[Vec<u8>],
    ids: &[Vec<u8>],
    poll: bool,
) -> Reply {
    if !groups_enabled(engine) {
        return Reply::err(ERR_GATE);
    }
    for key in keys {
        engine.ensure_local(key).await;
    }
    // Validate every stream before serving any (Redis checks type, group and
    // id per stream, in order, and fails the whole command on the first).
    if keys.len() > 1 {
        for (key, id) in keys.iter().zip(ids) {
            let (k, id, rg2) = (key.clone(), id.clone(), rg.clone());
            let checked = engine
                .store
                .run_key(key, move |ctx| {
                    check_read(ctx, &k, &id, &rg2, poll).map(|_| ())
                })
                .await;
            if let Err(r) = checked {
                return r;
            }
        }
    }
    let mut pairs = Vec::new();
    for (key, id) in keys.iter().zip(ids) {
        let (k, id, rg2) = (key.clone(), id.clone(), rg.clone());
        let served = engine
            .store
            .run_key(key, move |ctx| serve_read(ctx, &k, &id, &rg2, poll))
            .await;
        match served {
            Err(r) => return r,
            Ok(Some(entries)) => pairs.push((Reply::Bulk(key.clone()), Reply::Array(entries))),
            Ok(None) => {}
        }
    }
    if pairs.is_empty() {
        Reply::NullArray
    } else {
        Reply::PairMap(pairs)
    }
}

enum ReadFrom {
    New,
    History(Id),
}

/// Type, group and id checks for one stream.
fn check_read(
    ctx: &ShardCtx,
    key: &[u8],
    id_arg: &[u8],
    rg: &ReadGroup,
    poll: bool,
) -> Result<(Stream, Group, ReadFrom), Reply> {
    let s = open_stream(ctx, key)?;
    let group = s.as_ref().and_then(|s| load_group(ctx, key, s, &rg.group));
    let (Some(s), Some(g)) = (s, group) else {
        if poll {
            // What Redis tells a client blocked on a stream or group that
            // went away while it waited.
            if live_stream_head(ctx, key).is_none() {
                return Err(Reply::err("UNBLOCKED the stream key no longer exists"));
            }
            return Err(Reply::err(
                "NOGROUP the consumer group this client was blocked on no longer exists",
            ));
        }
        return Err(Reply::err(format!(
            "NOGROUP No such key '{}' or consumer group '{}' in XREADGROUP with GROUP option",
            String::from_utf8_lossy(key),
            String::from_utf8_lossy(&rg.group)
        )));
    };
    let from = if id_arg == b"$" {
        return Err(Reply::err(
            "ERR The $ ID is meaningless in the context of XREADGROUP: you want to read the \
             history of this consumer by specifying a proper ID, or use the > ID to get new \
             messages. The $ ID would just return an empty result set.",
        ));
    } else if id_arg == b">" {
        ReadFrom::New
    } else {
        ReadFrom::History(parse_strict_id(id_arg)?)
    };
    Ok((s, g, from))
}

/// Serve one stream: `Ok(Some(entries))` when Redis would include the
/// stream in the reply (a history read always is, possibly empty).
fn serve_read(
    ctx: &ShardCtx,
    key: &[u8],
    id_arg: &[u8],
    rg: &ReadGroup,
    poll: bool,
) -> Result<Option<Vec<Reply>>, Reply> {
    let (s, g, from) = check_read(ctx, key, id_arg, rg, poll)?;
    let now = now_ms();
    let limit = rg.count.unwrap_or(usize::MAX);
    match from {
        ReadFrom::History(after) => {
            touch_consumer(ctx, key, &g, &rg.consumer, now, true, false);
            let mut out = Vec::new();
            let Some(start) = next_id(after) else {
                return Ok(Some(out));
            };
            let mut mine = Vec::new();
            pel_scan(ctx, key, &g, start, |id, p| {
                if p.owner == rg.consumer {
                    mine.push((id, p));
                }
                mine.len() < limit
            });
            for (id, p) in mine {
                match entry_payload(ctx, key, s.del, id) {
                    Some(pay) => {
                        out.push(entry_reply(id.0, id.1, &pay));
                        let st = PelState {
                            delivery_ms: now,
                            delivery_count: p.delivery_count.saturating_add(1),
                            ..p
                        };
                        pel_write(ctx, key, &g, id, &st);
                    }
                    // A pending entry deleted from the stream: its id, no data.
                    None => out.push(Reply::Array(vec![id_reply(id), Reply::NullArray])),
                }
            }
            Ok(Some(out))
        }
        ReadFrom::New => {
            let cur = g.cursor();
            let entries = entries_after(ctx, key, s.del, cur.id, limit);
            if entries.is_empty() {
                // Redis creates the consumer and stamps seen-time even when
                // there is nothing to serve; a repeated poll does not.
                if !poll {
                    touch_consumer(ctx, key, &g, &rg.consumer, now, true, false);
                }
                return Ok(None);
            }
            let mut stats = Stats::new(ctx, key, &s);
            let mut c = cur;
            let mut out = Vec::with_capacity(entries.len());
            for (ms, seq, pay) in &entries {
                let id = (*ms, *seq);
                c = stats.advance(c, id);
                out.push(entry_reply(*ms, *seq, pay));
                if !rg.noack {
                    let prior = pel_raw(ctx, key, &g, id);
                    pel_deliver(
                        ctx,
                        key,
                        &g,
                        id,
                        prior.as_ref(),
                        Delivery {
                            owner: &rg.consumer,
                            at_ms: now,
                            count: 1,
                        },
                    );
                }
            }
            save_group(ctx, key, &g.name, &g.state.advanced(c));
            touch_consumer(ctx, key, &g, &rg.consumer, now, true, !rg.noack);
            Ok(Some(out))
        }
    }
}

// ---------------------------------------------------------------------------
// XACK
// ---------------------------------------------------------------------------

pub async fn xack(engine: &Arc<Engine>, args: &[Vec<u8>]) -> Reply {
    if args.len() < 4 {
        return Reply::wrong_args("xack");
    }
    let key = args[1].clone();
    if let Some(r) = routed(engine, &key, args).await {
        return r;
    }
    if !groups_enabled(engine) {
        return Reply::err(ERR_GATE);
    }
    engine.ensure_local(&key).await;
    let args = args.to_vec();
    engine
        .store
        .run_key(&args[1].clone(), move |ctx| {
            let s = match open_stream(ctx, &key) {
                Ok(s) => s,
                Err(r) => return r,
            };
            // No key or group: nothing to acknowledge (even with bad ids).
            let Some(g) = s.as_ref().and_then(|s| load_group(ctx, &key, s, &args[2])) else {
                return Reply::Int(0);
            };
            let mut ids = Vec::with_capacity(args.len() - 3);
            for a in &args[3..] {
                match parse_strict_id(a) {
                    Ok(id) => ids.push(id),
                    Err(r) => return r,
                }
            }
            let mut acked = 0;
            for id in ids {
                if let Some(p) = pel_live(ctx, &key, &g, id) {
                    pel_ack(ctx, &key, &g, id, &p);
                    acked += 1;
                }
            }
            Reply::Int(acked)
        })
        .await
}

// ---------------------------------------------------------------------------
// XPENDING
// ---------------------------------------------------------------------------

fn no_key_or_group(key: &[u8], group: &[u8]) -> Reply {
    Reply::err(format!(
        "NOGROUP No such key '{}' or consumer group '{}'",
        String::from_utf8_lossy(key),
        String::from_utf8_lossy(group)
    ))
}

pub async fn xpending(engine: &Arc<Engine>, args: &[Vec<u8>]) -> Reply {
    if args.len() < 3 {
        return Reply::wrong_args("xpending");
    }
    let key = args[1].clone();
    if let Some(r) = routed(engine, &key, args).await {
        return r;
    }
    engine.ensure_local(&key).await;
    let args = args.to_vec();
    engine
        .store
        .run_key(&key, move |ctx| xpending_local(ctx, &args))
        .await
}

struct PendingRange {
    min_idle: i64,
    start: Id,
    end: Id,
    count: usize,
    consumer: Option<Vec<u8>>,
}

fn parse_pending_range(args: &[Vec<u8>]) -> Result<PendingRange, Reply> {
    let mut at = 3;
    let mut min_idle = 0;
    if eq_ignore_case(&args[3], "IDLE") {
        min_idle = parse_int(&args[4]).ok_or_else(Reply::not_int)?;
        if args.len() < 8 {
            return Err(Reply::syntax());
        }
        at += 2;
    }
    let count = parse_int(&args[at + 2]).ok_or_else(Reply::not_int)?.max(0) as usize;
    let start = parse_range_bound(&args[at], true)?;
    let end = parse_range_bound(&args[at + 1], false)?;
    let consumer = args.get(at + 3).cloned();
    Ok(PendingRange {
        min_idle,
        start,
        end,
        count,
        consumer,
    })
}

fn xpending_local(ctx: &ShardCtx, args: &[Vec<u8>]) -> Reply {
    let (key, gname) = (&args[1], &args[2]);
    if args.len() != 3 && !(6..=9).contains(&args.len()) {
        return Reply::syntax();
    }
    let range = if args.len() >= 6 {
        match parse_pending_range(args) {
            Ok(r) => Some(r),
            Err(e) => return e,
        }
    } else {
        None
    };
    let s = match open_stream(ctx, key) {
        Ok(s) => s,
        Err(r) => return r,
    };
    let Some(g) = s.as_ref().and_then(|s| load_group(ctx, key, s, gname)) else {
        return no_key_or_group(key, gname);
    };
    let now = now_ms() as i64;
    let Some(range) = range else {
        // Summary form.
        let pel = pel_all(ctx, key, &g);
        let (Some((first, _)), Some((last, _))) = (pel.first(), pel.last()) else {
            return Reply::Array(vec![
                Reply::Int(0),
                Reply::Null,
                Reply::Null,
                Reply::NullArray,
            ]);
        };
        let mut per: BTreeMap<&[u8], i64> = BTreeMap::new();
        for (_, p) in &pel {
            *per.entry(&p.owner).or_default() += 1;
        }
        let consumers = per
            .into_iter()
            .map(|(name, n)| {
                Reply::Array(vec![
                    Reply::Bulk(name.to_vec()),
                    Reply::Bulk(n.to_string().into_bytes()),
                ])
            })
            .collect();
        return Reply::Array(vec![
            Reply::Int(pel.len() as i64),
            id_reply(*first),
            id_reply(*last),
            Reply::Array(consumers),
        ]);
    };
    if let Some(c) = &range.consumer {
        let exists = consumer_raw(ctx, key, &g, c).is_some_and(|st| !st.deleted)
            || pel_all(ctx, key, &g).iter().any(|(_, p)| p.owner == *c);
        if !exists {
            return Reply::Array(Vec::new());
        }
    }
    let mut out = Vec::new();
    let mut left = range.count;
    if left > 0 && range.start <= range.end {
        pel_scan(ctx, key, &g, range.start, |id, p| {
            if id > range.end {
                return false;
            }
            if range.consumer.as_ref().is_some_and(|c| *c != p.owner) {
                return true;
            }
            let idle = (now - p.delivery_ms as i64).max(0);
            if range.min_idle != 0 && idle < range.min_idle {
                return true;
            }
            out.push(Reply::Array(vec![
                id_reply(id),
                Reply::Bulk(p.owner.clone()),
                Reply::Int(idle),
                Reply::Int(p.delivery_count as i64),
            ]));
            left -= 1;
            left > 0
        });
    }
    Reply::Array(out)
}

// ---------------------------------------------------------------------------
// XCLAIM / XAUTOCLAIM
// ---------------------------------------------------------------------------

pub async fn xclaim(engine: &Arc<Engine>, args: &[Vec<u8>]) -> Reply {
    if args.len() < 6 {
        return Reply::wrong_args("xclaim");
    }
    let key = args[1].clone();
    if let Some(r) = routed(engine, &key, args).await {
        return r;
    }
    if !groups_enabled(engine) {
        return Reply::err(ERR_GATE);
    }
    engine.ensure_local(&key).await;
    let args = args.to_vec();
    engine
        .store
        .run_key(&key, move |ctx| xclaim_local(ctx, &args))
        .await
}

fn xclaim_local(ctx: &ShardCtx, args: &[Vec<u8>]) -> Reply {
    let (key, gname, cname) = (&args[1], &args[2], &args[3]);
    let s = match open_stream(ctx, key) {
        Ok(s) => s,
        Err(r) => return r,
    };
    let (Some(s), Some(g)) = (
        s.as_ref(),
        s.as_ref().and_then(|s| load_group(ctx, key, s, gname)),
    ) else {
        return no_key_or_group(key, gname);
    };
    let Some(min_idle) = parse_int(&args[4]) else {
        return Reply::err("ERR Invalid min-idle-time argument for XCLAIM");
    };
    let min_idle = min_idle.max(0);
    let mut ids = Vec::new();
    let mut j = 5;
    while j < args.len() {
        match parse_id(&args[j], 0, false) {
            Some(id) => ids.push(id),
            None => break,
        }
        j += 1;
    }
    let now = now_ms() as i64;
    let mut force = false;
    let mut justid = false;
    let mut delivery: Option<i64> = None;
    let mut retry: Option<i64> = None;
    let mut last_id: Id = (0, 0);
    while j < args.len() {
        let more = j + 1 < args.len();
        let opt = &args[j];
        if eq_ignore_case(opt, "FORCE") {
            force = true;
        } else if eq_ignore_case(opt, "JUSTID") {
            justid = true;
        } else if eq_ignore_case(opt, "IDLE") && more {
            j += 1;
            let Some(v) = parse_int(&args[j]) else {
                return Reply::err("ERR Invalid IDLE option argument for XCLAIM");
            };
            delivery = Some(now - v);
        } else if eq_ignore_case(opt, "TIME") && more {
            j += 1;
            let Some(v) = parse_int(&args[j]) else {
                return Reply::err("ERR Invalid TIME option argument for XCLAIM");
            };
            delivery = Some(v);
        } else if eq_ignore_case(opt, "RETRYCOUNT") && more {
            j += 1;
            let Some(v) = parse_int(&args[j]) else {
                return Reply::err("ERR Invalid RETRYCOUNT option argument for XCLAIM");
            };
            retry = Some(v);
        } else if eq_ignore_case(opt, "LASTID") && more {
            j += 1;
            match parse_strict_id(&args[j]) {
                Ok(id) => last_id = id,
                Err(r) => return r,
            }
        } else {
            return Reply::err(format!(
                "ERR Unrecognized XCLAIM option '{}'",
                String::from_utf8_lossy(opt)
            ));
        }
        j += 1;
    }
    // A delivery time in the future or before the epoch is clamped to now,
    // as Redis does (clients compute it from their own clocks).
    let delivery_ms = match delivery {
        Some(t) if (0..=now).contains(&t) => t as u64,
        _ => now as u64,
    };
    let mut g = g;
    if last_id > g.cursor().id {
        let c = g.cursor();
        g.state = g.state.advanced(Cursor {
            id: last_id,
            entries_read: c.entries_read,
        });
        save_group(ctx, key, &g.name, &g.state);
    }
    touch_consumer(ctx, key, &g, cname, now as u64, true, false);
    let mut out = Vec::new();
    let mut claimed_any = false;
    for id in ids {
        let prior = pel_raw(ctx, key, &g, id);
        let live = prior.clone().filter(|p| !p.acked);
        let Some(pay) = entry_payload(ctx, key, s.del, id) else {
            // The entry is gone from the stream: drop it from the PEL.
            if let Some(p) = &live {
                pel_ack(ctx, key, &g, id, p);
            }
            continue;
        };
        let base = match (&live, force) {
            (Some(p), _) => {
                let idle = now - p.delivery_ms as i64;
                if min_idle != 0 && idle < min_idle {
                    continue;
                }
                p.delivery_count
            }
            // FORCE creates the pending entry (Redis starts it at one
            // delivery before this claim's increment).
            (None, true) => 1,
            (None, false) => continue,
        };
        let count = match retry {
            Some(n) if n >= 0 => n as u64,
            _ if justid => base,
            _ => base.saturating_add(1),
        };
        pel_deliver(
            ctx,
            key,
            &g,
            id,
            prior.as_ref(),
            Delivery {
                owner: cname,
                at_ms: delivery_ms,
                count,
            },
        );
        out.push(if justid {
            id_reply(id)
        } else {
            entry_reply(id.0, id.1, &pay)
        });
        claimed_any = true;
    }
    if claimed_any {
        touch_consumer(ctx, key, &g, cname, now as u64, false, true);
    }
    Reply::Array(out)
}

pub async fn xautoclaim(engine: &Arc<Engine>, args: &[Vec<u8>]) -> Reply {
    if args.len() < 6 {
        return Reply::wrong_args("xautoclaim");
    }
    let key = args[1].clone();
    if let Some(r) = routed(engine, &key, args).await {
        return r;
    }
    if !groups_enabled(engine) {
        return Reply::err(ERR_GATE);
    }
    engine.ensure_local(&key).await;
    let args = args.to_vec();
    engine
        .store
        .run_key(&key, move |ctx| xautoclaim_local(ctx, &args))
        .await
}

fn xautoclaim_local(ctx: &ShardCtx, args: &[Vec<u8>]) -> Reply {
    let (key, gname, cname) = (&args[1], &args[2], &args[3]);
    let Some(min_idle) = parse_int(&args[4]) else {
        return Reply::err("ERR Invalid min-idle-time argument for XAUTOCLAIM");
    };
    let min_idle = min_idle.max(0);
    let start = match parse_range_bound(&args[5], true) {
        Ok(id) => id,
        Err(r) => return r,
    };
    const ATTEMPTS_FACTOR: i64 = 10;
    let mut count: i64 = 100;
    let mut justid = false;
    let mut j = 6;
    while j < args.len() {
        let more = j + 1 < args.len();
        if eq_ignore_case(&args[j], "COUNT") && more {
            let max = i64::MAX / ATTEMPTS_FACTOR;
            match parse_int(&args[j + 1]) {
                Some(n) if (1..=max).contains(&n) => count = n,
                _ => return Reply::err("ERR COUNT must be > 0"),
            }
            j += 1;
        } else if eq_ignore_case(&args[j], "JUSTID") {
            justid = true;
        } else {
            return Reply::syntax();
        }
        j += 1;
    }
    let s = match open_stream(ctx, key) {
        Ok(s) => s,
        Err(r) => return r,
    };
    let (Some(s), Some(g)) = (
        s.as_ref(),
        s.as_ref().and_then(|s| load_group(ctx, key, s, gname)),
    ) else {
        return no_key_or_group(key, gname);
    };
    let now = now_ms() as i64;
    touch_consumer(ctx, key, &g, cname, now as u64, true, false);
    let mut attempts = count.saturating_mul(ATTEMPTS_FACTOR);
    let mut pel: Vec<(Id, PelState)> = Vec::new();
    // Read at most what the attempt budget can examine, plus the cursor.
    pel_scan(ctx, key, &g, start, |id, p| {
        pel.push((id, p));
        (pel.len() as i64) <= attempts
    });
    let mut claimed = Vec::new();
    let mut deleted = Vec::new();
    let mut i = 0;
    while attempts > 0 && count > 0 && i < pel.len() {
        attempts -= 1;
        let (id, p) = &pel[i];
        i += 1;
        let Some(pay) = entry_payload(ctx, key, s.del, *id) else {
            pel_ack(ctx, key, &g, *id, p);
            deleted.push(id_reply(*id));
            count -= 1;
            continue;
        };
        if min_idle != 0 && now - (p.delivery_ms as i64) < min_idle {
            continue;
        }
        let n = if justid {
            p.delivery_count
        } else {
            p.delivery_count.saturating_add(1)
        };
        pel_deliver(
            ctx,
            key,
            &g,
            *id,
            Some(p),
            Delivery {
                owner: cname,
                at_ms: now as u64,
                count: n,
            },
        );
        claimed.push(if justid {
            id_reply(*id)
        } else {
            entry_reply(id.0, id.1, &pay)
        });
        count -= 1;
    }
    if !claimed.is_empty() {
        touch_consumer(ctx, key, &g, cname, now as u64, false, true);
    }
    let next = pel.get(i).map_or((0, 0), |(id, _)| *id);
    Reply::Array(vec![
        id_reply(next),
        Reply::Array(claimed),
        Reply::Array(deleted),
    ])
}

// ---------------------------------------------------------------------------
// XINFO
// ---------------------------------------------------------------------------

pub async fn xinfo(engine: &Arc<Engine>, args: &[Vec<u8>]) -> Reply {
    if args.len() < 2 {
        return Reply::wrong_args("xinfo");
    }
    let sub = String::from_utf8_lossy(&args[1]).to_uppercase();
    let arity_ok = match sub.as_str() {
        "HELP" => {
            return if args.len() == 2 {
                help(XINFO_HELP)
            } else {
                Reply::wrong_args("xinfo|help")
            };
        }
        "STREAM" => args.len() >= 3,
        "GROUPS" => args.len() == 3,
        "CONSUMERS" => args.len() == 4,
        _ => {
            return Reply::err(format!(
                "ERR unknown subcommand '{}'. Try XINFO HELP.",
                String::from_utf8_lossy(&args[1])
            ))
        }
    };
    if !arity_ok {
        return Reply::wrong_args(&format!("xinfo|{}", sub.to_lowercase()));
    }
    let key = args[2].clone();
    if let Some(r) = routed(engine, &key, args).await {
        return r;
    }
    engine.ensure_local(&key).await;
    let args = args.to_vec();
    engine
        .store
        .run_key(&args[2].clone(), move |ctx| {
            let s = match open_stream(ctx, &key) {
                Ok(Some(s)) => s,
                Ok(None) => return Reply::err("ERR no such key"),
                Err(r) => return r,
            };
            match sub.as_str() {
                "STREAM" => xinfo_stream(ctx, &key, &s, &args),
                "GROUPS" => xinfo_groups(ctx, &key, &s),
                _ => xinfo_consumers(ctx, &key, &s, &args[3]),
            }
        })
        .await
}

/// Every consumer of a group with its pending count: the live consumer
/// records, plus any owner of a pending entry whose record is missing — a
/// claim that raced a `DELCONSUMER` on another node — so every pending
/// entry's owner is listed, as in Redis.
fn consumers_with_pending(
    ctx: &ShardCtx,
    key: &[u8],
    g: &Group,
    pel: &[(Id, PelState)],
) -> BTreeMap<Vec<u8>, (ConsumerState, i64)> {
    let records = consumer_records(ctx, key, g);
    let mut out: BTreeMap<Vec<u8>, (ConsumerState, i64)> = records
        .iter()
        .map(|(name, st)| (name.clone(), (*st, 0)))
        .collect();
    for (_, p) in pel {
        let e = out.entry(p.owner.clone()).or_insert((
            ConsumerState {
                epoch: 0,
                deleted: false,
                seen_ms: 0,
                active_ms: 0,
            },
            0,
        ));
        e.1 += 1;
        if !records.contains_key(&p.owner) {
            // An orphaned owner: its last delivery is its last interaction.
            e.0.seen_ms = e.0.seen_ms.max(p.delivery_ms);
            e.0.active_ms = e.0.active_ms.max(p.delivery_ms);
        }
    }
    out
}

fn xinfo_groups(ctx: &ShardCtx, key: &[u8], s: &Stream) -> Reply {
    let mut stats = Stats::new(ctx, key, s);
    let mut out = Vec::new();
    for g in list_groups(ctx, key, s) {
        let pel = pel_all(ctx, key, &g);
        let consumers = consumers_with_pending(ctx, key, &g, &pel);
        let c = g.cursor();
        out.push(Reply::Map(vec![
            (Reply::bulk_str("name"), Reply::Bulk(g.name.clone())),
            (
                Reply::bulk_str("consumers"),
                Reply::Int(consumers.len() as i64),
            ),
            (Reply::bulk_str("pending"), Reply::Int(pel.len() as i64)),
            (Reply::bulk_str("last-delivered-id"), id_reply(c.id)),
            (Reply::bulk_str("entries-read"), entries_read_reply(c)),
            (Reply::bulk_str("lag"), opt_int(stats.lag(c))),
        ]));
    }
    Reply::Array(out)
}

fn xinfo_consumers(ctx: &ShardCtx, key: &[u8], s: &Stream, gname: &[u8]) -> Reply {
    let Some(g) = load_group(ctx, key, s, gname) else {
        return Reply::err(format!(
            "NOGROUP No such consumer group '{}' for key name '{}'",
            String::from_utf8_lossy(gname),
            String::from_utf8_lossy(key)
        ));
    };
    let now = now_ms() as i64;
    let pel = pel_all(ctx, key, &g);
    let out = consumers_with_pending(ctx, key, &g, &pel)
        .into_iter()
        .map(|(name, (st, pending))| {
            let inactive = if st.active_ms == 0 {
                -1
            } else {
                (now - st.active_ms as i64).max(0)
            };
            Reply::Map(vec![
                (Reply::bulk_str("name"), Reply::Bulk(name)),
                (Reply::bulk_str("pending"), Reply::Int(pending)),
                (
                    Reply::bulk_str("idle"),
                    Reply::Int((now - st.seen_ms as i64).max(0)),
                ),
                (Reply::bulk_str("inactive"), Reply::Int(inactive)),
            ])
        })
        .collect();
    Reply::Array(out)
}

fn xinfo_stream(ctx: &ShardCtx, key: &[u8], s: &Stream, args: &[Vec<u8>]) -> Reply {
    let mut full = false;
    let mut count: usize = 10;
    if args.len() > 3 {
        let valid = eq_ignore_case(&args[3], "FULL")
            && (args.len() == 4 || (args.len() == 6 && eq_ignore_case(&args[4], "COUNT")));
        if !valid {
            return subcommand_syntax("XINFO", &args[1]);
        }
        full = true;
        if args.len() == 6 {
            let Some(n) = parse_int(&args[5]) else {
                return Reply::not_int();
            };
            count = if n < 0 { 10 } else { n as usize };
        }
    }
    let limit = if count == 0 { usize::MAX } else { count };
    let entries = collect_entries(ctx, key, s.del);
    let last_id = effective_last_id(ctx, key, s.meta).unwrap_or((0, 0));
    let first_id = entries.first().map_or((0, 0), |(ms, seq, _)| (*ms, *seq));
    let mut m = vec![
        (Reply::bulk_str("length"), Reply::Int(entries.len() as i64)),
        (Reply::bulk_str("radix-tree-keys"), Reply::Int(1)),
        (Reply::bulk_str("radix-tree-nodes"), Reply::Int(2)),
        (Reply::bulk_str("last-generated-id"), id_reply(last_id)),
        (
            Reply::bulk_str("max-deleted-entry-id"),
            id_reply(s.meta.max_deleted_id),
        ),
        (
            Reply::bulk_str("entries-added"),
            Reply::Int(s.meta.entries_added as i64),
        ),
        (
            Reply::bulk_str("recorded-first-entry-id"),
            id_reply(first_id),
        ),
    ];
    let groups = list_groups(ctx, key, s);
    if !full {
        let first = entries
            .first()
            .map_or(Reply::Null, |(ms, seq, pay)| entry_reply(*ms, *seq, pay));
        let last = entries
            .last()
            .map_or(Reply::Null, |(ms, seq, pay)| entry_reply(*ms, *seq, pay));
        m.push((Reply::bulk_str("groups"), Reply::Int(groups.len() as i64)));
        m.push((Reply::bulk_str("first-entry"), first));
        m.push((Reply::bulk_str("last-entry"), last));
        return Reply::Map(m);
    }
    let shown = entries
        .iter()
        .take(limit)
        .map(|(ms, seq, pay)| entry_reply(*ms, *seq, pay))
        .collect();
    m.push((Reply::bulk_str("entries"), Reply::Array(shown)));
    let mut stats = Stats::new(ctx, key, s);
    let mut gout = Vec::new();
    for g in groups {
        let pel = pel_all(ctx, key, &g);
        let c = g.cursor();
        let pending = pel
            .iter()
            .take(limit)
            .map(|(id, p)| {
                Reply::Array(vec![
                    id_reply(*id),
                    Reply::Bulk(p.owner.clone()),
                    Reply::Int(p.delivery_ms as i64),
                    Reply::Int(p.delivery_count as i64),
                ])
            })
            .collect();
        let consumers = consumers_with_pending(ctx, key, &g, &pel)
            .into_iter()
            .map(|(name, (st, n))| {
                let mine = pel
                    .iter()
                    .filter(|(_, p)| p.owner == name)
                    .take(limit)
                    .map(|(id, p)| {
                        Reply::Array(vec![
                            id_reply(*id),
                            Reply::Int(p.delivery_ms as i64),
                            Reply::Int(p.delivery_count as i64),
                        ])
                    })
                    .collect();
                let active = if st.active_ms == 0 {
                    -1
                } else {
                    st.active_ms as i64
                };
                Reply::Map(vec![
                    (Reply::bulk_str("name"), Reply::Bulk(name)),
                    (Reply::bulk_str("seen-time"), Reply::Int(st.seen_ms as i64)),
                    (Reply::bulk_str("active-time"), Reply::Int(active)),
                    (Reply::bulk_str("pel-count"), Reply::Int(n)),
                    (Reply::bulk_str("pending"), Reply::Array(mine)),
                ])
            })
            .collect();
        gout.push(Reply::Map(vec![
            (Reply::bulk_str("name"), Reply::Bulk(g.name.clone())),
            (Reply::bulk_str("last-delivered-id"), id_reply(c.id)),
            (Reply::bulk_str("entries-read"), entries_read_reply(c)),
            (Reply::bulk_str("lag"), opt_int(stats.lag(c))),
            (Reply::bulk_str("pel-count"), Reply::Int(pel.len() as i64)),
            (Reply::bulk_str("pending"), Reply::Array(pending)),
            (Reply::bulk_str("consumers"), Reply::Array(consumers)),
        ]));
    }
    m.push((Reply::bulk_str("groups"), Reply::Array(gout)));
    Reply::Map(m)
}

// ---------------------------------------------------------------------------
// COPY / RENAME
// ---------------------------------------------------------------------------

/// The visible consumer-group records of a stream, as `(suffix, value)`, for
/// COPY/RENAME (which copy groups with the stream, as Redis does).
pub(crate) fn collect_group_records(ctx: &ShardCtx, key: &[u8]) -> Vec<(Vec<u8>, Vec<u8>)> {
    let Ok(Some(s)) = open_stream(ctx, key) else {
        return Vec::new();
    };
    let mut out = Vec::new();
    for g in list_groups(ctx, key, &s) {
        let gk = ikey::stream_group_key(key, &g.name);
        if let Some(v) = get_raw(ctx, &gk) {
            out.push((gk, v));
        }
        for kind in [SG_CONSUMER, SG_PEL] {
            let prefix = ikey::stream_group_sub_prefix(key, kind, &g.name, Some(g.inc));
            scan_prefix_cmd(ctx, &prefix, |k, v| {
                let live = match kind {
                    SG_CONSUMER => decode_consumer_record(v).is_some_and(|(_, st)| !st.deleted),
                    _ => decode_pel_record(v).is_some_and(|(_, st)| !st.acked),
                };
                if live {
                    out.push((k.to_vec(), v.to_vec()));
                }
                true
            });
        }
    }
    out.into_iter()
        .filter_map(|(k, v)| Some((ikey::parse(&k)?.suffix.to_vec(), v)))
        .collect()
}

/// Write records from [`collect_group_records`] under stream `dst`, as fresh
/// incarnations newer than `dst`'s delete clock. Call after the destination
/// head is written.
pub(crate) fn transplant_group_records(
    ctx: &ShardCtx,
    dst: &[u8],
    records: Vec<(Vec<u8>, Vec<u8>)>,
) {
    let del = crate::cmd::generic::get_head_del(ctx, dst);
    let mut incs: BTreeMap<Vec<u8>, Inc> = BTreeMap::new();
    for (suffix, value) in &records {
        let Some(sg) = ikey::parse_stream_group_suffix(suffix) else {
            continue;
        };
        if sg.kind != SG_GROUP {
            continue;
        }
        let Some((_, st)) = decode_group_record(value) else {
            continue;
        };
        let Some(cursor) = st.cursor() else {
            continue;
        };
        let inc = dot_after(ctx, del);
        let fresh = GroupState::Live {
            inc,
            set_v: inc,
            set: cursor,
            adv: None,
        };
        save_group(ctx, dst, sg.group, &fresh);
        incs.insert(sg.group.to_vec(), inc_of(inc));
    }
    for (suffix, value) in &records {
        let Some(sg) = ikey::parse_stream_group_suffix(suffix) else {
            continue;
        };
        let Some(&inc) = incs.get(sg.group) else {
            continue;
        };
        match sg.kind {
            SG_CONSUMER => {
                if let Some((_, st)) = decode_consumer_record(value) {
                    let st = ConsumerState { epoch: 0, ..st };
                    store::write_merged(
                        ctx,
                        &ikey::stream_consumer_key(dst, sg.group, inc, sg.rest),
                        &encode_consumer_record(dot_now(ctx), &st),
                    );
                }
            }
            SG_PEL => {
                if let (Some((_, st)), Ok(ms), Ok(seq)) = (
                    decode_pel_record(value),
                    <[u8; 8]>::try_from(&sg.rest[..8]),
                    <[u8; 8]>::try_from(&sg.rest[8..]),
                ) {
                    let id = (u64::from_be_bytes(ms), u64::from_be_bytes(seq));
                    let st = PelState { epoch: 0, ..st };
                    store::write_merged(
                        ctx,
                        &ikey::stream_pel_key(dst, sg.group, inc, id),
                        &encode_pel_record(dot_now(ctx), &st),
                    );
                }
            }
            _ => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn id_parsers_follow_redis() {
        assert_eq!(parse_strict_id(b"5").unwrap(), (5, 0));
        assert_eq!(parse_strict_id(b"5-3").unwrap(), (5, 3));
        assert!(parse_strict_id(b"-").is_err());
        assert!(parse_strict_id(b"+5").is_err());
        assert!(parse_strict_id(b"5-").is_err());
        assert_eq!(parse_range_bound(b"-", true).unwrap(), (0, 0));
        assert_eq!(parse_range_bound(b"+", false).unwrap(), MAX_ID);
        assert_eq!(parse_range_bound(b"5", false).unwrap(), (5, u64::MAX));
        assert_eq!(parse_range_bound(b"(5-1", true).unwrap(), (5, 2));
        assert_eq!(parse_range_bound(b"(5-0", false).unwrap(), (4, u64::MAX));
        assert!(parse_range_bound(b"(+", true).is_err());
        assert!(parse_range_bound(b"(-", false).is_err());
    }

    #[test]
    fn readgroup_command_drops_block() {
        let args: Vec<Vec<u8>> = [
            "XREADGROUP",
            "GROUP",
            "g",
            "c",
            "BLOCK",
            "0",
            "COUNT",
            "2",
            "NOACK",
            "STREAMS",
            "a",
            "b",
            ">",
            "0",
        ]
        .iter()
        .map(|s| s.as_bytes().to_vec())
        .collect();
        let rg = parse_xreadgroup(&args).unwrap();
        assert_eq!(rg.block, Some(None));
        let cmd: Vec<String> = rg
            .command(&rg.keys[1..], &rg.ids[1..])
            .into_iter()
            .map(|a| String::from_utf8(a).unwrap())
            .collect();
        assert_eq!(
            cmd,
            [
                "XREADGROUP",
                "GROUP",
                "g",
                "c",
                "COUNT",
                "2",
                "NOACK",
                "STREAMS",
                "b",
                "0"
            ]
        );
    }
}
