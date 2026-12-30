//! Stream family (design/02 §Streams, design/03 §Streams).
//!
//! Each entry is an LWW record at `stream_entry_key(key, ms, seq)` whose
//! payload is the entry's field/value pairs. Entry ids are `ms-seq`; auto ids
//! embed the origin node in the sequence half so they are cluster-unique
//! without coordination. XDEL/XTRIM write per-entry LWW tombstones. Consumer
//! groups (XGROUP, XREADGROUP, XACK, …) and XINFO live in `cmd::xgroup`.

use std::sync::Arc;

use crate::cmd::{eq_ignore_case, parse_u64};
use crate::reply::Reply;
use crate::store::{
    check_type, ensure_head, get_pop_hint, get_raw, key_type, new_lww, new_tombstone, now_ms,
    scan_back_cmd, scan_from_cmd, set_pop_hint, set_pop_hint_empty, visible, write_merged, PopHint,
    ShardCtx,
};
use crate::Engine;
use marekvs_core::envelope::{head, Envelope, RecordType};
use marekvs_core::ikey::{self, Tag};

const STREAM_META_MAGIC: &[u8; 4] = b"MVS1";

#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct StreamMeta {
    pub(crate) last_id: (u64, u64),
    pub(crate) entries_added: u64,
    pub(crate) max_deleted_id: (u64, u64),
}

fn encode_stream_head(del_hlc: u64, meta: StreamMeta) -> Vec<u8> {
    let mut out = head::encode(head::CTYPE_STREAM, del_hlc);
    out.extend_from_slice(STREAM_META_MAGIC);
    out.extend_from_slice(&meta.last_id.0.to_be_bytes());
    out.extend_from_slice(&meta.last_id.1.to_be_bytes());
    out.extend_from_slice(&meta.entries_added.to_be_bytes());
    out.extend_from_slice(&meta.max_deleted_id.0.to_be_bytes());
    out.extend_from_slice(&meta.max_deleted_id.1.to_be_bytes());
    out
}

fn decode_stream_meta(payload: &[u8]) -> StreamMeta {
    let base = 9;
    if payload.len() < base + 44 || &payload[base..base + 4] != STREAM_META_MAGIC {
        return StreamMeta::default();
    }
    let mut p = base + 4;
    let read = |buf: &[u8], p: &mut usize| -> u64 {
        let v = u64::from_be_bytes(buf[*p..*p + 8].try_into().unwrap());
        *p += 8;
        v
    };
    let last_ms = read(payload, &mut p);
    let last_seq = read(payload, &mut p);
    let entries_added = read(payload, &mut p);
    let del_ms = read(payload, &mut p);
    let del_seq = read(payload, &mut p);
    StreamMeta {
        last_id: (last_ms, last_seq),
        entries_added,
        max_deleted_id: (del_ms, del_seq),
    }
}

pub(crate) fn stream_head(ctx: &ShardCtx, key: &[u8]) -> Option<(Envelope, u64, StreamMeta)> {
    let raw = get_raw(ctx, &ikey::head_key(key))?;
    let (env, pay) = Envelope::decode(&raw)?;
    let (ctype, del) = head::decode(pay)?;
    if ctype != head::CTYPE_STREAM {
        return None;
    }
    Some((env, del, decode_stream_meta(pay)))
}

/// Like `stream_head` but treats a tombstoned/expired stream head as absent.
/// Read/metadata ops (XINFO, XSETID) must not operate on a DEL'd or
/// TTL-expired stream; the mutating ops (XADD/XDEL/XTRIM) keep using
/// `stream_head` because they need the tombstone's delete clock to recreate
/// or merge.
pub(crate) fn live_stream_head(ctx: &ShardCtx, key: &[u8]) -> Option<(Envelope, u64, StreamMeta)> {
    let (env, del, meta) = stream_head(ctx, key)?;
    if env.is_tombstone() || env.is_expired(now_ms()) {
        return None;
    }
    Some((env, del, meta))
}

/// Error reply when a stream read/metadata op finds no live stream: `no such
/// key` when the key is absent or a dead/empty stream, WRONGTYPE when a live
/// key of another type occupies it. (`key_type` already returns None for a
/// tombstoned/expired/empty collection, so a dead stream maps to no-such-key.)
pub(crate) fn no_live_stream_err(ctx: &ShardCtx, key: &[u8]) -> Reply {
    match key_type(ctx, key) {
        None => Reply::err("ERR no such key"),
        Some(_) => Reply::wrongtype(),
    }
}

pub(crate) fn write_stream_head(ctx: &ShardCtx, key: &[u8], ttl: u64, del: u64, meta: StreamMeta) {
    let env = Envelope::head(ctx.hlc.now(), ctx.node_id).with_ttl(ttl);
    write_merged(
        ctx,
        &ikey::head_key(key),
        &env.encode_with(&encode_stream_head(del, meta)),
    );
}

pub(crate) fn max_id(a: (u64, u64), b: (u64, u64)) -> (u64, u64) {
    if a >= b {
        a
    } else {
        b
    }
}

// ---------------------------------------------------------------------------
// field/value payload codec (private varint copies)
// ---------------------------------------------------------------------------

fn put_varint(out: &mut Vec<u8>, mut v: u64) {
    loop {
        let b = (v & 0x7F) as u8;
        v >>= 7;
        if v == 0 {
            out.push(b);
            return;
        }
        out.push(b | 0x80);
    }
}

fn get_varint(buf: &[u8]) -> Option<(u64, usize)> {
    let mut v = 0u64;
    let mut shift = 0;
    for (i, &b) in buf.iter().enumerate() {
        v |= ((b & 0x7F) as u64) << shift;
        if b & 0x80 == 0 {
            return Some((v, i + 1));
        }
        shift += 7;
        if shift > 63 {
            return None;
        }
    }
    None
}

fn encode_fields(pairs: &[(Vec<u8>, Vec<u8>)]) -> Vec<u8> {
    let mut out = Vec::new();
    put_varint(&mut out, pairs.len() as u64);
    for (f, v) in pairs {
        put_varint(&mut out, f.len() as u64);
        out.extend_from_slice(f);
        put_varint(&mut out, v.len() as u64);
        out.extend_from_slice(v);
    }
    out
}

pub(crate) fn decode_fields(buf: &[u8]) -> Option<Vec<(Vec<u8>, Vec<u8>)>> {
    let (count, mut pos) = get_varint(buf)?;
    let mut pairs = Vec::with_capacity(count.min(1024) as usize);
    for _ in 0..count {
        let (flen, adv) = get_varint(buf.get(pos..)?)?;
        pos += adv;
        let fend = pos.checked_add(flen as usize)?;
        if buf.len() < fend {
            return None;
        }
        let field = buf[pos..fend].to_vec();
        pos = fend;
        let (vlen, adv) = get_varint(buf.get(pos..)?)?;
        pos += adv;
        let vend = pos.checked_add(vlen as usize)?;
        if buf.len() < vend {
            return None;
        }
        pairs.push((field, buf[pos..vend].to_vec()));
        pos = vend;
    }
    Some(pairs)
}

// ---------------------------------------------------------------------------
// id helpers
// ---------------------------------------------------------------------------

pub(crate) fn fmt_id(ms: u64, seq: u64) -> Vec<u8> {
    format!("{ms}-{seq}").into_bytes()
}

/// Origin-embedded sequence half → cluster-unique auto ids (design/02).
fn gen_seq(ctx: &ShardCtx) -> u64 {
    ((ctx.node_id as u64) << 20) | (ctx.hlc.now() & 0xF_FFFF)
}

enum IdSpec {
    Auto,        // "*"
    MsAuto(u64), // "ms" or "ms-*"
    Explicit(u64, u64),
}

/// The id after `(ms, seq)`: `seq + 1`, or `(ms + 1, 0)` once `seq` is
/// exhausted; `None` for the last possible id (Redis `streamIncrID`).
pub(crate) fn next_id((ms, seq): (u64, u64)) -> Option<(u64, u64)> {
    match seq.checked_add(1) {
        Some(seq) => Some((ms, seq)),
        None => ms.checked_add(1).map(|ms| (ms, 0)),
    }
}

fn parse_id_spec(b: &[u8]) -> Option<IdSpec> {
    if b == b"*" {
        return Some(IdSpec::Auto);
    }
    let s = std::str::from_utf8(b).ok()?;
    match s.split_once('-') {
        None => Some(IdSpec::MsAuto(s.parse().ok()?)),
        Some((ms, "*")) => Some(IdSpec::MsAuto(ms.parse().ok()?)),
        Some((ms, seq)) => Some(IdSpec::Explicit(ms.parse().ok()?, seq.parse().ok()?)),
    }
}

/// Parse an XRANGE bound. `-`/`+` are the open ends; a bare `ms` gets seq 0
/// as a start bound or `u64::MAX` as an end bound.
pub(crate) fn parse_range_id(b: &[u8], is_start: bool) -> Option<(u64, u64)> {
    if b == b"-" {
        return Some((0, 0));
    }
    if b == b"+" {
        return Some((u64::MAX, u64::MAX));
    }
    let s = std::str::from_utf8(b).ok()?;
    match s.split_once('-') {
        None => Some((s.parse().ok()?, if is_start { 0 } else { u64::MAX })),
        Some((ms, seq)) => Some((ms.parse().ok()?, seq.parse().ok()?)),
    }
}

// ---------------------------------------------------------------------------
// entry scans
// ---------------------------------------------------------------------------

/// Visible entries in ascending id order: `(ms, seq, payload)`.
///
/// Trimming leaves tombstones at the front of the stream, so the scan starts
/// at a cached cursor: no live entry sorts before it. The store rewinds it when
/// a live entry lands earlier, from any source (`note_live_element`).
pub(crate) fn collect_entries(ctx: &ShardCtx, key: &[u8], del: u64) -> Vec<(u64, u64, Vec<u8>)> {
    let now = now_ms();
    let mut out = Vec::new();
    let prefix = ikey::collection_prefix(Tag::StreamEntry, key);
    let start = match get_pop_hint(ctx, &prefix) {
        Some(PopHint::Empty) => return out,
        Some(PopHint::At(k)) => k,
        None => prefix.clone(),
    };
    let mut first: Option<Vec<u8>> = None;
    let mut any = false;
    scan_from_cmd(ctx, &start, &prefix, |k, v| {
        any = true;
        if let (Some(id), Some((env, pay))) = (entry_id(k), Envelope::decode(v)) {
            if visible(&env, pay, del, now).is_some() {
                if first.is_none() {
                    first = Some(k.to_vec());
                }
                out.push((id.0, id.1, pay.to_vec()));
            }
        }
        true
    });
    // Neither records anything after a failed scan (store::fault).
    match first {
        Some(k) => set_pop_hint(ctx, &prefix, &k),
        // Not for a key that holds no entries at all: reading missing streams
        // must not grow the map.
        None if any => set_pop_hint_empty(ctx, &prefix),
        None => {}
    }
    out
}

fn entry_id(k: &[u8]) -> Option<(u64, u64)> {
    let p = ikey::parse(k)?;
    if p.suffix.len() != 16 {
        return None;
    }
    Some((
        u64::from_be_bytes(p.suffix[..8].try_into().unwrap()),
        u64::from_be_bytes(p.suffix[8..16].try_into().unwrap()),
    ))
}

/// The greatest id ever written (including tombstoned entries), for
/// monotonic-id enforcement and `$`. Ids sort in key order: read the last one.
pub(crate) fn stream_last_id(ctx: &ShardCtx, key: &[u8]) -> Option<(u64, u64)> {
    let mut last = None;
    let prefix = ikey::collection_prefix(Tag::StreamEntry, key);
    scan_back_cmd(ctx, None, &prefix, |k, _v| {
        last = entry_id(k);
        last.is_none()
    });
    last
}

pub(crate) fn effective_last_id(
    ctx: &ShardCtx,
    key: &[u8],
    meta: StreamMeta,
) -> Option<(u64, u64)> {
    match stream_last_id(ctx, key) {
        Some(scan) => Some(max_id(meta.last_id, scan)),
        None if meta.last_id != (0, 0) => Some(meta.last_id),
        None => None,
    }
}

pub(crate) fn entry_visible(ctx: &ShardCtx, key: &[u8], ms: u64, seq: u64, del: u64) -> bool {
    let Some(v) = get_raw(ctx, &ikey::stream_entry_key(key, ms, seq)) else {
        return false;
    };
    let Some((env, pay)) = Envelope::decode(&v) else {
        return false;
    };
    visible(&env, pay, del, now_ms()).is_some()
}

pub(crate) fn entry_reply(ms: u64, seq: u64, payload: &[u8]) -> Reply {
    let fields = decode_fields(payload).unwrap_or_default();
    let mut fv = Vec::with_capacity(fields.len() * 2);
    for (f, v) in fields {
        fv.push(Reply::Bulk(f));
        fv.push(Reply::Bulk(v));
    }
    Reply::Array(vec![Reply::Bulk(fmt_id(ms, seq)), Reply::Array(fv)])
}

/// Tombstone the oldest visible entries beyond `maxlen`; return trimmed count.
fn trim_maxlen(ctx: &ShardCtx, key: &[u8], del: u64, maxlen: u64) -> i64 {
    let entries = collect_entries(ctx, key, del);
    let maxlen = maxlen as usize;
    if entries.len() <= maxlen {
        return 0;
    }
    let excess = entries.len() - maxlen;
    for (ms, seq, _) in entries.iter().take(excess) {
        let tomb = new_tombstone(ctx, RecordType::StreamEntry);
        write_merged(ctx, &ikey::stream_entry_key(key, *ms, *seq), &tomb);
    }
    excess as i64
}

// ---------------------------------------------------------------------------
// commands
// ---------------------------------------------------------------------------

pub async fn xadd(engine: &Arc<Engine>, args: &[Vec<u8>]) -> Reply {
    if args.len() < 5 {
        return Reply::wrong_args("xadd");
    }
    let key = args[1].clone();
    let mut i = 2;
    let mut nomkstream = false;
    let mut maxlen: Option<u64> = None;
    loop {
        if i >= args.len() {
            return Reply::wrong_args("xadd");
        }
        if eq_ignore_case(&args[i], "NOMKSTREAM") {
            nomkstream = true;
            i += 1;
        } else if eq_ignore_case(&args[i], "MAXLEN") {
            i += 1;
            if let Some(a) = args.get(i) {
                if a == b"~" || a == b"=" {
                    i += 1;
                }
            }
            match args.get(i).and_then(|b| parse_u64(b)) {
                Some(n) => maxlen = Some(n),
                None => return Reply::not_int(),
            }
            i += 1;
        } else {
            break; // this token is the id
        }
    }
    let Some(spec) = parse_id_spec(&args[i]) else {
        return Reply::err("ERR Invalid stream ID specified as stream command argument");
    };
    i += 1;
    let rest = &args[i..];
    if rest.is_empty() || !rest.len().is_multiple_of(2) {
        return Reply::wrong_args("xadd");
    }
    let fields: Vec<(Vec<u8>, Vec<u8>)> = rest
        .chunks(2)
        .map(|c| (c[0].clone(), c[1].clone()))
        .collect();

    engine
        .store
        .run_key(&args[1], move |ctx| {
            if check_type(ctx, &key, head::CTYPE_STREAM).is_err() {
                return Reply::wrongtype();
            }
            let head_state = stream_head(ctx, &key);
            let stream_exists = matches!(head_state, Some((env, _, _))
                if !env.is_tombstone() && !env.is_expired(now_ms()));
            if nomkstream && !stream_exists {
                return Reply::Null;
            }
            let meta = head_state.map(|(_, _, m)| m).unwrap_or_default();
            let last = effective_last_id(ctx, &key, meta);
            const SMALLER: &str =
                "ERR The ID specified in XADD is equal or smaller than the target stream top item";
            let (ms, seq) = match spec {
                IdSpec::Auto => {
                    let mut ms = now_ms();
                    let mut seq = gen_seq(ctx);
                    if let Some((lms, ls)) = last {
                        if ms < lms {
                            ms = lms;
                        }
                        if ms == lms && seq <= ls {
                            // Next id after the last one; carries into the
                            // millisecond when the sequence is exhausted.
                            match next_id((lms, ls)) {
                                Some(id) => (ms, seq) = id,
                                None => {
                                    return Reply::err(
                                        "ERR The stream has exhausted the last possible ID, \
                                         unable to add more items",
                                    )
                                }
                            }
                        }
                    }
                    (ms, seq)
                }
                IdSpec::MsAuto(ms) => {
                    let seq = match last {
                        Some((lms, _)) if lms > ms => return Reply::err(SMALLER),
                        // `ms-*` may not carry into the next millisecond.
                        Some((lms, ls)) if lms == ms => match ls.checked_add(1) {
                            Some(seq) => seq,
                            None => return Reply::err(SMALLER),
                        },
                        // 0-0 is not a valid id: the first `0-*` is 0-1.
                        _ if ms == 0 => 1,
                        _ => 0,
                    };
                    (ms, seq)
                }
                IdSpec::Explicit(ms, seq) => {
                    if ms == 0 && seq == 0 {
                        return Reply::err("ERR The ID specified in XADD must be greater than 0-0");
                    }
                    if let Some(l) = last {
                        if (ms, seq) <= l {
                            return Reply::err(SMALLER);
                        }
                    }
                    (ms, seq)
                }
            };

            ensure_head(ctx, &key, head::CTYPE_STREAM);
            let (head_env, del, mut meta) = stream_head(ctx, &key).unwrap_or_else(|| {
                (
                    Envelope::head(ctx.hlc.now(), ctx.node_id),
                    head_del(ctx, &key),
                    StreamMeta::default(),
                )
            });
            let rec = new_lww(ctx, RecordType::StreamEntry, &encode_fields(&fields), 0);
            write_merged(ctx, &ikey::stream_entry_key(&key, ms, seq), &rec);
            meta.last_id = max_id(meta.last_id, (ms, seq));
            meta.entries_added = meta.entries_added.saturating_add(1);
            if let Some(n) = maxlen {
                trim_maxlen(ctx, &key, del, n);
            }
            write_stream_head(ctx, &key, head_env.ttl_deadline_ms, del, meta);
            Reply::Bulk(fmt_id(ms, seq))
        })
        .await
}

/// The collection delete clock for a stream key (0 when never deleted).
fn head_del(ctx: &ShardCtx, key: &[u8]) -> u64 {
    check_type(ctx, key, head::CTYPE_STREAM).unwrap_or(0)
}

pub async fn xlen(engine: &Arc<Engine>, args: &[Vec<u8>]) -> Reply {
    if args.len() != 2 {
        return Reply::wrong_args("xlen");
    }
    let key = args[1].clone();
    engine.ensure_local(&key).await;
    engine
        .store
        .run_key(&args[1], move |ctx| {
            let Ok(del) = check_type(ctx, &key, head::CTYPE_STREAM) else {
                return Reply::wrongtype();
            };
            Reply::Int(collect_entries(ctx, &key, del).len() as i64)
        })
        .await
}

pub async fn xrange(engine: &Arc<Engine>, args: &[Vec<u8>], rev: bool) -> Reply {
    if args.len() < 4 {
        return Reply::wrong_args("xrange");
    }
    let key = args[1].clone();
    // XREVRANGE takes the high end first, then the low end.
    let (start_arg, end_arg) = if rev {
        (args[3].clone(), args[2].clone())
    } else {
        (args[2].clone(), args[3].clone())
    };
    let (Some(lo), Some(hi)) = (
        parse_range_id(&start_arg, true),
        parse_range_id(&end_arg, false),
    ) else {
        return Reply::err("ERR Invalid stream ID specified as stream command argument");
    };
    let mut count: Option<usize> = None;
    if args.len() > 4 {
        if args.len() != 6 || !eq_ignore_case(&args[4], "COUNT") {
            return Reply::syntax();
        }
        match parse_u64(&args[5]) {
            Some(n) => count = Some(n as usize),
            None => return Reply::not_int(),
        }
    }
    engine.ensure_local(&key).await;
    engine
        .store
        .run_key(&args[1], move |ctx| {
            let Ok(del) = check_type(ctx, &key, head::CTYPE_STREAM) else {
                return Reply::wrongtype();
            };
            let mut entries: Vec<(u64, u64, Vec<u8>)> = collect_entries(ctx, &key, del)
                .into_iter()
                .filter(|(ms, seq, _)| (*ms, *seq) >= lo && (*ms, *seq) <= hi)
                .collect();
            if rev {
                entries.reverse();
            }
            if let Some(n) = count {
                entries.truncate(n);
            }
            Reply::Array(
                entries
                    .into_iter()
                    .map(|(ms, seq, pay)| entry_reply(ms, seq, &pay))
                    .collect(),
            )
        })
        .await
}

/// Parse a stream BLOCK timeout in milliseconds (`getTimeoutFromObjectOrReply`
/// with `UNIT_MILLISECONDS`): `0` blocks forever (`None`).
pub(crate) fn parse_block_ms(b: &[u8]) -> Result<Option<std::time::Duration>, Reply> {
    let Some(ms) = crate::cmd::parse_i64(b) else {
        return Err(Reply::err("ERR timeout is not an integer or out of range"));
    };
    if ms < 0 {
        return Err(Reply::err("ERR timeout is negative"));
    }
    // Same century cap as the list commands: `Instant + timeout` must not
    // overflow.
    let ms = (ms as u64).min(100 * 365 * 86_400 * 1000);
    Ok((ms != 0).then(|| std::time::Duration::from_millis(ms)))
}

/// Interval of the blocking stream commands' poll (the list commands use the
/// same): a blocked reader re-checks its streams this often, which is also
/// how it notices entries that arrived by replication.
pub(crate) const BLOCK_POLL_MS: u64 = 50;

/// Where one XREAD stream starts: after an id, or only its last entry (`+`).
#[derive(Clone, Copy)]
enum ReadFrom {
    After((u64, u64)),
    Last,
}

pub async fn xread(engine: &Arc<Engine>, args: &[Vec<u8>]) -> Reply {
    // XREAD [COUNT n] [BLOCK ms] STREAMS key [key ...] id [id ...]
    let mut i = 1;
    let mut count: Option<usize> = None;
    let mut block: Option<Option<std::time::Duration>> = None;
    let mut streams_at: Option<usize> = None;
    while i < args.len() {
        let moreargs = i + 1 < args.len();
        if eq_ignore_case(&args[i], "COUNT") && moreargs {
            match crate::cmd::parse_i64(&args[i + 1]) {
                // Redis: a negative COUNT means no limit, like 0.
                Some(n) => count = (n > 0).then_some(n as usize),
                None => return Reply::not_int(),
            }
            i += 2;
        } else if eq_ignore_case(&args[i], "BLOCK") && moreargs {
            if crate::store::suspend_forbidden() {
                return Reply::err(format!(
                    "ERR {} command is not allowed with BLOCK option from scripts",
                    String::from_utf8_lossy(&args[0])
                ));
            }
            match parse_block_ms(&args[i + 1]) {
                Ok(t) => block = Some(t),
                Err(r) => return r,
            }
            i += 2;
        } else if eq_ignore_case(&args[i], "STREAMS") && moreargs {
            streams_at = Some(i + 1);
            break;
        } else if eq_ignore_case(&args[i], "GROUP") {
            return Reply::err(
                "ERR The GROUP option is only supported by XREADGROUP. You called XREAD instead.",
            );
        } else if eq_ignore_case(&args[i], "NOACK") {
            return Reply::err(
                "ERR The NOACK option is only supported by XREADGROUP. You called XREAD instead.",
            );
        } else {
            return Reply::syntax();
        }
    }
    let Some(streams_at) = streams_at else {
        return Reply::syntax();
    };
    let tail = &args[streams_at..];
    if tail.is_empty() || !tail.len().is_multiple_of(2) {
        return Reply::err(
            "ERR Unbalanced 'xread' list of streams: for each stream key an ID or '$' must be specified.",
        );
    }
    let n = tail.len() / 2;
    let keys = tail[..n].to_vec();
    let ids = tail[n..].to_vec();
    // Every ID is validated before any stream is read, as Redis does.
    for id in &ids {
        if id == b">" {
            return Reply::err(
                "ERR The > ID can be specified only when calling XREADGROUP using the GROUP \
                 <group> <consumer> option.",
            );
        }
        if id != b"$" && id != b"+" && parse_range_id(id, true).is_none() {
            return Reply::err("ERR Invalid stream ID specified as stream command argument");
        }
    }

    // Resolve `$` once: a blocked reader waits for entries newer than the
    // last id at the time of the call, not at each poll.
    let mut from = Vec::with_capacity(n);
    for (key, id_arg) in keys.iter().zip(&ids) {
        from.push(if id_arg == b"$" {
            engine.ensure_local(key).await;
            let k = key.clone();
            let last = engine
                .store
                .run_key(key, move |ctx| {
                    match check_type(ctx, &k, head::CTYPE_STREAM) {
                        Err(()) => Err(()),
                        Ok(_) => Ok(stream_head(ctx, &k)
                            .and_then(|(_, _, meta)| effective_last_id(ctx, &k, meta))
                            .unwrap_or((0, 0))),
                    }
                })
                .await;
            match last {
                Ok(l) => ReadFrom::After(l),
                Err(()) => return Reply::wrongtype(),
            }
        } else if id_arg == b"+" {
            ReadFrom::Last
        } else {
            ReadFrom::After(parse_range_id(id_arg, true).unwrap_or((0, 0)))
        });
    }

    let deadline = block.flatten().map(|d| std::time::Instant::now() + d);
    loop {
        let mut out = Vec::new();
        for (key, start) in keys.iter().zip(&from) {
            engine.ensure_local(key).await;
            let (k, start) = (key.clone(), *start);
            let entries = engine
                .store
                .run_key(key, move |ctx| {
                    let Ok(del) = check_type(ctx, &k, head::CTYPE_STREAM) else {
                        return Err(());
                    };
                    let es: Vec<Reply> = match start {
                        ReadFrom::Last => collect_entries(ctx, &k, del)
                            .pop()
                            .into_iter()
                            .map(|(ms, seq, pay)| entry_reply(ms, seq, &pay))
                            .collect(),
                        ReadFrom::After(after) => {
                            entries_after(ctx, &k, del, after, count.unwrap_or(usize::MAX))
                                .into_iter()
                                .map(|(ms, seq, pay)| entry_reply(ms, seq, &pay))
                                .collect()
                        }
                    };
                    Ok(es)
                })
                .await;
            match entries {
                Err(()) => return Reply::wrongtype(),
                Ok(es) if !es.is_empty() => {
                    out.push((Reply::Bulk(key.clone()), Reply::Array(es)));
                }
                Ok(_) => {}
            }
        }
        if !out.is_empty() {
            return Reply::PairMap(out);
        }
        // No BLOCK, a storage fault, or the timeout: reply as Redis does.
        if block.is_none()
            || crate::store::fault::command_failed()
            || deadline.is_some_and(|d| std::time::Instant::now() >= d)
        {
            return Reply::NullArray;
        }
        tokio::time::sleep(std::time::Duration::from_millis(BLOCK_POLL_MS)).await;
    }
}

/// Up to `count` visible entries with ids strictly greater than `after`, in
/// id order. Seeks to the first candidate instead of scanning the stream.
pub(crate) fn entries_after(
    ctx: &ShardCtx,
    key: &[u8],
    del: u64,
    after: (u64, u64),
    count: usize,
) -> Vec<(u64, u64, Vec<u8>)> {
    let mut out = Vec::new();
    let Some((ms, seq)) = next_id(after) else {
        return out;
    };
    if count == 0 {
        return out;
    }
    let now = now_ms();
    crate::store::scan_from_cmd(
        ctx,
        &ikey::stream_entry_key(key, ms, seq),
        &ikey::collection_prefix(Tag::StreamEntry, key),
        |k, v| {
            if let (Some(p), Some((env, pay))) = (ikey::parse(k), Envelope::decode(v)) {
                if p.suffix.len() == 16 && visible(&env, pay, del, now).is_some() {
                    let ms = u64::from_be_bytes(p.suffix[..8].try_into().unwrap());
                    let seq = u64::from_be_bytes(p.suffix[8..16].try_into().unwrap());
                    out.push((ms, seq, pay.to_vec()));
                }
            }
            out.len() < count
        },
    );
    out
}

/// The payload of the visible entry `id`, if there is one.
pub(crate) fn entry_payload(
    ctx: &ShardCtx,
    key: &[u8],
    del: u64,
    id: (u64, u64),
) -> Option<Vec<u8>> {
    let v = get_raw(ctx, &ikey::stream_entry_key(key, id.0, id.1))?;
    let (env, pay) = Envelope::decode(&v)?;
    visible(&env, pay, del, now_ms()).map(<[u8]>::to_vec)
}

pub async fn xdel(engine: &Arc<Engine>, args: &[Vec<u8>]) -> Reply {
    if args.len() < 3 {
        return Reply::wrong_args("xdel");
    }
    let key = args[1].clone();
    let id_args: Vec<Vec<u8>> = args[2..].to_vec();
    engine.ensure_local(&key).await;
    engine
        .store
        .run_key(&args[1], move |ctx| {
            let Ok(del) = check_type(ctx, &key, head::CTYPE_STREAM) else {
                return Reply::wrongtype();
            };
            let mut n = 0;
            let mut max_deleted = (0, 0);
            for id in &id_args {
                let Some((ms, seq)) = parse_range_id(id, true) else {
                    return Reply::err(
                        "ERR Invalid stream ID specified as stream command argument",
                    );
                };
                if entry_visible(ctx, &key, ms, seq, del) {
                    let tomb = new_tombstone(ctx, RecordType::StreamEntry);
                    write_merged(ctx, &ikey::stream_entry_key(&key, ms, seq), &tomb);
                    max_deleted = max_id(max_deleted, (ms, seq));
                    n += 1;
                }
            }
            if n > 0 {
                if let Some((head_env, del, mut meta)) = stream_head(ctx, &key) {
                    meta.max_deleted_id = max_id(meta.max_deleted_id, max_deleted);
                    write_stream_head(ctx, &key, head_env.ttl_deadline_ms, del, meta);
                }
            }
            Reply::Int(n)
        })
        .await
}

pub async fn xtrim(engine: &Arc<Engine>, args: &[Vec<u8>]) -> Reply {
    if args.len() < 4 {
        return Reply::wrong_args("xtrim");
    }
    let key = args[1].clone();
    let mut i = 2;
    if !eq_ignore_case(&args[i], "MAXLEN") {
        return Reply::syntax();
    }
    i += 1;
    if let Some(a) = args.get(i) {
        if a == b"~" || a == b"=" {
            i += 1;
        }
    }
    let Some(maxlen) = args.get(i).and_then(|b| parse_u64(b)) else {
        return Reply::not_int();
    };
    engine.ensure_local(&key).await;
    engine
        .store
        .run_key(&args[1], move |ctx| {
            let Ok(del) = check_type(ctx, &key, head::CTYPE_STREAM) else {
                return Reply::wrongtype();
            };
            let before = collect_entries(ctx, &key, del);
            let n = trim_maxlen(ctx, &key, del, maxlen);
            if n > 0 {
                if let Some((head_env, del, mut meta)) = stream_head(ctx, &key) {
                    let max_deleted = before
                        .iter()
                        .take(n as usize)
                        .fold((0, 0), |acc, (ms, seq, _)| max_id(acc, (*ms, *seq)));
                    meta.max_deleted_id = max_id(meta.max_deleted_id, max_deleted);
                    write_stream_head(ctx, &key, head_env.ttl_deadline_ms, del, meta);
                }
            }
            Reply::Int(n)
        })
        .await
}

pub async fn xsetid(engine: &Arc<Engine>, args: &[Vec<u8>]) -> Reply {
    if args.len() < 3 {
        return Reply::wrong_args("xsetid");
    }
    let key = args[1].clone();
    let Some(id) = parse_range_id(&args[2], true) else {
        return Reply::err("ERR Invalid stream ID specified as stream command argument");
    };
    let mut entries_added: Option<u64> = None;
    let mut max_deleted_id: Option<(u64, u64)> = None;
    let mut i = 3;
    while i < args.len() {
        if eq_ignore_case(&args[i], "ENTRIESADDED") {
            let Some(n) = args.get(i + 1).and_then(|b| parse_u64(b)) else {
                return Reply::not_int();
            };
            entries_added = Some(n);
            i += 2;
        } else if eq_ignore_case(&args[i], "MAXDELETEDID") {
            let Some(mid) = args.get(i + 1).and_then(|b| parse_range_id(b, true)) else {
                return Reply::err("ERR Invalid stream ID specified as stream command argument");
            };
            max_deleted_id = Some(mid);
            i += 2;
        } else {
            return Reply::syntax();
        }
    }
    engine.ensure_local(&key).await;
    engine
        .store
        .run_key(&args[1], move |ctx| {
            let Some((head_env, del, mut meta)) = live_stream_head(ctx, &key) else {
                return no_live_stream_err(ctx, &key);
            };
            if let Some(last) = stream_last_id(ctx, &key) {
                if id < last {
                    return Reply::err(
                        "ERR The ID specified in XSETID is smaller than the target stream top item",
                    );
                }
            }
            meta.last_id = id;
            if let Some(n) = entries_added {
                meta.entries_added = n;
            }
            if let Some(mid) = max_deleted_id {
                meta.max_deleted_id = mid;
            }
            write_stream_head(ctx, &key, head_env.ttl_deadline_ms, del, meta);
            Reply::ok()
        })
        .await
}

/// `XINFO STREAM|GROUPS|CONSUMERS|HELP` — consumer-group aware, so it lives
/// with the consumer groups (`cmd::xgroup`).
pub async fn xinfo(engine: &Arc<Engine>, args: &[Vec<u8>]) -> Reply {
    crate::cmd::xgroup::xinfo(engine, args).await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fields_roundtrip() {
        let pairs = vec![
            (b"field1".to_vec(), b"value1".to_vec()),
            (b"".to_vec(), b"empty-field".to_vec()),
        ];
        assert_eq!(decode_fields(&encode_fields(&pairs)), Some(pairs));
    }

    #[test]
    fn fields_reject_truncated() {
        let mut enc = encode_fields(&[(b"f".to_vec(), b"vvvv".to_vec())]);
        enc.pop();
        assert_eq!(decode_fields(&enc), None);
    }

    #[test]
    fn next_id_carries_and_stops_at_the_end() {
        assert_eq!(next_id((5, 3)), Some((5, 4)));
        assert_eq!(next_id((5, u64::MAX)), Some((6, 0)));
        assert_eq!(next_id((u64::MAX, u64::MAX)), None);
        assert_eq!(next_id((u64::MAX, 0)), Some((u64::MAX, 1)));
    }

    #[test]
    fn id_spec_parsing() {
        assert!(matches!(parse_id_spec(b"*"), Some(IdSpec::Auto)));
        assert!(matches!(parse_id_spec(b"5"), Some(IdSpec::MsAuto(5))));
        assert!(matches!(parse_id_spec(b"5-*"), Some(IdSpec::MsAuto(5))));
        assert!(matches!(
            parse_id_spec(b"5-3"),
            Some(IdSpec::Explicit(5, 3))
        ));
        assert!(parse_id_spec(b"5-x").is_none());
    }

    #[test]
    fn range_id_defaults() {
        assert_eq!(parse_range_id(b"-", true), Some((0, 0)));
        assert_eq!(parse_range_id(b"+", false), Some((u64::MAX, u64::MAX)));
        assert_eq!(parse_range_id(b"5", true), Some((5, 0)));
        assert_eq!(parse_range_id(b"5", false), Some((5, u64::MAX)));
        assert_eq!(parse_range_id(b"5-2", true), Some((5, 2)));
        assert!(parse_range_id(b"nope", true).is_none());
    }
}
