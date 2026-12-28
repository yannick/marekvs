//! Stream consumer groups end to end through `Engine::dispatch`, checking
//! reply shapes byte for byte in RESP2 and RESP3 against what a Redis 7.4/8
//! server sends (captured from a real `redis-server`).

use std::sync::Arc;
use std::time::{Duration, Instant};

use marekvs_engine::reply::Reply;
use marekvs_engine::store::{Store, StoreConfig};
use marekvs_engine::{Engine, ForwardErr, GroupRouter, Session};
use marekvs_resp::ReplyBuf;

fn engine() -> (tempfile::TempDir, Arc<Engine>) {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(&StoreConfig {
        data_dir: dir.path().to_string_lossy().into_owned(),
        node_id: 7,
        shard_threads: 2,
        ..StoreConfig::default()
    })
    .unwrap();
    (dir, Engine::new(store))
}

fn argv(cmd: &str) -> Vec<Vec<u8>> {
    cmd.split(' ').map(|s| s.as_bytes().to_vec()).collect()
}

/// Run one command and return its raw reply, `\r\n` shown as a space.
async fn raw(e: &Arc<Engine>, resp3: bool, cmd: &str) -> String {
    let (tx, _rx) = tokio::sync::mpsc::unbounded_channel();
    let mut sess = Session::new(1, tx);
    sess.resp3 = resp3;
    let mut out = ReplyBuf::new(resp3);
    e.dispatch(&mut sess, argv(cmd), &mut out).await;
    String::from_utf8_lossy(&out.take())
        .replace("\r\n", " ")
        .trim_end()
        .to_string()
}

async fn r2(e: &Arc<Engine>, cmd: &str) -> String {
    raw(e, false, cmd).await
}

async fn r3(e: &Arc<Engine>, cmd: &str) -> String {
    raw(e, true, cmd).await
}

/// The structured reply (for values that carry timings).
async fn reply(e: &Arc<Engine>, cmd: &str) -> Reply {
    let args = argv(cmd);
    let name = String::from_utf8_lossy(&args[0]).to_uppercase();
    let (tx, _rx) = tokio::sync::mpsc::unbounded_channel();
    let mut sess = Session::new(1, tx);
    let mut out = ReplyBuf::new(false);
    marekvs_engine::cmd::dispatch(e, &mut sess, &name, args, &mut out).await
}

async fn ok(e: &Arc<Engine>, cmd: &str) {
    assert_eq!(r2(e, cmd).await, "+OK", "{cmd}");
}

async fn int(e: &Arc<Engine>, cmd: &str) -> i64 {
    match reply(e, cmd).await {
        Reply::Int(n) => n,
        other => panic!("{cmd}: expected Int, got {other:?}"),
    }
}

/// The entries of the first (only) stream of an XREADGROUP/XREAD reply.
fn read_entries(r: Reply) -> Vec<Reply> {
    match r {
        Reply::PairMap(mut pairs) => items(pairs.remove(0).1),
        other => panic!("expected PairMap, got {other:?}"),
    }
}

fn field<'a>(m: &'a Reply, name: &str) -> &'a Reply {
    let Reply::Map(pairs) = m else {
        panic!("expected Map, got {m:?}")
    };
    pairs
        .iter()
        .find(|(k, _)| *k == Reply::Bulk(name.as_bytes().to_vec()))
        .map(|(_, v)| v)
        .unwrap_or_else(|| panic!("no field {name} in {m:?}"))
}

fn items(r: Reply) -> Vec<Reply> {
    match r {
        Reply::Array(v) => v,
        other => panic!("expected Array, got {other:?}"),
    }
}

async fn stream3(e: &Arc<Engine>) {
    for id in ["1-0 a 1", "2-0 b 2", "3-0 c 3"] {
        reply(e, &format!("XADD s {id}")).await;
    }
}

#[tokio::test]
async fn create_and_read_new_entries_reply_shapes() {
    let (_d, e) = engine();
    stream3(&e).await;
    ok(&e, "XGROUP CREATE s g 0").await;
    assert_eq!(
        r2(&e, "XGROUP CREATE s g 0").await,
        "-BUSYGROUP Consumer Group name already exists"
    );
    assert_eq!(
        r2(&e, "XGROUP CREATE nokey g 0").await,
        "-ERR The XGROUP subcommand requires the key to exist. Note that for CREATE you may \
         want to use the MKSTREAM option to create an empty stream automatically."
    );
    assert_eq!(
        r2(&e, "XREADGROUP GROUP g alice COUNT 2 STREAMS s >").await,
        "*1 *2 $1 s *2 *2 $3 1-0 *2 $1 a $1 1 *2 $3 2-0 *2 $1 b $1 2"
    );
    assert_eq!(
        r3(&e, "XREADGROUP GROUP g alice STREAMS s >").await,
        "%1 $1 s *1 *2 $3 3-0 *2 $1 c $1 3"
    );
    // Nothing new: a null array (RESP2) / null (RESP3).
    assert_eq!(r2(&e, "XREADGROUP GROUP g alice STREAMS s >").await, "*-1");
    assert_eq!(r3(&e, "XREADGROUP GROUP g alice STREAMS s >").await, "_");
    assert_eq!(
        r2(&e, "XREADGROUP GROUP nog bob STREAMS s >").await,
        "-NOGROUP No such key 's' or consumer group 'nog' in XREADGROUP with GROUP option"
    );
    assert_eq!(
        r2(&e, "XREADGROUP GROUP g alice STREAMS s s2 > >").await,
        "-NOGROUP No such key 's2' or consumer group 'g' in XREADGROUP with GROUP option"
    );
    assert!(r2(&e, "XREADGROUP GROUP g alice STREAMS s $")
        .await
        .starts_with("-ERR The $ ID is meaningless in the context of XREADGROUP"));
    assert_eq!(
        r2(&e, "XREADGROUP GROUP g alice STREAMS s").await,
        "-ERR wrong number of arguments for 'xreadgroup' command"
    );
    assert_eq!(
        r2(&e, "XREADGROUP COUNT 1 NOACK STREAMS s >").await,
        "-ERR Missing GROUP option for XREADGROUP"
    );
    assert_eq!(
        r2(&e, "XREADGROUP GROUP g c BLOCK -1 STREAMS s >").await,
        "-ERR timeout is negative"
    );
    assert_eq!(
        r2(&e, "XREADGROUP GROUP g c BLOCK x STREAMS s >").await,
        "-ERR timeout is not an integer or out of range"
    );
    reply(&e, "SET str v").await;
    assert!(r2(&e, "XREADGROUP GROUP g c STREAMS str >")
        .await
        .starts_with("-WRONGTYPE"));
}

#[tokio::test]
async fn history_reads_redeliver_and_mark_deleted_entries() {
    let (_d, e) = engine();
    stream3(&e).await;
    ok(&e, "XGROUP CREATE s g 0").await;
    reply(&e, "XREADGROUP GROUP g alice COUNT 2 STREAMS s >").await;
    assert_eq!(int(&e, "XDEL s 1-0").await, 1);
    assert_eq!(
        r2(&e, "XREADGROUP GROUP g alice STREAMS s 0").await,
        "*1 *2 $1 s *2 *2 $3 1-0 *-1 *2 $3 2-0 *2 $1 b $1 2"
    );
    assert_eq!(
        r3(&e, "XREADGROUP GROUP g alice COUNT 1 STREAMS s 0").await,
        "%1 $1 s *1 *2 $3 1-0 _"
    );
    // An empty history still names the stream.
    assert_eq!(
        r2(&e, "XREADGROUP GROUP g bob STREAMS s 0").await,
        "*1 *2 $1 s *0"
    );
    // History reads count as deliveries of entries that still exist.
    let pending = items(reply(&e, "XPENDING s g - + 10").await);
    let counts: Vec<Reply> = pending
        .into_iter()
        .map(|p| items(p).swap_remove(3))
        .collect();
    // 2-0: one `>` delivery plus the first history read (the COUNT 1 read
    // only reached the deleted 1-0).
    assert_eq!(counts, vec![Reply::Int(1), Reply::Int(2)]);
}

#[tokio::test]
async fn xpending_summary_extended_and_filters() {
    let (_d, e) = engine();
    stream3(&e).await;
    ok(&e, "XGROUP CREATE s g 0").await;
    assert_eq!(r2(&e, "XPENDING s g").await, "*4 :0 $-1 $-1 *-1");
    assert_eq!(r3(&e, "XPENDING s g").await, "*4 :0 _ _ _");
    reply(&e, "XREADGROUP GROUP g bob COUNT 1 STREAMS s >").await;
    reply(&e, "XREADGROUP GROUP g alice STREAMS s >").await;
    // Consumers sorted by name; counts are bulk strings, as in Redis.
    assert_eq!(
        r2(&e, "XPENDING s g").await,
        "*4 :3 $3 1-0 $3 3-0 *2 *2 $5 alice $1 2 *2 $3 bob $1 1"
    );
    let all = items(reply(&e, "XPENDING s g - + 10").await);
    assert_eq!(all.len(), 3);
    let first = items(all[0].clone());
    assert_eq!(first[0], Reply::Bulk(b"1-0".to_vec()));
    assert_eq!(first[1], Reply::Bulk(b"bob".to_vec()));
    assert!(matches!(first[2], Reply::Int(n) if n >= 0));
    assert_eq!(first[3], Reply::Int(1));
    assert_eq!(items(reply(&e, "XPENDING s g - + 10 alice").await).len(), 2);
    assert_eq!(items(reply(&e, "XPENDING s g (1-0 + 10").await).len(), 2);
    assert_eq!(items(reply(&e, "XPENDING s g - (3-0 1").await).len(), 1);
    assert_eq!(r2(&e, "XPENDING s g - + 10 nobody").await, "*0");
    assert_eq!(r2(&e, "XPENDING s g IDLE 3600000 - + 10").await, "*0");
    assert_eq!(
        items(reply(&e, "XPENDING s g IDLE 0 - + 10").await).len(),
        3
    );
    assert_eq!(r2(&e, "XPENDING s g - +").await, "-ERR syntax error");
    assert_eq!(
        r2(&e, "XPENDING s g - + x").await,
        "-ERR value is not an integer or out of range"
    );
    assert_eq!(
        r2(&e, "XPENDING s g x + 10").await,
        "-ERR Invalid stream ID specified as stream command argument"
    );
    assert_eq!(
        r2(&e, "XPENDING s nog").await,
        "-NOGROUP No such key 's' or consumer group 'nog'"
    );
}

#[tokio::test]
async fn xack_removes_pending_entries_once() {
    let (_d, e) = engine();
    stream3(&e).await;
    ok(&e, "XGROUP CREATE s g 0").await;
    reply(&e, "XREADGROUP GROUP g c STREAMS s >").await;
    assert_eq!(int(&e, "XACK s g 1-0 1-0 9-9").await, 1);
    assert_eq!(int(&e, "XACK s g 1-0").await, 0);
    assert_eq!(int(&e, "XACK s nog 2-0").await, 0);
    assert_eq!(int(&e, "XACK nokey g bad").await, 0);
    assert_eq!(
        r2(&e, "XACK s g bad").await,
        "-ERR Invalid stream ID specified as stream command argument"
    );
    assert_eq!(int(&e, "XACK s g 2-0 3-0").await, 2);
    assert_eq!(r2(&e, "XPENDING s g").await, "*4 :0 $-1 $-1 *-1");
}

#[tokio::test]
async fn xclaim_options_and_deleted_entries() {
    let (_d, e) = engine();
    stream3(&e).await;
    ok(&e, "XGROUP CREATE s g 0").await;
    reply(&e, "XREADGROUP GROUP g alice STREAMS s >").await;
    // Not idle long enough: nothing claimed.
    assert_eq!(r2(&e, "XCLAIM s g bob 3600000 1-0").await, "*0");
    assert_eq!(
        r2(&e, "XCLAIM s g bob 0 1-0").await,
        "*1 *2 $3 1-0 *2 $1 a $1 1"
    );
    assert_eq!(r2(&e, "XCLAIM s g bob 0 1-0 JUSTID").await, "*1 $3 1-0");
    let p = items(items(reply(&e, "XPENDING s g - + 1").await).remove(0));
    assert_eq!(p[1], Reply::Bulk(b"bob".to_vec()));
    assert_eq!(p[3], Reply::Int(2), "JUSTID does not count a delivery");
    reply(&e, "XCLAIM s g carol 0 2-0 RETRYCOUNT 7 IDLE 5000").await;
    let p = items(items(reply(&e, "XPENDING s g 2-0 2-0 1").await).remove(0));
    assert_eq!(p[1], Reply::Bulk(b"carol".to_vec()));
    assert!(matches!(p[2], Reply::Int(n) if n >= 5000));
    assert_eq!(p[3], Reply::Int(7));
    // A deleted entry is dropped from the PEL, not returned.
    assert_eq!(int(&e, "XDEL s 3-0").await, 1);
    assert_eq!(r2(&e, "XCLAIM s g bob 0 3-0").await, "*0");
    assert_eq!(items(reply(&e, "XPENDING s g - + 10").await).len(), 2);
    // FORCE creates a pending entry for an acknowledged id.
    assert_eq!(int(&e, "XACK s g 2-0").await, 1);
    assert_eq!(r2(&e, "XCLAIM s g dave 0 2-0").await, "*0");
    assert_eq!(
        r2(&e, "XCLAIM s g dave 0 2-0 FORCE JUSTID").await,
        "*1 $3 2-0"
    );
    let p = items(items(reply(&e, "XPENDING s g 2-0 2-0 1").await).remove(0));
    assert_eq!(
        (p[1].clone(), p[3].clone()),
        (Reply::Bulk(b"dave".to_vec()), Reply::Int(1))
    );
    // LASTID moves the group cursor forward only.
    reply(&e, "XCLAIM s g dave 0 2-0 LASTID 9-0").await;
    let g = items(reply(&e, "XINFO GROUPS s").await).remove(0);
    assert_eq!(
        field(&g, "last-delivered-id"),
        &Reply::Bulk(b"9-0".to_vec())
    );
    assert_eq!(
        r2(&e, "XCLAIM s g c x 1-0").await,
        "-ERR Invalid min-idle-time argument for XCLAIM"
    );
    assert_eq!(
        r2(&e, "XCLAIM s g c 0 1-0 BOGUS").await,
        "-ERR Unrecognized XCLAIM option 'BOGUS'"
    );
    assert_eq!(
        r2(&e, "XCLAIM s g c 0 1-0 IDLE x").await,
        "-ERR Invalid IDLE option argument for XCLAIM"
    );
    assert_eq!(
        r2(&e, "XCLAIM s nog c 0 1-0").await,
        "-NOGROUP No such key 's' or consumer group 'nog'"
    );
}

#[tokio::test]
async fn xautoclaim_cursor_and_deleted_ids() {
    let (_d, e) = engine();
    for i in 1..=5 {
        reply(&e, &format!("XADD s {i}-0 f {i}")).await;
    }
    ok(&e, "XGROUP CREATE s g 0").await;
    reply(&e, "XREADGROUP GROUP g alice STREAMS s >").await;
    assert_eq!(int(&e, "XDEL s 2-0").await, 1);
    assert_eq!(
        r2(&e, "XAUTOCLAIM s g bob 0 0 COUNT 2").await,
        "*3 $3 3-0 *1 *2 $3 1-0 *2 $1 f $1 1 *1 $3 2-0"
    );
    assert_eq!(
        r3(&e, "XAUTOCLAIM s g bob 0 3-0 COUNT 2 JUSTID").await,
        "*3 $3 5-0 *2 $3 3-0 $3 4-0 *0"
    );
    assert_eq!(
        r2(&e, "XAUTOCLAIM s g bob 0 5-0").await,
        "*3 $3 0-0 *1 *2 $3 5-0 *2 $1 f $1 5 *0"
    );
    assert_eq!(
        r2(&e, "XAUTOCLAIM s g bob 0 0 COUNT 0").await,
        "-ERR COUNT must be > 0"
    );
    assert_eq!(
        r2(&e, "XAUTOCLAIM s g bob x 0").await,
        "-ERR Invalid min-idle-time argument for XAUTOCLAIM"
    );
    assert_eq!(
        r2(&e, "XAUTOCLAIM s g bob 0 0 BOGUS").await,
        "-ERR syntax error"
    );
    assert_eq!(
        r2(&e, "XAUTOCLAIM s nog bob 0 0").await,
        "-NOGROUP No such key 's' or consumer group 'nog'"
    );
    // Everything is bob's now.
    assert_eq!(
        r2(&e, "XPENDING s g").await,
        "*4 :4 $3 1-0 $3 5-0 *1 *2 $3 bob $1 4"
    );
}

#[tokio::test]
async fn xgroup_subcommands_and_errors() {
    let (_d, e) = engine();
    stream3(&e).await;
    ok(&e, "XGROUP CREATE s g $").await;
    assert_eq!(r2(&e, "XREADGROUP GROUP g c STREAMS s >").await, "*-1");
    ok(&e, "XGROUP SETID s g 0").await;
    assert_eq!(
        read_entries(reply(&e, "XREADGROUP GROUP g c STREAMS s >").await).len(),
        3
    );
    assert_eq!(
        r2(&e, "XGROUP SETID s nog 0").await,
        "-NOGROUP No such consumer group 'nog' for key name 's'"
    );
    assert_eq!(
        r2(&e, "XGROUP SETID s g 0 ENTRIESREAD").await,
        "-ERR unknown subcommand or wrong number of arguments for 'SETID'. Try XGROUP HELP."
    );
    assert_eq!(int(&e, "XGROUP CREATECONSUMER s g dave").await, 1);
    assert_eq!(int(&e, "XGROUP CREATECONSUMER s g dave").await, 0);
    assert_eq!(int(&e, "XGROUP DELCONSUMER s g c").await, 3);
    assert_eq!(int(&e, "XGROUP DELCONSUMER s g c").await, 0);
    assert_eq!(r2(&e, "XPENDING s g").await, "*4 :0 $-1 $-1 *-1");
    assert_eq!(int(&e, "XGROUP DESTROY s g").await, 1);
    assert_eq!(int(&e, "XGROUP DESTROY s g").await, 0);
    assert_eq!(
        r2(&e, "XGROUP CREATE s g9 0 FOO").await,
        "-ERR unknown subcommand or wrong number of arguments for 'CREATE'. Try XGROUP HELP."
    );
    assert_eq!(
        r2(&e, "XGROUP CREATE s g9 0 ENTRIESREAD -5").await,
        "-ERR value for ENTRIESREAD must be positive or -1"
    );
    assert_eq!(
        r2(&e, "XGROUP CREATE s g9 -").await,
        "-ERR Invalid stream ID specified as stream command argument"
    );
    assert_eq!(
        r2(&e, "XGROUP FOO s g").await,
        "-ERR unknown subcommand 'FOO'. Try XGROUP HELP."
    );
    assert_eq!(
        r2(&e, "XGROUP CREATE s").await,
        "-ERR wrong number of arguments for 'xgroup|create' command"
    );
    assert_eq!(
        r2(&e, "XGROUP DESTROY s").await,
        "-ERR wrong number of arguments for 'xgroup|destroy' command"
    );
    let help = items(reply(&e, "XGROUP HELP").await);
    assert_eq!(
        help[0],
        Reply::bulk_str("XGROUP <subcommand> [<arg> [value] [opt] ...]. Subcommands are:")
    );
    assert_eq!(help.len(), 17);
}

#[tokio::test]
async fn mkstream_creates_an_existing_empty_stream() {
    let (_d, e) = engine();
    ok(&e, "XGROUP CREATE fresh g $ MKSTREAM").await;
    assert_eq!(int(&e, "EXISTS fresh").await, 1);
    assert_eq!(int(&e, "XLEN fresh").await, 0);
    assert_eq!(r2(&e, "TYPE fresh").await, "+stream");
    assert_eq!(r2(&e, "XREADGROUP GROUP g c STREAMS fresh >").await, "*-1");
    reply(&e, "XADD fresh 5-0 f v").await;
    assert_eq!(
        r2(&e, "XREADGROUP GROUP g c STREAMS fresh >").await,
        "*1 *2 $5 fresh *1 *2 $3 5-0 *2 $1 f $1 v"
    );
    // MKSTREAM over a key of another type is still WRONGTYPE.
    reply(&e, "SET str v").await;
    assert!(r2(&e, "XGROUP CREATE str g $ MKSTREAM")
        .await
        .starts_with("-WRONGTYPE"));
}

#[tokio::test]
async fn xinfo_groups_consumers_and_lag() {
    let (_d, e) = engine();
    for i in 1..=5 {
        reply(&e, &format!("XADD s {i}-0 f v")).await;
    }
    ok(&e, "XGROUP CREATE s g 0").await;
    assert_eq!(
        r2(&e, "XINFO GROUPS s").await,
        "*1 *12 $4 name $1 g $9 consumers :0 $7 pending :0 $17 last-delivered-id $3 0-0 \
         $12 entries-read $-1 $3 lag :5"
    );
    assert_eq!(
        r3(&e, "XINFO GROUPS s").await,
        "*1 %6 $4 name $1 g $9 consumers :0 $7 pending :0 $17 last-delivered-id $3 0-0 \
         $12 entries-read _ $3 lag :5"
    );
    // The same sequence as the Redis capture in docs/data-model.md: deleting
    // an entry ahead of the group makes its lag unknown.
    reply(&e, "XREADGROUP GROUP g c COUNT 1 STREAMS s >").await;
    let g = items(reply(&e, "XINFO GROUPS s").await).remove(0);
    assert_eq!(
        (field(&g, "entries-read"), field(&g, "lag")),
        (&Reply::Int(1), &Reply::Int(4))
    );
    reply(&e, "XDEL s 3-0").await;
    let g = items(reply(&e, "XINFO GROUPS s").await).remove(0);
    assert_eq!(
        (field(&g, "entries-read"), field(&g, "lag")),
        (&Reply::Int(1), &Reply::Null)
    );
    reply(&e, "XREADGROUP GROUP g c COUNT 1 STREAMS s >").await;
    let g = items(reply(&e, "XINFO GROUPS s").await).remove(0);
    assert_eq!(
        (field(&g, "entries-read"), field(&g, "lag")),
        (&Reply::Null, &Reply::Null)
    );
    ok(&e, "XGROUP CREATE s g2 $").await;
    ok(&e, "XGROUP SETID s g 0 ENTRIESREAD 0").await;
    reply(&e, "XREADGROUP GROUP g c STREAMS s >").await;
    let gs = items(reply(&e, "XINFO GROUPS s").await);
    assert_eq!(field(&gs[0], "entries-read"), &Reply::Int(5));
    assert_eq!(field(&gs[0], "lag"), &Reply::Int(0));
    assert_eq!(field(&gs[0], "pending"), &Reply::Int(4));
    assert_eq!(field(&gs[1], "name"), &Reply::Bulk(b"g2".to_vec()));
    assert_eq!(field(&gs[1], "entries-read"), &Reply::Null);
    assert_eq!(field(&gs[1], "lag"), &Reply::Int(0));

    reply(&e, "XREADGROUP GROUP g2 nack NOACK STREAMS s 0").await;
    let cs = items(reply(&e, "XINFO CONSUMERS s g").await);
    assert_eq!(cs.len(), 1);
    assert_eq!(field(&cs[0], "name"), &Reply::Bulk(b"c".to_vec()));
    assert_eq!(field(&cs[0], "pending"), &Reply::Int(4));
    assert!(matches!(field(&cs[0], "idle"), Reply::Int(n) if *n >= 0));
    assert!(matches!(field(&cs[0], "inactive"), Reply::Int(n) if *n >= 0));
    let cs = items(reply(&e, "XINFO CONSUMERS s g2").await);
    assert_eq!(
        field(&cs[0], "inactive"),
        &Reply::Int(-1),
        "a history read is not activity"
    );
    assert_eq!(
        r2(&e, "XINFO CONSUMERS s nog").await,
        "-NOGROUP No such consumer group 'nog' for key name 's'"
    );
    assert_eq!(r2(&e, "XINFO GROUPS nokey").await, "-ERR no such key");
    assert_eq!(
        r2(&e, "XINFO FOO s").await,
        "-ERR unknown subcommand 'FOO'. Try XINFO HELP."
    );
    assert_eq!(
        r2(&e, "XINFO STREAM s BLAH").await,
        "-ERR unknown subcommand or wrong number of arguments for 'STREAM'. Try XINFO HELP."
    );
}

#[tokio::test]
async fn noack_reads_leave_no_pending_entries() {
    let (_d, e) = engine();
    stream3(&e).await;
    ok(&e, "XGROUP CREATE s g 0").await;
    reply(&e, "XREADGROUP GROUP g c1 NOACK COUNT 1 STREAMS s >").await;
    assert_eq!(r2(&e, "XPENDING s g").await, "*4 :0 $-1 $-1 *-1");
    let c = items(reply(&e, "XINFO CONSUMERS s g").await).remove(0);
    assert_eq!(field(&c, "inactive"), &Reply::Int(-1));
    let g = items(reply(&e, "XINFO GROUPS s").await).remove(0);
    assert_eq!(
        field(&g, "last-delivered-id"),
        &Reply::Bulk(b"1-0".to_vec())
    );
    assert_eq!(field(&g, "lag"), &Reply::Int(2));
}

#[tokio::test]
async fn xinfo_stream_reports_groups_and_full_form() {
    let (_d, e) = engine();
    stream3(&e).await;
    ok(&e, "XGROUP CREATE s g 0").await;
    reply(&e, "XREADGROUP GROUP g c COUNT 1 STREAMS s >").await;
    let info = reply(&e, "XINFO STREAM s").await;
    assert_eq!(field(&info, "groups"), &Reply::Int(1));
    assert_eq!(
        field(&info, "recorded-first-entry-id"),
        &Reply::Bulk(b"1-0".to_vec())
    );
    let Reply::Map(pairs) = &info else { panic!() };
    let names: Vec<String> = pairs
        .iter()
        .map(|(k, _)| match k {
            Reply::Bulk(b) => String::from_utf8(b.clone()).unwrap(),
            _ => panic!(),
        })
        .collect();
    assert_eq!(
        names,
        [
            "length",
            "radix-tree-keys",
            "radix-tree-nodes",
            "last-generated-id",
            "max-deleted-entry-id",
            "entries-added",
            "recorded-first-entry-id",
            "groups",
            "first-entry",
            "last-entry"
        ]
    );
    let full = reply(&e, "XINFO STREAM s FULL COUNT 1").await;
    assert_eq!(items(field(&full, "entries").clone()).len(), 1);
    let g = items(field(&full, "groups").clone()).remove(0);
    assert_eq!(field(&g, "pel-count"), &Reply::Int(1));
    assert_eq!(field(&g, "entries-read"), &Reply::Int(1));
    let pending = items(items(field(&g, "pending").clone()).remove(0));
    assert_eq!(pending[0], Reply::Bulk(b"1-0".to_vec()));
    assert_eq!(pending[1], Reply::Bulk(b"c".to_vec()));
    assert_eq!(pending[3], Reply::Int(1));
    let c = items(field(&g, "consumers").clone()).remove(0);
    assert_eq!(field(&c, "pel-count"), &Reply::Int(1));
    assert!(matches!(field(&c, "active-time"), Reply::Int(n) if *n > 0));
    let mine = items(items(field(&c, "pending").clone()).remove(0));
    assert_eq!(mine.len(), 3);
}

#[tokio::test]
async fn destroy_and_recreate_starts_clean() {
    let (_d, e) = engine();
    stream3(&e).await;
    ok(&e, "XGROUP CREATE s g 0").await;
    reply(&e, "XREADGROUP GROUP g c STREAMS s >").await;
    assert_eq!(int(&e, "XGROUP DESTROY s g").await, 1);
    ok(&e, "XGROUP CREATE s g 0").await;
    assert_eq!(r2(&e, "XPENDING s g").await, "*4 :0 $-1 $-1 *-1");
    assert_eq!(r2(&e, "XINFO CONSUMERS s g").await, "*0");
    assert_eq!(
        read_entries(reply(&e, "XREADGROUP GROUP g c STREAMS s >").await).len(),
        3
    );
}

#[tokio::test]
async fn deleting_or_expiring_the_stream_takes_its_groups() {
    let (_d, e) = engine();
    stream3(&e).await;
    ok(&e, "XGROUP CREATE s g 0").await;
    reply(&e, "XREADGROUP GROUP g c STREAMS s >").await;
    assert_eq!(int(&e, "DEL s").await, 1);
    reply(&e, "XADD s 9-0 f v").await;
    assert_eq!(r2(&e, "XINFO GROUPS s").await, "*0");
    assert!(r2(&e, "XREADGROUP GROUP g c STREAMS s >")
        .await
        .starts_with("-NOGROUP"));

    ok(&e, "XGROUP CREATE s g 0").await;
    assert_eq!(int(&e, "PEXPIRE s 30").await, 1);
    tokio::time::sleep(Duration::from_millis(60)).await;
    assert_eq!(int(&e, "EXISTS s").await, 0);
    assert_eq!(
        r2(&e, "XPENDING s g").await,
        "-NOGROUP No such key 's' or consumer group 'g'"
    );
}

#[tokio::test]
async fn copy_and_rename_carry_groups() {
    let (_d, e) = engine();
    stream3(&e).await;
    ok(&e, "XGROUP CREATE s g 0").await;
    reply(&e, "XREADGROUP GROUP g c COUNT 2 STREAMS s >").await;
    assert_eq!(int(&e, "COPY s s2").await, 1);
    assert_eq!(
        r2(&e, "XPENDING s2 g").await,
        "*4 :2 $3 1-0 $3 2-0 *1 *2 $1 c $1 2"
    );
    // The copy is independent of the source.
    assert_eq!(int(&e, "XACK s2 g 1-0").await, 1);
    assert_eq!(items(reply(&e, "XPENDING s g - + 10").await).len(), 2);
    ok(&e, "RENAME s2 s3").await;
    assert_eq!(
        r2(&e, "XPENDING s3 g").await,
        "*4 :1 $3 2-0 $3 2-0 *1 *2 $1 c $1 1"
    );
    assert_eq!(
        r2(&e, "XREADGROUP GROUP g c STREAMS s3 >").await,
        "*1 *2 $2 s3 *1 *2 $3 3-0 *2 $1 c $1 3"
    );
    assert!(r2(&e, "XPENDING s2 g").await.starts_with("-NOGROUP"));
}

#[tokio::test]
async fn blocking_reads_wait_wake_and_time_out() {
    let (_d, e) = engine();
    ok(&e, "XGROUP CREATE s g $ MKSTREAM").await;
    let t = Instant::now();
    assert_eq!(
        r2(&e, "XREADGROUP GROUP g c BLOCK 120 STREAMS s >").await,
        "*-1"
    );
    assert!(t.elapsed() >= Duration::from_millis(120));
    let e2 = e.clone();
    let writer = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(100)).await;
        reply(&e2, "XADD s 5-0 f v").await;
    });
    assert_eq!(
        r2(&e, "XREADGROUP GROUP g c BLOCK 0 STREAMS s >").await,
        "*1 *2 $1 s *1 *2 $3 5-0 *2 $1 f $1 v"
    );
    writer.await.unwrap();
    // The group going away wakes a blocked reader with Redis's error.
    let e2 = e.clone();
    let destroyer = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(100)).await;
        reply(&e2, "XGROUP DESTROY s g").await;
    });
    assert_eq!(
        r2(&e, "XREADGROUP GROUP g c BLOCK 5000 STREAMS s >").await,
        "-NOGROUP the consumer group this client was blocked on no longer exists"
    );
    destroyer.await.unwrap();
}

#[tokio::test]
async fn xread_blocks_and_uses_the_resp3_map_shape() {
    let (_d, e) = engine();
    reply(&e, "XADD s 1-0 f v").await;
    reply(&e, "XADD s 2-0 f w").await;
    assert_eq!(
        r3(&e, "XREAD COUNT 1 STREAMS s 0").await,
        "%1 $1 s *1 *2 $3 1-0 *2 $1 f $1 v"
    );
    assert_eq!(
        r2(&e, "XREAD STREAMS s +").await,
        "*1 *2 $1 s *1 *2 $3 2-0 *2 $1 f $1 w"
    );
    let t = Instant::now();
    assert_eq!(r2(&e, "XREAD BLOCK 100 STREAMS s $").await, "*-1");
    assert!(t.elapsed() >= Duration::from_millis(100));
    let e2 = e.clone();
    let writer = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(80)).await;
        reply(&e2, "XADD s 3-0 f x").await;
    });
    assert_eq!(
        r2(&e, "XREAD BLOCK 2000 STREAMS s $").await,
        "*1 *2 $1 s *1 *2 $3 3-0 *2 $1 f $1 x"
    );
    writer.await.unwrap();
    assert!(r2(&e, "XREAD STREAMS s >")
        .await
        .starts_with("-ERR The > ID"));
}

#[tokio::test]
async fn group_commands_run_inside_scripts_without_block() {
    let (_d, e) = engine();
    stream3(&e).await;
    ok(&e, "XGROUP CREATE s g 0").await;
    let r = r2(
        &e,
        "EVAL return#redis.call('XREADGROUP','GROUP','g','c','STREAMS',KEYS[1],'>')[1][2] 1 s",
    )
    .await;
    assert_eq!(r, ":3");
    assert_eq!(
        r2(
            &e,
            "EVAL return(redis.call('XACK',KEYS[1],'g','1-0','2-0')) 1 s"
        )
        .await,
        ":2"
    );
    let blocked = r2(
        &e,
        "EVAL return(redis.call('XREADGROUP','GROUP','g','c','BLOCK','10','STREAMS',KEYS[1],'>')) 1 s",
    )
    .await;
    assert!(
        blocked.contains("XREADGROUP command is not allowed with BLOCK option from scripts"),
        "{blocked}"
    );
}

#[tokio::test]
async fn command_getkeys_finds_group_command_keys() {
    let (_d, e) = engine();
    assert_eq!(
        r2(
            &e,
            "COMMAND GETKEYS XREADGROUP GROUP g c COUNT 1 NOACK STREAMS a b > >"
        )
        .await,
        "*2 $1 a $1 b"
    );
    assert_eq!(
        r2(&e, "COMMAND GETKEYS XGROUP CREATE k g $").await,
        "*1 $1 k"
    );
    assert_eq!(r2(&e, "COMMAND GETKEYS XACK k g 1-0").await, "*1 $1 k");
}

/// A router that forwards everything to "node 2" and records what it sent.
struct FakeRouter {
    writable: bool,
    answer: Result<Reply, ForwardErr>,
    sent: parking_lot::Mutex<Vec<Vec<Vec<u8>>>>,
}

impl GroupRouter for FakeRouter {
    fn route(&self, _key: &[u8]) -> Option<u16> {
        Some(2)
    }
    fn writable(&self) -> bool {
        self.writable
    }
    fn forward<'a>(
        &'a self,
        node: u16,
        args: Vec<Vec<u8>>,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<Reply, ForwardErr>> + Send + 'a>>
    {
        assert_eq!(node, 2);
        self.sent.lock().push(args);
        let answer = self.answer.clone();
        Box::pin(async move { answer })
    }
}

#[tokio::test]
async fn commands_are_forwarded_to_the_stream_owner() {
    let (_d, e) = engine();
    let router = Arc::new(FakeRouter {
        writable: true,
        answer: Ok(Reply::Int(42)),
        sent: parking_lot::Mutex::new(Vec::new()),
    });
    e.set_group_router(router.clone());
    assert_eq!(r2(&e, "XACK s g 1-0").await, ":42");
    // BLOCK never travels: the blocking loop stays on the client's node.
    assert_eq!(
        r2(&e, "XREADGROUP GROUP g c BLOCK 10 STREAMS s >").await,
        ":42"
    );
    let sent = router.sent.lock().clone();
    let show = |a: &Vec<Vec<u8>>| {
        a.iter()
            .map(|p| String::from_utf8_lossy(p).into_owned())
            .collect::<Vec<_>>()
            .join(" ")
    };
    assert_eq!(show(&sent[0]), " XACK s g 1-0");
    assert_eq!(show(&sent[1]), " XREADGROUP GROUP g c STREAMS s >");
    // A served forwarded command runs here without forwarding again.
    let r = marekvs_engine::cmd::xgroup::serve_forwarded(
        &e,
        vec![
            Vec::new(),
            b"XGROUP".to_vec(),
            b"CREATE".to_vec(),
            b"s".to_vec(),
            b"g".to_vec(),
            b"$".to_vec(),
            b"MKSTREAM".to_vec(),
        ],
    )
    .await;
    assert_eq!(r, Reply::Simple("OK"));
    assert_eq!(router.sent.lock().len(), 2);
    let r = marekvs_engine::cmd::xgroup::serve_forwarded(
        &e,
        vec![Vec::new(), b"GET".to_vec(), b"k".to_vec()],
    )
    .await;
    assert!(
        matches!(r, Reply::Err(_)),
        "only group commands may be forwarded"
    );
}

#[tokio::test]
async fn unreachable_owner_falls_back_and_timeout_asks_to_retry() {
    let (_d, e) = engine();
    stream3(&e).await;
    let router = Arc::new(FakeRouter {
        writable: true,
        answer: Err(ForwardErr::Unreachable),
        sent: parking_lot::Mutex::new(Vec::new()),
    });
    e.set_group_router(router);
    ok(&e, "XGROUP CREATE s g 0").await;
    assert_eq!(int(&e, "XACK s g 1-0").await, 0);
    let router = Arc::new(FakeRouter {
        writable: true,
        answer: Err(ForwardErr::Timeout),
        sent: parking_lot::Mutex::new(Vec::new()),
    });
    e.set_group_router(router);
    assert!(r2(&e, "XACK s g 1-0").await.starts_with("-TRYAGAIN"));
}

#[tokio::test]
async fn writes_wait_for_every_member_to_support_groups() {
    let (_d, e) = engine();
    stream3(&e).await;
    let router = Arc::new(FakeRouter {
        writable: false,
        answer: Err(ForwardErr::Unreachable),
        sent: parking_lot::Mutex::new(Vec::new()),
    });
    e.set_group_router(router);
    assert!(r2(&e, "XGROUP CREATE s g 0")
        .await
        .starts_with("-ERR consumer groups are unavailable"));
    assert!(r2(&e, "XREADGROUP GROUP g c STREAMS s >")
        .await
        .starts_with("-ERR consumer groups are unavailable"));
    // Reads of group state still answer.
    assert_eq!(r2(&e, "XINFO GROUPS s").await, "*0");
}
