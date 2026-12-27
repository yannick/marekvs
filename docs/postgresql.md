---
title: PostgreSQL replication
description: Stream chosen PostgreSQL tables, columns and rows into marekvs as read-only hashes or JSON documents.
status: implemented
---

marekvs can follow a PostgreSQL database: it copies the tables you choose, then
keeps the matching keys up to date as rows change. You pick the tables, the
columns and a row filter. Filtering happens inside PostgreSQL, so columns and
rows you leave out never cross the network.

It uses PostgreSQL's own logical replication. No extension, trigger or change to
your application is needed. Replication is one way, and the replicated keys are
[read-only](#read-only-keys) in marekvs.

**PostgreSQL 19 is the recommended version; 17 is the minimum.**

New to it? The [setup guide](../postgresql-setup/) starts with a trial in Docker
and then goes through every step for a real database. This page is the reference.

## Quick start

Describe the source in a TOML file, the same on every marekvs node:

```toml
# /etc/marekvs/postgres.toml
[[source]]
name = "shop"
host = "db.internal"
user = "marekvs"
database = "shop"
password_env = "SHOP_PG_PASSWORD"

[[source.table]]
table = "public.customers"
columns = ["id", "name", "country"]   # leave out for all columns
where = "id > 1000"                   # leave out for all rows
key = "customer:{id}"

[[source.table]]
table = "products"
key = "product:{sku}"
format = "json"
```

Create the PostgreSQL role. marekvs creates the publication and the slot itself,
which needs ownership of the tables (a publication can only be made by the
owner) and `CREATE` on the database:

```sql
CREATE ROLE marekvs LOGIN REPLICATION PASSWORD '...';
GRANT CREATE ON DATABASE shop TO marekvs;
GRANT table_owner TO marekvs;   -- the role that owns the tables
```

If you would rather not grant that, use [`setup = "external"`](#external-setup).

Start every node with the file:

```bash
export MAREKVS_PG_CONFIG=/etc/marekvs/postgres.toml
export SHOP_PG_PASSWORD=...
marekvs-server
```

```bash
redis-cli HGETALL customer:1001
redis-cli JSON.GET product:A-17
redis-cli PG.STATUS
```

A file with a mistake stops the node from starting. A problem on the PostgreSQL
side does not: it appears in `PG.STATUS`, and marekvs keeps retrying.

## What PostgreSQL needs

| Setting | Value |
|---|---|
| `wal_level` | `logical` on 17 and 18 (needs a restart). On 19, `replica`, the default, is enough. |
| `max_replication_slots` | one free slot per source |
| `max_wal_senders` | two free senders per source: the stream, and a second session that watches the slot and re-reads rows |
| `max_slot_wal_keep_size` | a limit, not `-1` |

**Set `max_slot_wal_keep_size`.** PostgreSQL keeps the WAL that marekvs has not
confirmed yet. If marekvs is away for long and there is no limit, that WAL fills
PostgreSQL's disk. With a limit, PostgreSQL drops the slot's WAL instead, and
marekvs makes a new full copy when it returns. `PG.STATUS` warns while there is
no limit.

Connections use SCRAM passwords (not `md5`) or client certificates.

Every table needs a primary key, or a unique index chosen with
`ALTER TABLE ... REPLICA IDENTITY USING INDEX`.

### Limits on filters

PostgreSQL itself restricts filters on tables that see updates or deletes:

- `where` may only use columns of the replica identity (normally the primary
  key).
- `columns` must include all of them.

To filter on another column, run `ALTER TABLE t REPLICA IDENTITY FULL`. That
writes whole old rows to the WAL, and PostgreSQL then does not allow `columns`
for the table.

marekvs checks this **before** it commits the publication, because a publication
that breaks these rules makes PostgreSQL reject your application's own updates.
It reports the problem and never alters your tables.

## Configuration

### `[[source]]`

| Key | Default | Meaning |
|---|---|---|
| `name` | required | `a-z`, `0-9`, `_`. Names the source in commands and metrics. |
| `host`, `port` | port `5432` | Connect to the primary. |
| `user`, `database` | required | |
| `password_env` / `password_file` | none | Variable or file that holds the password; read again at every connection. |
| `tls` | `verify-full` | `disable`, `require`, `verify-ca` or `verify-full`. |
| `ca_file` | public CAs | CA certificate (PEM) of the server. |
| `cert_file`, `key_file` | none | Client certificate and key. |
| `setup` | `managed` | `managed` or `external`. |
| `on_flush` | `skip` | What `FLUSHALL` does: `skip`, `drop` or `clear`. |
| `publication`, `slot` | `marekvs_<name>` | |

### `[[source.table]]`

| Key | Default | Meaning |
|---|---|---|
| `table` | required | `schema.table`; `public` if there is no schema. |
| `columns` | all | Columns to replicate. |
| `where` | all rows | A PostgreSQL row filter. |
| `key` | required | Key template, see below. |
| `format` | `hash` | `hash` or `json`. |

**Key templates.** `customer:{id}` puts column `id` into the key. A template must
use exactly the table's replica identity columns, and start with fixed text that
no other table's keys start with. Write `{{` and `}}` for literal braces, for
example `part:{{{region}}}:{id}` for the hash-tagged key `part:{eu}:7`. If you
join two free-text columns, choose a separator that does not occur in them:
otherwise two rows could share a key. `PG.STATUS` warns about such keys.

**Values.** A hash has one field per column, in PostgreSQL's text form (booleans
are `t` and `f`, times are in UTC). `NULL` columns have no field. A JSON document
keeps numbers, booleans and `json`/`jsonb` typed and has `null` for `NULL`;
`numeric` becomes a string, so that no digits are lost.

Generated columns can be replicated from PostgreSQL 18, when named in `columns`.

## What happens to changes

| In PostgreSQL | In marekvs |
|---|---|
| `INSERT`, `UPDATE` | The key is updated. |
| `DELETE` | The key is deleted. |
| Primary key changes | The key moves. |
| Row starts or stops matching `where` | The key appears or disappears. |
| `TRUNCATE` | All keys of the table are deleted. |

- Changes to one row arrive in order. A PostgreSQL transaction that touches many
  rows is **not** atomic in marekvs.
- Delivery is at least once. A repeated change has no effect, as every change
  carries the row's values.
- The position is confirmed to PostgreSQL only when the changes are on disk and,
  in a cluster, on a second replica. A failed write is retried, never skipped.
- With `REPLICAS_N=2` or more, losing the node that streams loses nothing:
  another node continues from the confirmed position.
- After `ALTER TABLE ... ADD COLUMN ... DEFAULT`, existing rows get the new column
  only when they next change. `PG.RESYNC` updates them all.
- PostgreSQL does not publish `TRUNCATE` of a single partition. Run `PG.RESYNC`
  after one.

A new full copy is made when the slot is missing or was invalidated, when the
source's tables, columns, filters or keys change, or when the server turns out
to be another database. Existing keys stay readable meanwhile; afterwards, keys
whose rows are gone are deleted.

If you remove a table from the config, its keys stay and become writable.

### In a cluster

One node streams each source; which one follows from the source's name. The
others take over within seconds of the cluster noticing that it is gone. All
nodes need the same file and must be able to reach PostgreSQL.

### PostgreSQL failover

The slot is created as a failover slot. To keep it across a failover, let the
standby synchronise slots: `sync_replication_slots = on`,
`hot_standby_feedback = on` and a `dbname` in `primary_conninfo` on the standby,
and `synchronized_standby_slots` on the primary, so that marekvs never gets
ahead of the standby. `host` must lead to the new primary. Without
this, the slot is missing after a failover and marekvs makes a new copy.

## Read-only keys

Clients cannot write a replicated key on any node, whether directly, in `MULTI`
or from a script:

```text
> HSET customer:1001 name x
(error) READONLY key is replicated from PostgreSQL source 'shop'
```

This covers every key with the table's prefix, also those without a row. Copying
**from** such a key is fine.

## `FLUSHALL` and `FLUSHDB`

Other keys are always flushed. What happens to a source's keys is set with
`on_flush`:

| `on_flush` | Keys | Replication |
|---|---|---|
| `skip` (default) | stay | continues |
| `clear` | deleted | continues: a row returns, complete, when it next changes. `PG.RESYNC` brings all of them back. |
| `drop` | deleted | ends; slot and publication are dropped |

As everywhere in marekvs, the other nodes follow within a second or so. With
`drop`, anyone who may run `FLUSHALL` can end the replication.

A dropped source stays dropped, also after a restart with the same config file.
`PG.RESYNC` turns it on again.

## Commands

| Command | Effect |
|---|---|
| `PG.STATUS` | For each source: phase, streaming node, confirmed position, errors and warnings. The streaming node also shows its lag. |
| `PG.PLAN [source]` | Prints the SQL that marekvs runs at setup, without connecting. |
| `PG.RESYNC source` | Makes a new full copy. Also turns a dropped source on again. |
| `PG.DROP source` | Ends the replication and drops slot and publication. The keys stay and become writable. |

`INFO postgres` has a short form of the status;
[metrics](../metrics/#postgresql-replication) are named `marekvs_pg_*`.

If PostgreSQL cannot be reached during a drop, the keys are released and marekvs
keeps trying to drop the slot. Phase `dropping` turns into `dropped` when done.
**A slot that is left behind keeps retaining WAL.** So before you remove a source
from the config file, run `PG.DROP`.

## External setup

With `setup = "external"`, marekvs creates nothing. The role then only needs
`REPLICATION` and `SELECT` on the tables. Create the publication first, then the
slot. The row filter belongs in the publication, not in the config:

```sql
CREATE PUBLICATION shop_pub FOR TABLE customers (id, name) WHERE (id > 1000)
  WITH (publish_via_partition_root = true);
SELECT pg_create_logical_replication_slot('shop_slot', 'pgoutput', false, false, true);
```

After you change the publication, run `PG.RESYNC`. `PG.DROP` leaves both in
place; drop the slot yourself, or it keeps retaining WAL.

## Kubernetes

[`k8s/postgres/`](https://github.com/yannick/marekvs/tree/main/k8s/postgres) is a
kustomize component that adds the config file (ConfigMap) and the password
(Secret) to the StatefulSet; uncomment it in `k8s/kustomization.yaml`. The [operator](../operator/) cannot mount a config
file yet.
