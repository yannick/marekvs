---
title: Set up PostgreSQL replication
description: Step-by-step guide — try it locally with Docker, then prepare your PostgreSQL, configure marekvs, check it, monitor it and turn it off again.
status: implemented
---

This guide takes you from an existing PostgreSQL table to rows you can read with
any Redis client. First a five-minute trial with Docker, then the steps for a
real database. The [reference](../postgresql/) has every option and the exact
semantics.

You need marekvs 0.7.0 or newer, and PostgreSQL 17 or newer (19 recommended).

## Try it with Docker

Start PostgreSQL and create a table with two rows:

```bash
docker network create pgdemo
docker run -d --name pgdemo-db --network pgdemo \
  -e POSTGRES_PASSWORD=secret -e POSTGRES_DB=shop postgres:19
until docker exec pgdemo-db pg_isready -q -h 127.0.0.1 -U postgres; do sleep 1; done

docker exec -i pgdemo-db psql -U postgres shop <<'SQL'
CREATE TABLE customers (id int PRIMARY KEY, name text, country text);
INSERT INTO customers VALUES (1, 'Ada', 'CH'), (2, 'Bob', 'DE');
SQL
```

Describe the source. This demo uses the superuser and no TLS; a real setup
[should not](#3-write-the-config-file).

```bash
cat > postgres.toml <<'TOML'
[[source]]
name = "shop"
host = "pgdemo-db"
user = "postgres"
database = "shop"
password_env = "SHOP_PG_PASSWORD"
tls = "disable"

[[source.table]]
table = "customers"
key = "customer:{id}"
TOML
```

Start marekvs with it:

```bash
docker run -d --name pgdemo-kv --network pgdemo -p 6379:6379 \
  -e MAREKVS_NODE_ID=0 -e MAREKVS_REPLICAS_N=1 \
  -e MAREKVS_PG_CONFIG=/etc/marekvs/postgres.toml \
  -e SHOP_PG_PASSWORD=secret \
  -v "$PWD/postgres.toml:/etc/marekvs/postgres.toml:ro" \
  ghcr.io/yannick/marekvs:latest
```

The rows arrive within a few seconds:

```text
$ redis-cli HGETALL customer:1
1) "country"
2) "CH"
3) "id"
4) "1"
5) "name"
6) "Ada"
```

Change something in PostgreSQL and read it from marekvs:

```bash
docker exec pgdemo-db psql -U postgres shop \
  -c "UPDATE customers SET country = 'AT' WHERE id = 1"
redis-cli HGET customer:1 country     # "AT"
redis-cli HSET customer:1 name x      # READONLY: PostgreSQL owns this key
```

Clean up:

```bash
docker rm -f pgdemo-kv pgdemo-db && docker network rm pgdemo
```

## 1. Prepare PostgreSQL

Check the server:

```sql
SELECT name, setting FROM pg_settings
WHERE name IN ('server_version', 'wal_level', 'max_replication_slots',
               'max_wal_senders', 'max_slot_wal_keep_size');
```

- `server_version` must be 17 or newer.
- `wal_level` must be `logical` on 17 and 18. On 19, `replica` is enough.
  Changing it needs a restart of PostgreSQL.
- One replication slot and two WAL senders must be free per source. The default
  of 10 each is usually plenty.
- `max_slot_wal_keep_size` must not stay at `-1`.

```sql
ALTER SYSTEM SET wal_level = 'logical';            -- 17 and 18 only, then restart
ALTER SYSTEM SET max_slot_wal_keep_size = '20GB';  -- pick what your disk can spare
SELECT pg_reload_conf();
```

```warning
While marekvs is away, PostgreSQL keeps all WAL that marekvs has not confirmed.
Without `max_slot_wal_keep_size` that can fill PostgreSQL's disk and stop your
database. With it, the worst case is that marekvs makes a new full copy.
```

Every table you replicate needs a primary key.

## 2. Create a role

marekvs creates the publication and the replication slot itself. For that, its
role must be a member of the role that owns the tables, and may create objects
in the database. Connect to the database that holds the tables:

```sql
CREATE ROLE marekvs LOGIN REPLICATION PASSWORD 'choose-one';
GRANT CREATE ON DATABASE shop TO marekvs;
GRANT shop_owner TO marekvs;      -- the owner of the tables
```

Allow it to connect in `pg_hba.conf`, from every marekvs node, both to the
database and for replication, then reload PostgreSQL:

```text
hostssl  shop         marekvs  10.0.0.0/8  scram-sha-256
hostssl  replication  marekvs  10.0.0.0/8  scram-sha-256
```

If marekvs must not have the owner's rights, create the publication and slot
yourself: see [External setup](../postgresql/#external-setup).

## 3. Write the config file

```toml
# /etc/marekvs/postgres.toml
[[source]]
name = "shop"
host = "db.example.com"
user = "marekvs"
database = "shop"
password_env = "SHOP_PG_PASSWORD"       # or password_file = "/run/secrets/shop"
ca_file = "/etc/marekvs/postgres-ca.crt" # leave out for a certificate from a public CA

[[source.table]]
table = "public.customers"
columns = ["id", "name", "country"]
where = "id > 1000"
key = "customer:{id}"

[[source.table]]
table = "public.products"
key = "product:{sku}"
format = "json"
```

Decide for each table:

| Question | Setting |
|---|---|
| Which columns may leave PostgreSQL? | `columns`. Leave out secrets and columns nobody reads. |
| Which rows? | `where`. It may only use primary key columns, unless the table has [`REPLICA IDENTITY FULL`](../postgresql/#limits-on-filters). |
| Which key? | `key`. It uses exactly the primary key columns, and its fixed start (`customer:`) must belong to this table alone. |
| Hash or JSON? | `hash` for `HGET`-style reads; `json` keeps numbers, booleans and nested `jsonb` typed. |

```warning
The whole key prefix becomes read-only for clients. If your application already
writes keys that start with `customer:`, choose another prefix.
```

The default `tls = "verify-full"` checks the server's certificate and name, so
`host` must be a DNS name from the certificate and not an IP address.

## 4. Give it to every node

**Upgrade the whole cluster to 0.7.0 first.** Older nodes neither stream nor
protect replicated keys. Then restart the nodes one at a time with the same file:

```bash
export MAREKVS_PG_CONFIG=/etc/marekvs/postgres.toml
export SHOP_PG_PASSWORD=...
marekvs-server
```

Every node needs the file and a route to PostgreSQL, although only one of them
streams a source: any other must be able to take over.

A mistake in the file stops the node from starting, with a message that names
the problem. The file is read at startup only, so later changes need a restart
of all nodes too.

### Kubernetes

The repository has a kustomize component for it in
[`k8s/postgres/`](https://github.com/yannick/marekvs/tree/main/k8s/postgres):

```bash
kubectl create secret generic marekvs-postgres --from-literal=password=...
$EDITOR k8s/postgres/postgres.toml      # your source and tables
$EDITOR k8s/kustomization.yaml          # uncomment "components"
kubectl apply -k k8s
```

For a private CA, add it to the Secret as `ca.crt` and set
`ca_file = "/etc/marekvs/secret/ca.crt"`. The [operator](../operator/) cannot
mount the config file yet.

## 5. Check that it works

```bash
redis-cli PG.PLAN shop      # the SQL that marekvs runs at setup
redis-cli PG.STATUS         # phase, streaming node, lag, errors, warnings
```

`phase` goes from `starting` through `copying` to `streaming`. The initial copy
reads each table once; rows are readable as they arrive. If `error` is not empty,
marekvs keeps retrying, so fix the cause and wait:

| Message contains | What to do |
|---|---|
| `password authentication failed` | Check the role's password and the variable or file on every node. |
| `invalid peer certificate: UnknownIssuer` | The certificate is from a private CA: set `ca_file`. |
| `VerifyFull enabled but host ... is an IP address` | Use the DNS name from the certificate. |
| `no pg_hba.conf entry` | Add both lines from [step 2](#2-create-a-role) and reload. |
| `wal_level is ...` | Set it to `logical` and restart PostgreSQL. |
| `must be owner of table` | `GRANT` the table owner's role to `marekvs`. |
| `has no primary key` | Add one, or choose a unique index with `REPLICA IDENTITY USING INDEX`. |
| `which is not part of the replica identity` | The filter uses a non-key column: see [Limits on filters](../postgresql/#limits-on-filters). |
| `max_slot_wal_keep_size is unlimited` (warning) | Set a limit, as in [step 1](#1-prepare-postgresql). |

## 6. Monitor it

Alert on these [metrics](../metrics/#postgresql-replication):

- `sum(marekvs_pg_connected{source="shop"}) < 1` for some minutes: nobody streams.
- `marekvs_pg_lag_bytes` that keeps growing: marekvs falls behind.
- `marekvs_pg_retained_wal_bytes` near `max_slot_wal_keep_size`: PostgreSQL is
  about to drop the slot's WAL.

The same from PostgreSQL's side, which also works while marekvs is down:

```sql
SELECT slot_name, active, wal_status,
       pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)) AS retained
FROM pg_replication_slots WHERE slot_name LIKE 'marekvs_%';
```

## 7. Change it or turn it off

- **Other tables, columns, filters or keys:** edit the file and restart the
  nodes. marekvs updates the publication and makes a new copy; existing keys
  stay readable meanwhile.
- **A fresh copy:** `PG.RESYNC shop`.
- **`FLUSHALL`** leaves replicated keys alone by default. Set
  [`on_flush`](../postgresql/#flushall-and-flushdb) for another behaviour.
- **Turn it off:** run `PG.DROP shop` **before** you remove the source from the
  file. It drops the slot; one that is left behind keeps retaining WAL. The keys
  stay and become writable.
