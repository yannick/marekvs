---
title: Monitoring UI
description: marekvs-ui — live fleet status and metrics, the partition map, a keyspace explorer sized with MEMORY USAGE, and key editing, in one binary.
status: implemented
---

[marekvs-ui](https://github.com/yannick/marekvs-ui) watches a marekvs cluster
and shows it in the browser: every node's metrics live, which node owns which
partition, and the whole keyspace by size. With an admin token it also edits
keys, runs commands and drains nodes. It is one static binary, or one
`FROM scratch` image, with the frontend inside.

![The fleet view: live throughput and latency per node, and the nodes table](../../assets/images/ui-fleet.png)

## Run it

Point it at any node; it finds the others:

```bash
docker run -p 8080:8080 -e MAREKVS_UI_SEEDS=marekvs-0.marekvs-headless:6379 \
  ghcr.io/yannick/marekvs-ui
```

Then open http://localhost:8080. The UI asks the seed for the members
(`CLUSTER MEMBERS`) and reads each node's [metrics](../metrics/) from port 9121
on the node's own address, once a second.

On Kubernetes, next to the StatefulSet from [Kubernetes](../kubernetes/):

```bash
kubectl apply -f https://raw.githubusercontent.com/yannick/marekvs-ui/main/k8s/deployment.yaml
kubectl port-forward svc/marekvs-ui 8080:80
```

The main settings; the [README](https://github.com/yannick/marekvs-ui#run-it)
lists all of them:

| Variable | Default | Meaning |
|---|---|---|
| `MAREKVS_UI_SEEDS` | `127.0.0.1:6379` | RESP addresses to discover the cluster from |
| `MAREKVS_UI_METRICS_PORT` | `9121` | Each node's metrics port |
| `MAREKVS_UI_PASSWORD` | *(unset)* | The cluster's `requirepass`, if any |
| `MAREKVS_UI_ADMIN_TOKEN` | *(unset)* | Turns on editing, the console and draining |
| `MAREKVS_UI_NODE_ADMIN_TOKEN` | *(unset)* | marekvs's `MAREKVS_ADMIN_TOKEN`, sent when draining |

marekvs 0.7.1 or newer gives exact key sizes and node phases. With 0.7.0 the
UI still runs: the explorer then sizes by key count, and every node shows as
active.

## Fleet

The first page shows the cluster as a whole: nodes up, commands per second,
latency, clients, data in tables, disk and under-replicated partitions, then
charts of throughput and p99 latency with one line per node. Below:

- **Nodes:** phase (joining, active, leaving), version, uptime, a sparkline of
  commands, p99, clients, disk and partitions (primary / owned). A node that
  stops answering turns red at once.
- **Partitions:** all 4096 partitions as a 64 × 64 grid, coloured by primary
  owner. Partitions with fewer owners than the rest are red; hover one to see
  its owners and slots, hover a node to see its share.
- **Charts** for client and mesh traffic, replication, data and records in
  tables, disk, compaction debt, block-cache hits, replication backlog,
  anti-entropy repairs, read-through fetches, expiry and errors.

The window picker shows the last 1, 5 or 15 minutes. The server keeps the
history, so a page opened later starts with the full charts.

![Partitions by primary owner, traffic and replication, in the dark theme](../../assets/images/ui-fleet-dark.png)

## Node pages

Click a node for its own page: every series for that node alone, and its
busiest commands this second with calls, p99 and errors per command. With
admin access, **Drain** moves the node's partitions to the others before you
take it away, and **Undrain** reverses that. This is the same as the
`/drain` endpoint in [Kubernetes](../kubernetes/).

## Explorer

The explorer walks the whole keyspace once and sizes every key with
`MEMORY USAGE`. It scans every node at the same time, and counts each key only
on its partition's first owner that answers, so replicas are not counted
twice. The result is a treemap of key prefixes, sized by bytes or by key count
and coloured by data type. Click a prefix to go down a level.

![The explorer: the keyspace as a treemap by prefix and size](../../assets/images/ui-explorer.png)

- **Prefixes** come from splitting keys at the delimiter (`:` by default).
  Segments that look like ids, such as numbers, uuids, dates or long generated
  words, collapse into one `*` level, so `user:1:profile` … `user:99999:profile`
  show as `user:` → `*:` → `profile`.
- **Match** narrows the scan with a `SCAN MATCH` pattern, and **Max keys** stops
  it early (100,000 by default in the browser).
- The tree grows while the scan runs. The scan uses connections of its own, so
  everything else in the UI stays responsive.

A sizing scan reads every key once; on a busy production cluster, narrow it
with **Match**.

## Keys

Click a key, or type its name, to open it. The panel shows type, encoding,
expiry (counting down), size and length, and the value: text and JSON for
strings and documents, pages of fields, members or elements for collections,
the newest entries for streams. It updates whenever the key changes.

![A key's live view](../../assets/images/ui-key.png)

With admin access the panel can also edit: set a string or a JSON document,
add, change or remove hash fields, set and sorted-set members, list elements
and stream entries, change the expiry, or delete the key.

## Console

With admin access, **Console** runs single commands on the cluster and prints
the replies as `redis-cli` does, with history on ↑ and ↓. A command goes to the
first owner of its key unless you pick a node. Commands that would block or
take over the shared connection, such as `SUBSCRIBE`, `MONITOR`, `BLPOP` or
`MULTI`, are refused.

## Security

- **Read-only by default.** Without `MAREKVS_UI_ADMIN_TOKEN` every editing call
  is refused on the server. With it, the browser must present the token, which
  it keeps for the tab only.
- **It still shows every key and value** to anyone who can open it. Put it
  behind the access control you use for other internal tools, and do not
  expose it to the internet.
- **Draining** needs marekvs's own token when the nodes have
  `MAREKVS_ADMIN_TOKEN`; give it to the UI as `MAREKVS_UI_NODE_ADMIN_TOKEN`.
