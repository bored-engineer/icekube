# Configuration

See [config.example.yaml](../config.example.yaml) for a full template:

```yaml
kubeconfig: /etc/icekube/kubeconfig # default: KUBECONFIG, or else only the cluster icekube runs in
clusterFilter: cluster.tags["env"] == "prod" # default: all clusters

shard:
  mode: statefulset # "statefulset" or "lease"
  ordinal: 0        # auto-detected from POD_NAME / SHARD_ORDINAL when unset
  count: 1

flushInterval: 30s
maxBatchBytes: 33554432 # 32 MiB
maxConcurrentResyncs: 4 # per process
bookmarkFlush: 10m
probeTimeout: 10s
listPageTimeout: 30s
watchTimeout: 5m
staleTTL: 24h           # 0s (default) disables synthetic deletes for unreachable clusters
removalGrace: 1h        # how long a cluster must be missing from the kubeconfig to count as removed
metricsAddr: ":9090"

catalog:
  name: icekube
  namespace: k8s
  properties:
    type: rest
    uri: http://polaris:8181
    warehouse: s3://my-bucket/icekube

resources:
  - group: ""
    version: v1
    resource: pods
    kind: Pod
    mode: append        # default: append-only CDC log + <table_name>_current view
  - group: apps
    version: v1
    resource: deployments
    kind: Deployment
    mode: upsert        # direct current-state table via Iceberg V2 Equality Deletes
  - group: apps
    version: v1
    resource: daemonsets
    kind: DaemonSet
```

## Catalog Backends

Set `catalog.properties.type` to select any supported Iceberg catalog backend:

- **`rest`** — Apache Polaris, Lakekeeper, Nessie, or AWS S3 Tables (SigV4 signing enabled automatically via `rest.sigv4-enabled: "true"`).
- **`glue`** — AWS Glue Data Catalog (no catalog server to run; natively queried by Athena, Trino, Spark, DuckDB, and Snowflake).
- **`dynamodb`** — AWS DynamoDB Iceberg catalog (Java-compatible).
- **`s3`** — Pure S3-only catalog with **no external catalog service**, storing standard Hadoop-layout metadata (`metadata/v<N>.metadata.json` + `metadata/version-hint.text`) and using S3 conditional writes (`If-None-Match: *` / `If-Match`) for atomic multi-pod OCC commits. Directly readable by DuckDB (`iceberg_scan`), Spark, and Trino; pair with `mode: upsert` if your query engine does not read Iceberg views from S3.
- **`sql`** — SQLite (built-in) or other SQL catalogs for local testing.

## Key Resource Options

| Field | Default | Description |
|---|---|---|
| `group`, `version`, `resource`, `kind` | — | Kubernetes GVR/GVK to stream (`group: ""` for core v1). Discovery supplies an omitted kind. A conflicting kind stops that stream and records an error. |
| `tableName` | `<group>_<resource>` | Override Iceberg table name (core group defaults to `core_<resource>`). Required when two entries would share a table, e.g. two versions of one resource. |
| `mode` | `append` | `append` (CDC log + auto-created `_current` view) or `upsert` (V2 Equality Deletes). |
| `partitionByDay` | `true` (`append`) / `false` (`upsert`) | Partition by `day(_icekube_ts)` in addition to the cluster partition. |
| `clusterBuckets` | omitted (`identity`) | How `_icekube_cluster` is partitioned (also settable globally): omitted = `identity(_icekube_cluster)`, `0` = no cluster partition (best for small tables across large fleets), `N > 0` = `bucket(N, _icekube_cluster)` (recommended for hundreds or thousands of clusters). |
| `dailySnapshot` | same as `partitionByDay` | Have `icekube compact` write a `SNAPSHOT` row for every live object at the start of each UTC day. Consider disabling it for high-volume, short-lived resources such as Events. |
| `coalesce` | `false` (`append`) / `true` (`upsert`) | Coalesce rapid updates for the same UID within a micro-batch. Disabled by default in `append` mode to preserve every state change; always enabled in `upsert` mode. |
| `preferJSON` | `false` | Force JSON wire format instead of Protobuf-first decoding. |
| `flushInterval`, `maxBatchBytes` | global values | When to commit buffered events. |
| `tableProperties` | — | Take precedence over the global [`tableProperties`](#file-sizes-and-table-properties). |

A missing or unknown event type stops the stream before it can advance past that event. Duplicate initial UIDs abort the entire snapshot, even across pages. Each concurrent list retains one set of initial UIDs until it finishes.

The worker checks the OpenAPI revision before publishing a list or a batch of changes. A changed schema triggers a fresh projection of buffered JSON or a replay from the committed cursor for Protobuf.

## Tuning

| Field | Default | Description |
|---|---|---|
| `listPageSize` | `500` | Objects per request of a full list. Lower it if objects are large or API servers struggle. |
| `maxStreamBackoff` | `30s` | Longest wait between attempts to stream a resource. |
| `maxClusterBackoff` | `5m` | Longest wait if a cluster cannot be reached, times out or rejects the credentials. |
| `reprobeInterval` | `10m` | How often every cluster is checked for Kubernetes version and API changes. Periodic probes track cluster outages independently of stream retries. Incomplete discovery preserves running watches. Unchanged probes do not add rows. |
| `errorInterval` | `15m` | How often an unchanged error is recorded in `icekube_errors`. |
| `kubeconfigPollInterval` | `30s` | How often the kubeconfig and the files it refers to are checked, in addition to file system events. |
| `staleGrace` | `10m` | How long source availability failures must persist before `staleTTL` applies. Schema, encoding, catalog, permission and throttling errors do not qualify. |
| `orphanSweepInterval` | `1h` | How often tables are checked for clusters that are not configured anymore. |
| `shard.leaseDuration` | `30s` | How long after its last renewal a pod counts as gone in `lease` mode. Renewed every third of it. At least `5s`. |
| `catalog.maxCommitAttempts` | `5` | How often a commit is tried if others conflict with it. Raise it if many pods write to the same table; the commits of a pod's clusters to a table are combined. |
| `catalog.commitTimeout` | `5m` | How long a commit may take, including retries, before the stream restarts from its checkpoint. Also limits how long to wait for an answer when loading tables, uploading files and scanning. If the catalog vends storage credentials, only requests to the catalog are limited. |
| `discovery.timeout`, `discovery.searchTimeout` | `8m`, `2m` | Time for all of `icekube discover`, and for each single account, region, project or cluster. |
| `discovery.maxConcurrentAccounts`, `discovery.maxConcurrentRequests` | `32`, `8` | Simultaneous searches per source in different accounts, regions or projects, and simultaneous requests that share a rate limit. |

`maxConcurrentResyncs` limits simultaneous full lists per process. During a resync, icekube encodes and uploads objects while it is still reading more, as Parquet files with about `maxBatchBytes` of objects each. More simultaneous lists are faster if there are many clusters, but need more memory: with 10,000 pods per cluster, 2 took about 0.8 GB at most, 4 took 1.4 GB and 8 took 2.2 GB. The memory limit of the chart is 2 GiB, for the default of 4. Unless `GOMEMLIMIT` is set, icekube collects garbage more often as it gets close to the memory limit of its container; if it is there all the time, resyncs take much more CPU. UID maps and staged file descriptors still scale with the collection. Include orphan-file maintenance in your warehouse policy for crashes or ambiguous commit failures.

A configured context with a missing credential file remains protected from orphan cleanup, even at startup. On watch reconnect, icekube checks the UID of the `kube-system` namespace. Grant `get` access to that namespace to detect replacement clusters with higher resource versions.

The watcher checks referenced CA, client certificate and key files on each poll, and restarts the streams of a cluster if they change. Token files are read again every minute without a restart. `SIGHUP` forces client recreation for valid contexts.

## File Sizes and Table Properties

`tableProperties` sets [Iceberg table properties](https://iceberg.apache.org/docs/latest/configuration/#write-properties) on all tables, or on one if set for an entry of `resources`. Streams, `icekube compact` and other engines all follow them:

```yaml
tableProperties:
  write.target-file-size-bytes: 268435456      # 256 MiB
  write.parquet.row-group-size-bytes: 67108864 # 64 MiB
```

| Property | Default | Effect |
|---|---|---|
| `write.target-file-size-bytes` | `536870912` (512 MiB) | Compacted files are completed once they reach this size. |
| `write.parquet.row-group-size-bytes` | `134217728` (128 MiB) | Smaller row groups let queries skip more, but compress worse. Files can only end after a row group, so keep this below the file size. |
| `write.parquet.row-group-limit` | `1048576` | Rows per row group. |
| `write.parquet.page-size-bytes` | `1048576` (1 MiB) | Row groups are measured in whole pages, so their size is not exact. |
| `write.parquet.compression-codec`, `write.parquet.compression-level` | `zstd`, codec's default | For example `9` for smaller files at the cost of more CPU time. |

- New resource tables default to `write.metadata.metrics.default=none` with explicit stats enabled on system and metadata columns (`_icekube_cluster`, `_icekube_uid`, `_icekube_rv`, `_icekube_op`, `_icekube_synthetic`, `_icekube_ts`, `metadata.namespace`, `metadata.name`, `metadata.creationTimestamp`) to avoid computing bounds on hundreds of nested `spec`/`status` leaf columns. Override via `tableProperties` if you need stats on additional columns.
- Properties are updated when a stream starts and before each compaction. One that is removed from the configuration is removed from the tables as well. Properties that icekube did not set are left alone.
- `icekube compact` rewrites a partition once it has `--min-files` files smaller than 75% of the target size. After raising the target size, existing files are therefore merged, but after lowering it, larger files are not split.
- Files written by streams are limited by `flushInterval` and `maxBatchBytes`, and usually much smaller.

## Sharding & High Availability

- **`statefulset` mode (default)**: Deploy as a `StatefulSet`. Each pod detects its 0-based ordinal from `SHARD_ORDINAL` or the numeric suffix of `POD_NAME` and claims clusters via SHA-256 Rendezvous Hashing.
- **`lease` mode**: Deploy as a standard `Deployment`. Workers without a `leaseGroup` discover only ungrouped Leases. Each named group has its own Lease names and selector. Pods wait for a successful peer list and Lease renewal before claiming clusters. If they cannot confirm both within a Lease duration, they cancel their workers. Pods maintain heartbeats in Kubernetes `coordination.k8s.io/v1` `Lease` objects and automatically rebalance clusters on scale-up, scale-down, or pod failure.

## Table Ownership

Start with fresh resource tables. Each table records its Kubernetes group, version and resource in `icekube.gvr` (for example, `v1/pods` or `apps/v1/deployments`). Ingestion, cleanup and compaction reject tables with missing or mismatched identities. Use a new table name when changing the resource, API version, write mode or partition layout. Replacing a table under the same name interrupts operations bound to its original UUID. Tables created after the compaction plan is validated wait for the next run.
