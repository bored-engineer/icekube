# `icekube` Architecture & Design Document

## 1. Overview

`icekube` is a stateless Go service that streams Kubernetes resources across multiple clusters into Apache Iceberg (Parquet) tables using Kubernetes `List`/`Watch` APIs. Each configured resource can run in either:

* **`mode: append` (default)**: Append-only CDC event log with an automatically created Iceberg **current-state SQL view** (`<namespace>.<table>_current`).
* **`mode: upsert` (optional)**: Direct current-state table maintained via Iceberg V2 **Equality Deletes (`RowDelta`)** and atomic partition overwrites.

### Goals
* **Stateless operation**: No local disk, embedded DB, Redis, or Postgres required. All sync offsets (`resourceVersion`, `owner`, `updated_at`) live atomically inside Iceberg table properties.
* **Multi-cluster & multi-resource**: Ingest arbitrary core Kubernetes resources (`Pod`, `Deployment`, `DaemonSet`, etc.) and CRDs from N clusters into unified per-resource Iceberg tables with an injected `_icekube_cluster` column.
* **Full native schemas**: Preserve the complete structured Kubernetes object schema in Parquet/Iceberg (discovered via OpenAPI v3) for full columnar pruning, predicate pushdown, and compression.
* **Exact recovery from `410 Gone`**: Recover cleanly from expired watch histories and cold starts without leaving behind stale ("ghost") deleted resources.
* **Resync memory**. Each worker stages one chunk of Parquet data at a time. Both modes retain a set of initial UIDs to reject duplicate objects across pages and chunks, plus file descriptors until commit. Append resyncs also retain prior UID state. The default limit is two concurrent resyncs per process.
* **Built-in maintenance**: Works out of the box with managed Iceberg maintenance (e.g. Amazon S3 Tables, Polaris) and also ships a zero-JVM `icekube compact` subcommand for daily snapshots, bin-packing, sorting, retention, and Iceberg snapshot expiration.

### Non-Goals
* **CRD backward-incompatible schema repair**: Core Kubernetes resources evolve strictly additively; if a CRD introduces breaking type changes, `icekube` fails fast on that stream and records the error in `icekube_errors`.
* **Sub-second OLTP latency**: Iceberg is an analytical lakehouse format; target freshness is seconds-to-minutes (micro-batched commits).

---

## 2. High-Level Architecture

Each `(cluster, GVK)` pair runs as an isolated worker goroutine with no shared mutable state.

```mermaid
flowchart LR
    subgraph K8s["Kubernetes Clusters"]
        C1["Cluster A\n(Pods, Deployments, ...)"]
        C2["Cluster B\n(Pods, Deployments, ...)"]
    end

    subgraph Icekube["icekube (Stateless Go Service)"]
        PR["Cluster Probe\n(/version + Aggregated Discovery)"]
        OA["OpenAPI v3\nSchema Sync"]
        WL["Stateless WatchLoop\n(Protobuf-first WatchList/List/Watch\n+ JSON Fallback + Bookmarks)"]
        MB["Micro-Batch Buffer\n(& UID Coalescer)"]
        ENC["Schema-Driven\nProtobuf / JSON -> Arrow -> Parquet"]
    end

    subgraph Lakehouse["Apache Iceberg"]
        CAT["Iceberg Catalog\n(Atomic Append / RowDelta / Overwrite\n+ Table Property Checkpoints)"]
        META["Metadata Tables\n(icekube_clusters, icekube_errors)"]
        OBJ["Object Storage (S3/GCS)\nParquet Data & Delete Files"]
        VIEW["Auto-Created Iceberg Views\n(<table>_current)"]
    end

    COMP["icekube compact / Managed Maintenance\n(Compaction, Daily Snapshots,\nRetention, Expire Snapshots)"]

    C1 --> PR
    C2 --> PR
    PR --> META
    C1 --> WL
    C2 --> WL
    C1 -.-> OA
    C2 -.-> OA
    OA -.->|"Additive UnionByNameWith"| CAT
    WL --> MB
    MB -->|"Flush (interval / size)"| ENC
    ENC -->|"Stage Parquet"| OBJ
    ENC -->|"Atomic Commit"| CAT
    CAT -.-> OBJ
    CAT --> VIEW
    COMP -.-> CAT
    COMP -.-> META
```

---

## 3. Iceberg Table Design & Full Native Schema

### 3.1 Table Layout & Partitioning
* **One Iceberg table per GVK** named `<namespace>.<group>_<resource>` (using `core` for the empty core group, e.g., `k8s.core_pods`, `k8s.apps_deployments`, `k8s.cert_manager_io_certificates`), with an optional per-GVK `tableName` override. Two resources must not share a table (e.g. two versions of one resource need a `tableName`); such configs are rejected.
  * Including the API group prevents CRD name collisions, while omitting the API version (`v1`) matches Kubernetes' single-storage-version model so `v1beta1 → v1` upgrades do not split tables.
* **Partitioning**:
  * **`mode: append`**: `(identity(_icekube_cluster), day(_icekube_ts))` default (configurable per GVK to `identity(_icekube_cluster)`).
  * **`mode: upsert`**: Strictly `identity(_icekube_cluster)` (Iceberg Equality Deletes are partition-scoped).

### 3.2 Injected Metadata Columns
Alongside the full Kubernetes object structure (`apiVersion`, `kind`, `metadata`, `spec`, `status`, etc.), `icekube` injects six top-level metadata columns prefixed with `_icekube_` (Avro/Iceberg/SQL-safe without quoting, and guaranteed never to collide with upstream Kubernetes `camelCase` fields or engine system columns):

| Field ID | Column | Iceberg Type | Required | Purpose |
| :---: | :--- | :--- | :---: | :--- |
| `1` | `_icekube_cluster` | `string` | Yes | Kubeconfig context name; partition key |
| `2` | `_icekube_uid` | `string` | Yes | Promoted from `metadata.uid` for fast SQL `PARTITION BY` and Equality Deletes |
| `3` | `_icekube_rv` | `long` | Yes | Numeric `metadata.resourceVersion` (etcd `modRevision`) for total ordering & cross-table point-in-time joins, plus an offset once a cluster has been rebuilt or restored (section 5.3) |
| `4` | `_icekube_op` | `string` | Yes | Event operation: `ADDED`, `MODIFIED`, or `DELETED`; or `SNAPSHOT` for the state of a live object at the start of a day (section 8.1) |
| `5` | `_icekube_synthetic` | `boolean` | Yes | `false` for live `Watch` events; `true` for cold-start `List`, `410 Gone` diff rows/tombstones, cluster removal / `staleTTL` tombstones, and `SNAPSHOT` rows |
| `6` | `_icekube_ts` | `timestamptz` | Yes | Ingestion timestamp (UTC), which never goes backwards within a cluster as long as worker clocks differ by less than an hour; midnight for `SNAPSHOT` rows |

### 3.3 Metadata Tables (`icekube_clusters` & `icekube_errors`)
Both metadata tables are append-only, partitioned by `(identity(_icekube_cluster), day(_icekube_ts))`, and automatically maintained by `icekube compact`:

* **`<namespace>.icekube_clusters`**:
  * Before starting streams on a cluster (and on kubeconfig reload), `icekube` probes `/version` and runs **Kubernetes Aggregated Discovery (v2)** (`GroupsAndMaybeResources`), bounded by `probeTimeout` (default `10s`) so IP-restricted firewalls fail fast.
  * Any configured GVR not supported (or lacking `list`/`watch` verbs) on a cluster is skipped automatically, and missing `kind` values are auto-filled from discovery. Every cluster is re-probed roughly every 10 minutes to discover new CRDs and refresh version and API metadata. A configured kind that conflicts with discovery prevents that stream from running.
  * Appends a row containing `_icekube_cluster`, `_icekube_ts`, `__owner`, `version` (`major`, `minor`, `gitVersion`, `gitCommit`, `gitTreeState`, `buildDate`, `goVersion`, `compiler`, `platform`), `namedCluster` (full kubeconfig `NamedCluster`: `name`, `cluster: {server, tlsServerName, insecureSkipTLSVerify, certificateAuthority, certificateAuthorityData, proxyURL, disableCompression, minConnectionPoolSize, extensions}`), `apiGroups` (structured groups, versions, resources, kinds, verbs, shortNames), `supportedResources`, and `skippedResources`.
* **`<namespace>.icekube_errors`**:
  * Records classified probe, stream, and commit failures (`_icekube_cluster`, `_icekube_ts`, `__owner`, `group`, `version`, `resource`, `kind`, `phase`, `reason`, `httpStatus`, `message`) so missing historical data (e.g., `403 Forbidden` RBAC gaps, `timeout` IP allowlist drops, `401 Unauthorized`) is directly queryable in SQL.
  * Deduplicated per `(cluster, GVR)` with a 15-minute cooldown (reset on recovery) to prevent small-file storms on persistent errors.

### 3.4 Schema Discovery: OpenAPI v3 → Iceberg
`icekube` fetches schemas dynamically from each cluster's **OpenAPI v3** endpoint (`/openapi/v3/...`, GA since K8s 1.27), covering both core APIs and CRDs (`openAPIV3Schema`):

| Kubernetes OpenAPI Construct | Examples | Iceberg Type |
| :--- | :--- | :--- |
| `x-kubernetes-int-or-string: true` | `targetPort`, `maxUnavailable`, `maxSurge` | `string` (canonical form: `"8080"`, `"25%"`) |
| `resource.Quantity` / `Duration` | `requests.cpu`, `limits.memory` | `string` (wire format: `"500m"`, `"2Gi"`) |
| Empty `object` / `x-kubernetes-preserve-unknown-fields` / `RawExtension` | Free-form CRD blocks, 0-property structs, preserved subtrees with declared fields | `string` (raw JSON) — **Iceberg forbids empty `struct<>`** |
| Recursive `$ref` cycles | `JSONSchemaProps`, recursive CRDs | Break cycle via visited `$ref` set (or `maxDepth = 16`) → `string` (raw JSON) |
| `type: object` + `additionalProperties` | `labels`, `annotations`, `ConfigMap.data` | `map<string, T>` |
| `type: object` + `properties` | `metadata`, `spec`, `status` | `struct<...>` |
| `format: date-time` (`Time`, `MicroTime`) | `creationTimestamp`, `startTime` | `timestamptz` |
| `format: byte` | `Secret.data` values | `binary` |
| `int32` / `int64` / `float` / `double` / `boolean` | Standard scalars | `int` / `long` / `float` / `double` / `boolean` |

* **Nullability**: All Kubernetes payload fields are `optional` (nullable); only the six injected metadata columns are `required`.
* **Column Naming**: Preserves exact Kubernetes `camelCase` for payload fields; uses `_icekube_`-prefixed `snake_case` for injected metadata.

### 3.5 Multi-Cluster Version Skew & Schema Evolution
Resource tables bind their checkpoints to one API collection through the required `icekube.gvr` property. The runner validates that identity before schema evolution, cursor reuse and removal. The compactor checks all configured resource tables before maintenance. The runner and compactor retain the validated table UUID, API identity, write mode and partition spec across catalog reloads and transaction retries. Iceberg checks the UUID again at commit. A replacement stops the current operation, even if it uses the same name and API resource. View refresh compares the nested schema as well as the SQL text.

When clusters run different Kubernetes versions (e.g., 1.30 and 1.32), `EnsureTable` runs additive-only **`UnionByNameWith`** schema evolution (with OCC retries) to add new optional columns. Older clusters simply write `NULL` for newer columns; breaking CRD type changes fail fast and log to `icekube_errors`. The worker checks the OpenAPI v3 revision at watch reconnect, before committing an event batch and after each list. On change it projects buffered JSON with the new schema, replays Protobuf from the checkpoint, or discards the staged list and starts again.

---

## 4. Ingestion Modes & Current-State Querying

### 4.1 Micro-Batching & Coalescing
Each `(cluster, GVK)` worker buffers events and flushes on a wall-clock `flushInterval` (default `30s`) or `maxBatchBytes` (default `32 MiB`)—even when the watch stream goes idle.
* **Raw fidelity (`coalesce: false`, default for `mode: append`)**: Records every watch event verbatim so the CDC log preserves every state transition.
* **Coalescing (`coalesce: true`, optional for `mode: append`, mandatory for `mode: upsert`)**: Collapses rapid bursts per `UID` within each flush window to the latest state (reducing noisy `Pod` startup writes by ~5–10x).

### 4.2 `mode: append` (Default) & Auto-Created Iceberg Views
* Commits via pure Iceberg `FastAppend` (universal query-engine compatibility, minimal OCC contention).
* Whenever an `append`-mode table is ensured on a `ViewCatalog`, `icekube` automatically creates `<namespace>.<table>_current` with multi-dialect ANSI SQL representations (`ansi`, `trino`, `spark`, `duckdb`), and updates it when the table schema evolves (where the catalog supports view updates):

```sql
CREATE OR REPLACE VIEW k8s.core_pods_current AS
SELECT _icekube_cluster, _icekube_uid, _icekube_rv, _icekube_op, _icekube_synthetic, _icekube_ts, ...
FROM (
    SELECT _icekube_cluster, _icekube_uid, _icekube_rv, _icekube_op, _icekube_synthetic, _icekube_ts, ...,
           ROW_NUMBER() OVER (
               PARTITION BY _icekube_cluster, _icekube_uid
               ORDER BY CASE WHEN _icekube_rv = 0 THEN 1 ELSE 0 END DESC, _icekube_rv DESC, _icekube_ts DESC, CASE _icekube_op WHEN 'DELETED' THEN 2 WHEN 'SNAPSHOT' THEN 0 ELSE 1 END DESC
           ) AS _icekube_rn
    FROM k8s.core_pods
    WHERE _icekube_ts >= TIMESTAMP '2026-12-26 00:00:00+00:00' -- once there are daily snapshots
) t
WHERE _icekube_rn = 1 AND _icekube_op != 'DELETED';
```

Analysts inspecting live watch transitions can filter `WHERE NOT _icekube_synthetic`.

### 4.3 `mode: upsert` (Optional)
* Maintains the current state of every live object directly in the table (no SQL view needed):
  * **Watch flushes**: Writes `ADDED`/`MODIFIED` rows as DataFiles and `(_icekube_cluster, _icekube_uid)` keys as Iceberg V2 Equality Delete files (`WriteEqualityDeletes`), committing both atomically via `NewRowDelta` + `SetProperties`.
  * **Cold start & `410 Gone`**: Stages Parquet files and replaces the cluster’s existing data and delete files with `ReplaceFiles`, or adds the files to an empty partition. The snapshot and checkpoint commit together.
  * **Cluster removal / `staleTTL`**: Drops the cluster partition via `Delete` filtered to `_icekube_cluster == '<cluster>'`.

---

## 5. Stateless Checkpointing, Bookmarks, & `410 Gone` Recovery

### 5.1 Atomic Checkpoints & Bookmarks
Each cluster's cursor is persisted atomically in Iceberg Table Properties (surviving `expire_snapshots` and multi-cluster interleaving):

```json
"icekube.checkpoint.<cluster>": "{\"rv\":\"99500\",\"owner\":\"icekube-0\",\"updated_at\":\"2026-12-25T21:40:00Z\"}"
```

* `WatchFrom` enables `allowWatchBookmarks=true` and server-side `timeoutSeconds` (`watchTimeout`, default `5m`) and abandons a watch the server leaves open 30s past it, so half-open TCP connections never hang. Watches that keep ending right away are retried with exponential backoff (100ms to 30s).
* Bookmark RVs are carried forward in memory across watch reconnects (separately from the committed checkpoint to preserve optimistic fencing) and flushed to Iceberg every `bookmarkFlush` (default `10m`) so quiet resources stay ahead of etcd compaction.

### 5.2 `410 Gone` & Cold-Start Recovery (`mode: append`)
`icekube` prefers Kubernetes 1.30+ **`WatchList`** (`sendInitialEvents=true&resourceVersionMatch=NotOlderThan&allowWatchBookmarks=true`) and automatically falls back to paginated **`List`** (with 429/5xx retries, and `listPageTimeout` limiting how long the server may stay silent, not how long rows take to upload). If paging outlasts etcd's history (the `continue` token expires), it lists again in a single request. If the initial bookmark is missing after four times `listPageTimeout`, the stream stalls for one `listPageTimeout`, or the stream closes prematurely, the worker discards partial results and starts a fresh List. Unpaged retries stream JSON one object at a time. Objects modified or deleted while the initial sync is still streaming are applied on top of it.

```mermaid
sequenceDiagram
    participant W as icekube Worker (cluster-a, pods)
    participant K as K8s API Server (cluster-a)
    participant S3 as Object Storage
    participant IC as Iceberg Catalog

    W->>IC: Read table property icekube.checkpoint.cluster-a
    IC-->>W: rv="12000"
    W->>K: Watch(resourceVersion="12000", allowWatchBookmarks=true)
    K-->>W: 410 Gone (etcd compacted)

    Note over W: Scan live UIDs (_icekube_uid, _icekube_rv, _icekube_op) for cluster-a
    W->>IC: Projected scan WHERE _icekube_cluster = 'cluster-a'
    IC-->>W: liveInIceberg map[uid]rv

    W->>K: WatchList (SendInitialEvents=true) / Paginated List
    loop Live objects (+ listRV="99500")
        K-->>W: Live object
        Note over W: Missing -> ADDED(_icekube_synthetic=true)<br/>RV changed -> MODIFIED(_icekube_synthetic=true)<br/>RV unchanged -> skip
    end
    Note over W: Remaining UIDs in liveInIceberg -> DELETED(_icekube_synthetic=true, _icekube_rv=99500)

    W->>S3: Stage diff + tombstone Parquet DataFile(s)
    W->>IC: Single Atomic Commit: Append(diff files) + UpdateProperties(rv="99500")
    IC-->>W: Commit OK

    W->>K: Watch(resourceVersion="99500", allowWatchBookmarks=true)
```

### 5.3 Rebuilt & Restored Clusters
A cluster rebuilt under the same context name, or whose etcd was restored from a backup, restarts at lower resourceVersions. A watch from the old checkpoint would then stay silent, and re-listed objects would lose to their old rows. A full resync is therefore forced when:
* the server's current resourceVersion (a `limit=1` List before each watch) is below the checkpoint, or
* the `kube-system` namespace UID differs from `cluster_uid` in the checkpoint or becomes available after an unknown identity. The runner retries the lookup before each resumed watch. This needs `get` on that namespace and is skipped if forbidden, in which case a cluster rebuilt with an already higher resourceVersion is not noticed.

If listed resourceVersions are behind existing rows in an `append` table, the resync raises `rv_offset` in the checkpoint to the highest existing `_icekube_rv` and adds it to every `_icekube_rv` written from then on, keeping `_icekube_rv` increasing. `metadata.resourceVersion` always holds the original value.

---

## 6. Go Service Internals

### 6.1 Protobuf-First Wire Format & Direct-to-Arrow Encoding
1. **Content Negotiation**: Sends `Accept: application/vnd.kubernetes.protobuf, application/json;q=0.9`. Core APIs stream Protobuf (`k8s\x00` + `runtime.Unknown`); CRDs fall back to JSON automatically.
2. **Raw-Wire Buffering**: Buffers raw `[]byte` + `contentType` (~2–4x smaller in RAM than JSON), extracting only `ObjectMeta` (`uid`, `resourceVersion`) via `protowire` on ingress.
3. **Flush-Time Arrow Encoding**:
   * **Protobuf path**: Startup-cached `k8s.io/api` descriptor tree (supporting anonymous/inline embedded structs like `VolumeSource` and packed repeated numeric slices) walks `protowire` once and appends each value directly to its Arrow builder, as planned per schema by `messagePlan`. Columns that an object does not set are left behind and get their `NULL`s in bulk later, since most of the more than a thousand columns of a pod are unset. Protobuf also sends unset scalars as `""`, `0` or `false`; where the JSON API would omit them, they are stored as `NULL`, so both paths write the same rows. The `apiVersion` and `kind` of embedded objects (`volumeClaimTemplates`), which Protobuf never carries, are filled in.
   * **JSON fallback path**: Uses `json.NewDecoder` with `UseNumber()` (preserving 64-bit integer precision) directly into `arrow/array.RecordBuilder`.
   * **Resync pipeline**: Reading, encoding and uploading a full list overlap (`listWriter`), in pieces of 4 MiB. The memory of encoded pieces is used again for later ones (`bufpool`), so nothing may keep pointing into a released record. The slot of `maxConcurrentResyncs` is released once everything is uploaded, before the commit.
   * **Version-skew safeguard**: `FindMissingProtoFields` compares the cluster's OpenAPI v3 schema against the compiled protobuf descriptor; if a newer cluster has unknown fields, Protobuf is decoded strictly. The first object that carries an unknown field number ends the stream, which restarts from its checkpoint with JSON until the schema changes again, so zero fields are dropped. Clusters whose objects do not use the new fields, which are often behind an alpha feature gate, stay on Protobuf.

### 6.2 Package Layout

```text
icekube/
├── cmd/icekube/            # CLI entrypoint (stream server + `icekube compact` subcommand, /metrics, /healthz)
├── internal/
│   ├── cloudauth/          # EKS, GKE and AKS tokens, in-process or as `icekube token`
│   ├── discover/           # `icekube discover`: kubeconfig from EKS, GKE and AKS APIs
│   ├── config/             # YAML config, kubeconfig loader & Secret-safe fsnotify/poll/SIGHUP watcher
│   ├── shard/              # SHA-256 Rendezvous Hashing (StatefulSet ordinal & Lease peer discovery)
│   ├── k8s/                # Cluster probe (/version + Aggregated Discovery), WatchList/List/Watch client
│   ├── schema/             # OpenAPI v3 fetcher & Iceberg schema translator
│   ├── batch/              # Per-(cluster, GVK) micro-batch buffer & UID coalescer
│   ├── encoder/            # Direct protowire -> Arrow & JSON -> Arrow encoders, version-skew detector
│   ├── iceberg/            # Catalog store (REST/SQL), Append/RowDelta/Overwrite/Delete, Views, metadata tables
│   ├── compactor/          # Conflict-free compaction, daily snapshots, retention
│   ├── metrics/            # Prometheus metrics
│   └── runner/             # Cluster reconciliation, stream lifecycle, error cooldowns, staleTTL enforcement
├── config.example.yaml
└── docs/design.md
```

---

## 7. Cluster Discovery, Sharding, & Lifecycle

### 7.1 Kubeconfig Discovery & Dynamic Reload
* Without a kubeconfig (`kubeconfig` / `KUBECONFIG`), streams only the cluster of the pod through its ServiceAccount, as `clusterName`. The default kubeconfig in the home directory is not used, so that a missing setting cannot start streaming whatever is in there.
* Loads all clusters and auth (certs, tokens, OIDC, `exec` plugins) from a standard kubeconfig (`--kubeconfig` / `KUBECONFIG`), mapping each context name to `_icekube_cluster` (if the CEL expression `clusterFilter` selects it). Expressions are type-checked when loading the configuration, with one declared variable per field so that misspelled ones are errors. A failing evaluation makes the context invalid instead of removed.
* Watches the kubeconfig's **parent directory** via `fsnotify` (catching atomic `rename` and Kubernetes `..data` symlink swaps), backed by a 30s SHA-256 content poll and `SIGHUP`. Relative file paths resolve against the kubeconfig's directory. Malformed files are rejected while retaining the last known-good config; a single unresolvable context is logged and keeps its last known-good entry without affecting other clusters, and is retried on every poll until it resolves.
* **Reconciliation**:
  * **Added**: Starts cluster probe and resource workers.
  * **Modified** (including `ExecProvider` / `AuthProvider` / cert / endpoint changes): Restarts only the affected cluster.
  * **Removed from kubeconfig** (distinct from shard rebalance and pod shutdown): Stops workers and synthesizes `DELETED` (`_icekube_synthetic = true`) tombstones in `append` mode or drops the partition in `upsert` mode. Each tombstone reuses the `_icekube_rv` of the row it supersedes and wins by its later `_icekube_ts`, so if the cluster returns with an object unchanged, the resync row re-adding it at the same `_icekube_rv` supersedes the tombstone. Workers track the complete configured name set independently of active streams, including contexts that temporarily fail validation. A shard remembers which clusters it served, so a removal between stopping one worker and starting its successor still triggers cleanup. Checkpoint fencing coordinates overlapping attempts. A returning cluster cancels its pending removal. The append checkpoint is marked retired to force a full resync. Its cursor bounds earlier revisions even after retention has dropped the last tombstone.
  * **Grace period**: A context only counts as removed after being absent for `removalGrace` (default `1h`), so that a generated kubeconfig that is briefly incomplete does not delete a cluster's objects. Until then it keeps its last known entry and streams undisturbed. The period is tracked in memory; after a restart, the sweep below takes over.
  * **Failed cleanup**: The owning shard retries every minute until each table is cleaned up or the cluster is configured again.
  * **Removed while no worker was running**: The sweep includes unresolved contexts in the configured name set. With `staleTTL` set, checkpoints of clusters absent from the kubeconfig are swept at startup and every `orphanSweepInterval` (hourly), and tombstoned once older than `staleTTL` (so clusters owned by another deployment sharing the tables are left alone).

* **Managed clusters**: `internal/cloudauth` gets tokens for EKS (a presigned STS request), GKE and AKS (OAuth). At startup, `cloudauth.Setup` picks the credentials of each cloud: what the cloud provides to the pod (EKS Pod Identity, IRSA, Workload Identity), or else a projected ServiceAccount token that the cloud trusts through OIDC, and only then the identity of the node. It does so by setting the standard environment variables of the SDKs, so that the Iceberg catalog and storage follow the same choice. `icekube token` exposes this as an exec plugin. When a kubeconfig refers to that command, the token source is used in-process, since starting one process per cluster after a restart could exceed the pod's memory limit. Credentials are shared between clusters, and tokens are cached until they expire or are rejected. An EKS token expires with the credentials that signed it, so those are replaced 5 minutes early.
* **AKS local accounts**: AKS clusters without Microsoft Entra ID only accept a client certificate, which has full access. Sources include them with `localAccounts`. The certificate never reaches the kubeconfig, whose login only says `--local-account`; the resource ID comes from the metadata. `cloudauth` requests it from the Azure Resource Manager API during the first TLS handshake and keeps it in memory. It is requested again an hour before it expires or after a 401, at most once a minute per cluster. Connections keep the certificate that they were opened with, so new ones are opened when a 401 follows a change, while requests on the old ones can finish. There is no fallback from Microsoft Entra ID to a certificate.
* **Discovery**: `icekube discover` is a separate process (a CronJob in the chart), so that the streaming pods only depend on the kubeconfig. It takes lists of EKS, GKE and AKS sources, each with its own identity: a chain of AWS roles, an impersonated Google service account or an Azure tenant. The generated `icekube token` arguments repeat that identity, while the metadata of a cluster (ARN or resource ID, account, location, tags) is in its `client.authentication.k8s.io/exec` extension, the only one that exec plugins receive. Metadata is not part of the fingerprint except for what the login needs, so new tags do not restart a cluster; its worker probes it again and appends a row to `icekube_clusters`. Sources either list accounts, regions or single clusters, or enumerate and filter them. Clusters listed by ID are read directly; one that does not exist only counts as gone if the credentials are for its account. GKE projects come from the Cloud Asset API (`scopes`) or, without its permissions, from the project search of the Resource Manager API; in the latter case, a project whose list request fails with `SERVICE_DISABLED` for that very project has no clusters. GKE clusters are reached through their DNS endpoint on Google's frontend if they allow that, or else by IP address; only their settings decide, since probing would restart streams whenever a network problem changed the result. Connect gateway is not used, as it needs fleet registration and has a quota of 10 active streams per project. AWS regions default to those enabled in each account (`account:ListRegions`). Roles are assumed once per account, in the region of the pod, since the STS of an opt-in region rejects accounts that did not enable it. Failures are isolated: each search (an account and region, a project, a subscription, or a single cluster) has its own time limit and result, and reports the scope that it covered or failed to. Clusters of the previous kubeconfig that were not found are kept if the smallest scope around them, according to their metadata, failed, since a missing cluster counts as removed. Clusters that the cloud reports as being created are skipped; those being deleted, or broken for good, keep their entry if they have one but are not added. Neither is a failure. A run with failures writes its result and then exits with an error. The output is deterministic and only written if it changed.

### 7.2 Sharding & Optimistic Fencing
* Spreads clusters across worker pods via **SHA-256 Rendezvous Hashing** (moving only `~1/N` clusters on scale):
  * **`shard.mode: statefulset`** (default): Deterministic shard ownership from pod ordinal and `shard.count` with zero coordination.
  * **`shard.mode: lease`**: Heartbeat Kubernetes `Lease` peer discovery for `Deployment` HA (deletes its `Lease` on graceful shutdown for immediate failover). Whether a peer is alive is judged by when its renewals arrive, not by the clock of its node. Leases left by killed pods are deleted an hour after their last renewal. Deployments sharing a namespace are kept apart by `shard.leaseGroup` (set to the release's full name by the chart), and workers start only after successful peer discovery and Lease renewal. A timer cancels workers if either operation keeps failing for a Lease duration.
* **Taking turns**: Tables are shared by clusters, and only one of several simultaneous commits to a table succeeds. Files are therefore uploaded first and only once, for the table as it was loaded within the last minute (`recentTable`) if that has all their columns, and the commits of a process to the same table then run one after the other. All clusters that wait while a commit is running are combined into the next one, so that the time a cluster waits does not grow with their number. Each cluster is still fenced by its own checkpoint, and one that fails its check is left out without affecting the others. The snapshot of a combined commit has the property `icekube.clusters` (their number) instead of `icekube.cluster` and `icekube.rv`. Overwrites (upsert resyncs) are never combined. Conflicts remain between pods and with the compactor. A commit has a time limit (`catalog.commitTimeout`), as a request that the catalog never answers would block the others; table loads, uploads and stalled scans have the same. Tables that need no change are checked without waiting for a turn, and the streams of a cluster do not wait for its row in `icekube_clusters`.
* **Optimistic Fencing**: Every commit checks `icekube.checkpoint.<cluster>` for existence, generation, owner, resource version, offset, retirement state, cluster identity and opaque clock on each retry. Each new checkpoint has a random generation, including same-owner renewals. From the first opaque resource version onward, the encoder advances the timestamp at least one microsecond per event and persists the clock in the checkpoint. If another pod changed the checkpoint during a rebalance overlap, the stale writer receives `ErrFenced` and aborts cleanly. The check is repeated on every internal conflict replay, and commits assert the branch snapshot they were validated against. When the transaction has no data changes, it stages an empty append so that the snapshot ID advances atomically with the checkpoint. This makes concurrent cleanup and stale bookmarks conflict even when only a heartbeat intervened.

### 7.3 `staleTTL` & Backoff Hardening
* Probe and stream retries use ±20% jittered exponential backoff (up to `maxStreamBackoff`, resetting to `1s` after healthy runs). On `401`, `403` or a timeout, probes wait `2m` to `maxClusterBackoff`, and streams `maxClusterBackoff` from the second failure in a row, as a single one may just be an expired token.
* When `staleTTL` is configured (e.g., `24h`), persistent Kubernetes transport failures, resource HTTP 404 or 5xx responses, or confirmed resource absence trigger a check of `icekube.checkpoint.<cluster>.UpdatedAt` statelessly and synthesize `DELETED` tombstones (or drop the upsert partition) once the cluster/resource exceeds `staleTTL` and requests have failed for at least `staleGrace` (10 minutes) without a success, so that one failed request after a long `icekube` outage does not delete a healthy cluster. The initial cluster probe and periodic reprobes share a failure window separate from stream retries. Schema, ingestion, authorization and storage errors reset only the affected stream’s failure window. A confirmed resource disappearance stops its worker and starts an absence window. Incomplete discovery preserves running watches. Error frames must decode completely before their status codes count toward cleanup. A quiet stream renews its checkpoint every `staleTTL / 3` so that it never looks stale.

---

## 8. Table Maintenance & Daily Snapshots (`icekube compact`)

`icekube` works out of the box with managed Iceberg maintenance (e.g., **Amazon S3 Tables**, Polaris, Lakekeeper) and also provides a built-in zero-JVM **`icekube compact`** subcommand for Kubernetes `CronJob`s:

```bash
icekube compact --config config.yaml \
  --retention 168h \
  --expire-snapshots 24h \
  --retain-last 1 \
  --expire-metadata 72h
```

* **Table properties**: `tableProperties` from the configuration is applied when a stream ensures its table and before each compaction. Their names are kept in `icekube.configured-properties`, so that one that is no longer configured is removed, while properties set by others are never touched.
* **Conflict-free compaction**: Plans exact `DataFile`s (and `EqualityDeleteFiles` for `upsert` tables) per cluster, sorts rows (see section 8.2) via `arrow/compute.Take`, and commits via `ReplaceDataFiles` / `ReplaceFiles`—never blocking live `FastAppend` writers. Only partitions with at least `--min-files` small files, delete files, or rows to prune are rewritten. A file is small below 75% of `write.target-file-size-bytes`; counting larger ones would rewrite partitions that need several files on every run. Iceberg only starts a new row group or file between two record batches, so the sorted rows are written in slices of an eighth of a row group, by a single worker to keep their order.
* **Retention (`--retention`)**: With daily snapshots, drops the files of whole days before `now - retention` without reading them, but never the cluster's latest snapshot day or later. Otherwise prunes superseded rows and `DELETED` tombstones older than `now - retention` individually, while **always preserving** the latest row of every live object (and the latest cluster probe per `_icekube_cluster` in `icekube_clusters`), and a winning tombstone that still masks a row inside the retention window.
* **Snapshot expiration (`--expire-snapshots`)**: Runs `txn.ExpireSnapshots` safely without affecting Table Property checkpoints. These are Iceberg snapshots, not the daily ones.
* **Metadata file cleanup (`--expire-metadata`)**: Every commit, including checkpoint-only ones, leaves the previous `*.metadata.json` file behind. This deletes those older than the given age that are neither current nor in the table's metadata log (the last 100 by default). A file is only deleted if it carries the table's own UUID, so tables sharing a location are safe. Tables with `gc.enabled=false`, compressed metadata files, and metadata stored outside the table's location are left alone. The storage credentials need permission to list and delete.

For upsert tables, partition replacement reads live delete manifests directly. A delete file can outlive every older data file it applied to and disappear from planned scan tasks. Compaction, full resync and cluster removal retire those delete files in the same transaction as the partition replacement. Each compactor catalog load and commit has its own `catalog.commitTimeout` deadline.

### 8.1 Daily Snapshots
A CDC log alone needs its whole history to answer what existed at a given time. For `append` tables partitioned by day (unless `dailySnapshot: false`), the compactor therefore writes the state at `D 00:00:00Z` into day `D` of the same table: one row per live object, with the `_icekube_rv` and payload of its latest row, `_icekube_op = 'SNAPSHOT'`, and `_icekube_ts` at midnight. Rows from any snapshot on fully describe everything after it.

A snapshot must not miss rows committed after it was computed, so it is written in this order:

1. **Close**: one commit sets `icekube.closed-before` to the start of `D`, at the earliest an hour (`--close-grace`) after midnight. Streaming commits check it on every attempt, along with their checkpoint, and fail if they contain rows before it; the stream then restarts from its checkpoint and writes them with a current `_icekube_ts`. As the commit advances the main branch, which all streaming commits assert, none can slip through.
2. **Compute**: the now immutable rows since the previous snapshot are reduced to the winner per UID. The first pass reads UID, revision, timestamp and operation. The second streams payloads from that same Iceberg snapshot, retaining only winners. Catch-up across expired days can span several days in one pass.
3. **Publish**: the rows are committed together with `icekube.snapshot.<cluster> = D`, so an interrupted run neither repeats nor skips a day.

Missed days are made up for one by one, except for those already past `--retention`. A cluster without live objects gets the property but no rows.

Once every cluster has one, `icekube.snapshot-floor` is raised to the earliest of the clusters' latest snapshots. The `_current` view is then redefined to only read rows from that time on, as a constant that every engine can use to skip partitions. One cluster whose snapshots fail holds the floor back, which costs speed but not correctness. Resyncs use the cluster's own latest snapshot.

### 8.2 Sort Order
Compacted files and individual daily snapshot runs (target 32 MiB) are sorted by `(metadata.namespace, metadata.name, _icekube_uid, _icekube_rv, _icekube_ts)`, within each cluster and day:

* **Name before UID**: UIDs are random, while names share the prefix of their workload. Near-identical replicas become neighbours, whose repeated values Parquet's encodings and zstd remove. The UID then separates objects reusing a name.
* **`SNAPSHOT` rows are not separated**: each sits next to the same object's changes, which it mostly repeats. Separating them would only let queries for one kind skip row groups in files with several of them (128 MiB each by default).

With generated objects, files were 14-24% smaller than when sorted by UID with `SNAPSHOT` rows first: 24% for 40,000 pods with many replicas, 14% for 40,000 with one or two replicas and for 15,000 Deployments. Smaller tables gain less.

Filters on namespace or name can skip more data in large files, those on a single `_icekube_uid` less. Cluster-scoped objects are sorted by name. Rows without metadata, such as inferred tombstones, come first. Metadata tables are sorted by `(_icekube_cluster, _icekube_ts)`. Query results do not depend on the order, and files written by streams are only sorted once their partition is compacted.

---

## 9. Observability

Served on `metricsAddr` (default `:9090`) at `/metrics`, `/healthz` and `/readyz` using a dedicated Prometheus registry (strictly bounded `O(R)` cardinality—no `cluster`, `host`, or `url` labels, so active series stay flat regardless of cluster count or shard rebalancing; per-cluster diagnostics live in `icekube_clusters`, `icekube_errors`, and structured logs):

**Standard Go & Process Collectors**:
* `go_*` (curated MemStats, goroutines, GC duration, GOMEMLIMIT/GOGC/GOMAXPROCS), `process_*`, `go_build_info`

**Kubernetes Client Metrics (`client-go` + `StreamClient`, without `host`/`url`)**:
* `rest_client_requests_total{code, method}`
* `rest_client_request_duration_seconds{verb}` (excluding long-lived `WATCH` streams)
* `rest_client_rate_limiter_duration_seconds`
* `rest_client_request_retries_total{code, method}`
* `rest_client_exec_plugin_call_total{code, call_status}`

**Custom `icekube_*` Metrics**:
* `icekube_watch_events_total{gvk, type}`
* `icekube_resync_total{gvk, reason}` (`cold_start`, `410_gone`, `rv_regressed`, `cluster_replaced`)
* `icekube_batch_flush_duration_seconds{gvk}` & `icekube_batch_flush_rows_total{gvk}`
* `icekube_iceberg_commit_errors_total{gvk, reason}` (`fenced`, `commit_error`)
* `icekube_stream_errors_total{phase, reason}` (`probe`, `discovery`, `stream`, `resync`)
* `icekube_synthetic_deletes_total{reason}` (`cluster_removed`, `stale_ttl`)
* `icekube_kubeconfig_reloads_total{result}` (`ok`, `error`)
* `icekube_active_clusters` & `icekube_active_streams`
