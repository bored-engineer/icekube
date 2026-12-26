# icekube

**icekube** is a stateless Go service that streams Kubernetes resources across multiple clusters into [Apache Iceberg](https://iceberg.apache.org/) tables using native `List`/`Watch` streams, Protobuf-first decoding, and full OpenAPI v3 object schemas.

## Key Features

- **Zero local state**: Per-cluster `resourceVersion` checkpoints and optimistic fencing are stored atomically in Iceberg Table Properties alongside each snapshot commit—no local database, PVC, or Informer cache required.
- **Full Kubernetes schemas**: Translates live Kubernetes OpenAPI v3 definitions directly into nested Iceberg/Parquet structs for both core resources and CRDs.
- **Protobuf-first wire decoding**: Decodes Kubernetes Protobuf responses straight into Apache Arrow record batches via `protowire`, automatically falling back to JSON for CRDs or schema version skew.
- **Two table modes**:
  - **`append` (default)**: Append-only CDC stream with an automatically created multi-dialect Iceberg View (`<table>_current`) for current-state queries.
  - **`upsert`**: Direct current-state tables using Iceberg V2 Merge-on-Read Equality Deletes and atomic partition overwrites on resync.
- **Multi-cluster & dynamic reload**: Loads target clusters from a kubeconfig file with hot reloading via `fsnotify` (Kubernetes Secret-safe), periodic SHA-256 polling, and `SIGHUP`.
- **Cluster discovery (`icekube discover`)**: Finds EKS, GKE and AKS clusters across any number of organizations, accounts and tenants, and authenticates to them without extra binaries.
- **Horizontal sharding**: Distributes clusters across worker pods via SHA-256 Rendezvous Hashing in either `statefulset` (ordinal) or `lease` (Deployment HA) mode.
- **Resilient recovery**: Handles `410 Gone` via UID/RV diff resyncs (marking inferred changes with `__synthetic = true`), tombstones removed or stale (`staleTTL`) clusters, and skips unsupported resources via Aggregated Discovery.
- **Built-in metadata tables**: Tracks cluster version/discovery/kubeconfig metadata in `icekube_clusters` and classified operational errors in `icekube_errors`.
- **Optional self-hosted compactor (`icekube compact`)**: Conflict-free bin-packing, daily snapshots that make every day of history self-contained, retention (`--retention`), Iceberg snapshot expiration, and metadata file cleanup (`--expire-metadata`).

---

## Quick Start

### 1. Run Locally

```bash
go build -o icekube ./cmd/icekube
cp config.example.yaml config.yaml
# Edit config.yaml with your kubeconfig path, Iceberg catalog, and resources
./icekube -config config.yaml
```

### 2. Run with Docker

Multi-arch images (`linux/amd64`, `linux/arm64`) are published to GHCR on Chainguard `static` base images:

```bash
docker run --rm \
  -v ~/.kube/config:/etc/icekube/kubeconfig:ro \
  -v $(pwd)/config.yaml:/etc/icekube/config.yaml:ro \
  -p 9090:9090 \
  ghcr.io/bored-engineer/icekube:0.1.0 -config /etc/icekube/config.yaml
```

### 3. Deploy with Helm

```bash
# Authenticate to GHCR if pulling from a private registry
helm registry login ghcr.io

# Create a Secret containing your multi-cluster kubeconfig
kubectl create secret generic icekube-kubeconfig \
  --from-file=kubeconfig=/path/to/kubeconfig

# Install the chart
helm install icekube oci://ghcr.io/bored-engineer/charts/icekube \
  --version 0.1.0 \
  -f values.yaml
```

The kubeconfig can also come from a ConfigMap (`kubeconfig.existingConfigMap`) or be generated from your cloud accounts (`discovery.enabled`), see [Cluster Discovery](#cluster-discovery).

See [charts/icekube/values.yaml](charts/icekube/values.yaml) for all Helm options, including `shard.mode` (`statefulset` or `lease`), `envFrom` for S3/catalog credentials, and the optional `compactor` CronJob.

---

## Configuration

See [config.example.yaml](config.example.yaml) for a full template:

```yaml
kubeconfig: /etc/icekube/kubeconfig
clusterInclude:
  - "^prod-.*"
clusterExclude:
  - ".*-sandbox$"

shard:
  mode: statefulset # "statefulset" or "lease"
  ordinal: 0        # auto-detected from POD_NAME / SHARD_ORDINAL when unset
  count: 1

flushInterval: 30s
maxBatchBytes: 33554432 # 32 MiB
maxConcurrentResyncs: 2 # per process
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

### Key Resource Options

| Field | Default | Description |
|---|---|---|
| `group`, `version`, `resource`, `kind` | — | Kubernetes GVR/GVK to stream (`group: ""` for core v1). |
| `tableName` | `<group>_<resource>` | Override Iceberg table name (core group defaults to `core_<resource>`). Required when two entries would share a table, e.g. two versions of one resource. |
| `mode` | `append` | `append` (CDC log + auto-created `_current` view) or `upsert` (V2 Equality Deletes). |
| `partitionByDay` | `true` (`append`) / `false` (`upsert`) | Partition by `(day(__ts), identity(__cluster))` vs `identity(__cluster)` only. |
| `dailySnapshot` | same as `partitionByDay` | Have `icekube compact` write a `SNAPSHOT` row for every live object at the start of each UTC day. Consider disabling it for high-volume, short-lived resources such as Events. |
| `coalesce` | `true` | Coalesce rapid updates for the same UID within a micro-batch. |
| `preferJSON` | `false` | Force JSON wire format instead of Protobuf-first decoding. |

---

`maxConcurrentResyncs` limits simultaneous full lists per process. During a resync, icekube stages Parquet files in the warehouse in chunks sized by `maxBatchBytes`. UID maps and staged file descriptors still scale with the collection. Include orphan-file maintenance in your warehouse policy for crashes or ambiguous commit failures.

A configured context with a missing credential file remains protected from orphan cleanup, even at startup. On watch reconnect, icekube checks the UID of the `kube-system` namespace. Grant `get` access to that namespace to detect replacement clusters with higher resource versions.

The watcher checks referenced CA, client certificate, key and token files on each poll. `SIGHUP` forces client recreation for valid contexts.

## Cluster Discovery

`icekube discover` finds EKS, GKE and AKS clusters and writes a kubeconfig for them to a ConfigMap. The chart runs it as a CronJob with `discovery.enabled`. Each provider has a list of sources, with one entry per organization, account or tenant, and each entry can use its own identity:

```yaml
discovery:
  enabled: true
  eks:
    # All accounts of an organization: roleARN lists the accounts, accountRole is assumed in each.
    - roleARN: arn:aws:iam::111111111111:role/icekube
      accountRole: icekube
      excludeAccounts: ["111111111111"]
      regions: [us-east-1, eu-west-1]
    # A single account of another organization.
    - roleARN: arn:aws:iam::222222222222:role/icekube
      externalID: example
      regions: [us-west-2]
  gke:
    - scopes: [organizations/123456789]
    - projects: [other-org-project]
      impersonateServiceAccount: icekube@other-org-project.iam.gserviceaccount.com
  aks:
    - tenantID: 00000000-0000-0000-0000-000000000001
    - tenantID: 00000000-0000-0000-0000-000000000002
      subscriptions: [00000000-0000-0000-0000-000000000003]
```

| Provider | Context name (`__cluster`) | Permissions of the identity |
|---|---|---|
| `eks` | `aws/<account>/<region>/<name>` | `eks:ListClusters` and `eks:DescribeCluster`; with `accountRole`, `sts:AssumeRole` on those roles and, without `accounts`, `organizations:ListAccounts` |
| `gke` | `gcp/<project>/<location>/<name>` | `container.clusters.list`; for `scopes`, `cloudasset.assets.searchAllResources` and the Cloud Asset API enabled |
| `aks` | `azure/<subscription>/<resource group>/<name>` | Read access to the clusters and the "Azure Kubernetes Service Cluster User" role |

- icekube logs in to each cluster with the identity that found it, which also needs permission to `list` and `watch` the configured resources there.
- **If any request of any source fails, nothing is written** and the job fails, so that an outage or a lost permission does not look like removed clusters. A source without any clusters is an error too, unless it sets `allowEmpty: true`. Azure hides subscriptions that an identity may not read instead of failing, so list `subscriptions` to notice when access to one is lost.
- A cluster that is missing from the kubeconfig for longer than `removalGrace` counts as removed, and all of its objects are marked as deleted. Until then it is streamed as before. If icekube restarts in the meantime, the cluster is no longer streamed, and is only cleaned up once `staleTTL` has passed (never if that is `0s`).
- `clusterInclude` and `clusterExclude` also apply to discovery. A ConfigMap holds up to 1 MiB, enough for roughly 400 to 500 clusters, or fewer if they have many tags.
- AKS clusters without Microsoft Entra ID authentication are skipped with a warning.

Each cluster in the kubeconfig carries metadata from the cloud API as the extension `client.authentication.k8s.io/exec`:

```json
{
  "provider": "eks",
  "id": "arn:aws:eks:us-east-1:222222222222:cluster/prod",
  "account": "222222222222",
  "location": "us-east-1",
  "name": "prod",
  "createdAt": "2024-01-02T03:04:05Z",
  "tags": {"team": "platform"}
}
```

`id` is the ARN, the path of the GKE cluster or the Azure resource ID; `account` the account, project or subscription; and `tags` the tags or GKE resource labels. AKS clusters also have a `resourceGroup`. All of it is recorded in `icekube_clusters`, so do not keep secrets in tags. When it changes, icekube adds a row without interrupting the streams:

```sql
-- Trino: clusters by team
SELECT __cluster, json_extract_scalar(
         namedCluster.cluster.extensions['client.authentication.k8s.io/exec'], '$.tags.team') AS team
FROM (SELECT *, row_number() OVER (PARTITION BY __cluster ORDER BY __ts DESC) AS rn FROM k8s.icekube_clusters)
WHERE rn = 1;
```

The streaming pods restart until the first run has found clusters. Start it right after installing with:

```bash
kubectl create job --from=cronjob/icekube-discover icekube-discover-now
```

To see what it finds, run `icekube discover -config config.yaml -output -`, with a config that has the `discovery` section above (without `enabled`) and `resources`.

### Using your own job

Any other job can write the kubeconfig instead, to the Secret or ConfigMap set in `kubeconfig`. Changes are picked up within about a minute, without a restart, and only affect the clusters whose entries changed. Such a job should write nothing if any request fails, use stable and unique context names, and not write short-lived tokens, since every change restarts the streams of that cluster. Restrict write access to it: a kubeconfig can make icekube run commands with its own cloud permissions.

### Authentication

The image does not contain the exec plugins of the cloud providers. Kubeconfigs can use `icekube token` instead, which authenticates as the identity of the pod (e.g. through IRSA or workload identity, set up with `serviceAccount.annotations` and `podLabels`):

```yaml
users:
  - name: my-cluster
    user:
      exec:
        apiVersion: client.authentication.k8s.io/v1
        interactiveMode: Never
        command: icekube
        args: [token, eks, --cluster, my-cluster, --region, us-east-1] # optional: --role-arn (repeatable), --external-id
        # args: [token, gke] # optional: --impersonate-service-account
        # args: [token, aks] # optional: --tenant-id, --server-id
```

With `provideClusterInfo: true`, `--cluster`, `--region` and `--server-id` default to the metadata in the extension described above, so clusters with the same identity can share a user.

icekube recognizes this command and gets the token itself instead of starting a process, unless `env` is set. The same kubeconfig works with `kubectl` if `icekube` is installed. The identity needs permission to `list` and `watch` the configured resources in each cluster.

To reach clusters of another cloud, add a projected service account token with `extraVolumes` and `extraVolumeMounts`, and point that cloud's SDK to it with `env`. Other exec plugins can be copied into a shared volume by `initContainers`.

---

## Table ownership

Start with fresh tables. Resource tables must match the configured partition layout and `icekube.mode`. Use a new table name when changing the write mode or partition layout.

## Table Schema & Querying

Every resource table injects six `__`-prefixed metadata columns alongside the full nested Kubernetes object fields (`apiVersion`, `kind`, `metadata`, `spec`, `status`, ...):

| Column | Type | Description |
|---|---|---|
| `__cluster` | `string` | Kubeconfig context name (partition key). |
| `__uid` | `string` | Kubernetes `metadata.uid`. |
| `__rv` | `int64` | Numeric `metadata.resourceVersion` with an offset after a restore. From the first opaque version onwards, the stream uses `0` and orders by monotonic `__ts`. Zero sorts ahead of numeric history. |
| `__op` | `string` | `ADDED`, `MODIFIED` or `DELETED` for changes, or `SNAPSHOT` for the state of a live object at the start of a day (see [Daily snapshots](#daily-snapshots)). |
| `__synthetic` | `boolean` | `true` for `SNAPSHOT` rows and for changes inferred by a resync, cluster removal or `staleTTL`. |
| `__ts` | `timestamptz` | UTC ingestion timestamp, or midnight for `SNAPSHOT` rows. |

Subtrees marked `x-kubernetes-preserve-unknown-fields` are stored as JSON strings. When the flag applies to the root, `__raw` contains the complete JSON object alongside the declared columns.

### Query Examples (DuckDB / Trino / Spark)

**Current state of all Pods (`append` mode via auto-created view):**
```sql
SELECT __cluster, metadata.namespace, metadata.name, status.phase
FROM k8s.core_pods_current;
```

**Current state without a view (`QUALIFY`):**
```sql
SELECT __cluster, metadata.namespace, metadata.name, status.phase
FROM k8s.core_pods
QUALIFY row_number() OVER (
  PARTITION BY __cluster, __uid
  ORDER BY CASE WHEN __rv = 0 THEN 1 ELSE 0 END DESC, __rv DESC, __ts DESC,
           CASE __op WHEN 'DELETED' THEN 2 WHEN 'SNAPSHOT' THEN 0 ELSE 1 END DESC
) = 1
AND __op != 'DELETED';
```

**State at a point in time (DuckDB syntax; reads a single day, see [Daily snapshots](#daily-snapshots)):**
```sql
SELECT __cluster, metadata.namespace, metadata.name, status.phase
FROM k8s.core_pods
WHERE __ts >= TIMESTAMPTZ '2026-12-20 00:00:00+00' -- start of that day
  AND __ts <= TIMESTAMPTZ '2026-12-20 15:30:00+00'
QUALIFY row_number() OVER (
  PARTITION BY __cluster, __uid
  ORDER BY CASE WHEN __rv = 0 THEN 1 ELSE 0 END DESC, __rv DESC, __ts DESC,
           CASE __op WHEN 'DELETED' THEN 2 WHEN 'SNAPSHOT' THEN 0 ELSE 1 END DESC
) = 1
AND __op != 'DELETED';
```

**Direct current state (`upsert` mode):**
```sql
SELECT __cluster, metadata.namespace, metadata.name, spec.replicas, status.readyReplicas
FROM k8s.apps_deployments;
```

**Cluster inventory & operational errors:**
```sql
-- Latest probe per cluster (Kubernetes version, discovered APIs, kubeconfig NamedCluster)
SELECT __cluster, version.gitVersion, version.platform, __ts
FROM k8s.icekube_clusters
QUALIFY row_number() OVER (PARTITION BY __cluster ORDER BY __ts DESC) = 1;

-- Recent probe/stream errors (timeouts, 403 RBAC, 429 rate limits, etc.)
SELECT __ts, __cluster, resource, phase, reason, httpStatus, message
FROM k8s.icekube_errors
ORDER BY __ts DESC
LIMIT 50;
```

---

## Maintenance & Compaction

Managed Iceberg services (e.g., AWS S3 Tables, Snowflake Open Catalog) can run standard file compaction and snapshot expiration directly on `icekube` tables.

For self-hosted catalogs, `icekube` includes a conflict-free compactor subcommand that writes daily snapshots, sorts and merges small files per cluster, drops old history while always preserving live state, and expires old Iceberg snapshots:

```bash
icekube compact \
  -config /etc/icekube/config.yaml \
  --min-files 2 \
  --retention 168h \
  --expire-snapshots 24h \
  --retain-last 1 \
  --expire-metadata 72h
```

`--expire-metadata` deletes old `*.metadata.json` files that the table no longer references; every commit leaves one behind. Skip it if your catalog already cleans them up.

In Helm, enable the built-in CronJob via `compactor.enabled: true` in `values.yaml`.

Rows are sorted by namespace, name and UID, which places similar objects next to each other so that they compress better. Filters on `metadata.namespace` and `metadata.name` can also skip more of a large file.

### Daily snapshots

For `append` tables partitioned by day, each run writes a `SNAPSHOT` row for every live object at `00:00:00` UTC of each new day, into the table itself. This means:

- The state at any time can be read from that day's partition alone.
- `--retention` drops whole days instead of rewriting files. A cluster's day is only dropped once a later day has its snapshot.
- Resyncs and the `_current` view skip the days before the latest snapshots.

Filter on `__op != 'SNAPSHOT'` when counting or listing changes. In `_current`, an object that has not changed since the last snapshot shows `__op = 'SNAPSHOT'` and midnight as its `__ts`.

Run the compactor at least daily, and later than 01:00 UTC: a day is closed one hour after it ends. Missed days are made up for by the next run. Until then history is kept longer and queries read more of it, but results stay correct. Only one compactor should run at a time.

With `dailySnapshot: false`, `--retention` removes superseded and deleted rows individually and keeps the latest row of every live object.

---

## Sharding & High Availability

- **`statefulset` mode (default)**: Deploy as a `StatefulSet`. Each pod detects its 0-based ordinal from `SHARD_ORDINAL` or the numeric suffix of `POD_NAME` and claims clusters via SHA-256 Rendezvous Hashing.
- **`lease` mode**: Deploy as a standard `Deployment`. Workers without a `leaseGroup` discover only ungrouped Leases. Each named group has its own Lease names and selector. Pods wait for a successful peer list and Lease renewal before claiming clusters. If they cannot confirm both within a Lease duration, they cancel their workers. Pods maintain heartbeats in Kubernetes `coordination.k8s.io/v1` `Lease` objects and automatically rebalance clusters on scale-up, scale-down, or pod failure.

---

## Observability

Served on `metricsAddr` (default `:9090`):
- `GET /healthz` — liveness/readiness check (`200 ok`).
- `GET /metrics` — Prometheus metrics from a dedicated registry with strictly bounded `O(resources)` cardinality (no `cluster`, `host`, or `url` labels):
  - **Go & Process**: `go_*`, `process_*`, `go_build_info`
  - **Kubernetes Client**: `rest_client_requests_total`, `rest_client_request_duration_seconds`, `rest_client_rate_limiter_duration_seconds`, `rest_client_request_retries_total`, `rest_client_exec_plugin_call_total`
  - **icekube**: `icekube_watch_events_total`, `icekube_resync_total`, `icekube_batch_flush_duration_seconds`, `icekube_batch_flush_rows_total`, `icekube_iceberg_commit_errors_total`, `icekube_stream_errors_total`, `icekube_synthetic_deletes_total`, `icekube_kubeconfig_reloads_total`, `icekube_active_clusters`, `icekube_active_streams`

---

## Development & Architecture

```bash
go vet ./...
go test -race ./...
```

For deep architectural details—including OpenAPI → Iceberg type mapping, Protobuf wire decoding, `410 Gone` diff resyncs, V2 Equality Deletes, and daily snapshot semantics—see [DESIGN.md](DESIGN.md).
