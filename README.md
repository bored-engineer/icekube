# icekube

**icekube** is a stateless Go service that streams Kubernetes resources across multiple clusters into [Apache Iceberg](https://iceberg.apache.org/) tables using native `List`/`Watch` streams, Protobuf-first decoding, and full OpenAPI v3 object schemas.

## Key Features

- **Zero local state**: Per-cluster `resourceVersion` checkpoints and optimistic fencing are stored atomically in Iceberg Table Properties alongside each snapshot commit—no local database, PVC, or Informer cache required.
- **Full Kubernetes schemas**: Translates live Kubernetes OpenAPI v3 definitions directly into nested Iceberg/Parquet structs for both core resources and CRDs.
- **Protobuf-first wire decoding**: Decodes Kubernetes Protobuf responses straight into Apache Arrow record batches via `protowire`, automatically falling back to JSON for CRDs and for objects with fields that this version does not know.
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

Target clusters must serve Kubernetes Aggregated Discovery v2 and OpenAPI v3.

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

# Install the chart, which streams the cluster it is installed in
helm install icekube oci://ghcr.io/bored-engineer/charts/icekube \
  --version 0.1.0 \
  -f values.yaml
```

To stream other clusters, set `kubeconfig.existingSecret` or `kubeconfig.existingConfigMap` to one with a kubeconfig, or generate it from your cloud accounts with `discovery.enabled`, see [Cluster Discovery](#cluster-discovery) and [Authentication](#authentication). The cluster of the installation is then only included if the kubeconfig has it.

If several installations without a kubeconfig share tables, give each its own `config.clusterName`.

See [charts/icekube/values.yaml](charts/icekube/values.yaml) for all Helm options, including `shard.mode` (`statefulset` or `lease`), `envFrom` for S3/catalog credentials, and the optional `compactor` CronJob.

---

## Configuration

See [config.example.yaml](config.example.yaml) for a full template:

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

### Catalog Backends

Set `catalog.properties.type` to select any supported Iceberg catalog backend:

- **`rest`** — Apache Polaris, Lakekeeper, Nessie, or AWS S3 Tables (SigV4 signing enabled automatically via `rest.sigv4-enabled: "true"`).
- **`glue`** — AWS Glue Data Catalog (no catalog server to run; natively queried by Athena, Trino, Spark, DuckDB, and Snowflake).
- **`dynamodb`** — AWS DynamoDB Iceberg catalog (Java-compatible).
- **`s3`** — Pure S3-only catalog with **no external catalog service**, storing standard Hadoop-layout metadata (`metadata/v<N>.metadata.json` + `metadata/version-hint.text`) and using S3 conditional writes (`If-None-Match: *` / `If-Match`) for atomic multi-pod OCC commits. Directly readable by DuckDB (`iceberg_scan`), Spark, and Trino; pair with `mode: upsert` if your query engine does not read Iceberg views from S3.
- **`sql`** — SQLite (built-in) or other SQL catalogs for local testing.

### Key Resource Options

| Field | Default | Description |
|---|---|---|
| `group`, `version`, `resource`, `kind` | — | Kubernetes GVR/GVK to stream (`group: ""` for core v1). Discovery supplies an omitted kind. A conflicting kind stops that stream and records an error. |
| `tableName` | `<group>_<resource>` | Override Iceberg table name (core group defaults to `core_<resource>`). Required when two entries would share a table, e.g. two versions of one resource. |
| `mode` | `append` | `append` (CDC log + auto-created `_current` view) or `upsert` (V2 Equality Deletes). |
| `partitionByDay` | `true` (`append`) / `false` (`upsert`) | Partition by `day(__ts)` in addition to the cluster partition. |
| `clusterBuckets` | omitted (`identity`) | How `__cluster` is partitioned (also settable globally): omitted = `identity(__cluster)`, `0` = no cluster partition (best for small tables across large fleets), `N > 0` = `bucket(N, __cluster)` (recommended for hundreds or thousands of clusters). |
| `dailySnapshot` | same as `partitionByDay` | Have `icekube compact` write a `SNAPSHOT` row for every live object at the start of each UTC day. Consider disabling it for high-volume, short-lived resources such as Events. |
| `coalesce` | `true` | Coalesce rapid updates for the same UID within a micro-batch. |
| `preferJSON` | `false` | Force JSON wire format instead of Protobuf-first decoding. |
| `flushInterval`, `maxBatchBytes` | global values | When to commit buffered events. |
| `tableProperties` | — | Take precedence over the global [`tableProperties`](#file-sizes-and-table-properties). |

A missing or unknown event type stops the stream before it can advance past that event. Duplicate initial UIDs abort the entire snapshot, even across pages. Each concurrent list retains one set of initial UIDs until it finishes.

The worker checks the OpenAPI revision before publishing a list or a batch of changes. A changed schema triggers a fresh projection of buffered JSON or a replay from the committed cursor for Protobuf.

### Tuning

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

---

`maxConcurrentResyncs` limits simultaneous full lists per process. During a resync, icekube encodes and uploads objects while it is still reading more, as Parquet files with about `maxBatchBytes` of objects each. More simultaneous lists are faster if there are many clusters, but need more memory: with 10,000 pods per cluster, 2 took about 0.8 GB at most, 4 took 1.4 GB and 8 took 2.2 GB. The memory limit of the chart is 2 GiB, for the default of 4. Unless `GOMEMLIMIT` is set, icekube collects garbage more often as it gets close to the memory limit of its container; if it is there all the time, resyncs take much more CPU. UID maps and staged file descriptors still scale with the collection. Include orphan-file maintenance in your warehouse policy for crashes or ambiguous commit failures.

A configured context with a missing credential file remains protected from orphan cleanup, even at startup. On watch reconnect, icekube checks the UID of the `kube-system` namespace. Grant `get` access to that namespace to detect replacement clusters with higher resource versions.

The watcher checks referenced CA, client certificate and key files on each poll, and restarts the streams of a cluster if they change. Token files are read again every minute without a restart. `SIGHUP` forces client recreation for valid contexts.

## Selecting Clusters

Filters are [CEL](https://cel.dev) expressions. `clusterFilter` selects clusters, both of the kubeconfig and of [discovery](#cluster-discovery). `accountFilter` and `regionFilter` (AWS only) belong to a discovery source and select which accounts and regions to search, which saves requests and avoids errors where the necessary permissions are missing.

```yaml
clusterFilter: cluster.tags["env"] in ["prod", "staging"] && !cluster.context.matches("sandbox")
```

| Variable | Value |
|---|---|
| `cluster.context`, `cluster.server` | Context name (`__cluster`) and API server address |
| `cluster.name` | Name in the cloud, or of the cluster entry in the kubeconfig |
| `cluster.provider` | `eks`, `gke` or `aks` |
| `cluster.id`, `cluster.account`, `cluster.location` | ARN or resource ID; account, project or subscription; region or zone |
| `cluster.resourceGroup` | AKS only |
| `cluster.createdAt` | Timestamp, e.g. `cluster.createdAt > timestamp("2025-01-01T00:00:00Z")`; 1970 if unknown |
| `cluster.tags` | Tags or labels of the cluster |
| `account.provider`, `account.id`, `account.name` | As above; `account.id` is the project ID or subscription ID |
| `account.email` | AWS only |
| `account.paths` | AWS: paths of organizational units, e.g. `account.paths.exists(p, p.contains("/ou-abcd-12345678/"))`. Google Cloud: `folders/NUMBER` and `organizations/NUMBER` above the project |
| `account.tags` | Tags of the AWS account or Azure subscription, or labels of the project |
| `region.name` | e.g. `us-east-1` |

Tags of AWS accounts, and names and labels of Google Cloud projects found through `scopes`, take a request per account. Without `scopes`, `account.paths` takes one per folder that has projects. icekube only makes those if `accountFilter` uses them.

- To select from a list, use `in`, e.g. `cluster.context in ["prod-a", "prod-b"]` or `!(account.id in ["111111111111"])`.
- A missing tag is an empty string, so `cluster.tags["env"] != "prod"` also selects clusters without that tag. Use `"env" in cluster.tags` to tell the difference.
- Everything except `context`, `name` and `server` comes from the metadata that discovery adds, and is empty for clusters of other kubeconfigs.
- Misspelled variables and wrong types are errors at startup. If an expression fails for a single cluster, such as `int()` of a tag that is not a number, the cluster stays as it was and the error is logged.
- **A cluster that is no longer selected counts as removed**, for example after its tag changed: its objects are marked as deleted after `removalGrace`.

## Cluster Discovery

`icekube discover` finds EKS, GKE and AKS clusters and writes a kubeconfig for them to a ConfigMap. The chart runs it as a CronJob with `discovery.enabled`. Each provider has a list of sources, with one entry per organization, account or tenant, and each entry can use its own identity:

```yaml
discovery:
  enabled: true
  eks:
    # All accounts of an organization: roleARN lists the accounts, accountRole is assumed in each.
    - roleARN: arn:aws:iam::111111111111:role/icekube
      accountRole: icekube
      accountFilter: account.tags["env"] == "prod" && account.id != "111111111111"
      regionFilter: region.name.startsWith("us-") || region.name.startsWith("eu-")
    # A single account of another organization.
    - roleARN: arn:aws:iam::222222222222:role/icekube
      externalID: example
      regions: [us-west-2]
  gke:
    - scopes: [organizations/123456789]
    - projects: [other-org-project]
      impersonateServiceAccount: icekube@other-org-project.iam.gserviceaccount.com
    - accountFilter: account.tags["env"] == "prod" # of all visible projects
  aks:
    - tenantID: 00000000-0000-0000-0000-000000000001
    - tenantID: 00000000-0000-0000-0000-000000000002
      subscriptions: [00000000-0000-0000-0000-000000000003]
```

Each entry can either list exactly what to use, or find it and optionally filter it:

| Provider | Listed | Found, if there is no list | Filter |
|---|---|---|---|
| `eks` | `accounts` (IDs, with `accountRole`) | With `accountRole`, all active accounts of the organization, or else only the account of the identity | `accountFilter` |
| | `regions` | All regions enabled in the account | `regionFilter` |
| `gke` | `projects` (IDs) | Projects with clusters in `scopes`, or without those all projects that the identity can see | `accountFilter` |
| `aks` | `subscriptions` (IDs) | All subscriptions that the identity can see | `accountFilter` |
| all | `clusters` (ARNs or resource IDs) | All clusters in the above | [`clusterFilter`](#selecting-clusters), for all entries |

Clusters listed by ID are read directly, without permission to list anything:

```yaml
discovery:
  eks:
    - accountRole: icekube # optional, assumed in the account of each cluster
      clusters: ["arn:aws:eks:us-east-1:222222222222:cluster/prod"]
  gke:
    - clusters: [projects/my-project/locations/us-central1/clusters/prod]
  aks:
    - clusters: [/subscriptions/ID/resourceGroups/GROUP/providers/Microsoft.ContainerService/managedClusters/prod]
```

Such an entry cannot also search accounts or regions, but other entries of the same provider can.

| Provider | Context name (`__cluster`) | Permissions of the identity |
|---|---|---|
| `eks` | `aws/<account>/<region>/<name>` | `eks:DescribeCluster`; without `clusters`, `eks:ListClusters`; without `regions` either, `account:ListRegions`; with `accountRole`, `sts:AssumeRole` on those roles and, without `accounts` and `clusters`, `organizations:ListAccounts`, plus `organizations:ListTagsForResource` if `accountFilter` uses tags |
| `gke` | `gcp/<project>/<location>/<name>` | `container.clusters.list`, or `container.clusters.get` for listed `clusters`; `container.clusters.connect` for clusters with a DNS endpoint; for `scopes`, `cloudasset.assets.searchAllResources` and the Cloud Asset API enabled, plus `resourcemanager.projects.get` and the Cloud Resource Manager API if `accountFilter` uses names or tags. Without a list or `scopes`, only `resourcemanager.projects.get` and the Cloud Resource Manager API |
| `aks` | `azure/<subscription>/<resource group>/<name>` | Read access to the clusters and the "Azure Kubernetes Service Cluster User" role |

- **AWS regions:** without `regions`, icekube searches all regions that are enabled in each account and that `regionFilter` selects. Exclude regions that a service control policy blocks or that have no EKS, as they would count as failed. Roles are assumed in the region of the pod (`AWS_REGION`, or else `us-east-1`); in AWS GovCloud or China, set `AWS_REGION` or list `regions`.
- icekube logs in to each cluster with the identity that found it (see [Authentication](#authentication)), which also needs permission to `list` and `watch` the configured resources there.
- **Failures stay local.** Temporary errors are retried. If an account, region, project, subscription or single cluster still cannot be read, everything else is updated, and the clusters known from before are kept for the part that failed. A cluster is only dropped if a successful search no longer finds it. The job is then marked as failed and logs each `search failed` with its `scope`, so that you can alert on failed jobs. Exclude accounts that are not supposed to work with `accountFilter`.
- **Google Cloud without the Cloud Asset API:** an entry without `scopes`, `projects` and `clusters` asks the Cloud Resource Manager API for all projects that the identity can see, and lists the clusters of each. Projects where the GKE API is disabled count as having none. This takes a request per project instead of one per 500 clusters, so with thousands of projects, narrow it down with `accountFilter`, e.g. `"folders/123456789" in account.paths && !account.id.startsWith("sys-")` (the latter are Apps Script projects). The identity needs `container.clusters.list` in every selected project that uses GKE.
- **GKE endpoints:** icekube connects to the [DNS-based endpoint](https://cloud.google.com/kubernetes-engine/docs/concepts/network-isolation) of a cluster if that allows external traffic, and else to its IP address. The former is served by Google, so icekube needs no network connection to private clusters, but it also requires the permission `container.clusters.connect`, which e.g. `roles/container.clusterViewer` has. Without it, every request is denied, even if Kubernetes RBAC allows it. Set `endpoint: dns` or `endpoint: ip` for a source to use only that one; a cluster without it then counts as failed. The choice follows the settings of the cluster, never whether a connection works, and a change restarts its streams.
- A source returning zero clusters counts as failed even if individual searches also failed, unless it sets `allowEmpty: true`. A filter evaluation error preserves the previously selected entry. Azure and the project search of Google Cloud hide what an identity may not read instead of failing, so list `subscriptions` or `projects` to keep the clusters of one when access to it is lost.
- **Clusters that are being created or deleted** are not added, and do not count as failed. A known cluster stays in the kubeconfig until it is really gone, as deleting one can take long or fail. Until then, icekube logs errors once its API server stops responding.
- A cluster that is missing from the kubeconfig for longer than `removalGrace` counts as removed, and all of its objects are marked as deleted. Until then it is streamed as before. If icekube restarts in the meantime, the cluster is no longer streamed, and is only cleaned up once `staleTTL` has passed (never if that is `0s`).
- [Filters](#selecting-clusters) select which accounts are searched and which clusters are written. A ConfigMap holds up to 1 MiB, enough for roughly 400 to 500 clusters, or fewer if they have many tags.
- AKS clusters without Microsoft Entra ID authentication are skipped with a warning, unless the source sets [`localAccounts: true`](#aks-clusters-without-microsoft-entra-id).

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

### AKS clusters without Microsoft Entra ID

These clusters do not accept Azure identities, only the client certificate of their local account. To include them, opt in per source:

```yaml
discovery:
  aks:
    - tenantID: 00000000-0000-0000-0000-000000000001
      localAccounts: true # default: false
```

- **This gives icekube full access to those clusters.** On a cluster without Microsoft Entra ID, the user certificate has the same rights as the admin one, and Kubernetes RBAC cannot limit it to `list` and `watch`. A leaked certificate can only be revoked by rotating the certificates of the whole cluster (`az aks rotate-certs`). Prefer enabling Microsoft Entra ID where you can.
- The identity needs no other role than "Azure Kubernetes Service Cluster User", which discovery uses anyway.
- The certificate is not written to the kubeconfig. The streaming pods get it from Azure when they connect and keep it in memory, so they also need to reach `management.azure.com`. They get it again before it expires and when the cluster rejects it. After `az aks rotate-certs`, the next run of the discovery job also updates the CA.
- Clusters with Microsoft Entra ID always use tokens, never a certificate, even if access is denied. Clusters with neither Microsoft Entra ID nor local accounts are skipped.

EKS and GKE need no such option, as all of their clusters accept identities of their cloud.

### Using your own job

Any other job can write the kubeconfig instead, to the Secret or ConfigMap set in `kubeconfig`. Changes are picked up within about a minute, without a restart, and only affect the clusters whose entries changed. Such a job should keep the previous entries of whatever it could not read, use stable and unique context names, and not write short-lived tokens, since every change restarts the streams of that cluster. Restrict write access to it: a kubeconfig can make icekube run commands with its own cloud permissions.

---

## Authentication

Without a kubeconfig, icekube streams only the cluster it runs in, with the ServiceAccount of its pod. Every other cluster needs a login in its kubeconfig. `icekube token` provides that for EKS, GKE and AKS, and `icekube discover` uses it.

### Cloud credentials

For each cloud, icekube uses the first of these that exists. The choice is logged at startup, and also applies to the Iceberg catalog and storage (for AWS, see [below](#iceberg-catalog-and-storage)):

| | AWS | Google Cloud | Azure |
|---|---|---|---|
| 1. What the cloud set up for the pod | EKS Pod Identity, IRSA, `AWS_*` variables | GKE Workload Identity, `GOOGLE_APPLICATION_CREDENTIALS` | AKS Workload Identity, client secret or certificate in `AZURE_*` variables |
| 2. Token issued by Kubernetes | `AssumeRoleWithWebIdentity` | Workload Identity Federation | Federated credential |
| 3. SDK default | Role of the node | Service account of the node | Managed identity of the node |

Static AWS keys for the storage of the catalog, such as `AWS_ACCESS_KEY_ID` in `envFrom`, count as the first and are then used for EKS too. Set them as catalog properties instead if EKS needs another identity.

The chart mounts tokens for the ServiceAccount, each valid for one cloud only, and `cloudAuth` says who to become with them:

```yaml
cloudAuth:
  aws:
    roleARN: arn:aws:iam::111111111111:role/icekube # optional, see below
  gcp:
    workloadIdentityProvider: projects/123456789/locations/global/workloadIdentityPools/icekube/providers/cluster
    serviceAccount: icekube@example.iam.gserviceaccount.com # optional
  azure:
    clientID: 00000000-0000-0000-0000-000000000001
    tenantID: 00000000-0000-0000-0000-000000000002
```

Each cloud has to trust the OIDC issuer of the cluster that icekube runs in (`kubectl get --raw /.well-known/openid-configuration`), which it must be able to reach, or whose keys you upload where the cloud supports that:

| | Trust to set up | Subject | Audience |
|---|---|---|---|
| AWS | IAM OIDC provider, and a role that allows `sts:AssumeRoleWithWebIdentity` | `system:serviceaccount:<namespace>:<name>` | `sts.amazonaws.com` |
| Google Cloud | Workload identity pool with an OIDC provider | `system:serviceaccount:<namespace>:<name>` | The default of the provider |
| Azure | Federated credential on an application or user-assigned identity | `system:serviceaccount:<namespace>:<name>` | `api://AzureADTokenExchange` |

Always restrict the subject. Otherwise, every ServiceAccount of the cluster can use the role.

#### Logging in to EKS clusters

icekube logs in to a cluster with the roles that found it. Each `discovery.eks` entry can name another identity for that, which needs an [access entry](https://docs.aws.amazon.com/eks/latest/userguide/access-entries.html) in the clusters:

```yaml
eks:
  - roleARN: arn:aws:iam::111111111111:role/icekube-discover
    accountRole: icekube-discover
    loginRoleARN: arn:aws:iam::111111111111:role/icekube # one role for all clusters
  - roleARN: arn:aws-cn:iam::222222222222:role/icekube-discover
    accountRole: icekube-discover
    loginRole: icekube # or a role in the account of each cluster
```

`loginRoleARN` is assumed by the identity of the pod, and `loginRole` from `roleARN` like `accountRole`.

The identity of the pod is preferred, but cannot assume roles of another AWS partition. For those, such as the China entry above with `cloudAuth.aws.roleARN` in the commercial partition, icekube assumes the first role directly with the token of Kubernetes. That role has to trust the OIDC issuer, `externalID` cannot be used, and the chart needs `cloudAuth.enabled`.

For several organizations:

- **AWS**: without `cloudAuth.aws.roleARN`, the `roleARN` of each source is assumed directly with the token, so each organization trusts the OIDC issuer. With it, or with a native identity, that role assumes the others, so each organization trusts the role. `externalID` only works with the latter.
- **Google Cloud**: grant each organization's roles to the same identity, or use `impersonateServiceAccount`.
- **Azure**: use one multi-tenant application, or set `clientID` for each source. A client secret or certificate in `AZURE_*` variables only works for its own tenant, so other tenants need a `clientID`.

#### Azure China and Government

Set `cloud` to `china` or `government` on the `discovery.aks` entries of those clouds:

```yaml
aks:
  - tenantID: 00000000-0000-0000-0000-000000000004
    cloud: china
    clientID: 00000000-0000-0000-0000-000000000005
```

The clouds share no identities, so unless the pod's own identity is in that cloud (according to `AZURE_AUTHORITY_HOST`), the entry needs a `clientID` of an application registered there. Its federated credential trusts the cluster that icekube runs in, with the audience `api://AzureADTokenExchangeChina` or `api://AzureADTokenExchangeUSGov`. The chart mounts those tokens with `cloudAuth.enabled`.

This is about finding and logging in to clusters. The catalog and storage use one identity; if that is in one of these clouds but not set up by AKS, set `AZURE_AUTHORITY_HOST` with `env`.

#### Iceberg catalog and storage

The catalog and storage use the same credentials, also in another cloud than the one icekube runs in. With tokens issued by Kubernetes, that takes:

| Storage | Chart values |
|---|---|
| S3 | `cloudAuth.aws.roleARN`, and the region of the bucket as `s3.region` |
| Cloud Storage | `cloudAuth.gcp.workloadIdentityProvider` |
| Azure Data Lake Storage | `cloudAuth.azure.clientID` and `tenantID` |

**`cloudAuth.aws.roleARN` is required for S3 and SigV4.** Without it, the token is only used to assume the roles of `discovery` sources and clusters, and the catalog and storage fall back to the default credentials of the AWS SDK. For example, to write to S3 from GKE or AKS:

```yaml
cloudAuth:
  aws:
    roleARN: arn:aws:iam::111111111111:role/icekube
config:
  catalog:
    properties:
      s3.region: us-east-1
```

REST catalogs that expect AWS Signature Version 4, such as AWS Glue and S3 Tables, need these catalog properties:

```yaml
type: rest
uri: https://glue.us-east-1.amazonaws.com/iceberg # S3 Tables: https://s3tables.us-east-1.amazonaws.com/iceberg
warehouse: "111111111111" # S3 Tables: the ARN of the table bucket
rest.sigv4-enabled: "true"
rest.signing-name: glue # S3 Tables: s3tables
rest.signing-region: us-east-1
```

Requests are signed with `s3.access-key-id` and `s3.secret-access-key` if the catalog properties have them, and else with the credentials above.

For other REST catalogs, set the `token` or `credential` property. icekube does not exchange its Kubernetes token for either.

### Logins in a kubeconfig

The image does not contain the exec plugins of the cloud providers. Use `icekube token` instead:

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
        # args: [token, aks] # optional: --tenant-id, --client-id, --server-id
        # args: [token, aks, --local-account, --resource-id, /subscriptions/...] # without Microsoft Entra ID
```

With `provideClusterInfo: true`, `--cluster`, `--region`, `--server-id` and `--resource-id` default to the metadata in the extension described above, so clusters with the same identity can share a user.

icekube recognizes this command and gets the token or certificate itself instead of starting a process, unless `env` is set. The same kubeconfig works with `kubectl` if `icekube` is installed. The identity needs permission to `list` and `watch` the configured resources in each cluster.

Other exec plugins can be copied into a shared volume by `initContainers`.

---

## Table ownership

Start with fresh resource tables. Each table records its Kubernetes group, version and resource in `icekube.gvr` (for example, `v1/pods` or `apps/v1/deployments`). Ingestion, cleanup and compaction reject tables with missing or mismatched identities. Use a new table name when changing the resource, API version, write mode or partition layout. Replacing a table under the same name interrupts operations bound to its original UUID. Tables created after the compaction plan is validated wait for the next run.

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

`--close-grace` (default `1h`) and `--max-attempts` (default `5`) set when a day is closed for its [daily snapshot](#daily-snapshots), and how often a commit is tried if others conflict with it.

In Helm, enable the built-in CronJob via `compactor.enabled: true` in `values.yaml`. A run is stopped after `compactor.activeDeadlineSeconds` (default 6 hours), since one that hangs would block all later ones. Finished tables and clusters are kept, and the next run continues with the rest; raise the limit if your runs take longer.

Compaction sorts rows by namespace, name and UID, which places similar objects next to each other so that they compress better. Filters on `metadata.namespace` and `metadata.name` can also skip more of a large file.

### File Sizes and Table Properties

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

- New resource tables default to `write.metadata.metrics.default=none` with explicit stats enabled on system and metadata columns (`__cluster`, `__uid`, `__rv`, `__op`, `__synthetic`, `__ts`, `metadata.namespace`, `metadata.name`, `metadata.creationTimestamp`) to avoid computing bounds on hundreds of nested `spec`/`status` leaf columns. Override via `tableProperties` if you need stats on additional columns.
- Properties are updated when a stream starts and before each compaction. One that is removed from the configuration is removed from the tables as well. Properties that icekube did not set are left alone.
- `icekube compact` rewrites a partition once it has `--min-files` files smaller than 75% of the target size. After raising the target size, existing files are therefore merged, but after lowering it, larger files are not split.
- Files written by streams are limited by `flushInterval` and `maxBatchBytes`, and usually much smaller.

### Daily snapshots

For `append` tables partitioned by day, each run writes a `SNAPSHOT` row for every live object at `00:00:00` UTC of each new day, into the table itself. This means:

- The state at any time can be read from that day's partition alone.
- `--retention` drops whole days instead of rewriting files. A cluster's day is only dropped once a later day has its snapshot.
- Resyncs and the `_current` view skip the days before the latest snapshots.

Filter on `__op != 'SNAPSHOT'` when counting or listing changes. In `_current`, an object that has not changed since the last snapshot shows `__op = 'SNAPSHOT'` and midnight as its `__ts`.

Daily snapshot generation keeps one ordering key per UID and streams the payloads in a second pass. It sorts batches in runs targeting 32 MiB. Total memory also includes the UID index, decoded batches and Parquet buffers.

Run the compactor at least daily, and later than 01:00 UTC: a day is closed one hour after it ends (`--close-grace`). Missed days are made up for by the next run. Until then history is kept longer and queries read more of it, but results stay correct. Only one compactor should run at a time.

With `dailySnapshot: false`, `--retention` removes superseded and deleted rows individually and keeps the latest row of every live object.

---

## Sharding & High Availability

- **`statefulset` mode (default)**: Deploy as a `StatefulSet`. Each pod detects its 0-based ordinal from `SHARD_ORDINAL` or the numeric suffix of `POD_NAME` and claims clusters via SHA-256 Rendezvous Hashing.
- **`lease` mode**: Deploy as a standard `Deployment`. Workers without a `leaseGroup` discover only ungrouped Leases. Each named group has its own Lease names and selector. Pods wait for a successful peer list and Lease renewal before claiming clusters. If they cannot confirm both within a Lease duration, they cancel their workers. Pods maintain heartbeats in Kubernetes `coordination.k8s.io/v1` `Lease` objects and automatically rebalance clusters on scale-up, scale-down, or pod failure.

---

## Observability

Served on `metricsAddr` (default `:9090`):
- `GET /healthz` — process liveness check (`200 ok`).
- `GET /readyz` — returns `200` after reconciliation if the shard is idle or has at least one open watch. Otherwise it returns `503`. Use stream error metrics to detect partial outages.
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

The integration test requires Docker and kind. It creates and deletes a ConfigMap and checks both table modes before and after compaction against an isolated Iceberg REST catalog. Use a disposable cluster with a separate kubeconfig.

```bash
export ICEKUBE_KIND_CONFIG="$(mktemp -d)/kind.yaml"
kind create cluster --name icekube-test --kubeconfig "$ICEKUBE_KIND_CONFIG" --wait 120s
bash integration/run.sh
kind delete cluster --name icekube-test --kubeconfig "$ICEKUBE_KIND_CONFIG"
```

---

## License

MIT — see [LICENSE](LICENSE).

For deep architectural details—including OpenAPI → Iceberg type mapping, Protobuf wire decoding, `410 Gone` diff resyncs, V2 Equality Deletes, and daily snapshot semantics—see [DESIGN.md](DESIGN.md).
