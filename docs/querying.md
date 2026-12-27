# Table Schema & Querying

Every resource table injects six `__`-prefixed metadata columns alongside the full nested Kubernetes object fields (`apiVersion`, `kind`, `metadata`, `spec`, `status`, ...):

| Column | Type | Description |
|---|---|---|
| `__cluster` | `string` | Kubeconfig context name (partition key). |
| `__uid` | `string` | Kubernetes `metadata.uid`. |
| `__rv` | `int64` | Numeric `metadata.resourceVersion` with an offset after a restore. From the first opaque version onwards, the stream uses `0` and orders by monotonic `__ts`. Zero sorts ahead of numeric history. |
| `__op` | `string` | `ADDED`, `MODIFIED` or `DELETED` for changes, or `SNAPSHOT` for the state of a live object at the start of a day (see [Daily snapshots](operations.md#daily-snapshots)). |
| `__synthetic` | `boolean` | `true` for `SNAPSHOT` rows and for changes inferred by a resync, cluster removal or `staleTTL`. |
| `__ts` | `timestamptz` | UTC ingestion timestamp, or midnight for `SNAPSHOT` rows. |

Subtrees marked `x-kubernetes-preserve-unknown-fields` are stored as JSON strings. When the flag applies to the root, `__raw` contains the complete JSON object alongside the declared columns.

## Query Examples (DuckDB / Trino / Spark)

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

**State at a point in time (DuckDB syntax; reads a single day, see [Daily snapshots](operations.md#daily-snapshots)):**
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
