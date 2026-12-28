# Table Schema & Querying

Every resource table injects six `_icekube_`-prefixed metadata columns alongside the full nested Kubernetes object fields (`apiVersion`, `kind`, `metadata`, `spec`, `status`, ...):

| Column | Type | Description |
|---|---|---|
| `_icekube_cluster` | `string` | Kubeconfig context name (partition key). |
| `_icekube_uid` | `string` | Kubernetes `metadata.uid`. |
| `_icekube_rv` | `int64` | Numeric `metadata.resourceVersion` with an offset after a restore. From the first opaque version onwards, the stream uses `0` and orders by monotonic `_icekube_ts`. Zero sorts ahead of numeric history. |
| `_icekube_op` | `string` | `ADDED`, `MODIFIED` or `DELETED` for changes, or `SNAPSHOT` for the state of a live object at the start of a day (see [Daily snapshots](operations.md#daily-snapshots)). |
| `_icekube_synthetic` | `boolean` | `true` for `SNAPSHOT` rows and for changes inferred by a resync, cluster removal or `staleTTL`. |
| `_icekube_ts` | `timestamptz` | UTC ingestion timestamp, or midnight for `SNAPSHOT` rows. |

Subtrees marked `x-kubernetes-preserve-unknown-fields` are stored as JSON strings. When the flag applies to the root, `_icekube_raw` contains the complete JSON object alongside the declared columns.

## Query Examples (DuckDB / Trino / Spark)

**Current state of all Pods (`append` mode via auto-created view):**
```sql
SELECT _icekube_cluster, metadata.namespace, metadata.name, status.phase
FROM k8s.core_pods_current;
```

**Current state without a view (`QUALIFY`):**
```sql
SELECT _icekube_cluster, metadata.namespace, metadata.name, status.phase
FROM k8s.core_pods
QUALIFY row_number() OVER (
  PARTITION BY _icekube_cluster, _icekube_uid
  ORDER BY CASE WHEN _icekube_rv = 0 THEN 1 ELSE 0 END DESC, _icekube_rv DESC, _icekube_ts DESC,
           CASE _icekube_op WHEN 'DELETED' THEN 2 WHEN 'SNAPSHOT' THEN 0 ELSE 1 END DESC
) = 1
AND _icekube_op != 'DELETED';
```

**State at a point in time (DuckDB syntax; reads a single day, see [Daily snapshots](operations.md#daily-snapshots)):**
```sql
SELECT _icekube_cluster, metadata.namespace, metadata.name, status.phase
FROM k8s.core_pods
WHERE _icekube_ts >= TIMESTAMPTZ '2026-12-20 00:00:00+00' -- start of that day
  AND _icekube_ts <= TIMESTAMPTZ '2026-12-20 15:30:00+00'
QUALIFY row_number() OVER (
  PARTITION BY _icekube_cluster, _icekube_uid
  ORDER BY CASE WHEN _icekube_rv = 0 THEN 1 ELSE 0 END DESC, _icekube_rv DESC, _icekube_ts DESC,
           CASE _icekube_op WHEN 'DELETED' THEN 2 WHEN 'SNAPSHOT' THEN 0 ELSE 1 END DESC
) = 1
AND _icekube_op != 'DELETED';
```

**Direct current state (`upsert` mode):**
```sql
SELECT _icekube_cluster, metadata.namespace, metadata.name, spec.replicas, status.readyReplicas
FROM k8s.apps_deployments;
```

**Cluster inventory & operational errors:**
```sql
-- Latest probe per cluster (Kubernetes version, discovered APIs, kubeconfig NamedCluster)
SELECT _icekube_cluster, version.gitVersion, version.platform, _icekube_ts
FROM k8s.icekube_clusters
QUALIFY row_number() OVER (PARTITION BY _icekube_cluster ORDER BY _icekube_ts DESC) = 1;

-- Recent probe/stream errors (timeouts, 403 RBAC, 429 rate limits, etc.)
SELECT _icekube_ts, _icekube_cluster, resource, phase, reason, httpStatus, message
FROM k8s.icekube_errors
ORDER BY _icekube_ts DESC
LIMIT 50;
```
