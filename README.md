# icekube

**icekube** is a stateless Go service that streams Kubernetes resources across multiple clusters into [Apache Iceberg](https://iceberg.apache.org/) tables using native `List`/`Watch` streams, Protobuf-first decoding, and full OpenAPI v3 object schemas.

## Key Features

- **Zero local state**: Per-cluster `resourceVersion` checkpoints and optimistic fencing are stored atomically in Iceberg Table Properties alongside each snapshot commit—no local database, PVC, or Informer cache required.
- **Full Kubernetes schemas**: Translates live Kubernetes OpenAPI v3 definitions directly into nested Iceberg/Parquet structs for both core resources and CRDs.
- **Zero-copy wire decoding**: Decodes Kubernetes Protobuf responses (`protowire`) and CRD JSON directly into Apache Arrow record batches with minimal allocations.
- **Two table modes**:
  - **`append` (default)**: Append-only CDC stream with an automatically created multi-dialect Iceberg View (`<table>_current`) for current-state queries.
  - **`upsert`**: Direct current-state tables using Iceberg V2 Merge-on-Read Equality Deletes and atomic resyncs.
- **Flexible catalog backends**: Supports Iceberg REST catalogs (Polaris, Lakekeeper, Nessie, AWS S3 Tables), AWS Glue, AWS DynamoDB, a serverless S3-only conditional-write catalog (`type: s3`), and SQLite.
- **Multi-cluster & dynamic discovery**: Streams from a hot-reloaded kubeconfig or discovers EKS, GKE, and AKS clusters across organizations, accounts, and tenants via `icekube discover`.
- **Scales to thousands of clusters**: Configurable `clusterBuckets` (`identity`, `bucket(N, _icekube_cluster)`, or unpartitioned), horizontal sharding (`statefulset` or `lease`), and a built-in concurrent compactor (`icekube compact`).
- **Built-in metadata tables**: Tracks cluster version/discovery/kubeconfig metadata in `icekube_clusters` and classified operational errors in `icekube_errors`.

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
  ghcr.io/bored-engineer/icekube:latest -config /etc/icekube/config.yaml
```

### 3. Deploy with Helm

```bash
helm install icekube oci://ghcr.io/bored-engineer/charts/icekube \
  -f values.yaml
```

Without a kubeconfig, the chart streams the cluster it is installed in (set `config.clusterName` if several installations share tables). To stream other clusters, set `kubeconfig.existingSecret` / `kubeconfig.existingConfigMap` or enable `discovery.enabled`—see [Cluster Discovery & Authentication](docs/discovery-and-auth.md) and [charts/icekube/values.yaml](charts/icekube/values.yaml).

---

## Documentation

| Guide | Topics |
|---|---|
| [Configuration](docs/configuration.md) | Catalog backends (`rest`, `glue`, `dynamodb`, `s3`, `sql`), resource options (`mode`, `clusterBuckets`, `partitionByDay`), tuning, table properties, sharding & HA |
| [Discovery & Authentication](docs/discovery-and-auth.md) | CEL `clusterFilter`, `icekube discover` (EKS/GKE/AKS), cloud workload identity, `icekube token` kubeconfig logins |
| [Table Schema & Querying](docs/querying.md) | System columns (`_icekube_cluster`, `_icekube_uid`, `_icekube_rv`, `_icekube_op`, `_icekube_synthetic`, `_icekube_ts`), `_current` views, DuckDB / Trino / Spark SQL examples |
| [Operations & Compaction](docs/operations.md) | `icekube compact`, daily snapshots, retention, snapshot/metadata expiration, `/healthz`, `/readyz`, Prometheus `/metrics` |
| [Design](docs/design.md) | Architecture, fencing, ordering semantics, and internal design notes |

---

## Development

```bash
go vet ./...
go test -race ./...
```

The integration test requires Docker and `kind`. It creates and deletes a ConfigMap and verifies both table modes before and after compaction against an isolated Iceberg REST catalog:

```bash
export ICEKUBE_KIND_CONFIG="$(mktemp -d)/kind.yaml"
kind create cluster --name icekube-test --kubeconfig "$ICEKUBE_KIND_CONFIG" --wait 120s
bash integration/run.sh
kind delete cluster --name icekube-test --kubeconfig "$ICEKUBE_KIND_CONFIG"
```

---

## License

MIT — see [LICENSE](LICENSE).
