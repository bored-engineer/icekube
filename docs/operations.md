# Maintenance, Compaction & Observability

## Maintenance & Compaction

Managed Iceberg services (e.g., AWS S3 Tables, Snowflake Open Catalog) can run standard file compaction and snapshot expiration directly on `icekube` tables.

For self-hosted catalogs, `icekube` includes a conflict-free compactor subcommand that writes daily snapshots, sorts and merges small files per partition, drops old history while always preserving live state, and expires old Iceberg snapshots:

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

In Helm, enable the built-in CronJob via `compactor.enabled: true` in `values.yaml`. A run is stopped after `compactor.activeDeadlineSeconds` (default 6 hours), since one that hangs would block all later ones. Finished tables and partitions are kept, and the next run continues with the rest; raise the limit if your runs take longer.

Compaction sorts rows by cluster, namespace, name and UID, which places similar objects next to each other so that they compress better. Filters on `_icekube_cluster`, `metadata.namespace` and `metadata.name` can also skip more of a large file.

### Daily Snapshots

For `append` tables partitioned by day, each run writes a `SNAPSHOT` row for every live object at `00:00:00` UTC of each new day, into the table itself. This means:

- The state at any time can be read from that day's partition alone.
- `--retention` drops whole days instead of rewriting files. A cluster's day is only dropped once a later day has its snapshot.
- Resyncs and the `_current` view skip the days before the latest snapshots.

Filter on `_icekube_op != 'SNAPSHOT'` when counting or listing changes. In `_current`, an object that has not changed since the last snapshot shows `_icekube_op = 'SNAPSHOT'` and midnight as its `_icekube_ts`.

Daily snapshot generation keeps one ordering key per UID and streams the payloads in a second pass. It sorts batches in runs targeting 32 MiB. Total memory also includes the UID index, decoded batches and Parquet buffers.

Run the compactor at least daily, and later than 01:00 UTC: a day is closed one hour after it ends (`--close-grace`). Missed days are made up for by the next run. Until then history is kept longer and queries read more of it, but results stay correct. Only one compactor should run at a time.

With `dailySnapshot: false`, `--retention` removes superseded and deleted rows individually and keeps the latest row of every live object.

---

## Observability

Served on `metricsAddr` (default `:9090`):
- `GET /healthz` — process liveness check (`200 ok`).
- `GET /readyz` — returns `200` after reconciliation if the shard is idle or has at least one open watch. Otherwise it returns `503`. Use stream error metrics to detect partial outages.
- `GET /metrics` — Prometheus metrics from a dedicated registry with strictly bounded `O(resources)` cardinality (no `cluster`, `host`, or `url` labels):
  - **Go & Process**: `go_*`, `process_*`, `go_build_info`
  - **Kubernetes Client**: `rest_client_requests_total`, `rest_client_request_duration_seconds`, `rest_client_rate_limiter_duration_seconds`, `rest_client_request_retries_total`, `rest_client_exec_plugin_call_total`
  - **icekube**: `icekube_watch_events_total`, `icekube_resync_total`, `icekube_batch_flush_duration_seconds`, `icekube_batch_flush_rows_total`, `icekube_iceberg_commit_errors_total`, `icekube_stream_errors_total`, `icekube_synthetic_deletes_total`, `icekube_kubeconfig_reloads_total`, `icekube_active_clusters`, `icekube_active_streams`
