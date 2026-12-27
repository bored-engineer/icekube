#!/usr/bin/env bash
set -euo pipefail
: "${ICEKUBE_KIND_CONFIG:?point ICEKUBE_KIND_CONFIG at a disposable icekube kind kubeconfig}"
scratch=$(mktemp -d)
warehouse="$scratch/warehouse"
mkdir "$warehouse"
# Hadoop resolves the effective UID by name. Map the host UID so both
# the fixture and Go can create and clean up files in the same warehouse.
echo "iceberg:x:$(id -u):$(id -g):Iceberg:/tmp:/bin/sh" > "$scratch/passwd"
fixture=$(docker run -d --rm --user "$(id -u):$(id -g)" -p 127.0.0.1::8181 \
  -v "$scratch/passwd:/etc/passwd:ro" -v "$warehouse:$warehouse" -e "CATALOG_WAREHOUSE=file://$warehouse" \
  apache/iceberg-rest-fixture@sha256:e36baac08f8b084a25a2f9cd6b8cb723fb0c288f9eb441fea40a126de303ac17)
cleanup() {
  docker stop "$fixture" >/dev/null
  rm -rf -- "$scratch"
}
trap cleanup EXIT
export ICEKUBE_REST_URI="http://$(docker port "$fixture" 8181/tcp)"
curl --retry 10 --retry-delay 1 --retry-all-errors -fsS "$ICEKUBE_REST_URI/v1/config" >/dev/null || { docker logs "$fixture"; exit 1; }
go test -tags integration -count=1 -v ./integration
