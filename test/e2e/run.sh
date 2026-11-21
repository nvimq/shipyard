#!/usr/bin/env bash
# End-to-end test on kind:
#   1. install shipyard (its own Helm chart) plus PostgreSQL and Prometheus;
#   2. deploy the sample chart, version 1.0.0           -> must succeed;
#   3. deploy version 1.1.0-faulty (50% HTTP 500s)      -> gate fails, Helm rollback;
#   4. assert the release runs 1.0.0 again and print `helm history`.
# The cluster is deleted at the end unless KEEP_CLUSTER=1.
set -euo pipefail

CLUSTER=${CLUSTER:-shipyard-e2e}
ROOT=$(cd "$(dirname "$0")/../.." && pwd)
WORK="$ROOT/test/e2e/.work"
CTX="kind-$CLUSTER"
PORT=${PORT:-18080}
mkdir -p "$WORK"

log() { printf '\n\033[1m==> %s\033[0m\n' "$*"; }
k() { kubectl --context "$CTX" "$@"; }

cleanup() {
  [[ -n "${PF_PID:-}" ]] && kill "$PF_PID" 2>/dev/null || true
  if [[ "${KEEP_CLUSTER:-0}" != 1 ]]; then
    log "deleting kind cluster $CLUSTER"
    kind delete cluster --name "$CLUSTER"
  fi
}
trap cleanup EXIT

log "creating kind cluster $CLUSTER"
kind get clusters | grep -qx "$CLUSTER" || kind create cluster --name "$CLUSTER" --wait 120s

log "building images"
# Single-platform images without attestation manifests: `kind load` cannot
# import multi-platform indexes from Docker Desktop's containerd store.
docker build -q --provenance=false -t shipyard:e2e "$ROOT"
docker build -q --provenance=false -t hello:dev -f "$ROOT/examples/hello/Dockerfile" "$ROOT"
kind load docker-image --name "$CLUSTER" shipyard:e2e hello:dev
# Third-party images: save one platform to an archive and load it, instead of
# letting the node pull from Docker Hub (slow, rate limited).
ARCH=$(docker version --format '{{.Server.Arch}}')
for img in postgres:17-alpine prom/prometheus:v3.5.0; do
  docker image inspect "$img" >/dev/null 2>&1 || docker pull -q --platform "linux/$ARCH" "$img"
  archive="$WORK/$(tr '/:' '__' <<<"$img").tar"
  docker save --platform "linux/$ARCH" "$img" -o "$archive"
  kind load image-archive --name "$CLUSTER" "$archive"
done

log "installing PostgreSQL and Prometheus"
k apply -f "$ROOT/test/e2e/infra.yaml"
k -n shipyard rollout status deploy/postgres --timeout 180s
k -n monitoring rollout status deploy/prometheus --timeout 180s

log "packaging the sample chart into a ConfigMap"
helm package "$ROOT/examples/charts/hello" -d "$WORK" >/dev/null
k -n shipyard create configmap sample-charts --from-file=hello.tgz="$WORK/hello-0.1.0.tgz" \
  --dry-run=client -o yaml | k apply -f -

log "installing shipyard with its Helm chart"
helm --kube-context "$CTX" upgrade --install shipyard "$ROOT/deploy/helm/shipyard" -n shipyard \
  -f "$ROOT/test/e2e/values.yaml" --wait --timeout 5m

log "building the CLI and port-forwarding the API"
go build -o "$WORK/shipyard" "$ROOT/cmd/shipyard"
k -n shipyard port-forward svc/shipyard "$PORT:80" >"$WORK/port-forward.log" 2>&1 &
PF_PID=$!
for _ in $(seq 1 30); do curl -fsS "http://localhost:$PORT/readyz" >/dev/null 2>&1 && break; sleep 1; done

export SHIPYARD_URL="http://localhost:$PORT" SHIPYARD_TOKEN=e2e-token
sy() { "$WORK/shipyard" "$@"; }

log "deploying hello 1.0.0 (expected: succeeded)"
sy deploy --service hello --env stage --version 1.0.0 --wait --timeout 6m

log "deploying hello 1.1.0-faulty (expected: gate fails, rolled back)"
set +e
sy deploy --service hello --env stage --version 1.1.0-faulty --wait --timeout 8m
code=$?
set -e
if [[ $code -ne 1 ]]; then
  echo "FAIL: expected exit code 1 for the faulty version, got $code" >&2
  exit 1
fi

log "verifying the result"
last=$(sy status --service hello --env stage --json | jq -r '.deployments[0]')
status=$(jq -r .status <<<"$last")
[[ "$status" == rolled_back ]] || { echo "FAIL: last deployment is $status, want rolled_back" >&2; exit 1; }
running=$(helm --kube-context "$CTX" -n hello-stage get values hello -o json | jq -r .version)
[[ "$running" == 1.0.0 ]] || { echo "FAIL: release runs $running, want 1.0.0" >&2; exit 1; }
k -n hello-stage rollout status deploy/hello --timeout 60s

log "helm history hello -n hello-stage"
helm --kube-context "$CTX" -n hello-stage history hello

log "shipyard status"
sy status --service hello --env stage

log "worker metrics"
k -n shipyard port-forward deploy/shipyard-worker 19091:9091 >/dev/null 2>&1 &
MPF=$!
sleep 2
curl -fsS http://localhost:19091/metrics | grep -E '^shipyard_(deployments_total|gate_results_total)' || true
kill $MPF 2>/dev/null || true

log "E2E PASSED"
