#!/usr/bin/env bash
# End-to-end Kubernetes test for Kiba using kind (Kubernetes-in-Docker).
# Builds (or reuses) local engine/gateway/operator images, installs the Helm chart in
# Operator mode, reconciles a live 2-shard KibaCluster CR, verifies OTLP/KQL/Prometheus
# over real headless CoreDNS + PVCs, and tests live shard scaling (2 -> 3).
set -euo pipefail

CLUSTER_NAME="${KIND_CLUSTER_NAME:-kiba-e2e}"
NAMESPACE="${KIBA_NAMESPACE:-kiba-e2e}"
TAG="${KIBA_IMAGE_TAG:-e2e}"
SKIP_BUILD="${SKIP_BUILD:-0}"
KEEP_CLUSTER="${KEEP_CLUSTER:-0}"
LOCAL_PORT="${KIBA_LOCAL_PORT:-18080}"

ENGINE_IMG="ghcr.io/rvcas/kiba-engine:${TAG}"
GATEWAY_IMG="ghcr.io/rvcas/kiba-gateway:${TAG}"
OPERATOR_IMG="ghcr.io/rvcas/kiba-operator:${TAG}"

PF_PID=""

dump_debug() {
  echo "=== Kiba E2E Failure Diagnostics ===" >&2
  kubectl -n "$NAMESPACE" get all,pvc,kibacluster -o wide 2>/dev/null || true
  kubectl -n "$NAMESPACE" describe kibacluster e2e 2>/dev/null || true
  kubectl -n "$NAMESPACE" logs -l app.kubernetes.io/component=operator --tail=100 2>/dev/null || true
  kubectl -n "$NAMESPACE" logs -l app.kubernetes.io/component=gateway --tail=50 2>/dev/null || true
  kubectl -n "$NAMESPACE" logs -l app.kubernetes.io/component=shard --tail=50 2>/dev/null || true
}

cleanup() {
  local rc=$?
  if [ "$rc" -ne 0 ]; then
    dump_debug
  fi
  if [ -n "$PF_PID" ]; then
    kill "$PF_PID" 2>/dev/null || true
    wait "$PF_PID" 2>/dev/null || true
  fi
  if [ "$KEEP_CLUSTER" != "1" ]; then
    kind delete cluster --name "$CLUSTER_NAME" >/dev/null 2>&1 || true
  fi
  exit "$rc"
}
trap cleanup EXIT

for bin in docker kind kubectl helm curl jq; do
  if ! command -v "$bin" >/dev/null 2>&1; then
    echo "ERROR: required tool '$bin' not found on PATH" >&2
    exit 1
  fi
done

if [ "$SKIP_BUILD" != "1" ]; then
  echo "--> Building Kiba container images (tag=${TAG})..."
  docker build -f deploy/docker/Dockerfile.gateway  -t "$GATEWAY_IMG"  .
  docker build -f deploy/docker/Dockerfile.operator -t "$OPERATOR_IMG" .
  docker build -f deploy/docker/Dockerfile.engine   -t "$ENGINE_IMG"   .
fi

echo "--> Creating kind cluster '${CLUSTER_NAME}'..."
kind delete cluster --name "$CLUSTER_NAME" >/dev/null 2>&1 || true
kind create cluster --name "$CLUSTER_NAME" --wait 120s

echo "--> Loading images into kind cluster..."
kind load docker-image "$ENGINE_IMG" "$GATEWAY_IMG" "$OPERATOR_IMG" --name "$CLUSTER_NAME"

echo "--> Installing Helm chart in Operator mode (+ Grafana dashboard ConfigMap)..."
helm upgrade --install kiba-op deploy/helm/kiba \
  --namespace "$NAMESPACE" --create-namespace \
  --set operator.enabled=true \
  --set operator.image.tag="$TAG" \
  --set operator.image.pullPolicy=Never \
  --set operator.resyncInterval=3s \
  --set monitoring.grafanaDashboard.enabled=true \
  --wait --timeout 120s

echo "--> Verifying Grafana dashboard ConfigMap JSON is valid..."
kubectl -n "$NAMESPACE" get configmap kiba-op-grafana-dashboard -o jsonpath='{.data.kiba-overview\.json}' | jq -e '.title == "Kiba Observability OLAP Overview" and (.panels | length) >= 7' >/dev/null

echo "--> Applying 2-shard HA (RF=2) KibaCluster CR..."
cat <<EOF | kubectl -n "$NAMESPACE" apply -f -
apiVersion: kiba.dev/v1alpha1
kind: KibaCluster
metadata:
  name: e2e
spec:
  shards: 2
  replicationFactor: 2
  engine:
    image: ${ENGINE_IMG}
    imagePullPolicy: Never
    syncMode: flush
    flushInterval: "30s"
    compactThreshold: 4
    storageSize: 1Gi
    cpuRequest: "100m"
    memoryRequest: 128Mi
    memoryLimit: 512Mi
  gateway:
    image: ${GATEWAY_IMG}
    imagePullPolicy: Never
    replicas: 1
    serviceType: ClusterIP
    port: 8080
EOF

wait_cluster_ready() {
  local want_shards="$1"
  local want_gw="$2"
  echo "--> Waiting for KibaCluster/e2e Phase=Ready (shards=${want_shards}, gateways=${want_gw})..."
  for i in $(seq 1 60); do
    phase=$(kubectl -n "$NAMESPACE" get kibacluster e2e -o jsonpath='{.status.phase}' 2>/dev/null || true)
    r_shards=$(kubectl -n "$NAMESPACE" get kibacluster e2e -o jsonpath='{.status.readyShards}' 2>/dev/null || true)
    r_gw=$(kubectl -n "$NAMESPACE" get kibacluster e2e -o jsonpath='{.status.readyGateways}' 2>/dev/null || true)
    if [ "$phase" = "Ready" ] && [ "$r_shards" = "$want_shards" ] && [ "$r_gw" = "$want_gw" ]; then
      echo "    KibaCluster/e2e Ready! (shards=${r_shards}/${want_shards}, gateways=${r_gw}/${want_gw})"
      return 0
    fi
    sleep 2
  done
  echo "ERROR: KibaCluster/e2e did not become Ready in time (phase=${phase:-none} shards=${r_shards:-0} gw=${r_gw:-0})" >&2
  return 1
}

start_port_forward() {
  if [ -n "$PF_PID" ]; then
    kill "$PF_PID" 2>/dev/null || true
    wait "$PF_PID" 2>/dev/null || true
    PF_PID=""
  fi
  kubectl -n "$NAMESPACE" port-forward svc/e2e-gateway "${LOCAL_PORT}:8080" >/tmp/kiba-pf.log 2>&1 &
  PF_PID=$!
  for i in $(seq 1 20); do
    if curl -fsS "http://127.0.0.1:${LOCAL_PORT}/livez" >/dev/null 2>&1; then
      return 0
    fi
    sleep 0.5
  done
  echo "ERROR: port-forward to svc/e2e-gateway failed" >&2
  cat /tmp/kiba-pf.log >&2 || true
  return 1
}

wait_cluster_ready 2 1
kubectl -n "$NAMESPACE" get pods,pvc,kibacluster

start_port_forward

echo "--> Verifying GET /healthz reports 2 healthy Odin shards over headless CoreDNS..."
health=$(curl -fsS "http://127.0.0.1:${LOCAL_PORT}/healthz")
echo "$health" | jq -e '.status == "ok" and (.shards | length) == 2 and ([.shards[].healthy] | all)' >/dev/null

echo "--> Verifying embedded Web UI (GET /) and 64-vbucket ring API (GET /v1/ui/status)..."
curl -fsS "http://127.0.0.1:${LOCAL_PORT}/" | grep -q '<div id="root"></div>'
uistatus=$(curl -fsS "http://127.0.0.1:${LOCAL_PORT}/v1/ui/status")
echo "$uistatus" | jq -e '.status == "ok" and .replication_factor == 2 and (.ring | length) == 64' >/dev/null

echo "--> Ingesting OTLP/HTTP JSON logs (/v1/logs) and traces (/v1/traces)..."
curl -fsS -X POST "http://127.0.0.1:${LOCAL_PORT}/v1/logs" \
  -H "Content-Type: application/json" \
  -d '{
    "resourceLogs": [{
      "resource": {
        "attributes": [
          {"key": "service.name", "value": {"stringValue": "checkout"}},
          {"key": "region", "value": {"stringValue": "us-east-1"}}
        ]
      },
      "scopeLogs": [{
        "logRecords": [
          {
            "timeUnixNano": "1735000001000000000",
            "severityNumber": 17,
            "body": {"stringValue": "payment gateway timeout"},
            "attributes": [{"key": "http.status", "value": {"intValue": "502"}}],
            "traceId": "0102030405060708090a0b0c0d0e0f10"
          },
          {
            "timeUnixNano": "1735000002000000000",
            "severityNumber": 9,
            "body": {"stringValue": "order completed"},
            "attributes": [{"key": "http.status", "value": {"intValue": "200"}}]
          }
        ]
      }]
    }]
  }' >/dev/null

curl -fsS -X POST "http://127.0.0.1:${LOCAL_PORT}/v1/traces" \
  -H "Content-Type: application/json" \
  -d '{
    "resourceSpans": [{
      "resource": {
        "attributes": [{"key": "service.name", "value": {"stringValue": "checkout"}}]
      },
      "scopeSpans": [{
        "spans": [{
          "traceId": "0102030405060708090a0b0c0d0e0f10",
          "spanId": "1122334455667788",
          "name": "POST /checkout",
          "kind": 2,
          "startTimeUnixNano": "1735000003000000000",
          "endTimeUnixNano": "1735000003350000000",
          "attributes": [{"key": "http.status", "value": {"intValue": 503}}],
          "status": {"code": 2, "message": "upstream failure"}
        }]
      }]
    }]
  }' >/dev/null

curl -fsS -X POST "http://127.0.0.1:${LOCAL_PORT}/v1/metrics" \
  -H "Content-Type: application/json" \
  -d '{
    "resourceMetrics": [{
      "resource": {
        "attributes": [{"key": "service.name", "value": {"stringValue": "checkout"}}]
      },
      "scopeMetrics": [{
        "metrics": [{
          "name": "http.server.duration",
          "unit": "ms",
          "histogram": {
            "dataPoints": [{
              "timeUnixNano": "1735000004000000000",
              "count": "2",
              "sum": 500.0,
              "min": 200.0,
              "max": 300.0
            }]
          }
        }]
      }]
    }]
  }' >/dev/null

echo "--> Flushing memtables to immutable .kseg segments on persistent PVCs..."
curl -fsS -X POST "http://127.0.0.1:${LOCAL_PORT}/v1/admin/flush" >/dev/null

echo "--> Running distributed KQL queries (trigram ~= logs, traces, and OTLP metrics) across 2 shards..."
qres=$(curl -fsS -X POST "http://127.0.0.1:${LOCAL_PORT}/v1/query" \
  -H "Content-Type: application/json" \
  -d '{"dsl": "@all | service == \"checkout\" && sev >= error | by(service) -> count(), avg(latency_ms)", "now_ns": 1735000100000000000}')
echo "    Query response: $qres"
echo "$qres" | jq -e '.matched_rows == 2 and .shards_queried == 2 and .agg_rows[0].group_keys[0] == "checkout"' >/dev/null

qtri=$(curl -fsS -X POST "http://127.0.0.1:${LOCAL_PORT}/v1/query" \
  -H "Content-Type: application/json" \
  -d '{"dsl": "@all | body ~= \"gateway timeout\" | take(5)", "now_ns": 1735000100000000000}')
echo "$qtri" | jq -e '.matched_rows == 1 and (.rows | length) == 1' >/dev/null

qmet=$(curl -fsS -X POST "http://127.0.0.1:${LOCAL_PORT}/v1/query" \
  -H "Content-Type: application/json" \
  -d '{"dsl": "@all | kind == metric && metric.name == \"http.server.duration\" | by(service) -> avg(value)", "now_ns": 1735000100000000000}')
echo "$qmet" | jq -e '.matched_rows == 1 and .agg_rows[0].values[0] == 250' >/dev/null

echo "--> Scraping Prometheus GET /metrics..."
metrics=$(curl -fsS "http://127.0.0.1:${LOCAL_PORT}/metrics")
grep -q 'kiba_gateway_ingest_events_total{protocol="otlp_logs"} 2' <<<"$metrics"
grep -q 'kiba_gateway_ingest_events_total{protocol="otlp_traces"} 1' <<<"$metrics"
grep -q 'kiba_gateway_ingest_events_total{protocol="otlp_metrics"} 1' <<<"$metrics"
grep -q 'kiba_gateway_queries_total{type="dsl"} 3' <<<"$metrics"
shard_up_count=$(grep -c '^kiba_shard_up{.*"} 1$' <<<"$metrics")
if [ "$shard_up_count" -ne 2 ]; then
  echo "ERROR: expected 2 kiba_shard_up==1 metrics, got ${shard_up_count}" >&2
  exit 1
fi

echo "--> Scaling KibaCluster/e2e shards: 2 -> 3 (testing autonomous operator rebalancing)..."
kubectl -n "$NAMESPACE" patch kibacluster e2e --type=merge -p '{"spec":{"shards":3}}'
for i in $(seq 1 30); do
  sts_rep=$(kubectl -n "$NAMESPACE" get statefulset e2e-shard -o jsonpath='{.spec.replicas}' 2>/dev/null || true)
  gw_args=$(kubectl -n "$NAMESPACE" get deployment e2e-gateway -o jsonpath='{.spec.template.spec.containers[0].args}' 2>/dev/null || true)
  if [ "$sts_rep" = "3" ] && grep -q "e2e-shard-2" <<<"$gw_args"; then
    break
  fi
  sleep 1
done
kubectl -n "$NAMESPACE" rollout status statefulset/e2e-shard --timeout=120s
kubectl -n "$NAMESPACE" rollout status deployment/e2e-gateway --timeout=120s

echo "--> Waiting for kiba-operator to autonomously rebalance 2 -> 3 shards (NO manual rebalance call)..."
rebalanced="false"
for i in $(seq 1 40); do
  phase=$(kubectl -n "$NAMESPACE" get kibacluster e2e -o jsonpath='{.status.phase}' 2>/dev/null || true)
  reb_shards=$(kubectl -n "$NAMESPACE" get kibacluster e2e -o jsonpath='{.status.rebalancedShards}' 2>/dev/null || true)
  reb_time=$(kubectl -n "$NAMESPACE" get kibacluster e2e -o jsonpath='{.status.lastRebalanceTime}' 2>/dev/null || true)
  reb_summary=$(kubectl -n "$NAMESPACE" get kibacluster e2e -o jsonpath='{.status.lastRebalanceSummary}' 2>/dev/null || true)
  if [ "$phase" = "Ready" ] && [ "$reb_shards" = "3" ] && [ -n "$reb_time" ] && [ -n "$reb_summary" ]; then
    echo "    Autonomous rebalance completed at ${reb_time}: ${reb_summary}"
    rebalanced="true"
    break
  fi
  sleep 2
done
if [ "$rebalanced" != "true" ]; then
  echo "ERROR: kiba-operator did not autonomously rebalance KibaCluster/e2e to 3 shards in time" >&2
  exit 1
fi
kubectl -n "$NAMESPACE" get kibacluster e2e

start_port_forward

echo "--> Verifying 3-shard RF=2 health and exact query count (zero double-counting) after autonomous rebalance..."
health3=$(curl -fsS "http://127.0.0.1:${LOCAL_PORT}/healthz")
echo "$health3" | jq -e '.status == "ok" and .replication_factor == 2 and (.shards | length) == 3 and ([.shards[].healthy] | all)' >/dev/null

qres3=$(curl -fsS -X POST "http://127.0.0.1:${LOCAL_PORT}/v1/query" \
  -H "Content-Type: application/json" \
  -d '{"dsl": "@all | service == \"checkout\" && sev >= error", "now_ns": 1735000100000000000}')
echo "$qres3" | jq -e '.matched_rows == 2 and .shards_queried == 3' >/dev/null

echo "=== Kiba kind E2E PASSED (Operator + Helm + Grafana + OTLP + KQL + Prometheus + RF=2 + Autonomous 2->3 Rebalance) ==="
