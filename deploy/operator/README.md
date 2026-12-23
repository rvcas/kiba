# Kiba Kubernetes Operator

`kiba-operator` is a **zero-dependency** Kubernetes operator written in pure Go (standard library only, ~6 MB static distroless binary) that manages declarative `KibaCluster` custom resources (`apiVersion: kiba.dev/v1alpha1`).

## What It Reconciles

For each `KibaCluster` resource, the operator reconciles (with `ownerReferences` for automatic garbage collection on delete):

1. **Headless Service (`<name>-shards`)** — Provides deterministic shard DNS entries (`<name>-shard-<i>.<name>-shards.<ns>.svc.cluster.local:9100`).
2. **Odin Shard StatefulSet (`<name>-shard`)** — Runs `kiba-engine serve` with persistent `volumeClaimTemplates`, TCP probes, non-root security context, and node topology spread constraints.
3. **Go Gateway Deployment (`<name>-gateway`)** — Runs `kiba-gateway` automatically wired with `-shards <all headless shard DNS endpoints>` and `/healthz` probes. Scaling `spec.shards` automatically updates both the StatefulSet and the Gateway's shard topology.
4. **Gateway Service (`<name>-gateway`)** — Exposes the HTTP ingest/query edge (`ClusterIP`, `NodePort`, or `LoadBalancer`).
5. **Live `.status` Subresource** — Tracks `phase` (`Pending` / `Ready` / `Degraded`), `readyShards`, `readyGateways`, and `shardEndpoints` for `kubectl get kibaclusters`.

## Quickstart

Install via Helm in operator mode:

```bash
helm install kiba-operator deploy/helm/kiba --set operator.enabled=true
kubectl apply -f deploy/operator/samples/kibacluster.yaml
kubectl get kibaclusters -w
```

Or run locally against `kubectl proxy`:

```bash
kubectl apply -f deploy/operator/crds/kibacluster.kiba.dev.yaml
kubectl proxy --port=8001 &
just build-operator
./bin/kiba-operator -apiserver http://127.0.0.1:8001
```
