# Kiba Kubernetes Operator

The Kiba Operator will provide a declarative, zero-friction self-hosting experience on Kubernetes while remaining completely optional for bare-metal deployments.

## Planned Custom Resource Definitions (CRDs)

- **`KibaCluster`**: Declares shard count, replication factor, retention windows, gateway replicas, and optional cold object-storage tiering (S3/GCS/MinIO).
- **`KibaShardSet`**: Manages StatefulSets with local NVMe PVCs, topology spread constraints, rolling upgrades, and zero-downtime shard rebalancing.

## Planned Capabilities

- Automated cluster bootstrap and shard topology discovery
- Safe rolling upgrades with WAL flush and drain coordination
- Automatic local-disk-to-object-storage cold tiering and retention enforcement
- Prometheus `/metrics` scraping and health/readiness probes out of the box
