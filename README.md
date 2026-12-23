# Kiba

[![CI](https://github.com/rvcas/kiba/actions/workflows/ci.yml/badge.svg)](https://github.com/rvcas/kiba/actions/workflows/ci.yml)

> **Ultra-fast, schema-less, data-oriented OLAP database for observability.**

Kiba is a purpose-built analytical database for high-cardinality, high-throughput observability data (logs, traces, events, metrics). Its core storage and execution engine is written in **Odin** with zero third-party dependencies, built around data-oriented design (DoD), Struct-of-Arrays (SoA) memory layouts, SIMD-friendly columnar execution, and a custom native segment format.

## Design Principles

- **Schema-less payloads, strongly typed envelope**: Core observability fields (`timestamp_ns`, `shard_key`, `kind`, `severity`, `trace_id`, `span_id`) are first-class, fixed-width typed columns. Arbitrary event attributes and payloads are schema-less—dynamically shredded, dictionary/type-specialized, and promoted to hot columnar blocks without upfront schema migrations.
- **Data-Oriented Design (DoD)**: Contiguous SoA batches, explicit arena/slab allocators, cache-line awareness, branchless tight loops, and SIMD-ready kernels. No hidden allocations on the hot ingest or scan path.
- **Custom storage format (`.kseg`)**: Designed specifically for observability access patterns—time-ordered immutable segments with min/max zone maps, bloom/bitset filters, zero-copy `mmap`/direct I/O, and adaptive encoding—rather than forcing Parquet or general-purpose formats where they add overhead.
- **Novel, fast query language (no SQL tax)**: A composable, pipe-oriented dataflow query language compiled directly to vectorized physical operators—built for time-windowed filtering, high-cardinality grouping, percentiles, and trace/log correlation.
- **Minimal / zero dependencies**: The Odin core engine uses only Odin's `core:` library. The Go services layer (gateway, coordinator, Kubernetes operator) prioritizes the Go standard library and minimal dependencies.
- **Cloud-native & bare-metal ready**: First-class self-hosting on Kubernetes (via a dedicated K8s Operator and Helm chart) alongside clean, single-binary bare-metal deployments.

## Repository Layout

```text
kiba/
├── src/             # Core OLAP storage & query engine in Odin (zero external deps)
│   ├── main.odin
│   ├── batch/       # SoA Event_Batch & zero-alloc binary KV payload codec
│   ├── storage/     # .kseg v1 format, SIMD-BP256 codecs, trace/trigram SBBF blooms, dynamic shredder & reader
│   ├── query/       # Low-level granule-pruning scanner & dict-indexed group-by
│   ├── shard/       # Durable MANIFEST + WAL, hot SoA memtable, POSIX mmap segments, L0->L1 compaction & O(1) TTL
│   ├── kql/         # Zig-style #soa lexer/AST, KPLN v1 binary IR, IEEE-754 log sketch & parallel executor
│   ├── server/      # RW_Mutex KIBA v1 TCP shard server with auto-flush/compaction/TTL & graceful SIGTERM
│   └── bench/       # 1M-row .kseg, on-disk shard & KQL/KPLN benchmark harness
├── cmd/             # Go service entrypoints (`kiba-gateway` HTTP/OTLP edge + embedded Web UI + Prometheus `/metrics`)
├── ui/              # Vite+ (`vp`) + pnpm + React 19 + Base UI + uPlot + CodeMirror 6 observability UI -> `internal/ui/dist`
├── internal/
│   ├── shard/       # Deterministic 64-vbucket RF=N placement ring (Jump Consistent Hash)
│   ├── wire/        # KIBA v1 binary TCP client, KV encoder & sparse LogSketch merger
│   ├── otlp/        # Zero-dependency OpenTelemetry OTLP/HTTP Protobuf & JSON (`/v1/logs`, `/v1/traces`, `/v1/metrics`)
│   ├── metrics/     # Zero-dependency atomic counters & Prometheus text exposition (`GET /metrics`)
│   ├── ui/          # `//go:embed all:dist` SPA handler with strict 404s for `/v1/*` and missing assets
│   └── cluster/     # Distributed RF=N ingest, failover quorum reads, online rebalancing & drain
├── pkg/
│   └── kplan/       # Zero-dependency Go SDK builder for canonical KPLN v1 binary plans
├── deploy/
│   ├── docker/      # Multi-stage Dockerfiles (engine, gateway, operator) & 3-shard docker-compose.yaml
│   ├── helm/kiba/   # Production Helm chart (StatefulSet+Gateway, Operator, ServiceMonitor & Grafana dashboard)
│   └── operator/    # Zero-dependency Go Kubernetes Operator (`KibaCluster` v1alpha1 + autonomous rebalance/drain)
├── docs/
│   └── ARCHITECTURE.md
├── go.mod           # Go module (stdlib-only services & SDK layer)
├── ols.json         # Odin Language Server config
└── Justfile         # Task orchestration (no Makefiles)
```

## Quickstart

Requires [Odin](https://odin-lang.org/), [Go](https://go.dev/) (1.24+), [pnpm](https://pnpm.io/) (for `ui/`), and [Just](https://github.com/casey/just).

```bash
# List available recipes
just

# Build the Odin engine, Go gateway (with embedded Web UI), and Kubernetes operator
just build

# Run all unit tests (Odin engine, Go services/SDK, and K8s operator)
just test

# Run the live 3-shard Go gateway <-> Odin shard cluster integration test
just test-cluster

# Run the release-optimized 1M-row benchmarks (.kseg, durable shard, KQL/KPLN)
just bench
just bench-shard
just bench-kql

# Self-host on Kubernetes (Helm standalone or Operator mode + optional Prometheus/Grafana)
helm install kiba deploy/helm/kiba \
  --set monitoring.serviceMonitor.enabled=true \
  --set monitoring.grafanaDashboard.enabled=true
# Or with the KibaCluster Operator (auto-rebalances on scale-out/RF change and drains on scale-down):
helm install kiba-operator deploy/helm/kiba --set operator.enabled=true
kubectl apply -f deploy/operator/samples/kibacluster.yaml

# Or run a local 3-shard cluster via Docker Compose or bare metal
docker compose -f deploy/docker/docker-compose.yaml up --build
```

### Gateway Web UI & Admin Security

`kiba-gateway` embeds the Vite+ observability dashboard at `GET /` (built via `just ui-build` into `internal/ui/dist`):

- **`-ui-readonly`**: Hides destructive UI actions (Seed Demo, Flush, Compact, Rebalance) and blocks unauthenticated `POST /v1/admin/*` requests with `403 Forbidden`.
- **`-admin-token` / `KIBA_ADMIN_TOKEN`**: Requires `Authorization: Bearer <token>` on `POST /v1/admin/{flush,compact,rebalance,drain}` (verified in constant time).
- **`-admin-addr`**: Exposes `/v1/admin/*` on a dedicated private listener and disables admin routes on the public `-addr` listener.
- **`POST /v1/admin/drain`**: Accepts `{"target_shards": N}` to copy, verify digests, and prune departing shards `[N..current)` for zero-data-loss scale-down (used automatically by `kiba-operator`).

Shards persist active `.kseg` segment membership in an atomic `MANIFEST` file (`fsync` temp + rename + directory `fsync`) so crashed flushes, compactions, and prunes recover cleanly with orphan cleanup on restart.

## Architecture

See [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) for the deep dive into Kiba's memory layout, `.kseg` segment format, sharding model, query language direction, Go services layer, and Kubernetes operator roadmap.

## License

Licensed under the [Apache License, Version 2.0](LICENSE).
