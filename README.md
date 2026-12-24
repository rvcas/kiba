# Kiba

[![CI](https://github.com/rvcas/kiba/actions/workflows/ci.yml/badge.svg)](https://github.com/rvcas/kiba/actions/workflows/ci.yml)

> **Ultra-fast, schema-less, data-oriented OLAP database for observability.**

Kiba is a purpose-built analytical database for high-cardinality, high-throughput observability data (logs, traces, events, metrics). Its core storage and execution engine is written in **Odin** with strictly zero third-party dependencies, built around data-oriented design (DoD), Struct-of-Arrays (SoA) memory layouts, SIMD-vectorized columnar execution, LZ4 + byte-shuffle compression, and a custom native `.kseg` segment format.

## Design Principles

- **Schema-less payloads, strongly typed envelope**: Core observability fields (`timestamp_ns`, `shard_key`, `kind`, `severity`, `trace_id`, `span_id`) are first-class fixed-width typed columns. Arbitrary event attributes are schema-less—dynamically shredded, dictionary/type-specialized, and promoted to hot columnar blocks without upfront schema migrations.
- **Data-Oriented Design (DoD)**: Contiguous SoA batches, explicit arena/slab allocators, cache-line awareness, 64-byte aligned segments, SIMD-BP256 & LZ4 codecs, and `#simd` predicate kernels.
- **Custom storage format (`.kseg`)**: Time-ordered immutable segments with min/max zone maps, Split-Block Bloom Filters (trace IDs, strings, trigrams), zero-copy `mmap`, per-granule LZ4 sparse tail blocks, LZ4 string dictionaries, and byte-shuffled LZ4 `Float64` columns—backward-compatible with uncompressed v1 segments (`flags == 0`).
- **Novel, fast query language (KQL -> KPLN v1)**: A composable, pipe-oriented dataflow query language supporting `==`, `!=`, `<`, `<=`, `>`, `>=`, `~=`, `=~`, `!~`, `starts_with`, `ends_with`, `in`, `exists`, `by(...)`, `count()`, `sum()`, `avg()`, `min()`, `max()`, `p50/p95/p99/p999()`, `rate()`, `sort()`, `top()`, and `take()`, compiled to a canonical binary IR (`KPLN v1`).
- **Zero-dep core, pragmatic services**: The Odin engine (`src/`) uses only `core:` and `base:` (enforced in CI). The Go gateway, CLI, and Kubernetes operator use battle-tested libraries (`google.golang.org/grpc`, OpenTelemetry protos, `aws-sdk-go-v2`, `cobra`, `controller-runtime`, `client-go`).
- **Cloud-native & bare-metal ready**: First-class self-hosting on Kubernetes (Helm OCI chart + `KibaCluster` Operator), Docker Compose, or single-binary bare-metal deployments.

## Repository Layout

```text
kiba/
├── src/             # Core OLAP storage & query engine in Odin (strictly zero external deps)
│   ├── main.odin
│   ├── batch/       # SoA Event_Batch & zero-alloc binary KV payload codec
│   ├── storage/     # .kseg format, zero-dep LZ4 + f64 byte-shuffle, SIMD-BP256, SBBF blooms, .kmeta cold tier
│   ├── query/       # Low-level granule-pruning scanner & dict-indexed group-by
│   ├── shard/       # Durable MANIFEST v2 + WAL, mmap segments, L0->L1 compaction, cold tiering, observed fields, TTL
│   ├── kql/         # Zig-style #soa lexer/AST, KPLN v1 binary IR, #simd predicate kernels, LogSketch & parallel executor
│   ├── server/      # RW_Mutex KIBA v1 TCP shard server + lock-isolated Live Tail ring buffer & graceful SIGTERM
│   └── bench/       # 1M/2M-row .kseg, shard, KQL/SIMD & LZ4 compression benchmarks
├── cmd/
│   ├── kiba-gateway/ # HTTP/OTLP/gRPC edge, bearer/API-key auth, Prometheus /metrics, SSE Live Tail & embedded UI
│   └── kibactl/      # Cobra CLI for query, status, fields, tail, ingest, and cluster admin
├── ui/              # Vite+ (`vp`) + pnpm + React 19 + Base UI + uPlot + CodeMirror 6 workbench -> internal/ui/dist
├── internal/
│   ├── shard/       # Deterministic 64-vbucket RF=N placement ring (Jump Consistent Hash)
│   ├── wire/        # KIBA v1 binary TCP client, KV encode/decode, TailPoll & sparse LogSketch merger
│   ├── otlp/        # OTLP/HTTP (JSON/Protobuf + gzip) and OTLP/gRPC (:4317) via official OTel protos & gRPC
│   ├── coldstore/   # S3/GCS/R2/MinIO/FS object-store HTTP Range bridge for tiered cold segments
│   ├── tail/        # Non-blocking SSE Live Tail fan-out hub
│   ├── metrics/     # Atomic counters & Prometheus text exposition (GET /metrics)
│   ├── ui/          # //go:embed all:dist SPA handler with strict 404s for /v1/* and missing assets
│   └── cluster/     # Distributed RF=N ingest, failover quorum reads, shard-backed TailPump, rebalance & drain
├── pkg/
│   └── kplan/       # Go SDK builder for canonical KPLN v1 binary plans
├── deploy/
│   ├── docker/      # Multi-arch Dockerfiles (engine, gateway, operator) & 3-shard docker-compose.yaml
│   ├── helm/kiba/   # Production Helm chart (StatefulSet+Gateway, Auth Secrets, Operator, ServiceMonitor & Grafana)
│   ├── operator/    # Go Kubernetes Operator (controller-runtime, KibaCluster v1alpha1, rebalance/drain)
│   └── scripts/     # Live kind Kubernetes E2E verification script
├── docs/
│   └── ARCHITECTURE.md
└── Justfile         # Task orchestration (no Makefiles)
```

## Quickstart

Requires [Odin](https://odin-lang.org/), [Go](https://go.dev/) (1.26+), [pnpm](https://pnpm.io/) (for `ui/`), and [Just](https://github.com/casey/just).

```bash
# List available recipes
just

# Build engine, gateway (with embedded Web UI), kibactl CLI, and Kubernetes operator
just build

# Run all unit tests (Odin memory-tracked, Go -race, operator -race)
just test

# Run live 3-shard gateway <-> Odin shard cluster, HA/RF=2, cold-tier, OTLP/gRPC, Live Tail & auth tests
just test-cluster

# Run release-optimized benchmarks (.kseg, durable shard, KQL/SIMD, LZ4 compression)
just bench
just bench-shard
just bench-kql
odin build src -out:bin/kiba-engine -o:speed -no-bounds-check -microarch:native && ./bin/kiba-engine bench-compress 2000000

# Run a local 3-shard cluster via Docker Compose
docker compose -f deploy/docker/docker-compose.yaml up --build
```

## Benchmarks (Release `-o:speed -no-bounds-check -microarch:native`, 4 cores)

| Workload | Result |
|---|---|
| `.kseg` size (1M events, raw 244.47 MB) | **45.68 MB (5.35x smaller)**, sparse tail **0.25 MB** |
| Zero-copy `.kseg` open (1M events) | **0.014 ms** |
| `KPLN Q1` (POPCNT filter count, 1M events) | **0.401 ms (2,495.9 M rows/s)** |
| `Q3` (1M dictionary-indexed group-by) | **1.986 ms (503.6 M rows/s)** |
| `KPLN Q3` (1M `p99` + `rate()` group-by) | **15.036 ms (66.5 M rows/s)** |
| `KPLN Q5` (6-predicate SIMD full scan, 100% granules) | **3.532 ms (283.1 M rows/s)** |
| `bench-compress` (2M events, raw 841.97 MB) | **105.70 MB (7.97x vs raw, 23.9% smaller than uncompressed v1)** |

## Ingest, Query, Live Tail & Observed Fields

`kiba-gateway` exposes:

- **Ingest**: `POST /v1/ingest` (JSON array / NDJSON), OTLP/HTTP (`POST /v1/logs`, `/v1/traces`, `/v1/metrics` in Protobuf or JSON with gzip), and **OTLP/gRPC on `:4317`** (`grpc.health.v1.Health` included).
- **Query**: `POST /v1/query` (KQL DSL) and `POST /v1/query/plan` (canonical `KPLN v1` binary IR).
- **Observed Fields**: `GET /v1/fields` harvests observed field names, types, doc counts, and sample values from hot memtables, local `.kseg` segments, and cold `.kmeta` sidecars without breaking schema-less ingest.
- **Shard-Backed Live Tail**: `GET /v1/tail` streams real-time SSE events from every Odin shard's bounded ring buffer (`TAIL_POLL = 0x0D`). Polling pauses completely when no subscribers are connected, works seamlessly across **`gateway.replicas > 1`**, and deduplicates `RF > 1` replicas.
- **Web UI Workbench**: Embedded Vite+ / React 19 / Base UI / uPlot / CodeMirror 6 dashboard at `GET /` with KQL autocomplete, trace waterfall, brush-to-zoom charts, Live Tail viewer, and cluster topology panel.
- **Observability & Probes**: `GET /livez`, `GET /healthz`, and Prometheus `GET /metrics`.

### `kibactl` CLI

```bash
export KIBA_GATEWAY=http://127.0.0.1:8080
export KIBA_TOKEN=<query-or-ingest-token>   # optional
export KIBA_ADMIN_TOKEN=<admin-token>       # optional

kibactl status
kibactl fields
kibactl query '@15m | by(service) -> count(), p99(latency_ms) as p99 | top(10, p99)'
kibactl tail --service checkout --min-sev 17
kibactl ingest events.ndjson
kibactl admin flush
kibactl admin compact
kibactl admin rebalance
kibactl admin tier --older-than 24h
kibactl admin drain --target-shards 2
```

## Cold Object Storage Tiering

Immutable `.kseg` segments can be tiered off local SSDs to **S3, GCS, Cloudflare R2, MinIO, or local filesystem** via the gateway's HTTP Range bridge (`-cold-proxy-addr`, `-s3-bucket`, `-s3-endpoint`, `-s3-path-style`, or `-cold-dir`) and engine flags (`--cold-url`, `--cold-prefix`, `--cold-after`, `--cold-cache-bytes`). Compact `.kmeta` sidecars allow full zone-map/Bloom pruning with **zero object-store requests** for pruned segments and single-pass byte-range hydration of surviving LZ4 blocks.

## Authentication & Admin Hardening

All auth tokens accept **comma-separated values** for zero-downtime key rotation and are verified in constant time. Leaving a token unset keeps that surface open (local dev default).

| Flag / Env Var | Protects | Accepted Credentials |
|---|---|---|
| `-ingest-token` / `KIBA_INGEST_TOKEN` | `POST /v1/ingest`, `/v1/logs`, `/v1/traces`, `/v1/metrics`, OTLP/gRPC `:4317` | `Authorization: Bearer <tok>` or `X-API-Key: <tok>` (`x-api-key` metadata on gRPC) |
| `-query-token` / `KIBA_QUERY_TOKEN` | `POST /v1/query`, `/v1/query/plan`, `GET /v1/fields`, `GET /v1/ui/status`, `GET /v1/tail` | `Authorization: Bearer <tok>` or `X-API-Key: <tok>` (plus `?token=<tok>` on SSE `/v1/tail` only) |
| `-admin-token` / `KIBA_ADMIN_TOKEN` | `POST /v1/admin/{flush,compact,rebalance,drain,tier}` | `Authorization: Bearer <tok>` |
| `-admin-addr` | Moves `/v1/admin/*` to a dedicated private listener | Disables admin routes on public `-addr` |
| `-ui-readonly` | Hides destructive UI actions | Blocks unauthenticated `/v1/admin/*` with `403` |

`GET /livez`, `GET /healthz`, `GET /metrics`, `grpc.health.v1.Health`, and the static SPA shell (`GET /`) remain unauthenticated for probes, Prometheus scraping, and browser loading. In the Web UI, setting `localStorage.setItem('kiba-token', '<tok>')` attaches the bearer token automatically.

## Kubernetes & Multi-Arch Releases

Tagged releases (`v*`) publish via [.github/workflows/release.yml](.github/workflows/release.yml):

- **Multi-arch container images (`linux/amd64`, `linux/arm64`)**: `ghcr.io/rvcas/kiba-engine`, `ghcr.io/rvcas/kiba-gateway`, `ghcr.io/rvcas/kiba-operator`
- **Helm OCI chart**: `oci://ghcr.io/rvcas/charts/kiba`
- **Release binaries & `SHA256SUMS`**: `kiba-<tag>-linux-{amd64,arm64}.tar.gz` (`kiba-engine`, `kiba-gateway`, `kiba-operator`, `kibactl`) and standalone `kibactl-<tag>-{linux,darwin}-{amd64,arm64}.tar.gz`

```bash
# Install from the published OCI chart with Secret-backed auth tokens
kubectl create secret generic kiba-auth \
  --from-literal=ingest-token="$(openssl rand -hex 24)" \
  --from-literal=query-token="$(openssl rand -hex 24)" \
  --from-literal=admin-token="$(openssl rand -hex 24)"

helm install kiba oci://ghcr.io/rvcas/charts/kiba \
  --set gateway.auth.existingSecret=kiba-auth \
  --set gateway.auth.uiReadonly=true \
  --set monitoring.serviceMonitor.enabled=true \
  --set monitoring.grafanaDashboard.enabled=true

# Or install the KibaCluster Operator
helm install kiba-operator oci://ghcr.io/rvcas/charts/kiba --set operator.enabled=true
kubectl apply -f deploy/operator/samples/kibacluster.yaml
```

## Architecture

See [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) for the deep dive into Kiba's memory layout, `.kseg` segment format, sharding model, query language, Go services layer, and Kubernetes operator design.

## License

Licensed under the [Apache License, Version 2.0](LICENSE).
