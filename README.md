# Kiba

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
│   ├── storage/     # .kseg v1 format, SIMD-BP256 codecs, SBBF bloom, dynamic shredder & zero-copy reader
│   ├── query/       # Low-level granule-pruning scanner & dict-indexed group-by
│   ├── shard/       # Durable WAL, hot SoA memtable, POSIX mmap segments, L0->L1 compaction & O(1) TTL
│   ├── kql/         # Zig-style #soa lexer/AST, KPLN v1 binary query IR, IEEE-754 log sketch & executor
│   └── bench/       # 1M-row .kseg, on-disk shard & KQL/KPLN benchmark harness
├── cmd/             # Go service entrypoints (kiba-gateway)
├── internal/        # Go services internals (consistent shard routing)
├── pkg/
│   └── kplan/       # Zero-dependency Go SDK builder for canonical KPLN v1 binary plans
├── deploy/
│   ├── helm/kiba/   # Helm chart for Kubernetes self-hosting
│   └── operator/    # Kubernetes operator design & CRDs
├── docs/
│   └── ARCHITECTURE.md
├── go.mod           # Go module (stdlib-only services & SDK layer)
├── ols.json         # Odin Language Server config
└── Justfile         # Task orchestration (no Makefiles)
```

## Quickstart

Requires [Odin](https://odin-lang.org/), [Go](https://go.dev/) (1.24+), and [Just](https://github.com/casey/just).

```bash
# List available recipes
just

# Build both the Odin engine and Go gateway
just build

# Run all Odin and Go tests
just test

# Run the release-optimized 1M-row .kseg v1 benchmark
just bench

# Run the durable on-disk WAL + mmap multi-segment shard benchmark
just bench-shard

# Run the KQL / KPLN v1 query engine benchmark
just bench-kql

# Run the Odin engine smoke entrypoint
just run-engine

# Run the Go gateway service
just run-gateway
```

## Architecture

See [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) for the deep dive into Kiba's memory layout, `.kseg` segment format, sharding model, query language direction, Go services layer, and Kubernetes operator roadmap.

## License

Licensed under the [Apache License, Version 2.0](LICENSE).
