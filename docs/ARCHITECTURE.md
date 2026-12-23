# Kiba Architecture

Kiba is a schema-less, data-oriented OLAP database built specifically for high-throughput, high-cardinality observability workloads (logs, distributed traces, structured events, and wide metrics).

---

## 1. Core Thesis

Most observability stores inherit compromises from general-purpose formats (Parquet, JSON blobs, Lucene segments) or general-purpose query languages (SQL). Kiba rejects defaults that do not earn their CPU cycles:

1. **Typed envelope + schema-less body**: Every observability event shares a small, hot, fixed-width envelope (`timestamp_ns`, `shard_key`, `kind`, `severity`, `trace_id`, `span_id`) stored as pure Struct-of-Arrays (SoA) columns. Everything else is schema-less—ingested without upfront DDL, dynamically shredded into typed sub-columns when hot, and packed into compact binary lanes when sparse.
2. **Data-Oriented Design (DoD)**: Hot paths operate on contiguous, cache-aligned fixed-size vectors (e.g., 4,096 or 8,192 rows per vector) using explicit arenas and pre-allocated buffers. No pointer-chasing trees, no per-row heap allocations, no GC pauses in the storage/query engine.
3. **Share-nothing, shard-per-core execution**: Each Odin engine node pins independent shard partitions to cores with local write buffers, local WALs, and local immutable segments.
4. **Clean plane separation**:
   - **Data plane (`src/`, Odin, zero third-party deps)**: Ingestion, WAL, dynamic shredding, `.kseg` segment writer/compactor, vectorized query execution.
   - **Services & control plane (`cmd/`, `internal/`, Go, minimal deps)**: Stateless ingestion gateway, shard router, distributed scatter-gather query coordinator, cluster metadata, and Kubernetes operator (`deploy/operator/`).

---

## 2. Data Model

Every event consists of two logical parts:

### Typed Envelope (Hot Fixed-Width Columns)

| Field | Type | Purpose |
| :--- | :--- | :--- |
| `timestamp_ns` | `i64` | Primary sort & time-partition key (UTC nanoseconds) |
| `shard_key` | `u64` | Pre-hashed tenant/service/partition routing key |
| `kind` | `u8` | Event kind (`log`, `span`, `metric`, `event`) |
| `severity` | `u8` | Normalized severity / status level |
| `trace_id` | `[16]u8` | Distributed trace correlation ID (zero if absent) |
| `span_id` | `[8]u8` | Span identifier (zero if absent) |

### Schema-less Payload (Dynamic Shredding)

Arbitrary key-value attributes and nested payloads arrive without schema registration:

- **Ingest buffer (hot)**: Stored in a flat contiguous byte arena (`payload_offsets`, `payload_lengths`, `payload_arena`) so ingest is O(1) memcpy with zero per-field allocations.
- **Segment flush (column promotion)**: During flush/compaction, frequently occurring keys within a segment are automatically promoted into dense typed columns (int64, float64, bool, dictionary-encoded string, low-cardinality enum) with bitpacked presence masks.
- **Tail / sparse fields**: Truly rare or high-entropy keys remain in a compact binary sparse column indexed by key hash and bloom filters, avoiding column explosion on unbounded labels.

---

## 3. Native Storage Format (`.kseg`)

Instead of Parquet, Kiba uses a custom immutable segment format (`.kseg`) engineered for zero-copy reads and microsecond pruning:

- **Fixed-size header (`64` bytes, cache-line aligned)**: Magic (`KSEG`), format version, flags, row count, global `min_ts`/`max_ts` zone map, directory offset, and checksum.
- **Micro-block granules** (e.g., `8,192` rows per granule):
  - Per-granule `min`/`max` zone maps for `timestamp_ns` and promoted numeric columns.
  - Per-granule split-block bloom filters for `trace_id`, `shard_key`, and high-cardinality string keys.
  - Bitset / Roaring-style skip indexes for low-cardinality columns (`kind`, `severity`, `service`, `env`).
- **SIMD-native encodings**:
  - Delta-of-delta + bitpacking for `timestamp_ns`.
  - Dictionary + FSST-style or prefix-delta encoding for repetitive strings (URLs, hostnames, log templates).
  - Frame-of-reference (FOR) + SIMD bitpacking for integers.
- **Zero-copy I/O**: Segments are immutable once flushed, aligned for `mmap` and `io_uring` / `preadv`, and tiered cleanly from local NVMe to object storage (S3/GCS/MinIO) for cold retention.

---

## 4. Sharding & Scaling

Kiba partitions data along two dimensions:

1. **Time windows**: Segments are strictly bounded in time (e.g., 15m / 1h / 6h tiers) for O(1) retention drops and tight time-range pruning.
2. **Consistent hash shards**: Events are routed deterministically via `shard_key` using rendezvous / jump consistent hashing (`internal/shard`) across shard replicas.

Compaction runs asynchronously per shard:
- **L0**: Small, fast flushes from in-memory SoA write buffers (seconds-fresh visibility).
- **L1/L2**: Background merge-compaction that re-sorts by `(timestamp_ns, shard_key)`, recomputes promoted columns and bloom filters, and drops expired windows.

---

## 5. Query Language Direction (Non-SQL)

Rather than bolting observability semantics onto SQL, Kiba targets a compact, pipe-oriented dataflow language compiled directly into vectorized operator pipelines (no row-by-row volcano interpreter):

```text
# Example direction (design subject to iteration)
@15m
| kind == log & severity >= warn
| attr.service == "checkout" & attr.latency_ms > 250
| group(attr.region, bucket(ts, 1m)) -> count(), p99(attr.latency_ms)
| top(20, by: p99)
```

Key execution properties:
- **Late materialization**: Predicates produce compact `u32` selection vectors; unreferenced columns are never decoded or touched.
- **Pushdown everywhere**: Time window (`@15m`) and predicates prune segments via header zone maps, then granules via bloom/min-max indexes, before touching data vectors.
- **Single-pass streaming aggregations**: Fixed-capacity hash tables using open addressing with Robin Hood / Swiss-style metadata bytes.

---

## 6. Go Services Layer & Deployment

### Services Layer (`cmd/`, `internal/`)

The Go layer owns distributed coordination and operational ergonomics while keeping the Odin engine laser-focused on storage and execution:

- **`kiba-gateway`**: Stateless ingest & query edge (HTTP/gRPC/OTLP/custom binary wire protocol), consistent shard routing, backpressure, and distributed scatter-gather merge.
- **`kiba-operator`** (planned under `deploy/operator/` with its own Go module): Native Kubernetes operator managing `KibaCluster` and `KibaShardSet` CRDs—automating StatefulSets, local NVMe PVCs, zero-downtime shard rebalancing, rolling upgrades, and cold object-storage tiering.

### Deployment Targets

- **Kubernetes (primary)**: First-class Helm chart (`deploy/helm/kiba/`) + Operator so self-hosting a sharded cluster takes a single `helm install` and one `KibaCluster` manifest.
- **Bare metal**: Static `kiba-engine` and `kiba-gateway` binaries with zero external runtime dependencies—run a single-node instance or static peer list directly on Linux hosts.
