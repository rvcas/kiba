// Package metrics implements zero-dependency atomic gateway telemetry and
// Prometheus text exposition (version 0.0.4) for Kiba gateway & shard nodes.
package metrics

import (
	"fmt"
	"io"
	"strings"
	"sync/atomic"
	"time"

	"github.com/rvcas/kiba/internal/wire"
)

const ContentType = "text/plain; version=0.0.4; charset=utf-8"

// Registry tracks lock-free atomic counters for ingest and query traffic.
type Registry struct {
	ingestKibaEvents      atomic.Uint64
	ingestOTLPLogs        atomic.Uint64
	ingestOTLPTraces      atomic.Uint64
	ingestOTLPMetrics     atomic.Uint64
	ingestOTLPGRPCLogs    atomic.Uint64
	ingestOTLPGRPCTraces  atomic.Uint64
	ingestOTLPGRPCMetrics atomic.Uint64
	ingestKibaErrors      atomic.Uint64
	ingestOTLPLogErr      atomic.Uint64
	ingestOTLPTrErr       atomic.Uint64
	ingestOTLPMetErr      atomic.Uint64
	ingestOTLPGRPCLogErr  atomic.Uint64
	ingestOTLPGRPCTrErr   atomic.Uint64
	ingestOTLPGRPCMetErr  atomic.Uint64

	queriesDSL         atomic.Uint64
	queriesPlan        atomic.Uint64
	queriesOK          atomic.Uint64
	queryDSLErrors     atomic.Uint64
	queryPlanErrors    atomic.Uint64
	queryDurationNS    atomic.Uint64
	queryMatchedRows   atomic.Uint64
	granulesPruned     atomic.Uint64
	granulesScanned    atomic.Uint64
}

func NewRegistry() *Registry {
	return &Registry{}
}

func (r *Registry) RecordIngest(protocol string, events uint64, err error) {
	if r == nil {
		return
	}
	if err != nil {
		switch protocol {
		case "otlp_logs":
			r.ingestOTLPLogErr.Add(1)
		case "otlp_traces":
			r.ingestOTLPTrErr.Add(1)
		case "otlp_metrics":
			r.ingestOTLPMetErr.Add(1)
		case "otlp_grpc_logs":
			r.ingestOTLPGRPCLogErr.Add(1)
		case "otlp_grpc_traces":
			r.ingestOTLPGRPCTrErr.Add(1)
		case "otlp_grpc_metrics":
			r.ingestOTLPGRPCMetErr.Add(1)
		default:
			r.ingestKibaErrors.Add(1)
		}
		return
	}
	switch protocol {
	case "otlp_logs":
		r.ingestOTLPLogs.Add(events)
	case "otlp_traces":
		r.ingestOTLPTraces.Add(events)
	case "otlp_metrics":
		r.ingestOTLPMetrics.Add(events)
	case "otlp_grpc_logs":
		r.ingestOTLPGRPCLogs.Add(events)
	case "otlp_grpc_traces":
		r.ingestOTLPGRPCTraces.Add(events)
	case "otlp_grpc_metrics":
		r.ingestOTLPGRPCMetrics.Add(events)
	default:
		r.ingestKibaEvents.Add(events)
	}
}

func (r *Registry) RecordQuery(queryType string, dur time.Duration, matched uint64, stats wire.ScanStats, err error) {
	if r == nil {
		return
	}
	if queryType == "plan" {
		r.queriesPlan.Add(1)
		if err != nil {
			r.queryPlanErrors.Add(1)
			return
		}
	} else {
		r.queriesDSL.Add(1)
		if err != nil {
			r.queryDSLErrors.Add(1)
			return
		}
	}
	r.queriesOK.Add(1)
	if dur > 0 {
		r.queryDurationNS.Add(uint64(dur.Nanoseconds()))
	}
	r.queryMatchedRows.Add(matched)
	r.granulesPruned.Add(uint64(stats.GranulesPruned))
	r.granulesScanned.Add(uint64(stats.GranulesScanned))
}

// Snapshot holds an atomic point-in-time view of gateway counters for the embedded Web UI.
type Snapshot struct {
	IngestKiba        uint64  `json:"ingest_kiba"`
	IngestOTLPLogs    uint64  `json:"ingest_otlp_logs"`
	IngestOTLPTraces  uint64  `json:"ingest_otlp_traces"`
	IngestOTLPMetrics uint64  `json:"ingest_otlp_metrics"`
	QueriesDSL        uint64  `json:"queries_dsl"`
	QueriesPlan       uint64  `json:"queries_plan"`
	QueryErrors       uint64  `json:"query_errors"`
	GranulesPruned    uint64  `json:"granules_pruned"`
	GranulesScanned   uint64  `json:"granules_scanned"`
	AvgQueryMS        float64 `json:"avg_query_ms"`
}

func (r *Registry) Snapshot() Snapshot {
	if r == nil {
		return Snapshot{}
	}
	dsl := r.queriesDSL.Load()
	plan := r.queriesPlan.Load()
	dslErr := r.queryDSLErrors.Load()
	planErr := r.queryPlanErrors.Load()
	okQueries := r.queriesOK.Load()
	avgMS := 0.0
	if okQueries > 0 {
		avgMS = (float64(r.queryDurationNS.Load()) / 1e6) / float64(okQueries)
	}
	return Snapshot{
		IngestKiba:        r.ingestKibaEvents.Load(),
		IngestOTLPLogs:    r.ingestOTLPLogs.Load() + r.ingestOTLPGRPCLogs.Load(),
		IngestOTLPTraces:  r.ingestOTLPTraces.Load() + r.ingestOTLPGRPCTraces.Load(),
		IngestOTLPMetrics: r.ingestOTLPMetrics.Load() + r.ingestOTLPGRPCMetrics.Load(),
		QueriesDSL:        dsl,
		QueriesPlan:       plan,
		QueryErrors:       dslErr + planErr,
		GranulesPruned:    r.granulesPruned.Load(),
		GranulesScanned:   r.granulesScanned.Load(),
		AvgQueryMS:        avgMS,
	}
}

func escapeLabel(v string) string {
	v = strings.ReplaceAll(v, `\`, `\\`)
	v = strings.ReplaceAll(v, `"`, `\"`)
	v = strings.ReplaceAll(v, "\n", `\n`)
	return v
}

// WritePrometheus writes all gateway counters and live per-shard gauges in Prometheus text format.
func (r *Registry) WritePrometheus(w io.Writer, shards []wire.ShardHealth) {
	var b strings.Builder
	b.Grow(2048 + len(shards)*256)

	b.WriteString("# HELP kiba_gateway_ingest_events_total Total observability events ingested by protocol.\n")
	b.WriteString("# TYPE kiba_gateway_ingest_events_total counter\n")
	fmt.Fprintf(&b, "kiba_gateway_ingest_events_total{protocol=\"kiba\"} %d\n", r.ingestKibaEvents.Load())
	fmt.Fprintf(&b, "kiba_gateway_ingest_events_total{protocol=\"otlp_logs\"} %d\n", r.ingestOTLPLogs.Load())
	fmt.Fprintf(&b, "kiba_gateway_ingest_events_total{protocol=\"otlp_traces\"} %d\n", r.ingestOTLPTraces.Load())
	fmt.Fprintf(&b, "kiba_gateway_ingest_events_total{protocol=\"otlp_metrics\"} %d\n", r.ingestOTLPMetrics.Load())
	fmt.Fprintf(&b, "kiba_gateway_ingest_events_total{protocol=\"otlp_grpc_logs\"} %d\n", r.ingestOTLPGRPCLogs.Load())
	fmt.Fprintf(&b, "kiba_gateway_ingest_events_total{protocol=\"otlp_grpc_traces\"} %d\n", r.ingestOTLPGRPCTraces.Load())
	fmt.Fprintf(&b, "kiba_gateway_ingest_events_total{protocol=\"otlp_grpc_metrics\"} %d\n", r.ingestOTLPGRPCMetrics.Load())

	b.WriteString("# HELP kiba_gateway_ingest_errors_total Total failed ingest requests by protocol.\n")
	b.WriteString("# TYPE kiba_gateway_ingest_errors_total counter\n")
	fmt.Fprintf(&b, "kiba_gateway_ingest_errors_total{protocol=\"kiba\"} %d\n", r.ingestKibaErrors.Load())
	fmt.Fprintf(&b, "kiba_gateway_ingest_errors_total{protocol=\"otlp_logs\"} %d\n", r.ingestOTLPLogErr.Load())
	fmt.Fprintf(&b, "kiba_gateway_ingest_errors_total{protocol=\"otlp_traces\"} %d\n", r.ingestOTLPTrErr.Load())
	fmt.Fprintf(&b, "kiba_gateway_ingest_errors_total{protocol=\"otlp_metrics\"} %d\n", r.ingestOTLPMetErr.Load())
	fmt.Fprintf(&b, "kiba_gateway_ingest_errors_total{protocol=\"otlp_grpc_logs\"} %d\n", r.ingestOTLPGRPCLogErr.Load())
	fmt.Fprintf(&b, "kiba_gateway_ingest_errors_total{protocol=\"otlp_grpc_traces\"} %d\n", r.ingestOTLPGRPCTrErr.Load())
	fmt.Fprintf(&b, "kiba_gateway_ingest_errors_total{protocol=\"otlp_grpc_metrics\"} %d\n", r.ingestOTLPGRPCMetErr.Load())

	dslCount := r.queriesDSL.Load()
	planCount := r.queriesPlan.Load()
	dslErr := r.queryDSLErrors.Load()
	planErr := r.queryPlanErrors.Load()

	b.WriteString("# HELP kiba_gateway_queries_total Total queries executed by input type.\n")
	b.WriteString("# TYPE kiba_gateway_queries_total counter\n")
	fmt.Fprintf(&b, "kiba_gateway_queries_total{type=\"dsl\"} %d\n", dslCount)
	fmt.Fprintf(&b, "kiba_gateway_queries_total{type=\"plan\"} %d\n", planCount)

	b.WriteString("# HELP kiba_gateway_query_errors_total Total failed queries by input type.\n")
	b.WriteString("# TYPE kiba_gateway_query_errors_total counter\n")
	fmt.Fprintf(&b, "kiba_gateway_query_errors_total{type=\"dsl\"} %d\n", dslErr)
	fmt.Fprintf(&b, "kiba_gateway_query_errors_total{type=\"plan\"} %d\n", planErr)

	okQueries := r.queriesOK.Load()
	durSec := float64(r.queryDurationNS.Load()) / 1e9
	b.WriteString("# HELP kiba_gateway_query_duration_seconds Total query execution duration in seconds.\n")
	b.WriteString("# TYPE kiba_gateway_query_duration_seconds summary\n")
	fmt.Fprintf(&b, "kiba_gateway_query_duration_seconds_sum %.9f\n", durSec)
	fmt.Fprintf(&b, "kiba_gateway_query_duration_seconds_count %d\n", okQueries)

	b.WriteString("# HELP kiba_gateway_query_matched_rows_total Total rows matched across executed queries.\n")
	b.WriteString("# TYPE kiba_gateway_query_matched_rows_total counter\n")
	fmt.Fprintf(&b, "kiba_gateway_query_matched_rows_total %d\n", r.queryMatchedRows.Load())

	b.WriteString("# HELP kiba_gateway_query_granules_pruned_total Total .kseg granules pruned via min/max and Bloom filters.\n")
	b.WriteString("# TYPE kiba_gateway_query_granules_pruned_total counter\n")
	fmt.Fprintf(&b, "kiba_gateway_query_granules_pruned_total %d\n", r.granulesPruned.Load())

	b.WriteString("# HELP kiba_gateway_query_granules_scanned_total Total .kseg granules scanned across queries.\n")
	b.WriteString("# TYPE kiba_gateway_query_granules_scanned_total counter\n")
	fmt.Fprintf(&b, "kiba_gateway_query_granules_scanned_total %d\n", r.granulesScanned.Load())

	if len(shards) > 0 {
		b.WriteString("# HELP kiba_shard_up Whether the Odin shard node responded to PING (1=up, 0=down).\n")
		b.WriteString("# TYPE kiba_shard_up gauge\n")
		for _, s := range shards {
			up := 0
			if s.Healthy {
				up = 1
			}
			fmt.Fprintf(&b, "kiba_shard_up{shard=\"%s\"} %d\n", escapeLabel(s.Addr), up)
		}

		b.WriteString("# HELP kiba_shard_memtable_rows Active hot memtable rows buffered on the shard.\n")
		b.WriteString("# TYPE kiba_shard_memtable_rows gauge\n")
		for _, s := range shards {
			fmt.Fprintf(&b, "kiba_shard_memtable_rows{shard=\"%s\"} %d\n", escapeLabel(s.Addr), s.MemtableRows)
		}

		b.WriteString("# HELP kiba_shard_segments Number of immutable .kseg segments on the shard by LSM level.\n")
		b.WriteString("# TYPE kiba_shard_segments gauge\n")
		for _, s := range shards {
			lbl := escapeLabel(s.Addr)
			fmt.Fprintf(&b, "kiba_shard_segments{shard=\"%s\",level=\"L0\"} %d\n", lbl, s.L0Count)
			fmt.Fprintf(&b, "kiba_shard_segments{shard=\"%s\",level=\"L1\"} %d\n", lbl, s.L1Count)
		}

		b.WriteString("# HELP kiba_shard_rows Total rows stored in immutable .kseg segments on the shard.\n")
		b.WriteString("# TYPE kiba_shard_rows gauge\n")
		for _, s := range shards {
			fmt.Fprintf(&b, "kiba_shard_rows{shard=\"%s\"} %d\n", escapeLabel(s.Addr), s.TotalSegmentRows)
		}

		b.WriteString("# HELP kiba_shard_disk_bytes Total bytes occupied by .kseg segments on the shard.\n")
		b.WriteString("# TYPE kiba_shard_disk_bytes gauge\n")
		for _, s := range shards {
			fmt.Fprintf(&b, "kiba_shard_disk_bytes{shard=\"%s\"} %d\n", escapeLabel(s.Addr), s.TotalSegmentBytes)
		}
	}

	_, _ = io.WriteString(w, b.String())
}
