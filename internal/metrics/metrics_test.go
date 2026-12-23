package metrics

import (
	"bytes"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/rvcas/kiba/internal/wire"
)

func TestWritePrometheus(t *testing.T) {
	reg := NewRegistry()
	reg.RecordIngest("kiba", 100, nil)
	reg.RecordIngest("otlp_logs", 42, nil)
	reg.RecordIngest("otlp_traces", 19, nil)
	reg.RecordIngest("otlp_traces", 0, errors.New("bad json"))
	reg.RecordQuery("dsl", 15*time.Millisecond, 500, wire.ScanStats{GranulesPruned: 110, GranulesScanned: 13}, nil)
	reg.RecordQuery("plan", 5*time.Millisecond, 25, wire.ScanStats{GranulesPruned: 120, GranulesScanned: 3}, nil)

	shards := []wire.ShardHealth{
		{
			Addr:              "127.0.0.1:9100",
			Healthy:           true,
			MemtableRows:      12,
			L0Count:           2,
			L1Count:           1,
			TotalSegmentRows:  50000,
			TotalSegmentBytes: 1234567,
		},
		{
			Addr:    "127.0.0.1:9101",
			Healthy: false,
		},
	}

	var buf bytes.Buffer
	reg.WritePrometheus(&buf, shards)
	out := buf.String()

	wantSubstrings := []string{
		`kiba_gateway_ingest_events_total{protocol="kiba"} 100`,
		`kiba_gateway_ingest_events_total{protocol="otlp_logs"} 42`,
		`kiba_gateway_ingest_events_total{protocol="otlp_traces"} 19`,
		`kiba_gateway_ingest_errors_total{protocol="otlp_traces"} 1`,
		`kiba_gateway_queries_total{type="dsl"} 1`,
		`kiba_gateway_queries_total{type="plan"} 1`,
		`kiba_gateway_query_duration_seconds_count 2`,
		`kiba_gateway_query_matched_rows_total 525`,
		`kiba_gateway_query_granules_pruned_total 230`,
		`kiba_gateway_query_granules_scanned_total 16`,
		`kiba_shard_up{shard="127.0.0.1:9100"} 1`,
		`kiba_shard_up{shard="127.0.0.1:9101"} 0`,
		`kiba_shard_segments{shard="127.0.0.1:9100",level="L0"} 2`,
		`kiba_shard_segments{shard="127.0.0.1:9100",level="L1"} 1`,
		`kiba_shard_disk_bytes{shard="127.0.0.1:9100"} 1234567`,
	}
	for _, want := range wantSubstrings {
		if !strings.Contains(out, want) {
			t.Errorf("Prometheus output missing %q\nFull output:\n%s", want, out)
		}
	}
}
