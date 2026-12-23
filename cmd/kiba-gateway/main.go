package main

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	"encoding/hex"
	"encoding/json"
	"flag"
	"hash/fnv"
	"io"
	"log"
	"net/http"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/rvcas/kiba/internal/cluster"
	"github.com/rvcas/kiba/internal/metrics"
	"github.com/rvcas/kiba/internal/otlp"
	"github.com/rvcas/kiba/internal/shard"
	"github.com/rvcas/kiba/internal/ui"
	"github.com/rvcas/kiba/internal/wire"
)

type jsonEvent struct {
	TimestampNS int64          `json:"timestamp_ns"`
	ShardKey    uint64         `json:"shard_key"`
	Kind        string         `json:"kind"`
	Severity    uint8          `json:"severity"`
	TraceID     string         `json:"trace_id"`
	SpanID      string         `json:"span_id"`
	Attrs       map[string]any `json:"attrs"`
}

func parseEventKind(s string) wire.EventKind {
	switch strings.ToLower(s) {
	case "log":
		return wire.KindLog
	case "span":
		return wire.KindSpan
	case "metric":
		return wire.KindMetric
	case "event":
		return wire.KindEvent
	default:
		return wire.KindUnknown
	}
}

func deriveShardKey(ev jsonEvent) uint64 {
	if ev.ShardKey != 0 {
		return ev.ShardKey
	}
	h := fnv.New64a()
	if svc, ok := ev.Attrs["service"].(string); ok && svc != "" {
		_, _ = h.Write([]byte(svc))
		return h.Sum64()
	}
	if ev.TraceID != "" {
		_, _ = h.Write([]byte(ev.TraceID))
		return h.Sum64()
	}
	return uint64(ev.TimestampNS)
}

func toWireEvent(je jsonEvent) wire.IngestEvent {
	ts := je.TimestampNS
	if ts == 0 {
		ts = time.Now().UnixNano()
	}
	ev := wire.IngestEvent{
		TimestampNS: ts,
		ShardKey:    deriveShardKey(je),
		Kind:        parseEventKind(je.Kind),
		Severity:    je.Severity,
		Attrs:       je.Attrs,
	}
	if je.TraceID != "" {
		raw, err := hex.DecodeString(strings.TrimPrefix(je.TraceID, "0x"))
		if err == nil && len(raw) == 16 {
			copy(ev.TraceID[:], raw)
		}
	}
	if je.SpanID != "" {
		raw, err := hex.DecodeString(strings.TrimPrefix(je.SpanID, "0x"))
		if err == nil && len(raw) == 8 {
			copy(ev.SpanID[:], raw)
		}
	}
	return ev
}

func readRequestBody(r *http.Request, limit int64) ([]byte, error) {
	var src io.Reader = r.Body
	if strings.EqualFold(strings.TrimSpace(r.Header.Get("Content-Encoding")), "gzip") {
		gz, err := gzip.NewReader(r.Body)
		if err != nil {
			return nil, err
		}
		defer gz.Close()
		src = gz
	}
	return io.ReadAll(io.LimitReader(src, limit))
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func newHTTPHandler(coord *cluster.Coordinator, reg *metrics.Registry) http.Handler {
	return newHTTPHandlerWithOpts(coord, reg, false)
}

func newHTTPHandlerWithOpts(coord *cluster.Coordinator, reg *metrics.Registry, uiReadonly bool) http.Handler {
	if reg == nil {
		reg = metrics.NewRegistry()
	}
	mux := http.NewServeMux()

	mux.HandleFunc("GET /livez", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{
			"status":  "ok",
			"service": "kiba-gateway",
		})
	})

	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		shards := coord.Health()
		healthy := make([]bool, len(shards))
		allHealthy := true
		for i, s := range shards {
			healthy[i] = s.Healthy
			if !s.Healthy {
				allHealthy = false
			}
		}
		_, quorumOK := coord.Ring().ReadMasks(healthy)
		status := "ok"
		code := http.StatusOK
		if !allHealthy {
			if quorumOK == nil {
				status = "degraded_ha"
				code = http.StatusOK
			} else {
				status = "degraded"
				code = http.StatusServiceUnavailable
			}
		}
		writeJSON(w, code, map[string]any{
			"status":             status,
			"service":            "kiba-gateway",
			"replication_factor": coord.ReplicationFactor(),
			"shards":             shards,
		})
	})

	// GET /metrics exposes Prometheus text format (0.0.4) with gateway counters and live shard gauges.
	mux.HandleFunc("GET /metrics", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", metrics.ContentType)
		w.WriteHeader(http.StatusOK)
		reg.WritePrometheus(w, coord.Health())
	})

	// POST /v1/ingest accepts either a JSON array of events or newline-delimited JSON (NDJSON).
	mux.HandleFunc("POST /v1/ingest", func(w http.ResponseWriter, r *http.Request) {
		body, err := readRequestBody(r, 64<<20)
		if err != nil {
			reg.RecordIngest("kiba", 0, err)
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		trimmed := bytes.TrimSpace(body)
		if len(trimmed) == 0 {
			reg.RecordIngest("kiba", 0, io.EOF)
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "empty ingest body"})
			return
		}

		var wireEvents []wire.IngestEvent
		if trimmed[0] == '[' {
			var list []jsonEvent
			if err := json.Unmarshal(trimmed, &list); err != nil {
				reg.RecordIngest("kiba", 0, err)
				writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
				return
			}
			wireEvents = make([]wire.IngestEvent, len(list))
			for i, je := range list {
				wireEvents[i] = toWireEvent(je)
			}
		} else {
			sc := bufio.NewScanner(bytes.NewReader(trimmed))
			sc.Buffer(make([]byte, 64*1024), 4*1024*1024)
			for sc.Scan() {
				line := bytes.TrimSpace(sc.Bytes())
				if len(line) == 0 {
					continue
				}
				var je jsonEvent
				if err := json.Unmarshal(line, &je); err != nil {
					reg.RecordIngest("kiba", 0, err)
					writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
					return
				}
				wireEvents = append(wireEvents, toWireEvent(je))
			}
			if err := sc.Err(); err != nil {
				reg.RecordIngest("kiba", 0, err)
				writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
				return
			}
		}

		res, err := coord.Ingest(wireEvents)
		if err != nil {
			reg.RecordIngest("kiba", 0, err)
			writeJSON(w, http.StatusBadGateway, map[string]string{"error": err.Error()})
			return
		}
		reg.RecordIngest("kiba", res.TotalWritten, nil)
		writeJSON(w, http.StatusOK, res)
	})

	handleOTLP := func(
		protocol string,
		decodeJSON func([]byte) ([]wire.IngestEvent, error),
		decodeProto func([]byte) ([]wire.IngestEvent, error),
	) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			isProto := otlp.IsProtobufContentType(r.Header.Get("Content-Type"))
			body, err := readRequestBody(r, 64<<20)
			if err != nil {
				reg.RecordIngest(protocol, 0, err)
				writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
				return
			}
			var events []wire.IngestEvent
			if isProto {
				events, err = decodeProto(body)
			} else {
				events, err = decodeJSON(body)
			}
			if err != nil {
				reg.RecordIngest(protocol, 0, err)
				writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
				return
			}
			if len(events) > 0 {
				res, err := coord.Ingest(events)
				if err != nil {
					reg.RecordIngest(protocol, 0, err)
					writeJSON(w, http.StatusBadGateway, map[string]string{"error": err.Error()})
					return
				}
				reg.RecordIngest(protocol, res.TotalWritten, nil)
			}
			if isProto {
				// Empty Export*ServiceResponse protobuf message (0 bytes = full success).
				w.Header().Set("Content-Type", "application/x-protobuf")
				w.WriteHeader(http.StatusOK)
				return
			}
			writeJSON(w, http.StatusOK, map[string]any{"partialSuccess": map[string]any{}})
		}
	}

	// OpenTelemetry OTLP/HTTP endpoints supporting both application/x-protobuf and application/json (+ gzip).
	mux.HandleFunc("POST /v1/logs", handleOTLP("otlp_logs", otlp.DecodeLogs, otlp.DecodeLogsProto))
	mux.HandleFunc("POST /v1/traces", handleOTLP("otlp_traces", otlp.DecodeTraces, otlp.DecodeTracesProto))
	mux.HandleFunc("POST /v1/metrics", handleOTLP("otlp_metrics", otlp.DecodeMetrics, otlp.DecodeMetricsProto))

	// POST /v1/query accepts raw KQL DSL (text/plain) or {"dsl":"...", "now_ns":...}.
	mux.HandleFunc("POST /v1/query", func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		body, err := readRequestBody(r, 1<<20)
		if err != nil {
			reg.RecordQuery("dsl", time.Since(start), 0, wire.ScanStats{}, err)
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		trimmed := bytes.TrimSpace(body)
		dsl := string(trimmed)
		nowNS := time.Now().UnixNano()
		if len(trimmed) > 0 && trimmed[0] == '{' {
			var req struct {
				DSL   string `json:"dsl"`
				NowNS int64  `json:"now_ns"`
			}
			if err := json.Unmarshal(trimmed, &req); err != nil {
				reg.RecordQuery("dsl", time.Since(start), 0, wire.ScanStats{}, err)
				writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
				return
			}
			dsl = req.DSL
			if req.NowNS != 0 {
				nowNS = req.NowNS
			}
		}
		if strings.TrimSpace(dsl) == "" {
			reg.RecordQuery("dsl", time.Since(start), 0, wire.ScanStats{}, io.EOF)
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "empty query DSL"})
			return
		}

		resp, err := coord.QueryDSL(dsl, nowNS)
		if err != nil {
			reg.RecordQuery("dsl", time.Since(start), 0, wire.ScanStats{}, err)
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		reg.RecordQuery("dsl", time.Since(start), resp.MatchedRows, resp.Stats, nil)
		writeJSON(w, http.StatusOK, resp)
	})

	// POST /v1/query/plan accepts canonical KPLN v1 binary plans directly from SDKs (zero parsing!).
	mux.HandleFunc("POST /v1/query/plan", func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		planBytes, err := readRequestBody(r, 1<<20)
		if err != nil || len(planBytes) == 0 {
			reg.RecordQuery("plan", time.Since(start), 0, wire.ScanStats{}, io.EOF)
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "empty KPLN plan body"})
			return
		}
		resp, err := coord.QueryPlan(planBytes)
		if err != nil {
			reg.RecordQuery("plan", time.Since(start), 0, wire.ScanStats{}, err)
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		reg.RecordQuery("plan", time.Since(start), resp.MatchedRows, resp.Stats, nil)
		writeJSON(w, http.StatusOK, resp)
	})

	mux.HandleFunc("POST /v1/admin/flush", func(w http.ResponseWriter, _ *http.Request) {
		if err := coord.FlushAll(); err != nil {
			writeJSON(w, http.StatusBadGateway, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]string{"status": "flushed"})
	})

	mux.HandleFunc("POST /v1/admin/compact", func(w http.ResponseWriter, _ *http.Request) {
		counts, err := coord.CompactAll()
		if err != nil {
			writeJSON(w, http.StatusBadGateway, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"status": "compacted", "compacted_per_shard": counts})
	})

	// POST /v1/admin/rebalance migrates historical virtual buckets across newly added shards
	// and repairs under-replicated virtual buckets after node recovery.
	mux.HandleFunc("POST /v1/admin/rebalance", func(w http.ResponseWriter, _ *http.Request) {
		res, err := coord.Rebalance()
		if err != nil {
			writeJSON(w, http.StatusBadGateway, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, res)
	})

	// GET /v1/ui/status returns live shard health, 64-vbucket placement ring, gateway counters, and UI read-only mode.
	mux.HandleFunc("GET /v1/ui/status", func(w http.ResponseWriter, _ *http.Request) {
		shards := coord.Health()
		healthy := make([]bool, len(shards))
		allHealthy := true
		for i, s := range shards {
			healthy[i] = s.Healthy
			if !s.Healthy {
				allHealthy = false
			}
		}
		_, quorumOK := coord.Ring().ReadMasks(healthy)
		status := "ok"
		if !allHealthy {
			if quorumOK == nil {
				status = "degraded_ha"
			} else {
				status = "degraded"
			}
		}
		ring := make([][]int, shard.NumVBuckets)
		for vb := 0; vb < shard.NumVBuckets; vb++ {
			reps := coord.Ring().Replicas(uint8(vb))
			cp := make([]int, len(reps))
			copy(cp, reps)
			ring[vb] = cp
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"status":             status,
			"readonly":           uiReadonly,
			"replication_factor": coord.ReplicationFactor(),
			"shards":             shards,
			"ring":               ring,
			"metrics":            reg.Snapshot(),
		})
	})

	// Embedded Vite+ React observability workbench served at GET / (zero external runtime deps).
	mux.Handle("GET /", ui.Handler())

	return mux
}

func main() {
	addr := flag.String("addr", ":8080", "HTTP listen address")
	shardsFlag := flag.String("shards", "127.0.0.1:9100", "Comma-separated Odin shard host:port addresses")
	rf := flag.Int("rf", 1, "Replication factor per virtual bucket (1..N)")
	timeout := flag.Duration("timeout", 15*time.Second, "Per-shard RPC timeout")
	uiReadonly := flag.Bool("ui-readonly", false, "Hide destructive admin actions (Flush/Compact/Rebalance/Seed) in the embedded Web UI")
	flag.Parse()

	var shardAddrs []string
	for _, s := range strings.Split(*shardsFlag, ",") {
		if t := strings.TrimSpace(s); t != "" {
			shardAddrs = append(shardAddrs, t)
		}
	}

	coord, err := cluster.NewCoordinatorWithRF(shardAddrs, *rf, *timeout)
	if err != nil {
		log.Fatalf("coordinator init failed: %v", err)
	}
	defer coord.Close()

	reg := metrics.NewRegistry()
	srv := &http.Server{
		Addr:              *addr,
		Handler:           newHTTPHandlerWithOpts(coord, reg, *uiReadonly),
		ReadHeaderTimeout: 5 * time.Second,
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	go func() {
		log.Printf("kiba-gateway listening on %s -> shards=%v rf=%d ui-readonly=%v", *addr, shardAddrs, coord.ReplicationFactor(), *uiReadonly)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("server error: %v", err)
		}
	}()

	<-ctx.Done()
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = srv.Shutdown(shutdownCtx)
}
