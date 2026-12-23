package main

import (
	"bufio"
	"bytes"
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

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func newHTTPHandler(coord *cluster.Coordinator) http.Handler {
	mux := http.NewServeMux()

	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		shards := coord.Health()
		allHealthy := true
		for _, s := range shards {
			if !s.Healthy {
				allHealthy = false
			}
		}
		status := "ok"
		code := http.StatusOK
		if !allHealthy {
			status = "degraded"
			code = http.StatusServiceUnavailable
		}
		writeJSON(w, code, map[string]any{
			"status":  status,
			"service": "kiba-gateway",
			"shards":  shards,
		})
	})

	// POST /v1/ingest accepts either a JSON array of events or newline-delimited JSON (NDJSON).
	mux.HandleFunc("POST /v1/ingest", func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(io.LimitReader(r.Body, 64<<20))
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		trimmed := bytes.TrimSpace(body)
		if len(trimmed) == 0 {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "empty ingest body"})
			return
		}

		var wireEvents []wire.IngestEvent
		if trimmed[0] == '[' {
			var list []jsonEvent
			if err := json.Unmarshal(trimmed, &list); err != nil {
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
					writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
					return
				}
				wireEvents = append(wireEvents, toWireEvent(je))
			}
			if err := sc.Err(); err != nil {
				writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
				return
			}
		}

		res, err := coord.Ingest(wireEvents)
		if err != nil {
			writeJSON(w, http.StatusBadGateway, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, res)
	})

	// POST /v1/query accepts raw KQL DSL (text/plain) or {"dsl":"...", "now_ns":...}.
	mux.HandleFunc("POST /v1/query", func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
		if err != nil {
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
				writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
				return
			}
			dsl = req.DSL
			if req.NowNS != 0 {
				nowNS = req.NowNS
			}
		}
		if strings.TrimSpace(dsl) == "" {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "empty query DSL"})
			return
		}

		resp, err := coord.QueryDSL(dsl, nowNS)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, resp)
	})

	// POST /v1/query/plan accepts canonical KPLN v1 binary plans directly from SDKs (zero parsing!).
	mux.HandleFunc("POST /v1/query/plan", func(w http.ResponseWriter, r *http.Request) {
		planBytes, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
		if err != nil || len(planBytes) == 0 {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "empty KPLN plan body"})
			return
		}
		resp, err := coord.QueryPlan(planBytes)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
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

	return mux
}

func main() {
	addr := flag.String("addr", ":8080", "HTTP listen address")
	shardsFlag := flag.String("shards", "127.0.0.1:9100", "Comma-separated Odin shard host:port addresses")
	timeout := flag.Duration("timeout", 15*time.Second, "Per-shard RPC timeout")
	flag.Parse()

	var shardAddrs []string
	for _, s := range strings.Split(*shardsFlag, ",") {
		if t := strings.TrimSpace(s); t != "" {
			shardAddrs = append(shardAddrs, t)
		}
	}

	coord, err := cluster.NewCoordinator(shardAddrs, *timeout)
	if err != nil {
		log.Fatalf("coordinator init failed: %v", err)
	}
	defer coord.Close()

	srv := &http.Server{
		Addr:              *addr,
		Handler:           newHTTPHandler(coord),
		ReadHeaderTimeout: 5 * time.Second,
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	go func() {
		log.Printf("kiba-gateway listening on %s -> shards=%v", *addr, shardAddrs)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("server error: %v", err)
		}
	}()

	<-ctx.Done()
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = srv.Shutdown(shutdownCtx)
}
