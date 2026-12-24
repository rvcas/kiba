package main

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"hash/fnv"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/rvcas/kiba/internal/cluster"
	"github.com/rvcas/kiba/internal/coldstore"
	"github.com/rvcas/kiba/internal/metrics"
	"github.com/rvcas/kiba/internal/otlp"
	"github.com/rvcas/kiba/internal/shard"
	"github.com/rvcas/kiba/internal/tail"
	"github.com/rvcas/kiba/internal/ui"
	"github.com/rvcas/kiba/internal/wire"
)

var errBodyTooLarge = errors.New("request body exceeds maximum allowed size")

type gatewayConfig struct {
	uiReadonly         bool
	adminToken         string
	ingestToken        string
	queryToken         string
	disablePublicAdmin bool
	tailHub            *tail.Hub
	tailPump           *cluster.TailPump
}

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
	je.TimestampNS = ts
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

func readRequestBody(w http.ResponseWriter, r *http.Request, limit int64) ([]byte, error) {
	r.Body = http.MaxBytesReader(w, r.Body, limit)
	var src io.Reader = r.Body
	if strings.EqualFold(strings.TrimSpace(r.Header.Get("Content-Encoding")), "gzip") {
		gz, err := gzip.NewReader(r.Body)
		if err != nil {
			var mbe *http.MaxBytesError
			if errors.As(err, &mbe) {
				return nil, errBodyTooLarge
			}
			return nil, err
		}
		defer gz.Close()
		src = gz
	}
	data, err := io.ReadAll(io.LimitReader(src, limit+1))
	if err != nil {
		var mbe *http.MaxBytesError
		if errors.As(err, &mbe) {
			return nil, errBodyTooLarge
		}
		return nil, err
	}
	if int64(len(data)) > limit {
		return nil, errBodyTooLarge
	}
	return data, nil
}

func writeReadError(w http.ResponseWriter, err error) {
	if errors.Is(err, errBodyTooLarge) {
		writeJSON(w, http.StatusRequestEntityTooLarge, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func parseTokenSet(raw string) []string {
	if raw == "" {
		return nil
	}
	var out []string
	for _, part := range strings.Split(raw, ",") {
		if t := strings.TrimSpace(part); t != "" {
			out = append(out, t)
		}
	}
	return out
}

func tokensMatch(allowed []string, candidate string) bool {
	if candidate == "" {
		return false
	}
	matched := false
	for _, tok := range allowed {
		if subtle.ConstantTimeCompare([]byte(candidate), []byte(tok)) == 1 {
			matched = true
		}
	}
	return matched
}

func extractRequestToken(r *http.Request, allowQueryParam bool) string {
	auth := r.Header.Get("Authorization")
	if len(auth) >= 7 && strings.EqualFold(auth[:7], "Bearer ") {
		if tok := strings.TrimSpace(auth[7:]); tok != "" {
			return tok
		}
	}
	if key := strings.TrimSpace(r.Header.Get("X-API-Key")); key != "" {
		return key
	}
	if allowQueryParam {
		if tok := strings.TrimSpace(r.URL.Query().Get("token")); tok != "" {
			return tok
		}
	}
	return ""
}

func makeTokenGuard(tokens []string, scope string, allowQueryParam bool) func(http.HandlerFunc) http.HandlerFunc {
	if len(tokens) == 0 {
		return func(next http.HandlerFunc) http.HandlerFunc { return next }
	}
	return func(next http.HandlerFunc) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			tok := extractRequestToken(r, allowQueryParam)
			if tok == "" {
				w.Header().Set("WWW-Authenticate", `Bearer realm="kiba"`)
				writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "missing " + scope + " bearer token or X-API-Key"})
				return
			}
			if !tokensMatch(tokens, tok) {
				w.Header().Set("WWW-Authenticate", `Bearer realm="kiba"`)
				writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "invalid " + scope + " token"})
				return
			}
			next(w, r)
		}
	}
}

func makeAdminGuard(cfg gatewayConfig) func(http.HandlerFunc) http.HandlerFunc {
	allowed := parseTokenSet(cfg.adminToken)
	return func(next http.HandlerFunc) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			if cfg.disablePublicAdmin {
				writeJSON(w, http.StatusForbidden, map[string]string{"error": "admin endpoints are disabled on this listener"})
				return
			}
			if len(allowed) > 0 {
				auth := r.Header.Get("Authorization")
				if !strings.HasPrefix(auth, "Bearer ") {
					writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "missing bearer admin token"})
					return
				}
				tok := strings.TrimSpace(strings.TrimPrefix(auth, "Bearer "))
				if tok == "" {
					writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "missing bearer admin token"})
					return
				}
				if !tokensMatch(allowed, tok) {
					writeJSON(w, http.StatusForbidden, map[string]string{"error": "invalid admin token"})
					return
				}
			} else if cfg.uiReadonly {
				writeJSON(w, http.StatusForbidden, map[string]string{"error": "admin endpoints are disabled in readonly mode"})
				return
			}
			next(w, r)
		}
	}
}

func registerAdminRoutes(mux *http.ServeMux, coord *cluster.Coordinator, guard func(http.HandlerFunc) http.HandlerFunc) {
	mux.HandleFunc("POST /v1/admin/flush", guard(func(w http.ResponseWriter, _ *http.Request) {
		if err := coord.FlushAll(); err != nil {
			writeJSON(w, http.StatusBadGateway, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]string{"status": "flushed"})
	}))

	mux.HandleFunc("POST /v1/admin/compact", guard(func(w http.ResponseWriter, _ *http.Request) {
		counts, err := coord.CompactAll()
		if err != nil {
			writeJSON(w, http.StatusBadGateway, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"status": "compacted", "compacted_per_shard": counts})
	}))

	// POST /v1/admin/rebalance migrates historical virtual buckets across newly added shards
	// and repairs under-replicated virtual buckets after node recovery.
	mux.HandleFunc("POST /v1/admin/rebalance", guard(func(w http.ResponseWriter, _ *http.Request) {
		rc := http.NewResponseController(w)
		_ = rc.SetWriteDeadline(time.Now().Add(5 * time.Minute))
		res, err := coord.Rebalance()
		if err != nil {
			writeJSON(w, http.StatusBadGateway, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, res)
	}))

	// POST /v1/admin/drain migrates data off departing shards [target_shards..N) before scale-down.
	mux.HandleFunc("POST /v1/admin/drain", guard(func(w http.ResponseWriter, r *http.Request) {
		rc := http.NewResponseController(w)
		_ = rc.SetWriteDeadline(time.Now().Add(5 * time.Minute))
		body, err := readRequestBody(w, r, 1<<20)
		if err != nil {
			writeReadError(w, err)
			return
		}
		var req struct {
			TargetShards int `json:"target_shards"`
		}
		if err := json.Unmarshal(bytes.TrimSpace(body), &req); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		if req.TargetShards < 1 || req.TargetShards >= coord.ShardCount() {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "target_shards must be between 1 and shard_count-1"})
			return
		}
		res, err := coord.Drain(req.TargetShards)
		if err != nil {
			writeJSON(w, http.StatusBadGateway, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, res)
	}))

	// POST /v1/admin/tier offloads eligible immutable segments across shards to cold object storage.
	mux.HandleFunc("POST /v1/admin/tier", guard(func(w http.ResponseWriter, r *http.Request) {
		rc := http.NewResponseController(w)
		_ = rc.SetWriteDeadline(time.Now().Add(5 * time.Minute))
		body, err := readRequestBody(w, r, 1<<20)
		if err != nil {
			writeReadError(w, err)
			return
		}
		var req struct {
			OlderThanNS int64 `json:"older_than_ns"`
			ForceAll    bool  `json:"force_all"`
		}
		if trimmed := bytes.TrimSpace(body); len(trimmed) > 0 {
			if err := json.Unmarshal(trimmed, &req); err != nil {
				writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
				return
			}
		} else {
			req.ForceAll = true
		}
		perShard, err := coord.TierAll(req.OlderThanNS, req.ForceAll)
		if err != nil {
			writeJSON(w, http.StatusBadGateway, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"status": "tiered", "per_shard": perShard})
	}))
}

func newAdminHandler(coord *cluster.Coordinator, adminToken string) http.Handler {
	mux := http.NewServeMux()
	registerAdminRoutes(mux, coord, makeAdminGuard(gatewayConfig{adminToken: adminToken}))
	return mux
}

func newHTTPHandler(coord *cluster.Coordinator, reg *metrics.Registry) http.Handler {
	return newHTTPHandlerWithOpts(coord, reg, false)
}

func newHTTPHandlerWithOpts(coord *cluster.Coordinator, reg *metrics.Registry, uiReadonly bool) http.Handler {
	return newHTTPHandlerWithConfig(coord, reg, gatewayConfig{uiReadonly: uiReadonly})
}

func newHTTPHandlerWithConfig(coord *cluster.Coordinator, reg *metrics.Registry, cfg gatewayConfig) http.Handler {
	if reg == nil {
		reg = metrics.NewRegistry()
	}
	mux := http.NewServeMux()
	ingestGuard := makeTokenGuard(parseTokenSet(cfg.ingestToken), "ingest", false)
	queryGuard := makeTokenGuard(parseTokenSet(cfg.queryToken), "query", false)
	tailQueryGuard := makeTokenGuard(parseTokenSet(cfg.queryToken), "query", true)

	mux.HandleFunc("GET /livez", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{
			"status":  "ok",
			"service": "kiba-gateway",
		})
	})

	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		shards := coord.HealthWithTimeout(1 * time.Second)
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
		reg.WritePrometheus(w, coord.HealthWithTimeout(1*time.Second))
	})

	// POST /v1/ingest accepts either a JSON array of events or newline-delimited JSON (NDJSON).
	mux.HandleFunc("POST /v1/ingest", ingestGuard(func(w http.ResponseWriter, r *http.Request) {
		body, err := readRequestBody(w, r, 64<<20)
		if err != nil {
			reg.RecordIngest("kiba", 0, err)
			writeReadError(w, err)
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
		if cfg.tailPump == nil {
			cfg.tailHub.Publish(wireEvents)
		}
		writeJSON(w, http.StatusOK, res)
	}))

	handleOTLP := func(
		protocol string,
		decodeJSON func([]byte) ([]wire.IngestEvent, error),
		decodeProto func([]byte) ([]wire.IngestEvent, error),
	) http.HandlerFunc {
		return ingestGuard(func(w http.ResponseWriter, r *http.Request) {
			isProto := otlp.IsProtobufContentType(r.Header.Get("Content-Type"))
			body, err := readRequestBody(w, r, 64<<20)
			if err != nil {
				reg.RecordIngest(protocol, 0, err)
				writeReadError(w, err)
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
				if cfg.tailPump == nil {
					cfg.tailHub.Publish(events)
				}
			}
			if isProto {
				// Empty Export*ServiceResponse protobuf message (0 bytes = full success).
				w.Header().Set("Content-Type", "application/x-protobuf")
				w.WriteHeader(http.StatusOK)
				return
			}
			writeJSON(w, http.StatusOK, map[string]any{"partialSuccess": map[string]any{}})
		})
	}

	// OpenTelemetry OTLP/HTTP endpoints supporting both application/x-protobuf and application/json (+ gzip).
	mux.HandleFunc("POST /v1/logs", handleOTLP("otlp_logs", otlp.DecodeLogs, otlp.DecodeLogsProto))
	mux.HandleFunc("POST /v1/traces", handleOTLP("otlp_traces", otlp.DecodeTraces, otlp.DecodeTracesProto))
	mux.HandleFunc("POST /v1/metrics", handleOTLP("otlp_metrics", otlp.DecodeMetrics, otlp.DecodeMetricsProto))

	writeQueryErr := func(w http.ResponseWriter, err error) {
		var srvErr *wire.ServerError
		if errors.As(err, &srvErr) {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		if strings.Contains(strings.ToLower(err.Error()), "quorum") || strings.Contains(strings.ToLower(err.Error()), "unavailable") {
			writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusBadGateway, map[string]string{"error": err.Error()})
	}

	// POST /v1/query accepts raw KQL DSL (text/plain) or {"dsl":"...", "now_ns":...}.
	mux.HandleFunc("POST /v1/query", queryGuard(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		body, err := readRequestBody(w, r, 1<<20)
		if err != nil {
			reg.RecordQuery("dsl", time.Since(start), 0, wire.ScanStats{}, err)
			writeReadError(w, err)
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
			writeQueryErr(w, err)
			return
		}
		reg.RecordQuery("dsl", time.Since(start), resp.MatchedRows, resp.Stats, nil)
		writeJSON(w, http.StatusOK, resp)
	}))

	// POST /v1/query/plan accepts canonical KPLN v1 binary plans directly from SDKs (zero parsing!).
	mux.HandleFunc("POST /v1/query/plan", queryGuard(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		planBytes, err := readRequestBody(w, r, 1<<20)
		if err != nil {
			reg.RecordQuery("plan", time.Since(start), 0, wire.ScanStats{}, err)
			writeReadError(w, err)
			return
		}
		if len(planBytes) == 0 {
			reg.RecordQuery("plan", time.Since(start), 0, wire.ScanStats{}, io.EOF)
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "empty KPLN plan body"})
			return
		}
		resp, err := coord.QueryPlan(planBytes)
		if err != nil {
			reg.RecordQuery("plan", time.Since(start), 0, wire.ScanStats{}, err)
			writeQueryErr(w, err)
			return
		}
		reg.RecordQuery("plan", time.Since(start), resp.MatchedRows, resp.Stats, nil)
		writeJSON(w, http.StatusOK, resp)
	}))

	registerAdminRoutes(mux, coord, makeAdminGuard(cfg))

	// GET /v1/ui/status returns live shard health, 64-vbucket placement ring, gateway counters, and UI read-only mode.
	mux.HandleFunc("GET /v1/ui/status", queryGuard(func(w http.ResponseWriter, _ *http.Request) {
		shards := coord.HealthWithTimeout(1 * time.Second)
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
			"readonly":           cfg.uiReadonly,
			"replication_factor": coord.ReplicationFactor(),
			"shards":             shards,
			"ring":               ring,
			"metrics":            reg.Snapshot(),
		})
	}))

	// GET /v1/fields returns read-only observed-field metadata harvested from segments and memtable.
	mux.HandleFunc("GET /v1/fields", queryGuard(func(w http.ResponseWriter, _ *http.Request) {
		fields, err := coord.Fields()
		if err != nil {
			writeJSON(w, http.StatusBadGateway, map[string]string{"error": err.Error()})
			return
		}
		if fields == nil {
			fields = []wire.FieldSummary{}
		}
		writeJSON(w, http.StatusOK, map[string]any{"fields": fields})
	}))

	// GET /v1/tail streams newly ingested events in real time via Server-Sent Events (SSE).
	mux.HandleFunc("GET /v1/tail", tailQueryGuard(func(w http.ResponseWriter, r *http.Request) {
		if cfg.tailHub == nil {
			writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "live tail is not enabled"})
			return
		}
		flusher, ok := w.(http.Flusher)
		if !ok {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "streaming unsupported"})
			return
		}
		q := r.URL.Query()
		var minSev uint8
		if rawSev := strings.TrimSpace(q.Get("min_sev")); rawSev != "" {
			if n, err := strconv.Atoi(rawSev); err == nil && n > 0 && n <= 255 {
				minSev = uint8(n)
			}
		}
		filter := tail.Filter{
			Service: q.Get("service"),
			Kind:    q.Get("kind"),
			MinSev:  minSev,
			TraceID: q.Get("trace_id"),
			Query:   q.Get("q"),
		}

		// Disable server write deadline so long-lived SSE streams stay open past WriteTimeout.
		_ = http.NewResponseController(w).SetWriteDeadline(time.Time{})

		w.Header().Set("Content-Type", "text/event-stream")
		w.Header().Set("Cache-Control", "no-cache")
		w.Header().Set("Connection", "keep-alive")
		w.Header().Set("X-Accel-Buffering", "no")
		w.WriteHeader(http.StatusOK)

		ch, cancel := cfg.tailHub.Subscribe(filter)
		defer cancel()
		if cfg.tailPump != nil {
			cfg.tailPump.EnsureSynced()
		}

		_, _ = io.WriteString(w, ": connected\n\nevent: ready\ndata: {}\n\n")
		flusher.Flush()

		ticker := time.NewTicker(15 * time.Second)
		defer ticker.Stop()

		ctx := r.Context()
		for {
			select {
			case <-ctx.Done():
				return
			case ev, open := <-ch:
				if !open {
					return
				}
				payload, err := json.Marshal(ev)
				if err != nil {
					continue
				}
				_, _ = io.WriteString(w, "event: kiba\ndata: ")
				_, _ = w.Write(payload)
				_, _ = io.WriteString(w, "\n\n")
				flusher.Flush()
			case <-ticker.C:
				_, _ = io.WriteString(w, ": keepalive\n\n")
				flusher.Flush()
			}
		}
	}))

	// Embedded Vite+ React observability workbench served at GET / (zero external runtime deps).
	mux.Handle("GET /", ui.Handler())

	return mux
}

func main() {
	addr := flag.String("addr", ":8080", "HTTP listen address")
	grpcAddr := flag.String("grpc-addr", ":4317", "OTLP/gRPC listen address (empty disables gRPC server)")
	adminAddr := flag.String("admin-addr", "", "Optional dedicated HTTP listen address for /v1/admin/* (disables admin routes on -addr)")
	adminToken := flag.String("admin-token", os.Getenv("KIBA_ADMIN_TOKEN"), "Optional bearer token(s) (comma-separated) required for POST /v1/admin/* (env KIBA_ADMIN_TOKEN)")
	ingestToken := flag.String("ingest-token", os.Getenv("KIBA_INGEST_TOKEN"), "Optional bearer/API-key token(s) (comma-separated) required for ingest endpoints & OTLP/gRPC (env KIBA_INGEST_TOKEN)")
	queryToken := flag.String("query-token", os.Getenv("KIBA_QUERY_TOKEN"), "Optional bearer/API-key token(s) (comma-separated) required for query, fields, status & tail (env KIBA_QUERY_TOKEN)")
	shardsFlag := flag.String("shards", "127.0.0.1:9100", "Comma-separated Odin shard host:port addresses")
	rf := flag.Int("rf", 1, "Replication factor per virtual bucket (1..N)")
	timeout := flag.Duration("timeout", 15*time.Second, "Per-shard RPC timeout")
	uiReadonly := flag.Bool("ui-readonly", false, "Hide destructive admin actions and block unauthenticated /v1/admin/* requests")
	coldProxyAddr := flag.String("cold-proxy-addr", "", "Optional loopback HTTP/1.1 object-store bridge address (e.g. 127.0.0.1:9200)")
	coldDir := flag.String("cold-dir", "", "Local filesystem root for coldstore HTTP bridge (used when -s3-bucket is empty)")
	s3Bucket := flag.String("s3-bucket", "", "S3/GCS/R2/MinIO bucket for coldstore HTTP bridge")
	s3Prefix := flag.String("s3-prefix", "", "Optional object key prefix for coldstore S3 bucket")
	s3Region := flag.String("s3-region", "", "AWS region for coldstore S3 bucket")
	s3Endpoint := flag.String("s3-endpoint", "", "Custom S3 endpoint URL (for MinIO, GCS S3-interop, Cloudflare R2)")
	s3PathStyle := flag.Bool("s3-path-style", false, "Use path-style S3 addressing (required for MinIO)")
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

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	reg := metrics.NewRegistry()
	tailHub := tail.NewHub()
	tailPump := coord.StartTailPump(ctx, tailHub, 100*time.Millisecond)
	srv := &http.Server{
		Addr: *addr,
		Handler: newHTTPHandlerWithConfig(coord, reg, gatewayConfig{
			uiReadonly:         *uiReadonly,
			adminToken:         *adminToken,
			ingestToken:        *ingestToken,
			queryToken:         *queryToken,
			disablePublicAdmin: *adminAddr != "",
			tailHub:            tailHub,
			tailPump:           tailPump,
		}),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       30 * time.Second,
		WriteTimeout:      60 * time.Second,
		IdleTimeout:       120 * time.Second,
	}

	var adminSrv *http.Server
	if *adminAddr != "" {
		adminSrv = &http.Server{
			Addr:              *adminAddr,
			Handler:           newAdminHandler(coord, *adminToken),
			ReadHeaderTimeout: 5 * time.Second,
			ReadTimeout:       30 * time.Second,
			WriteTimeout:      5 * time.Minute,
			IdleTimeout:       120 * time.Second,
		}
	}

	var coldSrv *http.Server
	if *coldProxyAddr != "" {
		var store coldstore.Store
		switch {
		case *s3Bucket != "":
			s3s, serr := coldstore.NewS3Store(context.Background(), coldstore.S3Config{
				Bucket:       *s3Bucket,
				Prefix:       *s3Prefix,
				Region:       *s3Region,
				Endpoint:     *s3Endpoint,
				UsePathStyle: *s3PathStyle,
			})
			if serr != nil {
				log.Fatalf("coldstore S3 init failed: %v", serr)
			}
			store = s3s
		case *coldDir != "":
			fss, ferr := coldstore.NewFSStore(*coldDir)
			if ferr != nil {
				log.Fatalf("coldstore FS init failed: %v", ferr)
			}
			store = fss
		default:
			log.Fatalf("-cold-proxy-addr requires either -s3-bucket or -cold-dir")
		}
		coldSrv = &http.Server{
			Addr:              *coldProxyAddr,
			Handler:           coldstore.NewHTTPBridge(store),
			ReadHeaderTimeout: 5 * time.Second,
			ReadTimeout:       60 * time.Second,
			WriteTimeout:      60 * time.Second,
			IdleTimeout:       120 * time.Second,
		}
	}

	var (
		grpcSrv *otlp.GRPCServer
		grpcLis net.Listener
	)
	if *grpcAddr != "" {
		lis, err := net.Listen("tcp", *grpcAddr)
		if err != nil {
			log.Fatalf("OTLP/gRPC listen %s failed: %v", *grpcAddr, err)
		}
		grpcLis = lis
		grpcSrv = otlp.NewGRPCServerWithAuth(func(protocol string, events []wire.IngestEvent) error {
			res, err := coord.Ingest(events)
			if err != nil {
				reg.RecordIngest(protocol, 0, err)
				return err
			}
			reg.RecordIngest(protocol, res.TotalWritten, nil)
			return nil
		}, parseTokenSet(*ingestToken))
	}

	go func() {
		log.Printf("kiba-gateway listening on %s -> shards=%v rf=%d grpc-addr=%q ui-readonly=%v admin-addr=%q ingest-auth=%v query-auth=%v admin-auth=%v tail=shard-backed",
			*addr, shardAddrs, coord.ReplicationFactor(), *grpcAddr, *uiReadonly, *adminAddr,
			len(parseTokenSet(*ingestToken)) > 0, len(parseTokenSet(*queryToken)) > 0, len(parseTokenSet(*adminToken)) > 0)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("server error: %v", err)
		}
	}()
	if grpcSrv != nil {
		go func() {
			log.Printf("kiba-gateway OTLP/gRPC listening on %s", grpcLis.Addr().String())
			if err := grpcSrv.Serve(grpcLis); err != nil {
				log.Printf("OTLP/gRPC server stopped: %v", err)
			}
		}()
	}
	if adminSrv != nil {
		go func() {
			log.Printf("kiba-gateway admin listener on %s", *adminAddr)
			if err := adminSrv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
				log.Fatalf("admin server error: %v", err)
			}
		}()
	}
	if coldSrv != nil {
		go func() {
			log.Printf("kiba-gateway coldstore HTTP/Range bridge on %s", *coldProxyAddr)
			if err := coldSrv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
				log.Fatalf("coldstore bridge error: %v", err)
			}
		}()
	}

	<-ctx.Done()
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = srv.Shutdown(shutdownCtx)
	if adminSrv != nil {
		_ = adminSrv.Shutdown(shutdownCtx)
	}
	if coldSrv != nil {
		_ = coldSrv.Shutdown(shutdownCtx)
	}
	if grpcSrv != nil {
		done := make(chan struct{})
		go func() {
			grpcSrv.GracefulStop()
			close(done)
		}()
		select {
		case <-done:
		case <-shutdownCtx.Done():
			grpcSrv.Stop()
		}
	}
}
