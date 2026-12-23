package main

import (
	"bytes"
	"compress/gzip"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/rvcas/kiba/internal/cluster"
	"github.com/rvcas/kiba/internal/metrics"
)

func pickFreePort(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()
	return addr
}

func findEngineBin() string {
	if p := os.Getenv("KIBA_ENGINE_BIN"); p != "" {
		if _, err := os.Stat(p); err == nil {
			return p
		}
	}
	for _, cand := range []string{"../../bin/kiba-engine", "bin/kiba-engine"} {
		if abs, err := filepath.Abs(cand); err == nil {
			if _, err := os.Stat(abs); err == nil {
				return abs
			}
		}
	}
	return ""
}

func TestGatewayOTLPAndPrometheusMetricsEndToEnd(t *testing.T) {
	engineBin := findEngineBin()
	if engineBin == "" {
		t.Skip("kiba-engine binary not built (run `just test-cluster`)")
	}

	addr := pickFreePort(t)
	dir := t.TempDir()
	cmd := exec.Command(engineBin, "serve", "--addr", addr, "--dir", dir, "--sync", "flush")
	if err := cmd.Start(); err != nil {
		t.Fatalf("start kiba-engine: %v", err)
	}
	defer func() {
		if cmd.Process != nil {
			_ = cmd.Process.Kill()
			_, _ = cmd.Process.Wait()
		}
	}()

	coord, err := cluster.NewCoordinator([]string{addr}, 5*time.Second)
	if err != nil {
		t.Fatalf("NewCoordinator: %v", err)
	}
	defer coord.Close()

	deadline := time.Now().Add(5 * time.Second)
	for {
		if h := coord.Health(); len(h) == 1 && h[0].Healthy {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("shard did not become healthy")
		}
		time.Sleep(25 * time.Millisecond)
	}

	reg := metrics.NewRegistry()
	ts := httptest.NewServer(newHTTPHandler(coord, reg))
	defer ts.Close()

	// 1. Send gzip-compressed OTLP/HTTP JSON logs to POST /v1/logs.
	otlpLogs := `{
		"resourceLogs": [{
			"resource": {
				"attributes": [
					{"key": "service.name", "value": {"stringValue": "checkout"}},
					{"key": "region", "value": {"stringValue": "us-east-1"}}
				]
			},
			"scopeLogs": [{
				"logRecords": [
					{
						"timeUnixNano": "1735000001000000000",
						"severityNumber": 17,
						"body": {"stringValue": "stripe timeout"},
						"attributes": [{"key": "http.status", "value": {"intValue": "502"}}],
						"traceId": "0102030405060708090a0b0c0d0e0f10"
					},
					{
						"timeUnixNano": "1735000002000000000",
						"severityNumber": 9,
						"body": {"stringValue": "order placed"},
						"attributes": [{"key": "http.status", "value": {"intValue": "200"}}]
					}
				]
			}]
		}]
	}`
	var gzBuf bytes.Buffer
	gzw := gzip.NewWriter(&gzBuf)
	_, _ = gzw.Write([]byte(otlpLogs))
	_ = gzw.Close()

	req, _ := http.NewRequest(http.MethodPost, ts.URL+"/v1/logs", &gzBuf)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Content-Encoding", "gzip")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("POST /v1/logs failed: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("POST /v1/logs status=%d, want 200", resp.StatusCode)
	}

	// 2. Send OTLP/HTTP JSON traces to POST /v1/traces.
	otlpTraces := `{
		"resourceSpans": [{
			"resource": {
				"attributes": [{"key": "service.name", "value": {"stringValue": "checkout"}}]
			},
			"scopeSpans": [{
				"spans": [
					{
						"traceId": "0102030405060708090a0b0c0d0e0f10",
						"spanId": "1122334455667788",
						"name": "POST /checkout",
						"kind": 2,
						"startTimeUnixNano": "1735000003000000000",
						"endTimeUnixNano": "1735000003420000000",
						"attributes": [{"key": "http.status", "value": {"intValue": 503}}],
						"status": {"code": 2, "message": "upstream failure"}
					}
				]
			}]
		}]
	}`
	resp, err = http.Post(ts.URL+"/v1/traces", "application/json", strings.NewReader(otlpTraces))
	if err != nil {
		t.Fatalf("POST /v1/traces failed: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("POST /v1/traces status=%d, want 200", resp.StatusCode)
	}

	// 3. Flush to immutable .kseg and run KQL query across both OTLP logs and spans!
	resp, err = http.Post(ts.URL+"/v1/admin/flush", "application/json", nil)
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("flush failed: err=%v resp=%v", err, resp)
	}
	_ = resp.Body.Close()

	qBody := `{"dsl": "@all | service == \"checkout\" && sev >= error | by(service) -> count(), avg(latency_ms)", "now_ns": 1735000100000000000}`
	resp, err = http.Post(ts.URL+"/v1/query", "application/json", strings.NewReader(qBody))
	if err != nil {
		t.Fatalf("POST /v1/query failed: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		raw, _ := io.ReadAll(resp.Body)
		t.Fatalf("POST /v1/query status=%d body=%s", resp.StatusCode, string(raw))
	}
	var qr cluster.QueryResponse
	if err := json.NewDecoder(resp.Body).Decode(&qr); err != nil {
		t.Fatalf("decode query response: %v", err)
	}
	// 1 ERROR log + 1 ERROR span = 2 matched rows!
	if qr.MatchedRows != 2 {
		t.Fatalf("expected 2 ERROR OTLP events (1 log + 1 span), got %d (%+v)", qr.MatchedRows, qr)
	}

	// 4. Scrape GET /metrics and verify Prometheus counters & live shard gauges.
	mResp, err := http.Get(ts.URL + "/metrics")
	if err != nil {
		t.Fatalf("GET /metrics failed: %v", err)
	}
	defer mResp.Body.Close()
	if mResp.StatusCode != http.StatusOK {
		t.Fatalf("GET /metrics status=%d", mResp.StatusCode)
	}
	metricsRaw, _ := io.ReadAll(mResp.Body)
	metricsText := string(metricsRaw)

	for _, want := range []string{
		`kiba_gateway_ingest_events_total{protocol="otlp_logs"} 2`,
		`kiba_gateway_ingest_events_total{protocol="otlp_traces"} 1`,
		`kiba_gateway_queries_total{type="dsl"} 1`,
		`kiba_shard_up{shard="` + addr + `"} 1`,
		`kiba_shard_rows{shard="` + addr + `"} 3`,
	} {
		if !strings.Contains(metricsText, want) {
			t.Fatalf("GET /metrics missing %q\nOutput:\n%s", want, metricsText)
		}
	}
}
