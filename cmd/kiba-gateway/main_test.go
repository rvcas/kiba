package main

import (
	"bytes"
	"compress/gzip"
	"encoding/binary"
	"encoding/json"
	"io"
	"math"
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

func pbTag(dst []byte, field uint32, wt uint8) []byte {
	return binary.AppendUvarint(dst, uint64(field)<<3|uint64(wt))
}
func pbVar(field uint32, v uint64) []byte { return binary.AppendUvarint(pbTag(nil, field, 0), v) }
func pbF64(field uint32, v uint64) []byte { return binary.LittleEndian.AppendUint64(pbTag(nil, field, 1), v) }
func pbDbl(field uint32, v float64) []byte { return pbF64(field, math.Float64bits(v)) }
func pbLen(field uint32, b []byte) []byte {
	out := binary.AppendUvarint(pbTag(nil, field, 2), uint64(len(b)))
	return append(out, b...)
}
func pbStr(field uint32, s string) []byte { return pbLen(field, []byte(s)) }
func pbJoin(parts ...[]byte) []byte {
	var out []byte
	for _, p := range parts {
		out = append(out, p...)
	}
	return out
}
func pbKVStr(k, v string) []byte { return pbJoin(pbStr(1, k), pbLen(2, pbStr(1, v))) }

func TestGatewayOTLPProtobufAndMetricsEndToEnd(t *testing.T) {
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

	// 1. Send gzip-compressed OTLP/HTTP Protobuf log to POST /v1/logs.
	res := pbLen(1, pbKVStr("service.name", "billing"))
	logRec := pbJoin(
		pbF64(1, 1735000010000000000),
		pbVar(2, 17),
		pbLen(5, pbStr(1, "fatal deadlock-proto-9 on shard")),
	)
	logsPB := pbLen(1, pbJoin(pbLen(1, res), pbLen(2, pbLen(2, logRec))))

	var gzBuf bytes.Buffer
	gzw := gzip.NewWriter(&gzBuf)
	_, _ = gzw.Write(logsPB)
	_ = gzw.Close()

	req, _ := http.NewRequest(http.MethodPost, ts.URL+"/v1/logs", &gzBuf)
	req.Header.Set("Content-Type", "application/x-protobuf")
	req.Header.Set("Content-Encoding", "gzip")
	resp, err := http.DefaultClient.Do(req)
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("POST /v1/logs protobuf failed: err=%v resp=%v", err, resp)
	}
	if ct := resp.Header.Get("Content-Type"); !strings.Contains(ct, "application/x-protobuf") {
		t.Fatalf("expected application/x-protobuf response Content-Type, got %q", ct)
	}
	_ = resp.Body.Close()

	// 2. Send OTLP/HTTP Protobuf metric (Histogram) to POST /v1/metrics.
	dpHist := pbJoin(
		pbF64(3, 1735000011000000000),
		pbF64(4, 2),
		pbDbl(5, 600.0),
		pbDbl(11, 200.0),
		pbDbl(12, 400.0),
	)
	metricPB := pbJoin(
		pbStr(1, "http.server.duration"),
		pbStr(3, "ms"),
		pbLen(9, pbLen(1, dpHist)),
	)
	metricsReqPB := pbLen(1, pbJoin(pbLen(1, res), pbLen(2, pbLen(2, metricPB))))

	resp, err = http.Post(ts.URL+"/v1/metrics", "application/x-protobuf", bytes.NewReader(metricsReqPB))
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("POST /v1/metrics protobuf failed: err=%v resp=%v", err, resp)
	}
	_ = resp.Body.Close()

	// 3. Flush to immutable .kseg and run trigram ~= log search + OTLP metric KQL query.
	resp, err = http.Post(ts.URL+"/v1/admin/flush", "application/json", nil)
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("flush failed: err=%v resp=%v", err, resp)
	}
	_ = resp.Body.Close()

	qLog := `{"dsl": "@all | body ~= \"deadlock-proto-9\" | take(5)", "now_ns": 1735000100000000000}`
	resp, err = http.Post(ts.URL+"/v1/query", "application/json", strings.NewReader(qLog))
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("trigram query failed: err=%v resp=%v", err, resp)
	}
	var qrLog cluster.QueryResponse
	_ = json.NewDecoder(resp.Body).Decode(&qrLog)
	_ = resp.Body.Close()
	if qrLog.MatchedRows != 1 || len(qrLog.Rows) != 1 {
		t.Fatalf("expected 1 protobuf log match via trigram ~=, got %+v", qrLog)
	}

	qMet := `{"dsl": "@all | kind == metric && metric.name == \"http.server.duration\" | by(service) -> avg(value), max(max)", "now_ns": 1735000100000000000}`
	resp, err = http.Post(ts.URL+"/v1/query", "application/json", strings.NewReader(qMet))
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("metric query failed: err=%v resp=%v", err, resp)
	}
	var qrMet cluster.QueryResponse
	_ = json.NewDecoder(resp.Body).Decode(&qrMet)
	_ = resp.Body.Close()
	if qrMet.MatchedRows != 1 || len(qrMet.AggRows) != 1 || qrMet.AggRows[0].Values[0] != 300.0 || qrMet.AggRows[0].Values[1] != 400.0 {
		t.Fatalf("unexpected OTLP protobuf metric query result: %+v", qrMet)
	}

	// 4. Verify Prometheus /metrics tracks otlp_logs and otlp_metrics counters.
	mResp, err := http.Get(ts.URL + "/metrics")
	if err != nil {
		t.Fatalf("GET /metrics failed: %v", err)
	}
	defer mResp.Body.Close()
	rawM, _ := io.ReadAll(mResp.Body)
	mText := string(rawM)
	for _, want := range []string{
		`kiba_gateway_ingest_events_total{protocol="otlp_logs"} 1`,
		`kiba_gateway_ingest_events_total{protocol="otlp_metrics"} 1`,
		`kiba_gateway_queries_total{type="dsl"} 2`,
	} {
		if !strings.Contains(mText, want) {
			t.Fatalf("GET /metrics missing %q\nOutput:\n%s", want, mText)
		}
	}
}

func TestGatewayEmbeddedUIAndStatus(t *testing.T) {
	coord, err := cluster.NewCoordinatorWithRF([]string{"127.0.0.1:1", "127.0.0.1:2"}, 2, 100*time.Millisecond)
	if err != nil {
		t.Fatalf("NewCoordinatorWithRF: %v", err)
	}
	defer coord.Close()

	reg := metrics.NewRegistry()
	ts := httptest.NewServer(newHTTPHandlerWithOpts(coord, reg, true))
	defer ts.Close()

	resp, err := http.Get(ts.URL + "/")
	if err != nil {
		t.Fatalf("GET /: %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 on GET /, got %d", resp.StatusCode)
	}
	if ct := resp.Header.Get("Content-Type"); !strings.Contains(ct, "text/html") {
		t.Fatalf("expected text/html on GET /, got %q", ct)
	}
	if !strings.Contains(string(body), `<div id="root"></div>`) {
		t.Fatalf("expected built Vite+ UI HTML with root div on GET /, got: %s", string(body))
	}

	// Ensure API routes and missing assets/dotfiles return 404 instead of SPA index.html.
	for _, tc := range []struct {
		path   string
		wantCT string
	}{
		{"/v1/nonexistent", "application/json"},
		{"/assets/missing.js", "text/plain"},
		{"/.gitkeep", "text/plain"},
	} {
		nr, err := http.Get(ts.URL + tc.path)
		if err != nil {
			t.Fatalf("GET %s: %v", tc.path, err)
		}
		_ = nr.Body.Close()
		if nr.StatusCode != http.StatusNotFound {
			t.Fatalf("GET %s status=%d, want 404", tc.path, nr.StatusCode)
		}
		if ct := nr.Header.Get("Content-Type"); !strings.Contains(ct, tc.wantCT) {
			t.Fatalf("GET %s Content-Type=%q, want substring %q", tc.path, ct, tc.wantCT)
		}
	}

	sResp, err := http.Get(ts.URL + "/v1/ui/status")
	if err != nil {
		t.Fatalf("GET /v1/ui/status: %v", err)
	}
	defer sResp.Body.Close()
	if sResp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 on GET /v1/ui/status, got %d", sResp.StatusCode)
	}
	var st struct {
		Readonly          bool    `json:"readonly"`
		ReplicationFactor int     `json:"replication_factor"`
		Ring              [][]int `json:"ring"`
	}
	if err := json.NewDecoder(sResp.Body).Decode(&st); err != nil {
		t.Fatalf("decode /v1/ui/status: %v", err)
	}
	if !st.Readonly {
		t.Fatalf("expected readonly=true when uiReadonly enabled")
	}
	if st.ReplicationFactor != 2 {
		t.Fatalf("expected replication_factor=2, got %d", st.ReplicationFactor)
	}
	if len(st.Ring) != 64 {
		t.Fatalf("expected 64 vbuckets in ring, got %d", len(st.Ring))
	}
	for vb, owners := range st.Ring {
		if len(owners) != 2 || owners[0] == owners[1] {
			t.Fatalf("unexpected owners for vbucket %d: %v", vb, owners)
		}
	}
}

func TestGatewayReadonlyAndAdminTokenAuth(t *testing.T) {
	coord, err := cluster.NewCoordinatorWithRF([]string{"127.0.0.1:1", "127.0.0.1:2"}, 1, 50*time.Millisecond)
	if err != nil {
		t.Fatalf("NewCoordinatorWithRF: %v", err)
	}
	defer coord.Close()
	reg := metrics.NewRegistry()

	// 1. Readonly without admin token blocks all /v1/admin/* with 403.
	roSrv := httptest.NewServer(newHTTPHandlerWithConfig(coord, reg, gatewayConfig{uiReadonly: true}))
	defer roSrv.Close()
	for _, path := range []string{"/v1/admin/flush", "/v1/admin/compact", "/v1/admin/rebalance", "/v1/admin/drain"} {
		resp, err := http.Post(roSrv.URL+path, "application/json", strings.NewReader(`{"target_shards":1}`))
		if err != nil {
			t.Fatalf("POST %s: %v", path, err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusForbidden {
			t.Fatalf("readonly POST %s status=%d, want 403", path, resp.StatusCode)
		}
	}

	// 2. Admin token enforces 401 missing, 403 wrong, and allows matching Bearer token past guard.
	tokSrv := httptest.NewServer(newHTTPHandlerWithConfig(coord, reg, gatewayConfig{
		uiReadonly: true,
		adminToken: "s3cr3t-token",
	}))
	defer tokSrv.Close()

	respNoTok, err := http.Post(tokSrv.URL+"/v1/admin/flush", "application/json", nil)
	if err != nil {
		t.Fatalf("POST no token: %v", err)
	}
	_ = respNoTok.Body.Close()
	if respNoTok.StatusCode != http.StatusUnauthorized {
		t.Fatalf("missing bearer token status=%d, want 401", respNoTok.StatusCode)
	}

	reqBad, _ := http.NewRequest(http.MethodPost, tokSrv.URL+"/v1/admin/flush", nil)
	reqBad.Header.Set("Authorization", "Bearer wrong-token")
	respBad, err := http.DefaultClient.Do(reqBad)
	if err != nil {
		t.Fatalf("POST bad token: %v", err)
	}
	_ = respBad.Body.Close()
	if respBad.StatusCode != http.StatusForbidden {
		t.Fatalf("invalid bearer token status=%d, want 403", respBad.StatusCode)
	}

	// Matching token passes auth guard and reaches handler validation (400 for bad target_shards on drain).
	reqGood, _ := http.NewRequest(http.MethodPost, tokSrv.URL+"/v1/admin/drain", strings.NewReader(`{"target_shards":99}`))
	reqGood.Header.Set("Authorization", "Bearer s3cr3t-token")
	reqGood.Header.Set("Content-Type", "application/json")
	respGood, err := http.DefaultClient.Do(reqGood)
	if err != nil {
		t.Fatalf("POST valid token: %v", err)
	}
	_ = respGood.Body.Close()
	if respGood.StatusCode != http.StatusBadRequest {
		t.Fatalf("valid bearer token drain validation status=%d, want 400", respGood.StatusCode)
	}

	// 3. disablePublicAdmin blocks public listener with 403 even with valid token.
	pubDisabled := httptest.NewServer(newHTTPHandlerWithConfig(coord, reg, gatewayConfig{
		adminToken:         "s3cr3t-token",
		disablePublicAdmin: true,
	}))
	defer pubDisabled.Close()
	reqDis, _ := http.NewRequest(http.MethodPost, pubDisabled.URL+"/v1/admin/flush", nil)
	reqDis.Header.Set("Authorization", "Bearer s3cr3t-token")
	respDis, err := http.DefaultClient.Do(reqDis)
	if err != nil {
		t.Fatalf("POST disabled public admin: %v", err)
	}
	_ = respDis.Body.Close()
	if respDis.StatusCode != http.StatusForbidden {
		t.Fatalf("disabled public admin status=%d, want 403", respDis.StatusCode)
	}
}

func TestGatewayOversizedBody413(t *testing.T) {
	coord, err := cluster.NewCoordinatorWithRF([]string{"127.0.0.1:1"}, 1, 50*time.Millisecond)
	if err != nil {
		t.Fatalf("NewCoordinatorWithRF: %v", err)
	}
	defer coord.Close()
	ts := httptest.NewServer(newHTTPHandler(coord, metrics.NewRegistry()))
	defer ts.Close()

	oversized := bytes.Repeat([]byte("a"), (1<<20)+16)
	for _, path := range []string{"/v1/query", "/v1/query/plan", "/v1/admin/drain"} {
		resp, err := http.Post(ts.URL+path, "text/plain", bytes.NewReader(oversized))
		if err != nil {
			t.Fatalf("POST %s oversized: %v", path, err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusRequestEntityTooLarge {
			t.Fatalf("POST %s oversized status=%d, want 413", path, resp.StatusCode)
		}
	}
}
