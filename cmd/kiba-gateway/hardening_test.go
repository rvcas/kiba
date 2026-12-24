package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/rvcas/kiba/internal/cluster"
	"github.com/rvcas/kiba/internal/metrics"
	"github.com/rvcas/kiba/internal/tail"
	"github.com/rvcas/kiba/internal/wire"
)

func startEngineForTest(t *testing.T) (addr string, cleanup func()) {
	t.Helper()
	binPath := findEngineBin()
	if binPath == "" {
		t.Skip("kiba-engine binary not built (run `just build-engine`)")
	}
	addr = pickFreePort(t)
	dir := t.TempDir()
	cmd := exec.Command(binPath, "serve", "--addr", addr, "--dir", dir, "--sync", "none")
	if err := cmd.Start(); err != nil {
		t.Fatalf("start kiba-engine failed: %v", err)
	}
	deadline := time.Now().Add(5 * time.Second)
	ready := false
	for time.Now().Before(deadline) {
		cl := wire.NewShardClient(addr, time.Second)
		_, err := cl.Ping()
		cl.Close()
		if err == nil {
			ready = true
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	if !ready {
		_ = cmd.Process.Kill()
		_, _ = cmd.Process.Wait()
		t.Fatalf("shard %s did not become ready", addr)
	}
	return addr, func() {
		_ = cmd.Process.Kill()
		_, _ = cmd.Process.Wait()
	}
}

func TestGatewayIngestAndQueryBearerAuth(t *testing.T) {
	shardAddr, stopShard := startEngineForTest(t)
	defer stopShard()

	coord, err := cluster.NewCoordinator([]string{shardAddr}, 5*time.Second)
	if err != nil {
		t.Fatalf("NewCoordinator failed: %v", err)
	}
	defer coord.Close()

	hub := tail.NewHub()
	ts := httptest.NewServer(newHTTPHandlerWithConfig(coord, metrics.NewRegistry(), gatewayConfig{
		ingestToken: "ing-old, ing-new",
		queryToken:  "qry-1,qry-2",
		adminToken:  "adm-1",
		tailHub:     hub,
	}))
	defer ts.Close()

	// Probes & metrics remain open for K8s/Prometheus.
	for _, p := range []string{"/livez", "/healthz", "/metrics"} {
		resp, err := http.Get(ts.URL + p)
		if err != nil {
			t.Fatalf("GET %s failed: %v", p, err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("expected 200 on open endpoint %s, got %d", p, resp.StatusCode)
		}
	}

	sample := `[{"kind":"log","severity":17,"attrs":{"service":"auth-svc","body":"token check"}}]`
	postWith := func(path, body, auth, apiKey string) int {
		req, _ := http.NewRequest(http.MethodPost, ts.URL+path, bytes.NewBufferString(body))
		req.Header.Set("Content-Type", "application/json")
		if auth != "" {
			req.Header.Set("Authorization", auth)
		}
		if apiKey != "" {
			req.Header.Set("X-API-Key", apiKey)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("POST %s failed: %v", path, err)
		}
		_ = resp.Body.Close()
		return resp.StatusCode
	}
	getWith := func(path, auth, apiKey string) int {
		req, _ := http.NewRequest(http.MethodGet, ts.URL+path, nil)
		if auth != "" {
			req.Header.Set("Authorization", auth)
		}
		if apiKey != "" {
			req.Header.Set("X-API-Key", apiKey)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("GET %s failed: %v", path, err)
		}
		_ = resp.Body.Close()
		return resp.StatusCode
	}

	// Ingest rejects missing, wrong, and query-scoped tokens.
	if code := postWith("/v1/ingest", sample, "", ""); code != http.StatusUnauthorized {
		t.Fatalf("expected 401 on unauthenticated ingest, got %d", code)
	}
	if code := postWith("/v1/ingest", sample, "Bearer qry-1", ""); code != http.StatusUnauthorized {
		t.Fatalf("expected 401 when using query token for ingest, got %d", code)
	}
	if code := postWith("/v1/logs", "{}", "", ""); code != http.StatusUnauthorized {
		t.Fatalf("expected 401 on unauthenticated /v1/logs, got %d", code)
	}
	// Ingest accepts both rotated Bearer tokens and X-API-Key.
	if code := postWith("/v1/ingest", sample, "Bearer ing-old", ""); code != http.StatusOK {
		t.Fatalf("expected 200 with rotated ingest bearer token, got %d", code)
	}
	if code := postWith("/v1/ingest", sample, "", "ing-new"); code != http.StatusOK {
		t.Fatalf("expected 200 with ingest X-API-Key, got %d", code)
	}

	// Query/fields/status/tail reject missing, ingest-scoped, and ?token= on non-SSE routes.
	if code := postWith("/v1/query", "@all | by(service) -> count()", "", ""); code != http.StatusUnauthorized {
		t.Fatalf("expected 401 on unauthenticated query, got %d", code)
	}
	if code := postWith("/v1/query", "@all | by(service) -> count()", "Bearer ing-new", ""); code != http.StatusUnauthorized {
		t.Fatalf("expected 401 when using ingest token for query, got %d", code)
	}
	if code := postWith("/v1/query?token=qry-1", "@all | by(service) -> count()", "", ""); code != http.StatusUnauthorized {
		t.Fatalf("expected 401 when passing ?token= to non-SSE /v1/query, got %d", code)
	}
	if code := getWith("/v1/fields", "", ""); code != http.StatusUnauthorized {
		t.Fatalf("expected 401 on unauthenticated /v1/fields, got %d", code)
	}
	if code := getWith("/v1/ui/status", "", ""); code != http.StatusUnauthorized {
		t.Fatalf("expected 401 on unauthenticated /v1/ui/status, got %d", code)
	}
	if code := getWith("/v1/tail", "", ""); code != http.StatusUnauthorized {
		t.Fatalf("expected 401 on unauthenticated /v1/tail, got %d", code)
	}

	// Query accepts Bearer and X-API-Key; /v1/tail also accepts ?token= for browser EventSource.
	if code := postWith("/v1/query", "@all | by(service) -> count()", "Bearer qry-1", ""); code != http.StatusOK {
		t.Fatalf("expected 200 on /v1/query with Bearer token, got %d", code)
	}
	if code := getWith("/v1/fields", "", "qry-2"); code != http.StatusOK {
		t.Fatalf("expected 200 on /v1/fields with X-API-Key, got %d", code)
	}
	if code := getWith("/v1/ui/status", "Bearer qry-2", ""); code != http.StatusOK {
		t.Fatalf("expected 200 on /v1/ui/status with Bearer token, got %d", code)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, ts.URL+"/v1/tail?token=qry-1", nil)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("GET /v1/tail?token= failed: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 on /v1/tail?token=qry-1, got %d", resp.StatusCode)
	}
}

func TestGatewayShardBackedMultiReplicaLiveTail(t *testing.T) {
	s0, stop0 := startEngineForTest(t)
	defer stop0()
	s1, stop1 := startEngineForTest(t)
	defer stop1()

	addrs := []string{s0, s1}
	coordA, err := cluster.NewCoordinatorWithRF(addrs, 2, 5*time.Second)
	if err != nil {
		t.Fatalf("coordA failed: %v", err)
	}
	defer coordA.Close()
	coordB, err := cluster.NewCoordinatorWithRF(addrs, 2, 5*time.Second)
	if err != nil {
		t.Fatalf("coordB failed: %v", err)
	}
	defer coordB.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	hubA := tail.NewHub()
	pumpA := coordA.StartTailPump(ctx, hubA, 40*time.Millisecond)
	gwA := httptest.NewServer(newHTTPHandlerWithConfig(coordA, metrics.NewRegistry(), gatewayConfig{
		tailHub:  hubA,
		tailPump: pumpA,
	}))
	defer gwA.Close()

	hubB := tail.NewHub()
	pumpB := coordB.StartTailPump(ctx, hubB, 40*time.Millisecond)
	gwB := httptest.NewServer(newHTTPHandlerWithConfig(coordB, metrics.NewRegistry(), gatewayConfig{
		tailHub:  hubB,
		tailPump: pumpB,
	}))
	defer gwB.Close()

	// Subscribe to Live Tail SSE on gateway B.
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, gwB.URL+"/v1/tail?service=cross-gw", nil)
	sseResp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("GET /v1/tail on gwB failed: %v", err)
	}
	defer sseResp.Body.Close()

	// Wait until gwB emits "event: ready" (cursors synced against both shards).
	sc := bufio.NewScanner(sseResp.Body)
	ready := false
	for sc.Scan() {
		if strings.TrimSpace(sc.Text()) == "event: ready" {
			ready = true
			break
		}
	}
	if !ready {
		t.Fatalf("gwB did not emit event: ready (err=%v)", sc.Err())
	}

	// Ingest via gateway A (replicated to both shards under RF=2).
	tsNS := time.Now().UnixNano()
	payload := fmt.Sprintf(`[
		{"timestamp_ns":%d,"shard_key":42,"kind":"log","severity":17,"attrs":{"service":"cross-gw","body":"hello across replicas","latency_ms":12.5}}
	]`, tsNS)
	resp, err := http.Post(gwA.URL+"/v1/ingest", "application/json", bytes.NewBufferString(payload))
	if err != nil {
		t.Fatalf("POST /v1/ingest on gwA failed: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("gwA ingest HTTP %d", resp.StatusCode)
	}

	// Read events from gwB and verify exactly one deduplicated event arrives.
	eventsCh := make(chan tail.Event, 4)
	go func() {
		evName := ""
		for sc.Scan() {
			line := sc.Text()
			if line == "" {
				evName = ""
				continue
			}
			if strings.HasPrefix(line, "event: ") {
				evName = strings.TrimSpace(strings.TrimPrefix(line, "event: "))
				continue
			}
			if strings.HasPrefix(line, "data: ") && evName == "kiba" {
				var ev tail.Event
				if err := json.Unmarshal([]byte(strings.TrimPrefix(line, "data: ")), &ev); err == nil {
					eventsCh <- ev
				}
			}
		}
		close(eventsCh)
	}()

	var got tail.Event
	select {
	case ev, ok := <-eventsCh:
		if !ok {
			t.Fatalf("gwB SSE stream closed before delivering event")
		}
		got = ev
	case <-ctx.Done():
		t.Fatalf("timed out waiting for cross-gateway Live Tail event on gwB")
	}

	if got.Service != "cross-gw" || got.Body != "hello across replicas" || got.Severity != 17 {
		t.Fatalf("unexpected cross-gw event: %+v", got)
	}
	if lat, ok := got.Attrs["latency_ms"].(float64); !ok || lat != 12.5 {
		t.Fatalf("expected latency_ms=12.5 decoded from shard KV ring, got %#v", got.Attrs["latency_ms"])
	}

	// Confirm RF=2 deduplication prevents duplicate delivery from the second replica shard.
	select {
	case dup, ok := <-eventsCh:
		if ok {
			t.Fatalf("received duplicate RF=2 Live Tail event on gwB: %+v", dup)
		}
	case <-time.After(250 * time.Millisecond):
		// Good: no duplicate event emitted.
	}
}
