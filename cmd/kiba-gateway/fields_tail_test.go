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

func TestGatewayFieldsAndLiveTailSSE(t *testing.T) {
	binPath := findEngineBin()
	if binPath == "" {
		t.Skip("kiba-engine binary not built (run `just build-engine`)")
	}

	shardAddr := pickFreePort(t)
	dataDir := t.TempDir()
	eng := exec.Command(binPath, "serve", "--addr", shardAddr, "--dir", dataDir, "--sync", "none")
	if err := eng.Start(); err != nil {
		t.Fatalf("start kiba-engine failed: %v", err)
	}
	defer func() {
		_ = eng.Process.Kill()
		_, _ = eng.Process.Wait()
	}()

	// Wait for shard readiness.
	deadline := time.Now().Add(5 * time.Second)
	ready := false
	for time.Now().Before(deadline) {
		cl := wire.NewShardClient(shardAddr, time.Second)
		_, perr := cl.Ping()
		cl.Close()
		if perr == nil {
			ready = true
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	if !ready {
		t.Fatalf("shard %s did not become ready", shardAddr)
	}

	coord, err := cluster.NewCoordinator([]string{shardAddr}, 5*time.Second)
	if err != nil {
		t.Fatalf("NewCoordinator failed: %v", err)
	}
	defer coord.Close()

	hub := tail.NewHub()
	ts := httptest.NewServer(newHTTPHandlerWithConfig(coord, metrics.NewRegistry(), gatewayConfig{tailHub: hub}))
	defer ts.Close()

	// Subscribe to SSE Live Tail before ingesting.
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, ts.URL+"/v1/tail?service=tail-svc&min_sev=17", nil)
	if err != nil {
		t.Fatalf("new tail request failed: %v", err)
	}
	sseResp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("GET /v1/tail failed: %v", err)
	}
	defer sseResp.Body.Close()
	if ct := sseResp.Header.Get("Content-Type"); !strings.HasPrefix(ct, "text/event-stream") {
		t.Fatalf("unexpected SSE Content-Type: %q", ct)
	}

	// Wait for ": connected" comment so subscription is definitely active before ingesting.
	sc := bufio.NewScanner(sseResp.Body)
	if !sc.Scan() || !strings.HasPrefix(sc.Text(), ": connected") {
		t.Fatalf("expected ': connected' preamble, got %q (err=%v)", sc.Text(), sc.Err())
	}

	// Regression check: GET /v1/fields on an empty shard MUST release its shared RWLock cleanly
	// so subsequent writes (POST /v1/ingest, flush) do not deadlock.
	preResp, err := http.Get(ts.URL + "/v1/fields")
	if err != nil {
		t.Fatalf("pre-ingest GET /v1/fields failed: %v", err)
	}
	_ = preResp.Body.Close()
	if preResp.StatusCode != http.StatusOK {
		t.Fatalf("pre-ingest GET /v1/fields HTTP %d", preResp.StatusCode)
	}

	// Ingest one matching error event and one non-matching info event.
	now := time.Now().UnixNano()
	payload := fmt.Sprintf(`[
		{"timestamp_ns":%d,"kind":"log","severity":9,"attrs":{"service":"other-svc","body":"ignore me"}},
		{"timestamp_ns":%d,"kind":"log","severity":17,"attrs":{"service":"tail-svc","body":"timeout connecting to upstream","latency_ms":321.5}}
	]`, now, now+10)
	ingResp, err := http.Post(ts.URL+"/v1/ingest", "application/json", bytes.NewBufferString(payload))
	if err != nil {
		t.Fatalf("POST /v1/ingest failed: %v", err)
	}
	_ = ingResp.Body.Close()
	if ingResp.StatusCode != http.StatusOK {
		t.Fatalf("POST /v1/ingest HTTP %d", ingResp.StatusCode)
	}

	// Read the SSE event: kiba frame (skipping event: ready handshake).
	var gotEvent tail.Event
	found := false
	eventName := ""
	for sc.Scan() {
		line := sc.Text()
		if line == "" {
			eventName = ""
			continue
		}
		if strings.HasPrefix(line, "event: ") {
			eventName = strings.TrimSpace(strings.TrimPrefix(line, "event: "))
			continue
		}
		if strings.HasPrefix(line, "data: ") && eventName == "kiba" {
			if err := json.Unmarshal([]byte(strings.TrimPrefix(line, "data: ")), &gotEvent); err != nil {
				t.Fatalf("bad SSE JSON: %v", err)
			}
			found = true
			break
		}
	}
	if !found {
		t.Fatalf("did not receive SSE event (err=%v)", sc.Err())
	}
	if gotEvent.Service != "tail-svc" || gotEvent.Severity != 17 || !strings.Contains(gotEvent.Body, "timeout") {
		t.Fatalf("unexpected SSE event: %+v", gotEvent)
	}

	// Verify GET /v1/fields discovers observed keys from the ingested data, then flush + ingest again
	// to prove List_Fields releases its shared lock after non-empty reads too.
	fResp, err := http.Get(ts.URL + "/v1/fields")
	if err != nil {
		t.Fatalf("GET /v1/fields failed: %v", err)
	}
	defer fResp.Body.Close()
	if fResp.StatusCode != http.StatusOK {
		t.Fatalf("GET /v1/fields HTTP %d", fResp.StatusCode)
	}
	var out struct {
		Fields []wire.FieldSummary `json:"fields"`
	}
	if err := json.NewDecoder(fResp.Body).Decode(&out); err != nil {
		t.Fatalf("decode /v1/fields failed: %v", err)
	}
	seen := map[string]wire.FieldSummary{}
	for _, f := range out.Fields {
		seen[f.Name] = f
	}
	for _, want := range []string{"ts", "kind", "sev", "service", "body", "latency_ms"} {
		if _, ok := seen[want]; !ok {
			t.Fatalf("missing observed field %q in %+v", want, out.Fields)
		}
	}
	if len(seen["service"].Samples) < 2 {
		t.Fatalf("expected >= 2 service samples, got %+v", seen["service"].Samples)
	}

	flResp, err := http.Post(ts.URL+"/v1/admin/flush", "application/json", nil)
	if err != nil {
		t.Fatalf("POST /v1/admin/flush failed: %v", err)
	}
	_ = flResp.Body.Close()
	if flResp.StatusCode != http.StatusOK {
		t.Fatalf("POST /v1/admin/flush HTTP %d", flResp.StatusCode)
	}

	ingResp2, err := http.Post(ts.URL+"/v1/ingest", "application/json", bytes.NewBufferString(payload))
	if err != nil {
		t.Fatalf("second POST /v1/ingest failed: %v", err)
	}
	_ = ingResp2.Body.Close()
	if ingResp2.StatusCode != http.StatusOK {
		t.Fatalf("second POST /v1/ingest HTTP %d", ingResp2.StatusCode)
	}

	postResp, err := http.Get(ts.URL + "/v1/fields")
	if err != nil {
		t.Fatalf("post-flush GET /v1/fields failed: %v", err)
	}
	_ = postResp.Body.Close()
	if postResp.StatusCode != http.StatusOK {
		t.Fatalf("post-flush GET /v1/fields HTTP %d", postResp.StatusCode)
	}
}
