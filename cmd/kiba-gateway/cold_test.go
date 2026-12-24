package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/rvcas/kiba/internal/cluster"
	"github.com/rvcas/kiba/internal/coldstore"
	"github.com/rvcas/kiba/internal/metrics"
	"github.com/rvcas/kiba/internal/wire"
)

func TestGatewayColdTieringAndSelectiveRangeReads(t *testing.T) {
	engineBin := findEngineBin()
	if engineBin == "" {
		t.Skip("kiba-engine binary not built (run `just test-cluster`)")
	}

	fsStore, err := coldstore.NewFSStore(t.TempDir())
	if err != nil {
		t.Fatalf("NewFSStore: %v", err)
	}
	bridge := coldstore.NewHTTPBridge(fsStore)
	coldSrv := httptest.NewServer(bridge)
	defer coldSrv.Close()

	addr := pickFreePort(t)
	shardDir := t.TempDir()
	cmd := exec.Command(
		engineBin, "serve",
		"--addr", addr,
		"--dir", shardDir,
		"--sync", "flush",
		"--cold-url", coldSrv.URL,
		"--cold-prefix", "shard-0",
		"--cold-cache-bytes", "67108864",
	)
	if err := cmd.Start(); err != nil {
		t.Fatalf("start kiba-engine: %v", err)
	}
	stopEngine := func() {
		if cmd.Process != nil {
			_ = cmd.Process.Kill()
			_, _ = cmd.Process.Wait()
		}
	}
	defer stopEngine()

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

	ts := httptest.NewServer(newHTTPHandler(coord, metrics.NewRegistry()))
	defer ts.Close()

	// Ingest 20,000 events across 3 distinct 8192-row granules (distinct time ranges + services).
	baseNS := int64(1735000000_000_000_000)
	events := make([]wire.IngestEvent, 0, 20000)
	for i := 0; i < 20000; i++ {
		svc := "alpha"
		tsOff := int64(i) * 1_000_000 // 0..20s
		if i >= 8192 && i < 16384 {
			svc = "beta"
			tsOff = 100_000_000_000 + int64(i-8192)*1_000_000 // 100..108s
		} else if i >= 16384 {
			svc = "gamma"
			tsOff = 200_000_000_000 + int64(i-16384)*1_000_000 // 200..203s
		}
		events = append(events, wire.IngestEvent{
			TimestampNS: baseNS + tsOff,
			ShardKey:    uint64(i + 1),
			Kind:        wire.KindLog,
			Severity:    9,
			Attrs: map[string]any{
				"service":    svc,
				"latency_ms": int64(10 + (i % 90)),
				"body":       fmt.Sprintf("event payload number %d padding-text-for-size", i),
			},
		})
	}
	if _, err := coord.Ingest(events); err != nil {
		t.Fatalf("ingest: %v", err)
	}

	resp, err := http.Post(ts.URL+"/v1/admin/flush", "application/json", nil)
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("flush failed: err=%v resp=%v", err, resp)
	}
	_ = resp.Body.Close()

	// Tier all hot segments to cold object storage.
	resp, err = http.Post(ts.URL+"/v1/admin/tier", "application/json", bytes.NewReader([]byte(`{"force_all":true}`)))
	if err != nil || resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		t.Fatalf("tier failed: err=%v status=%d body=%s", err, resp.StatusCode, string(body))
	}
	tierRaw, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()

	var tierResp struct {
		Status   string                `json:"status"`
		PerShard []wire.TierColdResult `json:"per_shard"`
	}
	if err := json.Unmarshal(tierRaw, &tierResp); err != nil {
		t.Fatalf("decode tier response: %v", err)
	}
	if len(tierResp.PerShard) != 1 || tierResp.PerShard[0].Segments != 1 {
		t.Fatalf("expected 1 tiered segment, got %+v", tierResp)
	}
	segBytes := tierResp.PerShard[0].Bytes

	// Confirm local .kseg file was deleted!
	matches, _ := filepath.Glob(filepath.Join(shardDir, "*.kseg"))
	if len(matches) != 0 {
		t.Fatalf("expected local .kseg files removed after tiering, found %v", matches)
	}

	// Confirm .kmeta sidecar exists.
	metas, _ := filepath.Glob(filepath.Join(shardDir, "cold_meta", "*.kmeta"))
	if len(metas) != 1 {
		t.Fatalf("expected 1 .kmeta sidecar, found %v", metas)
	}

	// 1. Disjoint time range query -> 0 rows and ZERO HTTP Range requests!
	runQuery := func(dsl string) cluster.QueryResponse {
		t.Helper()
		qBody, _ := json.Marshal(map[string]any{"dsl": dsl, "now_ns": baseNS + 300_000_000_000})
		r, qerr := http.Post(ts.URL+"/v1/query", "application/json", bytes.NewReader(qBody))
		if qerr != nil {
			t.Fatalf("query %q: %v", dsl, qerr)
		}
		defer r.Body.Close()
		if r.StatusCode != http.StatusOK {
			raw, _ := io.ReadAll(r.Body)
			t.Fatalf("query %q status=%d body=%s", dsl, r.StatusCode, string(raw))
		}
		var qr cluster.QueryResponse
		if err := json.NewDecoder(r.Body).Decode(&qr); err != nil {
			t.Fatalf("decode query: %v", err)
		}
		return qr
	}

	reqsBefore := bridge.RangeRequests.Load()
	qDisjoint := runQuery(fmt.Sprintf("@[%d..%d] | service == \"alpha\"", baseNS+500_000_000_000, baseNS+600_000_000_000))
	if qDisjoint.MatchedRows != 0 {
		t.Fatalf("disjoint query matched %d, want 0", qDisjoint.MatchedRows)
	}
	if got := bridge.RangeRequests.Load(); got != reqsBefore {
		t.Fatalf("disjoint time query triggered %d HTTP Range requests, want 0", got-reqsBefore)
	}

	// 2. Bloom/dict-pruned query (non-existent service) -> 0 rows and ZERO HTTP Range requests!
	qMiss := runQuery(`@all | service == "does-not-exist"`)
	if qMiss.MatchedRows != 0 {
		t.Fatalf("miss query matched %d, want 0", qMiss.MatchedRows)
	}
	if got := bridge.RangeRequests.Load(); got != reqsBefore {
		t.Fatalf("dict-pruned query triggered %d HTTP Range requests, want 0", got-reqsBefore)
	}

	// 3. Selective 1-granule query (only "gamma" granule = 3616 rows) -> fewer bytes than full .kseg!
	bytesBefore := bridge.RangeBytesServed.Load()
	qGamma := runQuery(`@all | service == "gamma"`)
	if qGamma.MatchedRows != uint64(20000-16384) {
		t.Fatalf("gamma matched %d, want %d", qGamma.MatchedRows, 20000-16384)
	}
	fetchedGamma := bridge.RangeBytesServed.Load() - bytesBefore
	if fetchedGamma == 0 || fetchedGamma >= segBytes {
		t.Fatalf("expected 0 < fetchedGamma (%d) < segBytes (%d)", fetchedGamma, segBytes)
	}

	// 4. Repeat identical query -> hits local sparse LRU cache (0 additional HTTP Range requests!).
	reqsAfterGamma := bridge.RangeRequests.Load()
	qGamma2 := runQuery(`@all | service == "gamma"`)
	if qGamma2.MatchedRows != uint64(20000-16384) {
		t.Fatalf("gamma repeat matched %d, want %d", qGamma2.MatchedRows, 20000-16384)
	}
	if got := bridge.RangeRequests.Load(); got != reqsAfterGamma {
		t.Fatalf("repeat query missed LRU cache: %d extra Range requests", got-reqsAfterGamma)
	}

	// 5. Verify MANIFEST v2 restart survival!
	stopEngine()
	cmd2 := exec.Command(
		engineBin, "serve",
		"--addr", addr,
		"--dir", shardDir,
		"--sync", "flush",
		"--cold-url", coldSrv.URL,
		"--cold-prefix", "shard-0",
	)
	if err := cmd2.Start(); err != nil {
		t.Fatalf("restart kiba-engine: %v", err)
	}
	defer func() {
		if cmd2.Process != nil {
			_ = cmd2.Process.Kill()
			_, _ = cmd2.Process.Wait()
		}
	}()
	deadline = time.Now().Add(5 * time.Second)
	for {
		if h := coord.Health(); len(h) == 1 && h[0].Healthy && h[0].TotalSegmentRows == 20000 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("restarted shard did not recover cold MANIFEST v2")
		}
		time.Sleep(25 * time.Millisecond)
	}
	qAll := runQuery(`@all | by(service) -> count()`)
	if qAll.MatchedRows != 20000 {
		t.Fatalf("restarted cold query matched %d, want 20000 (%+v)", qAll.MatchedRows, qAll)
	}

	// Check MANIFEST header is KIBA-MANIFEST-V2.
	mBytes, _ := os.ReadFile(filepath.Join(shardDir, "MANIFEST"))
	if !strings.HasPrefix(string(mBytes), "KIBA-MANIFEST-V2") {
		t.Fatalf("expected KIBA-MANIFEST-V2 header, got %q", string(mBytes))
	}
	t.Logf("cold tiering verified: segBytes=%d selectiveRangeBytes=%d (%.1f%% of segment)",
		segBytes, fetchedGamma, 100.0*float64(fetchedGamma)/float64(segBytes))
}
