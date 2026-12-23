package cluster

import (
	"fmt"
	"math"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/rvcas/kiba/internal/wire"
	"github.com/rvcas/kiba/pkg/kplan"
)

func pickFreeAddr(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen ephemeral port: %v", err)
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

func TestLiveThreeShardOdinClusterEndToEnd(t *testing.T) {
	engineBin := findEngineBin()
	if engineBin == "" {
		t.Skip("kiba-engine binary not built (run `just test-cluster` to build and run live 3-shard test)")
	}

	const numShards = 3
	addrs := make([]string, numShards)
	cmds := make([]*exec.Cmd, numShards)

	for i := 0; i < numShards; i++ {
		addrs[i] = pickFreeAddr(t)
		dir := t.TempDir()
		cmd := exec.Command(engineBin, "serve", "--addr", addrs[i], "--dir", dir, "--sync", "flush")
		if err := cmd.Start(); err != nil {
			t.Fatalf("start Odin shard %d: %v", i, err)
		}
		cmds[i] = cmd
	}
	defer func() {
		for _, cmd := range cmds {
			if cmd != nil && cmd.Process != nil {
				_ = cmd.Process.Kill()
				_, _ = cmd.Process.Wait()
			}
		}
	}()

	coord, err := NewCoordinator(addrs, 5*time.Second)
	if err != nil {
		t.Fatalf("NewCoordinator: %v", err)
	}
	defer coord.Close()

	// Wait until all 3 live Odin shard servers respond healthy to PING.
	deadline := time.Now().Add(5 * time.Second)
	for {
		health := coord.Health()
		allOK := true
		for _, h := range health {
			if !h.Healthy {
				allOK = false
			}
		}
		if allOK {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("shards did not become healthy in time: %+v", health)
		}
		time.Sleep(25 * time.Millisecond)
	}

	// Build 600 realistic events distributed across all 3 shards via JumpHash.
	// Deliberately place 3 spans of the same trace_id across 3 distinct shard keys!
	needleTrace := [16]byte{0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0a, 0x0b, 0x0c, 0x0d, 0x0e, 0x0f, 0x10}
	baseTS := int64(1_735_000_000_000_000_000)

	const totalRows = 600
	events := make([]wire.IngestEvent, totalRows)

	var expectedCheckoutCount uint64
	var expectedCheckoutSum float64
	var expectedCheckoutErrors uint64
	var expectedCheckoutHighLat uint64

	for i := 0; i < totalRows; i++ {
		ts := baseTS + int64(i)*1_000_000_000
		svc := "checkout"
		lat := int64(500)
		if i%3 == 1 {
			svc = "payments"
			lat = 200
		} else if i%3 == 2 {
			svc = "search"
			lat = 40
		}
		status := int64(200)
		sev := uint8(9)
		if i%5 == 0 {
			status = 502
			sev = 21
		}

		var tid [16]byte
		if i == 10 || i == 250 || i == 590 {
			tid = needleTrace
		}

		events[i] = wire.IngestEvent{
			TimestampNS: ts,
			ShardKey:    uint64(i * 7919), // spreads evenly across JumpHash(key, 3)
			Kind:        wire.KindSpan,
			Severity:    sev,
			TraceID:     tid,
			Attrs: map[string]any{
				"service":     svc,
				"region":      "us-east-1",
				"http.status": status,
				"latency_ms":  lat,
			},
		}

		if svc == "checkout" {
			expectedCheckoutCount++
			expectedCheckoutSum += float64(lat)
			if status >= 500 {
				expectedCheckoutErrors++
			}
			if lat > 250 {
				expectedCheckoutHighLat++
			}
		}
	}

	ingRes, err := coord.Ingest(events)
	if err != nil {
		t.Fatalf("Ingest failed: %v", err)
	}
	if ingRes.TotalWritten != totalRows {
		t.Fatalf("expected %d rows written, got %d", totalRows, ingRes.TotalWritten)
	}
	for sIdx, cnt := range ingRes.PerShard {
		if cnt == 0 {
			t.Fatalf("expected JumpHash to route rows to shard %d, got 0 (per_shard=%v)", sIdx, ingRes.PerShard)
		}
	}

	// 1. Query hot uncommitted memtables across all 3 shards using a Go KPLN binary plan!
	hotPlan := kplan.New().
		Where(kplan.And(
			kplan.EqStr("service", "checkout"),
			kplan.GtInt("latency_ms", 250),
		)).
		Encode()

	hotResp, err := coord.QueryPlan(hotPlan)
	if err != nil {
		t.Fatalf("hot QueryPlan failed: %v", err)
	}
	if hotResp.MatchedRows != expectedCheckoutHighLat {
		t.Fatalf("hot matched_rows=%d, want %d", hotResp.MatchedRows, expectedCheckoutHighLat)
	}

	// 2. Flush all 3 shards to immutable .kseg files on disk and verify health stats!
	if err := coord.FlushAll(); err != nil {
		t.Fatalf("FlushAll failed: %v", err)
	}
	for _, h := range coord.Health() {
		if !h.Healthy || h.SegmentCount != 1 || h.MemtableRows != 0 {
			t.Fatalf("unexpected post-flush shard health: %+v", h)
		}
	}

	// 3. Distributed scatter-gather aggregation via Go pkg/kplan binary plan -> 3 Odin shards -> Go LogSketch merge!
	aggPlan := kplan.New().
		GroupBy("service").
		Count("cnt").
		Avg("latency_ms", "avg_lat").
		P99("latency_ms", "p99_lat").
		Rate(kplan.GteInt("http.status", 500), "err_pct").
		Top(3, "p99_lat").
		Encode()

	aggResp, err := coord.QueryPlan(aggPlan)
	if err != nil {
		t.Fatalf("distributed QueryPlan agg failed: %v", err)
	}
	if aggResp.Mode != "aggregate" || len(aggResp.AggRows) != 3 {
		t.Fatalf("unexpected agg response: %+v", aggResp)
	}
	top := aggResp.AggRows[0]
	if top.GroupKeys[0] != "checkout" {
		t.Fatalf("expected top group 'checkout', got %q", top.GroupKeys[0])
	}
	if top.RowCount != expectedCheckoutCount {
		t.Fatalf("checkout count=%d, want %d", top.RowCount, expectedCheckoutCount)
	}
	wantAvg := expectedCheckoutSum / float64(expectedCheckoutCount)
	if math.Abs(top.Values[1]-wantAvg) > 0.01 {
		t.Fatalf("checkout avg=%.2f, want %.2f", top.Values[1], wantAvg)
	}
	if math.Abs(top.Values[2]-500.0) > 15.0 {
		t.Fatalf("checkout merged p99=%.2f, want ~500", top.Values[2])
	}
	wantErrPct := (float64(expectedCheckoutErrors) * 100.0) / float64(expectedCheckoutCount)
	if math.Abs(top.Values[3]-wantErrPct) > 0.01 {
		t.Fatalf("checkout merged err_pct=%.2f, want %.2f", top.Values[3], wantErrPct)
	}

	// 4. Raw KQL DSL distributed scatter-gather across all 3 shards!
	dslResp, err := coord.QueryDSL(`@all | service == "checkout" && latency_ms > 250`, baseTS+1000*1_000_000_000)
	if err != nil {
		t.Fatalf("distributed QueryDSL failed: %v", err)
	}
	if dslResp.MatchedRows != expectedCheckoutHighLat {
		t.Fatalf("dsl matched_rows=%d, want %d", dslResp.MatchedRows, expectedCheckoutHighLat)
	}

	// 5. Distributed trace_id lookup spanning all 3 shards, globally sorted by timestamp!
	traceDSL := fmt.Sprintf(`@all | trace == 0102030405060708090a0b0c0d0e0f10 | sort(ts, asc) | take(10)`)
	traceResp, err := coord.QueryDSL(traceDSL, baseTS+1000*1_000_000_000)
	if err != nil {
		t.Fatalf("distributed trace QueryDSL failed: %v", err)
	}
	if len(traceResp.Rows) != 3 {
		t.Fatalf("expected 3 distributed trace rows across shards, got %d", len(traceResp.Rows))
	}
	if traceResp.Rows[0].TimestampNS != baseTS+10*1_000_000_000 ||
		traceResp.Rows[1].TimestampNS != baseTS+250*1_000_000_000 ||
		traceResp.Rows[2].TimestampNS != baseTS+590*1_000_000_000 {
		t.Fatalf("trace rows not globally sorted: %+v", traceResp.Rows)
	}

	// 6. Concurrent readers exercising Odin server's sync.RW_Mutex shared locks!
	var wg sync.WaitGroup
	errCh := make(chan error, 8)
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			if id%2 == 0 {
				r, err := coord.QueryPlan(aggPlan)
				if err != nil || len(r.AggRows) != 3 || r.AggRows[0].RowCount != expectedCheckoutCount {
					errCh <- fmt.Errorf("concurrent plan %d failed: err=%v resp=%+v", id, err, r)
				}
			} else {
				r, err := coord.QueryDSL(`@all | service == "checkout" && latency_ms > 250`, baseTS+1000*1_000_000_000)
				if err != nil || r.MatchedRows != expectedCheckoutHighLat {
					errCh <- fmt.Errorf("concurrent dsl %d failed: err=%v resp=%+v", id, err, r)
				}
			}
		}(g)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}
}

func TestGracefulSIGTERMFlushesMemtableAndRecovers(t *testing.T) {
	engineBin := findEngineBin()
	if engineBin == "" {
		t.Skip("kiba-engine binary not built (run `just test-cluster`)")
	}

	dir := t.TempDir()
	addr := pickFreeAddr(t)

	// Start shard with time-based flush disabled so only graceful SIGTERM flushes the hot memtable!
	cmd := exec.Command(engineBin, "serve", "--addr", addr, "--dir", dir, "--sync", "flush", "--flush-interval", "0")
	if err := cmd.Start(); err != nil {
		t.Fatalf("start kiba-engine: %v", err)
	}
	waitHealthy := func(c *Coordinator) {
		t.Helper()
		deadline := time.Now().Add(5 * time.Second)
		for {
			if h := c.Health(); len(h) == 1 && h[0].Healthy {
				return
			}
			if time.Now().After(deadline) {
				t.Fatalf("shard %s did not become healthy", addr)
			}
			time.Sleep(25 * time.Millisecond)
		}
	}

	coord1, err := NewCoordinator([]string{addr}, 5*time.Second)
	if err != nil {
		_ = cmd.Process.Kill()
		t.Fatalf("NewCoordinator: %v", err)
	}
	waitHealthy(coord1)

	const nRows = 50
	baseTS := int64(1_735_000_000_000_000_000)
	events := make([]wire.IngestEvent, nRows)
	for i := 0; i < nRows; i++ {
		events[i] = wire.IngestEvent{
			TimestampNS: baseTS + int64(i)*1_000_000_000,
			ShardKey:    uint64(i + 1),
			Kind:        wire.KindLog,
			Severity:    17,
			Attrs: map[string]any{
				"service": "sigterm-svc",
				"seq":     int64(i),
			},
		}
	}
	if _, err := coord1.Ingest(events); err != nil {
		_ = cmd.Process.Kill()
		t.Fatalf("Ingest failed: %v", err)
	}
	// Confirm rows are still in hot memtable (0 flushed segments).
	hBefore := coord1.Health()[0]
	if hBefore.MemtableRows != nRows || hBefore.SegmentCount != 0 {
		_ = cmd.Process.Kill()
		t.Fatalf("expected %d hot memtable rows & 0 segments before SIGTERM, got %+v", nRows, hBefore)
	}
	coord1.Close()

	// Send SIGTERM and expect graceful flush-and-exit with code 0!
	if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
		_ = cmd.Process.Kill()
		t.Fatalf("signal SIGTERM: %v", err)
	}
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("kiba-engine exited with error on SIGTERM: %v", err)
		}
	case <-time.After(5 * time.Second):
		_ = cmd.Process.Kill()
		t.Fatalf("kiba-engine did not exit gracefully within 5s after SIGTERM")
	}

	// Restart shard on the exact same data dir and verify hot memtable was flushed to immutable .kseg!
	addr2 := pickFreeAddr(t)
	cmd2 := exec.Command(engineBin, "serve", "--addr", addr2, "--dir", dir, "--sync", "flush")
	if err := cmd2.Start(); err != nil {
		t.Fatalf("restart kiba-engine: %v", err)
	}
	defer func() {
		if cmd2.Process != nil {
			_ = cmd2.Process.Kill()
			_, _ = cmd2.Process.Wait()
		}
	}()

	coord2, err := NewCoordinator([]string{addr2}, 5*time.Second)
	if err != nil {
		t.Fatalf("NewCoordinator restart: %v", err)
	}
	defer coord2.Close()
	waitHealthy(coord2)

	hAfter := coord2.Health()[0]
	if hAfter.SegmentCount != 1 || hAfter.MemtableRows != 0 || hAfter.TotalSegmentRows != nRows {
		t.Fatalf("expected SIGTERM flush to produce 1 segment with %d rows and 0 memtable rows, got %+v", nRows, hAfter)
	}

	qr, err := coord2.QueryDSL(`@all | service == "sigterm-svc"`, baseTS+1000*1_000_000_000)
	if err != nil {
		t.Fatalf("QueryDSL after SIGTERM restart failed: %v", err)
	}
	if qr.MatchedRows != nRows {
		t.Fatalf("expected %d recovered rows after SIGTERM, got %d", nRows, qr.MatchedRows)
	}
}
