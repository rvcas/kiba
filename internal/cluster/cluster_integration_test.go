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

func TestLiveRF2NodeFailureSurvivalAndRepair(t *testing.T) {
	engineBin := findEngineBin()
	if engineBin == "" {
		t.Skip("kiba-engine binary not built (run `just test-cluster`)")
	}

	const numShards = 3
	addrs := make([]string, numShards)
	dirs := make([]string, numShards)
	cmds := make([]*exec.Cmd, numShards)

	startShard := func(idx int, dir string) *exec.Cmd {
		t.Helper()
		cmd := exec.Command(engineBin, "serve", "--addr", addrs[idx], "--dir", dir, "--sync", "flush")
		if err := cmd.Start(); err != nil {
			t.Fatalf("start shard %d: %v", idx, err)
		}
		return cmd
	}

	for i := 0; i < numShards; i++ {
		addrs[i] = pickFreeAddr(t)
		dirs[i] = t.TempDir()
		cmds[i] = startShard(i, dirs[i])
	}
	defer func() {
		for _, cmd := range cmds {
			if cmd != nil && cmd.Process != nil {
				_ = cmd.Process.Kill()
				_, _ = cmd.Process.Wait()
			}
		}
	}()

	coord, err := NewCoordinatorWithRF(addrs, 2, 5*time.Second)
	if err != nil {
		t.Fatalf("NewCoordinatorWithRF: %v", err)
	}
	defer coord.Close()

	waitAllHealthy := func() {
		t.Helper()
		deadline := time.Now().Add(5 * time.Second)
		for {
			allOK := true
			for _, h := range coord.Health() {
				if !h.Healthy {
					allOK = false
				}
			}
			if allOK {
				return
			}
			if time.Now().After(deadline) {
				t.Fatalf("shards not healthy in time: %+v", coord.Health())
			}
			time.Sleep(25 * time.Millisecond)
		}
	}
	waitAllHealthy()

	baseTS := int64(1_735_000_000_000_000_000)
	makeEvents := func(startIdx, count int) []wire.IngestEvent {
		evs := make([]wire.IngestEvent, count)
		for i := 0; i < count; i++ {
			id := startIdx + i
			evs[i] = wire.IngestEvent{
				TimestampNS: baseTS + int64(id)*1_000_000_000,
				ShardKey:    uint64(id*1009 + 17),
				Kind:        wire.KindLog,
				Severity:    17,
				Attrs: map[string]any{
					"service":    "checkout",
					"latency_ms": int64(100),
				},
			}
		}
		return evs
	}

	// 1. Ingest 300 events with RF=2 -> 600 physical copies stored across 3 shards!
	ing1, err := coord.Ingest(makeEvents(0, 300))
	if err != nil {
		t.Fatalf("RF=2 Ingest failed: %v", err)
	}
	if ing1.TotalWritten != 300 || ing1.ReplicatedCopies != 600 || ing1.ReplicationFactor != 2 {
		t.Fatalf("unexpected RF=2 ingest result: %+v", ing1)
	}
	if err := coord.FlushAll(); err != nil {
		t.Fatalf("FlushAll failed: %v", err)
	}

	// 2. Query while all 3 shards healthy -> must return EXACT 300 rows (ZERO double counting!).
	q1, err := coord.QueryDSL(`@all | service == "checkout" | by(service) -> count(), avg(latency_ms)`, baseTS+10_000*1_000_000_000)
	if err != nil {
		t.Fatalf("RF=2 healthy query failed: %v", err)
	}
	if q1.MatchedRows != 300 || q1.FailoverUsed || len(q1.AggRows) != 1 || q1.AggRows[0].RowCount != 300 {
		t.Fatalf("expected exact 300 rows without failover, got %+v", q1)
	}

	// 3. HARD-KILL Shard 1 (SIGKILL) -> automatic replica failover must return all 300 rows with zero errors!
	_ = cmds[1].Process.Kill()
	_, _ = cmds[1].Process.Wait()
	cmds[1] = nil

	qFail, err := coord.QueryDSL(`@all | service == "checkout" | by(service) -> count(), avg(latency_ms)`, baseTS+10_000*1_000_000_000)
	if err != nil {
		t.Fatalf("RF=2 failover query with Shard 1 dead failed: %v", err)
	}
	if qFail.MatchedRows != 300 || !qFail.FailoverUsed || qFail.AggRows[0].RowCount != 300 {
		t.Fatalf("expected 300 rows via failover with Shard 1 dead, got %+v", qFail)
	}

	// 4. Write 60 MORE events while Shard 1 is dead -> write quorum (W=1 for RF=2) must succeed!
	ing2, err := coord.Ingest(makeEvents(300, 60))
	if err != nil {
		t.Fatalf("RF=2 degraded ingest while Shard 1 dead failed: %v", err)
	}
	if ing2.TotalWritten != 60 || len(ing2.DegradedShards) != 1 {
		t.Fatalf("expected 60 written with 1 degraded shard, got %+v", ing2)
	}

	qAfterWrite, err := coord.QueryDSL(`@all | service == "checkout"`, baseTS+10_000*1_000_000_000)
	if err != nil {
		t.Fatalf("query after degraded write failed: %v", err)
	}
	if qAfterWrite.MatchedRows != 360 || !qAfterWrite.FailoverUsed {
		t.Fatalf("expected 360 rows with Shard 1 dead, got %+v", qAfterWrite)
	}

	// 5. Replace Shard 1 with a brand-new WIPED EMPTY disk and run Rebalance() to heal its missing replicas!
	freshDir1 := t.TempDir()
	cmds[1] = startShard(1, freshDir1)
	waitAllHealthy()

	reb, err := coord.Rebalance()
	if err != nil {
		t.Fatalf("Rebalance repair failed: %v", err)
	}
	if reb.VBucketsCopied == 0 || reb.RowsCopied == 0 {
		t.Fatalf("expected Rebalance to copy missing vbuckets to wiped Shard 1, got %+v", reb)
	}

	// 6. Prove Shard 1 is fully healed by HARD-KILLING Shard 2 now -> Shard 1 + Shard 0 must serve all 360 rows!
	_ = cmds[2].Process.Kill()
	_, _ = cmds[2].Process.Wait()
	cmds[2] = nil

	qHealed, err := coord.QueryDSL(`@all | service == "checkout"`, baseTS+10_000*1_000_000_000)
	if err != nil {
		t.Fatalf("query after healing Shard 1 & killing Shard 2 failed: %v", err)
	}
	if qHealed.MatchedRows != 360 || !qHealed.FailoverUsed {
		t.Fatalf("expected all 360 rows surviving Shard 2 death after healing Shard 1, got %+v", qHealed)
	}
}

func TestLiveScaleOutTwoToThreeOnlineRebalance(t *testing.T) {
	engineBin := findEngineBin()
	if engineBin == "" {
		t.Skip("kiba-engine binary not built (run `just test-cluster`)")
	}

	addrs := []string{pickFreeAddr(t), pickFreeAddr(t), pickFreeAddr(t)}
	cmds := make([]*exec.Cmd, 3)

	startOne := func(i int) {
		t.Helper()
		cmd := exec.Command(engineBin, "serve", "--addr", addrs[i], "--dir", t.TempDir(), "--sync", "flush")
		if err := cmd.Start(); err != nil {
			t.Fatalf("start shard %d: %v", i, err)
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

	// Start 2-shard cluster first, ingest 300 events, flush to .kseg.
	startOne(0)
	startOne(1)

	coord2, err := NewCoordinator(addrs[:2], 5*time.Second)
	if err != nil {
		t.Fatalf("NewCoordinator(2): %v", err)
	}
	defer coord2.Close()

	waitHealthy := func(c *Coordinator) {
		t.Helper()
		deadline := time.Now().Add(5 * time.Second)
		for {
			allOK := true
			for _, h := range c.Health() {
				if !h.Healthy {
					allOK = false
				}
			}
			if allOK {
				return
			}
			if time.Now().After(deadline) {
				t.Fatalf("shards not healthy: %+v", c.Health())
			}
			time.Sleep(25 * time.Millisecond)
		}
	}
	waitHealthy(coord2)

	baseTS := int64(1_735_000_000_000_000_000)
	const nRows = 300
	evs := make([]wire.IngestEvent, nRows)
	for i := 0; i < nRows; i++ {
		evs[i] = wire.IngestEvent{
			TimestampNS: baseTS + int64(i)*1_000_000_000,
			ShardKey:    uint64(i*7919 + 3),
			Kind:        wire.KindSpan,
			Severity:    9,
			Attrs:       map[string]any{"service": "search", "latency_ms": int64(42)},
		}
	}
	if _, err := coord2.Ingest(evs); err != nil {
		t.Fatalf("2-shard Ingest failed: %v", err)
	}
	if err := coord2.FlushAll(); err != nil {
		t.Fatalf("2-shard FlushAll failed: %v", err)
	}

	// Scale out: boot empty Shard 2 and switch to 3-shard coordinator.
	startOne(2)
	coord3, err := NewCoordinator(addrs, 5*time.Second)
	if err != nil {
		t.Fatalf("NewCoordinator(3): %v", err)
	}
	defer coord3.Close()
	waitHealthy(coord3)

	// Confirm Shard 2 starts with 0 rows before Rebalance().
	if h2 := coord3.Health()[2]; h2.TotalSegmentRows != 0 || h2.MemtableRows != 0 {
		t.Fatalf("expected empty Shard 2 before rebalance, got %+v", h2)
	}

	// Run online virtual-bucket rebalance!
	reb, err := coord3.Rebalance()
	if err != nil {
		t.Fatalf("Rebalance 2->3 failed: %v", err)
	}
	if reb.VBucketsCopied == 0 || reb.RowsCopied == 0 || reb.RowsPruned != reb.RowsCopied {
		t.Fatalf("unexpected 2->3 rebalance telemetry: %+v", reb)
	}

	// Verify all 3 shards hold balanced rows and sum to exact 300 (zero loss, zero duplicates)!
	var sumRows uint64
	for i, h := range coord3.Health() {
		if h.TotalSegmentRows == 0 {
			t.Fatalf("shard %d still empty after rebalance: %+v", i, h)
		}
		sumRows += h.TotalSegmentRows
	}
	if sumRows != nRows {
		t.Fatalf("total segment rows across 3 shards = %d, want exact %d", sumRows, nRows)
	}

	qr, err := coord3.QueryDSL(`@all | service == "search"`, baseTS+10_000*1_000_000_000)
	if err != nil {
		t.Fatalf("post-rebalance query failed: %v", err)
	}
	if qr.MatchedRows != nRows {
		t.Fatalf("post-rebalance matched_rows=%d, want %d", qr.MatchedRows, nRows)
	}
}

func TestRebalanceLiveWritesAndStaleReplicaRepair(t *testing.T) {
	engineBin := findEngineBin()
	if engineBin == "" {
		t.Skip("kiba-engine binary not built (run `just test-cluster`)")
	}

	addrs := []string{pickFreeAddr(t), pickFreeAddr(t), pickFreeAddr(t)}
	cmds := make([]*exec.Cmd, 3)

	startOne := func(i int) {
		t.Helper()
		cmd := exec.Command(engineBin, "serve", "--addr", addrs[i], "--dir", t.TempDir(), "--sync", "flush")
		if err := cmd.Start(); err != nil {
			t.Fatalf("start shard %d: %v", i, err)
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

	startOne(0)
	startOne(1)

	coord2, err := NewCoordinatorWithRF(addrs[:2], 2, 5*time.Second)
	if err != nil {
		t.Fatalf("NewCoordinatorWithRF(2,2): %v", err)
	}
	defer coord2.Close()

	waitHealthy := func(c *Coordinator) {
		t.Helper()
		deadline := time.Now().Add(5 * time.Second)
		for {
			allOK := true
			for _, h := range c.Health() {
				if !h.Healthy {
					allOK = false
				}
			}
			if allOK {
				return
			}
			if time.Now().After(deadline) {
				t.Fatalf("shards not healthy: %+v", c.Health())
			}
			time.Sleep(25 * time.Millisecond)
		}
	}
	waitHealthy(coord2)

	baseTS := int64(1_735_000_000_000_000_000)
	makeBatch := func(start, count int) []wire.IngestEvent {
		evs := make([]wire.IngestEvent, count)
		for i := 0; i < count; i++ {
			idx := start + i
			evs[i] = wire.IngestEvent{
				TimestampNS: baseTS + int64(idx)*1_000_000_000,
				ShardKey:    uint64(idx*31 + 1),
				Kind:        wire.KindLog,
				Severity:    9,
				Attrs:       map[string]any{"service": "orders", "seq": int64(idx)},
			}
		}
		return evs
	}

	// Historical batch on 2 shards (RF=2 -> both shard 0 and shard 1 hold all 200 rows).
	if _, err := coord2.Ingest(makeBatch(0, 200)); err != nil {
		t.Fatalf("coord2 Ingest failed: %v", err)
	}
	if err := coord2.FlushAll(); err != nil {
		t.Fatalf("coord2 FlushAll failed: %v", err)
	}

	// Bring up empty shard 2, switch to 3-shard RF=2 coordinator, and send LIVE writes before rebalancing!
	// This creates divergent replicas (owner already has [H + L], non-owner has [H] only).
	startOne(2)
	coord3, err := NewCoordinatorWithRF(addrs, 2, 5*time.Second)
	if err != nil {
		t.Fatalf("NewCoordinatorWithRF(3,2): %v", err)
	}
	defer coord3.Close()
	waitHealthy(coord3)

	if _, err := coord3.Ingest(makeBatch(200, 100)); err != nil {
		t.Fatalf("coord3 live Ingest failed: %v", err)
	}
	if err := coord3.FlushAll(); err != nil {
		t.Fatalf("coord3 FlushAll failed: %v", err)
	}

	if _, err := coord3.Rebalance(); err != nil {
		t.Fatalf("Rebalance with live writes failed: %v", err)
	}

	// Must have EXACT 300 logical rows (no duplication of [H] from non-owner onto owner!).
	qr, err := coord3.QueryDSL(`@all | service == "orders"`, baseTS+10_000*1_000_000_000)
	if err != nil {
		t.Fatalf("post-rebalance query failed: %v", err)
	}
	if qr.MatchedRows != 300 {
		t.Fatalf("expected exact 300 rows after RF=2 scale-out with live writes, got %d", qr.MatchedRows)
	}

	// Every vbucket's replica pair must hold identical digests after rebalance.
	digests := make([][64]wire.VBucketDigest, 3)
	for i, cl := range coord3.clients {
		vd, err := cl.VBucketDigests()
		if err != nil {
			t.Fatalf("VBucketDigests shard %d: %v", i, err)
		}
		digests[i] = vd
	}
	for vb := 0; vb < 64; vb++ {
		owners := coord3.ring.Replicas(uint8(vb))
		if digests[owners[0]][vb] != digests[owners[1]][vb] {
			t.Fatalf("vb %d replica digests diverged after rebalance: owner %d=%+v vs owner %d=%+v",
				vb, owners[0], digests[owners[0]][vb], owners[1], digests[owners[1]][vb])
		}
	}
}

func TestLiveScaleDownThreeToTwoDrainZeroDataLoss(t *testing.T) {
	engineBin := findEngineBin()
	if engineBin == "" {
		t.Skip("kiba-engine binary not built (run `just test-cluster`)")
	}

	addrs := []string{pickFreeAddr(t), pickFreeAddr(t), pickFreeAddr(t)}
	cmds := make([]*exec.Cmd, 3)
	for i := 0; i < 3; i++ {
		cmd := exec.Command(engineBin, "serve", "--addr", addrs[i], "--dir", t.TempDir(), "--sync", "flush")
		if err := cmd.Start(); err != nil {
			t.Fatalf("start shard %d: %v", i, err)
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

	coord3, err := NewCoordinatorWithRF(addrs, 2, 5*time.Second)
	if err != nil {
		t.Fatalf("NewCoordinatorWithRF(3,2): %v", err)
	}
	defer coord3.Close()

	deadline := time.Now().Add(5 * time.Second)
	for {
		allOK := true
		for _, h := range coord3.Health() {
			if !h.Healthy {
				allOK = false
			}
		}
		if allOK {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("3 shards not healthy: %+v", coord3.Health())
		}
		time.Sleep(25 * time.Millisecond)
	}

	baseTS := int64(1_735_000_000_000_000_000)
	const nRows = 360
	evs := make([]wire.IngestEvent, nRows)
	for i := 0; i < nRows; i++ {
		evs[i] = wire.IngestEvent{
			TimestampNS: baseTS + int64(i)*1_000_000_000,
			ShardKey:    uint64(i*4099 + 17),
			Kind:        wire.KindSpan,
			Severity:    9,
			Attrs:       map[string]any{"service": "drain-svc", "latency_ms": int64(10 + i%50)},
		}
	}
	if _, err := coord3.Ingest(evs); err != nil {
		t.Fatalf("3-shard Ingest failed: %v", err)
	}
	if err := coord3.FlushAll(); err != nil {
		t.Fatalf("3-shard FlushAll failed: %v", err)
	}

	// Drain shard 2 into shards 0 and 1.
	dres, err := coord3.Drain(2)
	if err != nil {
		t.Fatalf("Drain(2) failed: %v", err)
	}
	if dres.TargetShards != 2 {
		t.Fatalf("unexpected DrainResult: %+v", dres)
	}

	// Departing shard 2 must now hold 0 rows.
	if h2 := coord3.Health()[2]; h2.TotalSegmentRows != 0 || h2.MemtableRows != 0 {
		t.Fatalf("expected departing shard 2 empty after Drain(2), got %+v", h2)
	}

	// Hard-kill departing shard 2 and query with 2-shard RF=2 coordinator -> exact 360 rows!
	_ = cmds[2].Process.Kill()
	_, _ = cmds[2].Process.Wait()
	cmds[2] = nil

	coord2, err := NewCoordinatorWithRF(addrs[:2], 2, 5*time.Second)
	if err != nil {
		t.Fatalf("NewCoordinatorWithRF(2,2): %v", err)
	}
	defer coord2.Close()

	qr, err := coord2.QueryDSL(`@all | service == "drain-svc"`, baseTS+10_000*1_000_000_000)
	if err != nil {
		t.Fatalf("post-drain 2-shard query failed: %v", err)
	}
	if qr.MatchedRows != nRows {
		t.Fatalf("expected exact %d rows after 3->2 drain, got %d", nRows, qr.MatchedRows)
	}
}
