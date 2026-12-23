package kplan

import (
	"encoding/binary"
	"testing"
	"time"
)

func TestEncodeKPLNBinaryLayout(t *testing.T) {
	raw := New().
		TimeRange(1_000, 2_000).
		Where(And(
			EqStr("service", "checkout"),
			GtInt("latency_ms", 250),
		)).
		GroupBy("region").
		GroupByTime(time.Minute).
		Count().
		P99("latency_ms", "p99").
		Rate(GteInt("http.status", 500), "err_pct").
		Top(10, "p99").
		Encode()

	if len(raw) < planHeaderSize {
		t.Fatalf("encoded plan too short: %d", len(raw))
	}
	if string(raw[0:4]) != "KPLN" {
		t.Fatalf("bad magic: %q", string(raw[0:4]))
	}
	if got := binary.LittleEndian.Uint16(raw[4:6]); got != Version {
		t.Fatalf("version mismatch: %d", got)
	}
	if got := binary.LittleEndian.Uint16(raw[6:8]); got != FlagHasTimeRange {
		t.Fatalf("flags mismatch: %d", got)
	}
	if got := int64(binary.LittleEndian.Uint64(raw[8:16])); got != 1_000 {
		t.Fatalf("start_ns mismatch: %d", got)
	}
	if got := int64(binary.LittleEndian.Uint64(raw[16:24])); got != 2_000 {
		t.Fatalf("end_ns mismatch: %d", got)
	}
	// 3 filter exprs (EqStr, GtInt, And) + 1 rate expr (GteInt) = 4
	if got := binary.LittleEndian.Uint16(raw[24:26]); got != 4 {
		t.Fatalf("expr_count mismatch: got %d, want 4", got)
	}
	if got := int16(binary.LittleEndian.Uint16(raw[26:28])); got != 2 {
		t.Fatalf("root_expr mismatch: got %d, want 2", got)
	}
	if raw[28] != 2 || raw[29] != 3 || ResultMode(raw[30]) != ResultAggregate {
		t.Fatalf("group/agg/mode mismatch: %d/%d/%d", raw[28], raw[29], raw[30])
	}
	if raw[31] != 1 {
		t.Fatalf("expected sort_desc=1")
	}
	if got := int16(binary.LittleEndian.Uint16(raw[32:34])); got != 1 {
		t.Fatalf("expected sort_col_idx=1 (p99), got %d", got)
	}
	if got := binary.LittleEndian.Uint32(raw[36:40]); got != 10 {
		t.Fatalf("expected limit=10, got %d", got)
	}
}

func TestBuilderValidationErrors(t *testing.T) {
	// Inverted time range.
	if _, err := New().TimeRange(500, 100).Build(); err == nil {
		t.Fatalf("expected error for inverted time range")
	}
	// Non-positive GroupByTime bucket.
	if _, err := New().GroupByTime(0).Build(); err == nil {
		t.Fatalf("expected error for zero GroupByTime bucket")
	}
	// Expression nesting exceeding depth limit.
	deep := Exists("ts")
	for i := 0; i < 70; i++ {
		deep = Not(deep)
	}
	if _, err := New().Where(deep).Build(); err == nil {
		t.Fatalf("expected error for expression depth > 64")
	}
	// Nil Rate predicate.
	if _, err := New().Rate(nil, "err_pct").Build(); err == nil {
		t.Fatalf("expected error for nil Rate predicate")
	}
	// Unknown sort alias in Top.
	if _, err := New().GroupBy("service").Count().Top(5, "missing_alias").Build(); err == nil {
		t.Fatalf("expected error for unknown sort alias")
	}
	// Filter on non-empty valid plan succeeds via Build().
	b, err := New().Where(EqStr("service", "auth")).Count().Build()
	if err != nil || len(b) < planHeaderSize {
		t.Fatalf("expected valid Build(), got len=%d err=%v", len(b), err)
	}
	// GroupBy with invalid count > 255.
	gb := New()
	for i := 0; i < 256; i++ {
		gb.GroupBy("k")
	}
	if _, err := gb.Build(); err == nil {
		t.Fatalf("expected error for > 255 group-by columns")
	}
}
