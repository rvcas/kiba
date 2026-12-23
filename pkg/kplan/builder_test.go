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
