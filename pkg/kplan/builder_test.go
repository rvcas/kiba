package kplan

import (
	"encoding/binary"
	"encoding/hex"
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

func TestGoldenVectorParity(t *testing.T) {
	const goldenHex = "4b504c4e01000100e803000000000000d0070000000000000a00080002030101010000000a000000" +
		"0400040000000000070000000700000008000200130000000a0000001d0000000100000000000000" +
		"01000000000000000a00040025000000040000002900000004000100340000000500000039000000" +
		"040405003a000000050000003f000000010000000400000005000000000000000200000003000000" +
		"060000000000000001000000020000000700000000000000090002006e0000000b00000079000000" +
		"000000004f0000000600000000000000000000000000000003000000550000000000000000000000" +
		"005847f80d0000000000000000000000000000005500000005000000ffffffff070000005a000000" +
		"0a0000006400000003000000ffffffff090000000000000000000000670000000700000009000000" +
		"7365727669636508000000636865636b6f75746c6174656e63795f6d73fa00000000000000626f64" +
		"790700000074696d656f757472657472790174726163650102030405060708090a0b0c0d0e0f107265" +
		"67696f6e636f756e746c6174656e63795f6d737039396572725f706374687474702e737461747573" +
		"f401000000000000"
	var trace [16]byte
	for i := range trace {
		trace[i] = byte(i + 1)
	}
	raw, err := New().
		TimeRange(1000, 2000).
		Where(And(
			And(EqStr("service", "checkout"), GtInt("latency_ms", 250)),
			Or(Contains("body", "timeout"), And(EqBool("retry", true), EqTrace(trace))),
		)).
		GroupBy("region").
		GroupByTime(time.Minute).
		Count().
		P99("latency_ms", "p99").
		Rate(GteInt("http.status", 500), "err_pct").
		Top(10, "p99").
		Build()
	if err != nil {
		t.Fatalf("Build failed: %v", err)
	}
	if got := hex.EncodeToString(raw); got != goldenHex {
		t.Fatalf("golden hex mismatch:\n got=%s\nwant=%s", got, goldenHex)
	}
}

func TestKQLv2PredicateOps(t *testing.T) {
	raw, err := New().
		Where(And(
			And(Regex("body", "err|timeout"), NotRegex("body", "health")),
			And(StartsWith("service", "auth-"), EndsWith("service", "-api")),
		)).
		Take(10).
		Build()
	if err != nil {
		t.Fatalf("Build failed: %v", err)
	}
	if got := binary.LittleEndian.Uint16(raw[24:26]); got != 7 {
		t.Fatalf("expected 7 exprs, got %d", got)
	}
	ops := []Op{
		Op(raw[planHeaderSize+0*planExprSize]),
		Op(raw[planHeaderSize+1*planExprSize]),
		Op(raw[planHeaderSize+3*planExprSize]),
		Op(raw[planHeaderSize+4*planExprSize]),
	}
	want := []Op{OpRegex, OpNotRegex, OpStartsWith, OpEndsWith}
	for i := range want {
		if ops[i] != want[i] {
			t.Fatalf("expr[%d] op=%d want=%d", i, ops[i], want[i])
		}
	}
}

