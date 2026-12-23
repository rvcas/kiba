package otlp

import (
	"encoding/binary"
	"encoding/hex"
	"math"
	"testing"

	"github.com/rvcas/kiba/internal/wire"
)

// Tiny Proto3 wire encoder helpers used solely by tests (zero external deps).
func pbAppendTag(dst []byte, field uint32, wt uint8) []byte {
	return binary.AppendUvarint(dst, uint64(field)<<3|uint64(wt))
}

func pbVarint(field uint32, v uint64) []byte {
	b := pbAppendTag(nil, field, wtVarint)
	return binary.AppendUvarint(b, v)
}

func pbFixed64(field uint32, v uint64) []byte {
	b := pbAppendTag(nil, field, wtFixed64)
	return binary.LittleEndian.AppendUint64(b, v)
}

func pbDouble(field uint32, v float64) []byte {
	return pbFixed64(field, math.Float64bits(v))
}

func pbBytes(field uint32, data []byte) []byte {
	b := pbAppendTag(nil, field, wtBytes)
	b = binary.AppendUvarint(b, uint64(len(data)))
	return append(b, data...)
}

func pbString(field uint32, s string) []byte {
	return pbBytes(field, []byte(s))
}

func pbConcat(parts ...[]byte) []byte {
	var out []byte
	for _, p := range parts {
		out = append(out, p...)
	}
	return out
}

func pbKVStr(k, v string) []byte {
	av := pbString(1, v)
	return pbConcat(pbString(1, k), pbBytes(2, av))
}

func pbKVInt(k string, v int64) []byte {
	av := pbVarint(3, uint64(v))
	return pbConcat(pbString(1, k), pbBytes(2, av))
}

func pbKVBool(k string, v bool) []byte {
	var bv uint64
	if v {
		bv = 1
	}
	av := pbVarint(2, bv)
	return pbConcat(pbString(1, k), pbBytes(2, av))
}

func TestDecodeLogsProto(t *testing.T) {
	traceRaw := []byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16}
	spanRaw := []byte{0xa1, 0xa2, 0xa3, 0xa4, 0xa5, 0xa6, 0xa7, 0xa8}

	logRec := pbConcat(
		pbFixed64(1, 1735000010000000000),              // time_unix_nano
		pbVarint(2, 17),                                // severity_number = ERROR
		pbString(3, "ERROR"),                           // severity_text
		pbBytes(5, pbString(1, "deadlock-proto-9")),    // body = AnyValue.string_value
		pbBytes(6, pbKVInt("http.status", 502)),        // attributes
		pbBytes(6, pbKVBool("retriable", true)),        // attributes
		pbBytes(9, traceRaw),                           // trace_id
		pbBytes(10, spanRaw),                           // span_id
	)
	scopeLogs := pbConcat(
		pbBytes(1, pbString(1, "otel.logger")),
		pbBytes(2, logRec),
	)
	res := pbConcat(
		pbBytes(1, pbKVStr("service.name", "checkout")),
		pbBytes(1, pbKVStr("region", "us-west-2")),
	)
	req := pbBytes(1, pbConcat(pbBytes(1, res), pbBytes(2, scopeLogs)))

	events, err := DecodeLogsProto(req)
	if err != nil {
		t.Fatalf("DecodeLogsProto failed: %v", err)
	}
	if len(events) != 1 {
		t.Fatalf("expected 1 log event, got %d", len(events))
	}
	ev := events[0]
	if ev.Kind != wire.KindLog || ev.Severity != 17 || ev.TimestampNS != 1735000010000000000 {
		t.Fatalf("unexpected envelope: %+v", ev)
	}
	if hex.EncodeToString(ev.TraceID[:]) != hex.EncodeToString(traceRaw) {
		t.Fatalf("trace_id mismatch: %x", ev.TraceID)
	}
	if hex.EncodeToString(ev.SpanID[:]) != hex.EncodeToString(spanRaw) {
		t.Fatalf("span_id mismatch: %x", ev.SpanID)
	}
	if ev.Attrs["service"] != "checkout" || ev.Attrs["body"] != "deadlock-proto-9" || ev.Attrs["http.status"] != int64(502) || ev.Attrs["retriable"] != true {
		t.Fatalf("unexpected attrs: %+v", ev.Attrs)
	}
}

func TestDecodeTracesProto(t *testing.T) {
	traceRaw := []byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16}
	spanRaw := []byte{0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88}
	parentRaw := []byte{0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08}

	statusMsg := pbConcat(pbString(2, "db pool exhausted"), pbVarint(3, 2))
	span := pbConcat(
		pbBytes(1, traceRaw),
		pbBytes(2, spanRaw),
		pbBytes(4, parentRaw),
		pbString(5, "POST /pay"),
		pbVarint(6, 2), // SERVER
		pbFixed64(7, 1735000020000000000),
		pbFixed64(8, 1735000020450000000),
		pbBytes(9, pbKVInt("http.status", 503)),
		pbBytes(15, statusMsg),
	)
	scopeSpans := pbConcat(pbBytes(1, pbString(1, "otel-http")), pbBytes(2, span))
	res := pbBytes(1, pbKVStr("service.name", "payments"))
	req := pbBytes(1, pbConcat(pbBytes(1, res), pbBytes(2, scopeSpans)))

	events, err := DecodeTracesProto(req)
	if err != nil {
		t.Fatalf("DecodeTracesProto failed: %v", err)
	}
	if len(events) != 1 {
		t.Fatalf("expected 1 span event, got %d", len(events))
	}
	ev := events[0]
	if ev.Kind != wire.KindSpan || ev.Severity != 17 || ev.TimestampNS != 1735000020000000000 {
		t.Fatalf("unexpected span envelope: %+v", ev)
	}
	if ev.Attrs["service"] != "payments" || ev.Attrs["span.name"] != "POST /pay" || ev.Attrs["latency_ms"] != 450.0 {
		t.Fatalf("unexpected span attrs: %+v", ev.Attrs)
	}
	if ev.Attrs["status.code"] != "ERROR" || ev.Attrs["status.message"] != "db pool exhausted" || ev.Attrs["parent_span_id"] != "0102030405060708" {
		t.Fatalf("unexpected status/parent attrs: %+v", ev.Attrs)
	}
}

func TestDecodeMetricsProtoAndJSON(t *testing.T) {
	// 1. Protobuf Gauge (as_double) + Sum (as_int) + Histogram (count/sum/min/max).
	dpGauge := pbConcat(
		pbFixed64(3, 1735000030000000000),
		pbDouble(4, 72.5),
		pbBytes(7, pbKVStr("host", "node-1")),
	)
	mGauge := pbConcat(
		pbString(1, "cpu.utilization"),
		pbString(3, "%"),
		pbBytes(5, pbBytes(1, dpGauge)),
	)

	dpSum := pbConcat(
		pbFixed64(3, 1735000031000000000),
		pbFixed64(6, 42),
	)
	mSum := pbConcat(
		pbString(1, "http.requests"),
		pbString(3, "1"),
		pbBytes(7, pbBytes(1, dpSum)),
	)

	dpHist := pbConcat(
		pbFixed64(3, 1735000032000000000),
		pbFixed64(4, 4),
		pbDouble(5, 800.0),
		pbDouble(11, 50.0),
		pbDouble(12, 420.0),
	)
	mHist := pbConcat(
		pbString(1, "http.server.duration"),
		pbString(3, "ms"),
		pbBytes(9, pbBytes(1, dpHist)),
	)

	sm := pbConcat(
		pbBytes(1, pbString(1, "runtime")),
		pbBytes(2, mGauge),
		pbBytes(2, mSum),
		pbBytes(2, mHist),
	)
	res := pbBytes(1, pbKVStr("service.name", "gateway"))
	req := pbBytes(1, pbConcat(pbBytes(1, res), pbBytes(2, sm)))

	evs, err := DecodeMetricsProto(req)
	if err != nil {
		t.Fatalf("DecodeMetricsProto failed: %v", err)
	}
	if len(evs) != 3 {
		t.Fatalf("expected 3 metric events, got %d", len(evs))
	}
	if evs[0].Kind != wire.KindMetric || evs[0].Attrs["metric.name"] != "cpu.utilization" || evs[0].Attrs["value"] != 72.5 || evs[0].Attrs["host"] != "node-1" {
		t.Fatalf("unexpected gauge event: %+v", evs[0])
	}
	if evs[1].Attrs["metric.name"] != "http.requests" || evs[1].Attrs["value"] != int64(42) || evs[1].Attrs["metric.type"] != "sum" {
		t.Fatalf("unexpected sum event: %+v", evs[1])
	}
	if evs[2].Attrs["metric.name"] != "http.server.duration" || evs[2].Attrs["value"] != 200.0 || evs[2].Attrs["max"] != 420.0 {
		t.Fatalf("unexpected histogram event: %+v", evs[2])
	}

	// 2. JSON ExportMetricsServiceRequest.
	jsonBody := `{
		"resourceMetrics": [{
			"resource": {"attributes": [{"key": "service.name", "value": {"stringValue": "checkout"}}]},
			"scopeMetrics": [{
				"scope": {"name": "otel-metrics"},
				"metrics": [
					{
						"name": "queue.depth",
						"unit": "1",
						"gauge": {
							"dataPoints": [{
								"timeUnixNano": "1735000040000000000",
								"asInt": "19",
								"attributes": [{"key": "queue", "value": {"stringValue": "orders"}}]
							}]
						}
					},
					{
						"name": "http.server.duration",
						"unit": "ms",
						"histogram": {
							"dataPoints": [{
								"timeUnixNano": "1735000041000000000",
								"count": "2",
								"sum": 300.0,
								"min": 100.0,
								"max": 200.0
							}]
						}
					}
				]
			}]
		}]
	}`
	jevs, err := DecodeMetrics([]byte(jsonBody))
	if err != nil {
		t.Fatalf("DecodeMetrics JSON failed: %v", err)
	}
	if len(jevs) != 2 {
		t.Fatalf("expected 2 JSON metric events, got %d", len(jevs))
	}
	if jevs[0].Kind != wire.KindMetric || jevs[0].Attrs["service"] != "checkout" || jevs[0].Attrs["value"] != int64(19) {
		t.Fatalf("unexpected JSON gauge: %+v", jevs[0])
	}
	if jevs[1].Attrs["metric.name"] != "http.server.duration" || jevs[1].Attrs["value"] != 150.0 || jevs[1].Attrs["max"] != 200.0 {
		t.Fatalf("unexpected JSON histogram: %+v", jevs[1])
	}
}
