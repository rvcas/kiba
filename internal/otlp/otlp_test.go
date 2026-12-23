package otlp

import (
	"encoding/base64"
	"encoding/hex"
	"testing"

	"github.com/rvcas/kiba/internal/wire"
)

func TestDecodeLogs(t *testing.T) {
	traceHex := "0102030405060708090a0b0c0d0e0f10"
	spanHex := "a1a2a3a4a5a6a7a8"
	payload := `{
		"resourceLogs": [{
			"resource": {
				"attributes": [
					{"key": "service.name", "value": {"stringValue": "checkout"}},
					{"key": "region", "value": {"stringValue": "us-east-1"}}
				]
			},
			"scopeLogs": [{
				"scope": {"name": "checkout.logger", "version": "1.2.0"},
				"logRecords": [
					{
						"timeUnixNano": "1735000000000000000",
						"severityNumber": 17,
						"severityText": "ERROR",
						"body": {"stringValue": "payment gateway timeout"},
						"attributes": [
							{"key": "http.status", "value": {"intValue": "502"}},
							{"key": "retry", "value": {"boolValue": true}}
						],
						"traceId": "` + traceHex + `",
						"spanId": "` + spanHex + `"
					},
					{
						"observedTimeUnixNano": 1735000001000000000,
						"severityNumber": "SEVERITY_NUMBER_WARN",
						"body": {"stringValue": "slow query"},
						"attributes": [
							{"key": "latency_ms", "value": {"doubleValue": 412.5}}
						]
					}
				]
			}]
		}]
	}`

	events, err := DecodeLogs([]byte(payload))
	if err != nil {
		t.Fatalf("DecodeLogs failed: %v", err)
	}
	if len(events) != 2 {
		t.Fatalf("expected 2 events, got %d", len(events))
	}

	e0 := events[0]
	if e0.Kind != wire.KindLog || e0.Severity != 17 || e0.TimestampNS != 1735000000000000000 {
		t.Fatalf("unexpected log[0] envelope: %+v", e0)
	}
	if hex.EncodeToString(e0.TraceID[:]) != traceHex {
		t.Fatalf("traceId mismatch: got %x", e0.TraceID)
	}
	if hex.EncodeToString(e0.SpanID[:]) != spanHex {
		t.Fatalf("spanId mismatch: got %x", e0.SpanID)
	}
	if e0.Attrs["service"] != "checkout" || e0.Attrs["region"] != "us-east-1" {
		t.Fatalf("resource attrs not propagated: %+v", e0.Attrs)
	}
	if e0.Attrs["body"] != "payment gateway timeout" || e0.Attrs["http.status"] != int64(502) || e0.Attrs["retry"] != true {
		t.Fatalf("log record attrs mismatch: %+v", e0.Attrs)
	}

	e1 := events[1]
	if e1.Severity != 13 || e1.TimestampNS != 1735000001000000000 {
		t.Fatalf("unexpected log[1] envelope: %+v", e1)
	}
	if e1.Attrs["latency_ms"] != 412.5 {
		t.Fatalf("expected doubleValue 412.5, got %v", e1.Attrs["latency_ms"])
	}
}

func TestDecodeTraces(t *testing.T) {
	rawTrace := []byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16}
	b64Trace := base64.StdEncoding.EncodeToString(rawTrace)
	payload := `{
		"resourceSpans": [{
			"resource": {
				"attributes": [
					{"key": "service.name", "value": {"stringValue": "payments"}}
				]
			},
			"scopeSpans": [{
				"scope": {"name": "otel-http"},
				"spans": [{
					"traceId": "` + b64Trace + `",
					"spanId": "1122334455667788",
					"parentSpanId": "0102030405060708",
					"name": "POST /charge",
					"kind": 2,
					"startTimeUnixNano": "1735000000000000000",
					"endTimeUnixNano": "1735000000325000000",
					"attributes": [
						{"key": "http.status", "value": {"intValue": 503}}
					],
					"status": {
						"code": 2,
						"message": "card processor unavailable"
					}
				}]
			}]
		}]
	}`

	events, err := DecodeTraces([]byte(payload))
	if err != nil {
		t.Fatalf("DecodeTraces failed: %v", err)
	}
	if len(events) != 1 {
		t.Fatalf("expected 1 span event, got %d", len(events))
	}

	ev := events[0]
	if ev.Kind != wire.KindSpan || ev.Severity != 17 || ev.TimestampNS != 1735000000000000000 {
		t.Fatalf("unexpected span envelope: %+v", ev)
	}
	if hex.EncodeToString(ev.TraceID[:]) != hex.EncodeToString(rawTrace) {
		t.Fatalf("base64 traceId decode failed: got %x", ev.TraceID)
	}
	if ev.Attrs["service"] != "payments" || ev.Attrs["span.name"] != "POST /charge" || ev.Attrs["span.kind"] != "SERVER" {
		t.Fatalf("span metadata mismatch: %+v", ev.Attrs)
	}
	if ev.Attrs["latency_ms"] != 325.0 {
		t.Fatalf("expected latency_ms=325.0, got %v", ev.Attrs["latency_ms"])
	}
	if ev.Attrs["status.code"] != "ERROR" || ev.Attrs["status.message"] != "card processor unavailable" {
		t.Fatalf("span status mismatch: %+v", ev.Attrs)
	}
	if ev.Attrs["parent_span_id"] != "0102030405060708" {
		t.Fatalf("parent_span_id mismatch: %v", ev.Attrs["parent_span_id"])
	}
}
