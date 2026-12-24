package otlp

import (
	"encoding/hex"
	"testing"

	collogspb "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	colmetricspb "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	coltracepb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	logspb "go.opentelemetry.io/proto/otlp/logs/v1"
	metricspb "go.opentelemetry.io/proto/otlp/metrics/v1"
	resourcepb "go.opentelemetry.io/proto/otlp/resource/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"
	"google.golang.org/protobuf/proto"

	"github.com/rvcas/kiba/internal/wire"
)

func kvStr(k, v string) *commonpb.KeyValue {
	return &commonpb.KeyValue{Key: k, Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: v}}}
}

func kvInt(k string, v int64) *commonpb.KeyValue {
	return &commonpb.KeyValue{Key: k, Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_IntValue{IntValue: v}}}
}

func kvBool(k string, v bool) *commonpb.KeyValue {
	return &commonpb.KeyValue{Key: k, Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_BoolValue{BoolValue: v}}}
}

func f64Ptr(v float64) *float64 { return &v }

func TestDecodeLogsProto(t *testing.T) {
	traceRaw := []byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16}
	spanRaw := []byte{0xa1, 0xa2, 0xa3, 0xa4, 0xa5, 0xa6, 0xa7, 0xa8}

	req := &collogspb.ExportLogsServiceRequest{
		ResourceLogs: []*logspb.ResourceLogs{{
			Resource: &resourcepb.Resource{
				Attributes: []*commonpb.KeyValue{
					kvStr("service.name", "checkout"),
					kvStr("region", "us-west-2"),
				},
			},
			ScopeLogs: []*logspb.ScopeLogs{{
				Scope: &commonpb.InstrumentationScope{
					Name:       "otel.logger",
					Version:    "1.4.0",
					Attributes: []*commonpb.KeyValue{kvStr("scope.team", "payments")},
				},
				LogRecords: []*logspb.LogRecord{{
					TimeUnixNano:   1735000010000000000,
					SeverityNumber: logspb.SeverityNumber_SEVERITY_NUMBER_ERROR,
					SeverityText:   "ERROR",
					Body:           &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: "deadlock-proto-9"}},
					Attributes: []*commonpb.KeyValue{
						kvInt("http.status", 502),
						kvBool("retriable", true),
						{
							Key: "tags",
							Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_ArrayValue{
								ArrayValue: &commonpb.ArrayValue{Values: []*commonpb.AnyValue{
									{Value: &commonpb.AnyValue_StringValue{StringValue: "alpha"}},
									{Value: &commonpb.AnyValue_IntValue{IntValue: 7}},
								}},
							}},
						},
					},
					TraceId: traceRaw,
					SpanId:  spanRaw,
				}},
			}},
		}},
	}

	raw, err := proto.Marshal(req)
	if err != nil {
		t.Fatalf("marshal logs proto: %v", err)
	}
	events, err := DecodeLogsProto(raw)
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
	if ev.Attrs["scope.version"] != "1.4.0" || ev.Attrs["scope.team"] != "payments" {
		t.Fatalf("missing scope attrs: %+v", ev.Attrs)
	}
	if ev.Attrs["tags"] != `["alpha",7]` {
		t.Fatalf("unexpected nested array value: %v", ev.Attrs["tags"])
	}
}

func TestDecodeTracesProto(t *testing.T) {
	traceRaw := []byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16}
	spanRaw := []byte{0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88}
	parentRaw := []byte{0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08}

	req := &coltracepb.ExportTraceServiceRequest{
		ResourceSpans: []*tracepb.ResourceSpans{{
			Resource: &resourcepb.Resource{Attributes: []*commonpb.KeyValue{kvStr("service.name", "payments")}},
			ScopeSpans: []*tracepb.ScopeSpans{{
				Scope: &commonpb.InstrumentationScope{Name: "otel-http", Version: "2.0.0"},
				Spans: []*tracepb.Span{{
					TraceId:           traceRaw,
					SpanId:            spanRaw,
					ParentSpanId:      parentRaw,
					Name:              "POST /pay",
					Kind:              tracepb.Span_SPAN_KIND_SERVER,
					StartTimeUnixNano: 1735000020000000000,
					EndTimeUnixNano:   1735000020450000000,
					Attributes:        []*commonpb.KeyValue{kvInt("http.status", 503)},
					Events: []*tracepb.Span_Event{{
						TimeUnixNano: 1735000020100000000,
						Name:         "exception",
						Attributes:   []*commonpb.KeyValue{kvStr("exception.type", "PoolExhausted")},
					}},
					Links: []*tracepb.Span_Link{{
						TraceId: traceRaw,
						SpanId:  parentRaw,
					}},
					Status: &tracepb.Status{
						Code:    tracepb.Status_STATUS_CODE_ERROR,
						Message: "db pool exhausted",
					},
				}},
			}},
		}},
	}

	raw, err := proto.Marshal(req)
	if err != nil {
		t.Fatalf("marshal traces proto: %v", err)
	}
	events, err := DecodeTracesProto(raw)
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
	if ev.Attrs["span.events_count"] != int64(1) || ev.Attrs["span.links_count"] != int64(1) {
		t.Fatalf("missing span events/links counts: %+v", ev.Attrs)
	}
}

func TestDecodeMetricsProtoAndJSON(t *testing.T) {
	req := &colmetricspb.ExportMetricsServiceRequest{
		ResourceMetrics: []*metricspb.ResourceMetrics{{
			Resource: &resourcepb.Resource{Attributes: []*commonpb.KeyValue{kvStr("service.name", "gateway")}},
			ScopeMetrics: []*metricspb.ScopeMetrics{{
				Scope: &commonpb.InstrumentationScope{Name: "runtime"},
				Metrics: []*metricspb.Metric{
					{
						Name: "cpu.utilization",
						Unit: "%",
						Data: &metricspb.Metric_Gauge{Gauge: &metricspb.Gauge{
							DataPoints: []*metricspb.NumberDataPoint{{
								TimeUnixNano: 1735000030000000000,
								Value:        &metricspb.NumberDataPoint_AsDouble{AsDouble: 72.5},
								Attributes:   []*commonpb.KeyValue{kvStr("host", "node-1")},
							}},
						}},
					},
					{
						Name: "http.requests",
						Unit: "1",
						Data: &metricspb.Metric_Sum{Sum: &metricspb.Sum{
							DataPoints: []*metricspb.NumberDataPoint{{
								TimeUnixNano: 1735000031000000000,
								Value:        &metricspb.NumberDataPoint_AsInt{AsInt: 42},
							}},
						}},
					},
					{
						Name: "http.server.duration",
						Unit: "ms",
						Data: &metricspb.Metric_Histogram{Histogram: &metricspb.Histogram{
							DataPoints: []*metricspb.HistogramDataPoint{{
								TimeUnixNano: 1735000032000000000,
								Count:        4,
								Sum:          f64Ptr(800.0),
								Min:          f64Ptr(50.0),
								Max:          f64Ptr(420.0),
							}},
						}},
					},
					{
						Name: "rpc.latency",
						Unit: "ms",
						Data: &metricspb.Metric_ExponentialHistogram{ExponentialHistogram: &metricspb.ExponentialHistogram{
							DataPoints: []*metricspb.ExponentialHistogramDataPoint{{
								TimeUnixNano: 1735000033000000000,
								Count:        5,
								Sum:          f64Ptr(250.0),
								Min:          f64Ptr(10.0),
								Max:          f64Ptr(120.0),
							}},
						}},
					},
				},
			}},
		}},
	}

	raw, err := proto.Marshal(req)
	if err != nil {
		t.Fatalf("marshal metrics proto: %v", err)
	}
	evs, err := DecodeMetricsProto(raw)
	if err != nil {
		t.Fatalf("DecodeMetricsProto failed: %v", err)
	}
	if len(evs) != 4 {
		t.Fatalf("expected 4 metric events, got %d", len(evs))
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
	if evs[3].Attrs["metric.type"] != "exponential_histogram" || evs[3].Attrs["value"] != 50.0 || evs[3].Attrs["min"] != 10.0 {
		t.Fatalf("unexpected exponential histogram event: %+v", evs[3])
	}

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
