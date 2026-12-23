// Package otlp implements zero-dependency OpenTelemetry OTLP/HTTP JSON decoding
// for POST /v1/logs (ExportLogsServiceRequest) and POST /v1/traces
// (ExportTraceServiceRequest), converting batches directly into Kiba wire events.
package otlp

import (
	"bytes"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"hash/fnv"
	"strconv"
	"strings"
	"time"

	"github.com/rvcas/kiba/internal/wire"
)

// flexInt64 unmarshals Proto3 JSON int64/fixed64 values which may be encoded
// either as decimal strings ("1735000000000000000") or raw JSON numbers.
type flexInt64 int64

func (f *flexInt64) UnmarshalJSON(b []byte) error {
	b = bytes.TrimSpace(b)
	if len(b) == 0 || bytes.Equal(b, []byte("null")) {
		*f = 0
		return nil
	}
	if b[0] == '"' {
		var s string
		if err := json.Unmarshal(b, &s); err != nil {
			return err
		}
		if s == "" {
			*f = 0
			return nil
		}
		v, err := strconv.ParseInt(s, 10, 64)
		if err != nil {
			uv, uerr := strconv.ParseUint(s, 10, 64)
			if uerr != nil {
				return err
			}
			*f = flexInt64(uv)
			return nil
		}
		*f = flexInt64(v)
		return nil
	}
	var v int64
	if err := json.Unmarshal(b, &v); err != nil {
		var uv uint64
		if uerr := json.Unmarshal(b, &uv); uerr != nil {
			return err
		}
		*f = flexInt64(uv)
		return nil
	}
	*f = flexInt64(v)
	return nil
}

// flexEnum unmarshals an OTLP enum encoded either as an integer or as its Proto3 string name.
type flexEnum struct {
	Num int
	Str string
}

func (e *flexEnum) UnmarshalJSON(b []byte) error {
	b = bytes.TrimSpace(b)
	if len(b) == 0 || bytes.Equal(b, []byte("null")) {
		return nil
	}
	if b[0] == '"' {
		return json.Unmarshal(b, &e.Str)
	}
	return json.Unmarshal(b, &e.Num)
}

type keyValue struct {
	Key   string   `json:"key"`
	Value anyValue `json:"value"`
}

type anyValue struct {
	StringValue *string         `json:"stringValue,omitempty"`
	BoolValue   *bool           `json:"boolValue,omitempty"`
	IntValue    *flexInt64      `json:"intValue,omitempty"`
	DoubleValue *float64        `json:"doubleValue,omitempty"`
	BytesValue  *string         `json:"bytesValue,omitempty"`
	ArrayValue  json.RawMessage `json:"arrayValue,omitempty"`
	KVListValue json.RawMessage `json:"kvlistValue,omitempty"`
}

func (a anyValue) toGoValue() (any, bool) {
	switch {
	case a.StringValue != nil:
		return *a.StringValue, true
	case a.BoolValue != nil:
		return *a.BoolValue, true
	case a.IntValue != nil:
		return int64(*a.IntValue), true
	case a.DoubleValue != nil:
		return *a.DoubleValue, true
	case a.BytesValue != nil:
		return *a.BytesValue, true
	case len(a.ArrayValue) > 0 && !bytes.Equal(a.ArrayValue, []byte("null")):
		return string(a.ArrayValue), true
	case len(a.KVListValue) > 0 && !bytes.Equal(a.KVListValue, []byte("null")):
		return string(a.KVListValue), true
	default:
		return nil, false
	}
}

type otlpResource struct {
	Attributes []keyValue `json:"attributes"`
}

type otlpScope struct {
	Name    string `json:"name"`
	Version string `json:"version"`
}

type exportLogsRequest struct {
	ResourceLogs []struct {
		Resource  otlpResource `json:"resource"`
		ScopeLogs []struct {
			Scope      otlpScope `json:"scope"`
			LogRecords []struct {
				TimeUnixNano         flexInt64  `json:"timeUnixNano"`
				ObservedTimeUnixNano flexInt64  `json:"observedTimeUnixNano"`
				SeverityNumber       flexEnum   `json:"severityNumber"`
				SeverityText         string     `json:"severityText"`
				Body                 *anyValue  `json:"body"`
				Attributes           []keyValue `json:"attributes"`
				TraceID              string     `json:"traceId"`
				SpanID               string     `json:"spanId"`
			} `json:"logRecords"`
		} `json:"scopeLogs"`
	} `json:"resourceLogs"`
}

type exportTraceRequest struct {
	ResourceSpans []struct {
		Resource   otlpResource `json:"resource"`
		ScopeSpans []struct {
			Scope otlpScope `json:"scope"`
			Spans []struct {
				TraceID           string     `json:"traceId"`
				SpanID            string     `json:"spanId"`
				ParentSpanID      string     `json:"parentSpanId"`
				Name              string     `json:"name"`
				Kind              flexEnum   `json:"kind"`
				StartTimeUnixNano flexInt64  `json:"startTimeUnixNano"`
				EndTimeUnixNano   flexInt64  `json:"endTimeUnixNano"`
				Attributes        []keyValue `json:"attributes"`
				Status            struct {
					Code    flexEnum `json:"code"`
					Message string   `json:"message"`
				} `json:"status"`
			} `json:"spans"`
		} `json:"scopeSpans"`
	} `json:"resourceSpans"`
}

// DecodeLogs decodes an OTLP/HTTP JSON ExportLogsServiceRequest into Kiba wire events.
func DecodeLogs(body []byte) ([]wire.IngestEvent, error) {
	var req exportLogsRequest
	if err := json.Unmarshal(body, &req); err != nil {
		return nil, fmt.Errorf("decode OTLP logs JSON: %w", err)
	}

	nowNS := time.Now().UnixNano()
	var events []wire.IngestEvent

	for _, rl := range req.ResourceLogs {
		resAttrs, service := extractResourceAttrs(rl.Resource.Attributes)
		for _, sl := range rl.ScopeLogs {
			for _, rec := range sl.LogRecords {
				attrs := cloneMap(resAttrs, len(rec.Attributes)+4)
				if sl.Scope.Name != "" {
					if _, exists := attrs["scope.name"]; !exists {
						attrs["scope.name"] = sl.Scope.Name
					}
				}
				for _, kv := range rec.Attributes {
					if v, ok := kv.Value.toGoValue(); ok && kv.Key != "" {
						attrs[kv.Key] = v
					}
				}
				if rec.Body != nil {
					if v, ok := rec.Body.toGoValue(); ok {
						attrs["body"] = v
					}
				}
				if service != "" {
					attrs["service"] = service
				}

				ts := int64(rec.TimeUnixNano)
				if ts == 0 {
					ts = int64(rec.ObservedTimeUnixNano)
				}
				if ts == 0 {
					ts = nowNS
				}

				ev := wire.IngestEvent{
					TimestampNS: ts,
					Kind:        wire.KindLog,
					Severity:    resolveLogSeverity(rec.SeverityNumber, rec.SeverityText),
					Attrs:       attrs,
				}
				decodeHexOrBase64(rec.TraceID, ev.TraceID[:])
				decodeHexOrBase64(rec.SpanID, ev.SpanID[:])
				ev.ShardKey = deriveShardKey(attrs, ev.TraceID, ts)
				events = append(events, ev)
			}
		}
	}
	return events, nil
}

// DecodeTraces decodes an OTLP/HTTP JSON ExportTraceServiceRequest into Kiba wire events.
func DecodeTraces(body []byte) ([]wire.IngestEvent, error) {
	var req exportTraceRequest
	if err := json.Unmarshal(body, &req); err != nil {
		return nil, fmt.Errorf("decode OTLP traces JSON: %w", err)
	}

	nowNS := time.Now().UnixNano()
	var events []wire.IngestEvent

	for _, rs := range req.ResourceSpans {
		resAttrs, service := extractResourceAttrs(rs.Resource.Attributes)
		for _, ss := range rs.ScopeSpans {
			for _, sp := range ss.Spans {
				attrs := cloneMap(resAttrs, len(sp.Attributes)+8)
				if ss.Scope.Name != "" {
					if _, exists := attrs["scope.name"]; !exists {
						attrs["scope.name"] = ss.Scope.Name
					}
				}
				for _, kv := range sp.Attributes {
					if v, ok := kv.Value.toGoValue(); ok && kv.Key != "" {
						attrs[kv.Key] = v
					}
				}
				if service != "" {
					attrs["service"] = service
				}
				if sp.Name != "" {
					attrs["span.name"] = sp.Name
				}
				if kindStr := spanKindName(sp.Kind); kindStr != "" {
					attrs["span.kind"] = kindStr
				}
				if sp.ParentSpanID != "" {
					var pid [8]byte
					if decodeHexOrBase64(sp.ParentSpanID, pid[:]) {
						attrs["parent_span_id"] = hex.EncodeToString(pid[:])
					} else {
						attrs["parent_span_id"] = sp.ParentSpanID
					}
				}

				startNS := int64(sp.StartTimeUnixNano)
				endNS := int64(sp.EndTimeUnixNano)
				ts := startNS
				if ts == 0 {
					ts = endNS
				}
				if ts == 0 {
					ts = nowNS
				}
				if startNS > 0 && endNS >= startNS {
					if _, exists := attrs["latency_ms"]; !exists {
						attrs["latency_ms"] = float64(endNS-startNS) / 1e6
					}
				}

				sev := uint8(9) // INFO
				if isSpanStatusError(sp.Status.Code) {
					sev = 17 // ERROR
					attrs["status.code"] = "ERROR"
				} else if isSpanStatusOK(sp.Status.Code) {
					attrs["status.code"] = "OK"
				}
				if sp.Status.Message != "" {
					attrs["status.message"] = sp.Status.Message
				}

				ev := wire.IngestEvent{
					TimestampNS: ts,
					Kind:        wire.KindSpan,
					Severity:    sev,
					Attrs:       attrs,
				}
				decodeHexOrBase64(sp.TraceID, ev.TraceID[:])
				decodeHexOrBase64(sp.SpanID, ev.SpanID[:])
				ev.ShardKey = deriveShardKey(attrs, ev.TraceID, ts)
				events = append(events, ev)
			}
		}
	}
	return events, nil
}

type otlpNumberDataPoint struct {
	StartTimeUnixNano flexInt64  `json:"startTimeUnixNano"`
	TimeUnixNano      flexInt64  `json:"timeUnixNano"`
	AsDouble          *float64   `json:"asDouble,omitempty"`
	AsInt             *flexInt64 `json:"asInt,omitempty"`
	Attributes        []keyValue `json:"attributes"`
}

type otlpHistogramDataPoint struct {
	StartTimeUnixNano flexInt64  `json:"startTimeUnixNano"`
	TimeUnixNano      flexInt64  `json:"timeUnixNano"`
	Count             flexInt64  `json:"count"`
	Sum               *float64   `json:"sum,omitempty"`
	Min               *float64   `json:"min,omitempty"`
	Max               *float64   `json:"max,omitempty"`
	Attributes        []keyValue `json:"attributes"`
}

type exportMetricsRequest struct {
	ResourceMetrics []struct {
		Resource     otlpResource `json:"resource"`
		ScopeMetrics []struct {
			Scope   otlpScope `json:"scope"`
			Metrics []struct {
				Name      string `json:"name"`
				Unit      string `json:"unit"`
				Gauge     *struct {
					DataPoints []otlpNumberDataPoint `json:"dataPoints"`
				} `json:"gauge,omitempty"`
				Sum *struct {
					DataPoints []otlpNumberDataPoint `json:"dataPoints"`
				} `json:"sum,omitempty"`
				Histogram *struct {
					DataPoints []otlpHistogramDataPoint `json:"dataPoints"`
				} `json:"histogram,omitempty"`
				Summary *struct {
					DataPoints []otlpHistogramDataPoint `json:"dataPoints"`
				} `json:"summary,omitempty"`
			} `json:"metrics"`
		} `json:"scopeMetrics"`
	} `json:"resourceMetrics"`
}

// DecodeMetrics decodes an OTLP/HTTP JSON ExportMetricsServiceRequest into Kiba KindMetric events.
func DecodeMetrics(body []byte) ([]wire.IngestEvent, error) {
	var req exportMetricsRequest
	if err := json.Unmarshal(body, &req); err != nil {
		return nil, fmt.Errorf("decode OTLP metrics JSON: %w", err)
	}

	nowNS := time.Now().UnixNano()
	var events []wire.IngestEvent
	var zeroTrace [16]byte

	appendNumberPoints := func(dps []otlpNumberDataPoint, resAttrs map[string]any, service, scopeName, name, unit, mtype string) {
		for _, dp := range dps {
			attrs := newMetricAttrs(resAttrs, service, scopeName, name, unit, mtype)
			for _, kv := range dp.Attributes {
				if v, ok := kv.Value.toGoValue(); ok && kv.Key != "" {
					attrs[kv.Key] = v
				}
			}
			applyMetricCanonicalAttrs(attrs, service, name, unit, mtype)
			if dp.AsInt != nil {
				attrs["value"] = int64(*dp.AsInt)
			} else if dp.AsDouble != nil {
				attrs["value"] = *dp.AsDouble
			}
			ts := int64(dp.TimeUnixNano)
			if ts == 0 {
				ts = int64(dp.StartTimeUnixNano)
			}
			if ts == 0 {
				ts = nowNS
			}
			events = append(events, wire.IngestEvent{
				TimestampNS: ts,
				ShardKey:    deriveShardKey(attrs, zeroTrace, ts),
				Kind:        wire.KindMetric,
				Severity:    9,
				Attrs:       attrs,
			})
		}
	}

	appendHistPoints := func(dps []otlpHistogramDataPoint, resAttrs map[string]any, service, scopeName, name, unit, mtype string) {
		for _, dp := range dps {
			attrs := newMetricAttrs(resAttrs, service, scopeName, name, unit, mtype)
			for _, kv := range dp.Attributes {
				if v, ok := kv.Value.toGoValue(); ok && kv.Key != "" {
					attrs[kv.Key] = v
				}
			}
			applyMetricCanonicalAttrs(attrs, service, name, unit, mtype)
			attrs["count"] = int64(dp.Count)
			if dp.Sum != nil {
				attrs["sum"] = *dp.Sum
				if dp.Count > 0 {
					attrs["value"] = *dp.Sum / float64(dp.Count)
				} else {
					attrs["value"] = *dp.Sum
				}
			} else {
				attrs["sum"] = 0.0
			}
			if dp.Min != nil {
				attrs["min"] = *dp.Min
			}
			if dp.Max != nil {
				attrs["max"] = *dp.Max
			}
			ts := int64(dp.TimeUnixNano)
			if ts == 0 {
				ts = int64(dp.StartTimeUnixNano)
			}
			if ts == 0 {
				ts = nowNS
			}
			events = append(events, wire.IngestEvent{
				TimestampNS: ts,
				ShardKey:    deriveShardKey(attrs, zeroTrace, ts),
				Kind:        wire.KindMetric,
				Severity:    9,
				Attrs:       attrs,
			})
		}
	}

	for _, rm := range req.ResourceMetrics {
		resAttrs, service := extractResourceAttrs(rm.Resource.Attributes)
		for _, sm := range rm.ScopeMetrics {
			for _, m := range sm.Metrics {
				if m.Gauge != nil {
					appendNumberPoints(m.Gauge.DataPoints, resAttrs, service, sm.Scope.Name, m.Name, m.Unit, "gauge")
				}
				if m.Sum != nil {
					appendNumberPoints(m.Sum.DataPoints, resAttrs, service, sm.Scope.Name, m.Name, m.Unit, "sum")
				}
				if m.Histogram != nil {
					appendHistPoints(m.Histogram.DataPoints, resAttrs, service, sm.Scope.Name, m.Name, m.Unit, "histogram")
				}
				if m.Summary != nil {
					appendHistPoints(m.Summary.DataPoints, resAttrs, service, sm.Scope.Name, m.Name, m.Unit, "summary")
				}
			}
		}
	}
	return events, nil
}

func extractResourceAttrs(kvs []keyValue) (map[string]any, string) {
	attrs := make(map[string]any, len(kvs)+1)
	var service string
	for _, kv := range kvs {
		if kv.Key == "" {
			continue
		}
		if v, ok := kv.Value.toGoValue(); ok {
			attrs[kv.Key] = v
			if kv.Key == "service.name" {
				if s, ok := v.(string); ok && s != "" {
					service = s
				}
			}
		}
	}
	return attrs, service
}

func cloneMap(src map[string]any, extra int) map[string]any {
	dst := make(map[string]any, len(src)+extra)
	for k, v := range src {
		dst[k] = v
	}
	return dst
}

func resolveLogSeverity(num flexEnum, text string) uint8 {
	if num.Num > 0 && num.Num <= 24 {
		return uint8(num.Num)
	}
	s := strings.ToUpper(strings.TrimSpace(num.Str))
	if s == "" {
		s = strings.ToUpper(strings.TrimSpace(text))
	}
	s = strings.TrimPrefix(s, "SEVERITY_NUMBER_")
	switch {
	case strings.HasPrefix(s, "FATAL"):
		return 21
	case strings.HasPrefix(s, "ERR"):
		return 17
	case strings.HasPrefix(s, "WARN"):
		return 13
	case strings.HasPrefix(s, "INFO"):
		return 9
	case strings.HasPrefix(s, "DEBUG"):
		return 5
	case strings.HasPrefix(s, "TRACE"):
		return 1
	default:
		return 9
	}
}

func isSpanStatusError(code flexEnum) bool {
	return code.Num == 2 || strings.EqualFold(code.Str, "STATUS_CODE_ERROR") || strings.EqualFold(code.Str, "ERROR")
}

func isSpanStatusOK(code flexEnum) bool {
	return code.Num == 1 || strings.EqualFold(code.Str, "STATUS_CODE_OK") || strings.EqualFold(code.Str, "OK")
}

func spanKindName(k flexEnum) string {
	if k.Str != "" {
		return strings.TrimPrefix(strings.ToUpper(k.Str), "SPAN_KIND_")
	}
	switch k.Num {
	case 1:
		return "INTERNAL"
	case 2:
		return "SERVER"
	case 3:
		return "CLIENT"
	case 4:
		return "PRODUCER"
	case 5:
		return "CONSUMER"
	default:
		return ""
	}
}

func decodeHexOrBase64(s string, dst []byte) bool {
	s = strings.TrimSpace(strings.TrimPrefix(s, "0x"))
	if s == "" {
		return false
	}
	if len(s) == len(dst)*2 {
		if raw, err := hex.DecodeString(s); err == nil && len(raw) == len(dst) {
			copy(dst, raw)
			return true
		}
	}
	if raw, err := base64.StdEncoding.DecodeString(s); err == nil && len(raw) == len(dst) {
		copy(dst, raw)
		return true
	}
	return false
}

func deriveShardKey(attrs map[string]any, traceID [16]byte, ts int64) uint64 {
	h := fnv.New64a()
	if svc, ok := attrs["service"].(string); ok && svc != "" {
		_, _ = h.Write([]byte(svc))
		return h.Sum64()
	}
	var zero [16]byte
	if traceID != zero {
		_, _ = h.Write(traceID[:])
		return h.Sum64()
	}
	return uint64(ts)
}
