// Package otlp decodes OpenTelemetry OTLP/HTTP (JSON and Protobuf) and OTLP/gRPC
// requests using the official go.opentelemetry.io/proto/otlp and protobuf libraries,
// converting logs, traces, and metrics directly into Kiba wire events.
package otlp

import (
	"bytes"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"hash/fnv"
	"strings"
	"time"

	collogspb "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	colmetricspb "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	coltracepb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	logspb "go.opentelemetry.io/proto/otlp/logs/v1"
	metricspb "go.opentelemetry.io/proto/otlp/metrics/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	"github.com/rvcas/kiba/internal/wire"
)

var protoJSONUnmarshal = protojson.UnmarshalOptions{
	DiscardUnknown: true,
}

// IsProtobufContentType reports whether an HTTP Content-Type header denotes OTLP protobuf encoding.
func IsProtobufContentType(ct string) bool {
	ct = strings.ToLower(strings.TrimSpace(ct))
	if idx := strings.IndexByte(ct, ';'); idx >= 0 {
		ct = strings.TrimSpace(ct[:idx])
	}
	return ct == "application/x-protobuf" || ct == "application/protobuf"
}

// normalizeOTLPJSONBytes converts OTLP/HTTP JSON hex-encoded traceId/spanId/parentSpanId
// fields into standard base64 so google.golang.org/protobuf/encoding/protojson accepts both
// the OTLP JSON hex spec and standard protobuf JSON base64.
func normalizeOTLPJSONBytes(body []byte) []byte {
	trimmed := bytes.TrimSpace(body)
	if len(trimmed) == 0 {
		return trimmed
	}
	// Fast path: if none of the ID field names exist, hand straight to protojson.
	if !bytes.Contains(trimmed, []byte(`"traceId"`)) &&
		!bytes.Contains(trimmed, []byte(`"spanId"`)) &&
		!bytes.Contains(trimmed, []byte(`"parentSpanId"`)) {
		return trimmed
	}
	var root any
	dec := json.NewDecoder(bytes.NewReader(trimmed))
	dec.UseNumber()
	if err := dec.Decode(&root); err != nil {
		// Let protojson surface the real syntax error.
		return trimmed
	}
	changed := normalizeIDFields(root)
	if !changed {
		return trimmed
	}
	out, err := json.Marshal(root)
	if err != nil {
		return trimmed
	}
	return out
}

func normalizeIDFields(v any) bool {
	changed := false
	switch x := v.(type) {
	case map[string]any:
		for k, val := range x {
			switch k {
			case "traceId":
				if s, ok := val.(string); ok {
					if b64, ok2 := hexIDToBase64(s, 16); ok2 {
						x[k] = b64
						changed = true
					}
				}
			case "spanId", "parentSpanId":
				if s, ok := val.(string); ok {
					if b64, ok2 := hexIDToBase64(s, 8); ok2 {
						x[k] = b64
						changed = true
					}
				}
			default:
				if normalizeIDFields(val) {
					changed = true
				}
			}
		}
	case []any:
		for _, elem := range x {
			if normalizeIDFields(elem) {
				changed = true
			}
		}
	}
	return changed
}

func hexIDToBase64(s string, wantBytes int) (string, bool) {
	s = strings.TrimSpace(strings.TrimPrefix(s, "0x"))
	if len(s) != wantBytes*2 {
		return "", false
	}
	raw, err := hex.DecodeString(s)
	if err != nil || len(raw) != wantBytes {
		return "", false
	}
	return base64.StdEncoding.EncodeToString(raw), true
}

func unmarshalOTLPJSON(body []byte, msg proto.Message) error {
	return protoJSONUnmarshal.Unmarshal(normalizeOTLPJSONBytes(body), msg)
}

// DecodeLogs decodes an OTLP/HTTP JSON ExportLogsServiceRequest into Kiba wire events.
func DecodeLogs(body []byte) ([]wire.IngestEvent, error) {
	var req collogspb.ExportLogsServiceRequest
	if err := unmarshalOTLPJSON(body, &req); err != nil {
		return nil, fmt.Errorf("decode OTLP logs JSON: %w", err)
	}
	return LogsRequestToEvents(&req), nil
}

// DecodeLogsProto decodes an OTLP Protobuf ExportLogsServiceRequest into Kiba wire events.
func DecodeLogsProto(body []byte) ([]wire.IngestEvent, error) {
	var req collogspb.ExportLogsServiceRequest
	if err := proto.Unmarshal(body, &req); err != nil {
		return nil, fmt.Errorf("decode OTLP logs protobuf: %w", err)
	}
	return LogsRequestToEvents(&req), nil
}

// LogsRequestToEvents converts a decoded OTLP ExportLogsServiceRequest into Kiba wire events.
func LogsRequestToEvents(req *collogspb.ExportLogsServiceRequest) []wire.IngestEvent {
	if req == nil {
		return nil
	}
	nowNS := time.Now().UnixNano()
	var events []wire.IngestEvent

	for _, rl := range req.GetResourceLogs() {
		resAttrs, service := extractResourceAttrs(rl.GetResource().GetAttributes())
		for _, sl := range rl.GetScopeLogs() {
			scope := sl.GetScope()
			for _, rec := range sl.GetLogRecords() {
				attrs := cloneMap(resAttrs, len(rec.GetAttributes())+len(scope.GetAttributes())+5)
				applyScopeAttrs(attrs, scope)
				for _, kv := range rec.GetAttributes() {
					if kv.GetKey() == "" {
						continue
					}
					if v, ok := anyValueToGo(kv.GetValue()); ok {
						attrs[kv.GetKey()] = v
					}
				}
				if rec.GetBody() != nil {
					if v, ok := anyValueToGo(rec.GetBody()); ok {
						attrs["body"] = v
					}
				}
				if service != "" {
					attrs["service"] = service
				}

				ts := int64(rec.GetTimeUnixNano())
				if ts == 0 {
					ts = int64(rec.GetObservedTimeUnixNano())
				}
				if ts == 0 {
					ts = nowNS
				}

				ev := wire.IngestEvent{
					TimestampNS: ts,
					Kind:        wire.KindLog,
					Severity:    resolveLogSeverity(rec.GetSeverityNumber(), rec.GetSeverityText()),
					Attrs:       attrs,
				}
				copy(ev.TraceID[:], rec.GetTraceId())
				copy(ev.SpanID[:], rec.GetSpanId())
				ev.ShardKey = deriveShardKey(attrs, ev.TraceID, ts)
				events = append(events, ev)
			}
		}
	}
	return events
}

// DecodeTraces decodes an OTLP/HTTP JSON ExportTraceServiceRequest into Kiba wire events.
func DecodeTraces(body []byte) ([]wire.IngestEvent, error) {
	var req coltracepb.ExportTraceServiceRequest
	if err := unmarshalOTLPJSON(body, &req); err != nil {
		return nil, fmt.Errorf("decode OTLP traces JSON: %w", err)
	}
	return TraceRequestToEvents(&req), nil
}

// DecodeTracesProto decodes an OTLP Protobuf ExportTraceServiceRequest into Kiba wire events.
func DecodeTracesProto(body []byte) ([]wire.IngestEvent, error) {
	var req coltracepb.ExportTraceServiceRequest
	if err := proto.Unmarshal(body, &req); err != nil {
		return nil, fmt.Errorf("decode OTLP traces protobuf: %w", err)
	}
	return TraceRequestToEvents(&req), nil
}

// TraceRequestToEvents converts a decoded OTLP ExportTraceServiceRequest into Kiba wire events.
func TraceRequestToEvents(req *coltracepb.ExportTraceServiceRequest) []wire.IngestEvent {
	if req == nil {
		return nil
	}
	nowNS := time.Now().UnixNano()
	var events []wire.IngestEvent

	for _, rs := range req.GetResourceSpans() {
		resAttrs, service := extractResourceAttrs(rs.GetResource().GetAttributes())
		for _, ss := range rs.GetScopeSpans() {
			scope := ss.GetScope()
			for _, sp := range ss.GetSpans() {
				attrs := cloneMap(resAttrs, len(sp.GetAttributes())+len(scope.GetAttributes())+12)
				applyScopeAttrs(attrs, scope)
				for _, kv := range sp.GetAttributes() {
					if kv.GetKey() == "" {
						continue
					}
					if v, ok := anyValueToGo(kv.GetValue()); ok {
						attrs[kv.GetKey()] = v
					}
				}
				if service != "" {
					attrs["service"] = service
				}
				if sp.GetName() != "" {
					attrs["span.name"] = sp.GetName()
				}
				if kindStr := spanKindName(sp.GetKind()); kindStr != "" {
					attrs["span.kind"] = kindStr
				}
				if pid := sp.GetParentSpanId(); len(pid) > 0 {
					attrs["parent_span_id"] = hex.EncodeToString(pid)
				}

				if evs := sp.GetEvents(); len(evs) > 0 {
					attrs["span.events_count"] = int64(len(evs))
					if summary := encodeSpanEvents(evs); summary != "" {
						attrs["span.events"] = summary
					}
				}
				if links := sp.GetLinks(); len(links) > 0 {
					attrs["span.links_count"] = int64(len(links))
				}

				startNS := int64(sp.GetStartTimeUnixNano())
				endNS := int64(sp.GetEndTimeUnixNano())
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
				if st := sp.GetStatus(); st != nil {
					switch st.GetCode() {
					case tracepb.Status_STATUS_CODE_ERROR:
						sev = 17 // ERROR
						attrs["status.code"] = "ERROR"
					case tracepb.Status_STATUS_CODE_OK:
						attrs["status.code"] = "OK"
					}
					if st.GetMessage() != "" {
						attrs["status.message"] = st.GetMessage()
					}
				}

				ev := wire.IngestEvent{
					TimestampNS: ts,
					Kind:        wire.KindSpan,
					Severity:    sev,
					Attrs:       attrs,
				}
				copy(ev.TraceID[:], sp.GetTraceId())
				copy(ev.SpanID[:], sp.GetSpanId())
				ev.ShardKey = deriveShardKey(attrs, ev.TraceID, ts)
				events = append(events, ev)
			}
		}
	}
	return events
}

// DecodeMetrics decodes an OTLP/HTTP JSON ExportMetricsServiceRequest into Kiba KindMetric events.
func DecodeMetrics(body []byte) ([]wire.IngestEvent, error) {
	var req colmetricspb.ExportMetricsServiceRequest
	if err := unmarshalOTLPJSON(body, &req); err != nil {
		return nil, fmt.Errorf("decode OTLP metrics JSON: %w", err)
	}
	return MetricsRequestToEvents(&req), nil
}

// DecodeMetricsProto decodes an OTLP Protobuf ExportMetricsServiceRequest into Kiba KindMetric events.
func DecodeMetricsProto(body []byte) ([]wire.IngestEvent, error) {
	var req colmetricspb.ExportMetricsServiceRequest
	if err := proto.Unmarshal(body, &req); err != nil {
		return nil, fmt.Errorf("decode OTLP metrics protobuf: %w", err)
	}
	return MetricsRequestToEvents(&req), nil
}

// MetricsRequestToEvents converts a decoded OTLP ExportMetricsServiceRequest into Kiba KindMetric events.
func MetricsRequestToEvents(req *colmetricspb.ExportMetricsServiceRequest) []wire.IngestEvent {
	if req == nil {
		return nil
	}
	nowNS := time.Now().UnixNano()
	var events []wire.IngestEvent
	var zeroTrace [16]byte

	appendNumberPoints := func(dps []*metricspb.NumberDataPoint, resAttrs map[string]any, service string, scope *commonpb.InstrumentationScope, name, unit, mtype string) {
		for _, dp := range dps {
			attrs := newMetricAttrs(resAttrs, scope, name, unit, mtype, len(dp.GetAttributes()))
			for _, kv := range dp.GetAttributes() {
				if kv.GetKey() == "" {
					continue
				}
				if v, ok := anyValueToGo(kv.GetValue()); ok {
					attrs[kv.GetKey()] = v
				}
			}
			applyMetricCanonicalAttrs(attrs, service, name, unit, mtype)
			switch v := dp.GetValue().(type) {
			case *metricspb.NumberDataPoint_AsInt:
				attrs["value"] = v.AsInt
			case *metricspb.NumberDataPoint_AsDouble:
				attrs["value"] = v.AsDouble
			}
			ts := int64(dp.GetTimeUnixNano())
			if ts == 0 {
				ts = int64(dp.GetStartTimeUnixNano())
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

	appendHist := func(
		dpAttrs []*commonpb.KeyValue,
		startNS, timeNS uint64,
		count uint64,
		hasSum bool, sum float64,
		hasMin bool, minVal float64,
		hasMax bool, maxVal float64,
		resAttrs map[string]any,
		service string,
		scope *commonpb.InstrumentationScope,
		name, unit, mtype string,
	) {
		attrs := newMetricAttrs(resAttrs, scope, name, unit, mtype, len(dpAttrs))
		for _, kv := range dpAttrs {
			if kv.GetKey() == "" {
				continue
			}
			if v, ok := anyValueToGo(kv.GetValue()); ok {
				attrs[kv.GetKey()] = v
			}
		}
		applyMetricCanonicalAttrs(attrs, service, name, unit, mtype)
		attrs["count"] = int64(count)
		if hasSum {
			attrs["sum"] = sum
			if count > 0 {
				attrs["value"] = sum / float64(count)
			} else {
				attrs["value"] = sum
			}
		} else {
			attrs["sum"] = 0.0
		}
		if hasMin {
			attrs["min"] = minVal
		}
		if hasMax {
			attrs["max"] = maxVal
		}
		ts := int64(timeNS)
		if ts == 0 {
			ts = int64(startNS)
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

	for _, rm := range req.GetResourceMetrics() {
		resAttrs, service := extractResourceAttrs(rm.GetResource().GetAttributes())
		for _, sm := range rm.GetScopeMetrics() {
			scope := sm.GetScope()
			for _, m := range sm.GetMetrics() {
				name := m.GetName()
				unit := m.GetUnit()
				switch data := m.GetData().(type) {
				case *metricspb.Metric_Gauge:
					appendNumberPoints(data.Gauge.GetDataPoints(), resAttrs, service, scope, name, unit, "gauge")
				case *metricspb.Metric_Sum:
					appendNumberPoints(data.Sum.GetDataPoints(), resAttrs, service, scope, name, unit, "sum")
				case *metricspb.Metric_Histogram:
					for _, dp := range data.Histogram.GetDataPoints() {
						appendHist(
							dp.GetAttributes(),
							dp.GetStartTimeUnixNano(),
							dp.GetTimeUnixNano(),
							dp.GetCount(),
							dp.Sum != nil, dp.GetSum(),
							dp.Min != nil, dp.GetMin(),
							dp.Max != nil, dp.GetMax(),
							resAttrs, service, scope, name, unit, "histogram",
						)
					}
				case *metricspb.Metric_ExponentialHistogram:
					for _, dp := range data.ExponentialHistogram.GetDataPoints() {
						appendHist(
							dp.GetAttributes(),
							dp.GetStartTimeUnixNano(),
							dp.GetTimeUnixNano(),
							dp.GetCount(),
							dp.Sum != nil, dp.GetSum(),
							dp.Min != nil, dp.GetMin(),
							dp.Max != nil, dp.GetMax(),
							resAttrs, service, scope, name, unit, "exponential_histogram",
						)
					}
				case *metricspb.Metric_Summary:
					for _, dp := range data.Summary.GetDataPoints() {
						appendHist(
							dp.GetAttributes(),
							dp.GetStartTimeUnixNano(),
							dp.GetTimeUnixNano(),
							dp.GetCount(),
							true, dp.GetSum(),
							false, 0,
							false, 0,
							resAttrs, service, scope, name, unit, "summary",
						)
					}
				}
			}
		}
	}
	return events
}

func newMetricAttrs(resAttrs map[string]any, scope *commonpb.InstrumentationScope, name, unit, mtype string, extra int) map[string]any {
	scopeExtra := 0
	if scope != nil {
		scopeExtra = len(scope.GetAttributes()) + 2
	}
	attrs := cloneMap(resAttrs, extra+scopeExtra+8)
	applyScopeAttrs(attrs, scope)
	if name != "" {
		attrs["metric.name"] = name
	}
	if unit != "" {
		attrs["metric.unit"] = unit
	}
	if mtype != "" {
		attrs["metric.type"] = mtype
	}
	return attrs
}

func applyMetricCanonicalAttrs(attrs map[string]any, service, name, unit, mtype string) {
	if service != "" {
		attrs["service"] = service
	}
	if name != "" {
		attrs["metric.name"] = name
	}
	if unit != "" {
		attrs["metric.unit"] = unit
	}
	if mtype != "" {
		attrs["metric.type"] = mtype
	}
}

func applyScopeAttrs(attrs map[string]any, scope *commonpb.InstrumentationScope) {
	if scope == nil {
		return
	}
	if scope.GetName() != "" {
		if _, exists := attrs["scope.name"]; !exists {
			attrs["scope.name"] = scope.GetName()
		}
	}
	if scope.GetVersion() != "" {
		if _, exists := attrs["scope.version"]; !exists {
			attrs["scope.version"] = scope.GetVersion()
		}
	}
	for _, kv := range scope.GetAttributes() {
		if kv.GetKey() == "" {
			continue
		}
		if _, exists := attrs[kv.GetKey()]; exists {
			continue
		}
		if v, ok := anyValueToGo(kv.GetValue()); ok {
			attrs[kv.GetKey()] = v
		}
	}
}

func extractResourceAttrs(kvs []*commonpb.KeyValue) (map[string]any, string) {
	attrs := make(map[string]any, len(kvs)+1)
	var service string
	for _, kv := range kvs {
		if kv.GetKey() == "" {
			continue
		}
		if v, ok := anyValueToGo(kv.GetValue()); ok {
			attrs[kv.GetKey()] = v
			if kv.GetKey() == "service.name" {
				if s, ok := v.(string); ok && s != "" {
					service = s
				}
			}
		}
	}
	return attrs, service
}

func anyValueToGo(av *commonpb.AnyValue) (any, bool) {
	if av == nil {
		return nil, false
	}
	switch v := av.GetValue().(type) {
	case *commonpb.AnyValue_StringValue:
		return v.StringValue, true
	case *commonpb.AnyValue_BoolValue:
		return v.BoolValue, true
	case *commonpb.AnyValue_IntValue:
		return v.IntValue, true
	case *commonpb.AnyValue_DoubleValue:
		return v.DoubleValue, true
	case *commonpb.AnyValue_BytesValue:
		return base64.StdEncoding.EncodeToString(v.BytesValue), true
	case *commonpb.AnyValue_ArrayValue:
		raw := anyValueSliceToGo(v.ArrayValue.GetValues())
		b, err := json.Marshal(raw)
		if err != nil {
			return nil, false
		}
		return string(b), true
	case *commonpb.AnyValue_KvlistValue:
		m := kvListToGoMap(v.KvlistValue.GetValues())
		b, err := json.Marshal(m)
		if err != nil {
			return nil, false
		}
		return string(b), true
	default:
		return nil, false
	}
}

func anyValueSliceToGo(vals []*commonpb.AnyValue) []any {
	out := make([]any, 0, len(vals))
	for _, av := range vals {
		if v, ok := anyValueToNative(av); ok {
			out = append(out, v)
		}
	}
	return out
}

func kvListToGoMap(kvs []*commonpb.KeyValue) map[string]any {
	out := make(map[string]any, len(kvs))
	for _, kv := range kvs {
		if kv.GetKey() == "" {
			continue
		}
		if v, ok := anyValueToNative(kv.GetValue()); ok {
			out[kv.GetKey()] = v
		}
	}
	return out
}

func anyValueToNative(av *commonpb.AnyValue) (any, bool) {
	if av == nil {
		return nil, false
	}
	switch v := av.GetValue().(type) {
	case *commonpb.AnyValue_StringValue:
		return v.StringValue, true
	case *commonpb.AnyValue_BoolValue:
		return v.BoolValue, true
	case *commonpb.AnyValue_IntValue:
		return v.IntValue, true
	case *commonpb.AnyValue_DoubleValue:
		return v.DoubleValue, true
	case *commonpb.AnyValue_BytesValue:
		return base64.StdEncoding.EncodeToString(v.BytesValue), true
	case *commonpb.AnyValue_ArrayValue:
		return anyValueSliceToGo(v.ArrayValue.GetValues()), true
	case *commonpb.AnyValue_KvlistValue:
		return kvListToGoMap(v.KvlistValue.GetValues()), true
	default:
		return nil, false
	}
}

func encodeSpanEvents(evs []*tracepb.Span_Event) string {
	type spanEventSummary struct {
		Name         string         `json:"name"`
		TimeUnixNano uint64         `json:"time_unix_nano,omitempty"`
		Attributes   map[string]any `json:"attributes,omitempty"`
	}
	out := make([]spanEventSummary, 0, len(evs))
	for _, e := range evs {
		se := spanEventSummary{
			Name:         e.GetName(),
			TimeUnixNano: e.GetTimeUnixNano(),
		}
		if len(e.GetAttributes()) > 0 {
			se.Attributes = kvListToGoMap(e.GetAttributes())
		}
		out = append(out, se)
	}
	b, err := json.Marshal(out)
	if err != nil {
		return ""
	}
	return string(b)
}

func cloneMap(src map[string]any, extra int) map[string]any {
	dst := make(map[string]any, len(src)+extra)
	for k, v := range src {
		dst[k] = v
	}
	return dst
}

func resolveLogSeverity(num logspb.SeverityNumber, text string) uint8 {
	if num > 0 && num <= 24 {
		return uint8(num)
	}
	s := strings.ToUpper(strings.TrimSpace(text))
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

func spanKindName(k tracepb.Span_SpanKind) string {
	switch k {
	case tracepb.Span_SPAN_KIND_INTERNAL:
		return "INTERNAL"
	case tracepb.Span_SPAN_KIND_SERVER:
		return "SERVER"
	case tracepb.Span_SPAN_KIND_CLIENT:
		return "CLIENT"
	case tracepb.Span_SPAN_KIND_PRODUCER:
		return "PRODUCER"
	case tracepb.Span_SPAN_KIND_CONSUMER:
		return "CONSUMER"
	default:
		return ""
	}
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
