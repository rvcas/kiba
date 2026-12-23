package otlp

import (
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strings"
	"time"

	"github.com/rvcas/kiba/internal/wire"
)

// IsProtobufContentType reports whether an HTTP Content-Type header denotes OTLP protobuf encoding.
func IsProtobufContentType(ct string) bool {
	ct = strings.ToLower(strings.TrimSpace(ct))
	if idx := strings.IndexByte(ct, ';'); idx >= 0 {
		ct = strings.TrimSpace(ct[:idx])
	}
	return ct == "application/x-protobuf" || ct == "application/protobuf"
}

// ---------------------------------------------------------------------------
// Minimal zero-dependency Proto3 wire-format scanner
// ---------------------------------------------------------------------------

const (
	wtVarint  = 0
	wtFixed64 = 1
	wtBytes   = 2
	wtFixed32 = 5
)

type protoReader struct {
	b   []byte
	pos int
}

func (r *protoReader) eof() bool { return r.pos >= len(r.b) }

func (r *protoReader) readVarint() (uint64, error) {
	v, n := binary.Uvarint(r.b[r.pos:])
	if n <= 0 {
		return 0, errors.New("invalid protobuf varint")
	}
	r.pos += n
	return v, nil
}

func (r *protoReader) readTag() (fieldNum uint32, wireType uint8, err error) {
	v, err := r.readVarint()
	if err != nil {
		return 0, 0, err
	}
	return uint32(v >> 3), uint8(v & 7), nil
}

func (r *protoReader) readFixed64() (uint64, error) {
	if r.pos+8 > len(r.b) {
		return 0, errors.New("truncated protobuf fixed64")
	}
	v := binary.LittleEndian.Uint64(r.b[r.pos : r.pos+8])
	r.pos += 8
	return v, nil
}

func (r *protoReader) readFixed32() (uint32, error) {
	if r.pos+4 > len(r.b) {
		return 0, errors.New("truncated protobuf fixed32")
	}
	v := binary.LittleEndian.Uint32(r.b[r.pos : r.pos+4])
	r.pos += 4
	return v, nil
}

func (r *protoReader) readBytes() ([]byte, error) {
	n, err := r.readVarint()
	if err != nil {
		return nil, err
	}
	if n > uint64(len(r.b)-r.pos) {
		return nil, errors.New("truncated protobuf length-delimited field")
	}
	out := r.b[r.pos : r.pos+int(n)]
	r.pos += int(n)
	return out, nil
}

func (r *protoReader) skip(wt uint8) error {
	switch wt {
	case wtVarint:
		_, err := r.readVarint()
		return err
	case wtFixed64:
		_, err := r.readFixed64()
		return err
	case wtBytes:
		_, err := r.readBytes()
		return err
	case wtFixed32:
		_, err := r.readFixed32()
		return err
	default:
		return fmt.Errorf("unsupported protobuf wire type %d", wt)
	}
}

// ---------------------------------------------------------------------------
// Shared OTLP Protobuf message decoders (AnyValue, KeyValue, Resource, Scope)
// ---------------------------------------------------------------------------

const maxAnyValueDepth = 16

func decodeAnyValueProto(b []byte) (any, bool, error) {
	return decodeAnyValueProtoDepth(b, 0)
}

func decodeAnyValueProtoDepth(b []byte, depth int) (any, bool, error) {
	if depth >= maxAnyValueDepth {
		return nil, false, errors.New("otlp any_value nesting depth exceeded")
	}
	r := protoReader{b: b}
	var val any
	var ok bool
	for !r.eof() {
		fnum, wt, err := r.readTag()
		if err != nil {
			return nil, false, err
		}
		switch {
		case fnum == 1 && wt == wtBytes: // string_value
			raw, err := r.readBytes()
			if err != nil {
				return nil, false, err
			}
			val, ok = string(raw), true
		case fnum == 2 && wt == wtVarint: // bool_value
			v, err := r.readVarint()
			if err != nil {
				return nil, false, err
			}
			val, ok = v != 0, true
		case fnum == 3 && wt == wtVarint: // int_value
			v, err := r.readVarint()
			if err != nil {
				return nil, false, err
			}
			val, ok = int64(v), true
		case fnum == 4 && wt == wtFixed64: // double_value
			v, err := r.readFixed64()
			if err != nil {
				return nil, false, err
			}
			val, ok = math.Float64frombits(v), true
		case fnum == 5 && wt == wtBytes: // array_value
			raw, err := r.readBytes()
			if err != nil {
				return nil, false, err
			}
			ar := protoReader{b: raw}
			items := make([]any, 0, 4)
			for !ar.eof() {
				af, awt, aerr := ar.readTag()
				if aerr != nil {
					return nil, false, aerr
				}
				if af == 1 && awt == wtBytes {
					elemBytes, aerr := ar.readBytes()
					if aerr != nil {
						return nil, false, aerr
					}
					ev, eok, aerr := decodeAnyValueProtoDepth(elemBytes, depth+1)
					if aerr != nil {
						return nil, false, aerr
					}
					if eok {
						items = append(items, ev)
					}
				} else if aerr := ar.skip(awt); aerr != nil {
					return nil, false, aerr
				}
			}
			enc, merr := json.Marshal(items)
			if merr != nil {
				return nil, false, merr
			}
			val, ok = string(enc), true
		case fnum == 6 && wt == wtBytes: // kvlist_value
			raw, err := r.readBytes()
			if err != nil {
				return nil, false, err
			}
			kr := protoReader{b: raw}
			m := make(map[string]any, 4)
			for !kr.eof() {
				kf, kwt, kerr := kr.readTag()
				if kerr != nil {
					return nil, false, kerr
				}
				if kf == 1 && kwt == wtBytes {
					kvBytes, kerr := kr.readBytes()
					if kerr != nil {
						return nil, false, kerr
					}
					k, v, kok, kerr := decodeKeyValueProtoDepth(kvBytes, depth+1)
					if kerr != nil {
						return nil, false, kerr
					}
					if kok {
						m[k] = v
					}
				} else if kerr := kr.skip(kwt); kerr != nil {
					return nil, false, kerr
				}
			}
			enc, merr := json.Marshal(m)
			if merr != nil {
				return nil, false, merr
			}
			val, ok = string(enc), true
		case fnum == 7 && wt == wtBytes: // bytes_value
			raw, err := r.readBytes()
			if err != nil {
				return nil, false, err
			}
			val, ok = base64.StdEncoding.EncodeToString(raw), true
		default:
			if err := r.skip(wt); err != nil {
				return nil, false, err
			}
		}
	}
	return val, ok, nil
}

func decodeKeyValueProto(b []byte) (string, any, bool, error) {
	return decodeKeyValueProtoDepth(b, 0)
}

func decodeKeyValueProtoDepth(b []byte, depth int) (string, any, bool, error) {
	r := protoReader{b: b}
	var key string
	var val any
	var hasVal bool
	for !r.eof() {
		fnum, wt, err := r.readTag()
		if err != nil {
			return "", nil, false, err
		}
		switch {
		case fnum == 1 && wt == wtBytes:
			raw, err := r.readBytes()
			if err != nil {
				return "", nil, false, err
			}
			key = string(raw)
		case fnum == 2 && wt == wtBytes:
			raw, err := r.readBytes()
			if err != nil {
				return "", nil, false, err
			}
			v, ok, err := decodeAnyValueProtoDepth(raw, depth)
			if err != nil {
				return "", nil, false, err
			}
			val, hasVal = v, ok
		default:
			if err := r.skip(wt); err != nil {
				return "", nil, false, err
			}
		}
	}
	return key, val, hasVal && key != "", nil
}

func decodeResourceProto(b []byte) (map[string]any, string, error) {
	r := protoReader{b: b}
	attrs := make(map[string]any, 8)
	var service string
	for !r.eof() {
		fnum, wt, err := r.readTag()
		if err != nil {
			return nil, "", err
		}
		if fnum == 1 && wt == wtBytes {
			raw, err := r.readBytes()
			if err != nil {
				return nil, "", err
			}
			k, v, ok, err := decodeKeyValueProto(raw)
			if err != nil {
				return nil, "", err
			}
			if ok {
				attrs[k] = v
				if k == "service.name" {
					if s, ok := v.(string); ok && s != "" {
						service = s
					}
				}
			}
		} else if err := r.skip(wt); err != nil {
			return nil, "", err
		}
	}
	return attrs, service, nil
}

func decodeScopeNameProto(b []byte) (string, error) {
	r := protoReader{b: b}
	var name string
	for !r.eof() {
		fnum, wt, err := r.readTag()
		if err != nil {
			return "", err
		}
		if fnum == 1 && wt == wtBytes {
			raw, err := r.readBytes()
			if err != nil {
				return "", err
			}
			name = string(raw)
		} else if err := r.skip(wt); err != nil {
			return "", err
		}
	}
	return name, nil
}

// ---------------------------------------------------------------------------
// OTLP Protobuf Logs: ExportLogsServiceRequest (POST /v1/logs)
// ---------------------------------------------------------------------------

// DecodeLogsProto decodes a binary Proto3 ExportLogsServiceRequest into Kiba wire events.
func DecodeLogsProto(body []byte) ([]wire.IngestEvent, error) {
	r := protoReader{b: body}
	nowNS := time.Now().UnixNano()
	var events []wire.IngestEvent

	for !r.eof() {
		fnum, wt, err := r.readTag()
		if err != nil {
			return nil, fmt.Errorf("decode OTLP logs protobuf: %w", err)
		}
		if fnum == 1 && wt == wtBytes {
			rlBytes, err := r.readBytes()
			if err != nil {
				return nil, err
			}
			if err := decodeResourceLogsProto(rlBytes, nowNS, &events); err != nil {
				return nil, err
			}
		} else if err := r.skip(wt); err != nil {
			return nil, err
		}
	}
	return events, nil
}

func decodeResourceLogsProto(b []byte, nowNS int64, events *[]wire.IngestEvent) error {
	r := protoReader{b: b}
	var resAttrs map[string]any
	var service string
	var scopeBlobs [][]byte

	for !r.eof() {
		fnum, wt, err := r.readTag()
		if err != nil {
			return err
		}
		switch {
		case fnum == 1 && wt == wtBytes:
			raw, err := r.readBytes()
			if err != nil {
				return err
			}
			resAttrs, service, err = decodeResourceProto(raw)
			if err != nil {
				return err
			}
		case fnum == 2 && wt == wtBytes:
			raw, err := r.readBytes()
			if err != nil {
				return err
			}
			scopeBlobs = append(scopeBlobs, raw)
		default:
			if err := r.skip(wt); err != nil {
				return err
			}
		}
	}

	for _, sb := range scopeBlobs {
		if err := decodeScopeLogsProto(sb, resAttrs, service, nowNS, events); err != nil {
			return err
		}
	}
	return nil
}

func decodeScopeLogsProto(b []byte, resAttrs map[string]any, service string, nowNS int64, events *[]wire.IngestEvent) error {
	r := protoReader{b: b}
	var scopeName string
	var recBlobs [][]byte

	for !r.eof() {
		fnum, wt, err := r.readTag()
		if err != nil {
			return err
		}
		switch {
		case fnum == 1 && wt == wtBytes:
			raw, err := r.readBytes()
			if err != nil {
				return err
			}
			scopeName, err = decodeScopeNameProto(raw)
			if err != nil {
				return err
			}
		case fnum == 2 && wt == wtBytes:
			raw, err := r.readBytes()
			if err != nil {
				return err
			}
			recBlobs = append(recBlobs, raw)
		default:
			if err := r.skip(wt); err != nil {
				return err
			}
		}
	}

	for _, rb := range recBlobs {
		ev, err := decodeLogRecordProto(rb, resAttrs, service, scopeName, nowNS)
		if err != nil {
			return err
		}
		*events = append(*events, ev)
	}
	return nil
}

func decodeLogRecordProto(b []byte, resAttrs map[string]any, service, scopeName string, nowNS int64) (wire.IngestEvent, error) {
	r := protoReader{b: b}
	attrs := cloneMap(resAttrs, 8)
	if scopeName != "" {
		if _, exists := attrs["scope.name"]; !exists {
			attrs["scope.name"] = scopeName
		}
	}

	var timeNS, obsNS int64
	var sevNum int
	var sevText string
	var bodyVal any
	var hasBody bool
	var traceID [16]byte
	var spanID [8]byte

	for !r.eof() {
		fnum, wt, err := r.readTag()
		if err != nil {
			return wire.IngestEvent{}, err
		}
		switch {
		case fnum == 1 && wt == wtFixed64: // time_unix_nano
			v, err := r.readFixed64()
			if err != nil {
				return wire.IngestEvent{}, err
			}
			timeNS = int64(v)
		case fnum == 2 && wt == wtVarint: // severity_number
			v, err := r.readVarint()
			if err != nil {
				return wire.IngestEvent{}, err
			}
			sevNum = int(v)
		case fnum == 3 && wt == wtBytes: // severity_text
			raw, err := r.readBytes()
			if err != nil {
				return wire.IngestEvent{}, err
			}
			sevText = string(raw)
		case fnum == 5 && wt == wtBytes: // body
			raw, err := r.readBytes()
			if err != nil {
				return wire.IngestEvent{}, err
			}
			v, ok, err := decodeAnyValueProto(raw)
			if err != nil {
				return wire.IngestEvent{}, err
			}
			if ok {
				bodyVal, hasBody = v, true
			}
		case fnum == 6 && wt == wtBytes: // attributes
			raw, err := r.readBytes()
			if err != nil {
				return wire.IngestEvent{}, err
			}
			k, v, ok, err := decodeKeyValueProto(raw)
			if err != nil {
				return wire.IngestEvent{}, err
			}
			if ok {
				attrs[k] = v
			}
		case fnum == 9 && wt == wtBytes: // trace_id (16 raw bytes)
			raw, err := r.readBytes()
			if err != nil {
				return wire.IngestEvent{}, err
			}
			if len(raw) == 16 {
				copy(traceID[:], raw)
			}
		case fnum == 10 && wt == wtBytes: // span_id (8 raw bytes)
			raw, err := r.readBytes()
			if err != nil {
				return wire.IngestEvent{}, err
			}
			if len(raw) == 8 {
				copy(spanID[:], raw)
			}
		case fnum == 11 && wt == wtFixed64: // observed_time_unix_nano
			v, err := r.readFixed64()
			if err != nil {
				return wire.IngestEvent{}, err
			}
			obsNS = int64(v)
		default:
			if err := r.skip(wt); err != nil {
				return wire.IngestEvent{}, err
			}
		}
	}

	if hasBody {
		attrs["body"] = bodyVal
	}
	if service != "" {
		attrs["service"] = service
	}
	ts := timeNS
	if ts == 0 {
		ts = obsNS
	}
	if ts == 0 {
		ts = nowNS
	}

	return wire.IngestEvent{
		TimestampNS: ts,
		ShardKey:    deriveShardKey(attrs, traceID, ts),
		Kind:        wire.KindLog,
		Severity:    resolveLogSeverity(flexEnum{Num: sevNum}, sevText),
		TraceID:     traceID,
		SpanID:      spanID,
		Attrs:       attrs,
	}, nil
}

// ---------------------------------------------------------------------------
// OTLP Protobuf Traces: ExportTraceServiceRequest (POST /v1/traces)
// ---------------------------------------------------------------------------

// DecodeTracesProto decodes a binary Proto3 ExportTraceServiceRequest into Kiba wire events.
func DecodeTracesProto(body []byte) ([]wire.IngestEvent, error) {
	r := protoReader{b: body}
	nowNS := time.Now().UnixNano()
	var events []wire.IngestEvent

	for !r.eof() {
		fnum, wt, err := r.readTag()
		if err != nil {
			return nil, fmt.Errorf("decode OTLP traces protobuf: %w", err)
		}
		if fnum == 1 && wt == wtBytes {
			rsBytes, err := r.readBytes()
			if err != nil {
				return nil, err
			}
			if err := decodeResourceSpansProto(rsBytes, nowNS, &events); err != nil {
				return nil, err
			}
		} else if err := r.skip(wt); err != nil {
			return nil, err
		}
	}
	return events, nil
}

func decodeResourceSpansProto(b []byte, nowNS int64, events *[]wire.IngestEvent) error {
	r := protoReader{b: b}
	var resAttrs map[string]any
	var service string
	var scopeBlobs [][]byte

	for !r.eof() {
		fnum, wt, err := r.readTag()
		if err != nil {
			return err
		}
		switch {
		case fnum == 1 && wt == wtBytes:
			raw, err := r.readBytes()
			if err != nil {
				return err
			}
			resAttrs, service, err = decodeResourceProto(raw)
			if err != nil {
				return err
			}
		case fnum == 2 && wt == wtBytes:
			raw, err := r.readBytes()
			if err != nil {
				return err
			}
			scopeBlobs = append(scopeBlobs, raw)
		default:
			if err := r.skip(wt); err != nil {
				return err
			}
		}
	}

	for _, sb := range scopeBlobs {
		if err := decodeScopeSpansProto(sb, resAttrs, service, nowNS, events); err != nil {
			return err
		}
	}
	return nil
}

func decodeScopeSpansProto(b []byte, resAttrs map[string]any, service string, nowNS int64, events *[]wire.IngestEvent) error {
	r := protoReader{b: b}
	var scopeName string
	var spanBlobs [][]byte

	for !r.eof() {
		fnum, wt, err := r.readTag()
		if err != nil {
			return err
		}
		switch {
		case fnum == 1 && wt == wtBytes:
			raw, err := r.readBytes()
			if err != nil {
				return err
			}
			scopeName, err = decodeScopeNameProto(raw)
			if err != nil {
				return err
			}
		case fnum == 2 && wt == wtBytes:
			raw, err := r.readBytes()
			if err != nil {
				return err
			}
			spanBlobs = append(spanBlobs, raw)
		default:
			if err := r.skip(wt); err != nil {
				return err
			}
		}
	}

	for _, spb := range spanBlobs {
		ev, err := decodeSpanProto(spb, resAttrs, service, scopeName, nowNS)
		if err != nil {
			return err
		}
		*events = append(*events, ev)
	}
	return nil
}

func decodeSpanProto(b []byte, resAttrs map[string]any, service, scopeName string, nowNS int64) (wire.IngestEvent, error) {
	r := protoReader{b: b}
	attrs := cloneMap(resAttrs, 10)
	if scopeName != "" {
		if _, exists := attrs["scope.name"]; !exists {
			attrs["scope.name"] = scopeName
		}
	}

	var traceID [16]byte
	var spanID [8]byte
	var parentSpanID string
	var spanName string
	var spanKind string
	var startNS, endNS int64
	var statusCode int
	var statusMsg string

	for !r.eof() {
		fnum, wt, err := r.readTag()
		if err != nil {
			return wire.IngestEvent{}, err
		}
		switch {
		case fnum == 1 && wt == wtBytes: // trace_id
			raw, err := r.readBytes()
			if err != nil {
				return wire.IngestEvent{}, err
			}
			if len(raw) == 16 {
				copy(traceID[:], raw)
			}
		case fnum == 2 && wt == wtBytes: // span_id
			raw, err := r.readBytes()
			if err != nil {
				return wire.IngestEvent{}, err
			}
			if len(raw) == 8 {
				copy(spanID[:], raw)
			}
		case fnum == 4 && wt == wtBytes: // parent_span_id
			raw, err := r.readBytes()
			if err != nil {
				return wire.IngestEvent{}, err
			}
			if len(raw) > 0 {
				parentSpanID = hex.EncodeToString(raw)
			}
		case fnum == 5 && wt == wtBytes: // name
			raw, err := r.readBytes()
			if err != nil {
				return wire.IngestEvent{}, err
			}
			if len(raw) > 0 {
				spanName = string(raw)
			}
		case fnum == 6 && wt == wtVarint: // kind
			v, err := r.readVarint()
			if err != nil {
				return wire.IngestEvent{}, err
			}
			if ks := spanKindName(flexEnum{Num: int(v)}); ks != "" {
				spanKind = ks
			}
		case fnum == 7 && wt == wtFixed64: // start_time_unix_nano
			v, err := r.readFixed64()
			if err != nil {
				return wire.IngestEvent{}, err
			}
			startNS = int64(v)
		case fnum == 8 && wt == wtFixed64: // end_time_unix_nano
			v, err := r.readFixed64()
			if err != nil {
				return wire.IngestEvent{}, err
			}
			endNS = int64(v)
		case fnum == 9 && wt == wtBytes: // attributes
			raw, err := r.readBytes()
			if err != nil {
				return wire.IngestEvent{}, err
			}
			k, v, ok, err := decodeKeyValueProto(raw)
			if err != nil {
				return wire.IngestEvent{}, err
			}
			if ok {
				attrs[k] = v
			}
		case fnum == 15 && wt == wtBytes: // status
			raw, err := r.readBytes()
			if err != nil {
				return wire.IngestEvent{}, err
			}
			sr := protoReader{b: raw}
			for !sr.eof() {
				sf, swt, serr := sr.readTag()
				if serr != nil {
					return wire.IngestEvent{}, serr
				}
				switch {
				case sf == 2 && swt == wtBytes:
					mb, serr := sr.readBytes()
					if serr != nil {
						return wire.IngestEvent{}, serr
					}
					statusMsg = string(mb)
				case sf == 3 && swt == wtVarint:
					cv, serr := sr.readVarint()
					if serr != nil {
						return wire.IngestEvent{}, serr
					}
					statusCode = int(cv)
				default:
					if serr := sr.skip(swt); serr != nil {
						return wire.IngestEvent{}, serr
					}
				}
			}
		default:
			if err := r.skip(wt); err != nil {
				return wire.IngestEvent{}, err
			}
		}
	}

	if service != "" {
		attrs["service"] = service
	}
	if parentSpanID != "" {
		attrs["parent_span_id"] = parentSpanID
	}
	if spanName != "" {
		attrs["span.name"] = spanName
	}
	if spanKind != "" {
		attrs["span.kind"] = spanKind
	}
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

	sev := uint8(9)
	if statusCode == 2 {
		sev = 17
		attrs["status.code"] = "ERROR"
	} else if statusCode == 1 {
		attrs["status.code"] = "OK"
	}
	if statusMsg != "" {
		attrs["status.message"] = statusMsg
	}

	return wire.IngestEvent{
		TimestampNS: ts,
		ShardKey:    deriveShardKey(attrs, traceID, ts),
		Kind:        wire.KindSpan,
		Severity:    sev,
		TraceID:     traceID,
		SpanID:      spanID,
		Attrs:       attrs,
	}, nil
}

// ---------------------------------------------------------------------------
// OTLP Protobuf Metrics: ExportMetricsServiceRequest (POST /v1/metrics)
// ---------------------------------------------------------------------------

// DecodeMetricsProto decodes a binary Proto3 ExportMetricsServiceRequest into Kiba KindMetric events.
func DecodeMetricsProto(body []byte) ([]wire.IngestEvent, error) {
	r := protoReader{b: body}
	nowNS := time.Now().UnixNano()
	var events []wire.IngestEvent

	for !r.eof() {
		fnum, wt, err := r.readTag()
		if err != nil {
			return nil, fmt.Errorf("decode OTLP metrics protobuf: %w", err)
		}
		if fnum == 1 && wt == wtBytes {
			rmBytes, err := r.readBytes()
			if err != nil {
				return nil, err
			}
			if err := decodeResourceMetricsProto(rmBytes, nowNS, &events); err != nil {
				return nil, err
			}
		} else if err := r.skip(wt); err != nil {
			return nil, err
		}
	}
	return events, nil
}

func decodeResourceMetricsProto(b []byte, nowNS int64, events *[]wire.IngestEvent) error {
	r := protoReader{b: b}
	var resAttrs map[string]any
	var service string
	var scopeBlobs [][]byte

	for !r.eof() {
		fnum, wt, err := r.readTag()
		if err != nil {
			return err
		}
		switch {
		case fnum == 1 && wt == wtBytes:
			raw, err := r.readBytes()
			if err != nil {
				return err
			}
			resAttrs, service, err = decodeResourceProto(raw)
			if err != nil {
				return err
			}
		case fnum == 2 && wt == wtBytes:
			raw, err := r.readBytes()
			if err != nil {
				return err
			}
			scopeBlobs = append(scopeBlobs, raw)
		default:
			if err := r.skip(wt); err != nil {
				return err
			}
		}
	}

	for _, sb := range scopeBlobs {
		if err := decodeScopeMetricsProto(sb, resAttrs, service, nowNS, events); err != nil {
			return err
		}
	}
	return nil
}

func decodeScopeMetricsProto(b []byte, resAttrs map[string]any, service string, nowNS int64, events *[]wire.IngestEvent) error {
	r := protoReader{b: b}
	var scopeName string
	var metricBlobs [][]byte

	for !r.eof() {
		fnum, wt, err := r.readTag()
		if err != nil {
			return err
		}
		switch {
		case fnum == 1 && wt == wtBytes:
			raw, err := r.readBytes()
			if err != nil {
				return err
			}
			scopeName, err = decodeScopeNameProto(raw)
			if err != nil {
				return err
			}
		case fnum == 2 && wt == wtBytes:
			raw, err := r.readBytes()
			if err != nil {
				return err
			}
			metricBlobs = append(metricBlobs, raw)
		default:
			if err := r.skip(wt); err != nil {
				return err
			}
		}
	}

	for _, mb := range metricBlobs {
		if err := decodeMetricProto(mb, resAttrs, service, scopeName, nowNS, events); err != nil {
			return err
		}
	}
	return nil
}

func decodeMetricProto(b []byte, resAttrs map[string]any, service, scopeName string, nowNS int64, events *[]wire.IngestEvent) error {
	r := protoReader{b: b}
	var name, unit, mtype string
	var dataBlob []byte

	for !r.eof() {
		fnum, wt, err := r.readTag()
		if err != nil {
			return err
		}
		switch {
		case fnum == 1 && wt == wtBytes:
			raw, err := r.readBytes()
			if err != nil {
				return err
			}
			name = string(raw)
		case fnum == 3 && wt == wtBytes:
			raw, err := r.readBytes()
			if err != nil {
				return err
			}
			unit = string(raw)
		case fnum == 5 && wt == wtBytes: // Gauge
			mtype = "gauge"
			dataBlob, err = r.readBytes()
			if err != nil {
				return err
			}
		case fnum == 7 && wt == wtBytes: // Sum
			mtype = "sum"
			dataBlob, err = r.readBytes()
			if err != nil {
				return err
			}
		case fnum == 9 && wt == wtBytes: // Histogram
			mtype = "histogram"
			dataBlob, err = r.readBytes()
			if err != nil {
				return err
			}
		case fnum == 11 && wt == wtBytes: // Summary
			mtype = "summary"
			dataBlob, err = r.readBytes()
			if err != nil {
				return err
			}
		default:
			if err := r.skip(wt); err != nil {
				return err
			}
		}
	}

	if len(dataBlob) == 0 {
		return nil
	}

	dr := protoReader{b: dataBlob}
	for !dr.eof() {
		fnum, wt, err := dr.readTag()
		if err != nil {
			return err
		}
		if fnum == 1 && wt == wtBytes {
			dpBytes, err := dr.readBytes()
			if err != nil {
				return err
			}
			var ev wire.IngestEvent
			switch mtype {
			case "gauge", "sum":
				ev, err = decodeNumberDataPointProto(dpBytes, resAttrs, service, scopeName, name, unit, mtype, nowNS)
			case "histogram":
				ev, err = decodeHistogramDataPointProto(dpBytes, resAttrs, service, scopeName, name, unit, nowNS)
			case "summary":
				ev, err = decodeSummaryDataPointProto(dpBytes, resAttrs, service, scopeName, name, unit, nowNS)
			}
			if err != nil {
				return err
			}
			*events = append(*events, ev)
		} else if err := dr.skip(wt); err != nil {
			return err
		}
	}
	return nil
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

func newMetricAttrs(resAttrs map[string]any, service, scopeName, name, unit, mtype string) map[string]any {
	attrs := cloneMap(resAttrs, 10)
	if scopeName != "" {
		if _, exists := attrs["scope.name"]; !exists {
			attrs["scope.name"] = scopeName
		}
	}
	applyMetricCanonicalAttrs(attrs, service, name, unit, mtype)
	return attrs
}

func decodeNumberDataPointProto(b []byte, resAttrs map[string]any, service, scopeName, name, unit, mtype string, nowNS int64) (wire.IngestEvent, error) {
	r := protoReader{b: b}
	attrs := newMetricAttrs(resAttrs, service, scopeName, name, unit, mtype)
	var startNS, timeNS int64
	var val any
	var hasVal bool

	for !r.eof() {
		fnum, wt, err := r.readTag()
		if err != nil {
			return wire.IngestEvent{}, err
		}
		switch {
		case fnum == 2 && wt == wtFixed64:
			v, err := r.readFixed64()
			if err != nil {
				return wire.IngestEvent{}, err
			}
			startNS = int64(v)
		case fnum == 3 && wt == wtFixed64:
			v, err := r.readFixed64()
			if err != nil {
				return wire.IngestEvent{}, err
			}
			timeNS = int64(v)
		case fnum == 4 && wt == wtFixed64: // as_double
			v, err := r.readFixed64()
			if err != nil {
				return wire.IngestEvent{}, err
			}
			val, hasVal = math.Float64frombits(v), true
		case fnum == 6 && wt == wtFixed64: // as_int (sfixed64)
			v, err := r.readFixed64()
			if err != nil {
				return wire.IngestEvent{}, err
			}
			val, hasVal = int64(v), true
		case fnum == 7 && wt == wtBytes: // attributes
			raw, err := r.readBytes()
			if err != nil {
				return wire.IngestEvent{}, err
			}
			k, v, ok, err := decodeKeyValueProto(raw)
			if err != nil {
				return wire.IngestEvent{}, err
			}
			if ok {
				attrs[k] = v
			}
		default:
			if err := r.skip(wt); err != nil {
				return wire.IngestEvent{}, err
			}
		}
	}

	applyMetricCanonicalAttrs(attrs, service, name, unit, mtype)
	if hasVal {
		attrs["value"] = val
	}
	ts := timeNS
	if ts == 0 {
		ts = startNS
	}
	if ts == 0 {
		ts = nowNS
	}
	var zeroTrace [16]byte
	return wire.IngestEvent{
		TimestampNS: ts,
		ShardKey:    deriveShardKey(attrs, zeroTrace, ts),
		Kind:        wire.KindMetric,
		Severity:    9,
		Attrs:       attrs,
	}, nil
}

func decodeHistogramDataPointProto(b []byte, resAttrs map[string]any, service, scopeName, name, unit string, nowNS int64) (wire.IngestEvent, error) {
	r := protoReader{b: b}
	attrs := newMetricAttrs(resAttrs, service, scopeName, name, unit, "histogram")
	var startNS, timeNS int64
	var count uint64
	var sum, minVal, maxVal float64
	var hasSum, hasMin, hasMax bool

	for !r.eof() {
		fnum, wt, err := r.readTag()
		if err != nil {
			return wire.IngestEvent{}, err
		}
		switch {
		case fnum == 2 && wt == wtFixed64:
			v, err := r.readFixed64()
			if err != nil {
				return wire.IngestEvent{}, err
			}
			startNS = int64(v)
		case fnum == 3 && wt == wtFixed64:
			v, err := r.readFixed64()
			if err != nil {
				return wire.IngestEvent{}, err
			}
			timeNS = int64(v)
		case fnum == 4 && wt == wtFixed64: // count
			v, err := r.readFixed64()
			if err != nil {
				return wire.IngestEvent{}, err
			}
			count = v
		case fnum == 5 && wt == wtFixed64: // sum
			v, err := r.readFixed64()
			if err != nil {
				return wire.IngestEvent{}, err
			}
			sum = math.Float64frombits(v)
			hasSum = true
		case fnum == 9 && wt == wtBytes: // attributes
			raw, err := r.readBytes()
			if err != nil {
				return wire.IngestEvent{}, err
			}
			k, v, ok, err := decodeKeyValueProto(raw)
			if err != nil {
				return wire.IngestEvent{}, err
			}
			if ok {
				attrs[k] = v
			}
		case fnum == 11 && wt == wtFixed64: // min
			v, err := r.readFixed64()
			if err != nil {
				return wire.IngestEvent{}, err
			}
			minVal = math.Float64frombits(v)
			hasMin = true
		case fnum == 12 && wt == wtFixed64: // max
			v, err := r.readFixed64()
			if err != nil {
				return wire.IngestEvent{}, err
			}
			maxVal = math.Float64frombits(v)
			hasMax = true
		default:
			if err := r.skip(wt); err != nil {
				return wire.IngestEvent{}, err
			}
		}
	}

	applyMetricCanonicalAttrs(attrs, service, name, unit, "histogram")
	attrs["count"] = int64(count)
	attrs["sum"] = sum
	if hasMin {
		attrs["min"] = minVal
	}
	if hasMax {
		attrs["max"] = maxVal
	}
	if hasSum && count > 0 {
		attrs["value"] = sum / float64(count)
	} else if hasSum {
		attrs["value"] = sum
	}
	ts := timeNS
	if ts == 0 {
		ts = startNS
	}
	if ts == 0 {
		ts = nowNS
	}
	var zeroTrace [16]byte
	return wire.IngestEvent{
		TimestampNS: ts,
		ShardKey:    deriveShardKey(attrs, zeroTrace, ts),
		Kind:        wire.KindMetric,
		Severity:    9,
		Attrs:       attrs,
	}, nil
}

func decodeSummaryDataPointProto(b []byte, resAttrs map[string]any, service, scopeName, name, unit string, nowNS int64) (wire.IngestEvent, error) {
	r := protoReader{b: b}
	attrs := newMetricAttrs(resAttrs, service, scopeName, name, unit, "summary")
	var startNS, timeNS int64
	var count uint64
	var sum float64
	var hasSum bool

	for !r.eof() {
		fnum, wt, err := r.readTag()
		if err != nil {
			return wire.IngestEvent{}, err
		}
		switch {
		case fnum == 2 && wt == wtFixed64:
			v, err := r.readFixed64()
			if err != nil {
				return wire.IngestEvent{}, err
			}
			startNS = int64(v)
		case fnum == 3 && wt == wtFixed64:
			v, err := r.readFixed64()
			if err != nil {
				return wire.IngestEvent{}, err
			}
			timeNS = int64(v)
		case fnum == 4 && wt == wtFixed64:
			v, err := r.readFixed64()
			if err != nil {
				return wire.IngestEvent{}, err
			}
			count = v
		case fnum == 5 && wt == wtFixed64:
			v, err := r.readFixed64()
			if err != nil {
				return wire.IngestEvent{}, err
			}
			sum = math.Float64frombits(v)
			hasSum = true
		case fnum == 7 && wt == wtBytes:
			raw, err := r.readBytes()
			if err != nil {
				return wire.IngestEvent{}, err
			}
			k, v, ok, err := decodeKeyValueProto(raw)
			if err != nil {
				return wire.IngestEvent{}, err
			}
			if ok {
				attrs[k] = v
			}
		default:
			if err := r.skip(wt); err != nil {
				return wire.IngestEvent{}, err
			}
		}
	}

	applyMetricCanonicalAttrs(attrs, service, name, unit, "summary")
	attrs["count"] = int64(count)
	attrs["sum"] = sum
	if hasSum && count > 0 {
		attrs["value"] = sum / float64(count)
	} else if hasSum {
		attrs["value"] = sum
	}
	ts := timeNS
	if ts == 0 {
		ts = startNS
	}
	if ts == 0 {
		ts = nowNS
	}
	var zeroTrace [16]byte
	return wire.IngestEvent{
		TimestampNS: ts,
		ShardKey:    deriveShardKey(attrs, zeroTrace, ts),
		Kind:        wire.KindMetric,
		Severity:    9,
		Attrs:       attrs,
	}, nil
}
