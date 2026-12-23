// Package wire implements the zero-dependency KIBA v1 framed binary TCP protocol
// between the Go gateway/coordinator and Odin shard nodes, including binary KV encoding
// and lossless sparse LogSketch decoding/merging.
package wire

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"sync"
	"time"

	"github.com/rvcas/kiba/pkg/kplan"
)

const (
	wireMagic          = "KIBA"
	wireVersion        = 1
	frameHeaderSize    = 12
	walRowHeaderSize   = 48
	pongPayloadSize    = 56
	resultHeaderSize   = 56
	maxFrameBytes      = 128 * 1024 * 1024
	FlagHasVBucketMask = uint16(1 << 0)
)

type Op uint8

const (
	OpPing           Op = 0x01
	OpIngestBatch    Op = 0x02
	OpFlush          Op = 0x03
	OpCompact        Op = 0x04
	OpQueryPlan      Op = 0x05
	OpQueryDSL       Op = 0x06
	OpVBucketCounts  Op = 0x07
	OpExportVBuckets Op = 0x08
	OpPruneVBuckets  Op = 0x09

	OpPong              Op = 0x81
	OpIngestAck         Op = 0x82
	OpOk                Op = 0x83
	OpCompactAck        Op = 0x84
	OpQueryResult       Op = 0x85
	OpVBucketCountsAck  Op = 0x86
	OpExportAck         Op = 0x87
	OpPruneAck          Op = 0x88
	OpError             Op = 0xFF
)

// EventKind mirrors Odin's batch.Event_Kind.
type EventKind uint8

const (
	KindUnknown EventKind = 0
	KindLog     EventKind = 1
	KindSpan    EventKind = 2
	KindMetric  EventKind = 3
	KindEvent   EventKind = 4
)

// IngestEvent is a single observability event ready to be routed and encoded onto the wire.
type IngestEvent struct {
	TimestampNS int64
	ShardKey    uint64
	Kind        EventKind
	Severity    uint8
	TraceID     [16]byte
	SpanID      [8]byte
	Attrs       map[string]any
}

// ShardHealth holds per-shard telemetry returned by PING.
type ShardHealth struct {
	Addr              string `json:"addr"`
	Healthy           bool   `json:"healthy"`
	Error             string `json:"error,omitempty"`
	MemtableRows      uint64 `json:"memtable_rows"`
	SegmentCount      uint32 `json:"segment_count"`
	L0Count           uint32 `json:"l0_count"`
	L1Count           uint32 `json:"l1_count"`
	TotalSegmentRows  uint64 `json:"total_segment_rows"`
	TotalSegmentBytes uint64 `json:"total_segment_bytes"`
	MinTSNS           int64  `json:"min_ts_ns"`
	MaxTSNS           int64  `json:"max_ts_ns"`
}

// ScanStats mirrors Odin's shard.Shard_Scan_Stats.
type ScanStats struct {
	SegmentsTotal       uint32 `json:"segments_total"`
	SegmentsPruned      uint32 `json:"segments_pruned"`
	SegmentsScanned     uint32 `json:"segments_scanned"`
	GranulesTotal       uint32 `json:"granules_total"`
	GranulesPruned      uint32 `json:"granules_pruned"`
	GranulesScanned     uint32 `json:"granules_scanned"`
	MemtableRowsScanned uint64 `json:"memtable_rows_scanned"`
}

// LogSketch mirrors Odin's IEEE-754 bit-shift logarithmic quantile sketch (src/kql/sketch.odin).
const (
	sketchSubBits  = 5
	sketchExpMin   = uint64(1023 - 10)
	sketchExpSpan  = 64
	sketchBuckets  = sketchExpSpan * (1 << sketchSubBits) // 2048
	sketchBaseBits = sketchExpMin << 52
	sketchShift    = 52 - sketchSubBits // 47
)

type LogSketch struct {
	Count     uint64
	ZeroCount uint64
	OverCount uint64
	MinVal    float64
	MaxVal    float64
	Buckets   [sketchBuckets]uint32
}

func (dst *LogSketch) Merge(src *LogSketch) {
	if src == nil || src.Count == 0 {
		return
	}
	if dst.Count == 0 {
		*dst = *src
		return
	}
	dst.Count += src.Count
	dst.ZeroCount += src.ZeroCount
	dst.OverCount += src.OverCount
	if src.MinVal < dst.MinVal {
		dst.MinVal = src.MinVal
	}
	if src.MaxVal > dst.MaxVal {
		dst.MaxVal = src.MaxVal
	}
	for i := 0; i < sketchBuckets; i++ {
		dst.Buckets[i] += src.Buckets[i]
	}
}

func (s *LogSketch) Quantile(q float64) float64 {
	if s == nil || s.Count == 0 {
		return 0
	}
	if q <= 0 {
		return s.MinVal
	}
	if q >= 1 {
		return s.MaxVal
	}
	target := uint64(q * float64(s.Count))
	if target < 1 {
		target = 1
	}
	acc := s.ZeroCount
	if acc >= target {
		return s.MinVal
	}
	const halfStep = uint64(1) << (sketchShift - 1)
	for i := 0; i < sketchBuckets; i++ {
		c := uint64(s.Buckets[i])
		if c == 0 {
			continue
		}
		acc += c
		if acc >= target {
			midBits := sketchBaseBits + (uint64(i) << sketchShift) + halfStep
			est := math.Float64frombits(midBits)
			if est < s.MinVal {
				return s.MinVal
			}
			if est > s.MaxVal {
				return s.MaxVal
			}
			return est
		}
	}
	return s.MaxVal
}

type AggHeader struct {
	Op    kplan.AggOp
	Alias string
}

type PartialSlot struct {
	Count    uint64
	Sum      float64
	HasVal   bool
	MinVal   float64
	MaxVal   float64
	RateHits uint64
	Sketch   *LogSketch
}

type PartialGroup struct {
	RowCount uint64
	Keys     []string
	Slots    []PartialSlot
}

type EventRow struct {
	TimestampNS int64  `json:"timestamp_ns"`
	ShardKey    uint64 `json:"shard_key"`
	Kind        uint8  `json:"kind"`
	Severity    uint8  `json:"severity"`
	TraceID     string `json:"trace_id,omitempty"`
	SpanID      string `json:"span_id,omitempty"`
	Attrs       string `json:"attrs"`
}

// PartialResult holds lossless mergeable query partials returned by a single Odin shard.
type PartialResult struct {
	Mode         kplan.ResultMode
	SortColIdx   int16
	SortDesc     bool
	Limit        uint32
	MatchedRows  uint64
	Stats        ScanStats
	GroupHeaders []string
	AggHeaders   []AggHeader
	Groups       []PartialGroup
	Rows         []EventRow
}

// EncodeKV encodes a Go attribute map into Kiba's exact flat little-endian binary KV format (src/batch/kv.odin).
func EncodeKV(dst []byte, attrs map[string]any) []byte {
	if len(attrs) == 0 {
		return dst
	}
	countPos := len(dst)
	dst = append(dst, 0, 0)
	var fieldCount uint16

	var tmp8 [8]byte
	for k, raw := range attrs {
		if len(k) > math.MaxUint16 {
			continue
		}
		var kl [2]byte
		binary.LittleEndian.PutUint16(kl[:], uint16(len(k)))
		dst = append(dst, kl[:]...)
		dst = append(dst, k...)

		switch v := raw.(type) {
		case nil:
			dst = append(dst, 0) // Null
		case bool:
			dst = append(dst, 1) // Bool
			if v {
				dst = append(dst, 1)
			} else {
				dst = append(dst, 0)
			}
		case int:
			dst = append(dst, 2) // Int64
			binary.LittleEndian.PutUint64(tmp8[:], uint64(int64(v)))
			dst = append(dst, tmp8[:]...)
		case int64:
			dst = append(dst, 2) // Int64
			binary.LittleEndian.PutUint64(tmp8[:], uint64(v))
			dst = append(dst, tmp8[:]...)
		case float64:
			// JSON numbers unmarshal as float64; emit exact Int64 when integral so Kiba promotes numeric columns cleanly!
			if math.Trunc(v) == v && v >= math.MinInt64/2 && v <= math.MaxInt64/2 {
				dst = append(dst, 2) // Int64
				binary.LittleEndian.PutUint64(tmp8[:], uint64(int64(v)))
				dst = append(dst, tmp8[:]...)
			} else {
				dst = append(dst, 3) // Float64
				binary.LittleEndian.PutUint64(tmp8[:], math.Float64bits(v))
				dst = append(dst, tmp8[:]...)
			}
		case string:
			dst = append(dst, 4) // String
			var sl [4]byte
			binary.LittleEndian.PutUint32(sl[:], uint32(len(v)))
			dst = append(dst, sl[:]...)
			dst = append(dst, v...)
		default:
			s := fmt.Sprint(v)
			dst = append(dst, 4)
			var sl [4]byte
			binary.LittleEndian.PutUint32(sl[:], uint32(len(s)))
			dst = append(dst, sl[:]...)
			dst = append(dst, s...)
		}
		fieldCount++
	}
	binary.LittleEndian.PutUint16(dst[countPos:countPos+2], fieldCount)
	return dst
}

// EncodeIngestBatch packs events into the KIBA v1 INGEST_BATCH payload format.
func EncodeIngestBatch(events []IngestEvent) []byte {
	buf := make([]byte, 4, 4+len(events)*128)
	binary.LittleEndian.PutUint32(buf[0:4], uint32(len(events)))

	var kvScratch []byte
	var hdr [walRowHeaderSize]byte
	for i := range events {
		ev := &events[i]
		kvScratch = EncodeKV(kvScratch[:0], ev.Attrs)

		binary.LittleEndian.PutUint64(hdr[0:8], uint64(ev.TimestampNS))
		binary.LittleEndian.PutUint64(hdr[8:16], ev.ShardKey)
		hdr[16] = uint8(ev.Kind)
		hdr[17] = ev.Severity
		hdr[18] = 0
		hdr[19] = 0
		binary.LittleEndian.PutUint32(hdr[20:24], uint32(len(kvScratch)))
		copy(hdr[24:40], ev.TraceID[:])
		copy(hdr[40:48], ev.SpanID[:])

		buf = append(buf, hdr[:]...)
		buf = append(buf, kvScratch...)
	}
	return buf
}

// ShardClient maintains a persistent TCP connection to one Odin kiba-engine shard node.
type ShardClient struct {
	addr    string
	timeout time.Duration
	mu      sync.Mutex
	conn    net.Conn
}

func NewShardClient(addr string, timeout time.Duration) *ShardClient {
	if timeout <= 0 {
		timeout = 10 * time.Second
	}
	return &ShardClient{addr: addr, timeout: timeout}
}

func (c *ShardClient) Addr() string { return c.addr }

func (c *ShardClient) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.conn != nil {
		err := c.conn.Close()
		c.conn = nil
		return err
	}
	return nil
}

func (c *ShardClient) ensureConn() (net.Conn, error) {
	if c.conn != nil {
		return c.conn, nil
	}
	conn, err := net.DialTimeout("tcp", c.addr, c.timeout)
	if err != nil {
		return nil, err
	}
	if tc, ok := conn.(*net.TCPConn); ok {
		_ = tc.SetNoDelay(true)
	}
	c.conn = conn
	return conn, nil
}

func (c *ShardClient) roundTrip(op Op, body []byte) (Op, []byte, error) {
	return c.roundTripFlags(op, 0, body)
}

func (c *ShardClient) roundTripFlags(op Op, flags uint16, body []byte) (Op, []byte, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	for attempt := 0; attempt < 2; attempt++ {
		conn, err := c.ensureConn()
		if err != nil {
			return 0, nil, err
		}
		_ = conn.SetDeadline(time.Now().Add(c.timeout))

		if err := writeFrame(conn, op, flags, body); err != nil {
			_ = c.conn.Close()
			c.conn = nil
			if attempt == 0 {
				continue
			}
			return 0, nil, err
		}

		respOp, respBody, err := readFrame(conn)
		if err != nil {
			_ = c.conn.Close()
			c.conn = nil
			if attempt == 0 && errors.Is(err, io.EOF) {
				continue
			}
			return 0, nil, err
		}
		if respOp == OpError {
			return respOp, nil, errors.New(decodeErrorMsg(respBody))
		}
		return respOp, respBody, nil
	}
	return 0, nil, errors.New("kiba wire roundtrip failed")
}

func writeFrame(w io.Writer, op Op, flags uint16, body []byte) error {
	var hdr [frameHeaderSize]byte
	copy(hdr[0:4], wireMagic)
	hdr[4] = wireVersion
	hdr[5] = uint8(op)
	binary.LittleEndian.PutUint16(hdr[6:8], flags)
	binary.LittleEndian.PutUint32(hdr[8:12], uint32(len(body)))
	if _, err := w.Write(hdr[:]); err != nil {
		return err
	}
	if len(body) > 0 {
		if _, err := w.Write(body); err != nil {
			return err
		}
	}
	return nil
}

func readFrame(r io.Reader) (Op, []byte, error) {
	var hdr [frameHeaderSize]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return 0, nil, err
	}
	if string(hdr[0:4]) != wireMagic || hdr[4] != wireVersion {
		return 0, nil, fmt.Errorf("invalid KIBA wire header: %q v%d", string(hdr[0:4]), hdr[4])
	}
	op := Op(hdr[5])
	length := binary.LittleEndian.Uint32(hdr[8:12])
	if length > maxFrameBytes {
		return 0, nil, fmt.Errorf("frame length %d exceeds limit", length)
	}
	if length == 0 {
		return op, nil, nil
	}
	body := make([]byte, length)
	if _, err := io.ReadFull(r, body); err != nil {
		return 0, nil, err
	}
	return op, body, nil
}

func decodeErrorMsg(body []byte) string {
	if len(body) < 4 {
		return "unknown shard error"
	}
	n := int(binary.LittleEndian.Uint32(body[0:4]))
	if 4+n > len(body) {
		return "truncated shard error"
	}
	return string(body[4 : 4+n])
}

func (c *ShardClient) Ping() (ShardHealth, error) {
	op, body, err := c.roundTrip(OpPing, nil)
	if err != nil {
		return ShardHealth{Addr: c.addr, Healthy: false, Error: err.Error()}, err
	}
	if op != OpPong || len(body) < pongPayloadSize {
		return ShardHealth{Addr: c.addr, Healthy: false, Error: "malformed PONG"}, errors.New("malformed PONG")
	}
	return ShardHealth{
		Addr:              c.addr,
		Healthy:           true,
		MemtableRows:      binary.LittleEndian.Uint64(body[0:8]),
		SegmentCount:      binary.LittleEndian.Uint32(body[8:12]),
		L0Count:           binary.LittleEndian.Uint32(body[12:16]),
		L1Count:           binary.LittleEndian.Uint32(body[16:20]),
		TotalSegmentRows:  binary.LittleEndian.Uint64(body[24:32]),
		TotalSegmentBytes: binary.LittleEndian.Uint64(body[32:40]),
		MinTSNS:           int64(binary.LittleEndian.Uint64(body[40:48])),
		MaxTSNS:           int64(binary.LittleEndian.Uint64(body[48:56])),
	}, nil
}

func (c *ShardClient) IngestBatch(events []IngestEvent) (uint32, error) {
	if len(events) == 0 {
		return 0, nil
	}
	return c.IngestRawBatch(EncodeIngestBatch(events))
}

// IngestRawBatch streams a pre-encoded INGEST_BATCH payload (e.g. directly from ExportVBuckets).
func (c *ShardClient) IngestRawBatch(payload []byte) (uint32, error) {
	if len(payload) < 4 {
		return 0, nil
	}
	op, body, err := c.roundTrip(OpIngestBatch, payload)
	if err != nil {
		return 0, err
	}
	if op != OpIngestAck || len(body) < 4 {
		return 0, errors.New("malformed INGEST_ACK")
	}
	return binary.LittleEndian.Uint32(body[0:4]), nil
}

func (c *ShardClient) Flush() error {
	op, _, err := c.roundTrip(OpFlush, nil)
	if err != nil {
		return err
	}
	if op != OpOk {
		return errors.New("unexpected response to FLUSH")
	}
	return nil
}

func (c *ShardClient) Compact() (uint32, error) {
	op, body, err := c.roundTrip(OpCompact, nil)
	if err != nil {
		return 0, err
	}
	if op != OpCompactAck || len(body) < 4 {
		return 0, errors.New("malformed COMPACT_ACK")
	}
	return binary.LittleEndian.Uint32(body[0:4]), nil
}

func (c *ShardClient) QueryPlan(planBytes []byte) (*PartialResult, error) {
	return c.QueryPlanMasked(planBytes, 0)
}

func (c *ShardClient) QueryPlanMasked(planBytes []byte, vbucketMask uint64) (*PartialResult, error) {
	var op Op
	var body []byte
	var err error
	if vbucketMask != 0 {
		req := make([]byte, 8+len(planBytes))
		binary.LittleEndian.PutUint64(req[0:8], vbucketMask)
		copy(req[8:], planBytes)
		op, body, err = c.roundTripFlags(OpQueryPlan, FlagHasVBucketMask, req)
	} else {
		op, body, err = c.roundTrip(OpQueryPlan, planBytes)
	}
	if err != nil {
		return nil, err
	}
	if op != OpQueryResult {
		return nil, errors.New("unexpected response to QUERY_PLAN")
	}
	return DecodePartialResult(body)
}

func (c *ShardClient) QueryDSL(dsl string, nowNS int64) (*PartialResult, error) {
	return c.QueryDSLMasked(dsl, nowNS, 0)
}

func (c *ShardClient) QueryDSLMasked(dsl string, nowNS int64, vbucketMask uint64) (*PartialResult, error) {
	var op Op
	var body []byte
	var err error
	if vbucketMask != 0 {
		req := make([]byte, 20+len(dsl))
		binary.LittleEndian.PutUint64(req[0:8], vbucketMask)
		binary.LittleEndian.PutUint64(req[8:16], uint64(nowNS))
		binary.LittleEndian.PutUint32(req[16:20], uint32(len(dsl)))
		copy(req[20:], dsl)
		op, body, err = c.roundTripFlags(OpQueryDSL, FlagHasVBucketMask, req)
	} else {
		req := make([]byte, 12+len(dsl))
		binary.LittleEndian.PutUint64(req[0:8], uint64(nowNS))
		binary.LittleEndian.PutUint32(req[8:12], uint32(len(dsl)))
		copy(req[12:], dsl)
		op, body, err = c.roundTrip(OpQueryDSL, req)
	}
	if err != nil {
		return nil, err
	}
	if op != OpQueryResult {
		return nil, errors.New("unexpected response to QUERY_DSL")
	}
	return DecodePartialResult(body)
}

// VBucketCounts returns per-vbucket [0..64) row counts stored on this shard.
func (c *ShardClient) VBucketCounts() ([64]uint64, error) {
	var counts [64]uint64
	op, body, err := c.roundTrip(OpVBucketCounts, nil)
	if err != nil {
		return counts, err
	}
	if op != OpVBucketCountsAck || len(body) < 64*8 {
		return counts, errors.New("malformed VBUCKET_COUNTS_ACK")
	}
	for i := 0; i < 64; i++ {
		counts[i] = binary.LittleEndian.Uint64(body[i*8 : (i+1)*8])
	}
	return counts, nil
}

// ExportVBuckets fetches all rows matching exportMask encoded in raw INGEST_BATCH format.
func (c *ShardClient) ExportVBuckets(exportMask uint64) ([]byte, error) {
	var req [8]byte
	binary.LittleEndian.PutUint64(req[:], exportMask)
	op, body, err := c.roundTrip(OpExportVBuckets, req[:])
	if err != nil {
		return nil, err
	}
	if op != OpExportAck || len(body) < 4 {
		return nil, errors.New("malformed EXPORT_ACK")
	}
	return body, nil
}

// PruneVBuckets atomically drops all rows outside keepMask from this shard.
func (c *ShardClient) PruneVBuckets(keepMask uint64) (uint64, error) {
	var req [8]byte
	binary.LittleEndian.PutUint64(req[:], keepMask)
	op, body, err := c.roundTrip(OpPruneVBuckets, req[:])
	if err != nil {
		return 0, err
	}
	if op != OpPruneAck || len(body) < 8 {
		return 0, errors.New("malformed PRUNE_ACK")
	}
	return binary.LittleEndian.Uint64(body[0:8]), nil
}

type byteReader struct {
	b   []byte
	pos int
}

func (r *byteReader) need(n int) error {
	if r.pos+n > len(r.b) {
		return io.ErrUnexpectedEOF
	}
	return nil
}
func (r *byteReader) u8() (uint8, error) {
	if err := r.need(1); err != nil {
		return 0, err
	}
	v := r.b[r.pos]
	r.pos++
	return v, nil
}
func (r *byteReader) u16() (uint16, error) {
	if err := r.need(2); err != nil {
		return 0, err
	}
	v := binary.LittleEndian.Uint16(r.b[r.pos : r.pos+2])
	r.pos += 2
	return v, nil
}
func (r *byteReader) u32() (uint32, error) {
	if err := r.need(4); err != nil {
		return 0, err
	}
	v := binary.LittleEndian.Uint32(r.b[r.pos : r.pos+4])
	r.pos += 4
	return v, nil
}
func (r *byteReader) u64() (uint64, error) {
	if err := r.need(8); err != nil {
		return 0, err
	}
	v := binary.LittleEndian.Uint64(r.b[r.pos : r.pos+8])
	r.pos += 8
	return v, nil
}
func (r *byteReader) f64() (float64, error) {
	v, err := r.u64()
	if err != nil {
		return 0, err
	}
	return math.Float64frombits(v), nil
}
func (r *byteReader) str16() (string, error) {
	n, err := r.u16()
	if err != nil {
		return "", err
	}
	if err := r.need(int(n)); err != nil {
		return "", err
	}
	s := string(r.b[r.pos : r.pos+int(n)])
	r.pos += int(n)
	return s, nil
}
func (r *byteReader) bytes(n int) ([]byte, error) {
	if err := r.need(n); err != nil {
		return nil, err
	}
	out := r.b[r.pos : r.pos+n]
	r.pos += n
	return out, nil
}

// DecodePartialResult parses a KIBA v1 QUERY_RESULT binary payload emitted by Odin's src/kql/wire.odin.
func DecodePartialResult(data []byte) (*PartialResult, error) {
	if len(data) < resultHeaderSize {
		return nil, io.ErrUnexpectedEOF
	}
	pr := &PartialResult{
		Mode:        kplan.ResultMode(data[0]),
		SortDesc:    data[3] != 0,
		SortColIdx:  int16(binary.LittleEndian.Uint16(data[4:6])),
		Limit:       binary.LittleEndian.Uint32(data[8:12]),
		MatchedRows: binary.LittleEndian.Uint64(data[16:24]),
		Stats: ScanStats{
			SegmentsTotal:       binary.LittleEndian.Uint32(data[24:28]),
			SegmentsPruned:      binary.LittleEndian.Uint32(data[28:32]),
			SegmentsScanned:     binary.LittleEndian.Uint32(data[32:36]),
			GranulesTotal:       binary.LittleEndian.Uint32(data[36:40]),
			GranulesPruned:      binary.LittleEndian.Uint32(data[40:44]),
			GranulesScanned:     binary.LittleEndian.Uint32(data[44:48]),
			MemtableRowsScanned: binary.LittleEndian.Uint64(data[48:56]),
		},
	}

	groupCount := int(data[1])
	aggCount := int(data[2])
	rowCount := int(binary.LittleEndian.Uint32(data[12:16]))

	r := &byteReader{b: data, pos: resultHeaderSize}

	switch pr.Mode {
	case kplan.ResultCount:
		return pr, nil

	case kplan.ResultAggregate:
		pr.GroupHeaders = make([]string, groupCount)
		for i := 0; i < groupCount; i++ {
			s, err := r.str16()
			if err != nil {
				return nil, err
			}
			pr.GroupHeaders[i] = s
		}
		pr.AggHeaders = make([]AggHeader, aggCount)
		for i := 0; i < aggCount; i++ {
			opByte, err := r.u8()
			if err != nil {
				return nil, err
			}
			alias, err := r.str16()
			if err != nil {
				return nil, err
			}
			pr.AggHeaders[i] = AggHeader{Op: kplan.AggOp(opByte), Alias: alias}
		}

		pr.Groups = make([]PartialGroup, rowCount)
		for g := 0; g < rowCount; g++ {
			rc, err := r.u64()
			if err != nil {
				return nil, err
			}
			keys := make([]string, groupCount)
			for k := 0; k < groupCount; k++ {
				s, err := r.str16()
				if err != nil {
					return nil, err
				}
				keys[k] = s
			}
			slots := make([]PartialSlot, aggCount)
			for a := 0; a < aggCount; a++ {
				switch pr.AggHeaders[a].Op {
				case kplan.AggCount:
				case kplan.AggSum, kplan.AggAvg:
					cnt, err := r.u64()
					if err != nil {
						return nil, err
					}
					sum, err := r.f64()
					if err != nil {
						return nil, err
					}
					slots[a] = PartialSlot{Count: cnt, Sum: sum}
				case kplan.AggMin:
					hv, err := r.u8()
					if err != nil {
						return nil, err
					}
					mv, err := r.f64()
					if err != nil {
						return nil, err
					}
					slots[a] = PartialSlot{HasVal: hv != 0, MinVal: mv}
				case kplan.AggMax:
					hv, err := r.u8()
					if err != nil {
						return nil, err
					}
					mv, err := r.f64()
					if err != nil {
						return nil, err
					}
					slots[a] = PartialSlot{HasVal: hv != 0, MaxVal: mv}
				case kplan.AggRate:
					hits, err := r.u64()
					if err != nil {
						return nil, err
					}
					slots[a] = PartialSlot{RateHits: hits}
				case kplan.AggP50, kplan.AggP95, kplan.AggP99, kplan.AggP999:
					sk, err := decodeSparseSketch(r)
					if err != nil {
						return nil, err
					}
					slots[a] = PartialSlot{Sketch: sk}
				}
			}
			pr.Groups[g] = PartialGroup{RowCount: rc, Keys: keys, Slots: slots}
		}
		return pr, nil

	case kplan.ResultRows:
		pr.Rows = make([]EventRow, rowCount)
		for i := 0; i < rowCount; i++ {
			hdr, err := r.bytes(walRowHeaderSize)
			if err != nil {
				return nil, err
			}
			ts := int64(binary.LittleEndian.Uint64(hdr[0:8]))
			sk := binary.LittleEndian.Uint64(hdr[8:16])
			kind := hdr[16]
			sev := hdr[17]
			alen := int(binary.LittleEndian.Uint32(hdr[20:24]))
			tidBytes := hdr[24:40]
			sidBytes := hdr[40:48]
			attrsBytes, err := r.bytes(alen)
			if err != nil {
				return nil, err
			}
			pr.Rows[i] = EventRow{
				TimestampNS: ts,
				ShardKey:    sk,
				Kind:        kind,
				Severity:    sev,
				TraceID:     hexIfNonZero(tidBytes),
				SpanID:      hexIfNonZero(sidBytes),
				Attrs:       string(attrsBytes),
			}
		}
		return pr, nil
	}

	return pr, nil
}

func decodeSparseSketch(r *byteReader) (*LogSketch, error) {
	sk := &LogSketch{}
	var err error
	if sk.Count, err = r.u64(); err != nil {
		return nil, err
	}
	if sk.ZeroCount, err = r.u64(); err != nil {
		return nil, err
	}
	if sk.OverCount, err = r.u64(); err != nil {
		return nil, err
	}
	if sk.MinVal, err = r.f64(); err != nil {
		return nil, err
	}
	if sk.MaxVal, err = r.f64(); err != nil {
		return nil, err
	}
	nz, err := r.u16()
	if err != nil {
		return nil, err
	}
	for i := 0; i < int(nz); i++ {
		bidx, err := r.u16()
		if err != nil {
			return nil, err
		}
		bcnt, err := r.u32()
		if err != nil {
			return nil, err
		}
		if int(bidx) < sketchBuckets {
			sk.Buckets[bidx] = bcnt
		}
	}
	return sk, nil
}

func hexIfNonZero(b []byte) string {
	allZero := true
	for _, x := range b {
		if x != 0 {
			allZero = false
			break
		}
	}
	if allZero {
		return ""
	}
	const hexDigits = "0123456789abcdef"
	out := make([]byte, len(b)*2)
	for i, x := range b {
		out[i*2] = hexDigits[x>>4]
		out[i*2+1] = hexDigits[x&0x0f]
	}
	return string(out)
}
