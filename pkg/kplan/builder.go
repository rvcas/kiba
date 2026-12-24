// Package kplan implements a zero-dependency Go builder for Kiba's canonical KPLN v1
// binary query plan IR. Programmatic clients emit typed binary plans directly with zero
// query-string construction and zero server-side lexing/parsing overhead.
package kplan

import (
	"encoding/binary"
	"fmt"
	"math"
	"time"
)

const (
	Version           uint16 = 1
	FlagHasTimeRange  uint16 = 1 << 0
	MaxExprs                 = 32767
	MaxExprDepth             = 64
	MaxGroups                = 255
	MaxAggs                  = 255
	planHeaderSize           = 40
	planExprSize             = 16
	planGroupSize            = 24
	planAggSize              = 24
)

type ResultMode uint8

const (
	ResultCount     ResultMode = 0
	ResultAggregate ResultMode = 1
	ResultRows      ResultMode = 2
)

type Op uint8

const (
	OpAnd      Op = 1
	OpOr       Op = 2
	OpNot      Op = 3
	OpEq       Op = 4
	OpNeq      Op = 5
	OpLt       Op = 6
	OpLte      Op = 7
	OpGt       Op = 8
	OpGte      Op = 9
	OpContains   Op = 10
	OpExists     Op = 11
	OpIn         Op = 12
	OpRegex      Op = 13
	OpNotRegex   Op = 14
	OpStartsWith Op = 15
	OpEndsWith   Op = 16
)

type FieldKind uint8

const (
	FieldAttr     FieldKind = 0
	FieldEnvTs    FieldKind = 1
	FieldEnvKind  FieldKind = 2
	FieldEnvSev   FieldKind = 3
	FieldEnvTrace FieldKind = 4
	FieldEnvSpan  FieldKind = 5
	FieldEnvShard FieldKind = 6
)

type ValType uint8

const (
	ValNull    ValType = 0
	ValBool    ValType = 1
	ValInt64   ValType = 2
	ValFloat64 ValType = 3
	ValString  ValType = 4
	ValTrace16 ValType = 5
	ValSpan8   ValType = 6
)

type GroupKind uint8

const (
	GroupAttrStr    GroupKind = 0
	GroupEnvKind    GroupKind = 1
	GroupEnvSev     GroupKind = 2
	GroupTimeBucket GroupKind = 3
)

type AggOp uint8

const (
	AggCount AggOp = 0
	AggSum   AggOp = 1
	AggMin   AggOp = 2
	AggMax   AggOp = 3
	AggAvg   AggOp = 4
	AggP50   AggOp = 5
	AggP95   AggOp = 6
	AggP99   AggOp = 7
	AggP999  AggOp = 8
	AggRate  AggOp = 9
)

// Expr represents a typed predicate tree constructed by Go callers without string formatting.
type Expr struct {
	op       Op
	field    string
	fk       FieldKind
	vt       ValType
	left     *Expr
	right    *Expr
	intVal   int64
	floatVal float64
	boolVal  bool
	strVal   string
	traceVal [16]byte
	spanVal  [8]byte
}

func classifyField(name string) FieldKind {
	switch name {
	case "ts", "timestamp", "timestamp_ns":
		return FieldEnvTs
	case "kind":
		return FieldEnvKind
	case "sev", "severity":
		return FieldEnvSev
	case "trace", "trace_id":
		return FieldEnvTrace
	case "span", "span_id":
		return FieldEnvSpan
	case "shard", "shard_key":
		return FieldEnvShard
	default:
		return FieldAttr
	}
}

func And(a, b *Expr) *Expr              { return &Expr{op: OpAnd, left: a, right: b} }
func Or(a, b *Expr) *Expr               { return &Expr{op: OpOr, left: a, right: b} }
func Not(a *Expr) *Expr                 { return &Expr{op: OpNot, left: a} }
func Exists(field string) *Expr         { return &Expr{op: OpExists, field: field, fk: classifyField(field)} }
func EqStr(field, val string) *Expr     { return &Expr{op: OpEq, field: field, fk: classifyField(field), vt: ValString, strVal: val} }
func NeqStr(field, val string) *Expr    { return &Expr{op: OpNeq, field: field, fk: classifyField(field), vt: ValString, strVal: val} }
func Contains(field, sub string) *Expr  { return &Expr{op: OpContains, field: field, fk: classifyField(field), vt: ValString, strVal: sub} }
func Regex(field, pat string) *Expr     { return &Expr{op: OpRegex, field: field, fk: classifyField(field), vt: ValString, strVal: pat} }
func NotRegex(field, pat string) *Expr  { return &Expr{op: OpNotRegex, field: field, fk: classifyField(field), vt: ValString, strVal: pat} }
func StartsWith(field, pre string) *Expr { return &Expr{op: OpStartsWith, field: field, fk: classifyField(field), vt: ValString, strVal: pre} }
func EndsWith(field, suf string) *Expr  { return &Expr{op: OpEndsWith, field: field, fk: classifyField(field), vt: ValString, strVal: suf} }
func EqInt(field string, v int64) *Expr { return &Expr{op: OpEq, field: field, fk: classifyField(field), vt: ValInt64, intVal: v} }
func GtInt(field string, v int64) *Expr { return &Expr{op: OpGt, field: field, fk: classifyField(field), vt: ValInt64, intVal: v} }
func GteInt(field string, v int64) *Expr {
	return &Expr{op: OpGte, field: field, fk: classifyField(field), vt: ValInt64, intVal: v}
}
func LtInt(field string, v int64) *Expr  { return &Expr{op: OpLt, field: field, fk: classifyField(field), vt: ValInt64, intVal: v} }
func LteInt(field string, v int64) *Expr { return &Expr{op: OpLte, field: field, fk: classifyField(field), vt: ValInt64, intVal: v} }
func GtFloat(field string, v float64) *Expr {
	return &Expr{op: OpGt, field: field, fk: classifyField(field), vt: ValFloat64, floatVal: v}
}
func EqBool(field string, v bool) *Expr {
	return &Expr{op: OpEq, field: field, fk: classifyField(field), vt: ValBool, boolVal: v}
}
func EqTrace(id [16]byte) *Expr {
	return &Expr{op: OpEq, field: "trace", fk: FieldEnvTrace, vt: ValTrace16, traceVal: id}
}

type groupSpec struct {
	kind     GroupKind
	field    string
	bucketNS int64
}

type aggSpec struct {
	op    AggOp
	col   string
	alias string
	pred  *Expr
}

// Builder fluently constructs a KPLN v1 binary query plan.
type Builder struct {
	hasTime    bool
	startNS    int64
	endNS      int64
	root       *Expr
	groups     []groupSpec
	aggs       []aggSpec
	mode       ResultMode
	limit      uint32
	sortCol    string
	hasSortCol bool
	sortDesc   bool
}

func New() *Builder {
	return &Builder{mode: ResultCount}
}

func (b *Builder) TimeRange(startNS, endNS int64) *Builder {
	b.hasTime = true
	b.startNS = startNS
	b.endNS = endNS
	return b
}

func (b *Builder) Where(e *Expr) *Builder {
	if e == nil {
		return b
	}
	if b.root == nil {
		b.root = e
	} else {
		b.root = And(b.root, e)
	}
	return b
}

func (b *Builder) GroupBy(field string) *Builder {
	b.mode = ResultAggregate
	gk := GroupAttrStr
	switch classifyField(field) {
	case FieldEnvKind:
		gk = GroupEnvKind
	case FieldEnvSev:
		gk = GroupEnvSev
	}
	b.groups = append(b.groups, groupSpec{kind: gk, field: field})
	return b
}

func (b *Builder) GroupByTime(d time.Duration) *Builder {
	b.mode = ResultAggregate
	b.groups = append(b.groups, groupSpec{kind: GroupTimeBucket, bucketNS: d.Nanoseconds()})
	return b
}

func (b *Builder) Count(alias ...string) *Builder {
	b.mode = ResultAggregate
	a := "count"
	if len(alias) > 0 && alias[0] != "" {
		a = alias[0]
	}
	b.aggs = append(b.aggs, aggSpec{op: AggCount, alias: a})
	return b
}

func (b *Builder) Avg(col, alias string) *Builder { return b.addAgg(AggAvg, col, alias) }
func (b *Builder) Sum(col, alias string) *Builder { return b.addAgg(AggSum, col, alias) }
func (b *Builder) Min(col, alias string) *Builder { return b.addAgg(AggMin, col, alias) }
func (b *Builder) Max(col, alias string) *Builder { return b.addAgg(AggMax, col, alias) }
func (b *Builder) P50(col, alias string) *Builder { return b.addAgg(AggP50, col, alias) }
func (b *Builder) P95(col, alias string) *Builder { return b.addAgg(AggP95, col, alias) }
func (b *Builder) P99(col, alias string) *Builder { return b.addAgg(AggP99, col, alias) }
func (b *Builder) P999(col, alias string) *Builder {
	return b.addAgg(AggP999, col, alias)
}

func (b *Builder) Rate(pred *Expr, alias string) *Builder {
	b.mode = ResultAggregate
	if alias == "" {
		alias = "rate"
	}
	b.aggs = append(b.aggs, aggSpec{op: AggRate, alias: alias, pred: pred})
	return b
}

func (b *Builder) addAgg(op AggOp, col, alias string) *Builder {
	b.mode = ResultAggregate
	if alias == "" {
		alias = col
	}
	b.aggs = append(b.aggs, aggSpec{op: op, col: col, alias: alias})
	return b
}

func (b *Builder) Top(limit uint32, byAlias string) *Builder {
	b.limit = limit
	b.sortDesc = true
	b.sortCol = byAlias
	b.hasSortCol = byAlias != ""
	return b
}

func (b *Builder) Take(limit uint32) *Builder {
	b.limit = limit
	if b.mode == ResultCount {
		b.mode = ResultRows
	}
	return b
}

func (b *Builder) SortByTime(desc bool) *Builder {
	b.sortCol = "ts"
	b.hasSortCol = true
	b.sortDesc = desc
	return b
}

type rawExpr struct {
	op, fk, vt uint8
	a, b, c    uint32
}

type rawGroup struct {
	kind           uint8
	keyOff, keyLen uint32
	bucketNS       int64
}

type rawAgg struct {
	op                 uint8
	colOff, colLen     uint32
	aliasOff, aliasLen uint32
	filterRoot         int32
}

// Build validates and serializes the builder directly into canonical KPLN v1 little-endian binary bytes.
func (b *Builder) Build() ([]byte, error) {
	if len(b.groups) > MaxGroups {
		return nil, fmt.Errorf("kplan: group count %d exceeds max %d", len(b.groups), MaxGroups)
	}
	if len(b.aggs) > MaxAggs {
		return nil, fmt.Errorf("kplan: agg count %d exceeds max %d", len(b.aggs), MaxAggs)
	}
	if b.hasTime && b.startNS > b.endNS {
		return nil, fmt.Errorf("kplan: invalid time range %d..%d", b.startNS, b.endNS)
	}
	for _, g := range b.groups {
		if g.kind == GroupTimeBucket && g.bucketNS <= 0 {
			return nil, fmt.Errorf("kplan: time bucket duration must be positive (got %d)", g.bucketNS)
		}
	}

	var exprs []rawExpr
	var pool []byte

	putRawStr := func(s string) (uint32, uint32) {
		off := uint32(len(pool))
		pool = append(pool, s...)
		return off, uint32(len(s))
	}
	putLitStr := func(s string) uint32 {
		off := uint32(len(pool))
		var lb [4]byte
		binary.LittleEndian.PutUint32(lb[:], uint32(len(s)))
		pool = append(pool, lb[:]...)
		pool = append(pool, s...)
		return off
	}
	putLitI64 := func(v int64) uint32 {
		off := uint32(len(pool))
		var buf [8]byte
		binary.LittleEndian.PutUint64(buf[:], uint64(v))
		pool = append(pool, buf[:]...)
		return off
	}
	putLitF64 := func(v float64) uint32 {
		return putLitI64(int64(math.Float64bits(v)))
	}

	var emitExpr func(e *Expr, depth int) (int32, error)
	emitExpr = func(e *Expr, depth int) (int32, error) {
		if e == nil {
			return -1, fmt.Errorf("kplan: nil expression node")
		}
		if depth >= MaxExprDepth {
			return -1, fmt.Errorf("kplan: expression nesting depth exceeds max %d", MaxExprDepth)
		}
		if len(exprs) >= MaxExprs {
			return -1, fmt.Errorf("kplan: expression count exceeds max %d", MaxExprs)
		}
		switch e.op {
		case OpAnd, OpOr:
			if e.left == nil || e.right == nil {
				return -1, fmt.Errorf("kplan: binary operator requires non-nil children")
			}
			l, err := emitExpr(e.left, depth+1)
			if err != nil {
				return -1, err
			}
			r, err := emitExpr(e.right, depth+1)
			if err != nil {
				return -1, err
			}
			if len(exprs) >= MaxExprs {
				return -1, fmt.Errorf("kplan: expression count exceeds max %d", MaxExprs)
			}
			idx := int32(len(exprs))
			exprs = append(exprs, rawExpr{op: uint8(e.op), a: uint32(l), b: uint32(r)})
			return idx, nil
		case OpNot:
			if e.left == nil {
				return -1, fmt.Errorf("kplan: not operator requires non-nil child")
			}
			inner, err := emitExpr(e.left, depth+1)
			if err != nil {
				return -1, err
			}
			if len(exprs) >= MaxExprs {
				return -1, fmt.Errorf("kplan: expression count exceeds max %d", MaxExprs)
			}
			idx := int32(len(exprs))
			exprs = append(exprs, rawExpr{op: uint8(e.op), a: uint32(inner)})
			return idx, nil
		case OpExists:
			koff, klen := putRawStr(e.field)
			idx := int32(len(exprs))
			exprs = append(exprs, rawExpr{op: uint8(e.op), fk: uint8(e.fk), a: koff, b: klen})
			return idx, nil
		default:
			koff, klen := putRawStr(e.field)
			var litOff uint32
			switch e.vt {
			case ValNull:
			case ValInt64:
				litOff = putLitI64(e.intVal)
			case ValFloat64:
				litOff = putLitF64(e.floatVal)
			case ValBool:
				litOff = uint32(len(pool))
				if e.boolVal {
					pool = append(pool, 1)
				} else {
					pool = append(pool, 0)
				}
			case ValString:
				litOff = putLitStr(e.strVal)
			case ValTrace16:
				litOff = uint32(len(pool))
				pool = append(pool, e.traceVal[:]...)
			case ValSpan8:
				litOff = uint32(len(pool))
				pool = append(pool, e.spanVal[:]...)
			default:
				return -1, fmt.Errorf("kplan: unsupported value type %d", e.vt)
			}
			idx := int32(len(exprs))
			exprs = append(exprs, rawExpr{
				op: uint8(e.op),
				fk: uint8(e.fk),
				vt: uint8(e.vt),
				a:  koff,
				b:  klen,
				c:  litOff,
			})
			return idx, nil
		}
	}

	rootIdx := int32(-1)
	if b.root != nil {
		var err error
		rootIdx, err = emitExpr(b.root, 0)
		if err != nil {
			return nil, err
		}
	}

	groups := make([]rawGroup, len(b.groups))
	for i, g := range b.groups {
		koff, klen := putRawStr(g.field)
		groups[i] = rawGroup{kind: uint8(g.kind), keyOff: koff, keyLen: klen, bucketNS: g.bucketNS}
	}

	aggs := make([]rawAgg, len(b.aggs))
	sortColIdx := int16(-1)
	foundSort := false
	if b.hasSortCol && (b.sortCol == "ts" || b.sortCol == "timestamp") {
		sortColIdx = -2
		foundSort = true
	}
	for i, ag := range b.aggs {
		var coff, clen uint32
		if ag.col != "" {
			coff, clen = putRawStr(ag.col)
		}
		aoff, alen := putRawStr(ag.alias)
		froot := int32(-1)
		if ag.op == AggRate {
			if ag.pred == nil {
				return nil, fmt.Errorf("kplan: rate(%q) requires a predicate expression", ag.alias)
			}
			var err error
			froot, err = emitExpr(ag.pred, 0)
			if err != nil {
				return nil, err
			}
		}
		aggs[i] = rawAgg{
			op:         uint8(ag.op),
			colOff:     coff,
			colLen:     clen,
			aliasOff:   aoff,
			aliasLen:   alen,
			filterRoot: froot,
		}
		if b.hasSortCol && ag.alias == b.sortCol && !foundSort {
			sortColIdx = int16(i)
			foundSort = true
		}
	}
	if b.hasSortCol && !foundSort {
		return nil, fmt.Errorf("kplan: sort/top column %q does not match any aggregation alias or 'ts'", b.sortCol)
	}
	if b.limit > 0 && b.sortDesc && !b.hasSortCol && len(aggs) > 0 {
		sortColIdx = 0
	}

	total := planHeaderSize + len(exprs)*planExprSize + len(groups)*planGroupSize + len(aggs)*planAggSize + len(pool)
	out := make([]byte, total)

	// Header (40 bytes)
	copy(out[0:4], "KPLN")
	binary.LittleEndian.PutUint16(out[4:6], Version)
	var flags uint16
	if b.hasTime {
		flags |= FlagHasTimeRange
	}
	binary.LittleEndian.PutUint16(out[6:8], flags)
	binary.LittleEndian.PutUint64(out[8:16], uint64(b.startNS))
	binary.LittleEndian.PutUint64(out[16:24], uint64(b.endNS))
	binary.LittleEndian.PutUint16(out[24:26], uint16(len(exprs)))
	binary.LittleEndian.PutUint16(out[26:28], uint16(int16(rootIdx)))
	out[28] = uint8(len(groups))
	out[29] = uint8(len(aggs))
	out[30] = uint8(b.mode)
	if b.sortDesc {
		out[31] = 1
	}
	binary.LittleEndian.PutUint16(out[32:34], uint16(sortColIdx))
	binary.LittleEndian.PutUint32(out[36:40], b.limit)

	pos := planHeaderSize
	for _, e := range exprs {
		out[pos] = e.op
		out[pos+1] = e.fk
		out[pos+2] = e.vt
		binary.LittleEndian.PutUint32(out[pos+4:pos+8], e.a)
		binary.LittleEndian.PutUint32(out[pos+8:pos+12], e.b)
		binary.LittleEndian.PutUint32(out[pos+12:pos+16], e.c)
		pos += planExprSize
	}
	for _, g := range groups {
		out[pos] = g.kind
		binary.LittleEndian.PutUint32(out[pos+4:pos+8], g.keyOff)
		binary.LittleEndian.PutUint32(out[pos+8:pos+12], g.keyLen)
		binary.LittleEndian.PutUint64(out[pos+16:pos+24], uint64(g.bucketNS))
		pos += planGroupSize
	}
	for _, a := range aggs {
		out[pos] = a.op
		binary.LittleEndian.PutUint32(out[pos+4:pos+8], a.colOff)
		binary.LittleEndian.PutUint32(out[pos+8:pos+12], a.colLen)
		binary.LittleEndian.PutUint32(out[pos+12:pos+16], a.aliasOff)
		binary.LittleEndian.PutUint32(out[pos+16:pos+20], a.aliasLen)
		binary.LittleEndian.PutUint32(out[pos+20:pos+24], uint32(a.filterRoot))
		pos += planAggSize
	}
	copy(out[pos:], pool)

	return out, nil
}

// Encode serializes the builder directly into canonical KPLN v1 little-endian binary bytes.
// Prefer Build() when untrusted or dynamic inputs need error handling instead of panic.
func (b *Builder) Encode() []byte {
	out, err := b.Build()
	if err != nil {
		panic(err)
	}
	return out
}
