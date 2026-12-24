package kql

import "base:intrinsics"
import "core:fmt"
import "core:mem"
import "core:slice"
import "core:strconv"
import "core:strings"
import "core:text/regex"
import "../batch"

KPLN_MAGIC :: [4]u8{'K', 'P', 'L', 'N'}
KPLN_VERSION :: u16(1)

PLAN_FLAG_HAS_TIME_RANGE :: u16(1 << 0)

Result_Mode :: enum u8 {
	Count     = 0,
	Aggregate = 1,
	Rows      = 2,
}

Plan_Op :: enum u8 {
	And         = 1,
	Or          = 2,
	Not         = 3,
	Eq          = 4,
	Neq         = 5,
	Lt          = 6,
	Lte         = 7,
	Gt          = 8,
	Gte         = 9,
	Contains    = 10, // ~= substring match
	Exists      = 11,
	In          = 12,
	Regex       = 13, // =~ regex match
	Not_Regex   = 14, // !~ regex not-match
	Starts_With = 15, // starts_with prefix match
	Ends_With   = 16, // ends_with suffix match
}

Field_Kind :: enum u8 {
	Attr      = 0,
	Env_Ts    = 1,
	Env_Kind  = 2,
	Env_Sev   = 3,
	Env_Trace = 4,
	Env_Span  = 5,
	Env_Shard = 6,
}

Plan_Val_Type :: enum u8 {
	Null    = 0,
	Bool    = 1,
	Int64   = 2,
	Float64 = 3,
	String  = 4,
	Trace16 = 5,
	Span8   = 6,
}

Group_Kind :: enum u8 {
	Attr_Str    = 0,
	Env_Kind    = 1,
	Env_Sev     = 2,
	Time_Bucket = 3,
}

Agg_Op :: enum u8 {
	Count = 0,
	Sum   = 1,
	Min   = 2,
	Max   = 3,
	Avg   = 4,
	P50   = 5,
	P95   = 6,
	P99   = 7,
	P999  = 8,
	Rate  = 9,
}

// Plan_Header is the fixed 40-byte canonical binary header for every KPLN v1 query plan.
// Targeted identically by both the human Kiba Query DSL compiler and language SDK builders.
Plan_Header :: struct #packed {
	magic:         [4]u8,
	version:       u16le,
	flags:         u16le,
	time_start_ns: i64le,
	time_end_ns:   i64le,
	expr_count:    u16le,
	root_expr:     i16le, // -1 if no top-level filter
	group_count:   u8,
	agg_count:     u8,
	result_mode:   u8,    // Result_Mode
	sort_desc:     u8,    // 1 = desc (top), 0 = asc
	sort_col_idx:  i16le, // -1 = none, >=0 = agg column idx (or -2 for ts)
	_pad:          u16le,
	limit:         u32le, // 0 = unlimited
}

#assert(size_of(Plan_Header) == 40)

// Plan_Expr is a flat 16-byte predicate IR instruction (DAG / expression tree indexed by u32).
Plan_Expr :: struct #packed {
	op:         u8,    // Plan_Op
	field_kind: u8,    // Field_Kind
	val_type:   u8,    // Plan_Val_Type
	_pad:       u8,
	a:          u32le, // left child idx OR key_off in pool
	b:          u32le, // right child idx OR key_len in pool
	c:          u32le, // literal offset in pool
}

#assert(size_of(Plan_Expr) == 16)

// Plan_Group describes one grouping key (attribute, envelope dimension, or time bucket).
Plan_Group :: struct #packed {
	kind:      u8, // Group_Kind
	_pad:      [3]u8,
	key_off:   u32le,
	key_len:   u32le,
	_pad2:     u32le,
	bucket_ns: i64le,
}

#assert(size_of(Plan_Group) == 24)

// Plan_Agg describes one streaming aggregation function.
Plan_Agg :: struct #packed {
	op:          u8, // Agg_Op
	_pad:        [3]u8,
	col_off:     u32le,
	col_len:     u32le,
	alias_off:   u32le,
	alias_len:   u32le,
	filter_root: i32le, // expr index for rate(pred), else -1
}

#assert(size_of(Plan_Agg) == 24)

// Plan_View provides zero-copy, zero-allocation typed access over a raw KPLN v1 binary buffer.
Plan_View :: struct {
	raw:            []u8,
	header:         Plan_Header,
	exprs:          []Plan_Expr,
	groups:         []Plan_Group,
	aggs:           []Plan_Agg,
	pool:           []u8,
	max_expr_depth: u8,
}

MAX_PLAN_EXPR_DEPTH :: 64
MAX_PLAN_EXPRS :: 32767

@(private)
validate_pool_slice :: #force_inline proc(pool_len: int, off, length: u32) -> bool {
	return u64(off) + u64(length) <= u64(pool_len)
}

@(private)
validate_lit_at :: proc(pool: []u8, vt: Plan_Val_Type, off: u32) -> bool {
	pl := u64(len(pool))
	o := u64(off)
	switch vt {
	case .Null:
		return true
	case .Bool:
		return o + 1 <= pl
	case .Int64, .Float64, .Span8:
		return o + 8 <= pl
	case .Trace16:
		return o + 16 <= pl
	case .String:
		if o + 4 > pl { return false }
		slen := u64(intrinsics.unaligned_load((^u32le)(mem.ptr_offset(raw_data(pool), int(off)))))
		return o + 4 + slen <= pl
	}
	return false
}

@(private)
validate_in_list_at :: proc(pool: []u8, off: u32) -> bool {
	pl := len(pool)
	pos := u64(off)
	if pos + 4 > u64(pl) {
		return false
	}
	count := intrinsics.unaligned_load((^u32le)(mem.ptr_offset(raw_data(pool), int(off))))
	if u64(count) > u64(pl) {
		return false
	}
	pos += 4
	for _ in 0 ..< count {
		if pos + 1 > u64(pl) {
			return false
		}
		vt := Plan_Val_Type(pool[pos])
		pos += 1
		switch vt {
		case .Null:
		case .Bool:
			if pos + 1 > u64(pl) { return false }
			pos += 1
		case .Int64, .Float64, .Span8:
			if pos + 8 > u64(pl) { return false }
			pos += 8
		case .Trace16:
			if pos + 16 > u64(pl) { return false }
			pos += 16
		case .String:
			if pos + 4 > u64(pl) { return false }
			slen := u64(intrinsics.unaligned_load((^u32le)(mem.ptr_offset(raw_data(pool), int(pos)))))
			if pos + 4 + slen > u64(pl) { return false }
			pos += 4 + slen
		case:
			return false
		}
	}
	return true
}

@(private)
valid_field_kind :: #force_inline proc(fk: u8) -> bool {
	return fk <= u8(Field_Kind.Env_Shard)
}

@(private)
valid_val_type :: #force_inline proc(vt: u8) -> bool {
	return vt <= u8(Plan_Val_Type.Span8)
}

// plan_open validates and opens a KPLN v1 binary buffer with full bounds, enum, DAG, and depth checks.
plan_open :: proc(raw: []u8) -> (p: Plan_View, ok: bool) {
	if len(raw) < size_of(Plan_Header) {
		return {}, false
	}
	hdr := intrinsics.unaligned_load((^Plan_Header)(raw_data(raw)))
	if hdr.magic != KPLN_MAGIC || u16(hdr.version) != KPLN_VERSION {
		return {}, false
	}
	if hdr.result_mode > u8(Result_Mode.Rows) {
		return {}, false
	}

	ec := int(u16(hdr.expr_count))
	gc := int(hdr.group_count)
	ac := int(hdr.agg_count)
	if ec > MAX_PLAN_EXPRS {
		return {}, false
	}

	total_need := u64(size_of(Plan_Header)) +
		u64(ec)*u64(size_of(Plan_Expr)) +
		u64(gc)*u64(size_of(Plan_Group)) +
		u64(ac)*u64(size_of(Plan_Agg))
	if total_need > u64(len(raw)) {
		return {}, false
	}

	off := size_of(Plan_Header)
	expr_bytes := ec * size_of(Plan_Expr)
	group_bytes := gc * size_of(Plan_Group)
	agg_bytes := ac * size_of(Plan_Agg)

	p.raw = raw
	p.header = hdr
	if ec > 0 {
		p.exprs = slice.reinterpret([]Plan_Expr, raw[off : off+expr_bytes])
	}
	off += expr_bytes
	if gc > 0 {
		p.groups = slice.reinterpret([]Plan_Group, raw[off : off+group_bytes])
	}
	off += group_bytes
	if ac > 0 {
		p.aggs = slice.reinterpret([]Plan_Agg, raw[off : off+agg_bytes])
	}
	off += agg_bytes
	p.pool = raw[off:]

	root := int(i16(hdr.root_expr))
	if root < -1 || root >= ec {
		return {}, false
	}
	sort_col := int(i16(hdr.sort_col_idx))
	if sort_col < -2 || sort_col >= ac {
		return {}, false
	}

	// Validate expressions in strict post-order DAG (child < idx, depth <= MAX_PLAN_EXPR_DEPTH).
	stack_depths: [256]u8
	heap_depths: []u8
	depths := stack_depths[:ec] if ec <= len(stack_depths) else nil
	if ec > len(stack_depths) {
		heap_depths = make([]u8, ec)
		depths = heap_depths
	}
	defer if len(heap_depths) > 0 { delete(heap_depths) }

	pool_len := len(p.pool)
	max_d: u8 = 0
	for e, idx in p.exprs {
		if e.op < u8(Plan_Op.And) || e.op > u8(Plan_Op.Ends_With) {
			return {}, false
		}
		op := Plan_Op(e.op)
		switch op {
		case .And, .Or:
			la := u64(u32(e.a))
			rb := u64(u32(e.b))
			if la >= u64(idx) || rb >= u64(idx) {
				return {}, false
			}
			d := 1 + max(depths[la], depths[rb])
			if d > MAX_PLAN_EXPR_DEPTH {
				return {}, false
			}
			depths[idx] = d
		case .Not:
			ia := u64(u32(e.a))
			if ia >= u64(idx) {
				return {}, false
			}
			d := 1 + depths[ia]
			if d > MAX_PLAN_EXPR_DEPTH {
				return {}, false
			}
			depths[idx] = d
		case .Exists:
			if !valid_field_kind(e.field_kind) || !validate_pool_slice(pool_len, u32(e.a), u32(e.b)) {
				return {}, false
			}
			depths[idx] = 1
		case .In:
			if !valid_field_kind(e.field_kind) || !validate_pool_slice(pool_len, u32(e.a), u32(e.b)) || !validate_in_list_at(p.pool, u32(e.c)) {
				return {}, false
			}
			depths[idx] = 1
		case .Eq, .Neq, .Lt, .Lte, .Gt, .Gte, .Contains:
			if !valid_field_kind(e.field_kind) || !valid_val_type(e.val_type) ||
			   !validate_pool_slice(pool_len, u32(e.a), u32(e.b)) ||
			   !validate_lit_at(p.pool, Plan_Val_Type(e.val_type), u32(e.c)) {
				return {}, false
			}
			depths[idx] = 1
		case .Regex, .Not_Regex, .Starts_With, .Ends_With:
			if !valid_field_kind(e.field_kind) || Plan_Val_Type(e.val_type) != .String ||
			   !validate_pool_slice(pool_len, u32(e.a), u32(e.b)) ||
			   !validate_lit_at(p.pool, .String, u32(e.c)) {
				return {}, false
			}
			if op == .Regex || op == .Not_Regex {
				pat := plan_lit_str(&p, u32(e.c))
				rx, rerr := regex.create(pat, {})
				if rerr != nil {
					return {}, false
				}
				regex.destroy(rx)
			}
			depths[idx] = 1
		}
		if depths[idx] > max_d {
			max_d = depths[idx]
		}
	}
	p.max_expr_depth = max_d

	for g in p.groups {
		if g.kind > u8(Group_Kind.Time_Bucket) {
			return {}, false
		}
		if Group_Kind(g.kind) == .Time_Bucket {
			if i64(g.bucket_ns) <= 0 {
				return {}, false
			}
		} else if !validate_pool_slice(pool_len, u32(g.key_off), u32(g.key_len)) {
			return {}, false
		}
	}

	for ag in p.aggs {
		if ag.op > u8(Agg_Op.Rate) {
			return {}, false
		}
		if !validate_pool_slice(pool_len, u32(ag.col_off), u32(ag.col_len)) ||
		   !validate_pool_slice(pool_len, u32(ag.alias_off), u32(ag.alias_len)) {
			return {}, false
		}
		fr := i32(ag.filter_root)
		if fr < -1 || int(fr) >= ec {
			return {}, false
		}
	}

	return p, true
}

// plan_expr_max_depth returns the maximum expression tree depth computed during plan_open.
plan_expr_max_depth :: #force_inline proc(p: ^Plan_View) -> int {
	return int(p.max_expr_depth)
}

plan_pool_str :: #force_inline proc(p: ^Plan_View, off, length: u32) -> string {
	s := int(off)
	e := s + int(length)
	if s < 0 || e > len(p.pool) {
		return ""
	}
	return string(p.pool[s:e])
}

plan_lit_i64 :: #force_inline proc(p: ^Plan_View, off: u32) -> i64 {
	return i64(intrinsics.unaligned_load((^i64le)(mem.ptr_offset(raw_data(p.pool), int(off)))))
}

plan_lit_f64 :: #force_inline proc(p: ^Plan_View, off: u32) -> f64 {
	return f64(intrinsics.unaligned_load((^f64le)(mem.ptr_offset(raw_data(p.pool), int(off)))))
}

plan_lit_bool :: #force_inline proc(p: ^Plan_View, off: u32) -> bool {
	return p.pool[off] != 0
}

plan_lit_str :: #force_inline proc(p: ^Plan_View, off: u32) -> string {
	slen := int(intrinsics.unaligned_load((^u32le)(mem.ptr_offset(raw_data(p.pool), int(off)))))
	s := int(off) + 4
	return string(p.pool[s : s+slen])
}

plan_lit_trace16 :: #force_inline proc(p: ^Plan_View, off: u32) -> [16]u8 {
	out: [16]u8
	mem.copy(&out[0], mem.ptr_offset(raw_data(p.pool), int(off)), 16)
	return out
}

plan_lit_span8 :: #force_inline proc(p: ^Plan_View, off: u32) -> [8]u8 {
	out: [8]u8
	mem.copy(&out[0], mem.ptr_offset(raw_data(p.pool), int(off)), 8)
	return out
}

// ---------------------------------------------------------------------------
// DSL -> KPLN v1 Compiler (lowers flat #soa Ast directly into KPLN binary)
// ---------------------------------------------------------------------------

@(private)
Compiler :: struct {
	ast:       ^Ast,
	now_ns:    i64,
	exprs:     [dynamic]Plan_Expr,
	groups:    [dynamic]Plan_Group,
	aggs:      [dynamic]Plan_Agg,
	pool:      [dynamic]u8,
	err_msg:   string,
	has_error: bool,
	allocator: mem.Allocator,
}

@(private)
c_err :: proc(c: ^Compiler, msg: string) {
	if !c.has_error {
		c.has_error = true
		c.err_msg = msg
	}
}

@(private)
c_pool_raw_str :: proc(c: ^Compiler, s: string) -> (off: u32, length: u32) {
	off = u32(len(c.pool))
	length = u32(len(s))
	if len(s) > 0 {
		append(&c.pool, ..transmute([]u8)s)
	}
	return off, length
}

@(private)
c_pool_lit_str :: proc(c: ^Compiler, s: string) -> u32 {
	off := u32(len(c.pool))
	lb: [4]u8
	intrinsics.unaligned_store((^u32le)(raw_data(lb[:])), u32le(len(s)))
	append(&c.pool, ..lb[:])
	if len(s) > 0 {
		append(&c.pool, ..transmute([]u8)s)
	}
	return off
}

@(private)
c_pool_lit_i64 :: proc(c: ^Compiler, v: i64) -> u32 {
	off := u32(len(c.pool))
	buf: [8]u8
	intrinsics.unaligned_store((^i64le)(raw_data(buf[:])), i64le(v))
	append(&c.pool, ..buf[:])
	return off
}

@(private)
c_pool_lit_f64 :: proc(c: ^Compiler, v: f64) -> u32 {
	off := u32(len(c.pool))
	buf: [8]u8
	intrinsics.unaligned_store((^f64le)(raw_data(buf[:])), f64le(v))
	append(&c.pool, ..buf[:])
	return off
}

@(private)
c_pool_lit_bool :: proc(c: ^Compiler, v: bool) -> u32 {
	off := u32(len(c.pool))
	append(&c.pool, u8(1 if v else 0))
	return off
}

@(private)
c_pool_lit_bytes :: proc(c: ^Compiler, data: []u8) -> u32 {
	off := u32(len(c.pool))
	append(&c.pool, ..data)
	return off
}

// parse_duration_ns parses durations like "15m", "500ms", "-2h", "7d", "100us", "50ns" into nanoseconds.
parse_duration_ns :: proc(txt: string) -> (ns: i64, ok: bool) {
	if len(txt) < 2 {
		return 0, false
	}
	neg := false
	s := txt
	if s[0] == '-' {
		neg = true
		s = s[1:]
	}

	split := 0
	for split < len(s) && s[split] >= '0' && s[split] <= '9' {
		split += 1
	}
	if split == 0 || split == len(s) {
		return 0, false
	}

	val, vok := strconv.parse_i64(s[:split])
	if !vok || val < 0 {
		return 0, false
	}
	unit := s[split:]
	mult: i64 = 0
	switch unit {
	case "ns": mult = 1
	case "us": mult = 1_000
	case "ms": mult = 1_000_000
	case "s":  mult = 1_000_000_000
	case "m":  mult = 60 * 1_000_000_000
	case "h":  mult = 3600 * 1_000_000_000
	case "d":  mult = 86400 * 1_000_000_000
	case:
		return 0, false
	}

	if val > max(i64)/mult {
		return 0, false
	}
	res := val * mult
	return -res if neg else res, true
}

@(private)
unquote_string :: proc(raw: string, allocator := context.allocator) -> string {
	if len(raw) < 2 {
		return raw
	}
	inner := raw[1 : len(raw)-1]
	// Fast path: no backslash escapes.
	if strings.index_byte(inner, '\\') < 0 {
		return inner
	}
	b := strings.builder_make(0, len(inner), allocator)
	i := 0
	for i < len(inner) {
		if inner[i] == '\\' && i + 1 < len(inner) {
			switch inner[i+1] {
			case 'n':  strings.write_byte(&b, '\n')
			case 't':  strings.write_byte(&b, '\t')
			case 'r':  strings.write_byte(&b, '\r')
			case '\\': strings.write_byte(&b, '\\')
			case '"':  strings.write_byte(&b, '"')
			case '\'': strings.write_byte(&b, '\'')
			case:      strings.write_byte(&b, inner[i+1])
			}
			i += 2
		} else {
			strings.write_byte(&b, inner[i])
			i += 1
		}
	}
	return strings.to_string(b)
}

@(private)
hex_nibble :: proc(c: u8) -> (u8, bool) {
	if c >= '0' && c <= '9' { return c - '0', true }
	if c >= 'a' && c <= 'f' { return c - 'a' + 10, true }
	if c >= 'A' && c <= 'F' { return c - 'A' + 10, true }
	return 0, false
}

@(private)
parse_hex_bytes :: proc(txt: string, out: []u8) -> bool {
	s := txt
	if len(s) >= 2 && s[0] == '0' && (s[1] == 'x' || s[1] == 'X') {
		s = s[2:]
	}
	if len(s) != len(out) * 2 {
		return false
	}
	for i := 0; i < len(out); i += 1 {
		hi, ok1 := hex_nibble(s[i*2])
		lo, ok2 := hex_nibble(s[i*2+1])
		if !ok1 || !ok2 {
			return false
		}
		out[i] = (hi << 4) | lo
	}
	return true
}

@(private)
classify_field_kind :: proc(name: string) -> Field_Kind {
	switch name {
	case "ts", "timestamp", "timestamp_ns": return .Env_Ts
	case "kind":                            return .Env_Kind
	case "sev", "severity":                 return .Env_Sev
	case "trace", "trace_id":               return .Env_Trace
	case "span", "span_id":                 return .Env_Span
	case "shard", "shard_key":              return .Env_Shard
	}
	return .Attr
}

@(private)
parse_kind_enum :: proc(name: string) -> (i64, bool) {
	switch name {
	case "unknown": return i64(batch.Event_Kind.Unknown), true
	case "log":     return i64(batch.Event_Kind.Log), true
	case "span":    return i64(batch.Event_Kind.Span), true
	case "metric":  return i64(batch.Event_Kind.Metric), true
	case "event":   return i64(batch.Event_Kind.Event), true
	}
	return 0, false
}

@(private)
parse_severity_enum :: proc(name: string) -> (i64, bool) {
	switch name {
	case "trace":           return 1, true
	case "debug":           return 5, true
	case "info":            return 9, true
	case "warn", "warning": return 13, true
	case "error", "err":    return 17, true
	case "fatal", "crit":   return 21, true
	}
	return 0, false
}

@(private)
c_push_expr :: proc(c: ^Compiler, e: Plan_Expr) -> i32 {
	if len(c.exprs) >= MAX_PLAN_EXPRS {
		c_err(c, "query expression count exceeds KPLN limit (32767)")
		return -1
	}
	idx := i32(len(c.exprs))
	append(&c.exprs, e)
	return idx
}

@(private)
compile_expr :: proc(c: ^Compiler, node_idx: Node_Idx) -> i32 {
	if c.has_error || node_idx == NODE_NONE {
		return -1
	}

	tag := c.ast.nodes.tag[node_idx]
	lhs := c.ast.nodes.lhs[node_idx]
	rhs := c.ast.nodes.rhs[node_idx]

	#partial switch tag {
	case .Expr_And:
		l := compile_expr(c, Node_Idx(lhs))
		r := compile_expr(c, Node_Idx(rhs))
		if c.has_error { return -1 }
		return c_push_expr(c, Plan_Expr{op = u8(Plan_Op.And), a = u32le(l), b = u32le(r)})

	case .Expr_Or:
		l := compile_expr(c, Node_Idx(lhs))
		r := compile_expr(c, Node_Idx(rhs))
		if c.has_error { return -1 }
		return c_push_expr(c, Plan_Expr{op = u8(Plan_Op.Or), a = u32le(l), b = u32le(r)})

	case .Expr_Not:
		inner := compile_expr(c, Node_Idx(lhs))
		if c.has_error { return -1 }
		return c_push_expr(c, Plan_Expr{op = u8(Plan_Op.Not), a = u32le(inner)})

	case .Expr_Exists:
		key := token_text(&c.ast.tokens, Token_Idx(lhs))
		fk := classify_field_kind(key)
		koff, klen := c_pool_raw_str(c, key)
		return c_push_expr(c, Plan_Expr{
			op         = u8(Plan_Op.Exists),
			field_kind = u8(fk),
			a          = u32le(koff),
			b          = u32le(klen),
		})

	case .Expr_Cmp:
		ftok := Token_Idx(c.ast.extra_data[lhs])
		op_tok := Token_Idx(c.ast.extra_data[lhs + 1])
		val_node := Node_Idx(c.ast.extra_data[lhs + 2])

		key := token_text(&c.ast.tokens, ftok)
		fk := classify_field_kind(key)
		koff, klen := c_pool_raw_str(c, key)

		pop: Plan_Op
		#partial switch c.ast.tokens.tokens.tag[op_tok] {
		case .Eq:             pop = .Eq
		case .Neq:            pop = .Neq
		case .Lt:             pop = .Lt
		case .Lte:            pop = .Lte
		case .Gt:             pop = .Gt
		case .Gte:            pop = .Gte
		case .TildeEq:        pop = .Contains
		case .EqTilde:        pop = .Regex
		case .BangTilde:      pop = .Not_Regex
		case .Kw_Starts_With: pop = .Starts_With
		case .Kw_Ends_With:   pop = .Ends_With
		case:
			c_err(c, "unsupported comparison operator")
			return -1
		}

		vtype, lit_off, vok := compile_literal(c, fk, val_node)
		if !vok {
			return -1
		}
		if (pop == .Regex || pop == .Not_Regex || pop == .Starts_With || pop == .Ends_With) && vtype != .String {
			c_err(c, "=~, !~, starts_with, and ends_with require a string literal")
			return -1
		}
		if pop == .Regex || pop == .Not_Regex {
			slen := int(intrinsics.unaligned_load((^u32le)(mem.ptr_offset(raw_data(c.pool), int(lit_off)))))
			pat := string(c.pool[int(lit_off)+4 : int(lit_off)+4+slen])
			rx, rerr := regex.create(pat, {}, c.allocator)
			if rerr != nil {
				c_err(c, "invalid regex pattern")
				return -1
			}
			regex.destroy(rx, c.allocator)
		}

		return c_push_expr(c, Plan_Expr{
			op         = u8(pop),
			field_kind = u8(fk),
			val_type   = u8(vtype),
			a          = u32le(koff),
			b          = u32le(klen),
			c          = u32le(lit_off),
		})

	case .Expr_In:
		key := token_text(&c.ast.tokens, Token_Idx(lhs))
		fk := classify_field_kind(key)
		koff, klen := c_pool_raw_str(c, key)
		val_nodes := ast_extra_slice(c.ast, rhs)

		// Encode 'in [...]' into literal pool as [count: u32le] followed by [val_type: u8][val_payload]...
		lit_start := u32(len(c.pool))
		cbuf: [4]u8
		intrinsics.unaligned_store((^u32le)(raw_data(cbuf[:])), u32le(len(val_nodes)))
		append(&c.pool, ..cbuf[:])

		for vn in val_nodes {
			vt, ok := compile_literal_inline(c, fk, Node_Idx(vn))
			if !ok {
				return -1
			}
			_ = vt
		}

		return c_push_expr(c, Plan_Expr{
			op         = u8(Plan_Op.In),
			field_kind = u8(fk),
			val_type   = u8(Plan_Val_Type.Null),
			a          = u32le(koff),
			b          = u32le(klen),
			c          = u32le(lit_start),
		})

	case:
		c_err(c, "unexpected node in filter expression")
		return -1
	}
}

@(private)
compile_literal :: proc(c: ^Compiler, fk: Field_Kind, val_node: Node_Idx) -> (vt: Plan_Val_Type, off: u32, ok: bool) {
	vtag := c.ast.nodes.tag[val_node]
	vtok := Token_Idx(c.ast.nodes.lhs[val_node])
	txt := token_text(&c.ast.tokens, vtok)

	#partial switch vtag {
	case .Val_Int:
		if fk == .Env_Trace {
			tid: [16]u8
			if parse_hex_bytes(txt, tid[:]) {
				return .Trace16, c_pool_lit_bytes(c, tid[:]), true
			}
			c_err(c, "trace_id must be a 32-character hex value")
			return .Null, 0, false
		}
		if fk == .Env_Span {
			sid: [8]u8
			if parse_hex_bytes(txt, sid[:]) {
				return .Span8, c_pool_lit_bytes(c, sid[:]), true
			}
			c_err(c, "span_id must be a 16-character hex value")
			return .Null, 0, false
		}
		v, pok := strconv.parse_i64(txt)
		if !pok {
			c_err(c, "invalid integer literal")
			return .Null, 0, false
		}
		return .Int64, c_pool_lit_i64(c, v), true

	case .Val_Float:
		v, pok := strconv.parse_f64(txt)
		if !pok {
			c_err(c, "invalid float literal")
			return .Null, 0, false
		}
		return .Float64, c_pool_lit_f64(c, v), true

	case .Val_Bool:
		return .Bool, c_pool_lit_bool(c, txt == "true"), true

	case .Val_Null:
		return .Null, 0, true

	case .Val_String:
		unq := unquote_string(txt, c.allocator)
		// If unquote allocated (contained escapes), clean it up after copying into pool.
		alloced := raw_data(unq) != raw_data(txt[1:])
		defer if alloced { delete(unq, c.allocator) }

		if fk == .Env_Trace {
			tid: [16]u8
			if parse_hex_bytes(unq, tid[:]) {
				return .Trace16, c_pool_lit_bytes(c, tid[:]), true
			}
			c_err(c, "trace_id must be a 32-character hex string")
			return .Null, 0, false
		}
		if fk == .Env_Span {
			sid: [8]u8
			if parse_hex_bytes(unq, sid[:]) {
				return .Span8, c_pool_lit_bytes(c, sid[:]), true
			}
			c_err(c, "span_id must be a 16-character hex string")
			return .Null, 0, false
		}
		if fk == .Env_Kind {
			if kv, kok := parse_kind_enum(unq); kok {
				return .Int64, c_pool_lit_i64(c, kv), true
			}
		}
		if fk == .Env_Sev {
			if sv, sok := parse_severity_enum(unq); sok {
				return .Int64, c_pool_lit_i64(c, sv), true
			}
		}
		return .String, c_pool_lit_str(c, unq), true

	case .Val_Hex:
		if fk == .Env_Trace {
			tid: [16]u8
			if parse_hex_bytes(txt, tid[:]) {
				return .Trace16, c_pool_lit_bytes(c, tid[:]), true
			}
			c_err(c, "invalid 128-bit hex trace_id")
			return .Null, 0, false
		}
		if fk == .Env_Span {
			sid: [8]u8
			if parse_hex_bytes(txt, sid[:]) {
				return .Span8, c_pool_lit_bytes(c, sid[:]), true
			}
			c_err(c, "invalid 64-bit hex span_id")
			return .Null, 0, false
		}
		return .String, c_pool_lit_str(c, txt), true

	case .Val_Ident:
		if fk == .Env_Kind {
			if kv, kok := parse_kind_enum(txt); kok {
				return .Int64, c_pool_lit_i64(c, kv), true
			}
			c_err(c, "unknown event kind (expected log, span, metric, or event)")
			return .Null, 0, false
		}
		if fk == .Env_Sev {
			if sv, sok := parse_severity_enum(txt); sok {
				return .Int64, c_pool_lit_i64(c, sv), true
			}
			c_err(c, "unknown severity (expected trace, debug, info, warn, error, fatal, or integer)")
			return .Null, 0, false
		}
		c_err(c, "bare identifier literal only allowed for kind/sev enums (quote strings)")
		return .Null, 0, false

	case .Val_Duration:
		ns, dok := parse_duration_ns(txt)
		if !dok {
			c_err(c, "invalid duration literal")
			return .Null, 0, false
		}
		return .Int64, c_pool_lit_i64(c, ns), true
	}

	c_err(c, "unsupported literal value")
	return .Null, 0, false
}

// compile_literal_inline appends [val_type: u8][val_bytes] directly to c.pool for 'in [...]' sets.
@(private)
compile_literal_inline :: proc(c: ^Compiler, fk: Field_Kind, val_node: Node_Idx) -> (Plan_Val_Type, bool) {
	type_pos := len(c.pool)
	append(&c.pool, 0) // placeholder for val_type byte
	vt, _, ok := compile_literal(c, fk, val_node)
	if !ok {
		return .Null, false
	}
	c.pool[type_pos] = u8(vt)
	return vt, true
}

@(private)
parse_agg_op :: proc(name: string) -> (Agg_Op, bool) {
	switch name {
	case "count": return .Count, true
	case "sum":   return .Sum, true
	case "min":   return .Min, true
	case "max":   return .Max, true
	case "avg":   return .Avg, true
	case "p50":   return .P50, true
	case "p95":   return .P95, true
	case "p99":   return .P99, true
	case "p999":  return .P999, true
	case "rate":  return .Rate, true
	}
	return .Count, false
}

// compile_dsl_to_plan parses a Kiba Query DSL string into a flat #soa Ast and lowers it
// into canonical KPLN v1 binary bytes.
compile_dsl_to_plan :: proc(
	dsl: string,
	now_ns: i64,
	allocator := context.allocator,
) -> (
	plan_bytes: [dynamic]u8,
	err_msg: string,
	ok: bool,
) {
	ast := parse(dsl, allocator)
	defer ast_destroy(&ast)

	if ast.has_error {
		return nil, ast.err_msg, false
	}

	c := Compiler {
		ast       = &ast,
		now_ns    = now_ns,
		exprs     = make([dynamic]Plan_Expr, 0, 16, allocator),
		groups    = make([dynamic]Plan_Group, 0, 4, allocator),
		aggs      = make([dynamic]Plan_Agg, 0, 4, allocator),
		pool      = make([dynamic]u8, 0, 256, allocator),
		allocator = allocator,
	}
	defer {
		delete(c.exprs)
		delete(c.groups)
		delete(c.aggs)
		delete(c.pool)
	}

	hdr := Plan_Header {
		magic        = KPLN_MAGIC,
		version      = u16le(KPLN_VERSION),
		root_expr    = -1,
		result_mode  = u8(Result_Mode.Count),
		sort_col_idx = -1,
	}

	// 1. Lower leading time window.
	win_node := Node_Idx(ast.nodes.lhs[ast.root])
	if win_node != NODE_NONE {
		#partial switch ast.nodes.tag[win_node] {
		case .Window_All:
			// flags stays 0 (unbounded)
		case .Window_Rel:
			dtok := Token_Idx(ast.nodes.lhs[win_node])
			dur_ns, dok := parse_duration_ns(token_text(&ast.tokens, dtok))
			if !dok || dur_ns <= 0 {
				return nil, "relative window duration must be positive (e.g. @15m)", false
			}
			if now_ns < min(i64)+dur_ns {
				return nil, "relative window start underflows int64", false
			}
			hdr.flags = u16le(PLAN_FLAG_HAS_TIME_RANGE)
			hdr.time_start_ns = i64le(now_ns - dur_ns)
			hdr.time_end_ns = i64le(now_ns)
		case .Window_Range:
			t0 := Token_Idx(ast.nodes.lhs[win_node])
			t1 := Token_Idx(ast.nodes.rhs[win_node])
			s_ns, s_ok := resolve_range_bound(&ast.tokens, t0, now_ns)
			e_ns, e_ok := resolve_range_bound(&ast.tokens, t1, now_ns)
			if !s_ok || !e_ok || s_ns > e_ns {
				return nil, "invalid time window range", false
			}
			hdr.flags = u16le(PLAN_FLAG_HAS_TIME_RANGE)
			hdr.time_start_ns = i64le(s_ns)
			hdr.time_end_ns = i64le(e_ns)
		}
	}

	// 2. Lower pipeline stages left-to-right.
	stage_nodes := ast_extra_slice(&ast, ast.nodes.rhs[ast.root])
	root_expr := i32(-1)
	pending_sort_name := ""
	has_pending_sort := false

	for sn_u32 in stage_nodes {
		sn := Node_Idx(sn_u32)
		stag := ast.nodes.tag[sn]
		slhs := ast.nodes.lhs[sn]
		srhs := ast.nodes.rhs[sn]

		#partial switch stag {
		case .Stage_Filter:
			if Result_Mode(hdr.result_mode) == .Aggregate {
				return nil, "filter stages are not allowed after by(...) / -> aggregations", false
			}
			eidx := compile_expr(&c, Node_Idx(slhs))
			if c.has_error {
				return nil, c.err_msg, false
			}
			if root_expr < 0 {
				root_expr = eidx
			} else {
				combined := c_push_expr(&c, Plan_Expr{op = u8(Plan_Op.And), a = u32le(root_expr), b = u32le(eidx)})
				if c.has_error {
					return nil, c.err_msg, false
				}
				root_expr = combined
			}

		case .Stage_Group:
			hdr.result_mode = u8(Result_Mode.Aggregate)
			grp_nodes := ast_extra_slice(&ast, slhs)
			for gn_u32 in grp_nodes {
				if len(c.groups) >= 255 {
					return nil, "group count exceeds KPLN limit (255)", false
				}
				gn := Node_Idx(gn_u32)
				gtag := ast.nodes.tag[gn]
				gtok := Token_Idx(ast.nodes.lhs[gn])
				gtxt := token_text(&ast.tokens, gtok)

				if gtag == .Group_Bucket {
					bns, bok := parse_duration_ns(gtxt)
					if !bok || bns <= 0 {
						return nil, "time bucket duration must be positive", false
					}
					append(&c.groups, Plan_Group{kind = u8(Group_Kind.Time_Bucket), bucket_ns = i64le(bns)})
				} else {
					fk := classify_field_kind(gtxt)
					gk := Group_Kind.Attr_Str
					if fk == .Env_Kind { gk = .Env_Kind }
					if fk == .Env_Sev  { gk = .Env_Sev }
					koff, klen := c_pool_raw_str(&c, gtxt)
					append(&c.groups, Plan_Group{kind = u8(gk), key_off = u32le(koff), key_len = u32le(klen)})
				}
			}

			agg_nodes := ast_extra_slice(&ast, srhs)
			if len(agg_nodes) == 0 {
				if len(c.aggs) >= 255 {
					return nil, "aggregation count exceeds KPLN limit (255)", false
				}
				// Default count() aggregation when '-> ...' is omitted after by(...).
				aoff, alen := c_pool_raw_str(&c, "count")
				append(&c.aggs, Plan_Agg{op = u8(Agg_Op.Count), alias_off = u32le(aoff), alias_len = u32le(alen), filter_root = -1})
			} else {
				for an_u32 in agg_nodes {
					if len(c.aggs) >= 255 {
						return nil, "aggregation count exceeds KPLN limit (255)", false
					}
					an := Node_Idx(an_u32)
					eidx := ast.nodes.lhs[an]
					fn_tok := Token_Idx(ast.extra_data[eidx])
					arg_node := Node_Idx(ast.extra_data[eidx + 1])
					alias_tok := Token_Idx(ast.extra_data[eidx + 2])

					fn_name := token_text(&ast.tokens, fn_tok)
					aop, aok := parse_agg_op(fn_name)
					if !aok {
						return nil, "unknown aggregation function", false
					}

					col_off, col_len: u32 = 0, 0
					froot := i32(-1)
					default_alias := fn_name

					if aop == .Rate {
						if arg_node == NODE_NONE {
							return nil, "rate(...) requires a predicate expression", false
						}
						froot = compile_expr(&c, arg_node)
						if c.has_error {
							return nil, c.err_msg, false
						}
					} else if aop == .Count {
						if arg_node != NODE_NONE {
							return nil, "count() does not accept an argument", false
						}
					} else {
						if arg_node == NODE_NONE {
							return nil, "aggregation function requires a column name", false
						}
						ctok := Token_Idx(ast.nodes.lhs[arg_node])
						cname := token_text(&ast.tokens, ctok)
						col_off, col_len = c_pool_raw_str(&c, cname)
					}

					alias_str := token_text(&ast.tokens, alias_tok) if alias_tok != 0 else default_alias
					aoff, alen := c_pool_raw_str(&c, alias_str)

					append(&c.aggs, Plan_Agg{
						op          = u8(aop),
						col_off     = u32le(col_off),
						col_len     = u32le(col_len),
						alias_off   = u32le(aoff),
						alias_len   = u32le(alen),
						filter_root = i32le(froot),
					})
				}
			}

		case .Stage_Top:
			lim, lok := strconv.parse_u64(token_text(&ast.tokens, Token_Idx(slhs)))
			if !lok || lim == 0 || lim > u64(max(u32)) {
				return nil, "top(N) requires a positive uint32 limit", false
			}
			hdr.limit = u32le(lim)
			hdr.sort_desc = 1
			if srhs != 0 {
				pending_sort_name = token_text(&ast.tokens, Token_Idx(srhs))
				has_pending_sort = true
			} else {
				has_pending_sort = false
				pending_sort_name = ""
				if len(c.aggs) > 0 {
					hdr.sort_col_idx = 0
				}
			}

		case .Stage_Sort:
			pending_sort_name = token_text(&ast.tokens, Token_Idx(slhs))
			has_pending_sort = true
			hdr.sort_desc = u8(srhs)

		case .Stage_Take:
			lim, lok := strconv.parse_u64(token_text(&ast.tokens, Token_Idx(slhs)))
			if !lok || lim == 0 || lim > u64(max(u32)) {
				return nil, "take(N) requires a positive uint32 limit", false
			}
			hdr.limit = u32le(lim)
			if Result_Mode(hdr.result_mode) == .Count {
				hdr.result_mode = u8(Result_Mode.Rows)
			}
		}
	}

	// Resolve sort column name against aliases or timestamp.
	if has_pending_sort {
		if pending_sort_name == "ts" || pending_sort_name == "timestamp" {
			hdr.sort_col_idx = -2
		} else {
			found_idx := i16(-1)
			for ag, ai in c.aggs {
				astr := string(c.pool[u32(ag.alias_off) : u32(ag.alias_off)+u32(ag.alias_len)])
				if astr == pending_sort_name {
					found_idx = i16(ai)
					break
				}
			}
			if found_idx < 0 {
				return nil, "sort/top column does not match any aggregation alias or 'ts'", false
			}
			hdr.sort_col_idx = i16le(found_idx)
		}
	}

	hdr.expr_count = u16le(len(c.exprs))
	hdr.root_expr = i16le(root_expr)
	hdr.group_count = u8(len(c.groups))
	hdr.agg_count = u8(len(c.aggs))

	// Serialize flat KPLN v1 binary buffer.
	total := size_of(Plan_Header) +
		len(c.exprs)*size_of(Plan_Expr) +
		len(c.groups)*size_of(Plan_Group) +
		len(c.aggs)*size_of(Plan_Agg) +
		len(c.pool)

	plan_bytes = make([dynamic]u8, total, total, allocator)
	pos := 0
	mem.copy(&plan_bytes[pos], &hdr, size_of(Plan_Header))
	pos += size_of(Plan_Header)

	if len(c.exprs) > 0 {
		sz := len(c.exprs) * size_of(Plan_Expr)
		mem.copy(&plan_bytes[pos], raw_data(c.exprs), sz)
		pos += sz
	}
	if len(c.groups) > 0 {
		sz := len(c.groups) * size_of(Plan_Group)
		mem.copy(&plan_bytes[pos], raw_data(c.groups), sz)
		pos += sz
	}
	if len(c.aggs) > 0 {
		sz := len(c.aggs) * size_of(Plan_Agg)
		mem.copy(&plan_bytes[pos], raw_data(c.aggs), sz)
		pos += sz
	}
	if len(c.pool) > 0 {
		mem.copy(&plan_bytes[pos], raw_data(c.pool), len(c.pool))
	}

	return plan_bytes, "", true
}

@(private)
resolve_range_bound :: proc(tl: ^Token_List, tok: Token_Idx, now_ns: i64) -> (ns: i64, ok: bool) {
	txt := token_text(tl, tok)
	if tl.tokens.tag[tok] == .Duration {
		d, dok := parse_duration_ns(txt)
		if !dok { return 0, false }
		// Relative offsets like -2h resolve against now_ns with overflow checks.
		if (d > 0 && now_ns > max(i64)-d) || (d < 0 && now_ns < min(i64)-d) {
			return 0, false
		}
		return now_ns + d, true
	}
	return strconv.parse_i64(txt)
}

// ---------------------------------------------------------------------------
// Pretty-Printer: converts ANY KPLN v1 binary plan back into human DSL text
// ---------------------------------------------------------------------------

plan_format_dsl :: proc(p: ^Plan_View, allocator := context.allocator) -> string {
	b := strings.builder_make(0, 128, allocator)

	if (u16(p.header.flags) & PLAN_FLAG_HAS_TIME_RANGE) != 0 {
		fmt.sbprintf(&b, "@[%d..%d]", i64(p.header.time_start_ns), i64(p.header.time_end_ns))
	} else {
		strings.write_string(&b, "@all")
	}

	if i16(p.header.root_expr) >= 0 {
		strings.write_string(&b, " | ")
		format_expr(&b, p, int(i16(p.header.root_expr)))
	}

	if Result_Mode(p.header.result_mode) == .Aggregate {
		if len(p.groups) > 0 {
			strings.write_string(&b, " | by(")
			for g, gi in p.groups {
				if gi > 0 { strings.write_string(&b, ", ") }
				if Group_Kind(g.kind) == .Time_Bucket {
					fmt.sbprintf(&b, "%dns", i64(g.bucket_ns))
				} else {
					strings.write_string(&b, plan_pool_str(p, u32(g.key_off), u32(g.key_len)))
				}
			}
			strings.write_string(&b, ") -> ")
		} else {
			strings.write_string(&b, " | -> ")
		}

		for ag, ai in p.aggs {
			if ai > 0 { strings.write_string(&b, ", ") }
			op_name := agg_op_name(Agg_Op(ag.op))
			strings.write_string(&b, op_name)
			strings.write_byte(&b, '(')
			if Agg_Op(ag.op) == .Rate && i32(ag.filter_root) >= 0 {
				format_expr(&b, p, int(i32(ag.filter_root)))
			} else if u32(ag.col_len) > 0 {
				strings.write_string(&b, plan_pool_str(p, u32(ag.col_off), u32(ag.col_len)))
			}
			strings.write_byte(&b, ')')
			alias := plan_pool_str(p, u32(ag.alias_off), u32(ag.alias_len))
			if len(alias) > 0 && alias != op_name {
				strings.write_string(&b, " as ")
				strings.write_string(&b, alias)
			}
		}
	}

	if u32(p.header.limit) > 0 {
		if p.header.sort_desc != 0 && Result_Mode(p.header.result_mode) == .Aggregate {
			fmt.sbprintf(&b, " | top(%d", u32(p.header.limit))
			sc := int(i16(p.header.sort_col_idx))
			if sc >= 0 && sc < len(p.aggs) {
				ag := p.aggs[sc]
				fmt.sbprintf(&b, ", %s", plan_pool_str(p, u32(ag.alias_off), u32(ag.alias_len)))
			}
			strings.write_byte(&b, ')')
		} else {
			if i16(p.header.sort_col_idx) == -2 {
				dir := "desc" if p.header.sort_desc != 0 else "asc"
				fmt.sbprintf(&b, " | sort(ts, %s)", dir)
			}
			fmt.sbprintf(&b, " | take(%d)", u32(p.header.limit))
		}
	}

	return strings.to_string(b)
}

@(private)
agg_op_name :: proc(op: Agg_Op) -> string {
	switch op {
	case .Count: return "count"
	case .Sum:   return "sum"
	case .Min:   return "min"
	case .Max:   return "max"
	case .Avg:   return "avg"
	case .P50:   return "p50"
	case .P95:   return "p95"
	case .P99:   return "p99"
	case .P999:  return "p999"
	case .Rate:  return "rate"
	}
	return "count"
}

@(private)
format_expr :: proc(b: ^strings.Builder, p: ^Plan_View, idx: int) {
	e := p.exprs[idx]
	op := Plan_Op(e.op)
	switch op {
	case .And:
		strings.write_byte(b, '(')
		format_expr(b, p, int(u32(e.a)))
		strings.write_string(b, " && ")
		format_expr(b, p, int(u32(e.b)))
		strings.write_byte(b, ')')
	case .Or:
		strings.write_byte(b, '(')
		format_expr(b, p, int(u32(e.a)))
		strings.write_string(b, " || ")
		format_expr(b, p, int(u32(e.b)))
		strings.write_byte(b, ')')
	case .Not:
		strings.write_byte(b, '!')
		format_expr(b, p, int(u32(e.a)))
	case .Exists:
		fmt.sbprintf(b, "exists(%s)", plan_pool_str(p, u32(e.a), u32(e.b)))
	case .In:
		fmt.sbprintf(b, "%s in [...]", plan_pool_str(p, u32(e.a), u32(e.b)))
	case .Eq, .Neq, .Lt, .Lte, .Gt, .Gte, .Contains, .Regex, .Not_Regex, .Starts_With, .Ends_With:
		op_str := "=="
		#partial switch op {
		case .Neq:         op_str = "!="
		case .Lt:          op_str = "<"
		case .Lte:         op_str = "<="
		case .Gt:          op_str = ">"
		case .Gte:         op_str = ">="
		case .Contains:    op_str = "~="
		case .Regex:       op_str = "=~"
		case .Not_Regex:   op_str = "!~"
		case .Starts_With: op_str = "starts_with"
		case .Ends_With:   op_str = "ends_with"
		}
		fmt.sbprintf(b, "%s %s ", plan_pool_str(p, u32(e.a), u32(e.b)), op_str)
		switch Plan_Val_Type(e.val_type) {
		case .Null:    strings.write_string(b, "null")
		case .Bool:    strings.write_string(b, "true" if plan_lit_bool(p, u32(e.c)) else "false")
		case .Int64:   fmt.sbprintf(b, "%d", plan_lit_i64(p, u32(e.c)))
		case .Float64: fmt.sbprintf(b, "%g", plan_lit_f64(p, u32(e.c)))
		case .String:  write_escaped_quoted_str(b, plan_lit_str(p, u32(e.c)))
		case .Trace16:
			strings.write_string(b, "0x")
			tid := plan_lit_trace16(p, u32(e.c))
			for by in tid { fmt.sbprintf(b, "%02x", by) }
		case .Span8:
			strings.write_string(b, "0x")
			sid := plan_lit_span8(p, u32(e.c))
			for by in sid { fmt.sbprintf(b, "%02x", by) }
		}
	}
}
