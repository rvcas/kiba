package kql

import "base:intrinsics"
import "core:fmt"
import "core:math/bits"
import "core:mem"
import "core:slice"
import "core:strings"
import "../batch"
import "../shard"
import "../storage"

MAX_GRANULE_WORDS :: int(storage.DEFAULT_GRANULE_ROWS) / 64 // 128 u64 words = 8,192 bits (1 KiB in L1)

// Agg_Result_Row is one output row of an Aggregate query (e.g. by(region, 1m) -> count(), p99(...)).
Agg_Result_Row :: struct {
	group_keys: []string,
	values:     []f64,
	row_count:  u64,
}

// Event_Result_Row is one output row of a Rows query (e.g. trace == ... | sort(ts) | take(100)).
Event_Result_Row :: struct {
	env:        batch.Event_Envelope,
	attrs_text: string,
}

// Query_Result owns all materialized outputs of executing a KPLN v1 binary plan against a Shard.
Query_Result :: struct {
	mode:          Result_Mode,
	stats:         shard.Shard_Scan_Stats,
	matched_rows:  u64,

	group_headers: []string,
	agg_headers:   []string,
	agg_rows:      []Agg_Result_Row,
	event_rows:    []Event_Result_Row,

	allocator:     mem.Allocator,
}

query_result_destroy :: proc(res: ^Query_Result) {
	a := res.allocator
	for h in res.group_headers { delete(h, a) }
	delete(res.group_headers, a)
	for h in res.agg_headers { delete(h, a) }
	delete(res.agg_headers, a)
	for row in res.agg_rows {
		for k in row.group_keys { delete(k, a) }
		delete(row.group_keys, a)
		delete(row.values, a)
	}
	delete(res.agg_rows, a)
	for row in res.event_rows {
		delete(row.attrs_text, a)
	}
	delete(res.event_rows, a)
	res^ = {}
}

// query_result_format_table renders a Query_Result as a clean aligned text table for CLI output.
query_result_format_table :: proc(res: ^Query_Result, allocator := context.allocator) -> string {
	b := strings.builder_make(0, 512, allocator)
	switch res.mode {
	case .Count:
		fmt.sbprintfln(
			&b,
			"matched_rows: %d  (segs=%d/%d scanned, granules=%d/%d scanned, memtable=%d)",
			res.matched_rows,
			res.stats.segments_scanned,
			res.stats.segments_total,
			res.stats.granules_scanned,
			res.stats.granules_total,
			res.stats.memtable_rows_scanned,
		)
	case .Aggregate:
		for h, i in res.group_headers {
			if i > 0 { strings.write_string(&b, "\t") }
			strings.write_string(&b, h)
		}
		for h, i in res.agg_headers {
			if len(res.group_headers) > 0 || i > 0 { strings.write_string(&b, "\t") }
			strings.write_string(&b, h)
		}
		strings.write_byte(&b, '\n')
		for row in res.agg_rows {
			for k, i in row.group_keys {
				if i > 0 { strings.write_string(&b, "\t") }
				strings.write_string(&b, k)
			}
			for v, i in row.values {
				if len(row.group_keys) > 0 || i > 0 { strings.write_string(&b, "\t") }
				fmt.sbprintf(&b, "%.2f", v)
			}
			strings.write_byte(&b, '\n')
		}
	case .Rows:
		strings.write_string(&b, "ts_ns\tkind\tsev\tattrs\n")
		for row in res.event_rows {
			fmt.sbprintfln(
				&b,
				"%d\t%s\t%d\t%s",
				row.env.timestamp_ns,
				kind_name(row.env.kind),
				row.env.severity,
				row.attrs_text,
			)
		}
	}
	return strings.to_string(b)
}

@(private)
kind_name :: proc(k: batch.Event_Kind) -> string {
	switch k {
	case .Unknown: return "unknown"
	case .Log:     return "log"
	case .Span:    return "span"
	case .Metric:  return "metric"
	case .Event:   return "event"
	}
	return "unknown"
}

@(private)
clone_str :: proc(s: string, allocator: mem.Allocator) -> string {
	if len(s) == 0 {
		return ""
	}
	buf := make([]u8, len(s), allocator)
	copy(buf, s)
	return string(buf)
}

// ---------------------------------------------------------------------------
// Streaming Aggregation State (supports count, sum, min, max, avg, p50..p999, rate)
// ---------------------------------------------------------------------------

@(private)
Agg_Slot :: struct {
	count:      u64,
	sum:        f64,
	min_v:      f64,
	max_v:      f64,
	rate_hits:  u64,
	has_val:    bool,
	sketch:     ^Log_Sketch, // allocated only for P50/P95/P99/P999 slots
}

@(private)
Group_State :: struct {
	composite_key: string,     // owned string used for Flat_Str_Map lookup
	key_parts:     []string,   // owned per-group-column string representations
	row_count:     u64,
	slots:         []Agg_Slot,
}

@(private)
Agg_Table :: struct {
	key_map:   storage.Flat_Str_Map,
	groups:    [dynamic]Group_State,
	aggs:      []Plan_Agg,
	allocator: mem.Allocator,
}

@(private)
agg_table_init :: proc(aggs: []Plan_Agg, allocator: mem.Allocator) -> Agg_Table {
	return Agg_Table {
		key_map   = storage.flat_str_map_init(64, allocator),
		groups    = make([dynamic]Group_State, 0, 32, allocator),
		aggs      = aggs,
		allocator = allocator,
	}
}

@(private)
agg_table_destroy :: proc(t: ^Agg_Table) {
	storage.flat_str_map_destroy(&t.key_map)
	for g in t.groups {
		delete(g.composite_key, t.allocator)
		for p in g.key_parts { delete(p, t.allocator) }
		delete(g.key_parts, t.allocator)
		for sl in g.slots {
			if sl.sketch != nil {
				free(sl.sketch, t.allocator)
			}
		}
		delete(g.slots, t.allocator)
	}
	delete(t.groups)
}

@(private)
agg_needs_sketch :: #force_inline proc(op: Agg_Op) -> bool {
	return op == .P50 || op == .P95 || op == .P99 || op == .P999
}

@(private)
agg_table_get_or_create :: proc(t: ^Agg_Table, composite: string, parts: []string) -> ^Group_State {
	if idx, ok := storage.flat_str_map_get(&t.key_map, composite); ok {
		return &t.groups[idx]
	}

	owned_comp := clone_str(composite, t.allocator)
	owned_parts := make([]string, len(parts), t.allocator)
	for p, i in parts {
		owned_parts[i] = clone_str(p, t.allocator)
	}

	slots := make([]Agg_Slot, len(t.aggs), t.allocator)
	for ag, ai in t.aggs {
		if agg_needs_sketch(Agg_Op(ag.op)) {
			sk := new(Log_Sketch, t.allocator)
			sk^ = sketch_init()
			slots[ai].sketch = sk
		}
	}

	new_idx := u32(len(t.groups))
	append(&t.groups, Group_State{
		composite_key = owned_comp,
		key_parts     = owned_parts,
		slots         = slots,
	})
	_, _ = storage.flat_str_map_get_or_insert(&t.key_map, owned_comp, new_idx)
	return &t.groups[new_idx]
}

@(private)
agg_slot_add_num :: #force_inline proc(slot: ^Agg_Slot, op: Agg_Op, val: f64) {
	slot.count += 1
	#partial switch op {
	case .Sum, .Avg:
		slot.sum += val
	case .Min:
		if !slot.has_val || val < slot.min_v {
			slot.min_v = val
			slot.has_val = true
		}
	case .Max:
		if !slot.has_val || val > slot.max_v {
			slot.max_v = val
			slot.has_val = true
		}
	case .P50, .P95, .P99, .P999:
		sketch_add(slot.sketch, val)
	}
}

@(private)
agg_slot_finalize :: proc(slot: ^Agg_Slot, op: Agg_Op, group_rows: u64) -> f64 {
	switch op {
	case .Count: return f64(group_rows)
	case .Sum:   return slot.sum
	case .Min:   return slot.min_v if slot.has_val else 0
	case .Max:   return slot.max_v if slot.has_val else 0
	case .Avg:   return slot.sum / f64(slot.count) if slot.count > 0 else 0
	case .P50:   return sketch_quantile(slot.sketch, 0.50)
	case .P95:   return sketch_quantile(slot.sketch, 0.95)
	case .P99:   return sketch_quantile(slot.sketch, 0.99)
	case .P999:  return sketch_quantile(slot.sketch, 0.999)
	case .Rate:  return (f64(slot.rate_hits) * 100.0) / f64(group_rows) if group_rows > 0 else 0
	}
	return 0
}

// ---------------------------------------------------------------------------
// Segment Binding & Granule Bitmask Evaluation Engine
// ---------------------------------------------------------------------------

@(private)
Bound_Expr :: struct {
	col_idx:          int, // -1 if envelope or not promoted (sparse fallback)
	col_type:         batch.Attr_Type,
	str_dict_id:      u32,
	str_dict_missing: bool, // true if promoted String == literal not in dictionary -> always false!
	str_dict_hash:    u64,
	trace_hash:       u64,
}

@(private)
Granule_Cache :: struct {
	gran_idx:    int,
	r0:          int,
	rc:          int,
	words:       int,
	ts_decoded:  bool,
	ts_buf:      []i64,
	col_decoded: []bool,
	col_i64:     [][]i64,
	col_str:     [][]u32,
	u64_tmp:     []u64,
}

@(private)
granule_cache_init :: proc(r: ^storage.Segment_Reader, allocator: mem.Allocator) -> Granule_Cache {
	gr := int(r.header.granule_rows)
	pc := len(r.col_descs)
	gc := Granule_Cache {
		ts_buf      = make([]i64, gr, allocator),
		col_decoded = make([]bool, pc, allocator),
		col_i64     = make([][]i64, pc, allocator),
		col_str     = make([][]u32, pc, allocator),
		u64_tmp     = make([]u64, gr, allocator),
	}
	return gc
}

@(private)
granule_cache_destroy :: proc(gc: ^Granule_Cache, allocator: mem.Allocator) {
	delete(gc.ts_buf, allocator)
	delete(gc.col_decoded, allocator)
	for s in gc.col_i64 { delete(s, allocator) }
	delete(gc.col_i64, allocator)
	for s in gc.col_str { delete(s, allocator) }
	delete(gc.col_str, allocator)
	delete(gc.u64_tmp, allocator)
}

@(private)
granule_cache_reset :: proc(gc: ^Granule_Cache, gran_idx, r0, rc: int) {
	gc.gran_idx = gran_idx
	gc.r0 = r0
	gc.rc = rc
	gc.words = storage.bitset_words(rc)
	gc.ts_decoded = false
	for i := 0; i < len(gc.col_decoded); i += 1 {
		gc.col_decoded[i] = false
	}
}

@(private)
gc_ensure_ts :: proc(gc: ^Granule_Cache, r: ^storage.Segment_Reader) -> []i64 {
	if !gc.ts_decoded {
		gm := r.granules[gc.gran_idx]
		blk := r.raw[gm.ts_block_offset : gm.ts_block_offset+u64(gm.ts_block_len)]
		_ = storage.ts_granule_decode(blk, gc.ts_buf[:gc.rc], gc.u64_tmp[:gc.rc])
		gc.ts_decoded = true
	}
	return gc.ts_buf[:gc.rc]
}

@(private)
gc_ensure_i64 :: proc(gc: ^Granule_Cache, r: ^storage.Segment_Reader, col_idx: int, allocator: mem.Allocator) -> []i64 {
	if !gc.col_decoded[col_idx] {
		if len(gc.col_i64[col_idx]) == 0 {
			gc.col_i64[col_idx] = make([]i64, int(r.header.granule_rows), allocator)
		}
		blocks, _ := storage.segment_col_i64_blocks(r, col_idx)
		bref := blocks[gc.gran_idx]
		blk := r.raw[bref.offset : bref.offset+u64(bref.len)]
		_ = storage.for_i64_granule_decode(blk, gc.col_i64[col_idx][:gc.rc], gc.u64_tmp[:gc.rc])
		gc.col_decoded[col_idx] = true
	}
	return gc.col_i64[col_idx][:gc.rc]
}

@(private)
gc_ensure_str :: proc(gc: ^Granule_Cache, r: ^storage.Segment_Reader, col_idx: int, allocator: mem.Allocator) -> []u32 {
	if !gc.col_decoded[col_idx] {
		if len(gc.col_str[col_idx]) == 0 {
			gc.col_str[col_idx] = make([]u32, int(r.header.granule_rows), allocator)
		}
		blocks, _ := storage.segment_col_str_blocks(r, col_idx)
		bref := blocks[gc.gran_idx]
		blk := r.raw[bref.offset : bref.offset+u64(bref.len)]
		storage.bitpack_u32_decode(blk, r.col_descs[col_idx].dict_bit_width, gc.col_str[col_idx][:gc.rc])
		gc.col_decoded[col_idx] = true
	}
	return gc.col_str[col_idx][:gc.rc]
}

@(private)
bind_exprs_for_segment :: proc(p: ^Plan_View, r: ^storage.Segment_Reader, bound: []Bound_Expr) {
	for e, idx in p.exprs {
		be := Bound_Expr{col_idx = -1}
		op := Plan_Op(e.op)
		fk := Field_Kind(e.field_kind)

		if op != .And && op != .Or && op != .Not {
			if fk == .Attr {
				key := plan_pool_str(p, u32(e.a), u32(e.b))
				if ci, ok := storage.segment_find_col(r, key); ok {
					be.col_idx = ci
					be.col_type = batch.Attr_Type(r.col_descs[ci].attr_type)
					if be.col_type == .String && op == .Eq && Plan_Val_Type(e.val_type) == .String {
						target := plan_lit_str(p, u32(e.c))
						if did, dok := storage.segment_col_str_dict_lookup(r, ci, target); dok {
							be.str_dict_id = did
							be.str_dict_hash = storage.hash64_mix(u64(did))
						} else {
							be.str_dict_missing = true
						}
					}
				}
			} else if fk == .Env_Trace && op == .Eq && Plan_Val_Type(e.val_type) == .Trace16 {
				tid := plan_lit_trace16(p, u32(e.c))
				words := transmute([2]u64)tid
				be.trace_hash = storage.hash64_mix(words[0] ~ storage.hash64_mix(words[1] + 0x9e3779b97f4a7c15))
			}
		}
		bound[idx] = be
	}
}

// can_prune_segment checks whether top-level AND conjuncts prove zero rows in segment r can match.
@(private)
can_prune_segment :: proc(p: ^Plan_View, bound: []Bound_Expr, expr_idx: int) -> bool {
	if expr_idx < 0 {
		return false
	}
	e := p.exprs[expr_idx]
	op := Plan_Op(e.op)
	if op == .And {
		return can_prune_segment(p, bound, int(u32(e.a))) || can_prune_segment(p, bound, int(u32(e.b)))
	}
	if op == .Eq && bound[expr_idx].str_dict_missing {
		return true
	}
	return false
}

// can_prune_granule checks top-level AND conjuncts against granule metadata, zone maps, and bloom filters.
@(private)
can_prune_granule :: proc(
	p: ^Plan_View,
	r: ^storage.Segment_Reader,
	bound: []Bound_Expr,
	gran_idx: int,
	expr_idx: int,
) -> bool {
	if expr_idx < 0 {
		return false
	}
	e := p.exprs[expr_idx]
	op := Plan_Op(e.op)
	if op == .And {
		return can_prune_granule(p, r, bound, gran_idx, int(u32(e.a))) ||
			can_prune_granule(p, r, bound, gran_idx, int(u32(e.b)))
	}

	gm := r.granules[gran_idx]
	fk := Field_Kind(e.field_kind)
	be := bound[expr_idx]

	switch fk {
	case .Env_Kind:
		if op == .Eq && Plan_Val_Type(e.val_type) == .Int64 {
			k := u8(plan_lit_i64(p, u32(e.c)))
			if (gm.kind_mask & (u32(1) << (k & 31))) == 0 {
				return true
			}
		}
	case .Env_Sev:
		if Plan_Val_Type(e.val_type) == .Int64 {
			v := plan_lit_i64(p, u32(e.c))
			#partial switch op {
			case .Eq:  if i64(gm.max_severity) < v || i64(gm.min_severity) > v { return true }
			case .Gt:  if i64(gm.max_severity) <= v { return true }
			case .Gte: if i64(gm.max_severity) < v  { return true }
			case .Lt:  if i64(gm.min_severity) >= v { return true }
			case .Lte: if i64(gm.min_severity) > v  { return true }
			}
		}
	case .Env_Trace:
		if op == .Eq && Plan_Val_Type(e.val_type) == .Trace16 {
			if gm.has_traces == 0 {
				return true
			}
			tb := storage.segment_granule_trace_bloom(r, gran_idx)
			if len(tb) > 0 && !storage.bloom_may_contain(tb, be.trace_hash) {
				return true
			}
		}
	case .Env_Ts:
		if Plan_Val_Type(e.val_type) == .Int64 {
			v := plan_lit_i64(p, u32(e.c))
			#partial switch op {
			case .Eq:  if gm.max_ts_ns < v || gm.min_ts_ns > v { return true }
			case .Gt:  if gm.max_ts_ns <= v { return true }
			case .Gte: if gm.max_ts_ns < v  { return true }
			case .Lt:  if gm.min_ts_ns >= v { return true }
			case .Lte: if gm.min_ts_ns > v  { return true }
			}
		}
	case .Env_Span, .Env_Shard:
		// no granule index yet
	case .Attr:
		if be.col_idx >= 0 {
			switch be.col_type {
			case .String:
				if op == .Eq {
					if be.str_dict_missing { return true }
					blooms, ok := storage.segment_col_str_blooms(r, be.col_idx)
					bpg := int(r.col_descs[be.col_idx].bloom_blocks_per_gran)
					if ok && bpg > 0 {
						gb := blooms[gran_idx*bpg : (gran_idx+1)*bpg]
						if !storage.bloom_may_contain(gb, be.str_dict_hash) {
							return true
						}
					}
				}
			case .Int64:
				zones, ok := storage.segment_col_i64_zones(r, be.col_idx)
				if ok {
					zm := zones[gran_idx]
					if op == .Exists && zm.has_vals == 0 {
						return true
					}
					if zm.has_vals == 0 {
						if op == .Eq || op == .Gt || op == .Gte || op == .Lt || op == .Lte {
							return true
						}
					} else if Plan_Val_Type(e.val_type) == .Int64 {
						v := plan_lit_i64(p, u32(e.c))
						#partial switch op {
						case .Eq:  if zm.max_val < v || zm.min_val > v { return true }
						case .Gt:  if zm.max_val <= v { return true }
						case .Gte: if zm.max_val < v  { return true }
						case .Lt:  if zm.min_val >= v { return true }
						case .Lte: if zm.min_val > v  { return true }
						}
					}
				}
			case .Float64:
				zones, ok := storage.segment_col_f64_zones(r, be.col_idx)
				if ok {
					zm := zones[gran_idx]
					if zm.has_vals == 0 && (op == .Exists || op == .Eq || op == .Gt || op == .Gte || op == .Lt || op == .Lte) {
						return true
					}
					if zm.has_vals != 0 && (Plan_Val_Type(e.val_type) == .Float64 || Plan_Val_Type(e.val_type) == .Int64) {
						v := plan_lit_f64(p, u32(e.c)) if Plan_Val_Type(e.val_type) == .Float64 else f64(plan_lit_i64(p, u32(e.c)))
						#partial switch op {
						case .Eq:  if zm.max_val < v || zm.min_val > v { return true }
						case .Gt:  if zm.max_val <= v { return true }
						case .Gte: if zm.max_val < v  { return true }
						case .Lt:  if zm.min_val >= v { return true }
						case .Lte: if zm.min_val > v  { return true }
						}
					}
				}
			case .Bool, .Null:
			}
		}
	}

	return false
}

@(private)
mask_set_all :: #force_inline proc(mask: []u64, rc: int) {
	full := rc >> 6
	for w := 0; w < full; w += 1 {
		mask[w] = max(u64)
	}
	rem := rc & 63
	if rem > 0 {
		mask[full] = (u64(1) << uint(rem)) - 1
	}
}

@(private)
mask_clear :: #force_inline proc(mask: []u64) {
	for i := 0; i < len(mask); i += 1 {
		mask[i] = 0
	}
}

@(private)
mask_popcount :: #force_inline proc(mask: []u64) -> u64 {
	total: u64 = 0
	for w in mask {
		total += u64(bits.count_ones(w))
	}
	return total
}

@(private)
cmp_i64 :: #force_inline proc(op: Plan_Op, a, b: i64) -> bool {
	#partial switch op {
	case .Eq:  return a == b
	case .Neq: return a != b
	case .Lt:  return a < b
	case .Lte: return a <= b
	case .Gt:  return a > b
	case .Gte: return a >= b
	}
	return false
}

@(private)
cmp_f64 :: #force_inline proc(op: Plan_Op, a, b: f64) -> bool {
	#partial switch op {
	case .Eq:  return a == b
	case .Neq: return a != b
	case .Lt:  return a < b
	case .Lte: return a <= b
	case .Gt:  return a > b
	case .Gte: return a >= b
	}
	return false
}

@(private)
cmp_str :: #force_inline proc(op: Plan_Op, a, b: string) -> bool {
	#partial switch op {
	case .Eq:       return a == b
	case .Neq:      return a != b
	case .Contains: return strings.contains(a, b)
	}
	return false
}

@(private)
match_in_list_str :: proc(p: ^Plan_View, lit_off: u32, candidate: string) -> bool {
	pos := int(lit_off)
	count := int(intrinsics.unaligned_load((^u32le)(mem.ptr_offset(raw_data(p.pool), pos))))
	pos += 4
	for _ in 0 ..< count {
		vt := Plan_Val_Type(p.pool[pos])
		pos += 1
		switch vt {
		case .String:
			slen := int(intrinsics.unaligned_load((^u32le)(mem.ptr_offset(raw_data(p.pool), pos))))
			pos += 4
			if string(p.pool[pos : pos+slen]) == candidate {
				return true
			}
			pos += slen
		case .Int64, .Float64, .Span8: pos += 8
		case .Trace16:                 pos += 16
		case .Bool:                    pos += 1
		case .Null:
		}
	}
	return false
}

@(private)
match_in_list_i64 :: proc(p: ^Plan_View, lit_off: u32, candidate: i64) -> bool {
	pos := int(lit_off)
	count := int(intrinsics.unaligned_load((^u32le)(mem.ptr_offset(raw_data(p.pool), pos))))
	pos += 4
	for _ in 0 ..< count {
		vt := Plan_Val_Type(p.pool[pos])
		pos += 1
		switch vt {
		case .Int64:
			v := i64(intrinsics.unaligned_load((^i64le)(mem.ptr_offset(raw_data(p.pool), pos))))
			if v == candidate { return true }
			pos += 8
		case .Float64, .Span8: pos += 8
		case .Trace16:         pos += 16
		case .Bool:            pos += 1
		case .String:
			slen := int(intrinsics.unaligned_load((^u32le)(mem.ptr_offset(raw_data(p.pool), pos))))
			pos += 4 + slen
		case .Null:
		}
	}
	return false
}

@(private)
eval_kv_expr_on_row :: proc(p: ^Plan_View, e: Plan_Expr, raw_kv: []u8) -> bool {
	if len(raw_kv) == 0 {
		return false
	}
	op := Plan_Op(e.op)
	key := plan_pool_str(p, u32(e.a), u32(e.b))

	it := batch.payload_iter_init(raw_kv)
	for f in batch.payload_iter_next(&it) {
		if f.key != key {
			continue
		}
		if op == .Exists {
			return f.value.type != .Null
		}
		if op == .In {
			#partial switch f.value.type {
			case .String: return match_in_list_str(p, u32(e.c), f.value.str_val)
			case .Int64:  return match_in_list_i64(p, u32(e.c), f.value.int_val)
			}
			return false
		}
		switch f.value.type {
		case .String:
			if Plan_Val_Type(e.val_type) == .String {
				return cmp_str(op, f.value.str_val, plan_lit_str(p, u32(e.c)))
			}
		case .Int64:
			if Plan_Val_Type(e.val_type) == .Int64 {
				return cmp_i64(op, f.value.int_val, plan_lit_i64(p, u32(e.c)))
			}
			if Plan_Val_Type(e.val_type) == .Float64 {
				return cmp_f64(op, f64(f.value.int_val), plan_lit_f64(p, u32(e.c)))
			}
		case .Float64:
			if Plan_Val_Type(e.val_type) == .Float64 {
				return cmp_f64(op, f.value.float_val, plan_lit_f64(p, u32(e.c)))
			}
			if Plan_Val_Type(e.val_type) == .Int64 {
				return cmp_f64(op, f.value.float_val, f64(plan_lit_i64(p, u32(e.c))))
			}
		case .Bool:
			if Plan_Val_Type(e.val_type) == .Bool {
				b := plan_lit_bool(p, u32(e.c))
				return (f.value.bool_val == b) if op == .Eq else (f.value.bool_val != b)
			}
		case .Null:
			return op == .Eq && Plan_Val_Type(e.val_type) == .Null
		}
		return false
	}
	return false
}

// eval_expr_mask evaluates a KPLN predicate tree over all rows [0, rc) of a granule into out_mask (L1 1 KiB bitset).
@(private)
eval_expr_mask :: proc(
	p: ^Plan_View,
	r: ^storage.Segment_Reader,
	bound: []Bound_Expr,
	gc: ^Granule_Cache,
	expr_idx: int,
	out_mask: []u64,
	allocator: mem.Allocator,
) {
	e := p.exprs[expr_idx]
	op := Plan_Op(e.op)
	w_n := gc.words
	rc := gc.rc
	r0 := gc.r0

	switch op {
	case .And:
		eval_expr_mask(p, r, bound, gc, int(u32(e.a)), out_mask, allocator)
		// Short-circuit if left side produced zero matching bits!
		any := u64(0)
		for w := 0; w < w_n; w += 1 { any |= out_mask[w] }
		if any == 0 { return }

		rhs_buf: [MAX_GRANULE_WORDS]u64
		rhs_mask := rhs_buf[:w_n]
		eval_expr_mask(p, r, bound, gc, int(u32(e.b)), rhs_mask, allocator)
		for w := 0; w < w_n; w += 1 {
			out_mask[w] &= rhs_mask[w]
		}
		return

	case .Or:
		eval_expr_mask(p, r, bound, gc, int(u32(e.a)), out_mask, allocator)
		rhs_buf: [MAX_GRANULE_WORDS]u64
		rhs_mask := rhs_buf[:w_n]
		eval_expr_mask(p, r, bound, gc, int(u32(e.b)), rhs_mask, allocator)
		for w := 0; w < w_n; w += 1 {
			out_mask[w] |= rhs_mask[w]
		}
		return

	case .Not:
		eval_expr_mask(p, r, bound, gc, int(u32(e.a)), out_mask, allocator)
		for w := 0; w < w_n; w += 1 {
			out_mask[w] = ~out_mask[w]
		}
		rem := rc & 63
		if rem > 0 {
			out_mask[w_n-1] &= (u64(1) << uint(rem)) - 1
		}
		return

	case .Eq, .Neq, .Lt, .Lte, .Gt, .Gte, .Contains, .Exists, .In:
		mask_clear(out_mask)
		fk := Field_Kind(e.field_kind)
		be := bound[expr_idx]

		switch fk {
		case .Env_Ts:
			if op == .Exists { mask_set_all(out_mask, rc); return }
			ts := gc_ensure_ts(gc, r)
			if op == .In {
				for i := 0; i < rc; i += 1 {
					if match_in_list_i64(p, u32(e.c), ts[i]) { storage.bitset_set(out_mask, i) }
				}
			} else if Plan_Val_Type(e.val_type) == .Int64 {
				v := plan_lit_i64(p, u32(e.c))
				for i := 0; i < rc; i += 1 {
					if cmp_i64(op, ts[i], v) { storage.bitset_set(out_mask, i) }
				}
			}

		case .Env_Kind:
			if op == .Exists { mask_set_all(out_mask, rc); return }
			kinds := r.kinds[r0 : r0+rc]
			if op == .In {
				for i := 0; i < rc; i += 1 {
					if match_in_list_i64(p, u32(e.c), i64(kinds[i])) { storage.bitset_set(out_mask, i) }
				}
			} else if Plan_Val_Type(e.val_type) == .Int64 {
				v := plan_lit_i64(p, u32(e.c))
				for i := 0; i < rc; i += 1 {
					if cmp_i64(op, i64(kinds[i]), v) { storage.bitset_set(out_mask, i) }
				}
			}

		case .Env_Sev:
			if op == .Exists { mask_set_all(out_mask, rc); return }
			sevs := r.severities[r0 : r0+rc]
			if op == .In {
				for i := 0; i < rc; i += 1 {
					if match_in_list_i64(p, u32(e.c), i64(sevs[i])) { storage.bitset_set(out_mask, i) }
				}
			} else if Plan_Val_Type(e.val_type) == .Int64 {
				v := plan_lit_i64(p, u32(e.c))
				for i := 0; i < rc; i += 1 {
					if cmp_i64(op, i64(sevs[i]), v) { storage.bitset_set(out_mask, i) }
				}
			}

		case .Env_Trace:
			traces := r.trace_ids[r0 : r0+rc]
			if op == .Exists {
				for i := 0; i < rc; i += 1 {
					tw := transmute([2]u64)traces[i]
					if (tw[0] | tw[1]) != 0 { storage.bitset_set(out_mask, i) }
				}
			} else if Plan_Val_Type(e.val_type) == .Trace16 {
				target := plan_lit_trace16(p, u32(e.c))
				if op == .Eq {
					for i := 0; i < rc; i += 1 {
						if traces[i] == target { storage.bitset_set(out_mask, i) }
					}
				} else if op == .Neq {
					for i := 0; i < rc; i += 1 {
						if traces[i] != target { storage.bitset_set(out_mask, i) }
					}
				}
			}

		case .Env_Span:
			spans := r.span_ids[r0 : r0+rc]
			if op == .Exists {
				for i := 0; i < rc; i += 1 {
					if transmute(u64)spans[i] != 0 { storage.bitset_set(out_mask, i) }
				}
			} else if Plan_Val_Type(e.val_type) == .Span8 {
				target := plan_lit_span8(p, u32(e.c))
				if op == .Eq {
					for i := 0; i < rc; i += 1 {
						if spans[i] == target { storage.bitset_set(out_mask, i) }
					}
				} else if op == .Neq {
					for i := 0; i < rc; i += 1 {
						if spans[i] != target { storage.bitset_set(out_mask, i) }
					}
				}
			}

		case .Env_Shard:
			if op == .Exists { mask_set_all(out_mask, rc); return }
			shards := r.shard_keys[r0 : r0+rc]
			if Plan_Val_Type(e.val_type) == .Int64 {
				v := plan_lit_i64(p, u32(e.c))
				for i := 0; i < rc; i += 1 {
					if cmp_i64(op, i64(shards[i]), v) { storage.bitset_set(out_mask, i) }
				}
			}

		case .Attr:
			if be.col_idx >= 0 {
				pres, _ := storage.segment_col_presence(r, be.col_idx)
				if op == .Exists {
					if (r0 & 63) == 0 {
						w0 := r0 >> 6
						for w := 0; w < w_n; w += 1 { out_mask[w] = pres[w0 + w] }
						rem := rc & 63
						if rem > 0 { out_mask[w_n-1] &= (u64(1) << uint(rem)) - 1 }
					} else {
						for i := 0; i < rc; i += 1 {
							if storage.bitset_get(pres, r0+i) { storage.bitset_set(out_mask, i) }
						}
					}
					return
				}

				all_pres := storage.bitset_all_set(pres, r0, rc)
				switch be.col_type {
				case .String:
					dict_ids := gc_ensure_str(gc, r, be.col_idx, allocator)
					if op == .Eq && Plan_Val_Type(e.val_type) == .String {
						if be.str_dict_missing { return }
						tid := be.str_dict_id
						if all_pres {
							for i := 0; i < rc; i += 1 {
								if dict_ids[i] == tid { storage.bitset_set(out_mask, i) }
							}
						} else {
							for i := 0; i < rc; i += 1 {
								if dict_ids[i] == tid && storage.bitset_get(pres, r0+i) { storage.bitset_set(out_mask, i) }
							}
						}
					} else {
						// Precompute matching dict IDs once per granule (O(dict_count) instead of O(rc) string compares!).
						offs, bytes, _ := storage.segment_col_str_dict(r, be.col_idx)
						dc := len(offs) - 1
						dict_match := make([]bool, dc, allocator)
						defer delete(dict_match, allocator)

						if op == .In {
							for d := 0; d < dc; d += 1 {
								dict_match[d] = match_in_list_str(p, u32(e.c), storage.segment_col_str_dict_value(offs, bytes, u32(d)))
							}
						} else if Plan_Val_Type(e.val_type) == .String {
							target := plan_lit_str(p, u32(e.c))
							for d := 0; d < dc; d += 1 {
								dict_match[d] = cmp_str(op, storage.segment_col_str_dict_value(offs, bytes, u32(d)), target)
							}
						}

						if all_pres {
							for i := 0; i < rc; i += 1 {
								if dict_match[dict_ids[i]] { storage.bitset_set(out_mask, i) }
							}
						} else {
							for i := 0; i < rc; i += 1 {
								if dict_match[dict_ids[i]] && storage.bitset_get(pres, r0+i) { storage.bitset_set(out_mask, i) }
							}
						}
					}

				case .Int64:
					vals := gc_ensure_i64(gc, r, be.col_idx, allocator)
					if op == .In {
						for i := 0; i < rc; i += 1 {
							if (all_pres || storage.bitset_get(pres, r0+i)) && match_in_list_i64(p, u32(e.c), vals[i]) {
								storage.bitset_set(out_mask, i)
							}
						}
					} else if Plan_Val_Type(e.val_type) == .Int64 {
						v := plan_lit_i64(p, u32(e.c))
						if all_pres {
							for i := 0; i < rc; i += 1 {
								if cmp_i64(op, vals[i], v) { storage.bitset_set(out_mask, i) }
							}
						} else {
							for i := 0; i < rc; i += 1 {
								if cmp_i64(op, vals[i], v) && storage.bitset_get(pres, r0+i) { storage.bitset_set(out_mask, i) }
							}
						}
					} else if Plan_Val_Type(e.val_type) == .Float64 {
						v := plan_lit_f64(p, u32(e.c))
						for i := 0; i < rc; i += 1 {
							if (all_pres || storage.bitset_get(pres, r0+i)) && cmp_f64(op, f64(vals[i]), v) {
								storage.bitset_set(out_mask, i)
							}
						}
					}

				case .Float64:
					vals, _ := storage.segment_col_f64_values(r, be.col_idx)
					gvals := vals[r0 : r0+rc]
					if Plan_Val_Type(e.val_type) == .Float64 || Plan_Val_Type(e.val_type) == .Int64 {
						v := plan_lit_f64(p, u32(e.c)) if Plan_Val_Type(e.val_type) == .Float64 else f64(plan_lit_i64(p, u32(e.c)))
						for i := 0; i < rc; i += 1 {
							if (all_pres || storage.bitset_get(pres, r0+i)) && cmp_f64(op, gvals[i], v) {
								storage.bitset_set(out_mask, i)
							}
						}
					}

				case .Bool:
					bbits, _ := storage.segment_col_bool_bits(r, be.col_idx)
					if Plan_Val_Type(e.val_type) == .Bool {
						want := plan_lit_bool(p, u32(e.c))
						want_eq := want if op == .Eq else !want
						for i := 0; i < rc; i += 1 {
							if (all_pres || storage.bitset_get(pres, r0+i)) && storage.bitset_get(bbits, r0+i) == want_eq {
								storage.bitset_set(out_mask, i)
							}
						}
					}

				case .Null:
				}
			} else {
				// Sparse-tail fallback for unpromoted schema-less attributes.
				for i := 0; i < rc; i += 1 {
					sp := storage.segment_row_sparse_payload(r, u32(r0+i))
					if eval_kv_expr_on_row(p, e, sp) {
						storage.bitset_set(out_mask, i)
					}
				}
			}
		}
	}
}

// eval_expr_on_batch_row evaluates a KPLN predicate tree on a single hot memtable row.
@(private)
eval_expr_on_batch_row :: proc(p: ^Plan_View, b: ^batch.Event_Batch, row: int, expr_idx: int) -> bool {
	e := p.exprs[expr_idx]
	op := Plan_Op(e.op)
	switch op {
	case .And:
		return eval_expr_on_batch_row(p, b, row, int(u32(e.a))) && eval_expr_on_batch_row(p, b, row, int(u32(e.b)))
	case .Or:
		return eval_expr_on_batch_row(p, b, row, int(u32(e.a))) || eval_expr_on_batch_row(p, b, row, int(u32(e.b)))
	case .Not:
		return !eval_expr_on_batch_row(p, b, row, int(u32(e.a)))
	case .Eq, .Neq, .Lt, .Lte, .Gt, .Gte, .Contains, .Exists, .In:
		switch Field_Kind(e.field_kind) {
		case .Env_Ts:
			if op == .Exists { return true }
			return match_in_list_i64(p, u32(e.c), b.timestamps_ns[row]) if op == .In else cmp_i64(op, b.timestamps_ns[row], plan_lit_i64(p, u32(e.c)))
		case .Env_Kind:
			if op == .Exists { return true }
			kv := i64(b.kinds[row])
			return match_in_list_i64(p, u32(e.c), kv) if op == .In else cmp_i64(op, kv, plan_lit_i64(p, u32(e.c)))
		case .Env_Sev:
			if op == .Exists { return true }
			sv := i64(b.severities[row])
			return match_in_list_i64(p, u32(e.c), sv) if op == .In else cmp_i64(op, sv, plan_lit_i64(p, u32(e.c)))
		case .Env_Trace:
			tid := b.trace_ids[row]
			if op == .Exists { tw := transmute([2]u64)tid; return (tw[0] | tw[1]) != 0 }
			target := plan_lit_trace16(p, u32(e.c))
			return (tid == target) if op == .Eq else (tid != target)
		case .Env_Span:
			sid := b.span_ids[row]
			if op == .Exists { return transmute(u64)sid != 0 }
			target := plan_lit_span8(p, u32(e.c))
			return (sid == target) if op == .Eq else (sid != target)
		case .Env_Shard:
			if op == .Exists { return true }
			return cmp_i64(op, i64(b.shard_keys[row]), plan_lit_i64(p, u32(e.c)))
		case .Attr:
			return eval_kv_expr_on_row(p, e, batch.batch_payload(b, u32(row)))
		}
	}
	return false
}

// ---------------------------------------------------------------------------
// Public Executor: execute_plan & execute_dsl over a durable multi-segment Shard
// ---------------------------------------------------------------------------

// execute_plan runs a canonical KPLN v1 binary plan directly against all mmap'd segments
// and hot memtable of Shard s (zero DSL lexing/parsing).
execute_plan :: proc(
	s: ^shard.Shard,
	plan_bytes: []u8,
	allocator := context.allocator,
) -> (
	res: Query_Result,
	ok: bool,
) {
	return execute_plan_ex(s, plan_bytes, nil, allocator)
}

@(private)
execute_plan_ex :: proc(
	s: ^shard.Shard,
	plan_bytes: []u8,
	wire_out: ^[dynamic]u8,
	allocator := context.allocator,
) -> (
	res: Query_Result,
	ok: bool,
) {
	p, pok := plan_open(plan_bytes)
	if !pok {
		return {}, false
	}

	mode := Result_Mode(p.header.result_mode)
	res = Query_Result {
		mode      = mode,
		stats     = shard.Shard_Scan_Stats{segments_total = u32(len(s.segments))},
		allocator = allocator,
	}

	has_time := (u16(p.header.flags) & PLAN_FLAG_HAS_TIME_RANGE) != 0
	t_start := i64(p.header.time_start_ns)
	t_end := i64(p.header.time_end_ns)
	root_expr := int(i16(p.header.root_expr))
	row_limit := int(u32(p.header.limit))

	agg_tbl: Agg_Table
	if mode == .Aggregate {
		agg_tbl = agg_table_init(p.aggs, allocator)
	}
	defer if mode == .Aggregate {
		agg_table_destroy(&agg_tbl)
	}

	rows_out := make([dynamic]Event_Result_Row, 0, min(row_limit, 128) if row_limit > 0 else 64, allocator)
	defer if !ok {
		for r_item in rows_out { delete(r_item.attrs_text, allocator) }
		delete(rows_out)
	}

	bound := make([]Bound_Expr, len(p.exprs), allocator)
	defer delete(bound, allocator)

	// Reusable scratch for group key formatting.
	grp_parts_buf := make([]string, len(p.groups), allocator)
	defer delete(grp_parts_buf, allocator)
	comp_key_b := strings.builder_make(0, 128, allocator)
	defer strings.builder_destroy(&comp_key_b)
	bucket_str_buf: [32]u8
	sev_str_buf: [8]u8

	// 1. Execute across every mmap'd .kseg segment.
	for &seg in s.segments {
		r := &seg.reader
		hdr := r.header
		res.stats.granules_total += hdr.granule_count

		if hdr.row_count == 0 {
			res.stats.segments_pruned += 1
			continue
		}
		if has_time && (hdr.max_ts_ns < t_start || hdr.min_ts_ns > t_end) {
			res.stats.segments_pruned += 1
			res.stats.granules_pruned += hdr.granule_count
			continue
		}

		bind_exprs_for_segment(&p, r, bound)
		if can_prune_segment(&p, bound, root_expr) {
			res.stats.segments_pruned += 1
			res.stats.granules_pruned += hdr.granule_count
			continue
		}

		// Resolve group & agg column bindings once per segment.
		grp_col_idx := make([]int, len(p.groups), allocator)
		agg_col_idx := make([]int, len(p.aggs), allocator)
		defer {
			delete(grp_col_idx, allocator)
			delete(agg_col_idx, allocator)
		}
		for gspec, gi in p.groups {
			grp_col_idx[gi] = -1
			if Group_Kind(gspec.kind) == .Attr_Str {
				gname := plan_pool_str(&p, u32(gspec.key_off), u32(gspec.key_len))
				if ci, found := storage.segment_find_col(r, gname); found {
					grp_col_idx[gi] = ci
				}
			}
		}

		agg_pres := make([][]u64, len(p.aggs), allocator)
		agg_f64 := make([][]f64, len(p.aggs), allocator)
		rate_masks := make([][MAX_GRANULE_WORDS]u64, len(p.aggs) if mode == .Aggregate else 0, allocator)
		defer {
			delete(agg_pres, allocator)
			delete(agg_f64, allocator)
			delete(rate_masks, allocator)
		}
		for ag, ai in p.aggs {
			agg_col_idx[ai] = -1
			if Agg_Op(ag.op) != .Count && Agg_Op(ag.op) != .Rate && u32(ag.col_len) > 0 {
				cname := plan_pool_str(&p, u32(ag.col_off), u32(ag.col_len))
				if ci, found := storage.segment_find_col(r, cname); found {
					agg_col_idx[ai] = ci
					agg_pres[ai], _ = storage.segment_col_presence(r, ci)
					if batch.Attr_Type(r.col_descs[ci].attr_type) == .Float64 {
						agg_f64[ai], _ = storage.segment_col_f64_values(r, ci)
					}
				}
			}
		}

		// Fast path: single promoted string group-by column -> pre-map every dict_id to agg_tbl group index ONCE per segment!
		fast_dict_col := -1
		dict_to_gidx: []u32
		fast_dict_pres: []u64
		if mode == .Aggregate && len(p.groups) == 1 && Group_Kind(p.groups[0].kind) == .Attr_Str {
			ci := grp_col_idx[0]
			if ci >= 0 && batch.Attr_Type(r.col_descs[ci].attr_type) == .String {
				fast_dict_col = ci
				fast_dict_pres, _ = storage.segment_col_presence(r, ci)
				offs, bytes, _ := storage.segment_col_str_dict(r, ci)
				dc := len(offs) - 1
				dict_to_gidx = make([]u32, dc, allocator)
				part_one: [1]string
				for d := 0; d < dc; d += 1 {
					dval := storage.segment_col_str_dict_value(offs, bytes, u32(d))
					part_one[0] = dval
					_ = agg_table_get_or_create(&agg_tbl, dval, part_one[:])
					gidx, _ := storage.flat_str_map_get(&agg_tbl.key_map, dval)
					dict_to_gidx[d] = gidx
				}
			}
		}
		defer delete(dict_to_gidx, allocator)

		gc := granule_cache_init(r, allocator)
		defer granule_cache_destroy(&gc, allocator)

		seg_scanned_any := false
		for g := 0; g < len(r.granules); g += 1 {
			gm := r.granules[g]
			if has_time && (gm.max_ts_ns < t_start || gm.min_ts_ns > t_end) {
				res.stats.granules_pruned += 1
				continue
			}
			if can_prune_granule(&p, r, bound, g, root_expr) {
				res.stats.granules_pruned += 1
				continue
			}

			seg_scanned_any = true
			res.stats.granules_scanned += 1
			r0 := int(gm.row_offset)
			rc := int(gm.row_count)
			granule_cache_reset(&gc, g, r0, rc)
			w_n := gc.words

			sel_buf: [MAX_GRANULE_WORDS]u64
			sel_mask := sel_buf[:w_n]

			if root_expr >= 0 {
				eval_expr_mask(&p, r, bound, &gc, root_expr, sel_mask, allocator)
			} else {
				mask_set_all(sel_mask, rc)
			}

			// Apply exact row-level time filter only if granule straddles [t_start, t_end].
			if has_time && (gm.min_ts_ns < t_start || gm.max_ts_ns > t_end) {
				ts_slice := gc_ensure_ts(&gc, r)
				for w := 0; w < w_n; w += 1 {
					word := sel_mask[w]
					for word != 0 {
						bit := int(bits.count_trailing_zeros(word))
						li := w*64 + bit
						t := ts_slice[li]
						if t < t_start || t > t_end {
							sel_mask[w] &= ~(u64(1) << uint(bit))
						}
						word &= word - 1
					}
				}
			}

			matched_in_gran := mask_popcount(sel_mask)
			if matched_in_gran == 0 {
				continue
			}
			res.matched_rows += matched_in_gran

			switch mode {
			case .Count:
				// Hardware POPCNT already gave us exact matched count!
			case .Aggregate:
				// Evaluate rate(pred) masks once per granule!
				for ag, ai in p.aggs {
					if Agg_Op(ag.op) == .Rate && i32(ag.filter_root) >= 0 {
						eval_expr_mask(&p, r, bound, &gc, int(i32(ag.filter_root)), rate_masks[ai][:w_n], allocator)
					}
				}

				// Pre-decode any needed group/agg columns for this granule.
				for gspec, gi in p.groups {
					if Group_Kind(gspec.kind) == .Time_Bucket {
						_ = gc_ensure_ts(&gc, r)
					} else if ci := grp_col_idx[gi]; ci >= 0 && batch.Attr_Type(r.col_descs[ci].attr_type) == .String {
						_ = gc_ensure_str(&gc, r, ci, allocator)
					}
				}
				for _, ai in p.aggs {
					if ci := agg_col_idx[ai]; ci >= 0 && batch.Attr_Type(r.col_descs[ci].attr_type) == .Int64 {
						_ = gc_ensure_i64(&gc, r, ci, allocator)
					}
				}

				// O(1) dictionary-ID-indexed fast path: ZERO string building, ZERO hashing per row!
				if fast_dict_col >= 0 && storage.bitset_all_set(fast_dict_pres, r0, rc) {
					dict_ids := gc.col_str[fast_dict_col][:rc]
					groups_slice := agg_tbl.groups[:]

					// Check per-agg dense-granule flags once per granule.
					agg_all_pres: [32]bool
					for _, ai in p.aggs {
						if ai < 32 && agg_col_idx[ai] >= 0 {
							agg_all_pres[ai] = storage.bitset_all_set(agg_pres[ai], r0, rc)
						}
					}

					if matched_in_gran == u64(rc) {
						// Full granule selected: sequential loop without TZCNT!
						for li := 0; li < rc; li += 1 {
							gstate := &groups_slice[dict_to_gidx[dict_ids[li]]]
							gstate.row_count += 1
							w_idx := li >> 6
							w_bit := u64(1) << uint(li & 63)

							for ag, ai in p.aggs {
								aop := Agg_Op(ag.op)
								if aop == .Count { continue }
								if aop == .Rate {
									if (rate_masks[ai][w_idx] & w_bit) != 0 {
										gstate.slots[ai].rate_hits += 1
									}
									continue
								}
								ci := agg_col_idx[ai]
								if ci >= 0 {
									if ai < 32 && agg_all_pres[ai] || storage.bitset_get(agg_pres[ai], r0 + li) {
										if batch.Attr_Type(r.col_descs[ci].attr_type) == .Int64 {
											agg_slot_add_num(&gstate.slots[ai], aop, f64(gc.col_i64[ci][li]))
										} else {
											agg_slot_add_num(&gstate.slots[ai], aop, agg_f64[ai][r0 + li])
										}
									}
								} else if num_val, has_num := extract_segment_num(r, &gc, -1, &p, ag, li, r0 + li); has_num {
									agg_slot_add_num(&gstate.slots[ai], aop, num_val)
								}
							}
						}
					} else {
						for w := 0; w < w_n; w += 1 {
							word := sel_mask[w]
							for word != 0 {
								bit := int(bits.count_trailing_zeros(word))
								li := w*64 + bit
								gstate := &groups_slice[dict_to_gidx[dict_ids[li]]]
								gstate.row_count += 1

								for ag, ai in p.aggs {
									aop := Agg_Op(ag.op)
									if aop == .Count { continue }
									if aop == .Rate {
										if (rate_masks[ai][w] & (u64(1) << uint(bit))) != 0 {
											gstate.slots[ai].rate_hits += 1
										}
										continue
									}
									ci := agg_col_idx[ai]
									if ci >= 0 {
										if ai < 32 && agg_all_pres[ai] || storage.bitset_get(agg_pres[ai], r0 + li) {
											if batch.Attr_Type(r.col_descs[ci].attr_type) == .Int64 {
												agg_slot_add_num(&gstate.slots[ai], aop, f64(gc.col_i64[ci][li]))
											} else {
												agg_slot_add_num(&gstate.slots[ai], aop, agg_f64[ai][r0 + li])
											}
										}
									} else if num_val, has_num := extract_segment_num(r, &gc, -1, &p, ag, li, r0 + li); has_num {
										agg_slot_add_num(&gstate.slots[ai], aop, num_val)
									}
								}
								word &= word - 1
							}
						}
					}
				} else {
					// General multi-key / time-bucket / sparse group-by path via TZCNT over sel_mask.
					for w := 0; w < w_n; w += 1 {
						word := sel_mask[w]
						for word != 0 {
							bit := int(bits.count_trailing_zeros(word))
							li := w*64 + bit
							abs_row := r0 + li

							strings.builder_reset(&comp_key_b)
							for gspec, gi in p.groups {
								if gi > 0 { strings.write_byte(&comp_key_b, 0x1F) }
								part := ""
								switch Group_Kind(gspec.kind) {
								case .Time_Bucket:
									bns := i64(gspec.bucket_ns)
									ts_val := gc.ts_buf[li]
									bucket_start := (ts_val / bns) * bns
									part = fmt.bprintf(bucket_str_buf[:], "%d", bucket_start)
								case .Env_Kind:
									part = kind_name(batch.Event_Kind(r.kinds[abs_row]))
								case .Env_Sev:
									part = fmt.bprintf(sev_str_buf[:], "%d", r.severities[abs_row])
								case .Attr_Str:
									if ci := grp_col_idx[gi]; ci >= 0 && batch.Attr_Type(r.col_descs[ci].attr_type) == .String {
										pres, _ := storage.segment_col_presence(r, ci)
										if storage.bitset_get(pres, abs_row) {
											offs, bytes, _ := storage.segment_col_str_dict(r, ci)
											part = storage.segment_col_str_dict_value(offs, bytes, gc.col_str[ci][li])
										}
									} else {
										gname := plan_pool_str(&p, u32(gspec.key_off), u32(gspec.key_len))
										sp := storage.segment_row_sparse_payload(r, u32(abs_row))
										it := batch.payload_iter_init(sp)
										for f in batch.payload_iter_next(&it) {
											if f.key == gname && f.value.type == .String {
												part = f.value.str_val
												break
											}
										}
									}
								}
								grp_parts_buf[gi] = part
								strings.write_string(&comp_key_b, part)
							}

							gstate := agg_table_get_or_create(&agg_tbl, strings.to_string(comp_key_b), grp_parts_buf)
							gstate.row_count += 1

							for ag, ai in p.aggs {
								aop := Agg_Op(ag.op)
								if aop == .Count {
									continue
								}
								if aop == .Rate {
									if (rate_masks[ai][w] & (u64(1) << uint(bit))) != 0 {
										gstate.slots[ai].rate_hits += 1
									}
									continue
								}
								num_val, has_num := extract_segment_num(r, &gc, agg_col_idx[ai], &p, ag, li, abs_row)
								if has_num {
									agg_slot_add_num(&gstate.slots[ai], aop, num_val)
								}
							}

							word &= word - 1
						}
					}
				}

			case .Rows:
				// If unsorted take(N) and we already have N rows, we can stop collecting rows early.
				need_all_for_sort := i16(p.header.sort_col_idx) == -2
				if !need_all_for_sort && row_limit > 0 && len(rows_out) >= row_limit {
					continue
				}
				ts_slice := gc_ensure_ts(&gc, r)
				// Ensure all promoted columns are decoded so row formatting shows complete attributes.
				for ci := 0; ci < len(r.col_descs); ci += 1 {
					#partial switch batch.Attr_Type(r.col_descs[ci].attr_type) {
					case .Int64:  _ = gc_ensure_i64(&gc, r, ci, allocator)
					case .String: _ = gc_ensure_str(&gc, r, ci, allocator)
					}
				}

				for w := 0; w < w_n; w += 1 {
					word := sel_mask[w]
					for word != 0 {
						if !need_all_for_sort && row_limit > 0 && len(rows_out) >= row_limit {
							break
						}
						bit := int(bits.count_trailing_zeros(word))
						li := w*64 + bit
						abs_row := r0 + li

						env := batch.Event_Envelope {
							timestamp_ns = ts_slice[li],
							shard_key    = r.shard_keys[abs_row],
							kind         = batch.Event_Kind(r.kinds[abs_row]),
							severity     = r.severities[abs_row],
							trace_id     = r.trace_ids[abs_row],
							span_id      = r.span_ids[abs_row],
						}
						attrs := format_segment_row_attrs(r, &gc, li, abs_row, allocator)
						append(&rows_out, Event_Result_Row{env = env, attrs_text = attrs})
						word &= word - 1
					}
				}
			}
		}

		if seg_scanned_any {
			res.stats.segments_scanned += 1
		} else {
			res.stats.segments_pruned += 1
		}
	}

	// 2. Fold in hot uncommitted memtable rows!
	mem_n := int(s.memtable.count)
	if mem_n > 0 && (!has_time || (s.memtable.max_ts_ns >= t_start && s.memtable.min_ts_ns <= t_end)) {
		res.stats.memtable_rows_scanned = u64(mem_n)
		for i := 0; i < mem_n; i += 1 {
			if has_time && (s.memtable.timestamps_ns[i] < t_start || s.memtable.timestamps_ns[i] > t_end) {
				continue
			}
			if root_expr >= 0 && !eval_expr_on_batch_row(&p, &s.memtable, i, root_expr) {
				continue
			}

			res.matched_rows += 1
			switch mode {
			case .Count:
			case .Aggregate:
				raw_kv := batch.batch_payload(&s.memtable, u32(i))
				strings.builder_reset(&comp_key_b)
				for gspec, gi in p.groups {
					if gi > 0 { strings.write_byte(&comp_key_b, 0x1F) }
					part := ""
					switch Group_Kind(gspec.kind) {
					case .Time_Bucket:
						bns := i64(gspec.bucket_ns)
						part = fmt.bprintf(bucket_str_buf[:], "%d", (s.memtable.timestamps_ns[i] / bns) * bns)
					case .Env_Kind:
						part = kind_name(s.memtable.kinds[i])
					case .Env_Sev:
						part = fmt.bprintf(sev_str_buf[:], "%d", s.memtable.severities[i])
					case .Attr_Str:
						gname := plan_pool_str(&p, u32(gspec.key_off), u32(gspec.key_len))
						it := batch.payload_iter_init(raw_kv)
						for f in batch.payload_iter_next(&it) {
							if f.key == gname && f.value.type == .String {
								part = f.value.str_val
								break
							}
						}
					}
					grp_parts_buf[gi] = part
					strings.write_string(&comp_key_b, part)
				}

				gstate := agg_table_get_or_create(&agg_tbl, strings.to_string(comp_key_b), grp_parts_buf)
				gstate.row_count += 1
				for ag, ai in p.aggs {
					aop := Agg_Op(ag.op)
					if aop == .Count { continue }
					if aop == .Rate {
						if i32(ag.filter_root) >= 0 && eval_expr_on_batch_row(&p, &s.memtable, i, int(i32(ag.filter_root))) {
							gstate.slots[ai].rate_hits += 1
						}
						continue
					}
					cname := plan_pool_str(&p, u32(ag.col_off), u32(ag.col_len))
					it := batch.payload_iter_init(raw_kv)
					for f in batch.payload_iter_next(&it) {
						if f.key == cname {
							if f.value.type == .Int64 {
								agg_slot_add_num(&gstate.slots[ai], aop, f64(f.value.int_val))
							} else if f.value.type == .Float64 {
								agg_slot_add_num(&gstate.slots[ai], aop, f.value.float_val)
							}
							break
						}
					}
				}

			case .Rows:
				need_all_for_sort := i16(p.header.sort_col_idx) == -2
				if need_all_for_sort || row_limit == 0 || len(rows_out) < row_limit {
					env := batch.Event_Envelope {
						timestamp_ns = s.memtable.timestamps_ns[i],
						shard_key    = s.memtable.shard_keys[i],
						kind         = s.memtable.kinds[i],
						severity     = s.memtable.severities[i],
						trace_id     = s.memtable.trace_ids[i],
						span_id      = s.memtable.span_ids[i],
					}
					attrs := format_kv_attrs(batch.batch_payload(&s.memtable, u32(i)), allocator)
					append(&rows_out, Event_Result_Row{env = env, attrs_text = attrs})
				}
			}
		}
	}

	// 2b. If executing for distributed scatter-gather wire response, emit lossless un-finalized partials directly.
	if wire_out != nil {
		if mode == .Rows && i16(p.header.sort_col_idx) == -2 {
			if p.header.sort_desc != 0 {
				slice.sort_by_cmp(rows_out[:], proc(a, b: Event_Result_Row) -> slice.Ordering {
					if a.env.timestamp_ns > b.env.timestamp_ns { return .Less }
					if a.env.timestamp_ns < b.env.timestamp_ns { return .Greater }
					return .Equal
				})
			} else {
				slice.sort_by_cmp(rows_out[:], proc(a, b: Event_Result_Row) -> slice.Ordering {
					if a.env.timestamp_ns < b.env.timestamp_ns { return .Less }
					if a.env.timestamp_ns > b.env.timestamp_ns { return .Greater }
					return .Equal
				})
			}
		}
		if mode == .Rows && row_limit > 0 && row_limit < len(rows_out) {
			for j := row_limit; j < len(rows_out); j += 1 {
				delete(rows_out[j].attrs_text, allocator)
			}
			resize(&rows_out, row_limit)
		}
		serialize_wire_partials(&p, res.stats, res.matched_rows, &agg_tbl, rows_out[:], wire_out)
		for r_item in rows_out {
			delete(r_item.attrs_text, allocator)
		}
		delete(rows_out)
		return res, true
	}

	// 3. Finalize, sort, and limit results.
	switch mode {
	case .Count:
		delete(rows_out)

	case .Aggregate:
		delete(rows_out)
		res.group_headers = make([]string, len(p.groups), allocator)
		for gspec, gi in p.groups {
			if Group_Kind(gspec.kind) == .Time_Bucket {
				res.group_headers[gi] = clone_str("bucket_ns", allocator)
			} else {
				res.group_headers[gi] = clone_str(plan_pool_str(&p, u32(gspec.key_off), u32(gspec.key_len)), allocator)
			}
		}
		res.agg_headers = make([]string, len(p.aggs), allocator)
		for ag, ai in p.aggs {
			res.agg_headers[ai] = clone_str(plan_pool_str(&p, u32(ag.alias_off), u32(ag.alias_len)), allocator)
		}

		// Materialize finalized rows.
		Sort_Agg_Item :: struct {
			row:      Agg_Result_Row,
			sort_key: f64,
			sort_desc:bool,
		}
		sort_col := int(i16(p.header.sort_col_idx))
		sort_desc := p.header.sort_desc != 0

		items := make([]Sort_Agg_Item, len(agg_tbl.groups), allocator)
		defer delete(items, allocator)

		for &gs, gi in agg_tbl.groups {
			vals := make([]f64, len(p.aggs), allocator)
			for ag, ai in p.aggs {
				vals[ai] = agg_slot_finalize(&gs.slots[ai], Agg_Op(ag.op), gs.row_count)
			}
			keys := make([]string, len(gs.key_parts), allocator)
			for kp, ki in gs.key_parts {
				keys[ki] = clone_str(kp, allocator)
			}
			skey := vals[sort_col] if (sort_col >= 0 && sort_col < len(vals)) else 0
			items[gi] = Sort_Agg_Item {
				row       = Agg_Result_Row{group_keys = keys, values = vals, row_count = gs.row_count},
				sort_key  = skey,
				sort_desc = sort_desc,
			}
		}

		if sort_col >= 0 {
			slice.sort_by_cmp(items, proc(a, b: Sort_Agg_Item) -> slice.Ordering {
				if a.sort_desc {
					if a.sort_key > b.sort_key { return .Less }
					if a.sort_key < b.sort_key { return .Greater }
				} else {
					if a.sort_key < b.sort_key { return .Less }
					if a.sort_key > b.sort_key { return .Greater }
				}
				return .Equal
			})
		}

		out_n := len(items)
		if row_limit > 0 && row_limit < out_n {
			// Free truncated rows cleanly so memory tracking reports zero leaks.
			for j := row_limit; j < out_n; j += 1 {
				for k in items[j].row.group_keys { delete(k, allocator) }
				delete(items[j].row.group_keys, allocator)
				delete(items[j].row.values, allocator)
			}
			out_n = row_limit
		}
		res.agg_rows = make([]Agg_Result_Row, out_n, allocator)
		for i := 0; i < out_n; i += 1 {
			res.agg_rows[i] = items[i].row
		}

	case .Rows:
		if i16(p.header.sort_col_idx) == -2 {
			if p.header.sort_desc != 0 {
				slice.sort_by_cmp(rows_out[:], proc(a, b: Event_Result_Row) -> slice.Ordering {
					if a.env.timestamp_ns > b.env.timestamp_ns { return .Less }
					if a.env.timestamp_ns < b.env.timestamp_ns { return .Greater }
					return .Equal
				})
			} else {
				slice.sort_by_cmp(rows_out[:], proc(a, b: Event_Result_Row) -> slice.Ordering {
					if a.env.timestamp_ns < b.env.timestamp_ns { return .Less }
					if a.env.timestamp_ns > b.env.timestamp_ns { return .Greater }
					return .Equal
				})
			}
		}
		if row_limit > 0 && row_limit < len(rows_out) {
			for j := row_limit; j < len(rows_out); j += 1 {
				delete(rows_out[j].attrs_text, allocator)
			}
			resize(&rows_out, row_limit)
		}
		res.event_rows = make([]Event_Result_Row, len(rows_out), allocator)
		copy(res.event_rows, rows_out[:])
		delete(rows_out)
	}

	return res, true
}

// execute_dsl compiles a human Kiba Query DSL string to KPLN v1 binary and executes it against Shard s.
execute_dsl :: proc(
	s: ^shard.Shard,
	dsl: string,
	now_ns: i64,
	allocator := context.allocator,
) -> (
	res: Query_Result,
	err_msg: string,
	ok: bool,
) {
	plan_bytes, cerr, cok := compile_dsl_to_plan(dsl, now_ns, allocator)
	if !cok {
		return {}, cerr, false
	}
	defer delete(plan_bytes)

	r, eok := execute_plan(s, plan_bytes[:], allocator)
	if !eok {
		return {}, "invalid KPLN query plan", false
	}
	return r, "", true
}

@(private)
extract_segment_num :: proc(
	r: ^storage.Segment_Reader,
	gc: ^Granule_Cache,
	col_idx: int,
	p: ^Plan_View,
	ag: Plan_Agg,
	li: int,
	abs_row: int,
) -> (val: f64, ok: bool) {
	if col_idx >= 0 {
		pres, _ := storage.segment_col_presence(r, col_idx)
		if !storage.bitset_get(pres, abs_row) {
			return 0, false
		}
		#partial switch batch.Attr_Type(r.col_descs[col_idx].attr_type) {
		case .Int64:
			return f64(gc.col_i64[col_idx][li]), true
		case .Float64:
			vals, _ := storage.segment_col_f64_values(r, col_idx)
			return vals[abs_row], true
		}
		return 0, false
	}

	cname := plan_pool_str(p, u32(ag.col_off), u32(ag.col_len))
	sp := storage.segment_row_sparse_payload(r, u32(abs_row))
	it := batch.payload_iter_init(sp)
	for f in batch.payload_iter_next(&it) {
		if f.key == cname {
			if f.value.type == .Int64   { return f64(f.value.int_val), true }
			if f.value.type == .Float64 { return f.value.float_val, true }
			return 0, false
		}
	}
	return 0, false
}

@(private)
format_kv_attrs :: proc(raw_kv: []u8, allocator: mem.Allocator) -> string {
	b := strings.builder_make(0, 64, allocator)
	it := batch.payload_iter_init(raw_kv)
	first := true
	for f in batch.payload_iter_next(&it) {
		if !first { strings.write_byte(&b, ' ') }
		first = false
		switch f.value.type {
		case .Null:    fmt.sbprintf(&b, "%s=null", f.key)
		case .Bool:    fmt.sbprintf(&b, "%s=%v", f.key, f.value.bool_val)
		case .Int64:   fmt.sbprintf(&b, "%s=%d", f.key, f.value.int_val)
		case .Float64: fmt.sbprintf(&b, "%s=%g", f.key, f.value.float_val)
		case .String:  fmt.sbprintf(&b, `%s="%s"`, f.key, f.value.str_val)
		}
	}
	return strings.to_string(b)
}

@(private)
format_segment_row_attrs :: proc(
	r: ^storage.Segment_Reader,
	gc: ^Granule_Cache,
	li: int,
	abs_row: int,
	allocator: mem.Allocator,
) -> string {
	b := strings.builder_make(0, 128, allocator)
	first := true
	for ci := 0; ci < len(r.col_descs); ci += 1 {
		pres, _ := storage.segment_col_presence(r, ci)
		if !storage.bitset_get(pres, abs_row) {
			continue
		}
		if !first { strings.write_byte(&b, ' ') }
		first = false
		name := storage.segment_col_name(r, ci)
		switch batch.Attr_Type(r.col_descs[ci].attr_type) {
		case .Int64:
			fmt.sbprintf(&b, "%s=%d", name, gc.col_i64[ci][li])
		case .Float64:
			vals, _ := storage.segment_col_f64_values(r, ci)
			fmt.sbprintf(&b, "%s=%g", name, vals[abs_row])
		case .Bool:
			bbits, _ := storage.segment_col_bool_bits(r, ci)
			fmt.sbprintf(&b, "%s=%v", name, storage.bitset_get(bbits, abs_row))
		case .String:
			offs, bytes, _ := storage.segment_col_str_dict(r, ci)
			val := storage.segment_col_str_dict_value(offs, bytes, gc.col_str[ci][li])
			fmt.sbprintf(&b, `%s="%s"`, name, val)
		case .Null:
		}
	}

	sp := storage.segment_row_sparse_payload(r, u32(abs_row))
	if len(sp) > 0 {
		it := batch.payload_iter_init(sp)
		for f in batch.payload_iter_next(&it) {
			if !first { strings.write_byte(&b, ' ') }
			first = false
			switch f.value.type {
			case .Null:    fmt.sbprintf(&b, "%s=null", f.key)
			case .Bool:    fmt.sbprintf(&b, "%s=%v", f.key, f.value.bool_val)
			case .Int64:   fmt.sbprintf(&b, "%s=%d", f.key, f.value.int_val)
			case .Float64: fmt.sbprintf(&b, "%s=%g", f.key, f.value.float_val)
			case .String:  fmt.sbprintf(&b, `%s="%s"`, f.key, f.value.str_val)
			}
		}
	}
	return strings.to_string(b)
}
