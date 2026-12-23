package kql

import "base:intrinsics"
import "core:mem"
import "../shard"

// Wire_Result_Header is the fixed 56-byte little-endian binary header for QUERY_RESULT payloads
// streamed from Odin shards to the Go scatter-gather coordinator.
Wire_Result_Header :: struct #packed {
	mode:                  u8,
	group_count:           u8,
	agg_count:             u8,
	sort_desc:             u8,
	sort_col_idx:          i16le,
	_pad:                  u16le,
	limit:                 u32le,
	row_count:             u32le,
	matched_rows:          u64le,
	segments_total:        u32le,
	segments_pruned:       u32le,
	segments_scanned:      u32le,
	granules_total:        u32le,
	granules_pruned:       u32le,
	granules_scanned:      u32le,
	memtable_rows_scanned: u64le,
}

#assert(size_of(Wire_Result_Header) == 56)

@(private)
wire_put_bytes :: proc(out: ^[dynamic]u8, ptr: rawptr, n: int) {
	if n <= 0 { return }
	old := len(out)
	resize(out, old + n)
	mem.copy(&out[old], ptr, n)
}

@(private)
wire_put_u8 :: proc(out: ^[dynamic]u8, v: u8) {
	append(out, v)
}

@(private)
wire_put_u16 :: proc(out: ^[dynamic]u8, v: u16) {
	buf: [2]u8
	intrinsics.unaligned_store((^u16le)(raw_data(buf[:])), u16le(v))
	append(out, ..buf[:])
}

@(private)
wire_put_u32 :: proc(out: ^[dynamic]u8, v: u32) {
	buf: [4]u8
	intrinsics.unaligned_store((^u32le)(raw_data(buf[:])), u32le(v))
	append(out, ..buf[:])
}

@(private)
wire_put_u64 :: proc(out: ^[dynamic]u8, v: u64) {
	buf: [8]u8
	intrinsics.unaligned_store((^u64le)(raw_data(buf[:])), u64le(v))
	append(out, ..buf[:])
}

@(private)
wire_put_i64 :: proc(out: ^[dynamic]u8, v: i64) {
	buf: [8]u8
	intrinsics.unaligned_store((^i64le)(raw_data(buf[:])), i64le(v))
	append(out, ..buf[:])
}

@(private)
wire_put_f64 :: proc(out: ^[dynamic]u8, v: f64) {
	buf: [8]u8
	intrinsics.unaligned_store((^f64le)(raw_data(buf[:])), f64le(v))
	append(out, ..buf[:])
}

@(private)
wire_put_str16 :: proc(out: ^[dynamic]u8, s: string) {
	n := min(len(s), int(max(u16)))
	wire_put_u16(out, u16(n))
	if n > 0 {
		append(out, ..transmute([]u8)s[:n])
	}
}

@(private)
wire_put_sketch_sparse :: proc(out: ^[dynamic]u8, sk: ^Log_Sketch) {
	wire_put_u64(out, sk.count)
	wire_put_u64(out, sk.zero_count)
	wire_put_u64(out, sk.over_count)
	wire_put_f64(out, sk.min_val)
	wire_put_f64(out, sk.max_val)

	nz: u16 = 0
	for c in sk.buckets {
		if c != 0 { nz += 1 }
	}
	wire_put_u16(out, nz)
	for c, idx in sk.buckets {
		if c != 0 {
			wire_put_u16(out, u16(idx))
			wire_put_u32(out, c)
		}
	}
}

// serialize_wire_partials encodes lossless mergeable shard partials (including sparse Log_Sketch
// buckets, exact sum/count, min/max, rate_hits, or event rows) into out.
@(private)
serialize_wire_partials :: proc(
	p: ^Plan_View,
	stats: shard.Shard_Scan_Stats,
	matched_rows: u64,
	agg_tbl: ^Agg_Table,
	rows_out: []Event_Result_Row,
	out: ^[dynamic]u8,
) {
	mode := Result_Mode(p.header.result_mode)

	non_empty_groups: u32 = 0
	if mode == .Aggregate {
		for &gs in agg_tbl.groups {
			if gs.row_count > 0 {
				non_empty_groups += 1
			}
		}
	}

	row_cnt: u32 = 0
	switch mode {
	case .Count:     row_cnt = 0
	case .Aggregate: row_cnt = non_empty_groups
	case .Rows:      row_cnt = u32(len(rows_out))
	}

	hdr := Wire_Result_Header {
		mode                  = u8(mode),
		group_count           = p.header.group_count,
		agg_count             = p.header.agg_count,
		sort_desc             = p.header.sort_desc,
		sort_col_idx          = p.header.sort_col_idx,
		limit                 = p.header.limit,
		row_count             = u32le(row_cnt),
		matched_rows          = u64le(matched_rows),
		segments_total        = u32le(stats.segments_total),
		segments_pruned       = u32le(stats.segments_pruned),
		segments_scanned      = u32le(stats.segments_scanned),
		granules_total        = u32le(stats.granules_total),
		granules_pruned       = u32le(stats.granules_pruned),
		granules_scanned      = u32le(stats.granules_scanned),
		memtable_rows_scanned = u64le(stats.memtable_rows_scanned),
	}

	clear(out)
	wire_put_bytes(out, &hdr, size_of(Wire_Result_Header))

	switch mode {
	case .Count:
		// Header alone carries matched_rows + scan stats.

	case .Aggregate:
		for gspec in p.groups {
			if Group_Kind(gspec.kind) == .Time_Bucket {
				wire_put_str16(out, "bucket_ns")
			} else {
				wire_put_str16(out, plan_pool_str(p, u32(gspec.key_off), u32(gspec.key_len)))
			}
		}
		for ag in p.aggs {
			wire_put_u8(out, ag.op)
			wire_put_str16(out, plan_pool_str(p, u32(ag.alias_off), u32(ag.alias_len)))
		}
		for &gs in agg_tbl.groups {
			if gs.row_count == 0 {
				continue
			}
			wire_put_u64(out, gs.row_count)
			for kp in gs.key_parts {
				wire_put_str16(out, kp)
			}
			for ag, ai in p.aggs {
				sl := &gs.slots[ai]
				switch Agg_Op(ag.op) {
				case .Count:
					// uses group's row_count
				case .Sum, .Avg:
					wire_put_u64(out, sl.count)
					wire_put_f64(out, sl.sum)
				case .Min:
					wire_put_u8(out, 1 if sl.has_val else 0)
					wire_put_f64(out, sl.min_v)
				case .Max:
					wire_put_u8(out, 1 if sl.has_val else 0)
					wire_put_f64(out, sl.max_v)
				case .Rate:
					wire_put_u64(out, sl.rate_hits)
				case .P50, .P95, .P99, .P999:
					wire_put_sketch_sparse(out, sl.sketch)
				}
			}
		}

	case .Rows:
		for row in rows_out {
			wire_put_i64(out, row.env.timestamp_ns)
			wire_put_u64(out, row.env.shard_key)
			wire_put_u8(out, u8(row.env.kind))
			wire_put_u8(out, row.env.severity)
			wire_put_u16(out, 0)
			wire_put_u32(out, u32(len(row.attrs_text)))
			tid := row.env.trace_id
			sid := row.env.span_id
			wire_put_bytes(out, &tid[0], 16)
			wire_put_bytes(out, &sid[0], 8)
			if len(row.attrs_text) > 0 {
				append(out, ..transmute([]u8)row.attrs_text)
			}
		}
	}
}

// execute_plan_wire executes a KPLN v1 binary plan against Shard s and serializes lossless
// mergeable partials into out for distributed scatter-gather merging.
execute_plan_wire :: proc(
	s: ^shard.Shard,
	plan_bytes: []u8,
	out: ^[dynamic]u8,
	allocator := context.allocator,
	vbucket_mask := u64(0),
	has_vbucket_mask := false,
) -> bool {
	res, ok := execute_plan_ex(s, plan_bytes, out, allocator, vbucket_mask, has_vbucket_mask)
	if !ok {
		return false
	}
	query_result_destroy(&res)
	return true
}

// execute_dsl_wire compiles a Kiba Query DSL string and executes it, serializing mergeable partials into out.
execute_dsl_wire :: proc(
	s: ^shard.Shard,
	dsl: string,
	now_ns: i64,
	out: ^[dynamic]u8,
	allocator := context.allocator,
	vbucket_mask := u64(0),
	has_vbucket_mask := false,
) -> (err_msg: string, ok: bool) {
	plan_bytes, cerr, cok := compile_dsl_to_plan(dsl, now_ns, allocator)
	if !cok {
		return cerr, false
	}
	defer delete(plan_bytes)

	if !execute_plan_wire(s, plan_bytes[:], out, allocator, vbucket_mask, has_vbucket_mask) {
		return "invalid KPLN query plan", false
	}
	return "", true
}
