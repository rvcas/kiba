package query

import "core:strings"
import "../batch"
import "../storage"

// Segment_Filter describes pushdown predicates evaluated over a .kseg segment
// with multi-level pruning (segment zone map -> granule metadata -> bloom/zone maps -> vectorized scan).
Segment_Filter :: struct {
	has_time_range:     bool,
	start_ns:           i64,
	end_ns:             i64,

	has_min_severity:   bool,
	min_severity:       u8,

	has_kind_mask:      bool,
	kind_mask:          u32,

	has_trace_id:       bool,
	trace_id:           [16]u8,

	has_str_eq:         bool,
	str_col:            string,
	str_val:            string,

	has_i64_gt:         bool,
	i64_col:            string,
	i64_min_exclusive:  i64,
}

// Scan_Stats captures pruning telemetry alongside matched row count.
Scan_Stats :: struct {
	granules_total:   u32,
	granules_pruned:  u32,
	granules_scanned: u32,
	rows_matched:     u64,
}

// Dict_Group_Agg stores dictionary-indexed group-by aggregates for a promoted String column
// paired with an optional promoted Int64 metric column (zero hash-table probing).
Dict_Group_Agg :: struct {
	group_names: []string,
	counts:      []u64,
	sums:        []i64,
	maxs:        []i64,
	owns_names:  bool,
}

dict_group_agg_destroy :: proc(a: ^Dict_Group_Agg, allocator := context.allocator) {
	if a.owns_names {
		for nm in a.group_names {
			delete(nm, allocator)
		}
	}
	delete(a.group_names, allocator)
	delete(a.counts, allocator)
	delete(a.sums, allocator)
	delete(a.maxs, allocator)
	a^ = {}
}

@(private)
sparse_match_str_eq :: proc(raw_sparse: []u8, key, val: string) -> bool {
	if len(raw_sparse) == 0 {
		return false
	}
	it := batch.payload_iter_init(raw_sparse)
	for f in batch.payload_iter_next(&it) {
		if f.key == key && f.value.type == .String && f.value.str_val == val {
			return true
		}
	}
	return false
}

@(private)
sparse_match_i64_gt :: proc(raw_sparse: []u8, key: string, min_exclusive: i64) -> bool {
	if len(raw_sparse) == 0 {
		return false
	}
	it := batch.payload_iter_init(raw_sparse)
	for f in batch.payload_iter_next(&it) {
		if f.key == key && f.value.type == .Int64 && f.value.int_val > min_exclusive {
			return true
		}
	}
	return false
}

// scan_segment evaluates filter against a .kseg segment using late materialization,
// granule zone maps, bloom filters, and sparse-tail fallback for non-promoted keys.
scan_segment :: proc(
	r: ^storage.Segment_Reader,
	f: Segment_Filter,
	scratch: ^storage.Scan_Scratch,
) -> Scan_Stats {
	gc := u32(len(r.granules))
	stats := Scan_Stats{granules_total = gc}
	if r.header.row_count == 0 || gc == 0 {
		return stats
	}

	// Segment-level time-range pruning.
	if f.has_time_range {
		if r.header.max_ts_ns < f.start_ns || r.header.min_ts_ns > f.end_ns {
			stats.granules_pruned = gc
			return stats
		}
	}

	// Resolve promoted string column & dictionary ID once per segment.
	str_col_idx := -1
	str_target_id: u32 = 0
	str_target_hash: u64 = 0
	str_presence: []u64
	str_blooms: []storage.Bloom_Block
	str_bloom_bpg := 0
	str_in_sparse := false

	if f.has_str_eq {
		if idx, found := storage.segment_find_col(r, f.str_col); found &&
		   batch.Attr_Type(r.col_descs[idx].attr_type) == .String {
			did, dok := storage.segment_col_str_dict_lookup(r, idx, f.str_val)
			if !dok {
				// Value does not appear anywhere in this segment's dictionary -> prune entire segment!
				stats.granules_pruned = gc
				return stats
			}
			str_col_idx = idx
			str_target_id = did
			str_target_hash = storage.hash64_mix(u64(did))
			str_presence, _ = storage.segment_col_presence(r, idx)
			str_blooms, _ = storage.segment_col_str_blooms(r, idx)
			str_bloom_bpg = int(r.col_descs[idx].bloom_blocks_per_gran)
		} else {
			str_in_sparse = true
		}
	}

	// Resolve promoted Int64 column once per segment.
	i64_col_idx := -1
	i64_presence: []u64
	i64_zones: []storage.I64_Zone_Map
	i64_in_sparse := false

	if f.has_i64_gt {
		if idx, found := storage.segment_find_col(r, f.i64_col); found &&
		   batch.Attr_Type(r.col_descs[idx].attr_type) == .Int64 {
			i64_col_idx = idx
			i64_presence, _ = storage.segment_col_presence(r, idx)
			i64_zones, _ = storage.segment_col_i64_zones(r, idx)
		} else {
			i64_in_sparse = true
		}
	}

	trace_hash: u64 = 0
	if f.has_trace_id {
		words := transmute([2]u64)f.trace_id
		trace_hash = storage.hash64_mix(words[0] ~ storage.hash64_mix(words[1] + 0x9e3779b97f4a7c15))
	}

	// Granule-at-a-time pruning & vectorized execution.
	for g := 0; g < int(gc); g += 1 {
		gm := r.granules[g]

		// 1. Cheap metadata pruning before touching any column data.
		if f.has_time_range && (gm.max_ts_ns < f.start_ns || gm.min_ts_ns > f.end_ns) {
			stats.granules_pruned += 1
			continue
		}
		if f.has_min_severity && gm.max_severity < f.min_severity {
			stats.granules_pruned += 1
			continue
		}
		if f.has_kind_mask && (gm.kind_mask & f.kind_mask) == 0 {
			stats.granules_pruned += 1
			continue
		}
		if f.has_trace_id {
			tw := transmute([2]u64)f.trace_id
			if (tw[0] | tw[1]) != 0 {
				if gm.has_traces == 0 {
					stats.granules_pruned += 1
					continue
				}
				tb := storage.segment_granule_trace_bloom(r, g)
				if len(tb) > 0 && !storage.bloom_may_contain(tb, trace_hash) {
					stats.granules_pruned += 1
					continue
				}
			}
		}
		if str_col_idx >= 0 && str_bloom_bpg > 0 {
			gb := str_blooms[g*str_bloom_bpg : (g+1)*str_bloom_bpg]
			if !storage.bloom_may_contain(gb, str_target_hash) {
				stats.granules_pruned += 1
				continue
			}
		}
		if i64_col_idx >= 0 {
			zm := i64_zones[g]
			if zm.has_vals == 0 || zm.max_val <= f.i64_min_exclusive {
				stats.granules_pruned += 1
				continue
			}
		}

		// Granule survived all pushdown filters -> scan it.
		stats.granules_scanned += 1
		r0 := int(gm.row_offset)
		rc := int(gm.row_count)

		// Determine if every row in this granule is already inside [start_ns, end_ns].
		need_ts_check := f.has_time_range && (gm.min_ts_ns < f.start_ns || gm.max_ts_ns > f.end_ns)
		ts_slice: []i64
		if need_ts_check {
			ok: bool
			ts_slice, ok = storage.segment_decode_ts_granule(r, g, scratch)
			if !ok {
				continue
			}
		}

		// Build initial local selection vector over [0, rc) using cheapest predicates first.
		sel := scratch.sel_buf
		sel_n := 0

		if f.has_trace_id {
			traces := r.trace_ids[r0 : r0+rc]
			for i := 0; i < rc; i += 1 {
				if traces[i] == f.trace_id {
					sel[sel_n] = u32(i)
					sel_n += 1
				}
			}
		} else if f.has_min_severity && gm.min_severity < f.min_severity {
			sevs := r.severities[r0 : r0+rc]
			min_s := f.min_severity
			for i := 0; i < rc; i += 1 {
				if sevs[i] >= min_s {
					sel[sel_n] = u32(i)
					sel_n += 1
				}
			}
		} else {
			for i := 0; i < rc; i += 1 {
				sel[i] = u32(i)
			}
			sel_n = rc
		}

		if sel_n == 0 {
			continue
		}

		// Apply remaining envelope filters on the selection vector.
		if f.has_min_severity && f.has_trace_id && gm.min_severity < f.min_severity {
			sevs := r.severities[r0 : r0+rc]
			min_s := f.min_severity
			out_n := 0
			for i := 0; i < sel_n; i += 1 {
				li := sel[i]
				if sevs[li] >= min_s {
					sel[out_n] = li
					out_n += 1
				}
			}
			sel_n = out_n
			if sel_n == 0 {
				continue
			}
		}

		if f.has_kind_mask {
			kinds := r.kinds[r0 : r0+rc]
			km := f.kind_mask
			out_n := 0
			for i := 0; i < sel_n; i += 1 {
				li := sel[i]
				if (km & (u32(1) << (kinds[li] & 31))) != 0 {
					sel[out_n] = li
					out_n += 1
				}
			}
			sel_n = out_n
			if sel_n == 0 {
				continue
			}
		}

		if need_ts_check {
			out_n := 0
			for i := 0; i < sel_n; i += 1 {
				li := sel[i]
				t := ts_slice[li]
				if t >= f.start_ns && t <= f.end_ns {
					sel[out_n] = li
					out_n += 1
				}
			}
			sel_n = out_n
			if sel_n == 0 {
				continue
			}
		}

		// Decode sparse tail once per granule if any filter needs unpromoted keys.
		sp_view: storage.Sparse_Granule_View
		sp_decoded := false

		// Late-materialized promoted String equality filter (SIMD-unpacked integer dict-ID comparison!).
		if str_col_idx >= 0 {
			dict_ids, dok := storage.segment_decode_str_ids_granule(r, str_col_idx, g, scratch)
			if !dok {
				continue
			}
			out_n := 0
			if storage.bitset_all_set(str_presence, r0, rc) {
				for i := 0; i < sel_n; i += 1 {
					li := sel[i]
					if dict_ids[li] == str_target_id {
						sel[out_n] = li
						out_n += 1
					}
				}
			} else {
				for i := 0; i < sel_n; i += 1 {
					li := sel[i]
					if dict_ids[li] == str_target_id && storage.bitset_get(str_presence, r0+int(li)) {
						sel[out_n] = li
						out_n += 1
					}
				}
			}
			sel_n = out_n
			if sel_n == 0 {
				continue
			}
		} else if str_in_sparse {
			sp_ok: bool
			sp_view, sp_ok = storage.segment_decode_sparse_granule(r, g, &scratch.sparse_buf)
			if !sp_ok {
				continue
			}
			sp_decoded = true
			out_n := 0
			for i := 0; i < sel_n; i += 1 {
				li := sel[i]
				sp := storage.sparse_granule_row(sp_view, int(li))
				if sparse_match_str_eq(sp, f.str_col, f.str_val) {
					sel[out_n] = li
					out_n += 1
				}
			}
			sel_n = out_n
			if sel_n == 0 {
				continue
			}
		}

		// Late-materialized promoted Int64 > filter (fused SIMD FOR decode + all-present fast path).
		if i64_col_idx >= 0 {
			vals, vok := storage.segment_decode_i64_granule(r, i64_col_idx, g, scratch)
			if !vok {
				continue
			}
			thresh := f.i64_min_exclusive
			out_n := 0
			if storage.bitset_all_set(i64_presence, r0, rc) {
				for i := 0; i < sel_n; i += 1 {
					li := sel[i]
					if vals[li] > thresh {
						sel[out_n] = li
						out_n += 1
					}
				}
			} else {
				for i := 0; i < sel_n; i += 1 {
					li := sel[i]
					if vals[li] > thresh && storage.bitset_get(i64_presence, r0+int(li)) {
						sel[out_n] = li
						out_n += 1
					}
				}
			}
			sel_n = out_n
			if sel_n == 0 {
				continue
			}
		} else if i64_in_sparse {
			if !sp_decoded {
				sp_ok: bool
				sp_view, sp_ok = storage.segment_decode_sparse_granule(r, g, &scratch.sparse_buf)
				if !sp_ok {
					continue
				}
				sp_decoded = true
			}
			out_n := 0
			for i := 0; i < sel_n; i += 1 {
				li := sel[i]
				sp := storage.sparse_granule_row(sp_view, int(li))
				if sparse_match_i64_gt(sp, f.i64_col, f.i64_min_exclusive) {
					sel[out_n] = li
					out_n += 1
				}
			}
			sel_n = out_n
			if sel_n == 0 {
				continue
			}
		}

		stats.rows_matched += u64(sel_n)
	}

	return stats
}

// aggregate_group_by_str_dict computes count, sum, and max of metric_i64_col grouped by a
// promoted String column using O(1) direct dictionary-ID array indexing (zero hash probing)
// and a bitset-free fast path on dense granules.
aggregate_group_by_str_dict :: proc(
	r: ^storage.Segment_Reader,
	group_col: string,
	metric_col: string,
	scratch: ^storage.Scan_Scratch,
	allocator := context.allocator,
) -> (
	agg: Dict_Group_Agg,
	ok: bool,
) {
	gidx, gok := storage.segment_find_col(r, group_col)
	if !gok || batch.Attr_Type(r.col_descs[gidx].attr_type) != .String {
		return {}, false
	}
	midx, mok := storage.segment_find_col(r, metric_col)
	if !mok || batch.Attr_Type(r.col_descs[midx].attr_type) != .Int64 {
		return {}, false
	}

	dict_buf: [dynamic]u8
	defer delete(dict_buf)
	offsets, bytes, dok := storage.segment_col_str_dict_decode(r, gidx, &dict_buf)
	if !dok {
		return {}, false
	}
	g_pres, gpok := storage.segment_col_presence(r, gidx)
	m_pres, mpok := storage.segment_col_presence(r, midx)
	if !gpok || !mpok {
		return {}, false
	}

	dict_n := int(r.col_descs[gidx].dict_count)
	agg.group_names = make([]string, dict_n, allocator)
	agg.counts = make([]u64, dict_n, allocator)
	agg.sums = make([]i64, dict_n, allocator)
	agg.maxs = make([]i64, dict_n, allocator)
	own_names := len(dict_buf) > 0
	agg.owns_names = own_names
	for i := 0; i < dict_n; i += 1 {
		nm := storage.segment_col_str_dict_value(offsets, bytes, u32(i))
		agg.group_names[i] = strings.clone(nm, allocator) if own_names else nm
		agg.maxs[i] = min(i64)
	}

	counts := agg.counts
	sums := agg.sums
	maxs := agg.maxs

	for g := 0; g < len(r.granules); g += 1 {
		gm := r.granules[g]
		r0 := int(gm.row_offset)
		rc := int(gm.row_count)

		dict_ids, id_ok := storage.segment_decode_str_ids_granule(r, gidx, g, scratch)
		vals, v_ok := storage.segment_decode_i64_granule(r, midx, g, scratch)
		if !id_ok || !v_ok {
			continue
		}

		if storage.bitset_all_set(g_pres, r0, rc) && storage.bitset_all_set(m_pres, r0, rc) {
			// Bitset-free, 4x-unrolled hot aggregation loop!
			i := 0
			limit := rc - 4
			for i <= limit {
				d0 := dict_ids[i]
				v0 := vals[i]
				counts[d0] += 1
				sums[d0] += v0
				if v0 > maxs[d0] { maxs[d0] = v0 }

				d1 := dict_ids[i + 1]
				v1 := vals[i + 1]
				counts[d1] += 1
				sums[d1] += v1
				if v1 > maxs[d1] { maxs[d1] = v1 }

				d2 := dict_ids[i + 2]
				v2 := vals[i + 2]
				counts[d2] += 1
				sums[d2] += v2
				if v2 > maxs[d2] { maxs[d2] = v2 }

				d3 := dict_ids[i + 3]
				v3 := vals[i + 3]
				counts[d3] += 1
				sums[d3] += v3
				if v3 > maxs[d3] { maxs[d3] = v3 }

				i += 4
			}
			for i < rc {
				did := dict_ids[i]
				v := vals[i]
				counts[did] += 1
				sums[did] += v
				if v > maxs[did] { maxs[did] = v }
				i += 1
			}
		} else {
			for i := 0; i < rc; i += 1 {
				abs_row := r0 + i
				if !storage.bitset_get(g_pres, abs_row) || !storage.bitset_get(m_pres, abs_row) {
					continue
				}
				did := dict_ids[i]
				v := vals[i]
				counts[did] += 1
				sums[did] += v
				if v > maxs[did] {
					maxs[did] = v
				}
			}
		}
	}

	return agg, true
}

// scan_batch evaluates a Segment_Filter directly over a hot in-memory Event_Batch (memtable),
// returning exact matched row count and rows scanned (with O(1) batch-level time-range pruning).
scan_batch :: proc(b: ^batch.Event_Batch, f: Segment_Filter) -> (matched: u64, scanned: u64) {
	n := int(b.count)
	if n == 0 {
		return 0, 0
	}
	if f.has_time_range && (b.max_ts_ns < f.start_ns || b.min_ts_ns > f.end_ns) {
		return 0, 0
	}

	ts := b.timestamps_ns[:n]
	sevs := b.severities[:n]
	kinds := b.kinds[:n]
	traces := b.trace_ids[:n]

	for i := 0; i < n; i += 1 {
		if f.has_time_range && (ts[i] < f.start_ns || ts[i] > f.end_ns) {
			continue
		}
		if f.has_min_severity && sevs[i] < f.min_severity {
			continue
		}
		if f.has_kind_mask && (f.kind_mask & (u32(1) << (u8(kinds[i]) & 31))) == 0 {
			continue
		}
		if f.has_trace_id && traces[i] != f.trace_id {
			continue
		}
		if f.has_str_eq || f.has_i64_gt {
			raw := batch.batch_payload(b, u32(i))
			if f.has_str_eq && !sparse_match_str_eq(raw, f.str_col, f.str_val) {
				continue
			}
			if f.has_i64_gt && !sparse_match_i64_gt(raw, f.i64_col, f.i64_min_exclusive) {
				continue
			}
		}
		matched += 1
	}

	return matched, u64(n)
}
