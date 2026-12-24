package kql

import "core:mem"
import "core:strings"
import "core:sync"
import "../shard"
import "../storage"

@(private)
collect_needed_cols :: proc(
	p: ^Plan_View,
	r: ^storage.Segment_Reader,
	bound: []Bound_Expr,
	allocator: mem.Allocator,
) -> (
	needed_cols: [dynamic]u32,
	need_env_ids: bool,
	need_sparse: bool,
) {
	mode := Result_Mode(p.header.result_mode)
	pc := len(r.col_descs)
	seen := make([]bool, pc, allocator)
	defer delete(seen, allocator)
	needed_cols = make([dynamic]u32, 0, min(pc, 16), allocator)

	mark_col :: proc(seen: []bool, out: ^[dynamic]u32, ci: int) {
		if ci >= 0 && ci < len(seen) && !seen[ci] {
			seen[ci] = true
			append(out, u32(ci))
		}
	}

	if mode == .Rows {
		need_env_ids = true
		need_sparse = true
		for ci := 0; ci < pc; ci += 1 {
			mark_col(seen, &needed_cols, ci)
		}
		return needed_cols, need_env_ids, need_sparse
	}

	for e, idx in p.exprs {
		op := Plan_Op(e.op)
		if op == .And || op == .Or || op == .Not {
			continue
		}
		fk := Field_Kind(e.field_kind)
		if fk == .Env_Trace || fk == .Env_Span {
			need_env_ids = true
			continue
		}
		if fk != .Attr {
			continue
		}
		if bound[idx].col_idx >= 0 {
			mark_col(seen, &needed_cols, bound[idx].col_idx)
		} else {
			need_sparse = true
		}
	}

	if mode == .Aggregate {
		for gspec in p.groups {
			if Group_Kind(gspec.kind) == .Attr_Str {
				gname := plan_pool_str(p, u32(gspec.key_off), u32(gspec.key_len))
				if ci, ok := storage.segment_find_col(r, gname); ok {
					mark_col(seen, &needed_cols, ci)
				} else {
					need_sparse = true
				}
			}
		}
		for ag in p.aggs {
			aop := Agg_Op(ag.op)
			if aop != .Count && aop != .Rate && u32(ag.col_len) > 0 {
				cname := plan_pool_str(p, u32(ag.col_off), u32(ag.col_len))
				if ci, ok := storage.segment_find_col(r, cname); ok {
					mark_col(seen, &needed_cols, ci)
				} else {
					need_sparse = true
				}
			}
		}
	}

	return needed_cols, need_env_ids, need_sparse
}

// execute_cold_segments prunes cold segments via local metadata/blooms/zone-maps first
// (zero HTTP requests when pruned) and hydrates ONLY surviving granule byte ranges into
// the shard's bounded sparse MAP_SHARED LRU cache.
@(private)
execute_cold_segments :: proc(
	p: ^Plan_View,
	s: ^shard.Shard,
	vbucket_mask: u64,
	has_vbucket_mask: bool,
	stats: ^shard.Shard_Scan_Stats,
	matched_rows: ^u64,
	agg_tbl: ^Agg_Table,
	rows_out: ^[dynamic]Event_Result_Row,
	allocator: mem.Allocator,
) {
	if len(s.cold_segments) == 0 {
		return
	}

	mode := Result_Mode(p.header.result_mode)
	has_time := (u16(p.header.flags) & PLAN_FLAG_HAS_TIME_RANGE) != 0
	t_start := i64(p.header.time_start_ns)
	t_end := i64(p.header.time_end_ns)
	root_expr := int(i16(p.header.root_expr))
	row_limit := int(u32(p.header.limit))
	filter_vb := has_vbucket_mask && vbucket_mask != max(u64)
	max_depth := plan_expr_max_depth(p)

	bound := make([]Bound_Expr, len(p.exprs), allocator)
	defer {
		bound_exprs_destroy(bound, allocator)
		delete(bound, allocator)
	}
	grp_parts_buf := make([]string, len(p.groups), allocator)
	defer delete(grp_parts_buf, allocator)
	bucket_bufs := make([][32]u8, len(p.groups), allocator)
	defer delete(bucket_bufs, allocator)
	sev_bufs := make([][8]u8, len(p.groups), allocator)
	defer delete(sev_bufs, allocator)
	comp_key_b := strings.builder_make(0, 128, allocator)
	defer strings.builder_destroy(&comp_key_b)

	surviving := make([dynamic]u32, 0, 16, allocator)
	defer delete(surviving)

	for &cs in s.cold_segments {
		if cs.row_count == 0 {
			stats.segments_pruned += 1
			continue
		}
		// Fast zero-I/O time-range prune.
		if has_time && (cs.max_ts_ns < t_start || cs.min_ts_ns > t_end) {
			stats.segments_pruned += 1
			continue
		}

		// Serialize sparse cache open/hydrate/evict across concurrent readers.
		sync.mutex_lock(&s.cold_mu)
		opened := shard.cold_segment_ensure_meta_open(s, &cs)
		if !opened {
			sync.mutex_unlock(&s.cold_mu)
			continue
		}

		r := &cs.reader
		hdr := r.header
		bind_exprs_for_segment(p, r, bound, allocator)
		if can_prune_segment(p, bound, root_expr) {
			stats.segments_pruned += 1
			stats.granules_total += hdr.granule_count
			stats.granules_pruned += hdr.granule_count
			sync.mutex_unlock(&s.cold_mu)
			continue
		}

		clear(&surviving)
		for g := 0; g < len(r.granules); g += 1 {
			gm := r.granules[g]
			if has_time && (gm.max_ts_ns < t_start || gm.min_ts_ns > t_end) {
				continue
			}
			if can_prune_granule(p, r, bound, g, root_expr) {
				continue
			}
			append(&surviving, u32(g))
		}

		if len(surviving) == 0 {
			stats.segments_pruned += 1
			stats.granules_total += hdr.granule_count
			stats.granules_pruned += hdr.granule_count
			sync.mutex_unlock(&s.cold_mu)
			continue
		}

		needed_cols, need_env_ids, need_sparse := collect_needed_cols(p, r, bound, allocator)
		ranges := storage.segment_needed_ranges(r, cs.file_size, surviving[:], needed_cols[:], need_env_ids, need_sparse, allocator)
		delete(needed_cols)
		hok := shard.cold_segment_hydrate(s, &cs, ranges[:])
		delete(ranges)

		if hok && need_sparse && !storage.segment_has_lz4_sparse(r) && r.dir.sparse_data_len > 0 {
			sp_ranges := storage.segment_sparse_data_ranges(r, cs.file_size, surviving[:], allocator)
			if len(sp_ranges) > 0 {
				hok = shard.cold_segment_hydrate(s, &cs, sp_ranges[:])
			}
			delete(sp_ranges)
		}

		if !hok {
			sync.mutex_unlock(&s.cold_mu)
			continue
		}

		// Execute the exact same vectorized segment scanner against the hydrated sparse mmap!
		temp_seg := shard.Mapped_Segment {
			id     = cs.id,
			level  = cs.level,
			mapped = cs.mapped,
			reader = cs.reader,
		}
		scan_single_segment(
			p,
			&temp_seg,
			vbucket_mask,
			filter_vb,
			has_time,
			t_start,
			t_end,
			root_expr,
			row_limit,
			max_depth,
			mode,
			bound,
			grp_parts_buf,
			bucket_bufs,
			sev_bufs,
			&comp_key_b,
			stats,
			matched_rows,
			agg_tbl,
			rows_out,
			allocator,
		)
		// Run LRU eviction only after this segment's scan completes.
		shard.shard_cold_cache_evict(s)
		sync.mutex_unlock(&s.cold_mu)
	}
}
