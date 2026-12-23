package kql

import "base:runtime"
import "core:fmt"
import "core:math/bits"
import "core:mem"
import "core:os"
import "core:strings"
import "core:thread"
import "../batch"
import "../shard"
import "../storage"

@(private)
agg_table_merge :: proc(dst: ^Agg_Table, src: ^Agg_Table) {
	for &gs in src.groups {
		if gs.row_count == 0 {
			continue
		}
		target := agg_table_get_or_create(dst, gs.composite_key, gs.key_parts)
		target.row_count += gs.row_count
		for ag, ai in dst.aggs {
			dslot := &target.slots[ai]
			sslot := &gs.slots[ai]
			switch Agg_Op(ag.op) {
			case .Count:
			case .Sum, .Avg:
				dslot.count += sslot.count
				dslot.sum += sslot.sum
			case .Min:
				if sslot.has_val && (!dslot.has_val || sslot.min_v < dslot.min_v) {
					dslot.min_v = sslot.min_v
					dslot.has_val = true
				}
			case .Max:
				if sslot.has_val && (!dslot.has_val || sslot.max_v > dslot.max_v) {
					dslot.max_v = sslot.max_v
					dslot.has_val = true
				}
			case .Rate:
				dslot.rate_hits += sslot.rate_hits
			case .P50, .P95, .P99, .P999:
				sketch_merge(dslot.sketch, sslot.sketch)
			}
		}
	}
}

@(private)
Seg_Worker_Task :: struct {
	p:                ^Plan_View,
	segs:             []shard.Mapped_Segment,
	vbucket_mask:     u64,
	has_vbucket_mask: bool,
	allocator:        mem.Allocator,
	stats:            shard.Shard_Scan_Stats,
	matched_rows:     u64,
	agg_tbl:          Agg_Table,
	rows_out:         [dynamic]Event_Result_Row,
}

@(private)
scan_segments_worker :: proc(t: ^thread.Thread) {
	task := (^Seg_Worker_Task)(t.data)
	scan_segments_into(
		task.p,
		task.segs,
		task.vbucket_mask,
		task.has_vbucket_mask,
		&task.stats,
		&task.matched_rows,
		&task.agg_tbl,
		&task.rows_out,
		task.allocator,
	)
}

// execute_segments_parallel fans out segment scanning across CPU cores whenever >= 2 segments
// survive header-level time pruning, merging thread-local Agg_Tables (including Log_Sketch) losslessly.
@(private)
execute_segments_parallel :: proc(
	p: ^Plan_View,
	segs: []shard.Mapped_Segment,
	vbucket_mask: u64,
	has_vbucket_mask: bool,
	stats: ^shard.Shard_Scan_Stats,
	matched_rows: ^u64,
	agg_tbl: ^Agg_Table,
	rows_out: ^[dynamic]Event_Result_Row,
	allocator: mem.Allocator,
) {
	if len(segs) == 0 {
		return
	}

	// Count how many segments survive O(1) header time-range pruning before spawning threads.
	has_time := (u16(p.header.flags) & PLAN_FLAG_HAS_TIME_RANGE) != 0
	t_start := i64(p.header.time_start_ns)
	t_end := i64(p.header.time_end_ns)

	active_count := 0
	for &seg in segs {
		hdr := seg.reader.header
		if hdr.row_count > 0 && (!has_time || (hdr.max_ts_ns >= t_start && hdr.min_ts_ns <= t_end)) {
			active_count += 1
		}
	}

	has_point_lookup := false
	for e in p.exprs {
		if Plan_Op(e.op) == .Eq && Field_Kind(e.field_kind) == .Env_Trace {
			has_point_lookup = true
			break
		}
	}

	cores := os.get_processor_core_count()
	if cores < 1 { cores = 1 }
	if cores > 16 { cores = 16 }

	// Fast single-threaded path for 0-1 active segments, 1 core, or Bloom-pruned trace point lookups
	// where thread creation overhead exceeds the <100us sequential scan.
	if active_count < 2 || cores == 1 || len(segs) < 2 || has_point_lookup {
		scan_segments_into(p, segs, vbucket_mask, has_vbucket_mask, stats, matched_rows, agg_tbl, rows_out, allocator)
		return
	}

	n_workers := min(cores, len(segs))
	mode := Result_Mode(p.header.result_mode)

	// Partition segments evenly across workers; execute slice 0 inline on the calling thread
	// and spawn only n_workers - 1 helper threads to minimize thread-creation latency.
	per_worker := (len(segs) + n_workers - 1) / n_workers
	inline_end := min(len(segs), per_worker)

	n_bg := 0
	for w := 1; w < n_workers; w += 1 {
		if w * per_worker < len(segs) {
			n_bg += 1
		}
	}

	worker_alloc := runtime.heap_allocator()
	tasks := make([]Seg_Worker_Task, n_bg, allocator)
	threads := make([]^thread.Thread, n_bg, allocator)
	defer {
		for &tk in tasks {
			if mode == .Aggregate {
				agg_table_destroy(&tk.agg_tbl)
			}
			for r_item in tk.rows_out {
				delete(r_item.attrs_text, tk.allocator)
			}
			delete(tk.rows_out)
		}
		delete(tasks, allocator)
		delete(threads, allocator)
	}

	for bi := 0; bi < n_bg; bi += 1 {
		w := bi + 1
		s0 := w * per_worker
		s1 := min(len(segs), s0 + per_worker)
		tasks[bi] = Seg_Worker_Task {
			p                = p,
			segs             = segs[s0:s1],
			vbucket_mask     = vbucket_mask,
			has_vbucket_mask = has_vbucket_mask,
			allocator        = worker_alloc,
		}
		if mode == .Aggregate {
			tasks[bi].agg_tbl = agg_table_init(p.aggs, worker_alloc)
		}
		if mode == .Rows {
			tasks[bi].rows_out = make([dynamic]Event_Result_Row, 0, 32, worker_alloc)
		}
		if thr := thread.create(scan_segments_worker); thr != nil {
			thr.data = &tasks[bi]
			threads[bi] = thr
			thread.start(thr)
		} else {
			// Thread creation failed; execute slice inline so no data is ever lost or nil-dereferenced.
			scan_segments_into(
				p,
				tasks[bi].segs,
				vbucket_mask,
				has_vbucket_mask,
				&tasks[bi].stats,
				&tasks[bi].matched_rows,
				&tasks[bi].agg_tbl,
				&tasks[bi].rows_out,
				worker_alloc,
			)
		}
	}

	// Execute worker 0's slice directly on the calling thread into the destination accumulators.
	scan_segments_into(p, segs[0:inline_end], vbucket_mask, has_vbucket_mask, stats, matched_rows, agg_tbl, rows_out, allocator)

	// Join background workers and merge partial stats / aggregates / rows.
	for bi := 0; bi < n_bg; bi += 1 {
		if threads[bi] != nil {
			thread.join(threads[bi])
			thread.destroy(threads[bi])
		}

		tk := &tasks[bi]
		stats.segments_pruned += tk.stats.segments_pruned
		stats.segments_scanned += tk.stats.segments_scanned
		stats.granules_total += tk.stats.granules_total
		stats.granules_pruned += tk.stats.granules_pruned
		stats.granules_scanned += tk.stats.granules_scanned
		matched_rows^ += tk.matched_rows

		if mode == .Aggregate {
			agg_table_merge(agg_tbl, &tk.agg_tbl)
		} else if mode == .Rows && len(tk.rows_out) > 0 {
			for r_item in tk.rows_out {
				append(rows_out, Event_Result_Row{
					env        = r_item.env,
					attrs_text = clone_str(r_item.attrs_text, allocator),
				})
			}
		}
	}
}

@(private)
scan_segments_into :: proc(
	p: ^Plan_View,
	segs: []shard.Mapped_Segment,
	vbucket_mask: u64,
	has_vbucket_mask: bool,
	stats: ^shard.Shard_Scan_Stats,
	matched_rows: ^u64,
	agg_tbl: ^Agg_Table,
	rows_out: ^[dynamic]Event_Result_Row,
	allocator: mem.Allocator,
) {
	mode := Result_Mode(p.header.result_mode)
	has_time := (u16(p.header.flags) & PLAN_FLAG_HAS_TIME_RANGE) != 0
	t_start := i64(p.header.time_start_ns)
	t_end := i64(p.header.time_end_ns)
	root_expr := int(i16(p.header.root_expr))
	row_limit := int(u32(p.header.limit))
	filter_vb := has_vbucket_mask && vbucket_mask != max(u64)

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

	max_depth := plan_expr_max_depth(p)
	for &seg in segs {
		scan_single_segment(
			p,
			&seg,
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
	}
}

@(private)
scan_single_segment :: proc(
	p: ^Plan_View,
	seg: ^shard.Mapped_Segment,
	vbucket_mask: u64,
	filter_vb: bool,
	has_time: bool,
	t_start: i64,
	t_end: i64,
	root_expr: int,
	row_limit: int,
	max_depth: int,
	mode: Result_Mode,
	bound: []Bound_Expr,
	grp_parts_buf: []string,
	bucket_bufs: [][32]u8,
	sev_bufs: [][8]u8,
	comp_key_b: ^strings.Builder,
	stats: ^shard.Shard_Scan_Stats,
	matched_rows: ^u64,
	agg_tbl: ^Agg_Table,
	rows_out: ^[dynamic]Event_Result_Row,
	allocator: mem.Allocator,
) {
		r := &seg.reader
		hdr := r.header
		stats.granules_total += hdr.granule_count

		if hdr.row_count == 0 {
			stats.segments_pruned += 1
			return
		}
		if has_time && (hdr.max_ts_ns < t_start || hdr.min_ts_ns > t_end) {
			stats.segments_pruned += 1
			stats.granules_pruned += hdr.granule_count
			return
		}

		bind_exprs_for_segment(p, r, bound, allocator)
		if can_prune_segment(p, bound, root_expr) {
			stats.segments_pruned += 1
			stats.granules_pruned += hdr.granule_count
			return
		}

		grp_col_idx := make([]int, len(p.groups), allocator)
		agg_col_idx := make([]int, len(p.aggs), allocator)
		agg_pres := make([][]u64, len(p.aggs), allocator)
		agg_f64 := make([][]f64, len(p.aggs), allocator)
		rate_masks := make([][MAX_GRANULE_WORDS]u64, len(p.aggs) if mode == .Aggregate else 0, allocator)
		defer {
			delete(grp_col_idx, allocator)
			delete(agg_col_idx, allocator)
			delete(agg_pres, allocator)
			delete(agg_f64, allocator)
			delete(rate_masks, allocator)
		}

		for gspec, gi in p.groups {
			grp_col_idx[gi] = -1
			if Group_Kind(gspec.kind) == .Attr_Str {
				gname := plan_pool_str(p, u32(gspec.key_off), u32(gspec.key_len))
				if ci, found := storage.segment_find_col(r, gname); found {
					grp_col_idx[gi] = ci
				}
			}
		}
		for ag, ai in p.aggs {
			agg_col_idx[ai] = -1
			if Agg_Op(ag.op) != .Count && Agg_Op(ag.op) != .Rate && u32(ag.col_len) > 0 {
				cname := plan_pool_str(p, u32(ag.col_off), u32(ag.col_len))
				if ci, found := storage.segment_find_col(r, cname); found {
					agg_col_idx[ai] = ci
					agg_pres[ai], _ = storage.segment_col_presence(r, ci)
					if batch.Attr_Type(r.col_descs[ci].attr_type) == .Float64 {
						agg_f64[ai], _ = storage.segment_col_f64_values(r, ci)
					}
				}
			}
		}

		// Lazy O(1) dictionary-ID-to-group-index map: populates Agg_Table only for dict IDs
		// that actually match at least one row (avoiding empty phantom groups).
		fast_dict_col := -1
		dict_to_gidx: []u32
		fast_dict_pres: []u64
		fast_dict_offs: []u32
		fast_dict_bytes: []u8
		DICT_UNSEEN :: max(u32)
		if mode == .Aggregate && len(p.groups) == 1 && Group_Kind(p.groups[0].kind) == .Attr_Str {
			ci := grp_col_idx[0]
			if ci >= 0 && batch.Attr_Type(r.col_descs[ci].attr_type) == .String {
				fast_dict_col = ci
				fast_dict_pres, _ = storage.segment_col_presence(r, ci)
				fast_dict_offs, fast_dict_bytes, _ = storage.segment_col_str_dict(r, ci)
				dc := len(fast_dict_offs) - 1
				dict_to_gidx = make([]u32, dc, allocator)
				for d := 0; d < dc; d += 1 {
					dict_to_gidx[d] = DICT_UNSEEN
				}
			}
		}
		defer delete(dict_to_gidx, allocator)

		gc := granule_cache_init(r, max_depth, allocator)
		defer granule_cache_destroy(&gc, allocator)

		seg_scanned_any := false
		for g := 0; g < len(r.granules); g += 1 {
			gm := r.granules[g]
			if has_time && (gm.max_ts_ns < t_start || gm.min_ts_ns > t_end) {
				stats.granules_pruned += 1
				continue
			}
			if can_prune_granule(p, r, bound, g, root_expr) {
				stats.granules_pruned += 1
				continue
			}

			seg_scanned_any = true
			stats.granules_scanned += 1
			r0 := int(gm.row_offset)
			rc := int(gm.row_count)
			granule_cache_reset(&gc, g, r0, rc)
			w_n := gc.words

			sel_buf: [MAX_GRANULE_WORDS]u64
			sel_mask := sel_buf[:w_n]

			if root_expr >= 0 {
				eval_expr_mask(p, r, bound, &gc, root_expr, sel_mask, allocator, 0)
			} else {
				mask_set_all(sel_mask, rc)
			}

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

			if filter_vb {
				sk_slice := r.shard_keys[r0 : r0+rc]
				for w := 0; w < w_n; w += 1 {
					word := sel_mask[w]
					for word != 0 {
						bit := int(bits.count_trailing_zeros(word))
						li := w*64 + bit
						if (vbucket_mask & (u64(1) << storage.vbucket_of(sk_slice[li]))) == 0 {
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
			matched_rows^ += matched_in_gran

			switch mode {
			case .Count:
			case .Aggregate:
				for ag, ai in p.aggs {
					if Agg_Op(ag.op) == .Rate && i32(ag.filter_root) >= 0 {
						eval_expr_mask(p, r, bound, &gc, int(i32(ag.filter_root)), rate_masks[ai][:w_n], allocator, 0)
					}
				}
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

				if fast_dict_col >= 0 && storage.bitset_all_set(fast_dict_pres, r0, rc) {
					dict_ids := gc.col_str[fast_dict_col][:rc]
					agg_all_pres: [32]bool
					for _, ai in p.aggs {
						if ai < 32 && agg_col_idx[ai] >= 0 {
							agg_all_pres[ai] = storage.bitset_all_set(agg_pres[ai], r0, rc)
						}
					}

					resolve_dict_group :: #force_inline proc(
						tbl: ^Agg_Table,
						dmap: []u32,
						offs: []u32,
						dbytes: []u8,
						did: u32,
						ckb: ^strings.Builder,
					) -> ^Group_State {
						gidx := dmap[did]
						if gidx == DICT_UNSEEN {
							dval := storage.segment_col_str_dict_value(offs, dbytes, did)
							part_one := [1]string{dval}
							strings.builder_reset(ckb)
							length_prefixed_key_write(ckb, dval)
							key_str := strings.to_string(ckb^)
							_ = agg_table_get_or_create(tbl, key_str, part_one[:])
							gidx, _ = storage.flat_str_map_get(&tbl.key_map, key_str)
							dmap[did] = gidx
						}
						return &tbl.groups[gidx]
					}

					if matched_in_gran == u64(rc) {
						for li := 0; li < rc; li += 1 {
							gstate := resolve_dict_group(agg_tbl, dict_to_gidx, fast_dict_offs, fast_dict_bytes, dict_ids[li], comp_key_b)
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
									if (ai < 32 && agg_all_pres[ai]) || storage.bitset_get(agg_pres[ai], r0 + li) {
										at := batch.Attr_Type(r.col_descs[ci].attr_type)
										if at == .Int64 {
											agg_slot_add_num(&gstate.slots[ai], aop, f64(gc.col_i64[ci][li]))
										} else if at == .Float64 {
											agg_slot_add_num(&gstate.slots[ai], aop, agg_f64[ai][r0 + li])
										}
									}
								} else if num_val, has_num := extract_segment_num(r, &gc, -1, p, ag, li, r0 + li); has_num {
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
								gstate := resolve_dict_group(agg_tbl, dict_to_gidx, fast_dict_offs, fast_dict_bytes, dict_ids[li], comp_key_b)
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
										if (ai < 32 && agg_all_pres[ai]) || storage.bitset_get(agg_pres[ai], r0 + li) {
											at := batch.Attr_Type(r.col_descs[ci].attr_type)
											if at == .Int64 {
												agg_slot_add_num(&gstate.slots[ai], aop, f64(gc.col_i64[ci][li]))
											} else if at == .Float64 {
												agg_slot_add_num(&gstate.slots[ai], aop, agg_f64[ai][r0 + li])
											}
										}
									} else if num_val, has_num := extract_segment_num(r, &gc, -1, p, ag, li, r0 + li); has_num {
										agg_slot_add_num(&gstate.slots[ai], aop, num_val)
									}
								}
								word &= word - 1
							}
						}
					}
				} else {
					for w := 0; w < w_n; w += 1 {
						word := sel_mask[w]
						for word != 0 {
							bit := int(bits.count_trailing_zeros(word))
							li := w*64 + bit
							abs_row := r0 + li

							strings.builder_reset(comp_key_b)
							for gspec, gi in p.groups {
								part := ""
								switch Group_Kind(gspec.kind) {
								case .Time_Bucket:
									bns := i64(gspec.bucket_ns)
									part = fmt.bprintf(bucket_bufs[gi][:], "%d", (gc.ts_buf[li] / bns) * bns)
								case .Env_Kind:
									part = kind_name(batch.Event_Kind(r.kinds[abs_row]))
								case .Env_Sev:
									part = fmt.bprintf(sev_bufs[gi][:], "%d", r.severities[abs_row])
								case .Attr_Str:
									if ci := grp_col_idx[gi]; ci >= 0 && batch.Attr_Type(r.col_descs[ci].attr_type) == .String {
										pres, _ := storage.segment_col_presence(r, ci)
										if storage.bitset_get(pres, abs_row) {
											offs, bytes, _ := storage.segment_col_str_dict(r, ci)
											part = storage.segment_col_str_dict_value(offs, bytes, gc.col_str[ci][li])
										}
									} else {
										gname := plan_pool_str(p, u32(gspec.key_off), u32(gspec.key_len))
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
								length_prefixed_key_write(comp_key_b, part)
							}

							gstate := agg_table_get_or_create(agg_tbl, strings.to_string(comp_key_b^), grp_parts_buf)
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
								if num_val, has_num := extract_segment_num(r, &gc, agg_col_idx[ai], p, ag, li, abs_row); has_num {
									agg_slot_add_num(&gstate.slots[ai], aop, num_val)
								}
							}
							word &= word - 1
						}
					}
				}

			case .Rows:
				need_all_for_sort := i16(p.header.sort_col_idx) == -2
				if !need_all_for_sort && row_limit > 0 && len(rows_out) >= row_limit {
					continue
				}
				ts_slice := gc_ensure_ts(&gc, r)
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
						append(rows_out, Event_Result_Row{env = env, attrs_text = attrs})
						word &= word - 1
					}
				}
			}
		}

		if seg_scanned_any {
			stats.segments_scanned += 1
		} else {
			stats.segments_pruned += 1
		}
}
