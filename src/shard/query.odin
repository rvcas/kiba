package shard

import "core:strings"
import "../batch"
import "../query"
import "../storage"

// Shard_Scan_Stats reports segment-level, granule-level, and hot memtable query telemetry.
Shard_Scan_Stats :: struct {
	segments_total:        u32,
	segments_pruned:       u32,
	segments_scanned:      u32,
	granules_total:        u32,
	granules_pruned:       u32,
	granules_scanned:      u32,
	memtable_rows_scanned: u64,
	rows_matched:          u64,
}

// shard_scan executes a Segment_Filter seamlessly across all mmap'd .kseg segments
// (pruning whole segments via 64-byte headers first) AND the hot uncommitted memtable.
shard_scan :: proc(s: ^Shard, f: query.Segment_Filter) -> Shard_Scan_Stats {
	out := Shard_Scan_Stats {
		segments_total = u32(len(s.segments)),
	}

	max_gran := int(storage.DEFAULT_GRANULE_ROWS)
	for seg in s.segments {
		if int(seg.reader.header.granule_rows) > max_gran {
			max_gran = int(seg.reader.header.granule_rows)
		}
	}
	scratch := storage.scan_scratch_init(max_gran, s.allocator)
	defer storage.scan_scratch_destroy(&scratch, s.allocator)

	for &seg in s.segments {
		hdr := seg.reader.header
		out.granules_total += hdr.granule_count

		// O(1) segment-level pruning directly from the 64-byte header before touching any granules.
		if f.has_time_range && (hdr.max_ts_ns < f.start_ns || hdr.min_ts_ns > f.end_ns) {
			out.segments_pruned += 1
			out.granules_pruned += hdr.granule_count
			continue
		}

		qst := query.scan_segment(&seg.reader, f, &scratch)
		if qst.granules_scanned == 0 {
			out.segments_pruned += 1
		} else {
			out.segments_scanned += 1
		}
		out.granules_pruned += qst.granules_pruned
		out.granules_scanned += qst.granules_scanned
		out.rows_matched += qst.rows_matched
	}

	// Include hot uncommitted rows sitting in the active SoA memtable.
	mem_matched, mem_scanned := query.scan_batch(&s.memtable, f)
	out.memtable_rows_scanned = mem_scanned
	out.rows_matched += mem_matched

	return out
}

// shard_group_by_str_dict merges dictionary-indexed group-by aggregates across every mmap'd .kseg
// segment plus the hot uncommitted memtable.
shard_group_by_str_dict :: proc(
	s: ^Shard,
	group_col: string,
	metric_col: string,
	allocator := context.allocator,
) -> (
	merged: query.Dict_Group_Agg,
	ok: bool,
) {
	name_map := storage.flat_str_map_init(64, allocator)
	defer storage.flat_str_map_destroy(&name_map)

	names := make([dynamic]string, 0, 32, allocator)
	counts := make([dynamic]u64, 0, 32, allocator)
	sums := make([dynamic]i64, 0, 32, allocator)
	maxs := make([dynamic]i64, 0, 32, allocator)
	defer {
		for nm in names {
			delete(nm, allocator)
		}
		delete(names)
		delete(counts)
		delete(sums)
		delete(maxs)
	}

	max_gran := int(storage.DEFAULT_GRANULE_ROWS)
	for seg in s.segments {
		if int(seg.reader.header.granule_rows) > max_gran {
			max_gran = int(seg.reader.header.granule_rows)
		}
	}
	scratch := storage.scan_scratch_init(max_gran, allocator)
	defer storage.scan_scratch_destroy(&scratch, allocator)

	// 1. Aggregate across all mmap'd .kseg segments.
	for &seg in s.segments {
		seg_agg, aok := query.aggregate_group_by_str_dict(&seg.reader, group_col, metric_col, &scratch, allocator)
		if !aok {
			continue
		}
		defer query.dict_group_agg_destroy(&seg_agg, allocator)

		for gname, gi in seg_agg.group_names {
			if seg_agg.counts[gi] == 0 {
				continue
			}
			idx, existed := storage.flat_str_map_get_or_insert(&name_map, gname, u32(len(names)))
			if !existed {
				cloned := strings.clone(gname, allocator)
				append(&names, cloned)
				// Ensure flat_str_map holds owned string copy, not view into seg_agg/mmap.
				if slot, found := flat_str_map_find_ptr(&name_map, gname); found {
					slot.key = cloned
				}
				append(&counts, seg_agg.counts[gi])
				append(&sums, seg_agg.sums[gi])
				append(&maxs, seg_agg.maxs[gi])
			} else {
				counts[idx] += seg_agg.counts[gi]
				sums[idx] += seg_agg.sums[gi]
				if seg_agg.maxs[gi] > maxs[idx] {
					maxs[idx] = seg_agg.maxs[gi]
				}
			}
		}
	}

	// 2. Fold in hot uncommitted memtable rows.
	mem_n := int(s.memtable.count)
	for i := 0; i < mem_n; i += 1 {
		raw := batch.batch_payload(&s.memtable, u32(i))
		if len(raw) == 0 {
			continue
		}
		has_g := false
		has_m := false
		g_val: string
		m_val: i64

		it := batch.payload_iter_init(raw)
		for f in batch.payload_iter_next(&it) {
			if !has_g && f.key == group_col && f.value.type == .String {
				g_val = f.value.str_val
				has_g = true
			} else if !has_m && f.key == metric_col && f.value.type == .Int64 {
				m_val = f.value.int_val
				has_m = true
			}
		}

		if has_g && has_m {
			idx, existed := storage.flat_str_map_get_or_insert(&name_map, g_val, u32(len(names)))
			if !existed {
				cloned := strings.clone(g_val, allocator)
				append(&names, cloned)
				if slot, found := flat_str_map_find_ptr(&name_map, g_val); found {
					slot.key = cloned
				}
				append(&counts, 1)
				append(&sums, m_val)
				append(&maxs, m_val)
			} else {
				counts[idx] += 1
				sums[idx] += m_val
				if m_val > maxs[idx] {
					maxs[idx] = m_val
				}
			}
		}
	}

	if len(names) == 0 {
		return {}, false
	}

	// Copy finalized slices into Dict_Group_Agg with owned group_names copies.
	out_n := len(names)
	merged.group_names = make([]string, out_n, allocator)
	merged.counts = make([]u64, out_n, allocator)
	merged.sums = make([]i64, out_n, allocator)
	merged.maxs = make([]i64, out_n, allocator)
	merged.owns_names = true
	for i := 0; i < out_n; i += 1 {
		merged.group_names[i] = strings.clone(names[i], allocator)
	}
	copy(merged.counts, counts[:])
	copy(merged.sums, sums[:])
	copy(merged.maxs, maxs[:])
	return merged, true
}

@(private)
flat_str_map_find_ptr :: proc(m: ^storage.Flat_Str_Map, key: string) -> (^storage.Flat_Str_Entry, bool) {
	h := storage.fast_hash_string(key)
	idx := h & m.mask
	for {
		e := &m.entries[idx]
		if e.hash == 0 {
			return nil, false
		}
		if e.hash == h && len(e.key) == len(key) && e.key == key {
			return e, true
		}
		idx = (idx + 1) & m.mask
	}
}
