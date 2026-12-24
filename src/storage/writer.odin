package storage

import "base:runtime"
import "core:math/bits"
import "core:mem"
import "core:os"
import "core:slice"
import "../batch"

// Write_Options configures dynamic schema-less shredding and granule sizing during flush.
Write_Options :: struct {
	granule_rows:         u32,  // rows per granule (default 8192)
	promote_pct:          u32,  // minimum % of rows containing a key to promote it (default 10)
	max_promoted_cols:    u32,  // cap on promoted columns per segment (default 256)
	trace_bloom_blocks:   u32,  // split-block bloom blocks per granule for trace_id (default 256)
	trigram_bloom_blocks: u32,  // split-block bloom blocks per granule for substring ~= search (default 128)
	str_bloom_blocks:     u16,  // split-block bloom blocks per granule for promoted strings (default 16)
	disable_lz4:          bool, // emit uncompressed v1 sections (flags == 0) when true
}

write_options_default :: proc() -> Write_Options {
	return Write_Options {
		granule_rows         = DEFAULT_GRANULE_ROWS,
		promote_pct          = 10,
		max_promoted_cols    = MAX_PROMOTED_COLS,
		trace_bloom_blocks   = DEFAULT_TRACE_BLOOM_BLOCKS,
		trigram_bloom_blocks = DEFAULT_TRIGRAM_BLOOM_BLOCKS,
		str_bloom_blocks     = DEFAULT_STR_BLOOM_BLOCKS,
		disable_lz4          = false,
	}
}

// Write_Stats reports shredding and compression telemetry from flushing a batch to .kseg.
Write_Stats :: struct {
	row_count:          u64,
	granule_count:      u32,
	promoted_col_count: u32,
	raw_payload_bytes:  u64,
	sparse_tail_bytes:  u64,
	segment_bytes:      u64,
}

@(private)
Sort_Entry :: struct {
	ts:        i64,
	shard_key: u64,
	row_idx:   u32,
}

@(private)
Key_Stats :: struct {
	key:          string,
	count:        u32,
	type_mask:    u8,
	promoted_idx: i32,
}

@(private)
Shred_Column :: struct {
	name:         string,
	attr_type:    batch.Attr_Type,
	presence:     []u64,

	// Type-specialized dense arrays (only the matching one is allocated).
	i64_vals:     []i64,
	f64_vals:     []f64,
	bool_bits:    []u64,
	str_dict_ids: []u32,
	dict_map:     Flat_Str_Map,
	dict_offsets: [dynamic]u32,
	dict_bytes:   [dynamic]u8,
}

@(private)
append_padding :: proc(buf: ^[dynamic]u8, alignment: int) -> u64 {
	aligned := align_up(len(buf), alignment)
	if aligned > len(buf) {
		resize(buf, aligned)
	}
	return u64(aligned)
}

@(private)
append_raw_bytes :: proc(buf: ^[dynamic]u8, ptr: rawptr, byte_len: int) {
	if byte_len <= 0 {
		return
	}
	old_len := len(buf)
	resize(buf, old_len + byte_len)
	mem.copy(&buf[old_len], ptr, byte_len)
}

@(private)
append_slice_aligned :: proc(buf: ^[dynamic]u8, s: []$T, alignment := 64) -> u64 {
	offset := append_padding(buf, alignment)
	if len(s) > 0 {
		append_raw_bytes(buf, raw_data(s), len(s) * size_of(T))
	}
	return offset
}

@(private)
is_zero_trace_id :: #force_inline proc(id: [16]u8) -> bool {
	words := transmute([2]u64)id
	return (words[0] | words[1]) == 0
}

// segment_encode_batch sorts an Event_Batch by (timestamp_ns, shard_key), dynamically shreds
// schema-less payloads into promoted typed SoA columns + a lossless sparse tail, and emits a
// complete self-contained .kseg v1 byte buffer.
segment_encode_batch :: proc(
	b: ^batch.Event_Batch,
	opts := Write_Options{},
	allocator := context.allocator,
) -> (
	out_bytes: [dynamic]u8,
	stats: Write_Stats,
) {
	cfg := opts
	if cfg.granule_rows == 0 {
		cfg.granule_rows = DEFAULT_GRANULE_ROWS
	} else if cfg.granule_rows > DEFAULT_GRANULE_ROWS {
		cfg.granule_rows = DEFAULT_GRANULE_ROWS
	}
	if cfg.max_promoted_cols == 0 {
		cfg.max_promoted_cols = MAX_PROMOTED_COLS
	}
	round_pow2_u32 :: proc(v: u32) -> u32 {
		p: u32 = 1
		for p < v && p < (u32(1) << 30) {
			p <<= 1
		}
		return p
	}
	if cfg.trace_bloom_blocks == 0 {
		cfg.trace_bloom_blocks = DEFAULT_TRACE_BLOOM_BLOCKS
	} else {
		cfg.trace_bloom_blocks = round_pow2_u32(cfg.trace_bloom_blocks)
	}
	if cfg.trigram_bloom_blocks == 0 {
		cfg.trigram_bloom_blocks = DEFAULT_TRIGRAM_BLOOM_BLOCKS
	} else {
		cfg.trigram_bloom_blocks = round_pow2_u32(cfg.trigram_bloom_blocks)
	}
	if cfg.str_bloom_blocks == 0 {
		cfg.str_bloom_blocks = DEFAULT_STR_BLOOM_BLOCKS
	} else {
		cfg.str_bloom_blocks = u16(min(round_pow2_u32(u32(cfg.str_bloom_blocks)), u32(32768)))
	}

	n := int(b.count)
	out_bytes = make([dynamic]u8, 64, max(4096, n*64), allocator)
	if n == 0 {
		hdr := segment_header_make(0, 0, 0, cfg.granule_rows)
		hdr.directory_offset = 64
		dir := Envelope_Directory{}
		append_raw_bytes(&out_bytes, &dir, size_of(Envelope_Directory))
		hdr.checksum = hash64_bytes(out_bytes[64:])
		mem.copy(&out_bytes[0], &hdr, size_of(Segment_Header))
		stats.segment_bytes = u64(len(out_bytes))
		return out_bytes, stats
	}

	// 1. Check monotonic timestamp order; only allocate & sort permutation when out-of-order.
	already_sorted := true
	ts_raw := b.timestamps_ns[:n]
	for i := 1; i < n; i += 1 {
		if ts_raw[i] < ts_raw[i-1] {
			already_sorted = false
			break
		}
	}

	order: []u32
	if !already_sorted {
		order = make([]u32, n, allocator)
		entries := make([]Sort_Entry, n, allocator)
		defer delete(entries, allocator)
		for i := 0; i < n; i += 1 {
			entries[i] = Sort_Entry {
				ts        = b.timestamps_ns[i],
				shard_key = b.shard_keys[i],
				row_idx   = u32(i),
			}
		}
		slice.sort_by_cmp(entries, proc(a, c: Sort_Entry) -> slice.Ordering {
			if a.ts < c.ts {
				return .Less
			}
			if a.ts > c.ts {
				return .Greater
			}
			if a.shard_key < c.shard_key {
				return .Less
			}
			if a.shard_key > c.shard_key {
				return .Greater
			}
			return .Equal
		})
		for e, i in entries {
			order[i] = e.row_idx
		}
	}
	defer if len(order) > 0 {
		delete(order, allocator)
	}

	// 2. Pass 1: Schema discovery across payload arena using cache-resident Flat_Str_Map.
	key_index := flat_str_map_init(128, allocator)
	defer flat_str_map_destroy(&key_index)

	key_stats := make([dynamic]Key_Stats, 0, 64, allocator)
	defer delete(key_stats)

	payload_offsets := b.payload_offsets[:n]
	payload_lengths := b.payload_lengths[:n]
	payload_arena := b.payload_arena[:]
	raw_payload_bytes := u64(len(payload_arena))

	for i := 0; i < n; i += 1 {
		plen := int(payload_lengths[i])
		if plen == 0 {
			continue
		}
		poff := int(payload_offsets[i])
		it := batch.payload_iter_init(payload_arena[poff : poff+plen])
		for f in batch.payload_iter_next(&it) {
			tbit := u8(1) << u8(f.value.type)
			stat_idx, existed := flat_str_map_get_or_insert(&key_index, f.key, u32(len(key_stats)))
			if existed {
				ks := &key_stats[stat_idx]
				ks.count += 1
				ks.type_mask |= tbit
			} else {
				append(
					&key_stats,
					Key_Stats{key = f.key, count = 1, type_mask = tbit, promoted_idx = -1},
				)
			}
		}
	}

	// Select hot, single-type keys for promotion (sorted by frequency descending, capped).
	promote_min := u32(1)
	if cfg.promote_pct > 0 {
		calc := (u64(n) * u64(cfg.promote_pct) + 99) / 100
		if calc > 1 {
			promote_min = u32(calc)
		}
	}

	candidates := make([dynamic]int, 0, len(key_stats), allocator)
	defer delete(candidates)

	for ks, idx in key_stats {
		if ks.count < promote_min {
			continue
		}
		concrete_mask := ks.type_mask & ~u8(1 << u8(batch.Attr_Type.Null))
		if concrete_mask == 0 || (concrete_mask & (concrete_mask - 1)) != 0 {
			continue
		}
		append(&candidates, idx)
	}

	Cand_Sort :: struct {
		stat_idx: int,
		count:    u32,
		key:      string,
	}
	cand_sorted := make([]Cand_Sort, len(candidates), allocator)
	defer delete(cand_sorted, allocator)
	for stat_idx, i in candidates {
		cand_sorted[i] = Cand_Sort {
			stat_idx = stat_idx,
			count    = key_stats[stat_idx].count,
			key      = key_stats[stat_idx].key,
		}
	}
	slice.sort_by_cmp(cand_sorted, proc(a, c: Cand_Sort) -> slice.Ordering {
		if a.count > c.count {
			return .Less
		}
		if a.count < c.count {
			return .Greater
		}
		if a.key < c.key {
			return .Less
		}
		if a.key > c.key {
			return .Greater
		}
		return .Equal
	})

	promoted_count := min(len(cand_sorted), int(cfg.max_promoted_cols))
	cols := make([]Shred_Column, promoted_count, allocator)
	defer {
		for &c in cols {
			delete(c.presence, allocator)
			delete(c.i64_vals, allocator)
			delete(c.f64_vals, allocator)
			delete(c.bool_bits, allocator)
			delete(c.str_dict_ids, allocator)
			flat_str_map_destroy(&c.dict_map)
			delete(c.dict_offsets)
			delete(c.dict_bytes)
		}
		delete(cols, allocator)
	}

	// Build a compact promoted-only Flat_Str_Map mapping key -> promoted_col_idx directly!
	promoted_map := flat_str_map_init(max(32, promoted_count * 2), allocator)
	defer flat_str_map_destroy(&promoted_map)

	pres_words := bitset_words(n)
	for i := 0; i < promoted_count; i += 1 {
		stat_idx := cand_sorted[i].stat_idx
		key_stats[stat_idx].promoted_idx = i32(i)
		ks := key_stats[stat_idx]
		_, _ = flat_str_map_get_or_insert(&promoted_map, ks.key, u32(i))

		concrete_mask := ks.type_mask & ~u8(1 << u8(batch.Attr_Type.Null))
		atype := batch.Attr_Type.String
		if (concrete_mask & (1 << u8(batch.Attr_Type.Bool))) != 0 {
			atype = .Bool
		} else if (concrete_mask & (1 << u8(batch.Attr_Type.Int64))) != 0 {
			atype = .Int64
		} else if (concrete_mask & (1 << u8(batch.Attr_Type.Float64))) != 0 {
			atype = .Float64
		}

		c := &cols[i]
		c.name = ks.key
		c.attr_type = atype
		c.presence = make([]u64, pres_words, allocator)
		switch atype {
		case .Int64:
			c.i64_vals = make([]i64, n, allocator)
		case .Float64:
			c.f64_vals = make([]f64, n, allocator)
		case .Bool:
			c.bool_bits = make([]u64, pres_words, allocator)
		case .String:
			c.str_dict_ids = make([]u32, n, allocator)
			c.dict_map = flat_str_map_init(128, allocator)
			c.dict_offsets = make([dynamic]u32, 1, 65, allocator)
			c.dict_offsets[0] = 0
			c.dict_bytes = make([dynamic]u8, 0, 1024, allocator)
		case .Null:
			unreachable()
		}
	}

	// 3. Envelope views: zero-copy when already_sorted, otherwise gather in sorted order.
	sorted_ts: []i64
	sorted_shards: []u64
	sorted_kinds: []u8
	sorted_sevs: []u8
	sorted_traces: [][16]u8
	sorted_spans: [][8]u8

	if already_sorted {
		sorted_ts = b.timestamps_ns[:n]
		sorted_shards = b.shard_keys[:n]
		sorted_kinds = slice.reinterpret([]u8, b.kinds[:n])
		sorted_sevs = b.severities[:n]
		sorted_traces = b.trace_ids[:n]
		sorted_spans = b.span_ids[:n]
	} else {
		sorted_ts = make([]i64, n, allocator)
		sorted_shards = make([]u64, n, allocator)
		sorted_kinds = make([]u8, n, allocator)
		sorted_sevs = make([]u8, n, allocator)
		sorted_traces = make([][16]u8, n, allocator)
		sorted_spans = make([][8]u8, n, allocator)
		for row := 0; row < n; row += 1 {
			src_idx := order[row]
			sorted_ts[row] = b.timestamps_ns[src_idx]
			sorted_shards[row] = b.shard_keys[src_idx]
			sorted_kinds[row] = u8(b.kinds[src_idx])
			sorted_sevs[row] = b.severities[src_idx]
			sorted_traces[row] = b.trace_ids[src_idx]
			sorted_spans[row] = b.span_ids[src_idx]
		}
	}
	defer if !already_sorted {
		delete(sorted_ts, allocator)
		delete(sorted_shards, allocator)
		delete(sorted_kinds, allocator)
		delete(sorted_sevs, allocator)
		delete(sorted_traces, allocator)
		delete(sorted_spans, allocator)
	}

	gran_rows := int(cfg.granule_rows)
	gran_count := (n + gran_rows - 1) / gran_rows
	tri_bpg := int(cfg.trigram_bloom_blocks)
	trigram_blooms := make([]Bloom_Block, gran_count * tri_bpg, allocator)
	defer delete(trigram_blooms, allocator)
	any_trigrams := false

	// Pass 2: Materialize promoted SoA columns and sparse tail lane.
	sparse_offsets := make([]u32, n+1, allocator)
	sparse_data := make([dynamic]u8, 0, max(64, int(raw_payload_bytes)/16), allocator)
	defer {
		delete(sparse_offsets, allocator)
		delete(sparse_data)
	}

	sparse_pb := batch.payload_builder_init(128, allocator)
	defer batch.payload_builder_destroy(&sparse_pb)

	for row := 0; row < n; row += 1 {
		src_idx := u32(row) if already_sorted else order[row]
		sparse_offsets[row] = u32(len(sparse_data))

		plen := int(payload_lengths[src_idx])
		if plen == 0 {
			continue
		}
		poff := int(payload_offsets[src_idx])

		has_sparse := false
		it := batch.payload_iter_init(payload_arena[poff : poff+plen])
		for f in batch.payload_iter_next(&it) {
			if f.value.type != .Null {
				if pidx, ok := flat_str_map_get(&promoted_map, f.key); ok {
					c := &cols[pidx]
					bitset_set(c.presence, row)
					switch c.attr_type {
					case .Int64:
						c.i64_vals[row] = f.value.int_val
					case .Float64:
						c.f64_vals[row] = f.value.float_val
					case .Bool:
						if f.value.bool_val {
							bitset_set(c.bool_bits, row)
						} else {
							bitset_clear(c.bool_bits, row)
						}
					case .String:
						next_id := u32(len(c.dict_offsets) - 1)
						did, existed := flat_str_map_get_or_insert(&c.dict_map, f.value.str_val, next_id)
						if !existed {
							if len(f.value.str_val) > 0 {
								append(&c.dict_bytes, ..transmute([]u8)f.value.str_val)
							}
							append(&c.dict_offsets, u32(len(c.dict_bytes)))
						}
						c.str_dict_ids[row] = did
					case .Null:
						unreachable()
					}
					continue
				}
			}

			if f.value.type == .String && tri_bpg > 0 && len(f.value.str_val) >= 3 {
				g := row / gran_rows
				if bloom_insert_trigrams(trigram_blooms[g*tri_bpg : (g+1)*tri_bpg], f.value.str_val) {
					any_trigrams = true
				}
			}
			if !has_sparse {
				batch.payload_builder_reset(&sparse_pb)
				has_sparse = true
			}
			batch.payload_put_value(&sparse_pb, f.key, f.value)
		}

		if has_sparse {
			rec := batch.payload_builder_bytes(&sparse_pb)
			append(&sparse_data, ..rec)
		}
	}
	sparse_offsets[n] = u32(len(sparse_data))

	// Check whether any non-zero trace ID exists in this segment.
	any_traces := false
	for r := 0; r < n; r += 1 {
		if !is_zero_trace_id(sorted_traces[r]) {
			any_traces = true
			break
		}
	}

	// 4. Encode granule metadata, SIMD delta+bitpacked timestamps, and trace_id bloom filters.
	gran_metas := make([]Granule_Meta, gran_count, allocator)
	defer delete(gran_metas, allocator)

	trace_bloom_bpg := cfg.trace_bloom_blocks if any_traces else u32(0)
	trace_blooms := make([]Bloom_Block, gran_count * int(trace_bloom_bpg), allocator)
	defer delete(trace_blooms, allocator)

	scratch_u64 := make([]u64, gran_rows, allocator)
	defer delete(scratch_u64, allocator)

	for g := 0; g < gran_count; g += 1 {
		r0 := g * gran_rows
		r1 := min(n, r0 + gran_rows)
		rc := r1 - r0

		kind_mask: u32 = 0
		min_sev: u8 = 255
		max_sev: u8 = 0
		has_tr: u8 = 0

		g_bloom: []Bloom_Block
		if trace_bloom_bpg > 0 {
			b0 := g * int(trace_bloom_bpg)
			g_bloom = trace_blooms[b0:b0+int(trace_bloom_bpg)]
		}

		for r := r0; r < r1; r += 1 {
			kind_mask |= u32(1) << (sorted_kinds[r] & 31)
			sv := sorted_sevs[r]
			if sv < min_sev {
				min_sev = sv
			}
			if sv > max_sev {
				max_sev = sv
			}
			if trace_bloom_bpg > 0 {
				words := transmute([2]u64)sorted_traces[r]
				if (words[0] | words[1]) != 0 {
					has_tr = 1
					// Fast inline 16-byte hash directly from the two 64-bit trace words!
					th := hash64_mix(words[0] ~ hash64_mix(words[1] + 0x9e3779b97f4a7c15))
					bloom_insert(g_bloom, th)
				}
			}
		}

		ts_off := append_padding(&out_bytes, 8)
		ts_granule_encode(sorted_ts[r0:r1], scratch_u64[:rc], &out_bytes)
		ts_len := u32(u64(len(out_bytes)) - ts_off)

		gran_metas[g] = Granule_Meta {
			row_offset      = u32(r0),
			row_count       = u32(rc),
			min_ts_ns       = sorted_ts[r0],
			max_ts_ns       = sorted_ts[r1-1],
			ts_block_offset = ts_off,
			ts_block_len    = ts_len,
			kind_mask       = kind_mask,
			min_severity    = min_sev,
			max_severity    = max_sev,
			has_traces      = has_tr,
		}
	}

	// Write envelope arrays and granule indexes (64-byte aligned for mmap/SIMD).
	dir := Envelope_Directory{}
	dir.granule_meta_offset = append_slice_aligned(&out_bytes, gran_metas, 64)
	dir.trace_bloom_blocks_per_gran = trace_bloom_bpg
	if len(trace_blooms) > 0 {
		dir.trace_bloom_offset = append_slice_aligned(&out_bytes, trace_blooms, 64)
	}
	dir.shard_keys_offset = append_slice_aligned(&out_bytes, sorted_shards, 64)
	dir.kinds_offset = append_slice_aligned(&out_bytes, sorted_kinds, 64)
	dir.severities_offset = append_slice_aligned(&out_bytes, sorted_sevs, 64)
	dir.trace_ids_offset = append_slice_aligned(&out_bytes, sorted_traces, 64)
	dir.span_ids_offset = append_slice_aligned(&out_bytes, sorted_spans, 64)

	// 5. Encode promoted dynamic columns with per-granule indexes & SIMD-BP256 compression.
	col_descs := make([]Promoted_Col_Desc, promoted_count, allocator)
	defer delete(col_descs, allocator)

	key_names_blob := make([dynamic]u8, 0, promoted_count*16, allocator)
	defer delete(key_names_blob)

	seg_flags: u16 = 0
	if !cfg.disable_lz4 {
		seg_flags = KSEG_FLAG_LZ4_SPARSE | KSEG_FLAG_LZ4_STR_DICT | KSEG_FLAG_LZ4_F64
	}
	lz4_scratch := make([dynamic]u8, 0, 0, allocator)
	tmp_block := make([dynamic]u8, 0, 0, allocator)
	defer {
		delete(lz4_scratch)
		delete(tmp_block)
	}

	for &c, ci in cols {
		desc := Promoted_Col_Desc {
			name_offset = u32(len(key_names_blob)),
			name_len    = u32(len(c.name)),
			attr_type   = u8(c.attr_type),
		}
		if len(c.name) > 0 {
			append(&key_names_blob, ..transmute([]u8)c.name)
		}

		desc.presence_offset = append_slice_aligned(&out_bytes, c.presence, 64)

		switch c.attr_type {
		case .Int64:
			zones := make([]I64_Zone_Map, gran_count, allocator)
			blocks := make([]Block_Ref, gran_count, allocator)
			defer {
				delete(zones, allocator)
				delete(blocks, allocator)
			}

			for g := 0; g < gran_count; g += 1 {
				r0 := g * gran_rows
				r1 := min(n, r0 + gran_rows)
				rc := r1 - r0
				all_pres := bitset_all_set(c.presence, r0, rc)

				zmin := max(i64)
				zmax := min(i64)
				has_v: u8 = 0
				if all_pres {
					has_v = 1
					vals := c.i64_vals[r0:r1]
					zmin = vals[0]
					zmax = vals[0]
					for v in vals[1:] {
						if v < zmin {
							zmin = v
						}
						if v > zmax {
							zmax = v
						}
					}
				} else {
					for r := r0; r < r1; r += 1 {
						if bitset_get(c.presence, r) {
							v := c.i64_vals[r]
							if v < zmin {
								zmin = v
							}
							if v > zmax {
								zmax = v
							}
							has_v = 1
						}
					}
					if has_v != 0 {
						for r := r0; r < r1; r += 1 {
							if !bitset_get(c.presence, r) {
								c.i64_vals[r] = zmin
							}
						}
					}
				}
				zones[g] = I64_Zone_Map{min_val = zmin, max_val = zmax, has_vals = has_v}

				boff := append_padding(&out_bytes, 8)
				for_i64_granule_encode(c.i64_vals[r0:r1], scratch_u64[:rc], &out_bytes)
				blen := u32(u64(len(out_bytes)) - boff)
				blocks[g] = Block_Ref{offset = boff, len = blen}
			}

			desc.granule_index_offset = append_slice_aligned(&out_bytes, zones, 64)
			desc.block_index_offset = append_slice_aligned(&out_bytes, blocks, 64)

		case .Float64:
			zones := make([]F64_Zone_Map, gran_count, allocator)
			defer delete(zones, allocator)

			for g := 0; g < gran_count; g += 1 {
				r0 := g * gran_rows
				r1 := min(n, r0 + gran_rows)
				zmin: f64 = 0
				zmax: f64 = 0
				has_v: u8 = 0
				all_present := bitset_all_set(c.presence, r0, r1 - r0)
				for r := r0; r < r1; r += 1 {
					if !all_present && !bitset_get(c.presence, r) {
						continue
					}
					v := c.f64_vals[r]
					if v != v { // NaN check without extra import
						continue
					}
					if has_v == 0 {
						zmin = v
						zmax = v
						has_v = 1
					} else {
						if v < zmin {
							zmin = v
						}
						if v > zmax {
							zmax = v
						}
					}
				}
				zones[g] = F64_Zone_Map{min_val = zmin, max_val = zmax, has_vals = has_v}
			}

			desc.granule_index_offset = append_slice_aligned(&out_bytes, zones, 64)
			if (seg_flags & KSEG_FLAG_LZ4_F64) != 0 {
				blocks := make([]Block_Ref, gran_count, allocator)
				defer delete(blocks, allocator)
				for g := 0; g < gran_count; g += 1 {
					r0 := g * gran_rows
					r1 := min(n, r0 + gran_rows)
					rc := r1 - r0
					raw_n := rc * 8
					if len(tmp_block) < raw_n {
						resize(&tmp_block, raw_n)
					}
					f64_shuffle_encode(c.f64_vals[r0:r1], tmp_block[:raw_n])
					boff := append_padding(&out_bytes, 8)
					_ = block_compress_framed(tmp_block[:raw_n], &out_bytes, &lz4_scratch, 64)
					blen := u32(u64(len(out_bytes)) - boff)
					blocks[g] = Block_Ref{offset = boff, len = blen}
				}
				desc.block_index_offset = append_slice_aligned(&out_bytes, blocks, 64)
				desc.data_offset = 0
			} else {
				desc.data_offset = append_slice_aligned(&out_bytes, c.f64_vals, 64)
			}

		case .Bool:
			desc.data_offset = append_slice_aligned(&out_bytes, c.bool_bits, 64)

		case .String:
			dict_count := u32(len(c.dict_offsets) - 1)
			desc.dict_count = dict_count
			bw := bit_width_u32(dict_count - 1) if dict_count > 1 else u8(0)
			desc.dict_bit_width = bw
			bpg := cfg.str_bloom_blocks
			desc.bloom_blocks_per_gran = bpg

			blooms := make([]Bloom_Block, gran_count * int(bpg), allocator)
			blocks := make([]Block_Ref, gran_count, allocator)
			defer {
				delete(blooms, allocator)
				delete(blocks, allocator)
			}

			// Deduplicate per-granule bloom inserts when dict_count <= 4096 (512B L1 stack bitset!).
			use_seen := dict_count <= 4096
			seen_words := int((dict_count + 63) / 64)
			seen_bits: [64]u64

			for g := 0; g < gran_count; g += 1 {
				r0 := g * gran_rows
				r1 := min(n, r0 + gran_rows)
				rc := r1 - r0
				g_bloom := blooms[g*int(bpg):(g+1)*int(bpg)]
				g_tri: []Bloom_Block
				if tri_bpg > 0 {
					g_tri = trigram_blooms[g*tri_bpg : (g+1)*tri_bpg]
				}
				all_pres := bitset_all_set(c.presence, r0, rc)

				if use_seen {
					for sw := 0; sw < seen_words; sw += 1 {
						seen_bits[sw] = 0
					}
					ids := c.str_dict_ids[r0:r1]
					if all_pres {
						for did in ids {
							seen_bits[did >> 6] |= u64(1) << (did & 63)
						}
					} else {
						for i := 0; i < rc; i += 1 {
							if bitset_get(c.presence, r0 + i) {
								did := ids[i]
								seen_bits[did >> 6] |= u64(1) << (did & 63)
							}
						}
					}
					for sw := 0; sw < seen_words; sw += 1 {
						w := seen_bits[sw]
						for w != 0 {
							bit := u32(bits.count_trailing_zeros(w))
							did := u32(sw * 64) + bit
							bloom_insert(g_bloom, hash64_mix(u64(did)))
							if len(g_tri) > 0 {
								s0 := c.dict_offsets[did]
								s1 := c.dict_offsets[did+1]
								if s1 - s0 >= 3 {
									if bloom_insert_trigrams(g_tri, string(c.dict_bytes[s0:s1])) {
										any_trigrams = true
									}
								}
							}
							w &= w - 1
						}
					}
				} else {
					for r := r0; r < r1; r += 1 {
						if all_pres || bitset_get(c.presence, r) {
							did := c.str_dict_ids[r]
							bloom_insert(g_bloom, hash64_mix(u64(did)))
							if len(g_tri) > 0 {
								s0 := c.dict_offsets[did]
								s1 := c.dict_offsets[did+1]
								if s1 - s0 >= 3 {
									if bloom_insert_trigrams(g_tri, string(c.dict_bytes[s0:s1])) {
										any_trigrams = true
									}
								}
							}
						}
					}
				}

				boff := append_padding(&out_bytes, 8)
				packed_len := bitpack_byte_len(rc, bw)
				if packed_len > 0 {
					old_len := len(out_bytes)
					resize(&out_bytes, old_len + packed_len)
					bitpack_u32_encode(c.str_dict_ids[r0:r1], bw, out_bytes[old_len:old_len+packed_len])
				}
				blocks[g] = Block_Ref{offset = boff, len = u32(packed_len)}
			}

			desc.granule_index_offset = append_slice_aligned(&out_bytes, blooms, 64)
			desc.block_index_offset = append_slice_aligned(&out_bytes, blocks, 64)
			desc.data_offset = append_slice_aligned(&out_bytes, c.dict_offsets[:], 64)
			if (seg_flags & KSEG_FLAG_LZ4_STR_DICT) != 0 {
				aux_off := append_padding(&out_bytes, 8)
				_ = block_compress_framed(c.dict_bytes[:], &out_bytes, &lz4_scratch, 256)
				desc.aux_offset = aux_off
				desc.aux_len = u64(len(out_bytes)) - aux_off
			} else {
				desc.aux_offset = append_slice_aligned(&out_bytes, c.dict_bytes[:], 64)
				desc.aux_len = u64(len(c.dict_bytes))
			}

		case .Null:
			unreachable()
		}

		col_descs[ci] = desc
	}

	// 6. Write per-granule trigram blooms, sparse tail lane, column descriptors, key names, and Envelope_Directory.
	if any_trigrams && tri_bpg > 0 {
		dir.trigram_bloom_blocks_per_gran = u32(tri_bpg)
		dir.trigram_bloom_offset = append_slice_aligned(&out_bytes, trigram_blooms, 64)
	}
	sparse_tail_disk_bytes: u64 = 0
	if (seg_flags & KSEG_FLAG_LZ4_SPARSE) != 0 {
		sparse_blocks := make([]Block_Ref, gran_count, allocator)
		defer delete(sparse_blocks, allocator)
		for g := 0; g < gran_count; g += 1 {
			r0 := g * gran_rows
			r1 := min(n, r0 + gran_rows)
			rc := r1 - r0
			sp0 := sparse_offsets[r0]
			sp1 := sparse_offsets[r1]
			if sp1 == sp0 {
				sparse_blocks[g] = Block_Ref{}
				continue
			}
			offs_bytes := (rc + 1) * 4
			data_bytes := int(sp1 - sp0)
			raw_n := offs_bytes + data_bytes
			if len(tmp_block) < raw_n {
				resize(&tmp_block, raw_n)
			}
			local_offs := slice.reinterpret([]u32, tmp_block[:offs_bytes])
			for i := 0; i <= rc; i += 1 {
				local_offs[i] = sparse_offsets[r0 + i] - sp0
			}
			if data_bytes > 0 {
				mem.copy(&tmp_block[offs_bytes], &sparse_data[sp0], data_bytes)
			}
			boff := append_padding(&out_bytes, 8)
			_ = block_compress_framed(tmp_block[:raw_n], &out_bytes, &lz4_scratch, 64)
			blen := u32(u64(len(out_bytes)) - boff)
			sparse_blocks[g] = Block_Ref{offset = boff, len = blen}
			sparse_tail_disk_bytes += u64(blen)
		}
		dir.sparse_offsets_offset = append_slice_aligned(&out_bytes, sparse_blocks, 64)
		dir.sparse_data_offset = 0
		dir.sparse_data_len = sparse_tail_disk_bytes
	} else {
		dir.sparse_offsets_offset = append_slice_aligned(&out_bytes, sparse_offsets, 64)
		dir.sparse_data_offset = append_slice_aligned(&out_bytes, sparse_data[:], 64)
		dir.sparse_data_len = u64(len(sparse_data))
		sparse_tail_disk_bytes = u64(len(sparse_data))
	}

	dir.col_descs_offset = append_slice_aligned(&out_bytes, col_descs, 64)
	dir.key_names_offset = append_slice_aligned(&out_bytes, key_names_blob[:], 64)
	dir.key_names_len = u64(len(key_names_blob))

	dir_offset := append_padding(&out_bytes, 64)
	append_raw_bytes(&out_bytes, &dir, size_of(Envelope_Directory))

	// 7. Finalize 64-byte header with 4-way striped integrity checksum over the segment body.
	hdr := Segment_Header {
		magic              = KSEG_MAGIC,
		version            = KSEG_FORMAT_VERSION,
		flags              = seg_flags,
		row_count          = u64(n),
		min_ts_ns          = sorted_ts[0],
		max_ts_ns          = sorted_ts[n-1],
		directory_offset   = dir_offset,
		granule_rows       = cfg.granule_rows,
		granule_count      = u32(gran_count),
		promoted_col_count = u32(promoted_count),
		checksum           = hash64_bytes(out_bytes[64:]),
	}
	mem.copy(&out_bytes[0], &hdr, size_of(Segment_Header))

	// Guarantee 64-byte cache-line alignment on the returned .kseg buffer even when backed
	// by byte-granular allocators (e.g. rollback stack / test tracking allocator).
	if len(out_bytes) > 0 && (uintptr(raw_data(out_bytes)) & 63) != 0 {
		aligned, aerr := mem.alloc_bytes_non_zeroed(len(out_bytes), 64, allocator)
		if aerr == nil {
			mem.copy(raw_data(aligned), raw_data(out_bytes), len(out_bytes))
			delete(out_bytes)
			out_bytes = transmute([dynamic]u8)runtime.Raw_Dynamic_Array {
				data      = raw_data(aligned),
				len       = len(aligned),
				cap       = len(aligned),
				allocator = allocator,
			}
		}
	}

	stats = Write_Stats {
		row_count          = u64(n),
		granule_count      = u32(gran_count),
		promoted_col_count = u32(promoted_count),
		raw_payload_bytes  = raw_payload_bytes,
		sparse_tail_bytes  = sparse_tail_disk_bytes,
		segment_bytes      = u64(len(out_bytes)),
	}
	return out_bytes, stats
}

// segment_write_file writes an encoded .kseg buffer to path.
segment_write_file :: proc(path: string, data: []u8) -> bool {
	return os.write_entire_file(path, data) == nil
}
