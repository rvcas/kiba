package storage

import "core:mem"
import "core:os"
import "core:slice"
import "../batch"

// Write_Options configures dynamic schema-less shredding and granule sizing during flush.
Write_Options :: struct {
	granule_rows:       u32, // rows per granule (default 8192)
	promote_pct:        u32, // minimum % of rows containing a key to promote it (default 10)
	max_promoted_cols:  u32, // cap on promoted columns per segment (default 256)
	trace_bloom_blocks: u32, // split-block bloom blocks per granule for trace_id (default 256)
	str_bloom_blocks:   u16, // split-block bloom blocks per granule for promoted strings (default 16)
}

write_options_default :: proc() -> Write_Options {
	return Write_Options {
		granule_rows       = DEFAULT_GRANULE_ROWS,
		promote_pct        = 10,
		max_promoted_cols  = MAX_PROMOTED_COLS,
		trace_bloom_blocks = DEFAULT_TRACE_BLOOM_BLOCKS,
		str_bloom_blocks   = DEFAULT_STR_BLOOM_BLOCKS,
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
	dict_map:     map[string]u32,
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
	}
	if cfg.max_promoted_cols == 0 {
		cfg.max_promoted_cols = MAX_PROMOTED_COLS
	}
	if cfg.trace_bloom_blocks == 0 {
		cfg.trace_bloom_blocks = DEFAULT_TRACE_BLOOM_BLOCKS
	}
	if cfg.str_bloom_blocks == 0 {
		cfg.str_bloom_blocks = DEFAULT_STR_BLOOM_BLOCKS
	}

	n := int(b.count)
	out_bytes = make([dynamic]u8, 64, max(4096, n*32), allocator)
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

	// 1. Build sorted row permutation (zero-cost O(n) skip if already monotonic by timestamp).
	order := make([]u32, n, allocator)
	defer delete(order, allocator)

	already_sorted := true
	for i := 1; i < n; i += 1 {
		if b.timestamps_ns[i] < b.timestamps_ns[i-1] {
			already_sorted = false
			break
		}
	}

	if already_sorted {
		for i := 0; i < n; i += 1 {
			order[i] = u32(i)
		}
	} else {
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

	// 2. Pass 1: Schema discovery across payload arena (linear scan, zero per-row allocs).
	key_index := make(map[string]int, 64, allocator)
	defer delete(key_index)

	key_stats := make([dynamic]Key_Stats, 0, 64, allocator)
	defer delete(key_stats)

	raw_payload_bytes: u64 = 0
	for i := 0; i < n; i += 1 {
		raw := batch.batch_payload(b, order[i])
		raw_payload_bytes += u64(len(raw))
		if len(raw) == 0 {
			continue
		}
		it := batch.payload_iter_init(raw)
		for f in batch.payload_iter_next(&it) {
			tbit := u8(1) << u8(f.value.type)
			if idx, ok := key_index[f.key]; ok {
				key_stats[idx].count += 1
				key_stats[idx].type_mask |= tbit
			} else {
				new_idx := len(key_stats)
				key_index[f.key] = new_idx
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
		// Promote keys with a single concrete non-null type (Null allowed alongside a type).
		concrete_mask := ks.type_mask & ~u8(1 << u8(batch.Attr_Type.Null))
		if concrete_mask == 0 || (concrete_mask & (concrete_mask - 1)) != 0 {
			continue
		}
		append(&candidates, idx)
	}

	// Deterministic selection: sort candidates by (count desc, key asc).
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
			delete(c.dict_map)
			delete(c.dict_offsets)
			delete(c.dict_bytes)
		}
		delete(cols, allocator)
	}

	pres_words := bitset_words(n)
	for i := 0; i < promoted_count; i += 1 {
		stat_idx := cand_sorted[i].stat_idx
		key_stats[stat_idx].promoted_idx = i32(i)
		ks := key_stats[stat_idx]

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
			c.dict_map = make(map[string]u32, 64, allocator)
			c.dict_offsets = make([dynamic]u32, 1, 65, allocator)
			c.dict_offsets[0] = 0
			c.dict_bytes = make([dynamic]u8, 0, 1024, allocator)
		case .Null:
			unreachable()
		}
	}

	// 3. Pass 2: Materialize sorted envelope arrays, promoted SoA columns, and sparse tail lane.
	sorted_ts := make([]i64, n, allocator)
	sorted_shards := make([]u64, n, allocator)
	sorted_kinds := make([]u8, n, allocator)
	sorted_sevs := make([]u8, n, allocator)
	sorted_traces := make([][16]u8, n, allocator)
	sorted_spans := make([][8]u8, n, allocator)
	defer {
		delete(sorted_ts, allocator)
		delete(sorted_shards, allocator)
		delete(sorted_kinds, allocator)
		delete(sorted_sevs, allocator)
		delete(sorted_traces, allocator)
		delete(sorted_spans, allocator)
	}

	sparse_offsets := make([]u32, n+1, allocator)
	sparse_data := make([dynamic]u8, 0, max(64, int(raw_payload_bytes)/8), allocator)
	defer {
		delete(sparse_offsets, allocator)
		delete(sparse_data)
	}

	sparse_pb := batch.payload_builder_init(128, allocator)
	defer batch.payload_builder_destroy(&sparse_pb)

	any_traces := false

	for row := 0; row < n; row += 1 {
		src_idx := order[row]
		sorted_ts[row] = b.timestamps_ns[src_idx]
		sorted_shards[row] = b.shard_keys[src_idx]
		sorted_kinds[row] = u8(b.kinds[src_idx])
		sorted_sevs[row] = b.severities[src_idx]
		tid := b.trace_ids[src_idx]
		sorted_traces[row] = tid
		if !is_zero_trace_id(tid) {
			any_traces = true
		}
		sorted_spans[row] = b.span_ids[src_idx]

		sparse_offsets[row] = u32(len(sparse_data))
		raw := batch.batch_payload(b, src_idx)
		if len(raw) == 0 {
			continue
		}

		batch.payload_builder_reset(&sparse_pb)
		it := batch.payload_iter_init(raw)
		for f in batch.payload_iter_next(&it) {
			if stat_idx, ok := key_index[f.key]; ok {
				pidx := key_stats[stat_idx].promoted_idx
				if pidx >= 0 && f.value.type != .Null {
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
						}
					case .String:
						if did, exists := c.dict_map[f.value.str_val]; exists {
							c.str_dict_ids[row] = did
						} else {
							new_id := u32(len(c.dict_offsets) - 1)
							if len(f.value.str_val) > 0 {
								append(&c.dict_bytes, ..transmute([]u8)f.value.str_val)
							}
							append(&c.dict_offsets, u32(len(c.dict_bytes)))
							// Key in dict_map points to immutable payload_arena slice (lives across this proc).
							c.dict_map[f.value.str_val] = new_id
							c.str_dict_ids[row] = new_id
						}
					case .Null:
						unreachable()
					}
					continue
				}
			}
			// Non-promoted or explicit null field goes losslessly into the sparse tail lane.
			batch.payload_put_value(&sparse_pb, f.key, f.value)
		}

		if sparse_pb.field_count > 0 {
			rec := batch.payload_builder_bytes(&sparse_pb)
			append(&sparse_data, ..rec)
		}
	}
	sparse_offsets[n] = u32(len(sparse_data))

	// 4. Encode granule metadata, delta+bitpacked timestamps, and trace_id bloom filters.
	gran_rows := int(cfg.granule_rows)
	gran_count := (n + gran_rows - 1) / gran_rows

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
			if trace_bloom_bpg > 0 && !is_zero_trace_id(sorted_traces[r]) {
				has_tr = 1
				tid := sorted_traces[r]
				bloom_insert(g_bloom, hash64_bytes(tid[:]))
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

	// 5. Encode promoted dynamic columns with per-granule indexes & SIMD-friendly compression.
	col_descs := make([]Promoted_Col_Desc, promoted_count, allocator)
	defer delete(col_descs, allocator)

	key_names_blob := make([dynamic]u8, 0, promoted_count*16, allocator)
	defer delete(key_names_blob)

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

				zmin := max(i64)
				zmax := min(i64)
				has_v: u8 = 0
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
				zones[g] = I64_Zone_Map{min_val = zmin, max_val = zmax, has_vals = has_v}

				// Normalize absent rows to zmin so FOR bit-width stays minimal!
				if has_v != 0 {
					for r := r0; r < r1; r += 1 {
						if !bitset_get(c.presence, r) {
							c.i64_vals[r] = zmin
						}
					}
				}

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
				for r := r0; r < r1; r += 1 {
					if bitset_get(c.presence, r) {
						v := c.f64_vals[r]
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
				}
				zones[g] = F64_Zone_Map{min_val = zmin, max_val = zmax, has_vals = has_v}
			}

			desc.granule_index_offset = append_slice_aligned(&out_bytes, zones, 64)
			desc.data_offset = append_slice_aligned(&out_bytes, c.f64_vals, 64)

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

			for g := 0; g < gran_count; g += 1 {
				r0 := g * gran_rows
				r1 := min(n, r0 + gran_rows)
				rc := r1 - r0
				g_bloom := blooms[g*int(bpg):(g+1)*int(bpg)]

				for r := r0; r < r1; r += 1 {
					if bitset_get(c.presence, r) {
						bloom_insert(g_bloom, hash64_mix(u64(c.str_dict_ids[r])))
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
			desc.aux_offset = append_slice_aligned(&out_bytes, c.dict_bytes[:], 64)
			desc.aux_len = u64(len(c.dict_bytes))

		case .Null:
			unreachable()
		}

		col_descs[ci] = desc
	}

	// 6. Write sparse tail lane, column descriptors, key names, and Envelope_Directory.
	dir.sparse_offsets_offset = append_slice_aligned(&out_bytes, sparse_offsets, 64)
	dir.sparse_data_offset = append_slice_aligned(&out_bytes, sparse_data[:], 64)
	dir.sparse_data_len = u64(len(sparse_data))

	dir.col_descs_offset = append_slice_aligned(&out_bytes, col_descs, 64)
	dir.key_names_offset = append_slice_aligned(&out_bytes, key_names_blob[:], 64)
	dir.key_names_len = u64(len(key_names_blob))

	dir_offset := append_padding(&out_bytes, 64)
	append_raw_bytes(&out_bytes, &dir, size_of(Envelope_Directory))

	// 7. Finalize 64-byte header with integrity checksum over the segment body.
	hdr := Segment_Header {
		magic              = KSEG_MAGIC,
		version            = KSEG_FORMAT_VERSION,
		flags              = 0,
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

	stats = Write_Stats {
		row_count          = u64(n),
		granule_count      = u32(gran_count),
		promoted_col_count = u32(promoted_count),
		raw_payload_bytes  = raw_payload_bytes,
		sparse_tail_bytes  = u64(len(sparse_data)),
		segment_bytes      = u64(len(out_bytes)),
	}
	return out_bytes, stats
}

// segment_write_file writes an encoded .kseg buffer to path.
segment_write_file :: proc(path: string, data: []u8) -> bool {
	return os.write_entire_file(path, data) == nil
}
