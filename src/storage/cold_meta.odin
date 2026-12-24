package storage

import "core:mem"
import "core:slice"
import "../batch"

KMETA_MAGIC :: [8]u8{'K', 'I', 'B', 'A', 'M', 'E', 'T', 'A'}
KMETA_VERSION :: u32(1)
RANGE_COALESCE_GAP :: u64(16 * 1024)

// Byte_Range is a half-open byte interval [start, end) inside a .kseg file.
Byte_Range :: struct {
	start: u64,
	end:   u64,
}

Kmeta_Header :: struct #packed {
	magic:       [8]u8,
	version:     u32le,
	chunk_count: u32le,
	file_size:   u64le,
}

#assert(size_of(Kmeta_Header) == 24)

Kmeta_Chunk_Header :: struct #packed {
	offset: u64le,
	length: u32le,
	_pad:   u32le,
}

#assert(size_of(Kmeta_Chunk_Header) == 16)

Meta_Chunk :: struct {
	offset: u64,
	data:   []u8,
}

@(private)
append_meta_chunk :: proc(out: ^[dynamic]u8, raw: []u8, offset, byte_len: u64, count: ^u32) {
	if byte_len == 0 || offset > u64(len(raw)) || byte_len > u64(len(raw))-offset {
		return
	}
	ch := Kmeta_Chunk_Header {
		offset = u64le(offset),
		length = u32le(byte_len),
	}
	old := len(out)
	resize(out, old + size_of(Kmeta_Chunk_Header) + int(byte_len))
	mem.copy(&out[old], &ch, size_of(Kmeta_Chunk_Header))
	mem.copy(&out[old+size_of(Kmeta_Chunk_Header)], &raw[offset], int(byte_len))
	count^ += 1
}

// segment_extract_cold_meta extracts a compact KMETA-V1 sidecar containing only headers,
// directory, granule skip-indexes, Bloom filters, column descriptors, key names, block indexes,
// and string dictionaries so pruned queries against cold segments issue zero HTTP Range requests.
segment_extract_cold_meta :: proc(raw: []u8, allocator := context.allocator) -> (meta: [dynamic]u8, ok: bool) {
	r, rok := segment_open(raw, false, true)
	if !rok {
		return nil, false
	}

	meta = make([dynamic]u8, size_of(Kmeta_Header), 4096, allocator)
	count: u32 = 0

	// 1. Header & Envelope_Directory.
	append_meta_chunk(&meta, raw, 0, u64(size_of(Segment_Header)), &count)
	append_meta_chunk(&meta, raw, r.header.directory_offset, u64(size_of(Envelope_Directory)), &count)

	n := int(r.header.row_count)
	gc := int(r.header.granule_count)
	pc := int(r.header.promoted_col_count)
	if n > 0 {
		dir := r.dir
		append_meta_chunk(&meta, raw, dir.granule_meta_offset, u64(gc)*u64(size_of(Granule_Meta)), &count)
		if dir.trace_bloom_blocks_per_gran > 0 {
			append_meta_chunk(&meta, raw, dir.trace_bloom_offset, u64(gc)*u64(dir.trace_bloom_blocks_per_gran)*u64(size_of(Bloom_Block)), &count)
		}
		if dir.trigram_bloom_blocks_per_gran > 0 {
			append_meta_chunk(&meta, raw, dir.trigram_bloom_offset, u64(gc)*u64(dir.trigram_bloom_blocks_per_gran)*u64(size_of(Bloom_Block)), &count)
		}
		append_meta_chunk(&meta, raw, dir.col_descs_offset, u64(pc)*u64(size_of(Promoted_Col_Desc)), &count)
		append_meta_chunk(&meta, raw, dir.key_names_offset, dir.key_names_len, &count)
		if segment_has_lz4_sparse(&r) {
			append_meta_chunk(&meta, raw, dir.sparse_offsets_offset, u64(gc)*u64(size_of(Block_Ref)), &count)
		}

		// 2. Per-promoted-column skip indexes, block ref arrays, and string dictionaries.
		for ci := 0; ci < pc; ci += 1 {
			desc := r.col_descs[ci]
			switch batch.Attr_Type(desc.attr_type) {
			case .Int64:
				append_meta_chunk(&meta, raw, desc.granule_index_offset, u64(gc)*u64(size_of(I64_Zone_Map)), &count)
				append_meta_chunk(&meta, raw, desc.block_index_offset, u64(gc)*u64(size_of(Block_Ref)), &count)
			case .Float64:
				append_meta_chunk(&meta, raw, desc.granule_index_offset, u64(gc)*u64(size_of(F64_Zone_Map)), &count)
				if segment_has_lz4_f64(&r) {
					append_meta_chunk(&meta, raw, desc.block_index_offset, u64(gc)*u64(size_of(Block_Ref)), &count)
				}
			case .Bool:
			case .String:
				if desc.bloom_blocks_per_gran > 0 {
					append_meta_chunk(&meta, raw, desc.granule_index_offset, u64(gc)*u64(desc.bloom_blocks_per_gran)*u64(size_of(Bloom_Block)), &count)
				}
				append_meta_chunk(&meta, raw, desc.block_index_offset, u64(gc)*u64(size_of(Block_Ref)), &count)
				append_meta_chunk(&meta, raw, desc.data_offset, (u64(desc.dict_count)+1)*u64(size_of(u32)), &count)
				append_meta_chunk(&meta, raw, desc.aux_offset, desc.aux_len, &count)
			case .Null:
			}
		}
	}

	hdr := Kmeta_Header {
		magic       = KMETA_MAGIC,
		version     = u32le(KMETA_VERSION),
		chunk_count = u32le(count),
		file_size   = u64le(len(raw)),
	}
	mem.copy(&meta[0], &hdr, size_of(Kmeta_Header))
	return meta, true
}

// kmeta_parse decodes a KMETA-V1 sidecar buffer into zero-copy chunk views referencing meta_raw.
kmeta_parse :: proc(meta_raw: []u8, allocator := context.allocator) -> (file_size: u64, chunks: [dynamic]Meta_Chunk, ok: bool) {
	if len(meta_raw) < size_of(Kmeta_Header) {
		return 0, nil, false
	}
	hdr := (^Kmeta_Header)(raw_data(meta_raw))^
	if hdr.magic != KMETA_MAGIC || u32(hdr.version) != KMETA_VERSION {
		return 0, nil, false
	}
	file_size = u64(hdr.file_size)
	count := int(u32(hdr.chunk_count))
	chunks = make([dynamic]Meta_Chunk, 0, count, allocator)
	pos := size_of(Kmeta_Header)
	for _ in 0 ..< count {
		if pos + size_of(Kmeta_Chunk_Header) > len(meta_raw) {
			delete(chunks)
			return 0, nil, false
		}
		ch := (^Kmeta_Chunk_Header)(&meta_raw[pos])^
		pos += size_of(Kmeta_Chunk_Header)
		clen := int(u32(ch.length))
		if pos + clen > len(meta_raw) {
			delete(chunks)
			return 0, nil, false
		}
		append(&chunks, Meta_Chunk{offset = u64(ch.offset), data = meta_raw[pos : pos+clen]})
		pos += clen
	}
	return file_size, chunks, true
}

// ranges_sort_and_coalesce sorts half-open byte intervals and merges overlapping or nearby ones.
ranges_sort_and_coalesce :: proc(ranges: ^[dynamic]Byte_Range, gap := RANGE_COALESCE_GAP) {
	if len(ranges) <= 1 {
		return
	}
	slice.sort_by_cmp(ranges[:], proc(a, b: Byte_Range) -> slice.Ordering {
		if a.start < b.start { return .Less }
		if a.start > b.start { return .Greater }
		if a.end < b.end { return .Less }
		if a.end > b.end { return .Greater }
		return .Equal
	})
	write := 0
	for i := 1; i < len(ranges); i += 1 {
		cur := ranges[i]
		if cur.start <= ranges[write].end + gap {
			if cur.end > ranges[write].end {
				ranges[write].end = cur.end
			}
		} else {
			write += 1
			ranges[write] = cur
		}
	}
	resize(ranges, write + 1)
}

// ranges_subtract returns sub-ranges in want that are NOT already covered by have (both sorted/coalesced).
ranges_subtract :: proc(want: []Byte_Range, have: []Byte_Range, allocator := context.allocator) -> [dynamic]Byte_Range {
	out := make([dynamic]Byte_Range, 0, len(want), allocator)
	for w in want {
		cur := w.start
		end := w.end
		if cur >= end {
			continue
		}
		for h in have {
			if h.end <= cur {
				continue
			}
			if h.start >= end {
				break
			}
			if h.start > cur {
				append(&out, Byte_Range{start = cur, end = h.start})
			}
			if h.end > cur {
				cur = h.end
			}
			if cur >= end {
				break
			}
		}
		if cur < end {
			append(&out, Byte_Range{start = cur, end = end})
		}
	}
	return out
}

@(private)
add_range :: #force_inline proc(out: ^[dynamic]Byte_Range, file_len, start, length: u64) {
	if length == 0 || start >= file_len {
		return
	}
	end := min(file_len, start + length)
	if end > start {
		append(out, Byte_Range{start = start, end = end})
	}
}

// segment_needed_ranges computes the exact coalesced byte ranges needed to execute a query
// over ONLY the surviving granules, referenced promoted columns, and optional sparse tail.
segment_needed_ranges :: proc(
	r: ^Segment_Reader,
	file_size: u64,
	granules: []u32,
	needed_cols: []u32,
	need_env_ids: bool,
	need_sparse_offsets: bool,
	allocator := context.allocator,
) -> [dynamic]Byte_Range {
	ranges := make([dynamic]Byte_Range, 0, len(granules) * (4 + len(needed_cols) * 2), allocator)
	dir := r.dir

	for g in granules {
		if int(g) < 0 || int(g) >= len(r.granules) {
			continue
		}
		gm := r.granules[g]
		r0 := u64(gm.row_offset)
		rc := u64(gm.row_count)
		if rc == 0 {
			continue
		}

		// Timestamp block for surviving granule.
		add_range(&ranges, file_size, gm.ts_block_offset, u64(gm.ts_block_len))

		// Envelope arrays (shard_keys, kinds, severities, and optionally trace_ids/span_ids).
		add_range(&ranges, file_size, dir.shard_keys_offset + r0*8, rc*8)
		add_range(&ranges, file_size, dir.kinds_offset + r0, rc)
		add_range(&ranges, file_size, dir.severities_offset + r0, rc)
		if need_env_ids {
			add_range(&ranges, file_size, dir.trace_ids_offset + r0*16, rc*16)
			add_range(&ranges, file_size, dir.span_ids_offset + r0*8, rc*8)
		}

		// Referenced promoted columns: presence words + compressed granule block or fixed-width slice.
		w0 := r0 >> 6
		w1 := (r0 + rc - 1) >> 6
		w_bytes := (w1 - w0 + 1) * 8

		for ci in needed_cols {
			if int(ci) < 0 || int(ci) >= len(r.col_descs) {
				continue
			}
			desc := r.col_descs[ci]
			add_range(&ranges, file_size, desc.presence_offset + w0*8, w_bytes)

			switch batch.Attr_Type(desc.attr_type) {
			case .Int64:
				if blocks, bok := segment_col_i64_blocks(r, int(ci)); bok {
					b := blocks[g]
					add_range(&ranges, file_size, b.offset, u64(b.len))
				}
			case .Float64:
				if segment_has_lz4_f64(r) {
					if blocks, bok := segment_col_f64_blocks(r, int(ci)); bok {
						b := blocks[g]
						add_range(&ranges, file_size, b.offset, u64(b.len))
					}
				} else {
					add_range(&ranges, file_size, desc.data_offset + r0*8, rc*8)
				}
			case .Bool:
				add_range(&ranges, file_size, desc.data_offset + w0*8, w_bytes)
			case .String:
				if blocks, bok := segment_col_str_blocks(r, int(ci)); bok {
					b := blocks[g]
					add_range(&ranges, file_size, b.offset, u64(b.len))
				}
			case .Null:
			}
		}

		if need_sparse_offsets {
			if segment_has_lz4_sparse(r) {
				b := r.sparse_blocks[g]
				if b.len > 0 {
					add_range(&ranges, file_size, b.offset, u64(b.len))
				}
			} else {
				add_range(&ranges, file_size, dir.sparse_offsets_offset + r0*4, (rc+1)*4)
			}
		}
	}

	ranges_sort_and_coalesce(&ranges)
	return ranges
}

// segment_sparse_data_ranges returns byte ranges inside sparse_data for surviving granules
// after their sparse_offsets slices have already been hydrated.
// Returns empty for KSEG_FLAG_LZ4_SPARSE segments because sparse blocks are hydrated in pass 1.
segment_sparse_data_ranges :: proc(
	r: ^Segment_Reader,
	file_size: u64,
	granules: []u32,
	allocator := context.allocator,
) -> [dynamic]Byte_Range {
	ranges := make([dynamic]Byte_Range, 0, len(granules), allocator)
	if segment_has_lz4_sparse(r) || r.dir.sparse_data_len == 0 {
		return ranges
	}
	for g in granules {
		if int(g) < 0 || int(g) >= len(r.granules) {
			continue
		}
		gm := r.granules[g]
		r0 := int(gm.row_offset)
		r1 := r0 + int(gm.row_count)
		if r1 <= r0 || r1 >= len(r.sparse_offsets) {
			continue
		}
		sp0 := u64(r.sparse_offsets[r0])
		sp1 := u64(r.sparse_offsets[r1])
		if sp1 > sp0 && sp1 <= r.dir.sparse_data_len {
			add_range(&ranges, file_size, r.dir.sparse_data_offset + sp0, sp1 - sp0)
		}
	}
	ranges_sort_and_coalesce(&ranges)
	return ranges
}
