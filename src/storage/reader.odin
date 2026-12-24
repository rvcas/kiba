package storage

import "core:slice"
import "../batch"

// Segment_Reader provides zero-copy, allocation-free read access over a raw .kseg v1 byte slice
// (whether mmap'd or loaded into memory).
Segment_Reader :: struct {
	raw:            []u8,
	header:         Segment_Header,
	dir:            Envelope_Directory,

	granules:       []Granule_Meta,
	trace_blooms:   []Bloom_Block,
	trigram_blooms: []Bloom_Block,
	shard_keys:     []u64,
	kinds:          []u8,
	severities:     []u8,
	trace_ids:      [][16]u8,
	span_ids:       [][8]u8,

	sparse_offsets: []u32,
	sparse_data:    []u8,
	sparse_blocks:  []Block_Ref,

	col_descs:      []Promoted_Col_Desc,
	key_names:      []u8,
}

// Sparse_Granule_View presents a granule's row-local sparse payload offsets and backing bytes.
Sparse_Granule_View :: struct {
	offsets: []u32,
	data:    []u8,
}

// Scan_Scratch holds reusable per-granule decode buffers so scans execute with zero heap allocations.
Scan_Scratch :: struct {
	ts_buf:       []i64,
	i64_buf:      []i64,
	f64_buf:      []f64,
	u64_tmp:      []u64,
	dict_ids_buf: []u32,
	sel_buf:      []u32,
	tmp_bytes:    [dynamic]u8,
	sparse_buf:   [dynamic]u8,
}

scan_scratch_init :: proc(max_granule_rows := int(DEFAULT_GRANULE_ROWS), allocator := context.allocator) -> Scan_Scratch {
	n := max(1, max_granule_rows)
	return Scan_Scratch {
		ts_buf       = make([]i64, n, allocator),
		i64_buf      = make([]i64, n, allocator),
		f64_buf      = make([]f64, n, allocator),
		u64_tmp      = make([]u64, n, allocator),
		dict_ids_buf = make([]u32, n, allocator),
		sel_buf      = make([]u32, n, allocator),
		tmp_bytes    = make([dynamic]u8, 0, 0, allocator),
		sparse_buf   = make([dynamic]u8, 0, 0, allocator),
	}
}

scan_scratch_destroy :: proc(s: ^Scan_Scratch, allocator := context.allocator) {
	delete(s.ts_buf, allocator)
	delete(s.i64_buf, allocator)
	delete(s.f64_buf, allocator)
	delete(s.u64_tmp, allocator)
	delete(s.dict_ids_buf, allocator)
	delete(s.sel_buf, allocator)
	delete(s.tmp_bytes)
	delete(s.sparse_buf)
	s^ = {}
}

@(private)
slice_view :: proc(raw: []u8, offset: u64, count: int, $T: typeid) -> (res: []T, ok: bool) {
	if count < 0 {
		return nil, false
	}
	if count == 0 {
		return nil, true
	}
	if offset > u64(len(raw)) {
		return nil, false
	}
	if u64(count) > (u64(len(raw))-offset)/u64(size_of(T)) {
		return nil, false
	}
	when align_of(T) > 1 {
		if (uintptr(raw_data(raw)) + uintptr(offset)) % align_of(T) != 0 {
			return nil, false
		}
	}
	byte_len := u64(count) * u64(size_of(T))
	bytes := raw[offset : offset+byte_len]
	return slice.reinterpret([]T, bytes), true
}

@(private)
is_pow2_u32 :: proc(v: u32) -> bool {
	return v > 0 && (v & (v - 1)) == 0
}

// segment_open validates a .kseg v1 byte buffer and initializes zero-copy typed views over all sections.
// When validate_data_sections is false, data-plane scans (like sparse_offsets monotonicity) are skipped
// so metadata-only sparse cold segments can be opened before hydrating surviving granules.
segment_open :: proc(raw: []u8, verify_checksum := true, validate_data_sections := true) -> (r: Segment_Reader, ok: bool) {
	if len(raw) < size_of(Segment_Header) {
		return {}, false
	}

	hdr := (^Segment_Header)(raw_data(raw))^
	if !segment_header_valid(hdr) {
		return {}, false
	}
	if verify_checksum {
		if hash64_bytes(raw[size_of(Segment_Header):]) != hdr.checksum {
			return {}, false
		}
	}

	if hdr.directory_offset > u64(len(raw)) || u64(size_of(Envelope_Directory)) > u64(len(raw))-hdr.directory_offset {
		return {}, false
	}
	dir := (^Envelope_Directory)(&raw[hdr.directory_offset])^

	if hdr.row_count > u64(max(i32)) || hdr.granule_count > u32(max(i32)) || hdr.promoted_col_count > u32(max(i32)) {
		return {}, false
	}
	n := int(hdr.row_count)
	gc := int(hdr.granule_count)
	pc := int(hdr.promoted_col_count)

	r.raw = raw
	r.header = hdr
	r.dir = dir

	if n == 0 {
		return r, true
	}

	if dir.sparse_data_len > u64(len(raw)) || dir.key_names_len > u64(len(raw)) {
		return {}, false
	}

	r.granules, ok = slice_view(raw, dir.granule_meta_offset, gc, Granule_Meta)
	if !ok {
		return {}, false
	}

	if dir.trace_bloom_blocks_per_gran > 0 {
		if !is_pow2_u32(dir.trace_bloom_blocks_per_gran) {
			return {}, false
		}
		if u64(gc) > u64(max(i32))/u64(dir.trace_bloom_blocks_per_gran) {
			return {}, false
		}
		r.trace_blooms, ok = slice_view(raw, dir.trace_bloom_offset, gc * int(dir.trace_bloom_blocks_per_gran), Bloom_Block)
		if !ok {
			return {}, false
		}
	}
	if dir.trigram_bloom_blocks_per_gran > 0 {
		if !is_pow2_u32(dir.trigram_bloom_blocks_per_gran) {
			return {}, false
		}
		if u64(gc) > u64(max(i32))/u64(dir.trigram_bloom_blocks_per_gran) {
			return {}, false
		}
		r.trigram_blooms, ok = slice_view(raw, dir.trigram_bloom_offset, gc * int(dir.trigram_bloom_blocks_per_gran), Bloom_Block)
		if !ok {
			return {}, false
		}
	}

	r.shard_keys, ok = slice_view(raw, dir.shard_keys_offset, n, u64)
	if !ok {
		return {}, false
	}
	r.kinds, ok = slice_view(raw, dir.kinds_offset, n, u8)
	if !ok {
		return {}, false
	}
	r.severities, ok = slice_view(raw, dir.severities_offset, n, u8)
	if !ok {
		return {}, false
	}
	r.trace_ids, ok = slice_view(raw, dir.trace_ids_offset, n, [16]u8)
	if !ok {
		return {}, false
	}
	r.span_ids, ok = slice_view(raw, dir.span_ids_offset, n, [8]u8)
	if !ok {
		return {}, false
	}

	raw_len := u64(len(raw))
	has_lz4_sparse := (hdr.flags & KSEG_FLAG_LZ4_SPARSE) != 0
	has_lz4_str_dict := (hdr.flags & KSEG_FLAG_LZ4_STR_DICT) != 0
	has_lz4_f64 := (hdr.flags & KSEG_FLAG_LZ4_F64) != 0

	if has_lz4_sparse {
		r.sparse_blocks, ok = slice_view(raw, dir.sparse_offsets_offset, gc, Block_Ref)
		if !ok {
			return {}, false
		}
	} else {
		r.sparse_offsets, ok = slice_view(raw, dir.sparse_offsets_offset, n + 1, u32)
		if !ok {
			return {}, false
		}
		r.sparse_data, ok = slice_view(raw, dir.sparse_data_offset, int(dir.sparse_data_len), u8)
		if !ok {
			return {}, false
		}
	}

	r.col_descs, ok = slice_view(raw, dir.col_descs_offset, pc, Promoted_Col_Desc)
	if !ok {
		return {}, false
	}
	r.key_names, ok = slice_view(raw, dir.key_names_offset, int(dir.key_names_len), u8)
	if !ok {
		return {}, false
	}

	// Validate granule metadata ranges and block references.
	for gm in r.granules {
		if u64(gm.row_offset) > u64(n) || u64(gm.row_count) > u64(n)-u64(gm.row_offset) {
			return {}, false
		}
		if gm.row_count > hdr.granule_rows {
			return {}, false
		}
		if gm.ts_block_offset > raw_len || u64(gm.ts_block_len) > raw_len-gm.ts_block_offset {
			return {}, false
		}
	}

	// Validate sparse section metadata.
	if has_lz4_sparse {
		for b in r.sparse_blocks {
			if b.offset > raw_len || u64(b.len) > raw_len-b.offset {
				return {}, false
			}
			if b.len != 0 && b.len < FRAMED_BLOCK_HDR_SIZE {
				return {}, false
			}
		}
	} else if validate_data_sections {
		sparse_len := u32(len(r.sparse_data))
		prev_sp: u32 = 0
		for i := 0; i <= n; i += 1 {
			off := r.sparse_offsets[i]
			if off < prev_sp || off > sparse_len {
				return {}, false
			}
			prev_sp = off
		}
	}

	// Validate every promoted column descriptor and its interior tables.
	for ci := 0; ci < pc; ci += 1 {
		desc := r.col_descs[ci]
		if u64(desc.name_offset) > u64(len(r.key_names)) || u64(desc.name_len) > u64(len(r.key_names))-u64(desc.name_offset) {
			return {}, false
		}
		if desc.attr_type > u8(batch.Attr_Type.String) {
			return {}, false
		}
		if _, pok := segment_col_presence(&r, ci); !pok {
			return {}, false
		}
		switch batch.Attr_Type(desc.attr_type) {
		case .Int64:
			if _, zok := segment_col_i64_zones(&r, ci); !zok {
				return {}, false
			}
			blocks, bok := segment_col_i64_blocks(&r, ci)
			if !bok {
				return {}, false
			}
			for b in blocks {
				if b.offset > raw_len || u64(b.len) > raw_len-b.offset {
					return {}, false
				}
			}
		case .Float64:
			if _, zok := segment_col_f64_zones(&r, ci); !zok {
				return {}, false
			}
			if has_lz4_f64 {
				blocks, bok := segment_col_f64_blocks(&r, ci)
				if !bok {
					return {}, false
				}
				for b in blocks {
					if b.offset > raw_len || u64(b.len) > raw_len-b.offset || b.len < FRAMED_BLOCK_HDR_SIZE {
						return {}, false
					}
				}
			} else {
				if _, vok := segment_col_f64_values(&r, ci); !vok {
					return {}, false
				}
			}
		case .Bool:
			if _, bok := segment_col_bool_bits(&r, ci); !bok {
				return {}, false
			}
		case .String:
			if desc.dict_bit_width > 32 {
				return {}, false
			}
			if desc.bloom_blocks_per_gran > 0 {
				if !is_pow2_u32(u32(desc.bloom_blocks_per_gran)) {
					return {}, false
				}
				if _, bok := segment_col_str_blooms(&r, ci); !bok {
					return {}, false
				}
			}
			blocks, bok := segment_col_str_blocks(&r, ci)
			if !bok {
				return {}, false
			}
			for g := 0; g < gc; g += 1 {
				b := blocks[g]
				rc := int(r.granules[g].row_count)
				need := u64(bitpack_byte_len(rc, desc.dict_bit_width))
				if b.offset > raw_len || u64(b.len) > raw_len-b.offset || u64(b.len) < need {
					return {}, false
				}
			}
			offs, dbytes, dok := segment_col_str_dict(&r, ci)
			if !dok {
				return {}, false
			}
			dlen: u32
			if has_lz4_str_dict {
				raw_dict_len, _, hok := block_framed_raw_len(dbytes)
				if !hok {
					return {}, false
				}
				dlen = raw_dict_len
			} else {
				dlen = u32(len(dbytes))
			}
			prev_d: u32 = 0
			for d := 0; d < len(offs); d += 1 {
				if offs[d] < prev_d || offs[d] > dlen {
					return {}, false
				}
				prev_d = offs[d]
			}
		case .Null:
		}
	}

	return r, true
}

segment_col_name :: proc(r: ^Segment_Reader, col_idx: int) -> string {
	desc := r.col_descs[col_idx]
	start := int(desc.name_offset)
	end := start + int(desc.name_len)
	return string(r.key_names[start:end])
}

segment_find_col :: proc(r: ^Segment_Reader, name: string) -> (col_idx: int, ok: bool) {
	for i := 0; i < len(r.col_descs); i += 1 {
		if segment_col_name(r, i) == name {
			return i, true
		}
	}
	return -1, false
}

segment_col_presence :: proc(r: ^Segment_Reader, col_idx: int) -> ([]u64, bool) {
	desc := r.col_descs[col_idx]
	return slice_view(r.raw, desc.presence_offset, bitset_words(int(r.header.row_count)), u64)
}

segment_col_i64_zones :: proc(r: ^Segment_Reader, col_idx: int) -> ([]I64_Zone_Map, bool) {
	desc := r.col_descs[col_idx]
	if batch.Attr_Type(desc.attr_type) != .Int64 {
		return nil, false
	}
	return slice_view(r.raw, desc.granule_index_offset, int(r.header.granule_count), I64_Zone_Map)
}

segment_col_i64_blocks :: proc(r: ^Segment_Reader, col_idx: int) -> ([]Block_Ref, bool) {
	desc := r.col_descs[col_idx]
	if batch.Attr_Type(desc.attr_type) != .Int64 {
		return nil, false
	}
	return slice_view(r.raw, desc.block_index_offset, int(r.header.granule_count), Block_Ref)
}

segment_col_f64_zones :: proc(r: ^Segment_Reader, col_idx: int) -> ([]F64_Zone_Map, bool) {
	desc := r.col_descs[col_idx]
	if batch.Attr_Type(desc.attr_type) != .Float64 {
		return nil, false
	}
	return slice_view(r.raw, desc.granule_index_offset, int(r.header.granule_count), F64_Zone_Map)
}

segment_has_lz4_sparse :: #force_inline proc(r: ^Segment_Reader) -> bool {
	return (r.header.flags & KSEG_FLAG_LZ4_SPARSE) != 0
}

segment_has_lz4_str_dict :: #force_inline proc(r: ^Segment_Reader) -> bool {
	return (r.header.flags & KSEG_FLAG_LZ4_STR_DICT) != 0
}

segment_has_lz4_f64 :: #force_inline proc(r: ^Segment_Reader) -> bool {
	return (r.header.flags & KSEG_FLAG_LZ4_F64) != 0
}

segment_col_f64_blocks :: proc(r: ^Segment_Reader, col_idx: int) -> ([]Block_Ref, bool) {
	desc := r.col_descs[col_idx]
	if batch.Attr_Type(desc.attr_type) != .Float64 {
		return nil, false
	}
	return slice_view(r.raw, desc.block_index_offset, int(r.header.granule_count), Block_Ref)
}

// segment_decode_f64_granule returns a granule's Float64 values.
// Returns a zero-copy slice into r.raw for v1 segments, or decodes byte-shuffled LZ4 into scratch.f64_buf[:rc].
segment_decode_f64_granule :: proc(
	r: ^Segment_Reader,
	col_idx: int,
	gran_idx: int,
	scratch: ^Scan_Scratch,
) -> ([]f64, bool) {
	gm := r.granules[gran_idx]
	r0 := int(gm.row_offset)
	rc := int(gm.row_count)
	if !segment_has_lz4_f64(r) {
		vals, ok := segment_col_f64_values(r, col_idx)
		if !ok {
			return nil, false
		}
		return vals[r0 : r0+rc], true
	}
	blocks, ok := segment_col_f64_blocks(r, col_idx)
	if !ok {
		return nil, false
	}
	bref := blocks[gran_idx]
	blk := r.raw[bref.offset : bref.offset+u64(bref.len)]
	shuffled, dok := block_decompress_framed(blk, &scratch.tmp_bytes, u32(rc * 8))
	if !dok || len(shuffled) != rc * 8 {
		return nil, false
	}
	f64_shuffle_decode(shuffled, scratch.f64_buf[:rc])
	return scratch.f64_buf[:rc], true
}

// segment_decode_f64_granule_into decodes a Float64 granule directly into dst[:rc] (or returns zero-copy slice for v1).
segment_decode_f64_granule_into :: proc(
	r: ^Segment_Reader,
	col_idx: int,
	gran_idx: int,
	dst: []f64,
	tmp_bytes: ^[dynamic]u8,
) -> ([]f64, bool) {
	gm := r.granules[gran_idx]
	r0 := int(gm.row_offset)
	rc := int(gm.row_count)
	if !segment_has_lz4_f64(r) {
		vals, ok := segment_col_f64_values(r, col_idx)
		if !ok {
			return nil, false
		}
		return vals[r0 : r0+rc], true
	}
	blocks, ok := segment_col_f64_blocks(r, col_idx)
	if !ok {
		return nil, false
	}
	bref := blocks[gran_idx]
	blk := r.raw[bref.offset : bref.offset+u64(bref.len)]
	shuffled, dok := block_decompress_framed(blk, tmp_bytes, u32(rc * 8))
	if !dok || len(shuffled) != rc * 8 {
		return nil, false
	}
	f64_shuffle_decode(shuffled, dst[:rc])
	return dst[:rc], true
}

segment_col_f64_values :: proc(r: ^Segment_Reader, col_idx: int) -> ([]f64, bool) {
	desc := r.col_descs[col_idx]
	if batch.Attr_Type(desc.attr_type) != .Float64 {
		return nil, false
	}
	if segment_has_lz4_f64(r) {
		return nil, false
	}
	return slice_view(r.raw, desc.data_offset, int(r.header.row_count), f64)
}

segment_col_bool_bits :: proc(r: ^Segment_Reader, col_idx: int) -> ([]u64, bool) {
	desc := r.col_descs[col_idx]
	if batch.Attr_Type(desc.attr_type) != .Bool {
		return nil, false
	}
	return slice_view(r.raw, desc.data_offset, bitset_words(int(r.header.row_count)), u64)
}

segment_col_str_blooms :: proc(r: ^Segment_Reader, col_idx: int) -> ([]Bloom_Block, bool) {
	desc := r.col_descs[col_idx]
	if batch.Attr_Type(desc.attr_type) != .String {
		return nil, false
	}
	return slice_view(
		r.raw,
		desc.granule_index_offset,
		int(r.header.granule_count) * int(desc.bloom_blocks_per_gran),
		Bloom_Block,
	)
}

segment_col_str_blocks :: proc(r: ^Segment_Reader, col_idx: int) -> ([]Block_Ref, bool) {
	desc := r.col_descs[col_idx]
	if batch.Attr_Type(desc.attr_type) != .String {
		return nil, false
	}
	return slice_view(r.raw, desc.block_index_offset, int(r.header.granule_count), Block_Ref)
}

segment_col_str_dict :: proc(r: ^Segment_Reader, col_idx: int) -> (offsets: []u32, bytes: []u8, ok: bool) {
	desc := r.col_descs[col_idx]
	if batch.Attr_Type(desc.attr_type) != .String {
		return nil, nil, false
	}
	offsets, ok = slice_view(r.raw, desc.data_offset, int(desc.dict_count) + 1, u32)
	if !ok {
		return nil, nil, false
	}
	bytes, ok = slice_view(r.raw, desc.aux_offset, int(desc.aux_len), u8)
	return offsets, bytes, ok
}

// segment_col_str_dict_decode returns decoded string dictionary offsets and bytes.
// Zero-copy into r.raw when uncompressed (v1 or BLOCK_CODEC_RAW); decompresses into scratch_buf for LZ4.
segment_col_str_dict_decode :: proc(
	r: ^Segment_Reader,
	col_idx: int,
	scratch_buf: ^[dynamic]u8,
) -> (
	offsets: []u32,
	bytes: []u8,
	ok: bool,
) {
	offs, raw_aux, dok := segment_col_str_dict(r, col_idx)
	if !dok {
		return nil, nil, false
	}
	if !segment_has_lz4_str_dict(r) {
		return offs, raw_aux, true
	}
	data, fok := block_decompress_framed(raw_aux, scratch_buf)
	if !fok {
		return nil, nil, false
	}
	return offs, data, true
}

segment_col_str_dict_value :: proc(offsets: []u32, bytes: []u8, dict_id: u32) -> string {
	if int(dict_id) + 1 >= len(offsets) {
		return ""
	}
	start := int(offsets[dict_id])
	end := int(offsets[dict_id+1])
	if start > end || end > len(bytes) {
		return ""
	}
	return string(bytes[start:end])
}

// segment_col_str_dict_lookup resolves a string literal to its dense u32 dictionary ID once per segment.
segment_col_str_dict_lookup :: proc(r: ^Segment_Reader, col_idx: int, target: string) -> (dict_id: u32, ok: bool) {
	tmp: [dynamic]u8
	defer delete(tmp)
	offsets, bytes, dok := segment_col_str_dict_decode(r, col_idx, &tmp)
	if !dok {
		return 0, false
	}
	count := len(offsets) - 1
	tlen := u32(len(target))
	for i := 0; i < count; i += 1 {
		s0 := offsets[i]
		s1 := offsets[i+1]
		if s1 - s0 == tlen && string(bytes[s0:s1]) == target {
			return u32(i), true
		}
	}
	return 0, false
}

// segment_decode_sparse_granule exposes a granule's sparse tail payloads with row-local indexing [0..rc).
// Zero-copy for v1 segments and empty/RAW granules; decompresses into scratch_buf for LZ4 blocks.
segment_decode_sparse_granule :: proc(
	r: ^Segment_Reader,
	gran_idx: int,
	scratch_buf: ^[dynamic]u8,
) -> (
	view: Sparse_Granule_View,
	ok: bool,
) {
	gm := r.granules[gran_idx]
	r0 := int(gm.row_offset)
	rc := int(gm.row_count)
	if !segment_has_lz4_sparse(r) {
		return Sparse_Granule_View {
			offsets = r.sparse_offsets[r0 : r0+rc+1],
			data    = r.sparse_data,
		}, true
	}
	if gran_idx < 0 || gran_idx >= len(r.sparse_blocks) {
		return {}, false
	}
	bref := r.sparse_blocks[gran_idx]
	if bref.len == 0 {
		return Sparse_Granule_View{}, true
	}
	blk := r.raw[bref.offset : bref.offset+u64(bref.len)]
	raw_blk, fok := block_decompress_framed(blk, scratch_buf)
	if !fok {
		return {}, false
	}
	offs_bytes := (rc + 1) * 4
	if len(raw_blk) < offs_bytes || (uintptr(raw_data(raw_blk)) % 4) != 0 {
		return {}, false
	}
	offs := slice.reinterpret([]u32, raw_blk[:offs_bytes])
	data := raw_blk[offs_bytes:]
	data_len := u32(len(data))
	prev: u32 = 0
	for i := 0; i <= rc; i += 1 {
		off := offs[i]
		if off < prev || off > data_len {
			return {}, false
		}
		prev = off
	}
	return Sparse_Granule_View{offsets = offs, data = data}, true
}

sparse_granule_row :: #force_inline proc(v: Sparse_Granule_View, local_idx: int) -> []u8 {
	if len(v.offsets) == 0 {
		return nil
	}
	s0 := int(v.offsets[local_idx])
	s1 := int(v.offsets[local_idx+1])
	return v.data[s0:s1]
}

segment_row_sparse_payload :: #force_inline proc(r: ^Segment_Reader, row_idx: u32) -> []u8 {
	s0 := int(r.sparse_offsets[row_idx])
	s1 := int(r.sparse_offsets[row_idx+1])
	return r.sparse_data[s0:s1]
}

segment_granule_trace_bloom :: #force_inline proc(r: ^Segment_Reader, gran_idx: int) -> []Bloom_Block {
	bpg := int(r.dir.trace_bloom_blocks_per_gran)
	if bpg == 0 {
		return nil
	}
	b0 := gran_idx * bpg
	return r.trace_blooms[b0 : b0+bpg]
}

segment_granule_trigram_bloom :: #force_inline proc(r: ^Segment_Reader, gran_idx: int) -> []Bloom_Block {
	bpg := int(r.dir.trigram_bloom_blocks_per_gran)
	if bpg == 0 {
		return nil
	}
	b0 := gran_idx * bpg
	return r.trigram_blooms[b0 : b0+bpg]
}

// segment_decode_ts_granule unpacks a granule's delta+bitpacked timestamps into scratch.ts_buf[:rc].
segment_decode_ts_granule :: proc(r: ^Segment_Reader, gran_idx: int, scratch: ^Scan_Scratch) -> ([]i64, bool) {
	gm := r.granules[gran_idx]
	rc := int(gm.row_count)
	blk := r.raw[gm.ts_block_offset : gm.ts_block_offset+u64(gm.ts_block_len)]
	if !ts_granule_decode(blk, scratch.ts_buf[:rc], scratch.u64_tmp[:rc]) {
		return nil, false
	}
	return scratch.ts_buf[:rc], true
}

// segment_decode_i64_granule unpacks a promoted Int64 column granule into scratch.i64_buf[:rc].
segment_decode_i64_granule :: proc(
	r: ^Segment_Reader,
	col_idx: int,
	gran_idx: int,
	scratch: ^Scan_Scratch,
) -> ([]i64, bool) {
	blocks, ok := segment_col_i64_blocks(r, col_idx)
	if !ok {
		return nil, false
	}
	rc := int(r.granules[gran_idx].row_count)
	bref := blocks[gran_idx]
	blk := r.raw[bref.offset : bref.offset+u64(bref.len)]
	if !for_i64_granule_decode(blk, scratch.i64_buf[:rc], scratch.u64_tmp[:rc]) {
		return nil, false
	}
	return scratch.i64_buf[:rc], true
}

// segment_decode_str_ids_granule unpacks a promoted String column's bitpacked dict IDs into scratch.dict_ids_buf[:rc].
segment_decode_str_ids_granule :: proc(
	r: ^Segment_Reader,
	col_idx: int,
	gran_idx: int,
	scratch: ^Scan_Scratch,
) -> ([]u32, bool) {
	blocks, ok := segment_col_str_blocks(r, col_idx)
	if !ok {
		return nil, false
	}
	desc := r.col_descs[col_idx]
	rc := int(r.granules[gran_idx].row_count)
	bref := blocks[gran_idx]
	blk := r.raw[bref.offset : bref.offset+u64(bref.len)]
	bitpack_u32_decode(blk, desc.dict_bit_width, scratch.dict_ids_buf[:rc])
	return scratch.dict_ids_buf[:rc], true
}

// segment_reconstruct_into_batch losslessly decodes every row from a .kseg segment
// (envelope + all promoted columns + sparse tail) and appends it to dst for L0->L1 compaction.
segment_reconstruct_into_batch :: proc(
	r: ^Segment_Reader,
	dst: ^batch.Event_Batch,
	scratch: ^Scan_Scratch,
	allocator := context.allocator,
	vbucket_mask := u64(0),
) -> bool {
	if r.header.row_count == 0 {
		return true
	}
	filter_vb := vbucket_mask != 0 && vbucket_mask != max(u64)

	pc := len(r.col_descs)
	gran_rows := int(r.header.granule_rows)

	Col_Decode_Cache :: struct {
		name:         string,
		attr_type:    batch.Attr_Type,
		presence:     []u64,
		f64_vals:     []f64,
		f64_gran:     []f64,
		f64_slice:    []f64,
		bool_bits:    []u64,
		dict_offsets: []u32,
		dict_bytes:   []u8,
		dict_buf:     [dynamic]u8,
		i64_gran:     []i64,
		str_gran:     []u32,
	}

	caches := make([]Col_Decode_Cache, pc, allocator)
	defer {
		for &c in caches {
			delete(c.i64_gran, allocator)
			delete(c.f64_gran, allocator)
			delete(c.str_gran, allocator)
			delete(c.dict_buf)
		}
		delete(caches, allocator)
	}

	has_lz4_f64 := segment_has_lz4_f64(r)
	for ci := 0; ci < pc; ci += 1 {
		desc := r.col_descs[ci]
		c := &caches[ci]
		c.name = segment_col_name(r, ci)
		c.attr_type = batch.Attr_Type(desc.attr_type)
		pres, pok := segment_col_presence(r, ci)
		if !pok {
			return false
		}
		c.presence = pres

		switch c.attr_type {
		case .Int64:
			c.i64_gran = make([]i64, gran_rows, allocator)
		case .Float64:
			if has_lz4_f64 {
				c.f64_gran = make([]f64, gran_rows, allocator)
			} else {
				vals, ok := segment_col_f64_values(r, ci)
				if !ok {
					return false
				}
				c.f64_vals = vals
			}
		case .Bool:
			bits, ok := segment_col_bool_bits(r, ci)
			if !ok {
				return false
			}
			c.bool_bits = bits
		case .String:
			c.dict_buf = make([dynamic]u8, 0, 0, allocator)
			offs, bytes, ok := segment_col_str_dict_decode(r, ci, &c.dict_buf)
			if !ok {
				return false
			}
			c.dict_offsets = offs
			c.dict_bytes = bytes
			c.str_gran = make([]u32, gran_rows, allocator)
		case .Null:
			// unused
		}
	}

	pb := batch.payload_builder_init(256, allocator)
	defer batch.payload_builder_destroy(&pb)

	for g := 0; g < len(r.granules); g += 1 {
		gm := r.granules[g]
		r0 := int(gm.row_offset)
		rc := int(gm.row_count)

		if filter_vb {
			any_in_gran := false
			for li := 0; li < rc; li += 1 {
				if (vbucket_mask & (u64(1) << vbucket_of(r.shard_keys[r0+li]))) != 0 {
					any_in_gran = true
					break
				}
			}
			if !any_in_gran {
				continue
			}
		}

		ts_slice, ts_ok := segment_decode_ts_granule(r, g, scratch)
		if !ts_ok {
			return false
		}

		sp_view, sp_ok := segment_decode_sparse_granule(r, g, &scratch.sparse_buf)
		if !sp_ok {
			return false
		}

		// Decode all compressed promoted columns for this granule once.
		for ci := 0; ci < pc; ci += 1 {
			c := &caches[ci]
			#partial switch c.attr_type {
			case .Int64:
				blocks, ok := segment_col_i64_blocks(r, ci)
				if !ok {
					return false
				}
				bref := blocks[g]
				blk := r.raw[bref.offset : bref.offset+u64(bref.len)]
				if !for_i64_granule_decode(blk, c.i64_gran[:rc], scratch.u64_tmp[:rc]) {
					return false
				}
			case .Float64:
				if has_lz4_f64 {
					vals, ok := segment_decode_f64_granule_into(r, ci, g, c.f64_gran, &scratch.tmp_bytes)
					if !ok {
						return false
					}
					c.f64_slice = vals
				} else {
					c.f64_slice = c.f64_vals[r0 : r0+rc]
				}
			case .String:
				blocks, ok := segment_col_str_blocks(r, ci)
				if !ok {
					return false
				}
				desc := r.col_descs[ci]
				bref := blocks[g]
				blk := r.raw[bref.offset : bref.offset+u64(bref.len)]
				bitpack_u32_decode(blk, desc.dict_bit_width, c.str_gran[:rc])
			}
		}

		for li := 0; li < rc; li += 1 {
			abs_row := r0 + li
			if filter_vb && (vbucket_mask & (u64(1) << vbucket_of(r.shard_keys[abs_row]))) == 0 {
				continue
			}
			batch.payload_builder_reset(&pb)

			// Re-emit promoted attributes.
			for ci := 0; ci < pc; ci += 1 {
				c := &caches[ci]
				if !bitset_get(c.presence, abs_row) {
					continue
				}
				switch c.attr_type {
				case .Int64:
					batch.payload_put_i64(&pb, c.name, c.i64_gran[li])
				case .Float64:
					batch.payload_put_f64(&pb, c.name, c.f64_slice[li])
				case .Bool:
					batch.payload_put_bool(&pb, c.name, bitset_get(c.bool_bits, abs_row))
				case .String:
					did := c.str_gran[li]
					val := segment_col_str_dict_value(c.dict_offsets, c.dict_bytes, did)
					batch.payload_put_str(&pb, c.name, val)
				case .Null:
				}
			}

			// Re-emit lossless sparse tail attributes.
			sp := sparse_granule_row(sp_view, li)
			if len(sp) > 0 {
				it := batch.payload_iter_init(sp)
				for f in batch.payload_iter_next(&it) {
					batch.payload_put_value(&pb, f.key, f.value)
				}
			}

			env := batch.Event_Envelope {
				timestamp_ns = ts_slice[li],
				shard_key    = r.shard_keys[abs_row],
				kind         = batch.Event_Kind(r.kinds[abs_row]),
				severity     = r.severities[abs_row],
				trace_id     = r.trace_ids[abs_row],
				span_id      = r.span_ids[abs_row],
			}
			payload_bytes := batch.payload_builder_bytes(&pb) if pb.field_count > 0 else nil
			if !batch.batch_append(dst, env, payload_bytes) {
				return false
			}
		}
	}

	return true
}
