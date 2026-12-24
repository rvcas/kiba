package storage

#assert(ODIN_ENDIAN == .Little)

KSEG_MAGIC :: [4]u8{'K', 'S', 'E', 'G'}
KSEG_FORMAT_VERSION :: u16(1)
KSEG_FLAG_LZ4_SPARSE :: u16(1 << 0)
KSEG_FLAG_LZ4_STR_DICT :: u16(1 << 1)
KSEG_FLAG_LZ4_F64 :: u16(1 << 2)
KSEG_KNOWN_FLAGS :: KSEG_FLAG_LZ4_SPARSE | KSEG_FLAG_LZ4_STR_DICT | KSEG_FLAG_LZ4_F64
DEFAULT_GRANULE_ROWS :: u32(8192)
MAX_PROMOTED_COLS :: 256
DEFAULT_TRACE_BLOOM_BLOCKS :: u32(256)   // 256 * 32B = 8 KiB per 8,192-row granule (~8 bits/key)
DEFAULT_TRIGRAM_BLOOM_BLOCKS :: u32(128) // 128 * 32B = 4 KiB per 8,192-row granule (32,768 bits)
DEFAULT_STR_BLOOM_BLOCKS :: u16(16)      // 16 * 32B = 512 B per granule

// Zone_Map stores inclusive min/max timestamp bounds for O(1) segment and granule pruning.
Zone_Map :: struct {
	min_ts_ns: i64,
	max_ts_ns: i64,
}

// Segment_Header is the fixed 64-byte, cache-line-aligned header at the start of every .kseg file.
Segment_Header :: struct #packed {
	magic:              [4]u8,
	version:            u16,
	flags:              u16,
	row_count:          u64,
	min_ts_ns:          i64,
	max_ts_ns:          i64,
	directory_offset:   u64,
	granule_rows:       u32,
	granule_count:      u32,
	promoted_col_count: u32,
	_pad:               u32,
	checksum:           u64,
}

#assert(size_of(Segment_Header) == 64)

// Granule_Meta stores per-granule envelope metadata and skip indexes (48 bytes per granule).
Granule_Meta :: struct #packed {
	row_offset:      u32,
	row_count:       u32,
	min_ts_ns:       i64,
	max_ts_ns:       i64,
	ts_block_offset: u64,
	ts_block_len:    u32,
	kind_mask:       u32,
	min_severity:    u8,
	max_severity:    u8,
	has_traces:      u8,
	_pad:            [5]u8,
}

#assert(size_of(Granule_Meta) == 48)

// Block_Ref points to a compressed per-granule column block inside the .kseg file.
Block_Ref :: struct #packed {
	offset: u64,
	len:    u32,
	_pad:   u32,
}

#assert(size_of(Block_Ref) == 16)

// I64_Zone_Map stores per-granule inclusive min/max bounds for promoted Int64 columns.
I64_Zone_Map :: struct #packed {
	min_val:  i64,
	max_val:  i64,
	has_vals: u8,
	_pad:     [7]u8,
}

#assert(size_of(I64_Zone_Map) == 24)

// F64_Zone_Map stores per-granule inclusive min/max bounds for promoted Float64 columns.
F64_Zone_Map :: struct #packed {
	min_val:  f64,
	max_val:  f64,
	has_vals: u8,
	_pad:     [7]u8,
}

#assert(size_of(F64_Zone_Map) == 24)

// Envelope_Directory sits at header.directory_offset and maps all top-level section offsets.
Envelope_Directory :: struct #packed {
	granule_meta_offset:           u64,
	trace_bloom_offset:            u64,
	trace_bloom_blocks_per_gran:   u32,
	trigram_bloom_blocks_per_gran: u32,
	trigram_bloom_offset:          u64,

	shard_keys_offset:             u64,
	kinds_offset:                  u64,
	severities_offset:             u64,
	trace_ids_offset:              u64,
	span_ids_offset:               u64,

	sparse_offsets_offset:         u64,
	sparse_data_offset:            u64,
	sparse_data_len:               u64,

	col_descs_offset:              u64,
	key_names_offset:              u64,
	key_names_len:                 u64,
}

#assert(size_of(Envelope_Directory) == 120)

// Promoted_Col_Desc describes one dynamically shredded, dense typed attribute column.
Promoted_Col_Desc :: struct #packed {
	name_offset:           u32,
	name_len:              u32,
	attr_type:             u8,
	dict_bit_width:        u8,
	bloom_blocks_per_gran: u16,
	dict_count:            u32,

	presence_offset:       u64,
	granule_index_offset:  u64,
	block_index_offset:    u64,
	data_offset:           u64,
	aux_offset:            u64,
	aux_len:               u64,
}

#assert(size_of(Promoted_Col_Desc) == 64)

segment_header_make :: proc(
	row_count: u64,
	min_ts_ns, max_ts_ns: i64,
	granule_rows: u32 = DEFAULT_GRANULE_ROWS,
) -> Segment_Header {
	return Segment_Header {
		magic        = KSEG_MAGIC,
		version      = KSEG_FORMAT_VERSION,
		row_count    = row_count,
		min_ts_ns    = min_ts_ns,
		max_ts_ns    = max_ts_ns,
		granule_rows = granule_rows,
	}
}

segment_header_valid :: proc(h: Segment_Header) -> bool {
	if h.magic != KSEG_MAGIC {
		return false
	}
	if h.version != KSEG_FORMAT_VERSION {
		return false
	}
	if (h.flags & ~KSEG_KNOWN_FLAGS) != 0 {
		return false
	}
	if h.row_count > 0 && h.min_ts_ns > h.max_ts_ns {
		return false
	}
	if h.row_count > 0 && (h.granule_rows == 0 || h.granule_rows > DEFAULT_GRANULE_ROWS) {
		return false
	}
	return true
}

zone_map_overlaps_time_range :: proc(zm: Zone_Map, start_ns, end_ns: i64) -> bool {
	return zm.max_ts_ns >= start_ns && zm.min_ts_ns <= end_ns
}

i64_zone_overlaps :: #force_inline proc(zm: I64_Zone_Map, min_v, max_v: i64) -> bool {
	return zm.has_vals != 0 && zm.max_val >= min_v && zm.min_val <= max_v
}

f64_zone_overlaps :: #force_inline proc(zm: F64_Zone_Map, min_v, max_v: f64) -> bool {
	return zm.has_vals != 0 && zm.max_val >= min_v && zm.min_val <= max_v
}
