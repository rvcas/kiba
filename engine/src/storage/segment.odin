package storage

KSEG_MAGIC :: [4]u8{'K', 'S', 'E', 'G'}
KSEG_FORMAT_VERSION :: u16(1)

// Zone_Map stores inclusive min/max bounds for O(1) segment and granule pruning.
Zone_Map :: struct {
	min_ts_ns: i64,
	max_ts_ns: i64,
}

// Segment_Header is the fixed 64-byte, cache-line-aligned header at the start of every .kseg file.
Segment_Header :: struct #packed {
	magic:            [4]u8,
	version:          u16,
	flags:            u16,
	row_count:        u64,
	min_ts_ns:        i64,
	max_ts_ns:        i64,
	directory_offset: u64,
	payload_bytes:    u64,
	checksum:         u64,
	_reserved:        [8]u8,
}

#assert(size_of(Segment_Header) == 64)

segment_header_make :: proc(row_count: u64, min_ts_ns, max_ts_ns: i64) -> Segment_Header {
	return Segment_Header {
		magic     = KSEG_MAGIC,
		version   = KSEG_FORMAT_VERSION,
		row_count = row_count,
		min_ts_ns = min_ts_ns,
		max_ts_ns = max_ts_ns,
	}
}

segment_header_valid :: proc(h: Segment_Header) -> bool {
	if h.magic != KSEG_MAGIC {
		return false
	}
	if h.version != KSEG_FORMAT_VERSION {
		return false
	}
	if h.row_count > 0 && h.min_ts_ns > h.max_ts_ns {
		return false
	}
	return true
}

zone_map_overlaps_time_range :: proc(zm: Zone_Map, start_ns, end_ns: i64) -> bool {
	return zm.max_ts_ns >= start_ns && zm.min_ts_ns <= end_ns
}
