package shard

import "core:math/bits"
import "core:mem"
import "core:slice"
import "core:strings"
import "core:sync"
import "../batch"
import "../storage"

FIELD_TYPE_BOOL     :: u8(1 << 0)
FIELD_TYPE_INT64    :: u8(1 << 1)
FIELD_TYPE_FLOAT64  :: u8(1 << 2)
FIELD_TYPE_STRING   :: u8(1 << 3)
FIELD_TYPE_ENVELOPE :: u8(1 << 4)

MAX_OBSERVED_FIELDS       :: 512
MAX_FIELD_SAMPLES         :: 32
MAX_FIELD_SAMPLE_BYTES    :: 128
MAX_MEMTABLE_SAMPLE_ROWS  :: 4096

@(private)
Field_Acc :: struct {
	name:          string,
	type_mask:     u8,
	segment_count: u32,
	doc_count:     u64,
	samples:       [dynamic]string,
}

@(private)
attr_type_mask :: #force_inline proc(t: batch.Attr_Type) -> u8 {
	switch t {
	case .Null:    return 0
	case .Bool:    return FIELD_TYPE_BOOL
	case .Int64:   return FIELD_TYPE_INT64
	case .Float64: return FIELD_TYPE_FLOAT64
	case .String:  return FIELD_TYPE_STRING
	}
	return 0
}

@(private)
field_add_sample :: proc(fa: ^Field_Acc, val: string, allocator: mem.Allocator) {
	if len(val) == 0 || len(fa.samples) >= MAX_FIELD_SAMPLES {
		return
	}
	clipped := val
	if len(clipped) > MAX_FIELD_SAMPLE_BYTES {
		clipped = clipped[:MAX_FIELD_SAMPLE_BYTES]
	}
	for s in fa.samples {
		if s == clipped {
			return
		}
	}
	append(&fa.samples, strings.clone(clipped, allocator))
}

@(private)
field_get_or_create :: proc(
	by_name: ^map[string]int,
	list: ^[dynamic]Field_Acc,
	name: string,
	allocator: mem.Allocator,
) -> (fa: ^Field_Acc, ok: bool) {
	if idx, found := by_name[name]; found {
		return &list[idx], true
	}
	if len(list) >= MAX_OBSERVED_FIELDS {
		return nil, false
	}
	cloned := strings.clone(name, allocator)
	idx := len(list)
	append(list, Field_Acc{
		name    = cloned,
		samples = make([dynamic]string, 0, 0, allocator),
	})
	by_name[cloned] = idx
	return &list[idx], true
}

@(private)
collect_fields_from_reader :: proc(
	r: ^storage.Segment_Reader,
	is_cold: bool,
	by_name: ^map[string]int,
	list: ^[dynamic]Field_Acc,
	allocator: mem.Allocator,
) {
	row_count := u64(r.header.row_count)
	if row_count == 0 {
		return
	}
	env_names := [6]string{"ts", "kind", "sev", "trace_id", "span_id", "shard_key"}
	for en in env_names {
		if fa, ok := field_get_or_create(by_name, list, en, allocator); ok {
			fa.type_mask |= FIELD_TYPE_ENVELOPE
			fa.segment_count += 1
			fa.doc_count += row_count
		}
	}

	pc := len(r.col_descs)
	for ci := 0; ci < pc; ci += 1 {
		cname := storage.segment_col_name(r, ci)
		if len(cname) == 0 {
			continue
		}
		fa, ok := field_get_or_create(by_name, list, cname, allocator)
		if !ok {
			continue
		}
		desc := r.col_descs[ci]
		at := batch.Attr_Type(desc.attr_type)
		fa.type_mask |= attr_type_mask(at)
		fa.segment_count += 1
		if is_cold {
			fa.doc_count += row_count
		} else if pres, pok := storage.segment_col_presence(r, ci); pok {
			rc := int(row_count)
			full := rc >> 6
			cnt: u64 = 0
			for w := 0; w < full && w < len(pres); w += 1 {
				cnt += u64(bits.count_ones(pres[w]))
			}
			rem := rc & 63
			if rem > 0 && full < len(pres) {
				cnt += u64(bits.count_ones(pres[full] & ((u64(1) << uint(rem)) - 1)))
			}
			fa.doc_count += cnt
		} else {
			fa.doc_count += row_count
		}

		if at == .String && len(fa.samples) < MAX_FIELD_SAMPLES {
			dict_buf: [dynamic]u8
			defer delete(dict_buf)
			if offsets, dbytes, dok := storage.segment_col_str_dict_decode(r, ci, &dict_buf); dok {
				dcount := len(offsets) - 1
				limit := min(dcount, MAX_FIELD_SAMPLES * 2)
				for di := 0; di < limit && len(fa.samples) < MAX_FIELD_SAMPLES; di += 1 {
					v := storage.segment_col_str_dict_value(offsets, dbytes, u32(di))
					field_add_sample(fa, v, allocator)
				}
			}
		}
	}
}

@(private)
append_u16le :: #force_inline proc(buf: ^[dynamic]u8, v: u16) {
	b := transmute([2]u8)u16le(v)
	append(buf, b[0], b[1])
}

@(private)
append_u32le :: #force_inline proc(buf: ^[dynamic]u8, v: u32) {
	b := transmute([4]u8)u32le(v)
	append(buf, ..b[:])
}

@(private)
append_u64le :: #force_inline proc(buf: ^[dynamic]u8, v: u64) {
	b := transmute([8]u8)u64le(v)
	append(buf, ..b[:])
}

// shard_list_fields harvests read-only observed-field metadata across local mmap'd segments,
// cold object-storage segment sidecars (.kmeta), and hot memtable rows (up to 4096 rows),
// encoding the Fields_Ack wire payload into out_buf.
shard_list_fields :: proc(s: ^Shard, out_buf: ^[dynamic]u8, allocator := context.allocator) {
	list := make([dynamic]Field_Acc, 0, 32, allocator)
	by_name := make(map[string]int, 32, allocator)
	defer {
		for &fa in list {
			for sv in fa.samples {
				delete(sv, allocator)
			}
			delete(fa.samples)
			delete(fa.name, allocator)
		}
		delete(list)
		delete(by_name)
	}

	// 1. Local immutable .kseg segments.
	for &seg in s.segments {
		collect_fields_from_reader(&seg.reader, false, &by_name, &list, allocator)
	}

	// 2. Cold segments (metadata-only local .kmeta open; zero object-store Range requests).
	if len(s.cold_segments) > 0 {
		sync.mutex_lock(&s.cold_mu)
		for &cs in s.cold_segments {
			if cold_segment_ensure_meta_open(s, &cs) {
				collect_fields_from_reader(&cs.reader, true, &by_name, &list, allocator)
			}
		}
		sync.mutex_unlock(&s.cold_mu)
	}

	// 3. Hot memtable rows (bounded sample so metadata calls stay fast under heavy ingest).
	mt_rows := int(s.memtable.count)
	if mt_rows > 0 {
		env_names := [6]string{"ts", "kind", "sev", "trace_id", "span_id", "shard_key"}
		for en in env_names {
			if fa, ok := field_get_or_create(&by_name, &list, en, allocator); ok {
				fa.type_mask |= FIELD_TYPE_ENVELOPE
				fa.doc_count += u64(mt_rows)
			}
		}

		sample_n := min(mt_rows, MAX_MEMTABLE_SAMPLE_ROWS)
		start_row := mt_rows - sample_n
		for r := start_row; r < mt_rows; r += 1 {
			raw_kv := batch.batch_payload(&s.memtable, u32(r))
			if len(raw_kv) == 0 {
				continue
			}
			it := batch.payload_iter_init(raw_kv)
			for f in batch.payload_iter_next(&it) {
				if fa, ok := field_get_or_create(&by_name, &list, f.key, allocator); ok {
					fa.type_mask |= attr_type_mask(f.value.type)
					fa.doc_count += 1
					if f.value.type == .String {
						field_add_sample(fa, f.value.str_val, allocator)
					}
				}
			}
		}
	}

	// Sort deterministically by field name.
	slice.sort_by(list[:], proc(a, b: Field_Acc) -> bool {
		return a.name < b.name
	})

	// Wire format:
	//   field_count: u32le
	//   per field:
	//     name_len: u16le, name: [name_len]u8, type_mask: u8, seg_count: u32le, doc_count: u64le,
	//     sample_count: u16le, [val_len: u16le, val: [val_len]u8]...
	clear(out_buf)
	append_u32le(out_buf, u32(len(list)))
	for &fa in list {
		nlen := min(len(fa.name), int(max(u16)))
		append_u16le(out_buf, u16(nlen))
		append(out_buf, ..transmute([]u8)fa.name[:nlen])
		append(out_buf, fa.type_mask)
		append_u32le(out_buf, fa.segment_count)
		append_u64le(out_buf, fa.doc_count)
		append_u16le(out_buf, u16(len(fa.samples)))
		for sv in fa.samples {
			vlen := min(len(sv), int(max(u16)))
			append_u16le(out_buf, u16(vlen))
			append(out_buf, ..transmute([]u8)sv[:vlen])
		}
	}
}
