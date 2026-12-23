package batch

import "base:intrinsics"
import "core:mem"

// Attr_Type is the dynamic value tag for schema-less observability payload attributes.
Attr_Type :: enum u8 {
	Null    = 0,
	Bool    = 1,
	Int64   = 2,
	Float64 = 3,
	String  = 4,
}

// Attr_Value is a zero-copy view of a decoded attribute value inside a binary KV payload.
Attr_Value :: struct {
	type:      Attr_Type,
	bool_val:  bool,
	int_val:   i64,
	float_val: f64,
	str_val:   string,
}

// Attr_Field is a single key/value pair yielded by Payload_Iter.
Attr_Field :: struct {
	key:   string,
	value: Attr_Value,
}

// Payload_Builder encodes schema-less attributes into a compact, flat little-endian
// binary KV record without per-field heap allocations.
//
// Wire layout:
//   [field_count: u16le]
//   repeat field_count times:
//     [key_len: u16le][key_bytes: key_len][type: u8][value_bytes...]
//       Null    -> 0 bytes
//       Bool    -> 1 byte (0 or 1)
//       Int64   -> 8 bytes (little-endian i64)
//       Float64 -> 8 bytes (little-endian f64)
//       String  -> [len: u32le][utf8_bytes: len]
Payload_Builder :: struct {
	buf:         [dynamic]u8,
	field_count: u16,
}

payload_builder_init :: proc(initial_cap := 256, allocator := context.allocator) -> Payload_Builder {
	pb := Payload_Builder {
		buf = make([dynamic]u8, 2, max(2, initial_cap), allocator),
	}
	pb.buf[0] = 0
	pb.buf[1] = 0
	return pb
}

payload_builder_destroy :: proc(pb: ^Payload_Builder) {
	delete(pb.buf)
	pb^ = {}
}

payload_builder_reset :: #force_inline proc(pb: ^Payload_Builder) {
	resize(&pb.buf, 2)
	pb.buf[0] = 0
	pb.buf[1] = 0
	pb.field_count = 0
}

// payload_builder_bytes finalizes the field_count header and returns a view of the encoded record.
payload_builder_bytes :: #force_inline proc(pb: ^Payload_Builder) -> []u8 {
	intrinsics.unaligned_store((^u16le)(raw_data(pb.buf)), u16le(pb.field_count))
	return pb.buf[:]
}

@(private)
pb_alloc :: #force_inline proc(pb: ^Payload_Builder, n: int) -> [^]u8 {
	old_len := len(pb.buf)
	new_len := old_len + n
	if new_len > cap(pb.buf) {
		reserve(&pb.buf, max(new_len, cap(pb.buf) * 2))
	}
	resize(&pb.buf, new_len)
	return mem.ptr_offset(raw_data(pb.buf), old_len)
}

@(private)
pb_write_header :: #force_inline proc(dst: [^]u8, key: string, t: Attr_Type) -> [^]u8 {
	klen := len(key)
	intrinsics.unaligned_store((^u16le)(dst), u16le(klen))
	p := mem.ptr_offset(dst, 2)
	if klen > 0 {
		mem.copy(p, raw_data(key), klen)
		p = mem.ptr_offset(p, klen)
	}
	p[0] = u8(t)
	return mem.ptr_offset(p, 1)
}

payload_put_null :: #force_inline proc(pb: ^Payload_Builder, key: string) {
	if len(key) > int(max(u16)) || pb.field_count == max(u16) {
		return
	}
	dst := pb_alloc(pb, 3 + len(key))
	_ = pb_write_header(dst, key, .Null)
	pb.field_count += 1
}

payload_put_bool :: #force_inline proc(pb: ^Payload_Builder, key: string, v: bool) {
	if len(key) > int(max(u16)) || pb.field_count == max(u16) {
		return
	}
	dst := pb_alloc(pb, 4 + len(key))
	p := pb_write_header(dst, key, .Bool)
	p[0] = u8(1 if v else 0)
	pb.field_count += 1
}

payload_put_i64 :: #force_inline proc(pb: ^Payload_Builder, key: string, v: i64) {
	if len(key) > int(max(u16)) || pb.field_count == max(u16) {
		return
	}
	dst := pb_alloc(pb, 11 + len(key))
	p := pb_write_header(dst, key, .Int64)
	intrinsics.unaligned_store((^i64le)(p), i64le(v))
	pb.field_count += 1
}

payload_put_f64 :: #force_inline proc(pb: ^Payload_Builder, key: string, v: f64) {
	if len(key) > int(max(u16)) || pb.field_count == max(u16) {
		return
	}
	dst := pb_alloc(pb, 11 + len(key))
	p := pb_write_header(dst, key, .Float64)
	intrinsics.unaligned_store((^f64le)(p), f64le(v))
	pb.field_count += 1
}

payload_put_str :: #force_inline proc(pb: ^Payload_Builder, key: string, v: string) {
	if len(key) > int(max(u16)) || len(v) > int(max(u32)) || pb.field_count == max(u16) {
		return
	}
	vlen := len(v)
	dst := pb_alloc(pb, 7 + len(key) + vlen)
	p := pb_write_header(dst, key, .String)
	intrinsics.unaligned_store((^u32le)(p), u32le(vlen))
	if vlen > 0 {
		mem.copy(mem.ptr_offset(p, 4), raw_data(v), vlen)
	}
	pb.field_count += 1
}

payload_put_value :: #force_inline proc(pb: ^Payload_Builder, key: string, val: Attr_Value) {
	switch val.type {
	case .Null:
		payload_put_null(pb, key)
	case .Bool:
		payload_put_bool(pb, key, val.bool_val)
	case .Int64:
		payload_put_i64(pb, key, val.int_val)
	case .Float64:
		payload_put_f64(pb, key, val.float_val)
	case .String:
		payload_put_str(pb, key, val.str_val)
	}
}

// Payload_Iter streams decoded Attr_Field entries directly from a binary KV slice with zero allocations.
Payload_Iter :: struct {
	data:      []u8,
	offset:    int,
	remaining: u16,
}

payload_iter_init :: #force_inline proc(data: []u8) -> Payload_Iter {
	if len(data) < 2 {
		return Payload_Iter{}
	}
	count := u16(intrinsics.unaligned_load((^u16le)(raw_data(data))))
	return Payload_Iter {
		data      = data,
		offset    = 2,
		remaining = count,
	}
}

payload_iter_next :: #force_inline proc(it: ^Payload_Iter) -> (field: Attr_Field, ok: bool) {
	n := len(it.data)
	off := it.offset
	if it.remaining == 0 || off + 3 > n {
		return {}, false
	}

	base := raw_data(it.data)
	key_len := int(intrinsics.unaligned_load((^u16le)(mem.ptr_offset(base, off))))
	off += 2

	key_end := off + key_len
	if key_end + 1 > n {
		return {}, false
	}

	field.key = string(it.data[off:key_end])
	off = key_end

	raw_type := it.data[off]
	off += 1
	if raw_type > u8(Attr_Type.String) {
		return {}, false
	}
	field.value.type = Attr_Type(raw_type)

	switch field.value.type {
	case .Null:
		// 0 bytes
	case .Bool:
		if off + 1 > n {
			return {}, false
		}
		field.value.bool_val = it.data[off] != 0
		off += 1
	case .Int64:
		if off + 8 > n {
			return {}, false
		}
		field.value.int_val = i64(intrinsics.unaligned_load((^i64le)(mem.ptr_offset(base, off))))
		off += 8
	case .Float64:
		if off + 8 > n {
			return {}, false
		}
		field.value.float_val = f64(intrinsics.unaligned_load((^f64le)(mem.ptr_offset(base, off))))
		off += 8
	case .String:
		if off + 4 > n {
			return {}, false
		}
		slen := int(intrinsics.unaligned_load((^u32le)(mem.ptr_offset(base, off))))
		off += 4
		send := off + slen
		if send > n {
			return {}, false
		}
		field.value.str_val = string(it.data[off:send])
		off = send
	}

	it.offset = off
	it.remaining -= 1
	return field, true
}
