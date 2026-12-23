package batch

import "core:encoding/endian"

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
//   [field_count: u16]
//   repeat field_count times:
//     [key_len: u16][key_bytes: key_len][type: u8][value_bytes...]
//       Null    -> 0 bytes
//       Bool    -> 1 byte (0 or 1)
//       Int64   -> 8 bytes (little-endian i64)
//       Float64 -> 8 bytes (little-endian f64)
//       String  -> [len: u32][utf8_bytes: len]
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

payload_builder_reset :: proc(pb: ^Payload_Builder) {
	resize(&pb.buf, 2)
	pb.buf[0] = 0
	pb.buf[1] = 0
	pb.field_count = 0
}

// payload_builder_bytes finalizes the field_count header and returns a view of the encoded record.
payload_builder_bytes :: proc(pb: ^Payload_Builder) -> []u8 {
	endian.put_u16(pb.buf[0:2], .Little, pb.field_count)
	return pb.buf[:]
}

@(private)
pb_write_key_and_type :: proc(pb: ^Payload_Builder, key: string, t: Attr_Type) {
	assert(len(key) <= int(max(u16)))
	assert(pb.field_count < max(u16))

	len_buf: [2]u8
	endian.put_u16(len_buf[:], .Little, u16(len(key)))
	append(&pb.buf, len_buf[0], len_buf[1])
	if len(key) > 0 {
		append(&pb.buf, ..transmute([]u8)key)
	}
	append(&pb.buf, u8(t))
	pb.field_count += 1
}

payload_put_null :: proc(pb: ^Payload_Builder, key: string) {
	pb_write_key_and_type(pb, key, .Null)
}

payload_put_bool :: proc(pb: ^Payload_Builder, key: string, v: bool) {
	pb_write_key_and_type(pb, key, .Bool)
	append(&pb.buf, u8(1 if v else 0))
}

payload_put_i64 :: proc(pb: ^Payload_Builder, key: string, v: i64) {
	pb_write_key_and_type(pb, key, .Int64)
	tmp: [8]u8
	endian.put_i64(tmp[:], .Little, v)
	append(&pb.buf, ..tmp[:])
}

payload_put_f64 :: proc(pb: ^Payload_Builder, key: string, v: f64) {
	pb_write_key_and_type(pb, key, .Float64)
	tmp: [8]u8
	endian.put_f64(tmp[:], .Little, v)
	append(&pb.buf, ..tmp[:])
}

payload_put_str :: proc(pb: ^Payload_Builder, key: string, v: string) {
	pb_write_key_and_type(pb, key, .String)
	len_buf: [4]u8
	endian.put_u32(len_buf[:], .Little, u32(len(v)))
	append(&pb.buf, ..len_buf[:])
	if len(v) > 0 {
		append(&pb.buf, ..transmute([]u8)v)
	}
}

payload_put_value :: proc(pb: ^Payload_Builder, key: string, val: Attr_Value) {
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

payload_iter_init :: proc(data: []u8) -> Payload_Iter {
	if len(data) < 2 {
		return Payload_Iter{}
	}
	count, ok := endian.get_u16(data[0:2], .Little)
	if !ok {
		return Payload_Iter{}
	}
	return Payload_Iter {
		data      = data,
		offset    = 2,
		remaining = count,
	}
}

payload_iter_next :: proc(it: ^Payload_Iter) -> (field: Attr_Field, ok: bool) {
	if it.remaining == 0 || it.offset+3 > len(it.data) {
		return {}, false
	}

	key_len, len_ok := endian.get_u16(it.data[it.offset:it.offset+2], .Little)
	if !len_ok {
		return {}, false
	}
	it.offset += 2

	key_end := it.offset + int(key_len)
	if key_end+1 > len(it.data) {
		return {}, false
	}

	field.key = string(it.data[it.offset:key_end])
	it.offset = key_end

	raw_type := it.data[it.offset]
	it.offset += 1
	if raw_type > u8(Attr_Type.String) {
		return {}, false
	}
	field.value.type = Attr_Type(raw_type)

	switch field.value.type {
	case .Null:
		// 0 bytes
	case .Bool:
		if it.offset+1 > len(it.data) {
			return {}, false
		}
		field.value.bool_val = it.data[it.offset] != 0
		it.offset += 1
	case .Int64:
		if it.offset+8 > len(it.data) {
			return {}, false
		}
		v, vok := endian.get_i64(it.data[it.offset:it.offset+8], .Little)
		if !vok {
			return {}, false
		}
		field.value.int_val = v
		it.offset += 8
	case .Float64:
		if it.offset+8 > len(it.data) {
			return {}, false
		}
		v, vok := endian.get_f64(it.data[it.offset:it.offset+8], .Little)
		if !vok {
			return {}, false
		}
		field.value.float_val = v
		it.offset += 8
	case .String:
		if it.offset+4 > len(it.data) {
			return {}, false
		}
		slen, sok := endian.get_u32(it.data[it.offset:it.offset+4], .Little)
		if !sok {
			return {}, false
		}
		it.offset += 4
		send := it.offset + int(slen)
		if send > len(it.data) {
			return {}, false
		}
		field.value.str_val = string(it.data[it.offset:send])
		it.offset = send
	}

	it.remaining -= 1
	return field, true
}
