package shard

import "base:intrinsics"
import "core:mem"
import "core:os"
import "core:testing"
import "../batch"

@(test)
test_shard_list_fields_segments_and_memtable :: proc(t: ^testing.T) {
	tmp_dir, derr := os.make_directory_temp("", "kiba-fields-test-*", context.allocator)
	testing.expect(t, derr == nil, "make_directory_temp must succeed")
	defer {
		_ = os.remove_all(tmp_dir)
		delete(tmp_dir)
	}

	opts := shard_options_default()
	opts.memtable_max_rows = 64
	opts.sync_mode = .None
	opts.write_opts.granule_rows = 8
	opts.write_opts.promote_pct = 20

	s, _, ok := shard_open(tmp_dir, opts)
	testing.expect(t, ok, "shard_open must succeed")
	defer shard_close(&s)

	pb := batch.payload_builder_init()
	defer batch.payload_builder_destroy(&pb)

	now_ns: i64 = 1_735_000_000_000_000_000
	for i := 0; i < 4; i += 1 {
		batch.payload_builder_reset(&pb)
		batch.payload_put_str(&pb, "service", "auth-api" if i%2 == 0 else "billing-api")
		batch.payload_put_i64(&pb, "http.status", 200 if i%2 == 0 else 503)
		batch.payload_put_bool(&pb, "retry", i == 3)
		testing.expect(
			t,
			shard_append(&s, batch.Event_Envelope{timestamp_ns = now_ns + i64(i), kind = .Log, severity = 9}, batch.payload_builder_bytes(&pb)),
		)
	}
	testing.expect(t, shard_flush(&s))

	// Hot memtable row introduces a brand-new schemaless key.
	batch.payload_builder_reset(&pb)
	batch.payload_put_str(&pb, "service", "edge-proxy")
	batch.payload_put_f64(&pb, "latency_ms", 42.5)
	testing.expect(
		t,
		shard_append(&s, batch.Event_Envelope{timestamp_ns = now_ns + 10, kind = .Span, severity = 5}, batch.payload_builder_bytes(&pb)),
	)

	out := make([dynamic]u8)
	defer delete(out)
	shard_list_fields(&s, &out)
	testing.expect(t, len(out) > 4, "fields payload must be non-empty")

	pos := 0
	read_u16 :: proc(buf: []u8, pos: ^int) -> u16 {
		v := u16(intrinsics.unaligned_load((^u16le)(mem.ptr_offset(raw_data(buf), pos^))))
		pos^ += 2
		return v
	}
	read_u32 :: proc(buf: []u8, pos: ^int) -> u32 {
		v := u32(intrinsics.unaligned_load((^u32le)(mem.ptr_offset(raw_data(buf), pos^))))
		pos^ += 4
		return v
	}
	read_u64 :: proc(buf: []u8, pos: ^int) -> u64 {
		v := u64(intrinsics.unaligned_load((^u64le)(mem.ptr_offset(raw_data(buf), pos^))))
		pos^ += 8
		return v
	}

	count := int(read_u32(out[:], &pos))
	testing.expect(t, count >= 10, "expected envelope + promoted + memtable fields")

	seen_service := false
	seen_latency := false
	seen_ts := false
	service_samples := 0
	for _ in 0 ..< count {
		nlen := int(read_u16(out[:], &pos))
		name := string(out[pos : pos+nlen])
		pos += nlen
		tmask := out[pos]
		pos += 1
		seg_cnt := read_u32(out[:], &pos)
		doc_cnt := read_u64(out[:], &pos)
		scnt := int(read_u16(out[:], &pos))
		for _ in 0 ..< scnt {
			vlen := int(read_u16(out[:], &pos))
			pos += vlen
		}
		if name == "service" {
			seen_service = true
			testing.expect_value(t, tmask, FIELD_TYPE_STRING)
			testing.expect_value(t, seg_cnt, u32(1))
			testing.expect_value(t, doc_cnt, u64(5))
			service_samples = scnt
		} else if name == "latency_ms" {
			seen_latency = true
			testing.expect_value(t, tmask, FIELD_TYPE_FLOAT64)
			testing.expect_value(t, doc_cnt, u64(1))
		} else if name == "ts" {
			seen_ts = true
			testing.expect_value(t, tmask, FIELD_TYPE_ENVELOPE)
			testing.expect_value(t, doc_cnt, u64(5))
		}
	}
	testing.expect_value(t, pos, len(out))
	testing.expect(t, seen_service && seen_latency && seen_ts, "missing expected fields")
	testing.expect_value(t, service_samples, 3)
}
