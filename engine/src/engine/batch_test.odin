package engine

import "core:testing"

@(test)
test_batch_append_and_payload_arena :: proc(t: ^testing.T) {
	b := batch_init(4, 64)
	defer batch_destroy(&b)

	ok1 := batch_append(
		&b,
		Event_Envelope{timestamp_ns = 200, shard_key = 42, kind = .Log, severity = 9},
		transmute([]u8)string(`{"service":"api"}`),
	)
	ok2 := batch_append(
		&b,
		Event_Envelope{timestamp_ns = 100, shard_key = 99, kind = .Span, severity = 17},
		transmute([]u8)string(`{"op":"db.query","ms":12}`),
	)

	testing.expect(t, ok1, "first append should succeed")
	testing.expect(t, ok2, "second append should succeed")
	testing.expect_value(t, b.count, u32(2))
	testing.expect_value(t, b.min_ts_ns, i64(100))
	testing.expect_value(t, b.max_ts_ns, i64(200))
	testing.expect_value(t, string(batch_payload(&b, 0)), `{"service":"api"}`)
	testing.expect_value(t, string(batch_payload(&b, 1)), `{"op":"db.query","ms":12}`)

	batch_reset(&b)
	testing.expect_value(t, b.count, u32(0))
	testing.expect_value(t, len(b.payload_arena), 0)
}

@(test)
test_batch_respects_capacity :: proc(t: ^testing.T) {
	b := batch_init(1, 16)
	defer batch_destroy(&b)

	testing.expect(t, batch_append(&b, Event_Envelope{timestamp_ns = 1}, nil), "append within capacity")
	testing.expect(t, !batch_append(&b, Event_Envelope{timestamp_ns = 2}, nil), "append beyond capacity must fail")
	testing.expect_value(t, b.count, u32(1))
}
