package batch

import "core:testing"

@(test)
test_payload_kv_roundtrip :: proc(t: ^testing.T) {
	pb := payload_builder_init()
	defer payload_builder_destroy(&pb)

	payload_put_str(&pb, "service", "checkout")
	payload_put_i64(&pb, "latency_ms", 342)
	payload_put_f64(&pb, "cpu_pct", 73.5)
	payload_put_bool(&pb, "is_canary", true)
	payload_put_null(&pb, "err_detail")

	raw := payload_builder_bytes(&pb)
	it := payload_iter_init(raw)

	f0, ok0 := payload_iter_next(&it)
	testing.expect(t, ok0, "field 0")
	testing.expect_value(t, f0.key, "service")
	testing.expect_value(t, f0.value.type, Attr_Type.String)
	testing.expect_value(t, f0.value.str_val, "checkout")

	f1, ok1 := payload_iter_next(&it)
	testing.expect(t, ok1, "field 1")
	testing.expect_value(t, f1.key, "latency_ms")
	testing.expect_value(t, f1.value.type, Attr_Type.Int64)
	testing.expect_value(t, f1.value.int_val, i64(342))

	f2, ok2 := payload_iter_next(&it)
	testing.expect(t, ok2, "field 2")
	testing.expect_value(t, f2.key, "cpu_pct")
	testing.expect_value(t, f2.value.type, Attr_Type.Float64)
	testing.expect_value(t, f2.value.float_val, f64(73.5))

	f3, ok3 := payload_iter_next(&it)
	testing.expect(t, ok3, "field 3")
	testing.expect_value(t, f3.key, "is_canary")
	testing.expect_value(t, f3.value.type, Attr_Type.Bool)
	testing.expect_value(t, f3.value.bool_val, true)

	f4, ok4 := payload_iter_next(&it)
	testing.expect(t, ok4, "field 4")
	testing.expect_value(t, f4.key, "err_detail")
	testing.expect_value(t, f4.value.type, Attr_Type.Null)

	_, ok5 := payload_iter_next(&it)
	testing.expect(t, !ok5, "iterator must stop after 5 fields")
}
