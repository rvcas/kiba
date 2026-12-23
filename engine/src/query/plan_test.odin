package query

import "core:testing"
import "../engine"

@(test)
test_filter_and_severity_count :: proc(t: ^testing.T) {
	b := engine.batch_init(8, 64)
	defer engine.batch_destroy(&b)

	_ = engine.batch_append(&b, engine.Event_Envelope{timestamp_ns = 100, severity = 9}, nil)
	_ = engine.batch_append(&b, engine.Event_Envelope{timestamp_ns = 200, severity = 17}, nil)
	_ = engine.batch_append(&b, engine.Event_Envelope{timestamp_ns = 250, severity = 21}, nil)
	_ = engine.batch_append(&b, engine.Event_Envelope{timestamp_ns = 300, severity = 21}, nil)
	_ = engine.batch_append(&b, engine.Event_Envelope{timestamp_ns = 500, severity = 21}, nil)

	sv := selection_init(b.capacity)
	defer selection_destroy(&sv)

	matched := filter_time_and_severity(&b, 150, 350, 17, &sv)
	testing.expect_value(t, matched, u32(3))
	testing.expect_value(t, sv.indices[0], u32(1))
	testing.expect_value(t, sv.indices[1], u32(2))
	testing.expect_value(t, sv.indices[2], u32(3))

	counts := count_by_severity(&b, &sv)
	testing.expect_value(t, counts[9], u64(0))
	testing.expect_value(t, counts[17], u64(1))
	testing.expect_value(t, counts[21], u64(2))

	// Disjoint window should short-circuit via batch zone map.
	pruned := filter_time_and_severity(&b, 600, 700, 0, &sv)
	testing.expect_value(t, pruned, u32(0))
}
