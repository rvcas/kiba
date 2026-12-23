package storage

import "core:testing"

@(test)
test_segment_header_and_zone_map :: proc(t: ^testing.T) {
	h := segment_header_make(1000, 100, 500)
	testing.expect(t, segment_header_valid(h), "well-formed segment header must be valid")
	testing.expect_value(t, size_of(Segment_Header), 64)

	zm := Zone_Map{min_ts_ns = h.min_ts_ns, max_ts_ns = h.max_ts_ns}
	testing.expect(t, zone_map_overlaps_time_range(zm, 400, 600), "overlapping range should match")
	testing.expect(t, !zone_map_overlaps_time_range(zm, 501, 900), "disjoint range should prune")

	bad := h
	bad.min_ts_ns = 600
	testing.expect(t, !segment_header_valid(bad), "inverted min/max timestamp should fail validation")
}
