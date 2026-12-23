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

@(test)
test_fast_hash_bytes_no_msb_cancellation :: proc(t: ^testing.T) {
	a: [40]u8
	b: [40]u8
	for i := 0; i < 40; i += 1 {
		a[i] = u8(i + 1)
		b[i] = u8(i + 1)
	}
	// Flip the same MSB bit in different 8-byte lanes; previously XOR canceled them.
	a[0] ~= 0x80
	b[8] ~= 0x80
	ha := fast_hash_bytes(a[:])
	hb := fast_hash_bytes(b[:])
	testing.expect(t, ha != 0 && hb != 0, "hashes must always be non-zero")
	testing.expect(t, ha != hb, "distinct 40-byte keys differing in lane MSBs must not collide")

	c := a
	c[16] ~= 0x01
	hc := fast_hash_bytes(c[:])
	testing.expect(t, ha != hc, "single-bit change in middle lane must change hash")

	d: [16]u8 = {1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16}
	e := d
	e[15] ~= 0x80
	testing.expect(t, fast_hash_bytes(d[:]) != fast_hash_bytes(e[:]), "medium key MSB flip must change hash")
}
