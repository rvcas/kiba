package query

import "core:testing"
import "../batch"
import "../storage"

@(test)
test_kseg_pruning_queries_sparse_fallback_and_groupby :: proc(t: ^testing.T) {
	n :: 256
	b := batch.batch_init(n, 32 * 1024)
	defer batch.batch_destroy(&b)

	pb := batch.payload_builder_init()
	defer batch.payload_builder_destroy(&pb)

	needle_trace: [16]u8 = {1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16}

	expected_q1: u64 = 0
	expected_checkout_count: u64 = 0
	expected_checkout_sum: i64 = 0
	expected_checkout_max: i64 = 0

	for i := 0; i < n; i += 1 {
		ts := i64(1_000_000 + i * 1000)
		svc := "checkout" if (i % 4 == 0) else ("payments" if (i % 4 == 1) else "search")
		sev := u8(21 if (i % 8 == 0) else 9)
		lat := i64(400 if (i >= 128 && i < 192 && i % 4 == 0) else 40)

		tid: [16]u8
		if i == 200 {
			tid = needle_trace
		} else {
			tid[0] = u8((i & 0xFF) | 0x80)
			tid[1] = u8((i >> 8) + 1)
		}

		batch.payload_builder_reset(&pb)
		batch.payload_put_str(&pb, "service", svc)
		batch.payload_put_i64(&pb, "latency_ms", lat)
		if i == 42 {
			batch.payload_put_str(&pb, "rare_debug_key", "found-me")
		}

		_ = batch.batch_append(
			&b,
			batch.Event_Envelope{
				timestamp_ns = ts,
				shard_key    = u64(i % 16),
				kind         = .Log,
				severity     = sev,
				trace_id     = tid,
			},
			batch.payload_builder_bytes(&pb),
		)

		if ts >= 1_128_000 && ts <= 1_191_000 && sev >= 17 && svc == "checkout" && lat > 250 {
			expected_q1 += 1
		}
		if svc == "checkout" {
			expected_checkout_count += 1
			expected_checkout_sum += lat
			if lat > expected_checkout_max {
				expected_checkout_max = lat
			}
		}
	}

	opts := storage.write_options_default()
	opts.granule_rows = 32 // 8 granules of 32 rows
	opts.promote_pct = 20

	raw, _ := storage.segment_encode_batch(&b, opts)
	defer delete(raw)

	r, ok := storage.segment_open(raw[:], true)
	testing.expect(t, ok, "segment_open must succeed")

	scratch := storage.scan_scratch_init(int(r.header.granule_rows))
	defer storage.scan_scratch_destroy(&scratch)

	// Q1: Time window + severity + promoted string + promoted int64 -> must prune non-matching granules!
	q1 := scan_segment(
		&r,
		Segment_Filter{
			has_time_range    = true,
			start_ns          = 1_128_000,
			end_ns            = 1_191_000,
			has_min_severity  = true,
			min_severity      = 17,
			has_str_eq        = true,
			str_col           = "service",
			str_val           = "checkout",
			has_i64_gt        = true,
			i64_col           = "latency_ms",
			i64_min_exclusive = 250,
		},
		&scratch,
	)
	testing.expect_value(t, q1.rows_matched, expected_q1)
	testing.expect_value(t, q1.granules_scanned, u32(2))
	testing.expect_value(t, q1.granules_pruned, u32(6))

	// Q2: Needle-in-a-haystack trace_id lookup -> bloom filter prunes nearly all granules.
	q2 := scan_segment(
		&r,
		Segment_Filter{
			has_trace_id = true,
			trace_id     = needle_trace,
		},
		&scratch,
	)
	testing.expect_value(t, q2.rows_matched, u64(1))
	testing.expect(t, q2.granules_pruned >= 6, "bloom filter should prune almost every non-matching granule")

	// Q3: Non-existent string literal prunes the ENTIRE segment via dictionary lookup.
	q3 := scan_segment(
		&r,
		Segment_Filter{
			has_str_eq = true,
			str_col    = "service",
			str_val    = "does-not-exist",
		},
		&scratch,
	)
	testing.expect_value(t, q3.rows_matched, u64(0))
	testing.expect_value(t, q3.granules_scanned, u32(0))
	testing.expect_value(t, q3.granules_pruned, u32(8))

	// Q4: Sparse-tail fallback query on a rare non-promoted key returns exact match.
	q4 := scan_segment(
		&r,
		Segment_Filter{
			has_str_eq = true,
			str_col    = "rare_debug_key",
			str_val    = "found-me",
		},
		&scratch,
	)
	testing.expect_value(t, q4.rows_matched, u64(1))

	// Q5: Dictionary-indexed Group-By aggregation across all rows.
	agg, aok := aggregate_group_by_str_dict(&r, "service", "latency_ms", &scratch)
	defer dict_group_agg_destroy(&agg)
	testing.expect(t, aok, "group-by aggregation must succeed")

	found_checkout := false
	for name, i in agg.group_names {
		if name == "checkout" {
			found_checkout = true
			testing.expect_value(t, agg.counts[i], expected_checkout_count)
			testing.expect_value(t, agg.sums[i], expected_checkout_sum)
			testing.expect_value(t, agg.maxs[i], expected_checkout_max)
		}
	}
	testing.expect(t, found_checkout, "checkout group must appear in aggregate")
}
