package storage

import "core:fmt"
import "core:slice"
import "core:testing"
import "../batch"

@(test)
test_bitpack_u64_edge_widths :: proc(t: ^testing.T) {
	widths := [?]u8{0, 1, 2, 3, 7, 13, 16, 24, 31, 32, 33, 48, 57, 63, 64}
	n :: 600 // 2 full 256-value SIMD-BP256 blocks + 88-value scalar tail

	src := make([]u64, n)
	dst := make([]u64, n)
	defer {
		delete(src)
		delete(dst)
	}

	for bw in widths {
		mask: u64 = max(u64) if bw == 64 else ((u64(1) << uint(bw)) - 1)
		for i := 0; i < n; i += 1 {
			src[i] = (u64(i) * 0x9e3779b97f4a7c15 + 17) & mask
		}

		buf := make([]u8, bitpack_byte_len(n, bw))
		defer delete(buf)

		bitpack_u64_encode_exact(src, bw, buf)
		bitpack_u64_decode_exact(buf, bw, dst)

		for i := 0; i < n; i += 1 {
			testing.expect_value(t, dst[i], src[i])
		}
	}
}

@(test)
test_bitpack_u32_edge_widths :: proc(t: ^testing.T) {
	widths := [?]u8{0, 1, 2, 3, 5, 7, 8, 11, 16, 21, 29, 31, 32}
	n :: 600 // 2 full 256-value SIMD-BP256 blocks + 88-value scalar tail

	src := make([]u32, n)
	dst := make([]u32, n)
	defer {
		delete(src)
		delete(dst)
	}

	for bw in widths {
		mask: u32 = max(u32) if bw == 32 else ((u32(1) << uint(bw)) - 1)
		for i := 0; i < n; i += 1 {
			src[i] = (u32(i) * 2654435761 + 7) & mask
		}

		buf := make([]u8, bitpack_byte_len(n, bw))
		defer delete(buf)

		bitpack_u32_encode(src, bw, buf)
		bitpack_u32_decode(buf, bw, dst)

		for i := 0; i < n; i += 1 {
			testing.expect_value(t, dst[i], src[i])
		}
	}
}

@(test)
test_flat_str_map_growth_and_lookup :: proc(t: ^testing.T) {
	m := flat_str_map_init(16)
	defer flat_str_map_destroy(&m)

	keys := make([]string, 300)
	buf := make([]u8, 300 * 12)
	defer {
		delete(keys)
		delete(buf)
	}

	for i := 0; i < 300; i += 1 {
		off := i * 12
		buf[off + 0] = 'k'
		buf[off + 1] = 'e'
		buf[off + 2] = 'y'
		buf[off + 3] = '_'
		buf[off + 4] = u8('0' + (i / 100))
		buf[off + 5] = u8('0' + ((i / 10) % 10))
		buf[off + 6] = u8('0' + (i % 10))
		keys[i] = string(buf[off : off+7])

		v, existed := flat_str_map_get_or_insert(&m, keys[i], u32(i + 1000))
		testing.expect(t, !existed, "first insert should not report existed")
		testing.expect_value(t, v, u32(i + 1000))
	}

	for i := 0; i < 300; i += 1 {
		v, ok := flat_str_map_get(&m, keys[i])
		testing.expect(t, ok, "inserted key must be found after growth")
		testing.expect_value(t, v, u32(i + 1000))
	}

	_, missing := flat_str_map_get(&m, "not_present")
	testing.expect(t, !missing, "absent key must not be found")
}

@(test)
test_ts_and_for_granule_codecs :: proc(t: ^testing.T) {
	ts_in := [?]i64{1_700_000_000_000, 1_700_000_000_050, 1_700_000_000_050, 1_700_000_005_123, 1_700_000_100_000}
	ts_out: [len(ts_in)]i64
	scratch: [len(ts_in)]u64

	enc := make([dynamic]u8, 0, 64)
	defer delete(enc)

	ts_granule_encode(ts_in[:], scratch[:], &enc)
	testing.expect(t, ts_granule_decode(enc[:], ts_out[:], scratch[:]), "ts decode must succeed")
	for i := 0; i < len(ts_in); i += 1 {
		testing.expect_value(t, ts_out[i], ts_in[i])
	}

	// Test FOR codec with negative and positive values.
	vals_in := [?]i64{-500, -10, 0, 42, 12345, -500}
	vals_out: [len(vals_in)]i64
	scratch2: [len(vals_in)]u64
	clear(&enc)

	for_i64_granule_encode(vals_in[:], scratch2[:], &enc)
	testing.expect(t, for_i64_granule_decode(enc[:], vals_out[:], scratch2[:]), "for_i64 decode must succeed")
	for i := 0; i < len(vals_in); i += 1 {
		testing.expect_value(t, vals_out[i], vals_in[i])
	}
}

@(test)
test_split_block_bloom_filter :: proc(t: ^testing.T) {
	blocks := make([]Bloom_Block, bloom_block_count_for_keys(2000, 10))
	defer delete(blocks)

	for i := u64(0); i < 2000; i += 1 {
		bloom_insert(blocks, hash64_mix(i + 1))
	}

	// Zero false negatives.
	for i := u64(0); i < 2000; i += 1 {
		testing.expect(t, bloom_may_contain(blocks, hash64_mix(i + 1)), "bloom must never have false negatives")
	}

	// False positive rate should be well under 5%.
	fp := 0
	for i := u64(100_000); i < 102_000; i += 1 {
		if bloom_may_contain(blocks, hash64_mix(i)) {
			fp += 1
		}
	}
	testing.expect(t, fp < 100, "bloom false positive rate should stay low")
}

@(test)
test_kseg_dynamic_shredding_roundtrip_and_checksum :: proc(t: ^testing.T) {
	b := batch.batch_init(32, 4096)
	defer batch.batch_destroy(&b)

	pb := batch.payload_builder_init()
	defer batch.payload_builder_destroy(&pb)

	// Append 20 rows intentionally out of timestamp order to verify sorting on flush.
	for i := 0; i < 20; i += 1 {
		batch.payload_builder_reset(&pb)
		batch.payload_put_str(&pb, "service", "checkout" if (i % 2 == 0) else "payments")
		batch.payload_put_i64(&pb, "latency_ms", i64(10 + i*25))
		batch.payload_put_f64(&pb, "cpu_pct", f64(i) * 1.5)
		batch.payload_put_bool(&pb, "is_canary", i % 4 == 0)

		// Mixed-type key ("mixed") must NOT be promoted; must survive losslessly in sparse tail.
		if i % 2 == 0 {
			batch.payload_put_i64(&pb, "mixed", i64(i))
		} else {
			batch.payload_put_str(&pb, "mixed", "text-val")
		}

		// Rare key ("rare_tag") appears on only 1 row (5% < 20% threshold) -> stays in sparse tail.
		if i == 7 {
			batch.payload_put_str(&pb, "rare_tag", "needle-value")
		}

		ts := i64(1000 + (19 - i) * 100)
		_ = batch.batch_append(
			&b,
			batch.Event_Envelope{
				timestamp_ns = ts,
				shard_key    = u64(i),
				kind         = .Log,
				severity     = u8(9 + (i % 3) * 4),
			},
			batch.payload_builder_bytes(&pb),
		)
	}

	opts := write_options_default()
	opts.granule_rows = 8
	opts.promote_pct = 20

	raw, wstats := segment_encode_batch(&b, opts)
	defer delete(raw)

	testing.expect_value(t, wstats.row_count, u64(20))
	testing.expect_value(t, wstats.granule_count, u32(3))
	testing.expect_value(t, wstats.promoted_col_count, u32(4)) // service, latency_ms, cpu_pct, is_canary

	r, ok := segment_open(raw[:], true)
	testing.expect(t, ok, "segment_open with checksum verification must succeed")
	testing.expect_value(t, r.header.min_ts_ns, i64(1000))
	testing.expect_value(t, r.header.max_ts_ns, i64(2900))

	// Verify promoted vs sparse classification.
	_, has_service := segment_find_col(&r, "service")
	_, has_latency := segment_find_col(&r, "latency_ms")
	_, has_cpu := segment_find_col(&r, "cpu_pct")
	_, has_canary := segment_find_col(&r, "is_canary")
	_, has_mixed := segment_find_col(&r, "mixed")
	_, has_rare := segment_find_col(&r, "rare_tag")

	testing.expect(t, has_service, "service should be promoted")
	testing.expect(t, has_latency, "latency_ms should be promoted")
	testing.expect(t, has_cpu, "cpu_pct should be promoted")
	testing.expect(t, has_canary, "is_canary should be promoted")
	testing.expect(t, !has_mixed, "mixed-type key must stay in sparse tail")
	testing.expect(t, !has_rare, "rare key below threshold must stay in sparse tail")

	// Verify timestamps are monotonically sorted across all granules.
	scratch := scan_scratch_init(int(r.header.granule_rows))
	defer scan_scratch_destroy(&scratch)

	prev_ts := min(i64)
	for g := 0; g < len(r.granules); g += 1 {
		ts_slice, dok := segment_decode_ts_granule(&r, g, &scratch)
		testing.expect(t, dok, "ts granule decode must succeed")
		for ts in ts_slice {
			testing.expect(t, ts >= prev_ts, "timestamps must be sorted")
			prev_ts = ts
		}
	}

	// Verify checksum catches single-bit corruption.
	raw[len(raw)-1] ~= 0x01
	_, bad_ok := segment_open(raw[:], true)
	testing.expect(t, !bad_ok, "corrupted .kseg must fail checksum check")
}

@(test)
test_kseg_v1_vs_lz4_compat_and_compression :: proc(t: ^testing.T) {
	n :: 256
	b := batch.batch_init(n, n * 300)
	defer batch.batch_destroy(&b)
	pb := batch.payload_builder_init(256)
	defer batch.payload_builder_destroy(&pb)

	for i := 0; i < n; i += 1 {
		batch.payload_builder_reset(&pb)
		batch.payload_put_str(&pb, "service", "checkout" if i % 2 == 0 else "search")
		// High-cardinality log bodies (>4 KiB total dict) that compress heavily with LZ4.
		body := "INFO handled HTTP POST /v1/checkout/orders status=200 upstream=payments.internal region=us-east-1 msg=request_ok"
		if i % 4 == 0 {
			body = "WARN retrying HTTP POST /v1/checkout/orders status=503 upstream=payments.internal region=us-west-2 msg=upstream_timeout"
		}
		batch.payload_put_str(&pb, "body", body)
		// Unique per-row message variant to push dict bytes well past 4 KiB.
		if i < 96 {
			uniq_msg := fmt.tprintf("INFO request_id=req-%06d service=checkout route=/v1/checkout/orders/confirm status=200 region=us-east-1", i)
			batch.payload_put_str(&pb, "detail", uniq_msg)
		}
		batch.payload_put_f64(&pb, "cpu_pct", f64(25 + (i % 40)) + 0.25)
		batch.payload_put_f64(&pb, "duration_s", f64(i % 10) * 0.125)
		batch.payload_put_i64(&pb, "http.status", 200 if i % 4 != 0 else 503)

		// Leave middle granule (rows 64..127) with NO sparse tail to exercise empty sparse blocks!
		if (i < 64 || i >= 128) && (i % 4 == 0) {
			batch.payload_put_str(&pb, "rare_trace_note", "retrying upstream connection pool after transient reset")
			batch.payload_put_i64(&pb, "rare_attempt", i64(1 + (i % 3)))
		}

		_ = batch.batch_append(
			&b,
			batch.Event_Envelope{
				timestamp_ns = i64(1_700_000_000_000_000_000 + i * 1_000_000),
				shard_key    = u64(i),
				kind         = .Log,
				severity     = 9 if i % 4 != 0 else 17,
			},
			batch.payload_builder_bytes(&pb),
		)
	}

	opts_v1 := write_options_default()
	opts_v1.granule_rows = 64
	opts_v1.promote_pct = 15
	opts_v1.disable_lz4 = true

	opts_lz4 := opts_v1
	opts_lz4.disable_lz4 = false

	raw_v1, stats_v1 := segment_encode_batch(&b, opts_v1)
	defer delete(raw_v1)
	raw_lz4, stats_lz4 := segment_encode_batch(&b, opts_lz4)
	defer delete(raw_lz4)

	r_v1, ok_v1 := segment_open(raw_v1[:], true)
	testing.expect(t, ok_v1, "v1 uncompressed segment_open must succeed")
	testing.expect_value(t, r_v1.header.flags, u16(0))

	r_lz4, ok_lz4 := segment_open(raw_lz4[:], true)
	testing.expect(t, ok_lz4, "LZ4 compressed segment_open must succeed")
	testing.expect_value(t, r_lz4.header.flags, KSEG_KNOWN_FLAGS)

	testing.expect(
		t,
		stats_lz4.segment_bytes < stats_v1.segment_bytes,
		fmt.tprintf("expected LZ4 segment (%dB) smaller than v1 (%dB)", stats_lz4.segment_bytes, stats_v1.segment_bytes),
	)

	// Reconstruct both segments into Event_Batches and verify exact payload/envelope equality.
	rec_v1 := batch.batch_init(n, n * 300)
	defer batch.batch_destroy(&rec_v1)
	rec_lz4 := batch.batch_init(n, n * 300)
	defer batch.batch_destroy(&rec_lz4)

	scratch := scan_scratch_init(64)
	defer scan_scratch_destroy(&scratch)

	testing.expect(t, segment_reconstruct_into_batch(&r_v1, &rec_v1, &scratch))
	testing.expect(t, segment_reconstruct_into_batch(&r_lz4, &rec_lz4, &scratch))
	testing.expect_value(t, rec_v1.count, u32(n))
	testing.expect_value(t, rec_lz4.count, u32(n))
	testing.expect(t, slice.equal(rec_v1.timestamps_ns[:n], rec_lz4.timestamps_ns[:n]))
	testing.expect(t, slice.equal(rec_v1.severities[:n], rec_lz4.severities[:n]))
	testing.expect(t, slice.equal(rec_v1.payload_arena[:], rec_lz4.payload_arena[:]))

	// Verify cold .kmeta extraction + single-pass sparse range check on LZ4 segment.
	meta, mok := segment_extract_cold_meta(raw_lz4[:])
	defer delete(meta)
	testing.expect(t, mok, "cold meta extraction must succeed for LZ4 segment")
	empty_sp := segment_sparse_data_ranges(&r_lz4, u64(len(raw_lz4)), []u32{0, 1, 2, 3})
	defer delete(empty_sp)
	testing.expect_value(t, len(empty_sp), 0)
}

