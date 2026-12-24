package kql

import "core:math"
import "core:os"
import "core:slice"
import "core:strings"
import "core:testing"
import "../batch"
import "../shard"
import "../storage"

@(private)
SIMD_TEST_OPS := [?]Plan_Op{.Eq, .Neq, .Lt, .Lte, .Gt, .Gte}

@(private)
SIMD_TEST_LENS := [?]int{0, 1, 3, 4, 7, 8, 15, 16, 31, 32, 63, 64, 65, 127, 128, 129, 8192}

@(test)
test_simd_mask_u8_parity :: proc(t: ^testing.T) {
	max_n :: 8192
	vals := make([]u8, max_n)
	defer delete(vals)
	for i := 0; i < max_n; i += 1 {
		vals[i] = u8((i * 37 + 13) & 0xFF)
	}
	got := make([]u64, storage.bitset_words(max_n))
	want := make([]u64, storage.bitset_words(max_n))
	defer {
		delete(got)
		delete(want)
	}

	targets := [?]i64{-5, 0, 17, 127, 128, 255, 300}
	for rc in SIMD_TEST_LENS {
		wn := storage.bitset_words(rc)
		sub := vals[:rc]
		for op in SIMD_TEST_OPS {
			for tgt in targets {
				// Poison output buffer to prove every bit [0..rc) is overwritten cleanly.
				for w := 0; w < wn; w += 1 {
					got[w] = 0xAAAA_5555_AAAA_5555
					want[w] = 0
				}
				simd_mask_u8(sub, op, tgt, got[:wn])
				for i := 0; i < rc; i += 1 {
					if cmp_i64(op, i64(sub[i]), tgt) {
						storage.bitset_set(want[:wn], i)
					}
				}
				testing.expect(t, slice.equal(got[:wn], want[:wn]), "simd_mask_u8 mismatch")
			}
		}
	}
}

@(test)
test_simd_mask_u32_eq_and_dict_match_parity :: proc(t: ^testing.T) {
	max_n :: 8192
	vals := make([]u32, max_n)
	defer delete(vals)
	for i := 0; i < max_n; i += 1 {
		vals[i] = u32((i * 19 + 5) % 64)
	}
	dm := make([]bool, 64)
	defer delete(dm)
	for i := 0; i < 64; i += 1 {
		dm[i] = (i % 5 == 0) || (i == 63)
	}

	got := make([]u64, storage.bitset_words(max_n))
	want := make([]u64, storage.bitset_words(max_n))
	defer {
		delete(got)
		delete(want)
	}

	for rc in SIMD_TEST_LENS {
		wn := storage.bitset_words(rc)
		sub := vals[:rc]

		// u32_eq
		for tgt in ([?]u32{0, 5, 31, 63, 999}) {
			for w := 0; w < wn; w += 1 {
				got[w] = 0xFFFF_FFFF_FFFF_FFFF
				want[w] = 0
			}
			simd_mask_u32_eq(sub, tgt, got[:wn])
			for i := 0; i < rc; i += 1 {
				if sub[i] == tgt {
					storage.bitset_set(want[:wn], i)
				}
			}
			testing.expect(t, slice.equal(got[:wn], want[:wn]), "simd_mask_u32_eq mismatch")
		}

		// dict_match
		for w := 0; w < wn; w += 1 {
			got[w] = 0xDEAD_BEEF_DEAD_BEEF
			want[w] = 0
		}
		word_mask_dict_match(sub, dm, got[:wn])
		for i := 0; i < rc; i += 1 {
			if dm[sub[i]] {
				storage.bitset_set(want[:wn], i)
			}
		}
		testing.expect(t, slice.equal(got[:wn], want[:wn]), "word_mask_dict_match mismatch")
	}
}

@(test)
test_simd_mask_i64_and_range_parity :: proc(t: ^testing.T) {
	max_n :: 8192
	vals := make([]i64, max_n)
	defer delete(vals)
	vals[0] = min(i64)
	vals[1] = -1
	vals[2] = 0
	vals[3] = 1
	vals[4] = max(i64)
	for i := 5; i < max_n; i += 1 {
		vals[i] = i64((i % 200) - 100) * 1_000_000
	}

	got := make([]u64, storage.bitset_words(max_n))
	want := make([]u64, storage.bitset_words(max_n))
	defer {
		delete(got)
		delete(want)
	}

	targets := [?]i64{min(i64), -100_000_000, -1, 0, 1, 50_000_000, max(i64)}
	for rc in SIMD_TEST_LENS {
		wn := storage.bitset_words(rc)
		sub := vals[:rc]
		for op in SIMD_TEST_OPS {
			for tgt in targets {
				for w := 0; w < wn; w += 1 {
					got[w] = 0x5555_AAAA_5555_AAAA
					want[w] = 0
				}
				simd_mask_i64(sub, op, tgt, got[:wn])
				for i := 0; i < rc; i += 1 {
					if cmp_i64(op, sub[i], tgt) {
						storage.bitset_set(want[:wn], i)
					}
				}
				testing.expect(t, slice.equal(got[:wn], want[:wn]), "simd_mask_i64 mismatch")
			}
		}

		// Range trim parity
		lo := i64(-25_000_000)
		hi := i64(25_000_000)
		for w := 0; w < wn; w += 1 {
			got[w] = 0
			want[w] = 0
		}
		for i := 0; i < rc; i += 1 {
			if (i & 3) != 1 {
				storage.bitset_set(got[:wn], i)
				if sub[i] >= lo && sub[i] <= hi {
					storage.bitset_set(want[:wn], i)
				}
			}
		}
		simd_and_i64_range(sub, lo, hi, got[:wn])
		testing.expect(t, slice.equal(got[:wn], want[:wn]), "simd_and_i64_range mismatch")
	}
}

@(test)
test_simd_mask_f64_ieee754_parity :: proc(t: ^testing.T) {
	max_n :: 8192
	vals := make([]f64, max_n)
	defer delete(vals)
	vals[0] = math.nan_f64()
	vals[1] = math.copy_sign(f64(0.0), -1.0) // -0.0
	vals[2] = 0.0
	vals[3] = math.inf_f64(-1)
	vals[4] = math.inf_f64(1)
	for i := 5; i < max_n; i += 1 {
		vals[i] = f64((i % 100) - 50) * 0.5
		if i % 17 == 0 {
			vals[i] = math.nan_f64()
		}
	}

	got := make([]u64, storage.bitset_words(max_n))
	want := make([]u64, storage.bitset_words(max_n))
	defer {
		delete(got)
		delete(want)
	}

	targets := [?]f64{0.0, -10.5, 25.0, math.inf_f64(-1), math.inf_f64(1), math.nan_f64()}
	for rc in SIMD_TEST_LENS {
		wn := storage.bitset_words(rc)
		sub := vals[:rc]
		for op in SIMD_TEST_OPS {
			for tgt in targets {
				for w := 0; w < wn; w += 1 {
					got[w] = 0xCAFE_BABE_CAFE_BABE
					want[w] = 0
				}
				simd_mask_f64(sub, op, tgt, got[:wn])
				for i := 0; i < rc; i += 1 {
					if cmp_f64(op, sub[i], tgt) {
						storage.bitset_set(want[:wn], i)
					}
				}
				testing.expect(t, slice.equal(got[:wn], want[:wn]), "simd_mask_f64 mismatch")
			}
		}
	}
}

@(test)
test_word_mask_bool_and_presence_parity :: proc(t: ^testing.T) {
	total_bits :: 8400
	total_words := storage.bitset_words(total_bits)
	bbits := make([]u64, total_words)
	pres := make([]u64, total_words)
	got := make([]u64, storage.bitset_words(8192))
	want := make([]u64, storage.bitset_words(8192))
	defer {
		delete(bbits)
		delete(pres)
		delete(got)
		delete(want)
	}
	for i := 0; i < total_bits; i += 1 {
		if (i * 7 + 3) % 5 < 2 {
			storage.bitset_set(bbits, i)
		}
		if (i * 11 + 1) % 3 != 0 {
			storage.bitset_set(pres, i)
		}
	}

	offsets := [?]int{0, 5, 63, 64}
	for r0 in offsets {
		for rc in SIMD_TEST_LENS {
			wn := storage.bitset_words(rc)
			if wn == 0 {
				continue
			}
			for all_pres in ([?]bool{false, true}) {
				for want_eq in ([?]bool{false, true}) {
					for w := 0; w < wn; w += 1 {
						got[w] = 0x1234_5678_9ABC_DEF0
						want[w] = 0
					}
					word_mask_bool(bbits, pres, r0, rc, all_pres, want_eq, got[:wn])
					for i := 0; i < rc; i += 1 {
						p_ok := all_pres || storage.bitset_get(pres, r0 + i)
						if p_ok && storage.bitset_get(bbits, r0 + i) == want_eq {
							storage.bitset_set(want[:wn], i)
						}
					}
					testing.expect(t, slice.equal(got[:wn], want[:wn]), "word_mask_bool mismatch")
				}
			}

			// mask_apply_presence
			for w := 0; w < wn; w += 1 {
				got[w] = max(u64)
				want[w] = 0
			}
			mask_apply_presence(got[:wn], pres, r0, rc)
			for i := 0; i < rc; i += 1 {
				if storage.bitset_get(pres, r0 + i) {
					storage.bitset_set(want[:wn], i)
				}
			}
			testing.expect(t, slice.equal(got[:wn], want[:wn]), "mask_apply_presence mismatch")
		}
	}
}

@(test)
test_shard_list_fields_with_lz4_compressed_dict :: proc(t: ^testing.T) {
	tmp_dir, derr := os.make_directory_temp("", "kiba-lz4-fields-*", context.allocator)
	testing.expect(t, derr == nil)
	defer {
		_ = os.remove_all(tmp_dir)
		delete(tmp_dir)
	}

	opts := shard.shard_options_default()
	opts.sync_mode = .None
	opts.write_opts.disable_lz4 = false
	opts.write_opts.promote_pct = 50
	s, _, ok := shard.shard_open(tmp_dir, opts)
	testing.expect(t, ok)
	defer shard.shard_close(&s)

	b := batch.batch_init(128, 128 * 256)
	defer batch.batch_destroy(&b)
	pb := batch.payload_builder_init(256)
	defer batch.payload_builder_destroy(&pb)

	for i := 0; i < 128; i += 1 {
		batch.payload_builder_reset(&pb)
		batch.payload_put_str(&pb, "service", "checkout-api" if i % 2 == 0 else "billing-worker")
		body := "request completed successfully after calling downstream payment processor cluster us-east-1"
		batch.payload_put_str(&pb, "body", body)
		batch.payload_put_f64(&pb, "cpu_pct", f64(20 + (i % 50)) + 0.5)
		_ = batch.batch_append(
			&b,
			batch.Event_Envelope{
				timestamp_ns = i64(1_700_000_000_000_000_000 + i * 1_000_000),
				shard_key    = u64(i),
				kind         = .Log,
				severity     = 9,
			},
			batch.payload_builder_bytes(&pb),
		)
	}

	testing.expect(t, shard.shard_append_batch(&s, &b))
	testing.expect(t, shard.shard_flush(&s))

	wire: [dynamic]u8
	defer delete(wire)
	shard.shard_list_fields(&s, &wire)
	as_str := string(wire[:])
	testing.expect(t, strings.contains(as_str, "checkout-api"), "expected checkout-api sample from LZ4 dict")
	testing.expect(t, strings.contains(as_str, "billing-worker"), "expected billing-worker sample from LZ4 dict")
	testing.expect(t, strings.contains(as_str, "cpu_pct"), "expected cpu_pct field listed")
}
