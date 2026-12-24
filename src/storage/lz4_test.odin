package storage

import "core:fmt"
import "core:math"
import "core:slice"
import "core:testing"

@(private)
roundtrip_lz4 :: proc(t: ^testing.T, input: []u8) {
	bound := lz4_compress_bound(len(input))
	comp := make([]u8, bound)
	defer delete(comp)

	cw, cok := lz4_compress_block(input, comp)
	testing.expect(t, cok, "lz4_compress_block failed")

	out := make([]u8, len(input))
	defer delete(out)

	dw, dok := lz4_decompress_block(comp[:cw], out)
	testing.expect(t, dok, "lz4_decompress_block failed")
	testing.expect_value(t, dw, len(input))
	testing.expect(t, slice.equal(input, out), "LZ4 round-trip mismatch")
}

@(test)
test_lz4_edge_lengths_and_patterns :: proc(t: ^testing.T) {
	// Empty and tiny sizes 1..20.
	roundtrip_lz4(t, nil)
	tiny: [20]u8
	for i := 0; i < len(tiny); i += 1 {
		tiny[i] = u8('A' + i)
		roundtrip_lz4(t, tiny[:i+1])
	}

	// All-zeros (RLE offset == 1).
	zeros := make([]u8, 8192)
	defer delete(zeros)
	roundtrip_lz4(t, zeros)

	// Repeating patterns with offsets 2, 3, 7, 16, 4096.
	for period in ([?]int{2, 3, 7, 16, 4096}) {
		buf := make([]u8, 16384)
		for i := 0; i < len(buf); i += 1 {
			buf[i] = u8((i % period) * 13 + 7)
		}
		roundtrip_lz4(t, buf)
		delete(buf)
	}

	// >128 KiB realistic observability log corpus.
	logs := make([dynamic]u8, 0, 140 * 1024)
	defer delete(logs)
	for i := 0; len(logs) < 140 * 1024; i += 1 {
		line := fmt.tprintf("ts=2026-12-24T01:00:%02dZ level=INFO service=checkout region=us-east-1 route=/v1/checkout status=200 msg=\"request completed successfully id=%d\"\n", i % 60, i)
		append(&logs, ..transmute([]u8)line)
	}
	roundtrip_lz4(t, logs[:])

	// Verify strong compression on realistic logs.
	comp := make([]u8, lz4_compress_bound(len(logs)))
	defer delete(comp)
	cw, cok := lz4_compress_block(logs[:], comp)
	testing.expect(t, cok)
	testing.expect(t, cw < len(logs) / 4, fmt.tprintf("expected >=4x on repetitive logs, got %d/%d", cw, len(logs)))

	// Incompressible PRNG bytes.
	rand_buf := make([]u8, 32768)
	defer delete(rand_buf)
	state: u64 = 0xDEADBEEF_CAFEBABE
	for i := 0; i < len(rand_buf); i += 1 {
		state ~= state << 13
		state ~= state >> 7
		state ~= state << 17
		rand_buf[i] = u8(state >> 32)
	}
	roundtrip_lz4(t, rand_buf)

	// Regression: matches ending 1..7 bytes before src_len - LZ4_LAST_LITERALS.
	for total_len := 20; total_len <= 64; total_len += 1 {
		for match_len := 4; match_len <= 16; match_len += 1 {
			if match_len + 12 > total_len {
				continue
			}
			buf := make([]u8, total_len)
			for i := 0; i < total_len; i += 1 {
				buf[i] = u8(0x20 + (i * 7))
			}
			// Copy match from offset 0 into position total_len - 5 - match_len (or earlier).
			pos := total_len - LZ4_LAST_LITERALS - match_len
			if pos >= match_len {
				for k := 0; k < match_len; k += 1 {
					buf[pos + k] = buf[k]
				}
				roundtrip_lz4(t, buf)
			}
			delete(buf)
		}
	}

	// Insufficient dst capacity must fail cleanly.
	small_dst: [4]u8
	_, sok := lz4_compress_block(logs[:], small_dst[:])
	testing.expect(t, !sok, "expected failure when dst is too small")
}

@(test)
test_lz4_framed_raw_and_lz4_selection :: proc(t: ^testing.T) {
	out := make([dynamic]u8)
	scratch := make([dynamic]u8)
	dst := make([dynamic]u8)
	defer {
		delete(out)
		delete(scratch)
		delete(dst)
	}

	// Small input falls back to RAW (zero-copy slice into out).
	short := transmute([]u8)string("hello world")
	c1 := block_compress_framed(short, &out, &scratch, 64)
	testing.expect_value(t, c1, BLOCK_CODEC_RAW)
	d1, ok1 := block_decompress_framed(out[:], &dst)
	testing.expect(t, ok1)
	testing.expect(t, slice.equal(short, d1))
	testing.expect(t, raw_data(d1) == &out[FRAMED_BLOCK_HDR_SIZE], "RAW framed block must be zero-copy")

	// Incompressible input falls back to RAW.
	clear(&out)
	rand_buf := make([]u8, 2048)
	defer delete(rand_buf)
	state: u64 = 0x12345678_9ABCDEF0
	for i := 0; i < len(rand_buf); i += 1 {
		state ~= state << 13
		state ~= state >> 7
		state ~= state << 17
		rand_buf[i] = u8(state >> 24)
	}
	c2 := block_compress_framed(rand_buf, &out, &scratch, 64)
	testing.expect_value(t, c2, BLOCK_CODEC_RAW)
	d2, ok2 := block_decompress_framed(out[:], &dst)
	testing.expect(t, ok2)
	testing.expect(t, slice.equal(rand_buf, d2))

	// Compressible input selects LZ4.
	clear(&out)
	rep := make([]u8, 4096)
	defer delete(rep)
	for i := 0; i < len(rep); i += 1 {
		rep[i] = u8('a' + (i % 16))
	}
	c3 := block_compress_framed(rep, &out, &scratch, 64)
	testing.expect_value(t, c3, BLOCK_CODEC_LZ4)
	testing.expect(t, len(out) < len(rep)/4)
	d3, ok3 := block_decompress_framed(out[:], &dst)
	testing.expect(t, ok3)
	testing.expect(t, slice.equal(rep, d3))
}

@(test)
test_lz4_corrupt_and_adversarial_inputs :: proc(t: ^testing.T) {
	dst: [64]u8
	dyn_dst := make([dynamic]u8)
	defer delete(dyn_dst)

	// Truncated framed header.
	_, ok_hdr := block_decompress_framed([]u8{1, 2, 3}, &dyn_dst)
	testing.expect(t, !ok_hdr)

	// Unknown codec.
	bad_codec := [8]u8{4, 0, 0, 0, 99, 0, 0, 0}
	_, ok_codec := block_decompress_framed(bad_codec[:], &dyn_dst)
	testing.expect(t, !ok_codec)

	// RAW header length mismatch.
	bad_raw := [10]u8{8, 0, 0, 0, BLOCK_CODEC_RAW, 0, 0, 0, 'a', 'b'}
	_, ok_raw := block_decompress_framed(bad_raw[:], &dyn_dst)
	testing.expect(t, !ok_raw)

	// Offset == 0.
	bad_off0 := []u8{0x10, 'A', 0x00, 0x00}
	_, ok_off0 := lz4_decompress_block(bad_off0, dst[:])
	testing.expect(t, !ok_off0)

	// Offset > output pos.
	bad_off_big := []u8{0x10, 'A', 0x05, 0x00}
	_, ok_off_big := lz4_decompress_block(bad_off_big, dst[:])
	testing.expect(t, !ok_off_big)

	// Truncated literal extra-length 0xFF run.
	bad_lit_run := []u8{0xF0, 0xFF, 0xFF}
	_, ok_lit_run := lz4_decompress_block(bad_lit_run, dst[:])
	testing.expect(t, !ok_lit_run)

	// Truncated match extra-length 0xFF run.
	bad_match_run := []u8{0x1F, 'A', 0x01, 0x00, 0xFF}
	_, ok_match_run := lz4_decompress_block(bad_match_run, dst[:])
	testing.expect(t, !ok_match_run)

	// Output buffer overflow.
	small_out: [4]u8
	overflow := []u8{0x50, '1', '2', '3', '4', '5'}
	_, ok_ovf := lz4_decompress_block(overflow, small_out[:])
	testing.expect(t, !ok_ovf)

	// Match length overflow past dst.
	match_ovf := []u8{0x1F, 'A', 0x01, 0x00, 0x10}
	_, ok_movf := lz4_decompress_block(match_ovf, small_out[:])
	testing.expect(t, !ok_movf)
}

@(test)
test_f64_byte_shuffle_roundtrip_and_ratio :: proc(t: ^testing.T) {
	n :: 8192
	vals := make([]f64, n)
	defer delete(vals)

	// Special IEEE-754 edge values in the first slots.
	vals[0] = math.copy_sign(f64(0.0), -1.0) // -0.0
	vals[1] = 0.0
	vals[2] = math.inf_f64(1)
	vals[3] = math.inf_f64(-1)
	vals[4] = math.nan_f64()
	vals[5] = 5e-324 // subnormal
	for i := 6; i < n; i += 1 {
		vals[i] = f64(15 + (i % 75)) + 0.25
	}

	shuffled := make([]u8, n * 8)
	defer delete(shuffled)
	f64_shuffle_encode(vals, shuffled)

	decoded := make([]f64, n)
	defer delete(decoded)
	f64_shuffle_decode(shuffled, decoded)

	for i := 0; i < n; i += 1 {
		testing.expect_value(t, transmute(u64)decoded[i], transmute(u64)vals[i])
	}

	// Byte-shuffled metrics should compress dramatically better with LZ4.
	comp := make([]u8, lz4_compress_bound(len(shuffled)))
	defer delete(comp)
	cw, cok := lz4_compress_block(shuffled, comp)
	testing.expect(t, cok)
	testing.expect(t, cw < len(shuffled) / 6, fmt.tprintf("expected >=6x on shuffled cpu_pct metrics, got %d/%d", cw, len(shuffled)))
}
