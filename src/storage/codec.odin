package storage

import "core:encoding/endian"
import "core:math/bits"

// align_up rounds n up to the next multiple of alignment (power of 2).
align_up :: #force_inline proc(n, alignment: int) -> int {
	mask := alignment - 1
	return (n + mask) & ~mask
}

// bitset_words returns the number of u64 words required to hold n bits.
bitset_words :: #force_inline proc(n: int) -> int {
	return (n + 63) / 64
}

bitset_set :: #force_inline proc(words: []u64, idx: int) {
	words[idx >> 6] |= u64(1) << u64(idx & 63)
}

bitset_get :: #force_inline proc(words: []u64, idx: int) -> bool {
	return (words[idx >> 6] & (u64(1) << u64(idx & 63))) != 0
}

bit_width_u64 :: #force_inline proc(v: u64) -> u8 {
	if v == 0 {
		return 0
	}
	return u8(64 - bits.count_leading_zeros(v))
}

bit_width_u32 :: #force_inline proc(v: u32) -> u8 {
	if v == 0 {
		return 0
	}
	return u8(32 - bits.count_leading_zeros(v))
}

// hash64_bytes computes a fast, well-avalanched 64-bit hash (FNV-1a + SplitMix64 finalizer).
hash64_bytes :: proc(data: []u8) -> u64 {
	h: u64 = 14695981039346656037
	for b in data {
		h ~= u64(b)
		h *= 1099511628211
	}
	return hash64_mix(h)
}

hash64_string :: #force_inline proc(s: string) -> u64 {
	return hash64_bytes(transmute([]u8)s)
}

// hash64_mix is the SplitMix64 finalizer for strong bit dispersion across all 64 bits.
hash64_mix :: #force_inline proc(x: u64) -> u64 {
	z := x
	z = (z ~ (z >> 30)) * 0xbf58476d1ce4e5b9
	z = (z ~ (z >> 27)) * 0x94d049bb133111eb
	return z ~ (z >> 31)
}

// bitpack_byte_len returns the exact number of bytes required to pack count values
// at bit_width bits per value.
bitpack_byte_len :: #force_inline proc(count: int, bit_width: u8) -> int {
	if count == 0 || bit_width == 0 {
		return 0
	}
	total_bits := count * int(bit_width)
	return (total_bits + 7) / 8
}

// bitpack_u64_encode_exact packs arbitrary bit widths 0..64 without accumulator overflow.
bitpack_u64_encode_exact :: proc(values: []u64, bit_width: u8, out: []u8) {
	if len(values) == 0 || bit_width == 0 {
		return
	}
	if bit_width == 64 {
		for v, i in values {
			endian.put_u64(out[i*8:(i+1)*8], .Little, v)
		}
		return
	}

	bw := uint(bit_width)
	acc: u128 = 0
	acc_bits: uint = 0
	pos := 0

	for v in values {
		acc |= u128(v) << acc_bits
		acc_bits += bw
		for acc_bits >= 8 {
			out[pos] = u8(acc & 0xFF)
			pos += 1
			acc >>= 8
			acc_bits -= 8
		}
	}
	if acc_bits > 0 {
		out[pos] = u8(acc & 0xFF)
	}
}

// bitpack_u64_decode unpacks len(dst) values of width bit_width from src.
bitpack_u64_decode_exact :: proc(src: []u8, bit_width: u8, dst: []u64) {
	if len(dst) == 0 {
		return
	}
	if bit_width == 0 {
		for i := 0; i < len(dst); i += 1 {
			dst[i] = 0
		}
		return
	}
	if bit_width == 64 {
		for i := 0; i < len(dst); i += 1 {
			v, _ := endian.get_u64(src[i*8:(i+1)*8], .Little)
			dst[i] = v
		}
		return
	}

	bw := uint(bit_width)
	mask := (u128(1) << bw) - 1
	acc: u128 = 0
	acc_bits: uint = 0
	pos := 0
	n := len(dst)

	for i := 0; i < n; i += 1 {
		for acc_bits < bw {
			acc |= u128(src[pos]) << acc_bits
			pos += 1
			acc_bits += 8
		}
		dst[i] = u64(acc & mask)
		acc >>= bw
		acc_bits -= bw
	}
}

// bitpack_u32_encode packs u32 values (e.g., dictionary IDs) at bit_width (0..32) bits/value.
bitpack_u32_encode :: proc(values: []u32, bit_width: u8, out: []u8) {
	if len(values) == 0 || bit_width == 0 {
		return
	}
	if bit_width == 32 {
		for v, i in values {
			endian.put_u32(out[i*4:(i+1)*4], .Little, v)
		}
		return
	}

	bw := uint(bit_width)
	acc: u64 = 0
	acc_bits: uint = 0
	pos := 0

	for v in values {
		acc |= u64(v) << acc_bits
		acc_bits += bw
		for acc_bits >= 8 {
			out[pos] = u8(acc & 0xFF)
			pos += 1
			acc >>= 8
			acc_bits -= 8
		}
	}
	if acc_bits > 0 {
		out[pos] = u8(acc & 0xFF)
	}
}

// bitpack_u32_decode unpacks len(dst) u32 values at bit_width (0..32) bits/value.
bitpack_u32_decode :: proc(src: []u8, bit_width: u8, dst: []u32) {
	if len(dst) == 0 {
		return
	}
	if bit_width == 0 {
		for i := 0; i < len(dst); i += 1 {
			dst[i] = 0
		}
		return
	}
	if bit_width == 32 {
		for i := 0; i < len(dst); i += 1 {
			v, _ := endian.get_u32(src[i*4:(i+1)*4], .Little)
			dst[i] = v
		}
		return
	}

	bw := uint(bit_width)
	mask := (u64(1) << bw) - 1
	acc: u64 = 0
	acc_bits: uint = 0
	pos := 0
	n := len(dst)

	for i := 0; i < n; i += 1 {
		for acc_bits < bw {
			acc |= u64(src[pos]) << acc_bits
			pos += 1
			acc_bits += 8
		}
		dst[i] = u32(acc & mask)
		acc >>= bw
		acc_bits -= bw
	}
}

// ts_granule_encode delta-encodes a monotonically non-decreasing slice of i64 timestamps
// into out: [base_ts: i64][bit_width: u8][bitpacked deltas for indices 1..n-1].
ts_granule_encode :: proc(ts: []i64, scratch_deltas: []u64, out: ^[dynamic]u8) {
	n := len(ts)
	if n == 0 {
		return
	}

	base := ts[0]
	max_delta: u64 = 0
	for i := 1; i < n; i += 1 {
		d := u64(ts[i]) - u64(ts[i-1])
		scratch_deltas[i-1] = d
		if d > max_delta {
			max_delta = d
		}
	}

	bw := bit_width_u64(max_delta)
	packed_len := bitpack_byte_len(n-1, bw)

	start := len(out)
	resize(out, start + 9 + packed_len)
	endian.put_i64(out[start:start+8], .Little, base)
	out[start+8] = bw
	if packed_len > 0 {
		bitpack_u64_encode_exact(scratch_deltas[:n-1], bw, out[start+9:start+9+packed_len])
	}
}

// ts_granule_decode reconstructs a delta+bitpacked timestamp granule into dst.
ts_granule_decode :: proc(src: []u8, dst: []i64, scratch_deltas: []u64) -> bool {
	n := len(dst)
	if n == 0 {
		return true
	}
	if len(src) < 9 {
		return false
	}

	base, ok := endian.get_i64(src[0:8], .Little)
	if !ok {
		return false
	}
	bw := src[8]
	if bw > 64 {
		return false
	}
	packed_len := bitpack_byte_len(n-1, bw)
	if len(src) < 9+packed_len {
		return false
	}

	dst[0] = base
	if n > 1 {
		bitpack_u64_decode_exact(src[9:9+packed_len], bw, scratch_deltas[:n-1])
		acc := u64(base)
		for i := 1; i < n; i += 1 {
			acc += scratch_deltas[i-1]
			dst[i] = i64(acc)
		}
	}
	return true
}

// for_i64_granule_encode Frame-of-Reference + bitpacks a slice of i64 values into out:
// [min_val: i64][bit_width: u8][bitpacked (val - min_val) for 0..n-1].
for_i64_granule_encode :: proc(vals: []i64, scratch_u64: []u64, out: ^[dynamic]u8) {
	n := len(vals)
	if n == 0 {
		return
	}

	min_v := vals[0]
	for i := 1; i < n; i += 1 {
		if vals[i] < min_v {
			min_v = vals[i]
		}
	}

	max_diff: u64 = 0
	for i := 0; i < n; i += 1 {
		d := u64(vals[i]) - u64(min_v)
		scratch_u64[i] = d
		if d > max_diff {
			max_diff = d
		}
	}

	bw := bit_width_u64(max_diff)
	packed_len := bitpack_byte_len(n, bw)

	start := len(out)
	resize(out, start + 9 + packed_len)
	endian.put_i64(out[start:start+8], .Little, min_v)
	out[start+8] = bw
	if packed_len > 0 {
		bitpack_u64_encode_exact(scratch_u64[:n], bw, out[start+9:start+9+packed_len])
	}
}

// for_i64_granule_decode unpacks a Frame-of-Reference + bitpacked i64 granule into dst.
for_i64_granule_decode :: proc(src: []u8, dst: []i64, scratch_u64: []u64) -> bool {
	n := len(dst)
	if n == 0 {
		return true
	}
	if len(src) < 9 {
		return false
	}

	min_v, ok := endian.get_i64(src[0:8], .Little)
	if !ok {
		return false
	}
	bw := src[8]
	if bw > 64 {
		return false
	}
	packed_len := bitpack_byte_len(n, bw)
	if len(src) < 9+packed_len {
		return false
	}

	bitpack_u64_decode_exact(src[9:9+packed_len], bw, scratch_u64[:n])
	base := u64(min_v)
	for i := 0; i < n; i += 1 {
		dst[i] = i64(base + scratch_u64[i])
	}
	return true
}
