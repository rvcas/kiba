package storage

import "base:intrinsics"
import "core:encoding/endian"
import "core:math/bits"
import "core:mem"
import "core:simd"

u32x8 :: #simd[8]u32
u64x4 :: #simd[4]u64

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

bitset_clear :: #force_inline proc(words: []u64, idx: int) {
	words[idx >> 6] &~= u64(1) << u64(idx & 63)
}

bitset_get :: #force_inline proc(words: []u64, idx: int) -> bool {
	return (words[idx >> 6] & (u64(1) << u64(idx & 63))) != 0
}

// bitset_all_set returns true if every bit in [r0, r0+rc) is set to 1.
// Used to enable zero-branch, bitset-free hot loops on dense granules.
bitset_all_set :: proc(words: []u64, r0, rc: int) -> bool {
	if rc == 0 {
		return true
	}
	// Fast path when r0 is 64-bit aligned (always true for 8,192-row granules).
	if (r0 & 63) == 0 {
		w0 := r0 >> 6
		full_words := rc >> 6
		for i := 0; i < full_words; i += 1 {
			if words[w0 + i] != max(u64) {
				return false
			}
		}
		rem := rc & 63
		if rem > 0 {
			mask := (u64(1) << uint(rem)) - 1
			if (words[w0 + full_words] & mask) != mask {
				return false
			}
		}
		return true
	}
	for i := 0; i < rc; i += 1 {
		if !bitset_get(words, r0 + i) {
			return false
		}
	}
	return true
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

// hash64_bytes computes a fast, 4-way word-striped 64-bit hash (used for bloom filters and segment checksums).
hash64_bytes :: #force_inline proc(data: []u8) -> u64 {
	return fast_hash_bytes(data)
}

hash64_string :: #force_inline proc(s: string) -> u64 {
	return fast_hash_bytes(transmute([]u8)s)
}

// hash64_mix is the SplitMix64 finalizer for strong bit dispersion across all 64 bits.
hash64_mix :: #force_inline proc(x: u64) -> u64 {
	z := x
	z = (z ~ (z >> 30)) * 0xbf58476d1ce4e5b9
	z = (z ~ (z >> 27)) * 0x94d049bb133111eb
	return z ~ (z >> 31)
}

NUM_VBUCKETS :: 64

// vbucket_of maps any 64-bit shard_key deterministically to a virtual bucket in [0, 64).
// Matches Go's internal/shard.VBucket bit-for-bit for RF>1 disjoint reads & online rebalancing.
vbucket_of :: #force_inline proc(shard_key: u64) -> u64 {
	return hash64_mix(shard_key) & 63
}

// bitpack_byte_len returns the exact number of bytes required to pack count values
// at bit_width bits per value (identical for SIMD-BP256 blocks + scalar tail).
bitpack_byte_len :: #force_inline proc(count: int, bit_width: u8) -> int {
	if count == 0 || bit_width == 0 {
		return 0
	}
	total_bits := count * int(bit_width)
	return (total_bits + 7) / 8
}

// ---------------------------------------------------------------------------
// SIMD-BP256 vertical bitpacking for u32 (#simd[8]u32, 256 ints per block)
// ---------------------------------------------------------------------------

@(private)
load_u32x8 :: #force_inline proc "contextless" (ptr: rawptr) -> u32x8 {
	return intrinsics.unaligned_load((^u32x8)(ptr))
}

@(private)
store_u32x8 :: #force_inline proc "contextless" (ptr: rawptr, v: u32x8) {
	intrinsics.unaligned_store((^u32x8)(ptr), v)
}

@(private)
simd_pack_u32_256 :: #force_inline proc "contextless" (src_ptr: [^]u32, dst_ptr: [^]u8, $BW: int) {
	cur := u32x8(0)
	#unroll for k in 0 ..< 32 {
		v := load_u32x8(mem.ptr_offset(src_ptr, k * 8))
		total_bit := k * BW
		w := total_bit / 32
		shift := total_bit % 32

		if shift == 0 {
			cur = v
		} else {
			cur = simd.bit_or(cur, simd.shl(v, u32x8(shift)))
		}

		if shift + BW >= 32 {
			store_u32x8(mem.ptr_offset(dst_ptr, w * 32), cur)
			if shift + BW > 32 {
				cur = simd.shr(v, u32x8(32 - shift))
			} else {
				cur = u32x8(0)
			}
		}
	}
}

@(private)
simd_unpack_u32_256 :: #force_inline proc "contextless" (src_ptr: [^]u8, dst_ptr: [^]u32, $BW: int) {
	mask := u32x8((u32(1) << uint(BW)) - 1)
	#unroll for k in 0 ..< 32 {
		total_bit := k * BW
		w := total_bit / 32
		shift := total_bit % 32

		w0 := load_u32x8(mem.ptr_offset(src_ptr, w * 32))
		val: u32x8
		if shift == 0 {
			val = simd.bit_and(w0, mask)
		} else if shift + BW <= 32 {
			val = simd.bit_and(simd.shr(w0, u32x8(shift)), mask)
		} else {
			w1 := load_u32x8(mem.ptr_offset(src_ptr, (w + 1) * 32))
			hi := simd.shl(w1, u32x8(32 - shift))
			lo := simd.shr(w0, u32x8(shift))
			val = simd.bit_and(simd.bit_or(lo, hi), mask)
		}
		store_u32x8(mem.ptr_offset(dst_ptr, k * 8), val)
	}
}

@(private)
bitpack_u32_encode_scalar :: proc(values: []u32, bit_width: u8, out: []u8) {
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

@(private)
bitpack_u32_decode_scalar :: proc(src: []u8, bit_width: u8, dst: []u32) {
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

// bitpack_u32_encode packs u32 values using SIMD-BP256 (#simd[8]u32) for full 256-value blocks
// and an exact scalar tail for any remainder < 256.
bitpack_u32_encode :: proc(values: []u32, bit_width: u8, out: []u8) {
	n := len(values)
	if n == 0 || bit_width == 0 {
		return
	}
	if bit_width == 32 {
		mem.copy(raw_data(out), raw_data(values), n * 4)
		return
	}

	chunks := n / 256
	chunk_bytes := int(bit_width) * 32
	src_base := raw_data(values)
	dst_base := raw_data(out)

	switch bit_width {
	case 1:  for c in 0..<chunks { simd_pack_u32_256(mem.ptr_offset(src_base, c*256), mem.ptr_offset(dst_base, c*chunk_bytes), 1) }
	case 2:  for c in 0..<chunks { simd_pack_u32_256(mem.ptr_offset(src_base, c*256), mem.ptr_offset(dst_base, c*chunk_bytes), 2) }
	case 3:  for c in 0..<chunks { simd_pack_u32_256(mem.ptr_offset(src_base, c*256), mem.ptr_offset(dst_base, c*chunk_bytes), 3) }
	case 4:  for c in 0..<chunks { simd_pack_u32_256(mem.ptr_offset(src_base, c*256), mem.ptr_offset(dst_base, c*chunk_bytes), 4) }
	case 5:  for c in 0..<chunks { simd_pack_u32_256(mem.ptr_offset(src_base, c*256), mem.ptr_offset(dst_base, c*chunk_bytes), 5) }
	case 6:  for c in 0..<chunks { simd_pack_u32_256(mem.ptr_offset(src_base, c*256), mem.ptr_offset(dst_base, c*chunk_bytes), 6) }
	case 7:  for c in 0..<chunks { simd_pack_u32_256(mem.ptr_offset(src_base, c*256), mem.ptr_offset(dst_base, c*chunk_bytes), 7) }
	case 8:  for c in 0..<chunks { simd_pack_u32_256(mem.ptr_offset(src_base, c*256), mem.ptr_offset(dst_base, c*chunk_bytes), 8) }
	case 9:  for c in 0..<chunks { simd_pack_u32_256(mem.ptr_offset(src_base, c*256), mem.ptr_offset(dst_base, c*chunk_bytes), 9) }
	case 10: for c in 0..<chunks { simd_pack_u32_256(mem.ptr_offset(src_base, c*256), mem.ptr_offset(dst_base, c*chunk_bytes), 10) }
	case 11: for c in 0..<chunks { simd_pack_u32_256(mem.ptr_offset(src_base, c*256), mem.ptr_offset(dst_base, c*chunk_bytes), 11) }
	case 12: for c in 0..<chunks { simd_pack_u32_256(mem.ptr_offset(src_base, c*256), mem.ptr_offset(dst_base, c*chunk_bytes), 12) }
	case 13: for c in 0..<chunks { simd_pack_u32_256(mem.ptr_offset(src_base, c*256), mem.ptr_offset(dst_base, c*chunk_bytes), 13) }
	case 14: for c in 0..<chunks { simd_pack_u32_256(mem.ptr_offset(src_base, c*256), mem.ptr_offset(dst_base, c*chunk_bytes), 14) }
	case 15: for c in 0..<chunks { simd_pack_u32_256(mem.ptr_offset(src_base, c*256), mem.ptr_offset(dst_base, c*chunk_bytes), 15) }
	case 16: for c in 0..<chunks { simd_pack_u32_256(mem.ptr_offset(src_base, c*256), mem.ptr_offset(dst_base, c*chunk_bytes), 16) }
	case 17: for c in 0..<chunks { simd_pack_u32_256(mem.ptr_offset(src_base, c*256), mem.ptr_offset(dst_base, c*chunk_bytes), 17) }
	case 18: for c in 0..<chunks { simd_pack_u32_256(mem.ptr_offset(src_base, c*256), mem.ptr_offset(dst_base, c*chunk_bytes), 18) }
	case 19: for c in 0..<chunks { simd_pack_u32_256(mem.ptr_offset(src_base, c*256), mem.ptr_offset(dst_base, c*chunk_bytes), 19) }
	case 20: for c in 0..<chunks { simd_pack_u32_256(mem.ptr_offset(src_base, c*256), mem.ptr_offset(dst_base, c*chunk_bytes), 20) }
	case 21: for c in 0..<chunks { simd_pack_u32_256(mem.ptr_offset(src_base, c*256), mem.ptr_offset(dst_base, c*chunk_bytes), 21) }
	case 22: for c in 0..<chunks { simd_pack_u32_256(mem.ptr_offset(src_base, c*256), mem.ptr_offset(dst_base, c*chunk_bytes), 22) }
	case 23: for c in 0..<chunks { simd_pack_u32_256(mem.ptr_offset(src_base, c*256), mem.ptr_offset(dst_base, c*chunk_bytes), 23) }
	case 24: for c in 0..<chunks { simd_pack_u32_256(mem.ptr_offset(src_base, c*256), mem.ptr_offset(dst_base, c*chunk_bytes), 24) }
	case 25: for c in 0..<chunks { simd_pack_u32_256(mem.ptr_offset(src_base, c*256), mem.ptr_offset(dst_base, c*chunk_bytes), 25) }
	case 26: for c in 0..<chunks { simd_pack_u32_256(mem.ptr_offset(src_base, c*256), mem.ptr_offset(dst_base, c*chunk_bytes), 26) }
	case 27: for c in 0..<chunks { simd_pack_u32_256(mem.ptr_offset(src_base, c*256), mem.ptr_offset(dst_base, c*chunk_bytes), 27) }
	case 28: for c in 0..<chunks { simd_pack_u32_256(mem.ptr_offset(src_base, c*256), mem.ptr_offset(dst_base, c*chunk_bytes), 28) }
	case 29: for c in 0..<chunks { simd_pack_u32_256(mem.ptr_offset(src_base, c*256), mem.ptr_offset(dst_base, c*chunk_bytes), 29) }
	case 30: for c in 0..<chunks { simd_pack_u32_256(mem.ptr_offset(src_base, c*256), mem.ptr_offset(dst_base, c*chunk_bytes), 30) }
	case 31: for c in 0..<chunks { simd_pack_u32_256(mem.ptr_offset(src_base, c*256), mem.ptr_offset(dst_base, c*chunk_bytes), 31) }
	}

	rem_start := chunks * 256
	if rem_start < n {
		bitpack_u32_encode_scalar(values[rem_start:], bit_width, out[chunks*chunk_bytes:])
	}
}

// bitpack_u32_decode unpacks u32 values using branchless SIMD-BP256 (#simd[8]u32).
bitpack_u32_decode :: proc(src: []u8, bit_width: u8, dst: []u32) {
	n := len(dst)
	if n == 0 {
		return
	}
	if bit_width == 0 {
		mem.zero_slice(dst)
		return
	}
	if bit_width > 32 || len(src) < bitpack_byte_len(n, bit_width) {
		mem.zero_slice(dst)
		return
	}
	if bit_width == 32 {
		mem.copy(raw_data(dst), raw_data(src), n * 4)
		return
	}

	chunks := n / 256
	chunk_bytes := int(bit_width) * 32
	src_base := raw_data(src)
	dst_base := raw_data(dst)

	switch bit_width {
	case 1:  for c in 0..<chunks { simd_unpack_u32_256(mem.ptr_offset(src_base, c*chunk_bytes), mem.ptr_offset(dst_base, c*256), 1) }
	case 2:  for c in 0..<chunks { simd_unpack_u32_256(mem.ptr_offset(src_base, c*chunk_bytes), mem.ptr_offset(dst_base, c*256), 2) }
	case 3:  for c in 0..<chunks { simd_unpack_u32_256(mem.ptr_offset(src_base, c*chunk_bytes), mem.ptr_offset(dst_base, c*256), 3) }
	case 4:  for c in 0..<chunks { simd_unpack_u32_256(mem.ptr_offset(src_base, c*chunk_bytes), mem.ptr_offset(dst_base, c*256), 4) }
	case 5:  for c in 0..<chunks { simd_unpack_u32_256(mem.ptr_offset(src_base, c*chunk_bytes), mem.ptr_offset(dst_base, c*256), 5) }
	case 6:  for c in 0..<chunks { simd_unpack_u32_256(mem.ptr_offset(src_base, c*chunk_bytes), mem.ptr_offset(dst_base, c*256), 6) }
	case 7:  for c in 0..<chunks { simd_unpack_u32_256(mem.ptr_offset(src_base, c*chunk_bytes), mem.ptr_offset(dst_base, c*256), 7) }
	case 8:  for c in 0..<chunks { simd_unpack_u32_256(mem.ptr_offset(src_base, c*chunk_bytes), mem.ptr_offset(dst_base, c*256), 8) }
	case 9:  for c in 0..<chunks { simd_unpack_u32_256(mem.ptr_offset(src_base, c*chunk_bytes), mem.ptr_offset(dst_base, c*256), 9) }
	case 10: for c in 0..<chunks { simd_unpack_u32_256(mem.ptr_offset(src_base, c*chunk_bytes), mem.ptr_offset(dst_base, c*256), 10) }
	case 11: for c in 0..<chunks { simd_unpack_u32_256(mem.ptr_offset(src_base, c*chunk_bytes), mem.ptr_offset(dst_base, c*256), 11) }
	case 12: for c in 0..<chunks { simd_unpack_u32_256(mem.ptr_offset(src_base, c*chunk_bytes), mem.ptr_offset(dst_base, c*256), 12) }
	case 13: for c in 0..<chunks { simd_unpack_u32_256(mem.ptr_offset(src_base, c*chunk_bytes), mem.ptr_offset(dst_base, c*256), 13) }
	case 14: for c in 0..<chunks { simd_unpack_u32_256(mem.ptr_offset(src_base, c*chunk_bytes), mem.ptr_offset(dst_base, c*256), 14) }
	case 15: for c in 0..<chunks { simd_unpack_u32_256(mem.ptr_offset(src_base, c*chunk_bytes), mem.ptr_offset(dst_base, c*256), 15) }
	case 16: for c in 0..<chunks { simd_unpack_u32_256(mem.ptr_offset(src_base, c*chunk_bytes), mem.ptr_offset(dst_base, c*256), 16) }
	case 17: for c in 0..<chunks { simd_unpack_u32_256(mem.ptr_offset(src_base, c*chunk_bytes), mem.ptr_offset(dst_base, c*256), 17) }
	case 18: for c in 0..<chunks { simd_unpack_u32_256(mem.ptr_offset(src_base, c*chunk_bytes), mem.ptr_offset(dst_base, c*256), 18) }
	case 19: for c in 0..<chunks { simd_unpack_u32_256(mem.ptr_offset(src_base, c*chunk_bytes), mem.ptr_offset(dst_base, c*256), 19) }
	case 20: for c in 0..<chunks { simd_unpack_u32_256(mem.ptr_offset(src_base, c*chunk_bytes), mem.ptr_offset(dst_base, c*256), 20) }
	case 21: for c in 0..<chunks { simd_unpack_u32_256(mem.ptr_offset(src_base, c*chunk_bytes), mem.ptr_offset(dst_base, c*256), 21) }
	case 22: for c in 0..<chunks { simd_unpack_u32_256(mem.ptr_offset(src_base, c*chunk_bytes), mem.ptr_offset(dst_base, c*256), 22) }
	case 23: for c in 0..<chunks { simd_unpack_u32_256(mem.ptr_offset(src_base, c*chunk_bytes), mem.ptr_offset(dst_base, c*256), 23) }
	case 24: for c in 0..<chunks { simd_unpack_u32_256(mem.ptr_offset(src_base, c*chunk_bytes), mem.ptr_offset(dst_base, c*256), 24) }
	case 25: for c in 0..<chunks { simd_unpack_u32_256(mem.ptr_offset(src_base, c*chunk_bytes), mem.ptr_offset(dst_base, c*256), 25) }
	case 26: for c in 0..<chunks { simd_unpack_u32_256(mem.ptr_offset(src_base, c*chunk_bytes), mem.ptr_offset(dst_base, c*256), 26) }
	case 27: for c in 0..<chunks { simd_unpack_u32_256(mem.ptr_offset(src_base, c*chunk_bytes), mem.ptr_offset(dst_base, c*256), 27) }
	case 28: for c in 0..<chunks { simd_unpack_u32_256(mem.ptr_offset(src_base, c*chunk_bytes), mem.ptr_offset(dst_base, c*256), 28) }
	case 29: for c in 0..<chunks { simd_unpack_u32_256(mem.ptr_offset(src_base, c*chunk_bytes), mem.ptr_offset(dst_base, c*256), 29) }
	case 30: for c in 0..<chunks { simd_unpack_u32_256(mem.ptr_offset(src_base, c*chunk_bytes), mem.ptr_offset(dst_base, c*256), 30) }
	case 31: for c in 0..<chunks { simd_unpack_u32_256(mem.ptr_offset(src_base, c*chunk_bytes), mem.ptr_offset(dst_base, c*256), 31) }
	}

	rem_start := chunks * 256
	if rem_start < n {
		bitpack_u32_decode_scalar(src[chunks*chunk_bytes:], bit_width, dst[rem_start:])
	}
}

// ---------------------------------------------------------------------------
// SIMD-BP256 vertical bitpacking for u64 / FOR-i64 (#simd[4]u64, 256 ints per block)
// ---------------------------------------------------------------------------

@(private)
load_u64x4 :: #force_inline proc "contextless" (ptr: rawptr) -> u64x4 {
	return intrinsics.unaligned_load((^u64x4)(ptr))
}

@(private)
store_u64x4 :: #force_inline proc "contextless" (ptr: rawptr, v: u64x4) {
	intrinsics.unaligned_store((^u64x4)(ptr), v)
}

@(private)
simd_pack_u64_256_dyn :: proc "contextless" (src_ptr: [^]u64, dst_ptr: [^]u8, bw: uint) {
	cur := u64x4(0)
	bit_pos: uint = 0
	out_w := 0

	for k := 0; k < 64; k += 1 {
		v := load_u64x4(mem.ptr_offset(src_ptr, k * 4))
		if bit_pos == 0 {
			cur = v
		} else {
			cur = simd.bit_or(cur, simd.shl(v, u64x4(bit_pos)))
		}
		bit_pos += bw
		if bit_pos >= 64 {
			store_u64x4(mem.ptr_offset(dst_ptr, out_w * 32), cur)
			out_w += 1
			bit_pos -= 64
			if bit_pos > 0 {
				cur = simd.shr(v, u64x4(bw - bit_pos))
			} else {
				cur = u64x4(0)
			}
		}
	}
}

@(private)
simd_unpack_u64_256_for_const :: #force_inline proc "contextless" (
	src_ptr: [^]u8,
	dst_ptr: [^]u64,
	base_v: u64x4,
	$BW: int,
) {
	mask := u64x4((u64(1) << uint(BW)) - 1)
	#unroll for k in 0 ..< 64 {
		total_bit := k * BW
		w := total_bit / 64
		shift := total_bit % 64

		w0 := load_u64x4(mem.ptr_offset(src_ptr, w * 32))
		val: u64x4
		if shift == 0 {
			val = simd.bit_and(w0, mask)
		} else if shift + BW <= 64 {
			val = simd.bit_and(simd.shr(w0, u64x4(shift)), mask)
		} else {
			w1 := load_u64x4(mem.ptr_offset(src_ptr, (w + 1) * 32))
			hi := simd.shl(w1, u64x4(64 - shift))
			lo := simd.shr(w0, u64x4(shift))
			val = simd.bit_and(simd.bit_or(lo, hi), mask)
		}
		store_u64x4(mem.ptr_offset(dst_ptr, k * 4), val + base_v)
	}
}

@(private)
simd_unpack_u64_256_for_dyn :: proc "contextless" (
	src_ptr: [^]u8,
	dst_ptr: [^]u64,
	base_v: u64x4,
	bw: uint,
) {
	mask := u64x4((u64(1) << bw) - 1)
	cur := load_u64x4(src_ptr)
	in_w := 1
	bit_pos: uint = 0

	for k := 0; k < 64; k += 1 {
		val := simd.shr(cur, u64x4(bit_pos))
		bit_pos += bw
		if bit_pos >= 64 {
			bit_pos -= 64
			if bit_pos > 0 {
				next := load_u64x4(mem.ptr_offset(src_ptr, in_w * 32))
				in_w += 1
				val = simd.bit_or(val, simd.shl(next, u64x4(bw - bit_pos)))
				cur = next
			} else if k < 63 {
				cur = load_u64x4(mem.ptr_offset(src_ptr, in_w * 32))
				in_w += 1
			}
		}
		store_u64x4(mem.ptr_offset(dst_ptr, k * 4), simd.bit_and(val, mask) + base_v)
	}
}

@(private)
bitpack_u64_encode_scalar :: proc(values: []u64, bit_width: u8, out: []u8) {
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

@(private)
bitpack_u64_decode_scalar_add :: proc(src: []u8, bit_width: u8, base: u64, dst: []u64) {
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
		dst[i] = base + u64(acc & mask)
		acc >>= bw
		acc_bits -= bw
	}
}

// bitpack_u64_encode_exact packs arbitrary bit widths 0..64 using SIMD-BP256 (#simd[4]u64) + scalar tail.
bitpack_u64_encode_exact :: proc(values: []u64, bit_width: u8, out: []u8) {
	n := len(values)
	if n == 0 || bit_width == 0 {
		return
	}
	if bit_width == 64 {
		mem.copy(raw_data(out), raw_data(values), n * 8)
		return
	}

	chunks := n / 256
	chunk_bytes := int(bit_width) * 32
	src_base := raw_data(values)
	dst_base := raw_data(out)

	bw := uint(bit_width)
	for c := 0; c < chunks; c += 1 {
		simd_pack_u64_256_dyn(mem.ptr_offset(src_base, c*256), mem.ptr_offset(dst_base, c*chunk_bytes), bw)
	}

	rem_start := chunks * 256
	if rem_start < n {
		bitpack_u64_encode_scalar(values[rem_start:], bit_width, out[chunks*chunk_bytes:])
	}
}

// bitpack_u64_decode_add unpacks values and fuses `+ base` inside AVX2 #simd[4]u64 lanes.
bitpack_u64_decode_add :: proc(src: []u8, bit_width: u8, base: u64, dst: []u64) {
	n := len(dst)
	if n == 0 {
		return
	}
	if bit_width == 0 {
		if base == 0 {
			mem.zero_slice(dst)
		} else {
			for i := 0; i < n; i += 1 {
				dst[i] = base
			}
		}
		return
	}
	if bit_width == 64 {
		if base == 0 {
			mem.copy(raw_data(dst), raw_data(src), n * 8)
		} else {
			src_u64 := ([^]u64)(raw_data(src))
			for i := 0; i < n; i += 1 {
				dst[i] = base + intrinsics.unaligned_load(&src_u64[i])
			}
		}
		return
	}

	chunks := n / 256
	chunk_bytes := int(bit_width) * 32
	src_base := raw_data(src)
	dst_base := raw_data(dst)
	base_v := u64x4(base)

	switch bit_width {
	case 1:  for c in 0..<chunks { simd_unpack_u64_256_for_const(mem.ptr_offset(src_base, c*chunk_bytes), mem.ptr_offset(dst_base, c*256), base_v, 1) }
	case 2:  for c in 0..<chunks { simd_unpack_u64_256_for_const(mem.ptr_offset(src_base, c*chunk_bytes), mem.ptr_offset(dst_base, c*256), base_v, 2) }
	case 3:  for c in 0..<chunks { simd_unpack_u64_256_for_const(mem.ptr_offset(src_base, c*chunk_bytes), mem.ptr_offset(dst_base, c*256), base_v, 3) }
	case 4:  for c in 0..<chunks { simd_unpack_u64_256_for_const(mem.ptr_offset(src_base, c*chunk_bytes), mem.ptr_offset(dst_base, c*256), base_v, 4) }
	case 5:  for c in 0..<chunks { simd_unpack_u64_256_for_const(mem.ptr_offset(src_base, c*chunk_bytes), mem.ptr_offset(dst_base, c*256), base_v, 5) }
	case 6:  for c in 0..<chunks { simd_unpack_u64_256_for_const(mem.ptr_offset(src_base, c*chunk_bytes), mem.ptr_offset(dst_base, c*256), base_v, 6) }
	case 7:  for c in 0..<chunks { simd_unpack_u64_256_for_const(mem.ptr_offset(src_base, c*chunk_bytes), mem.ptr_offset(dst_base, c*256), base_v, 7) }
	case 8:  for c in 0..<chunks { simd_unpack_u64_256_for_const(mem.ptr_offset(src_base, c*chunk_bytes), mem.ptr_offset(dst_base, c*256), base_v, 8) }
	case 9:  for c in 0..<chunks { simd_unpack_u64_256_for_const(mem.ptr_offset(src_base, c*chunk_bytes), mem.ptr_offset(dst_base, c*256), base_v, 9) }
	case 10: for c in 0..<chunks { simd_unpack_u64_256_for_const(mem.ptr_offset(src_base, c*chunk_bytes), mem.ptr_offset(dst_base, c*256), base_v, 10) }
	case 11: for c in 0..<chunks { simd_unpack_u64_256_for_const(mem.ptr_offset(src_base, c*chunk_bytes), mem.ptr_offset(dst_base, c*256), base_v, 11) }
	case 12: for c in 0..<chunks { simd_unpack_u64_256_for_const(mem.ptr_offset(src_base, c*chunk_bytes), mem.ptr_offset(dst_base, c*256), base_v, 12) }
	case 13: for c in 0..<chunks { simd_unpack_u64_256_for_const(mem.ptr_offset(src_base, c*chunk_bytes), mem.ptr_offset(dst_base, c*256), base_v, 13) }
	case 14: for c in 0..<chunks { simd_unpack_u64_256_for_const(mem.ptr_offset(src_base, c*chunk_bytes), mem.ptr_offset(dst_base, c*256), base_v, 14) }
	case 15: for c in 0..<chunks { simd_unpack_u64_256_for_const(mem.ptr_offset(src_base, c*chunk_bytes), mem.ptr_offset(dst_base, c*256), base_v, 15) }
	case 16: for c in 0..<chunks { simd_unpack_u64_256_for_const(mem.ptr_offset(src_base, c*chunk_bytes), mem.ptr_offset(dst_base, c*256), base_v, 16) }
	case 17: for c in 0..<chunks { simd_unpack_u64_256_for_const(mem.ptr_offset(src_base, c*chunk_bytes), mem.ptr_offset(dst_base, c*256), base_v, 17) }
	case 18: for c in 0..<chunks { simd_unpack_u64_256_for_const(mem.ptr_offset(src_base, c*chunk_bytes), mem.ptr_offset(dst_base, c*256), base_v, 18) }
	case 19: for c in 0..<chunks { simd_unpack_u64_256_for_const(mem.ptr_offset(src_base, c*chunk_bytes), mem.ptr_offset(dst_base, c*256), base_v, 19) }
	case 20: for c in 0..<chunks { simd_unpack_u64_256_for_const(mem.ptr_offset(src_base, c*chunk_bytes), mem.ptr_offset(dst_base, c*256), base_v, 20) }
	case 21: for c in 0..<chunks { simd_unpack_u64_256_for_const(mem.ptr_offset(src_base, c*chunk_bytes), mem.ptr_offset(dst_base, c*256), base_v, 21) }
	case 22: for c in 0..<chunks { simd_unpack_u64_256_for_const(mem.ptr_offset(src_base, c*chunk_bytes), mem.ptr_offset(dst_base, c*256), base_v, 22) }
	case 23: for c in 0..<chunks { simd_unpack_u64_256_for_const(mem.ptr_offset(src_base, c*chunk_bytes), mem.ptr_offset(dst_base, c*256), base_v, 23) }
	case 24: for c in 0..<chunks { simd_unpack_u64_256_for_const(mem.ptr_offset(src_base, c*chunk_bytes), mem.ptr_offset(dst_base, c*256), base_v, 24) }
	case 25: for c in 0..<chunks { simd_unpack_u64_256_for_const(mem.ptr_offset(src_base, c*chunk_bytes), mem.ptr_offset(dst_base, c*256), base_v, 25) }
	case 26: for c in 0..<chunks { simd_unpack_u64_256_for_const(mem.ptr_offset(src_base, c*chunk_bytes), mem.ptr_offset(dst_base, c*256), base_v, 26) }
	case 27: for c in 0..<chunks { simd_unpack_u64_256_for_const(mem.ptr_offset(src_base, c*chunk_bytes), mem.ptr_offset(dst_base, c*256), base_v, 27) }
	case 28: for c in 0..<chunks { simd_unpack_u64_256_for_const(mem.ptr_offset(src_base, c*chunk_bytes), mem.ptr_offset(dst_base, c*256), base_v, 28) }
	case 29: for c in 0..<chunks { simd_unpack_u64_256_for_const(mem.ptr_offset(src_base, c*chunk_bytes), mem.ptr_offset(dst_base, c*256), base_v, 29) }
	case 30: for c in 0..<chunks { simd_unpack_u64_256_for_const(mem.ptr_offset(src_base, c*chunk_bytes), mem.ptr_offset(dst_base, c*256), base_v, 30) }
	case 31: for c in 0..<chunks { simd_unpack_u64_256_for_const(mem.ptr_offset(src_base, c*chunk_bytes), mem.ptr_offset(dst_base, c*256), base_v, 31) }
	case 32: for c in 0..<chunks { simd_unpack_u64_256_for_const(mem.ptr_offset(src_base, c*chunk_bytes), mem.ptr_offset(dst_base, c*256), base_v, 32) }
	case:
		bw := uint(bit_width)
		for c := 0; c < chunks; c += 1 {
			simd_unpack_u64_256_for_dyn(mem.ptr_offset(src_base, c*chunk_bytes), mem.ptr_offset(dst_base, c*256), base_v, bw)
		}
	}

	rem_start := chunks * 256
	if rem_start < n {
		bitpack_u64_decode_scalar_add(src[chunks*chunk_bytes:], bit_width, base, dst[rem_start:])
	}
}

bitpack_u64_decode_exact :: #force_inline proc(src: []u8, bit_width: u8, dst: []u64) {
	bitpack_u64_decode_add(src, bit_width, 0, dst)
}

// ts_granule_encode delta-encodes a monotonically non-decreasing slice of i64 timestamps
// into out: [base_ts: i64][bit_width: u8][SIMD-BP256 bitpacked deltas for indices 1..n-1].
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

// for_i64_granule_encode Frame-of-Reference + SIMD-BP256 bitpacks a slice of i64 values into out:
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

// for_i64_granule_decode unpacks a FOR + SIMD-BP256 i64 granule directly into dst in a single fused SIMD pass.
for_i64_granule_decode :: proc(src: []u8, dst: []i64, _: []u64) -> bool {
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

	// Single fused SIMD pass: unpack directly into dst with + u64(min_v) inside AVX2 lanes!
	dst_u64 := transmute([]u64)dst
	bitpack_u64_decode_add(src[9:9+packed_len], bw, u64(min_v), dst_u64)
	return true
}
