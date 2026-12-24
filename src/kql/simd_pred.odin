package kql

import "base:intrinsics"
import "core:simd"
import "../storage"

@(private)
simd_extract_u32 :: #force_inline proc(m: #simd[32]u8) -> u32 {
	bs := simd.extract_msbs(m)
	#assert(size_of(bs) == 4)
	return transmute(u32)bs
}

@(private)
simd_extract_u8_8 :: #force_inline proc(m: #simd[8]u32) -> u8 {
	bs := simd.extract_msbs(m)
	#assert(size_of(bs) == 1)
	return transmute(u8)bs
}

@(private)
simd_extract_u8_4i :: #force_inline proc(m: #simd[4]u64) -> u8 {
	bs := simd.extract_msbs(m)
	#assert(size_of(bs) == 1)
	return transmute(u8)bs
}

@(private)
simd_cmp_u8_op :: #force_inline proc(v, tv: #simd[32]u8, $OP: Plan_Op) -> u32 {
	when OP == .Eq {
		return simd_extract_u32(simd.lanes_eq(v, tv))
	} else when OP == .Neq {
		return simd_extract_u32(simd.lanes_ne(v, tv))
	} else when OP == .Lt {
		return simd_extract_u32(simd.lanes_lt(v, tv))
	} else when OP == .Lte {
		return simd_extract_u32(simd.lanes_le(v, tv))
	} else when OP == .Gt {
		return simd_extract_u32(simd.lanes_gt(v, tv))
	} else when OP == .Gte {
		return simd_extract_u32(simd.lanes_ge(v, tv))
	} else {
		return 0
	}
}

@(private)
simd_mask_u8_op :: proc(vals: []u8, target: u8, target_i64: i64, out_mask: []u64, $OP: Plan_Op) {
	rc := len(vals)
	tv: #simd[32]u8 = target
	ptr := raw_data(vals)
	full_words := rc >> 6
	for w := 0; w < full_words; w += 1 {
		base := w << 6
		v0 := intrinsics.unaligned_load((^#simd[32]u8)(&ptr[base]))
		v1 := intrinsics.unaligned_load((^#simd[32]u8)(&ptr[base + 32]))
		lo := u64(simd_cmp_u8_op(v0, tv, OP))
		hi := u64(simd_cmp_u8_op(v1, tv, OP))
		out_mask[w] = lo | (hi << 32)
	}

	rem := rc & 63
	if rem > 0 {
		base := full_words << 6
		word: u64 = 0
		if rem >= 32 {
			v0 := intrinsics.unaligned_load((^#simd[32]u8)(&ptr[base]))
			word = u64(simd_cmp_u8_op(v0, tv, OP))
			for i := 32; i < rem; i += 1 {
				if cmp_i64(OP, i64(vals[base + i]), target_i64) {
					word |= u64(1) << uint(i)
				}
			}
		} else {
			for i := 0; i < rem; i += 1 {
				if cmp_i64(OP, i64(vals[base + i]), target_i64) {
					word |= u64(1) << uint(i)
				}
			}
		}
		out_mask[full_words] = word
	}
}

// simd_mask_u8 evaluates a comparison against vals (u8 envelope fields such as kind/severity)
// writing 64 bits per word directly into out_mask, dispatching OP once outside the inner loop.
@(private)
simd_mask_u8 :: proc(vals: []u8, op: Plan_Op, target_i64: i64, out_mask: []u64) {
	rc := len(vals)
	if rc == 0 {
		return
	}
	if op != .Eq && op != .Neq && op != .Lt && op != .Lte && op != .Gt && op != .Gte {
		mask_clear(out_mask)
		return
	}
	if target_i64 < 0 {
		if op == .Neq || op == .Gt || op == .Gte {
			mask_set_all(out_mask, rc)
		} else {
			mask_clear(out_mask)
		}
		return
	}
	if target_i64 > 255 {
		if op == .Neq || op == .Lt || op == .Lte {
			mask_set_all(out_mask, rc)
		} else {
			mask_clear(out_mask)
		}
		return
	}

	target := u8(target_i64)
	#partial switch op {
	case .Eq:  simd_mask_u8_op(vals, target, target_i64, out_mask, .Eq)
	case .Neq: simd_mask_u8_op(vals, target, target_i64, out_mask, .Neq)
	case .Lt:  simd_mask_u8_op(vals, target, target_i64, out_mask, .Lt)
	case .Lte: simd_mask_u8_op(vals, target, target_i64, out_mask, .Lte)
	case .Gt:  simd_mask_u8_op(vals, target, target_i64, out_mask, .Gt)
	case .Gte: simd_mask_u8_op(vals, target, target_i64, out_mask, .Gte)
	}
}

// simd_mask_u32_eq evaluates vals[i] == target using 8x #simd[8]u32 per 64-row mask word.
@(private)
simd_mask_u32_eq :: proc(vals: []u32, target: u32, out_mask: []u64) {
	rc := len(vals)
	if rc == 0 {
		return
	}
	tv: #simd[8]u32 = target
	ptr := raw_data(vals)
	full_words := rc >> 6
	for w := 0; w < full_words; w += 1 {
		base := w << 6
		word: u64 = 0
		#unroll for k in 0 ..< 8 {
			v := intrinsics.unaligned_load((^#simd[8]u32)(&ptr[base + k*8]))
			word |= u64(simd_extract_u8_8(simd.lanes_eq(v, tv))) << uint(k * 8)
		}
		out_mask[w] = word
	}

	rem := rc & 63
	if rem > 0 {
		base := full_words << 6
		word: u64 = 0
		i := 0
		for ; i + 8 <= rem; i += 8 {
			v := intrinsics.unaligned_load((^#simd[8]u32)(&ptr[base + i]))
			word |= u64(simd_extract_u8_8(simd.lanes_eq(v, tv))) << uint(i)
		}
		for ; i < rem; i += 1 {
			if vals[base + i] == target {
				word |= u64(1) << uint(i)
			}
		}
		out_mask[full_words] = word
	}
}

// word_mask_dict_match builds out_mask word-at-a-time from a precomputed dict_match lookup table.
@(private)
word_mask_dict_match :: proc(dict_ids: []u32, dm: []bool, out_mask: []u64) {
	rc := len(dict_ids)
	if rc == 0 {
		return
	}
	full_words := rc >> 6
	for w := 0; w < full_words; w += 1 {
		base := w << 6
		word: u64 = 0
		for i := 0; i < 64; i += 1 {
			if dm[dict_ids[base + i]] {
				word |= u64(1) << uint(i)
			}
		}
		out_mask[w] = word
	}
	rem := rc & 63
	if rem > 0 {
		base := full_words << 6
		word: u64 = 0
		for i := 0; i < rem; i += 1 {
			if dm[dict_ids[base + i]] {
				word |= u64(1) << uint(i)
			}
		}
		out_mask[full_words] = word
	}
}

@(private)
simd_cmp_i64_op :: #force_inline proc(v, tv: #simd[4]i64, $OP: Plan_Op) -> u8 {
	when OP == .Eq {
		return simd_extract_u8_4i(simd.lanes_eq(v, tv))
	} else when OP == .Neq {
		return simd_extract_u8_4i(simd.lanes_ne(v, tv))
	} else when OP == .Lt {
		return simd_extract_u8_4i(simd.lanes_lt(v, tv))
	} else when OP == .Lte {
		return simd_extract_u8_4i(simd.lanes_le(v, tv))
	} else when OP == .Gt {
		return simd_extract_u8_4i(simd.lanes_gt(v, tv))
	} else when OP == .Gte {
		return simd_extract_u8_4i(simd.lanes_ge(v, tv))
	} else {
		return 0
	}
}

@(private)
simd_mask_i64_op :: proc(vals: []i64, target: i64, out_mask: []u64, $OP: Plan_Op) {
	rc := len(vals)
	tv: #simd[4]i64 = target
	ptr := raw_data(vals)
	full_words := rc >> 6
	for w := 0; w < full_words; w += 1 {
		base := w << 6
		word: u64 = 0
		#unroll for k in 0 ..< 16 {
			v := intrinsics.unaligned_load((^#simd[4]i64)(&ptr[base + k*4]))
			word |= u64(simd_cmp_i64_op(v, tv, OP)) << uint(k * 4)
		}
		out_mask[w] = word
	}

	rem := rc & 63
	if rem > 0 {
		base := full_words << 6
		word: u64 = 0
		i := 0
		for ; i + 4 <= rem; i += 4 {
			v := intrinsics.unaligned_load((^#simd[4]i64)(&ptr[base + i]))
			word |= u64(simd_cmp_i64_op(v, tv, OP)) << uint(i)
		}
		for ; i < rem; i += 1 {
			if cmp_i64(OP, vals[base + i], target) {
				word |= u64(1) << uint(i)
			}
		}
		out_mask[full_words] = word
	}
}

// simd_mask_i64 evaluates comparisons over i64 slices using 16x #simd[4]i64 per 64-row word,
// dispatching OP once outside the unrolled loop.
@(private)
simd_mask_i64 :: proc(vals: []i64, op: Plan_Op, target: i64, out_mask: []u64) {
	if len(vals) == 0 {
		return
	}
	#partial switch op {
	case .Eq:  simd_mask_i64_op(vals, target, out_mask, .Eq)
	case .Neq: simd_mask_i64_op(vals, target, out_mask, .Neq)
	case .Lt:  simd_mask_i64_op(vals, target, out_mask, .Lt)
	case .Lte: simd_mask_i64_op(vals, target, out_mask, .Lte)
	case .Gt:  simd_mask_i64_op(vals, target, out_mask, .Gt)
	case .Gte: simd_mask_i64_op(vals, target, out_mask, .Gte)
	case:      mask_clear(out_mask)
	}
}

// simd_and_i64_range trims out_mask in place to rows satisfying lo <= vals[i] <= hi.
@(private)
simd_and_i64_range :: proc(vals: []i64, lo, hi: i64, out_mask: []u64) {
	rc := len(vals)
	if rc == 0 {
		return
	}
	vlo: #simd[4]i64 = lo
	vhi: #simd[4]i64 = hi
	ptr := raw_data(vals)
	full_words := rc >> 6
	for w := 0; w < full_words; w += 1 {
		if out_mask[w] == 0 {
			continue
		}
		base := w << 6
		word: u64 = 0
		#unroll for k in 0 ..< 16 {
			v := intrinsics.unaligned_load((^#simd[4]i64)(&ptr[base + k*4]))
			m := simd.lanes_ge(v, vlo) & simd.lanes_le(v, vhi)
			word |= u64(simd_extract_u8_4i(m)) << uint(k * 4)
		}
		out_mask[w] &= word
	}

	rem := rc & 63
	if rem > 0 && out_mask[full_words] != 0 {
		base := full_words << 6
		word: u64 = 0
		i := 0
		for ; i + 4 <= rem; i += 4 {
			v := intrinsics.unaligned_load((^#simd[4]i64)(&ptr[base + i]))
			m := simd.lanes_ge(v, vlo) & simd.lanes_le(v, vhi)
			word |= u64(simd_extract_u8_4i(m)) << uint(i)
		}
		for ; i < rem; i += 1 {
			t := vals[base + i]
			if t >= lo && t <= hi {
				word |= u64(1) << uint(i)
			}
		}
		out_mask[full_words] &= word
	}
}

@(private)
simd_cmp_f64_op :: #force_inline proc(v, tv: #simd[4]f64, $OP: Plan_Op) -> u8 {
	when OP == .Eq {
		return simd_extract_u8_4i(simd.lanes_eq(v, tv))
	} else when OP == .Neq {
		return simd_extract_u8_4i(~simd.lanes_eq(v, tv)) // guarantees NaN != x is true
	} else when OP == .Lt {
		return simd_extract_u8_4i(simd.lanes_lt(v, tv))
	} else when OP == .Lte {
		return simd_extract_u8_4i(simd.lanes_le(v, tv))
	} else when OP == .Gt {
		return simd_extract_u8_4i(simd.lanes_gt(v, tv))
	} else when OP == .Gte {
		return simd_extract_u8_4i(simd.lanes_ge(v, tv))
	} else {
		return 0
	}
}

@(private)
simd_mask_f64_op :: proc(vals: []f64, target: f64, out_mask: []u64, $OP: Plan_Op) {
	rc := len(vals)
	tv: #simd[4]f64 = target
	ptr := raw_data(vals)
	full_words := rc >> 6
	for w := 0; w < full_words; w += 1 {
		base := w << 6
		word: u64 = 0
		#unroll for k in 0 ..< 16 {
			v := intrinsics.unaligned_load((^#simd[4]f64)(&ptr[base + k*4]))
			word |= u64(simd_cmp_f64_op(v, tv, OP)) << uint(k * 4)
		}
		out_mask[w] = word
	}

	rem := rc & 63
	if rem > 0 {
		base := full_words << 6
		word: u64 = 0
		i := 0
		for ; i + 4 <= rem; i += 4 {
			v := intrinsics.unaligned_load((^#simd[4]f64)(&ptr[base + i]))
			word |= u64(simd_cmp_f64_op(v, tv, OP)) << uint(i)
		}
		for ; i < rem; i += 1 {
			if cmp_f64(OP, vals[base + i], target) {
				word |= u64(1) << uint(i)
			}
		}
		out_mask[full_words] = word
	}
}

// simd_mask_f64 evaluates IEEE-754 comparisons over f64 slices using 16x #simd[4]f64 per 64-row word,
// dispatching OP once outside the unrolled loop.
@(private)
simd_mask_f64 :: proc(vals: []f64, op: Plan_Op, target: f64, out_mask: []u64) {
	if len(vals) == 0 {
		return
	}
	#partial switch op {
	case .Eq:  simd_mask_f64_op(vals, target, out_mask, .Eq)
	case .Neq: simd_mask_f64_op(vals, target, out_mask, .Neq)
	case .Lt:  simd_mask_f64_op(vals, target, out_mask, .Lt)
	case .Lte: simd_mask_f64_op(vals, target, out_mask, .Lte)
	case .Gt:  simd_mask_f64_op(vals, target, out_mask, .Gt)
	case .Gte: simd_mask_f64_op(vals, target, out_mask, .Gte)
	case:      mask_clear(out_mask)
	}
}

@(private)
read_bitset_word_unaligned :: #force_inline proc(bits: []u64, w0: int, shift: uint) -> u64 {
	lo := bits[w0] >> shift
	if w0 + 1 < len(bits) {
		return lo | (bits[w0 + 1] << (64 - shift))
	}
	return lo
}

// mask_apply_presence ANDs out_mask[0..words) with pres[r0..r0+rc) word-at-a-time.
@(private)
mask_apply_presence :: #force_inline proc(out_mask: []u64, pres: []u64, r0, rc: int) {
	w_n := storage.bitset_words(rc)
	if w_n == 0 {
		return
	}
	w0 := r0 >> 6
	shift := uint(r0 & 63)
	if shift == 0 {
		for w := 0; w < w_n; w += 1 {
			out_mask[w] &= pres[w0 + w]
		}
	} else {
		for w := 0; w < w_n; w += 1 {
			out_mask[w] &= read_bitset_word_unaligned(pres, w0 + w, shift)
		}
	}
	rem := rc & 63
	if rem > 0 {
		out_mask[w_n - 1] &= (u64(1) << uint(rem)) - 1
	}
}

// word_mask_bool evaluates a promoted Bool column predicate 64 rows per instruction.
@(private)
word_mask_bool :: proc(bbits: []u64, pres: []u64, r0, rc: int, all_pres: bool, want_eq: bool, out_mask: []u64) {
	w_n := storage.bitset_words(rc)
	if w_n == 0 {
		return
	}
	w0 := r0 >> 6
	shift := uint(r0 & 63)
	if shift == 0 {
		if all_pres {
			if want_eq {
				for w := 0; w < w_n; w += 1 { out_mask[w] = bbits[w0 + w] }
			} else {
				for w := 0; w < w_n; w += 1 { out_mask[w] = ~bbits[w0 + w] }
			}
		} else {
			if want_eq {
				for w := 0; w < w_n; w += 1 { out_mask[w] = bbits[w0 + w] & pres[w0 + w] }
			} else {
				for w := 0; w < w_n; w += 1 { out_mask[w] = (~bbits[w0 + w]) & pres[w0 + w] }
			}
		}
	} else {
		if all_pres {
			if want_eq {
				for w := 0; w < w_n; w += 1 { out_mask[w] = read_bitset_word_unaligned(bbits, w0 + w, shift) }
			} else {
				for w := 0; w < w_n; w += 1 { out_mask[w] = ~read_bitset_word_unaligned(bbits, w0 + w, shift) }
			}
		} else {
			if want_eq {
				for w := 0; w < w_n; w += 1 {
					out_mask[w] = read_bitset_word_unaligned(bbits, w0 + w, shift) & read_bitset_word_unaligned(pres, w0 + w, shift)
				}
			} else {
				for w := 0; w < w_n; w += 1 {
					out_mask[w] = (~read_bitset_word_unaligned(bbits, w0 + w, shift)) & read_bitset_word_unaligned(pres, w0 + w, shift)
				}
			}
		}
	}
	rem := rc & 63
	if rem > 0 {
		out_mask[w_n - 1] &= (u64(1) << uint(rem)) - 1
	}
}
