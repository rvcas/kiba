package storage

import "base:intrinsics"
import "core:math/bits"
import "core:mem"

LZ4_MIN_MATCH :: 4
LZ4_MFLIMIT :: 12
LZ4_LAST_LITERALS :: 5
LZ4_MAX_DISTANCE :: 65535
LZ4_HASH_LOG :: 12
LZ4_HASH_TABLE_SIZE :: 1 << LZ4_HASH_LOG

BLOCK_CODEC_RAW :: u8(0)
BLOCK_CODEC_LZ4 :: u8(1)
FRAMED_BLOCK_HDR_SIZE :: 8

// lz4_compress_bound returns the worst-case output buffer size for lz4_compress_block.
lz4_compress_bound :: proc(src_len: int) -> int {
	if src_len <= 0 {
		return 16
	}
	return src_len + (src_len / 255) + 16
}

@(private)
lz4_hash4 :: #force_inline proc(v: u32) -> u32 {
	return (v * 2654435761) >> (32 - LZ4_HASH_LOG)
}

@(private)
lz4_write_len :: #force_inline proc(dst: []u8, op: ^int, length: int) -> bool {
	rem := length
	for rem >= 255 {
		if op^ >= len(dst) {
			return false
		}
		dst[op^] = 255
		op^ += 1
		rem -= 255
	}
	if op^ >= len(dst) {
		return false
	}
	dst[op^] = u8(rem)
	op^ += 1
	return true
}

@(private)
lz4_emit_last_literals :: proc(src: []u8, anchor: int, dst: []u8, op: ^int) -> bool {
	lit_len := len(src) - anchor
	if op^ >= len(dst) {
		return false
	}
	if lit_len >= 15 {
		dst[op^] = 0xF0
		op^ += 1
		if !lz4_write_len(dst, op, lit_len - 15) {
			return false
		}
	} else {
		dst[op^] = u8(lit_len << 4)
		op^ += 1
	}
	if lit_len > len(dst)-op^ {
		return false
	}
	if lit_len > 0 {
		mem.copy(&dst[op^], &src[anchor], lit_len)
		op^ += lit_len
	}
	return true
}

// lz4_compress_block compresses src into dst using the standard LZ4 block format.
// Uses a 16 KiB stack hash table and 64-bit unaligned match extension.
// Returns (0, false) if dst does not have enough capacity.
lz4_compress_block :: proc(src: []u8, dst: []u8) -> (written: int, ok: bool) {
	src_len := len(src)
	if src_len == 0 {
		return 0, true
	}

	op := 0
	if src_len < LZ4_MFLIMIT + 1 {
		if !lz4_emit_last_literals(src, 0, dst, &op) {
			return 0, false
		}
		return op, true
	}

	// Store pos+1 so 0 reliably denotes an empty hash slot.
	ht: [LZ4_HASH_TABLE_SIZE]u32

	ip := 0
	anchor := 0
	ip_limit := src_len - LZ4_MFLIMIT
	match_limit := src_len - LZ4_LAST_LITERALS

	// Seed position 0 and start searching at 1.
	ht[lz4_hash4(intrinsics.unaligned_load((^u32)(&src[0])))] = 1
	ip = 1

	outer: for {
		forward_ip := ip
		step := 1
		search_match_nb := u32(1 << 6)
		cand := 0

		for {
			ip = forward_ip
			forward_ip += step
			step = int(search_match_nb >> 6)
			search_match_nb += 1

			if forward_ip > ip_limit {
				break outer
			}

			h := lz4_hash4(intrinsics.unaligned_load((^u32)(&src[ip])))
			ref := ht[h]
			ht[h] = u32(ip + 1)

			if ref != 0 {
				cand = int(ref - 1)
				if ip - cand <= LZ4_MAX_DISTANCE {
					if intrinsics.unaligned_load((^u32)(&src[cand])) == intrinsics.unaligned_load((^u32)(&src[ip])) {
						break
					}
				}
			}
		}

		// Extend match backward up to anchor.
		for ip > anchor && cand > 0 && src[ip-1] == src[cand-1] {
			ip -= 1
			cand -= 1
		}

		// Emit literals.
		lit_len := ip - anchor
		token_pos := op
		if token_pos >= len(dst) {
			return 0, false
		}
		op += 1

		token: u8 = 0
		if lit_len >= 15 {
			token = 0xF0
			if !lz4_write_len(dst, &op, lit_len - 15) {
				return 0, false
			}
		} else {
			token = u8(lit_len << 4)
		}

		if lit_len > len(dst)-op {
			return 0, false
		}
		if lit_len > 0 {
			mem.copy(&dst[op], &src[anchor], lit_len)
			op += lit_len
		}

		// Encode match offset & length (plus greedy consecutive match loop).
		for {
			offset := ip - cand
			if 2 > len(dst)-op {
				return 0, false
			}
			intrinsics.unaligned_store((^u16le)(&dst[op]), u16le(offset))
			op += 2

			// Extend match forward using 64-bit unaligned loads.
			m_ip := ip + LZ4_MIN_MATCH
			m_ref := cand + LZ4_MIN_MATCH
			matched_done := false
			for m_ip + 8 <= match_limit {
				diff := intrinsics.unaligned_load((^u64)(&src[m_ip])) ~ intrinsics.unaligned_load((^u64)(&src[m_ref]))
				if diff != 0 {
					m_ip += int(bits.count_trailing_zeros(diff) >> 3)
					matched_done = true
					break
				}
				m_ip += 8
				m_ref += 8
			}
			if !matched_done {
				for m_ip < match_limit && src[m_ip] == src[m_ref] {
					m_ip += 1
					m_ref += 1
				}
			}
			if m_ip > match_limit {
				m_ip = match_limit
			}

			match_extra := (m_ip - ip) - LZ4_MIN_MATCH
			if match_extra >= 15 {
				token |= 0x0F
				dst[token_pos] = token
				if !lz4_write_len(dst, &op, match_extra - 15) {
					return 0, false
				}
			} else {
				token |= u8(match_extra)
				dst[token_pos] = token
			}

			ip = m_ip
			anchor = ip

			if ip > ip_limit {
				break outer
			}

			// Update hash table at ip-2 for better ratio.
			ht[lz4_hash4(intrinsics.unaligned_load((^u32)(&src[ip-2])))] = u32(ip - 1)

			// Test next position directly for a back-to-back match.
			h := lz4_hash4(intrinsics.unaligned_load((^u32)(&src[ip])))
			ref := ht[h]
			ht[h] = u32(ip + 1)
			if ref != 0 {
				cand = int(ref - 1)
				if ip - cand <= LZ4_MAX_DISTANCE &&
				   intrinsics.unaligned_load((^u32)(&src[cand])) == intrinsics.unaligned_load((^u32)(&src[ip])) {
					token_pos = op
					if token_pos >= len(dst) {
						return 0, false
					}
					op += 1
					token = 0
					continue
				}
			}

			ip += 1
			break
		}
	}

	if !lz4_emit_last_literals(src, anchor, dst, &op) {
		return 0, false
	}
	return op, true
}

// lz4_decompress_block safely decompresses an LZ4 block from src into dst.
// Strictly bounds-checks every token, extra length, literal copy, and match offset/length.
lz4_decompress_block :: proc(src: []u8, dst: []u8) -> (written: int, ok: bool) {
	src_len := len(src)
	dst_len := len(dst)
	if src_len == 0 {
		return 0, true
	}

	ip := 0
	op := 0

	for {
		if ip >= src_len {
			return 0, false
		}
		token := src[ip]
		ip += 1

		// Decode literal length.
		lit_len := int(token >> 4)
		if lit_len == 15 {
			for {
				if ip >= src_len {
					return 0, false
				}
				b := src[ip]
				ip += 1
				if int(b) > max(int) - lit_len {
					return 0, false
				}
				lit_len += int(b)
				if b != 255 {
					break
				}
			}
		}

		// Bounds-check and copy literals.
		if lit_len > src_len - ip || lit_len > dst_len - op {
			return 0, false
		}
		if lit_len > 0 {
			mem.copy(&dst[op], &src[ip], lit_len)
			ip += lit_len
			op += lit_len
		}

		// Exact end of block follows the last literal run.
		if ip == src_len {
			return op, true
		}

		// Decode match offset (2 bytes little-endian).
		if 2 > src_len - ip {
			return 0, false
		}
		offset := int(intrinsics.unaligned_load((^u16le)(&src[ip])))
		ip += 2
		if offset == 0 || offset > op {
			return 0, false
		}

		// Decode match length.
		match_len := int(token & 0x0F) + LZ4_MIN_MATCH
		if (token & 0x0F) == 15 {
			for {
				if ip >= src_len {
					return 0, false
				}
				b := src[ip]
				ip += 1
				if int(b) > max(int) - match_len {
					return 0, false
				}
				match_len += int(b)
				if b != 255 {
					break
				}
			}
		}

		if match_len > dst_len - op {
			return 0, false
		}

		// Fast 8-byte copy for non-overlapping offsets; exact byte copy for overlapping RLE matches.
		match_pos := op - offset
		if offset >= 8 && match_len <= dst_len - op - 8 {
			end_op := op + match_len
			for op < end_op {
				v := intrinsics.unaligned_load((^u64)(&dst[match_pos]))
				intrinsics.unaligned_store((^u64)(&dst[op]), v)
				match_pos += 8
				op += 8
			}
			op = end_op
		} else if offset >= match_len {
			mem.copy(&dst[op], &dst[match_pos], match_len)
			op += match_len
		} else if offset == 1 {
			fill := dst[match_pos]
			mem.set(&dst[op], fill, match_len)
			op += match_len
		} else {
			for i := 0; i < match_len; i += 1 {
				dst[op + i] = dst[match_pos + i]
			}
			op += match_len
		}
	}
}

// block_compress_framed appends an 8-byte aligned framed block to out:
// [raw_len: u32le, codec: u8 (0=raw, 1=lz4), _pad: [3]u8, payload...]
// Falls back to BLOCK_CODEC_RAW when src is smaller than min_compress_len or LZ4 saves < 6.25%.
block_compress_framed :: proc(
	src: []u8,
	out: ^[dynamic]u8,
	scratch: ^[dynamic]u8,
	min_compress_len := 64,
) -> (codec: u8) {
	raw_len := len(src)
	use_lz4 := false
	comp_len := 0

	if raw_len >= min_compress_len && raw_len <= int(max(u32)) {
		need := lz4_compress_bound(raw_len)
		if len(scratch) < need {
			resize(scratch, need)
		}
		if w, ok := lz4_compress_block(src, scratch[:]); ok && w < raw_len-(raw_len/16) {
			use_lz4 = true
			comp_len = w
		}
	}

	hdr: [FRAMED_BLOCK_HDR_SIZE]u8
	intrinsics.unaligned_store((^u32le)(&hdr[0]), u32le(raw_len))
	codec = BLOCK_CODEC_LZ4 if use_lz4 else BLOCK_CODEC_RAW
	hdr[4] = codec

	payload := scratch[:comp_len] if use_lz4 else src
	old_len := len(out)
	resize(out, old_len + FRAMED_BLOCK_HDR_SIZE + len(payload))
	mem.copy(&out[old_len], &hdr[0], FRAMED_BLOCK_HDR_SIZE)
	if len(payload) > 0 {
		mem.copy(&out[old_len+FRAMED_BLOCK_HDR_SIZE], raw_data(payload), len(payload))
	}
	return codec
}

// block_framed_raw_len validates the 8-byte framed block header without decompressing its payload.
block_framed_raw_len :: proc(blk: []u8) -> (raw_len: u32, codec: u8, ok: bool) {
	if len(blk) < FRAMED_BLOCK_HDR_SIZE {
		return 0, 0, false
	}
	raw_len = u32(intrinsics.unaligned_load((^u32le)(&blk[0])))
	codec = blk[4]
	if codec == BLOCK_CODEC_RAW {
		if u64(len(blk)) != u64(FRAMED_BLOCK_HDR_SIZE)+u64(raw_len) {
			return 0, 0, false
		}
		return raw_len, codec, true
	}
	if codec == BLOCK_CODEC_LZ4 {
		return raw_len, codec, true
	}
	return 0, 0, false
}

// block_decompress_framed decodes a framed block.
// Returns a zero-copy slice into blk when codec == BLOCK_CODEC_RAW, or decompresses into dst.
block_decompress_framed :: proc(
	blk: []u8,
	dst: ^[dynamic]u8,
	max_raw_len := u32(256 * 1024 * 1024),
) -> (data: []u8, ok: bool) {
	raw_len, codec, hok := block_framed_raw_len(blk)
	if !hok {
		return nil, false
	}
	payload := blk[FRAMED_BLOCK_HDR_SIZE:]
	if codec == BLOCK_CODEC_RAW {
		return payload, true
	}
	if raw_len > max_raw_len {
		return nil, false
	}
	n := int(raw_len)
	if n == 0 {
		return nil, true
	}
	if len(dst) < n {
		resize(dst, n)
	}
	written, dok := lz4_decompress_block(payload, dst[:n])
	if !dok || written != n {
		return nil, false
	}
	return dst[:n], true
}

// f64_shuffle_encode transposes n Float64 values into 8 contiguous byte planes so exponents
// and trailing zero mantissa bytes cluster together for high LZ4 compression ratios.
f64_shuffle_encode :: proc(src: []f64, dst: []u8) {
	n := len(src)
	assert(len(dst) == n * 8)
	if n == 0 {
		return
	}
	p0 := dst[0 : n]
	p1 := dst[n : 2*n]
	p2 := dst[2*n : 3*n]
	p3 := dst[3*n : 4*n]
	p4 := dst[4*n : 5*n]
	p5 := dst[5*n : 6*n]
	p6 := dst[6*n : 7*n]
	p7 := dst[7*n : 8*n]
	for i := 0; i < n; i += 1 {
		v := transmute(u64)src[i]
		p0[i] = u8(v)
		p1[i] = u8(v >> 8)
		p2[i] = u8(v >> 16)
		p3[i] = u8(v >> 24)
		p4[i] = u8(v >> 32)
		p5[i] = u8(v >> 40)
		p6[i] = u8(v >> 48)
		p7[i] = u8(v >> 56)
	}
}

// f64_shuffle_decode reconstructs n Float64 values from 8 contiguous byte planes.
f64_shuffle_decode :: proc(src: []u8, dst: []f64) {
	n := len(dst)
	assert(len(src) == n * 8)
	if n == 0 {
		return
	}
	p0 := src[0 : n]
	p1 := src[n : 2*n]
	p2 := src[2*n : 3*n]
	p3 := src[3*n : 4*n]
	p4 := src[4*n : 5*n]
	p5 := src[5*n : 6*n]
	p6 := src[6*n : 7*n]
	p7 := src[7*n : 8*n]
	for i := 0; i < n; i += 1 {
		v := u64(p0[i]) |
			(u64(p1[i]) << 8) |
			(u64(p2[i]) << 16) |
			(u64(p3[i]) << 24) |
			(u64(p4[i]) << 32) |
			(u64(p5[i]) << 40) |
			(u64(p6[i]) << 48) |
			(u64(p7[i]) << 56)
		dst[i] = transmute(f64)v
	}
}
