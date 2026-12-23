package storage

// Bloom_Block is a single 256-bit (32-byte) Split-Block Bloom Filter block.
// Every insert and lookup touches exactly one 32-byte block (half a cache line),
// with zero branches inside the mask check.
Bloom_Block :: [8]u32

#assert(size_of(Bloom_Block) == 32)

@(rodata)
SBBF_SALT := [8]u32 {
	0x47b6137b,
	0x44974d91,
	0x8824ad5b,
	0xa2b7289d,
	0x705495c7,
	0x2df1424b,
	0x9efc4947,
	0x5c6bfb31,
}

// bloom_block_count_for_keys computes a power-of-2 block count targeting ~bits_per_key bits.
bloom_block_count_for_keys :: proc(num_keys: int, bits_per_key := 8) -> int {
	if num_keys <= 0 {
		return 1
	}
	need_bits := num_keys * bits_per_key
	blocks := (need_bits + 255) / 256
	if blocks < 1 {
		blocks = 1
	}
	// Round up to power of 2 for single-cycle bitmask indexing.
	p := 1
	for p < blocks {
		p <<= 1
	}
	return p
}

// bloom_insert inserts a 64-bit hash into a slice of power-of-2 Bloom_Blocks.
bloom_insert :: #force_inline proc(blocks: []Bloom_Block, h: u64) {
	if len(blocks) == 0 {
		return
	}
	// Upper 32 bits select the block, lower 32 bits derive 8 bit positions.
	block_idx := (h >> 32) & u64(len(blocks)-1)
	key := u32(h)
	blk := &blocks[block_idx]
	#unroll for i in 0 ..< 8 {
		bit := (key * SBBF_SALT[i]) >> 27
		blk[i] |= u32(1) << bit
	}
}

// bloom_may_contain returns false if the key is definitely absent from the block slice.
bloom_may_contain :: #force_inline proc(blocks: []Bloom_Block, h: u64) -> bool {
	if len(blocks) == 0 {
		return true
	}
	block_idx := (h >> 32) & u64(len(blocks)-1)
	key := u32(h)
	blk := &blocks[block_idx]
	#unroll for i in 0 ..< 8 {
		bit := (key * SBBF_SALT[i]) >> 27
		if (blk[i] & (u32(1) << bit)) == 0 {
			return false
		}
	}
	return true
}

// trigram_hash computes a well-mixed 64-bit hash for a 3-byte ASCII/UTF-8 trigram.
trigram_hash :: #force_inline proc(a, b, c: u8) -> u64 {
	return hash64_mix(u64(a) | (u64(b) << 8) | (u64(c) << 16))
}

// bloom_insert_trigrams inserts all overlapping 3-byte trigrams of s into blocks.
// Returns true if at least one trigram was inserted (len(s) >= 3).
bloom_insert_trigrams :: #force_inline proc(blocks: []Bloom_Block, s: string) -> bool {
	if len(blocks) == 0 || len(s) < 3 {
		return false
	}
	raw := transmute([]u8)s
	limit := len(raw) - 2
	for i := 0; i < limit; i += 1 {
		bloom_insert(blocks, trigram_hash(raw[i], raw[i+1], raw[i+2]))
	}
	return true
}

// bloom_may_contain_trigrams returns false if any 3-byte trigram of needle is absent from blocks.
bloom_may_contain_trigrams :: #force_inline proc(blocks: []Bloom_Block, needle: string) -> bool {
	if len(blocks) == 0 || len(needle) < 3 {
		return true
	}
	raw := transmute([]u8)needle
	limit := len(raw) - 2
	for i := 0; i < limit; i += 1 {
		if !bloom_may_contain(blocks, trigram_hash(raw[i], raw[i+1], raw[i+2])) {
			return false
		}
	}
	return true
}
