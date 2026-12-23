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
