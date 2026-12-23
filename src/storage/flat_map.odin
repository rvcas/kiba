package storage

import "base:intrinsics"
import "core:math/bits"
import "core:mem"

// Flat_Str_Entry is a single slot in Flat_Str_Map.
// hash == 0 marks an empty slot (live hashes always force bit 0 = 1).
Flat_Str_Entry :: struct {
	hash:  u64,
	key:   string,
	value: u32,
}

// Flat_Str_Map is a cache-resident, open-addressed linear-probing string -> u32 table.
// Designed for hot-loop shredder key discovery and string dictionary building:
// stores precomputed 64-bit hashes so probes compare hash + length before touching key bytes.
Flat_Str_Map :: struct {
	entries:   []Flat_Str_Entry,
	mask:      u64,
	count:     u32,
	allocator: mem.Allocator,
}

// fast_hash_bytes hashes short and long byte slices using 8-byte word loads (4-way striped for >= 32B).
// Always returns a non-zero 64-bit hash suitable for Flat_Str_Map sentinel checks.
fast_hash_bytes :: #force_inline proc(data: []u8) -> u64 {
	n := len(data)
	ptr := raw_data(data)

	// Fast path for short strings (<= 8 bytes: "service", "region", "env", "host", etc.).
	if n <= 8 {
		v: u64 = 0
		if n == 8 {
			v = u64(intrinsics.unaligned_load((^u64le)(ptr)))
		} else if n >= 4 {
			lo := u64(intrinsics.unaligned_load((^u32le)(ptr)))
			hi := u64(intrinsics.unaligned_load((^u32le)(mem.ptr_offset(ptr, n - 4))))
			v = lo | (hi << 32)
		} else if n > 0 {
			b0 := u64(data[0])
			b1 := u64(data[n >> 1])
			b2 := u64(data[n - 1])
			v = b0 | (b1 << 8) | (b2 << 16)
		}
		h := hash64_mix(v ~ (u64(n) * 0x9e3779b97f4a7c15))
		return h | 1
	}

	// Medium strings (9..31 bytes): 8-byte chunks + overlapping tail word.
	if n < 32 {
		h: u64 = 0x517cc1b727220a95 ~ (u64(n) * 0x9e3779b97f4a7c15)
		i := 0
		for i + 8 <= n {
			w := u64(intrinsics.unaligned_load((^u64le)(mem.ptr_offset(ptr, i))))
			h = bits.rotate_left64((h ~ w) * 0xbf58476d1ce4e5b9, 31)
			i += 8
		}
		tail := u64(intrinsics.unaligned_load((^u64le)(mem.ptr_offset(ptr, n - 8))))
		h = hash64_mix(h ~ tail)
		return h | 1
	}

	// Bulk path (>= 32 bytes): 4-way independent 64-bit lanes saturating CPU multiply ports.
	s0: u64 = 0x9e3779b97f4a7c15 ~ u64(n)
	s1: u64 = 0xbf58476d1ce4e5b9
	s2: u64 = 0x94d049bb133111eb
	s3: u64 = 0x517cc1b727220a95

	i := 0
	limit := n - 32
	for i <= limit {
		w0 := u64(intrinsics.unaligned_load((^u64le)(mem.ptr_offset(ptr, i))))
		w1 := u64(intrinsics.unaligned_load((^u64le)(mem.ptr_offset(ptr, i + 8))))
		w2 := u64(intrinsics.unaligned_load((^u64le)(mem.ptr_offset(ptr, i + 16))))
		w3 := u64(intrinsics.unaligned_load((^u64le)(mem.ptr_offset(ptr, i + 24))))

		s0 = bits.rotate_left64((s0 ~ w0) * 0xbf58476d1ce4e5b9, 31)
		s1 = bits.rotate_left64((s1 ~ w1) * 0x94d049bb133111eb, 31)
		s2 = bits.rotate_left64((s2 ~ w2) * 0x9e3779b97f4a7c15, 31)
		s3 = bits.rotate_left64((s3 ~ w3) * 0x517cc1b727220a95, 31)
		i += 32
	}

	h := hash64_mix(s0) ~ hash64_mix(s1 + 1) ~ hash64_mix(s2 + 2) ~ hash64_mix(s3 + 3)
	for i + 8 <= n {
		w := u64(intrinsics.unaligned_load((^u64le)(mem.ptr_offset(ptr, i))))
		h = bits.rotate_left64((h ~ w) * 0xbf58476d1ce4e5b9, 31)
		i += 8
	}
	if i < n {
		tail := u64(intrinsics.unaligned_load((^u64le)(mem.ptr_offset(ptr, n - 8))))
		h = bits.rotate_left64((h ~ tail) * 0x94d049bb133111eb, 31)
	}
	return hash64_mix(h) | 1
}

fast_hash_string :: #force_inline proc(s: string) -> u64 {
	return fast_hash_bytes(transmute([]u8)s)
}

flat_str_map_init :: proc(initial_cap := 64, allocator := context.allocator) -> Flat_Str_Map {
	cap_pow2 := 16
	for cap_pow2 < initial_cap {
		cap_pow2 <<= 1
	}
	return Flat_Str_Map {
		entries   = make([]Flat_Str_Entry, cap_pow2, allocator),
		mask      = u64(cap_pow2 - 1),
		count     = 0,
		allocator = allocator,
	}
}

flat_str_map_destroy :: proc(m: ^Flat_Str_Map) {
	delete(m.entries, m.allocator)
	m^ = {}
}

@(private)
flat_str_map_grow :: proc(m: ^Flat_Str_Map) {
	new_cap := len(m.entries) * 2
	if new_cap < 16 {
		new_cap = 16
	}
	new_entries := make([]Flat_Str_Entry, new_cap, m.allocator)
	new_mask := u64(new_cap - 1)

	for e in m.entries {
		if e.hash == 0 {
			continue
		}
		idx := e.hash & new_mask
		for new_entries[idx].hash != 0 {
			idx = (idx + 1) & new_mask
		}
		new_entries[idx] = e
	}

	delete(m.entries, m.allocator)
	m.entries = new_entries
	m.mask = new_mask
}

flat_str_map_get :: #force_inline proc(m: ^Flat_Str_Map, key: string) -> (val: u32, ok: bool) {
	h := fast_hash_string(key)
	idx := h & m.mask
	entries := m.entries
	klen := len(key)

	for {
		e := entries[idx]
		if e.hash == 0 {
			return 0, false
		}
		if e.hash == h && len(e.key) == klen && e.key == key {
			return e.value, true
		}
		idx = (idx + 1) & m.mask
	}
}

// flat_str_map_get_or_insert looks up key; if absent, inserts new_val and returns (new_val, false).
// If present, returns (existing_val, true).
flat_str_map_get_or_insert :: #force_inline proc(m: ^Flat_Str_Map, key: string, new_val: u32) -> (val: u32, existed: bool) {
	if int(m.count + 1) * 2 >= len(m.entries) {
		flat_str_map_grow(m)
	}

	h := fast_hash_string(key)
	idx := h & m.mask
	entries := m.entries
	klen := len(key)

	for {
		e := &entries[idx]
		if e.hash == 0 {
			e.hash = h
			e.key = key
			e.value = new_val
			m.count += 1
			return new_val, false
		}
		if e.hash == h && len(e.key) == klen && e.key == key {
			return e.value, true
		}
		idx = (idx + 1) & m.mask
	}
}
