package shard

import "core:c"
import "core:fmt"
import "core:mem"
import "core:os"
import "core:slice"
import "core:strings"
import "core:sys/posix"
import "../storage"

// Cold_Segment tracks a .kseg segment offloaded to object storage (S3/GCS/MinIO/HTTP bridge).
// Metadata resides locally in cold_meta/<name>.kmeta; surviving granule byte ranges are hydrated
// lazily into a sparse MAP_SHARED cache file under cold_cache/<name>.kcache.
Cold_Segment :: struct {
	id:             u64,
	level:          u8,
	name:           string,
	file_size:      u64,
	min_ts_ns:      i64,
	max_ts_ns:      i64,
	row_count:      u64,
	meta_path:      string,
	cache_path:     string,

	fd:             posix.FD,
	mapped:         []u8,
	reader:         storage.Segment_Reader,
	is_open:        bool,
	hydrated:       [dynamic]storage.Byte_Range,
	cached_bytes:   u64,
	last_used_tick: u64,
	allocator:      mem.Allocator,
}

cold_segment_release_cache :: proc(cs: ^Cold_Segment) {
	if cs.is_open {
		if len(cs.mapped) > 0 {
			_ = posix.munmap(raw_data(cs.mapped), c.size_t(len(cs.mapped)))
		}
		if cs.fd >= 0 {
			_ = posix.close(cs.fd)
		}
		cs.mapped = nil
		cs.fd = -1
		cs.reader = {}
		cs.is_open = false
	}
	if len(cs.cache_path) > 0 && os.exists(cs.cache_path) {
		_ = os.remove(cs.cache_path)
	}
	clear(&cs.hydrated)
	cs.cached_bytes = 0
}

cold_segment_destroy :: proc(cs: ^Cold_Segment) {
	cold_segment_release_cache(cs)
	delete(cs.hydrated)
	delete(cs.name, cs.allocator)
	delete(cs.meta_path, cs.allocator)
	delete(cs.cache_path, cs.allocator)
	cs^ = {}
}

@(private)
ensure_dir :: proc(path: string) -> bool {
	if os.exists(path) {
		return true
	}
	return os.make_directory(path) == nil || os.exists(path)
}

@(private)
pwrite_all :: proc(fd: posix.FD, data: []u8, offset: u64) -> bool {
	written := 0
	for written < len(data) {
		rem := len(data) - written
		n := posix.pwrite(fd, raw_data(data[written:]), c.size_t(rem), posix.off_t(offset + u64(written)))
		if n <= 0 {
			return false
		}
		written += int(n)
	}
	return true
}

@(private)
cold_object_key :: proc(s: ^Shard, name: string, allocator := context.allocator) -> string {
	prefix := strings.trim(s.opts.cold_prefix, "/")
	if len(prefix) == 0 {
		return strings.clone(name, allocator)
	}
	return fmt.aprintf("%s/%s", prefix, name, allocator = allocator)
}

// cold_segment_ensure_meta_open opens the sparse MAP_SHARED cache file for cs and populates all
// local .kmeta chunks at their original .kseg offsets (zero HTTP requests).
cold_segment_ensure_meta_open :: proc(s: ^Shard, cs: ^Cold_Segment) -> bool {
	s.cold_lru_tick += 1
	cs.last_used_tick = s.cold_lru_tick
	if cs.is_open {
		return true
	}

	meta_dir := join_path(s.dir, "cold_meta", s.allocator)
	cache_dir := join_path(s.dir, "cold_cache", s.allocator)
	defer delete(meta_dir, s.allocator)
	defer delete(cache_dir, s.allocator)
	if !ensure_dir(meta_dir) || !ensure_dir(cache_dir) {
		return false
	}

	meta_raw, merr := os.read_entire_file(cs.meta_path, s.allocator)
	if merr != nil {
		return false
	}
	defer delete(meta_raw, s.allocator)

	file_size, chunks, pok := storage.kmeta_parse(meta_raw, s.allocator)
	defer delete(chunks)
	if !pok || file_size < size_of(storage.Segment_Header) {
		return false
	}
	cs.file_size = file_size

	cpath := strings.clone_to_cstring(cs.cache_path, s.allocator)
	defer delete(cpath, s.allocator)
	fd := posix.open(cpath, {.RDWR, .CREAT, .TRUNC}, {.IRUSR, .IWUSR})
	if fd < 0 {
		return false
	}
	if posix.ftruncate(fd, posix.off_t(file_size)) != .OK {
		_ = posix.close(fd)
		_ = os.remove(cs.cache_path)
		return false
	}

	meta_bytes: u64 = 0
	for ch in chunks {
		if !pwrite_all(fd, ch.data, ch.offset) {
			_ = posix.close(fd)
			_ = os.remove(cs.cache_path)
			return false
		}
		meta_bytes += u64(len(ch.data))
	}

	ptr := posix.mmap(nil, c.size_t(file_size), {.READ}, {.SHARED}, fd, 0)
	if ptr == posix.MAP_FAILED || ptr == nil {
		_ = posix.close(fd)
		_ = os.remove(cs.cache_path)
		return false
	}

	mapped := slice.bytes_from_ptr(ptr, int(file_size))
	reader, rok := storage.segment_open(mapped, false, false)
	if !rok {
		_ = posix.munmap(ptr, c.size_t(file_size))
		_ = posix.close(fd)
		_ = os.remove(cs.cache_path)
		return false
	}

	cs.fd = fd
	cs.mapped = mapped
	cs.reader = reader
	cs.is_open = true
	cs.cached_bytes = meta_bytes
	s.cold_cache_used_bytes += meta_bytes
	return true
}

// cold_segment_hydrate fetches only missing byte ranges from the object store and writes them
// directly into the sparse MAP_SHARED cache file.
cold_segment_hydrate :: proc(s: ^Shard, cs: ^Cold_Segment, want: []storage.Byte_Range) -> bool {
	if len(want) == 0 {
		return true
	}
	if len(s.opts.cold_url) == 0 {
		return false
	}
	if !cold_segment_ensure_meta_open(s, cs) {
		return false
	}

	missing := storage.ranges_subtract(want, cs.hydrated[:], s.allocator)
	defer delete(missing)
	if len(missing) == 0 {
		return true
	}

	obj_key := cold_object_key(s, cs.name, s.allocator)
	defer delete(obj_key, s.allocator)

	for m in missing {
		data, gok := http_get_range(s.opts.cold_url, obj_key, m.start, m.end, s.allocator)
		if !gok {
			return false
		}
		wok := pwrite_all(cs.fd, data[:], m.start)
		nbytes := u64(len(data))
		delete(data)
		if !wok {
			return false
		}
		s.cold_range_reqs += 1
		s.cold_range_bytes += nbytes
		cs.cached_bytes += nbytes
		s.cold_cache_used_bytes += nbytes
		append(&cs.hydrated, m)
	}
	storage.ranges_sort_and_coalesce(&cs.hydrated, 0)
	return true
}

// shard_cold_cache_evict evicts least-recently-used cold cache files until total bytes fit cold_cache_bytes.
shard_cold_cache_evict :: proc(s: ^Shard) {
	limit := s.opts.cold_cache_bytes
	if limit == 0 {
		return
	}
	for s.cold_cache_used_bytes > limit {
		oldest_idx := -1
		oldest_tick: u64 = max(u64)
		for &cs, i in s.cold_segments {
			if cs.is_open && cs.last_used_tick < oldest_tick {
				oldest_tick = cs.last_used_tick
				oldest_idx = i
			}
		}
		if oldest_idx < 0 {
			break
		}
		freed := s.cold_segments[oldest_idx].cached_bytes
		cold_segment_release_cache(&s.cold_segments[oldest_idx])
		if freed >= s.cold_cache_used_bytes {
			s.cold_cache_used_bytes = 0
		} else {
			s.cold_cache_used_bytes -= freed
		}
	}
}

// shard_tier_cold uploads eligible immutable local .kseg segments to cold object storage,
// writes local .kmeta sidecars, commits MANIFEST v2 (+ remote snapshot), and deletes local .kseg files.
shard_tier_cold :: proc(s: ^Shard, older_than_ns: i64, force_all: bool) -> (segments_tiered: u32, bytes_tiered: u64, ok: bool) {
	if len(s.opts.cold_url) == 0 {
		return 0, 0, false
	}
	if force_all && s.memtable.count > 0 {
		if !shard_flush(s) {
			return 0, 0, false
		}
	}

	meta_dir := join_path(s.dir, "cold_meta", s.allocator)
	cache_dir := join_path(s.dir, "cold_cache", s.allocator)
	defer delete(meta_dir, s.allocator)
	defer delete(cache_dir, s.allocator)
	if !ensure_dir(meta_dir) || !ensure_dir(cache_dir) {
		return 0, 0, false
	}

	keep_hot := make([dynamic]Mapped_Segment, 0, len(s.segments), s.allocator)
	newly_tiered := make([dynamic]Cold_Segment, 0, len(s.segments), s.allocator)
	obsolete_hot := make([dynamic]Mapped_Segment, 0, len(s.segments), s.allocator)
	defer delete(obsolete_hot)

	for seg in s.segments {
		eligible := force_all || (older_than_ns > 0 && seg.reader.header.max_ts_ns <= older_than_ns)
		if !eligible {
			append(&keep_hot, seg)
			continue
		}

		name := basename(seg.path)
		obj_key := cold_object_key(s, name, s.allocator)
		uploaded := http_put(s.opts.cold_url, obj_key, seg.mapped, s.allocator)
		delete(obj_key, s.allocator)
		if !uploaded {
			delete(keep_hot)
			for &nt in newly_tiered { cold_segment_destroy(&nt) }
			delete(newly_tiered)
			return 0, 0, false
		}

		meta_buf, mok := storage.segment_extract_cold_meta(seg.mapped, s.allocator)
		if !mok {
			delete(keep_hot)
			for &nt in newly_tiered { cold_segment_destroy(&nt) }
			delete(newly_tiered)
			return 0, 0, false
		}
		meta_name := fmt.aprintf("%s.kmeta", name, allocator = s.allocator)
		meta_path := join_path(meta_dir, meta_name, s.allocator)
		delete(meta_name, s.allocator)
		cache_name := fmt.aprintf("%s.kcache", name, allocator = s.allocator)
		cache_path := join_path(cache_dir, cache_name, s.allocator)
		delete(cache_name, s.allocator)

		wrote := write_file_atomic(meta_path, meta_buf[:], s.opts.sync_mode != .None, s.allocator)
		delete(meta_buf)
		if !wrote {
			delete(meta_path, s.allocator)
			delete(cache_path, s.allocator)
			delete(keep_hot)
			for &nt in newly_tiered { cold_segment_destroy(&nt) }
			delete(newly_tiered)
			return 0, 0, false
		}

		cs := Cold_Segment {
			id         = seg.id,
			level      = seg.level,
			name       = strings.clone(name, s.allocator),
			file_size  = u64(len(seg.mapped)),
			min_ts_ns  = seg.reader.header.min_ts_ns,
			max_ts_ns  = seg.reader.header.max_ts_ns,
			row_count  = seg.reader.header.row_count,
			meta_path  = meta_path,
			cache_path = cache_path,
			fd         = -1,
			hydrated   = make([dynamic]storage.Byte_Range, 0, 8, s.allocator),
			allocator  = s.allocator,
		}
		append(&newly_tiered, cs)
		append(&obsolete_hot, seg)
		segments_tiered += 1
		bytes_tiered += u64(len(seg.mapped))
	}

	if segments_tiered == 0 {
		delete(keep_hot)
		delete(newly_tiered)
		return 0, 0, true
	}

	combined_cold := make([dynamic]Cold_Segment, 0, len(s.cold_segments)+len(newly_tiered), s.allocator)
	append(&combined_cold, ..s.cold_segments[:])
	append(&combined_cold, ..newly_tiered[:])
	delete(newly_tiered)

	if !write_manifest_v2(s, keep_hot[:], combined_cold[:], s.next_seg_id) {
		delete(keep_hot)
		for i := len(s.cold_segments); i < len(combined_cold); i += 1 {
			_ = os.remove(combined_cold[i].meta_path)
			cold_segment_destroy(&combined_cold[i])
		}
		delete(combined_cold)
		return 0, 0, false
	}

	// Best-effort remote MANIFEST snapshot upload.
	mpath := join_path(s.dir, MANIFEST_FILE, s.allocator)
	if mraw, merr := os.read_entire_file(mpath, s.allocator); merr == nil {
		mk := cold_object_key(s, MANIFEST_FILE, s.allocator)
		_ = http_put(s.opts.cold_url, mk, mraw, s.allocator)
		delete(mk, s.allocator)
		delete(mraw, s.allocator)
	}
	delete(mpath, s.allocator)

	// Unmap and unlink offloaded hot .kseg files.
	for &old in obsolete_hot {
		old_path := strings.clone(old.path, s.allocator)
		mapped_segment_close(&old)
		_ = os.remove(old_path)
		delete(old_path, s.allocator)
	}

	delete(s.segments)
	s.segments = keep_hot
	delete(s.cold_segments)
	s.cold_segments = combined_cold
	return segments_tiered, bytes_tiered, true
}
