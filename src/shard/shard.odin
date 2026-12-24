package shard

import "base:intrinsics"
import "core:fmt"
import "core:mem"
import "core:os"
import "core:slice"
import "core:strconv"
import "core:strings"
import "core:sync"
import "../batch"
import "../storage"

MANIFEST_FILE :: "MANIFEST"
MANIFEST_HEADER :: "KIBA-MANIFEST-V1"
MANIFEST_HEADER_V2 :: "KIBA-MANIFEST-V2"
DEFAULT_COLD_CACHE_BYTES :: u64(512 * 1024 * 1024)

// Vbucket_Digest holds an order-independent per-vbucket anti-entropy summary
// computed over fixed envelope fields across all segments and hot memtable.
Vbucket_Digest :: struct #packed {
	row_count:  u64le,
	max_ts_ns:  i64le,
	xor_digest: u64le,
}

#assert(size_of(Vbucket_Digest) == 24)

// Shard_Options configures memtable sizing, durability, compaction, cold tiering, and .kseg encoding.
Shard_Options :: struct {
	memtable_max_rows:         u32,                   // auto-flush threshold (rows)
	memtable_max_payload_bytes: int,                  // auto-flush threshold (payload arena bytes)
	sync_mode:                 Sync_Mode,             // WAL fsync policy
	write_opts:                storage.Write_Options, // .kseg shredding/granule config
	verify_on_open:            bool,                  // verify .kseg checksums on shard startup
	auto_compact_l0_threshold: int,                   // 0 = manual only; >=2 triggers auto L0->L1 compaction
	cold_url:                  string,                // optional HTTP/1.1 object-store bridge URL (e.g. http://127.0.0.1:9200)
	cold_prefix:               string,                // optional object key prefix for this shard
	cold_after_ns:             i64,                   // 0 = manual tiering only; >0 auto-tiers segments older than now - cold_after_ns
	cold_cache_bytes:          u64,                   // bounded local LRU sparse disk cache cap (default 512 MiB)
}

shard_options_default :: proc() -> Shard_Options {
	return Shard_Options {
		memtable_max_rows          = 65_536,
		memtable_max_payload_bytes = 16 * 1024 * 1024,
		sync_mode                  = .Flush,
		write_opts                 = storage.write_options_default(),
		verify_on_open             = true,
		auto_compact_l0_threshold  = 0,
		cold_cache_bytes           = DEFAULT_COLD_CACHE_BYTES,
	}
}

Shard_Stats :: struct {
	memtable_rows:       u64,
	segment_count:       u32,
	l0_count:            u32,
	l1_count:            u32,
	cold_count:          u32,
	total_segment_rows:  u64,
	total_segment_bytes: u64,
	min_ts_ns:           i64,
	max_ts_ns:           i64,
}

Shard_Open_Info :: struct {
	segments_loaded: u32,
	cold_loaded:     u32,
	wal_replay:      Wal_Replay_Stats,
}

// Shard manages one durable, self-contained Kiba partition on disk:
//   - atomic segment manifest (MANIFEST v1/v2)
//   - append-only checksummed WAL (wal.kwal)
//   - active hot SoA memtable (batch.Event_Batch)
//   - zero-copy mmap'd immutable .kseg segments (L0 & L1)
//   - optional cold object-storage segments with sparse MAP_SHARED byte-range LRU cache
Shard :: struct {
	dir:                   string,
	opts:                  Shard_Options,
	wal:                   Wal,
	memtable:              batch.Event_Batch,
	segments:              [dynamic]Mapped_Segment,
	cold_segments:         [dynamic]Cold_Segment,
	cold_mu:               sync.Mutex,
	cold_cache_used_bytes: u64,
	cold_lru_tick:         u64,
	cold_range_reqs:       u64,
	cold_range_bytes:      u64,
	next_seg_id:           u64,
	scratch:               storage.Scan_Scratch,
	allocator:             mem.Allocator,
}

@(private)
join_path :: proc(dir, name: string, allocator := context.allocator) -> string {
	return fmt.aprintf("%s/%s", dir, name, allocator = allocator)
}

@(private)
basename :: proc(path: string) -> string {
	for i := len(path) - 1; i >= 0; i -= 1 {
		if path[i] == '/' {
			return path[i+1:]
		}
	}
	return path
}

// parse_seg_filename parses "seg_<id>_L<level>_<min>_<max>.kseg".
@(private)
parse_seg_filename :: proc(name: string) -> (id: u64, level: u8, ok: bool) {
	if !strings.has_prefix(name, "seg_") || !strings.has_suffix(name, ".kseg") {
		return 0, 0, false
	}
	// Strip "seg_" prefix and ".kseg" suffix.
	body := name[4 : len(name)-5]
	u1 := strings.index_byte(body, '_')
	if u1 <= 0 {
		return 0, 0, false
	}
	id_str := body[:u1]
	parsed_id, id_ok := strconv.parse_u64(id_str)
	if !id_ok {
		return 0, 0, false
	}

	rest := body[u1+1:]
	if len(rest) < 2 || rest[0] != 'L' {
		return 0, 0, false
	}
	lvl_char := rest[1]
	if lvl_char < '0' || lvl_char > '9' {
		return 0, 0, false
	}
	return parsed_id, u8(lvl_char - '0'), true
}

@(private)
write_manifest_v2 :: proc(s: ^Shard, segs: []Mapped_Segment, cold_segs: []Cold_Segment, next_seg_id: u64) -> bool {
	b := strings.builder_make(0, 128 + (len(segs)+len(cold_segs))*80, s.allocator)
	defer strings.builder_destroy(&b)
	hdr := MANIFEST_HEADER
	if len(cold_segs) > 0 {
		hdr = MANIFEST_HEADER_V2
	}
	fmt.sbprintf(&b, "%s\nnext_seg_id %d\n", hdr, next_seg_id)
	for seg in segs {
		fmt.sbprintf(&b, "seg %d %d %s\n", seg.id, seg.level, basename(seg.path))
	}
	for cs in cold_segs {
		fmt.sbprintf(&b, "cold %d %d %s %d %d %d %d\n",
			cs.id, cs.level, cs.name, cs.file_size, cs.min_ts_ns, cs.max_ts_ns, cs.row_count)
	}
	mpath := join_path(s.dir, MANIFEST_FILE, s.allocator)
	defer delete(mpath, s.allocator)
	return write_file_atomic(mpath, transmute([]u8)strings.to_string(b), s.opts.sync_mode != .None, s.allocator)
}

@(private)
write_manifest :: proc(s: ^Shard, segs: []Mapped_Segment, next_seg_id: u64) -> bool {
	return write_manifest_v2(s, segs, s.cold_segments[:], next_seg_id)
}

@(private)
Manifest_Entry :: struct {
	id:        u64,
	level:     u8,
	name:      string,
	is_cold:   bool,
	file_size: u64,
	min_ts_ns: i64,
	max_ts_ns: i64,
	row_count: u64,
}

@(private)
load_manifest :: proc(dir: string, allocator := context.allocator) -> (entries: [dynamic]Manifest_Entry, next_seg_id: u64, exists: bool, ok: bool) {
	mpath := join_path(dir, MANIFEST_FILE, allocator)
	defer delete(mpath, allocator)
	if !os.exists(mpath) {
		return nil, 1, false, true
	}
	raw, err := os.read_entire_file(mpath, allocator)
	if err != nil {
		return nil, 0, true, false
	}
	defer delete(raw, allocator)

	text := string(raw)
	lines := strings.split_lines(text, allocator)
	defer delete(lines, allocator)
	if len(lines) == 0 {
		return nil, 0, true, false
	}
	hdr_line := strings.trim_space(lines[0])
	if hdr_line != MANIFEST_HEADER && hdr_line != MANIFEST_HEADER_V2 {
		return nil, 0, true, false
	}

	next_seg_id = 1
	entries = make([dynamic]Manifest_Entry, 0, len(lines), allocator)
	for raw_line in lines[1:] {
		line := strings.trim_space(raw_line)
		if len(line) == 0 {
			continue
		}
		if strings.has_prefix(line, "next_seg_id ") {
			v, vok := strconv.parse_u64(strings.trim_space(line[len("next_seg_id "):]))
			if !vok || v == 0 {
				for e in entries { delete(e.name, allocator) }
				delete(entries)
				return nil, 0, true, false
			}
			next_seg_id = v
		} else if strings.has_prefix(line, "seg ") {
			fields := strings.fields(line, allocator)
			defer delete(fields, allocator)
			if len(fields) != 4 {
				for e in entries { delete(e.name, allocator) }
				delete(entries)
				return nil, 0, true, false
			}
			id, id_ok := strconv.parse_u64(fields[1])
			lvl, lvl_ok := strconv.parse_u64(fields[2])
			if !id_ok || !lvl_ok || lvl > 9 || strings.contains(fields[3], "/") || fields[3] == ".." || fields[3] == "." {
				for e in entries { delete(e.name, allocator) }
				delete(entries)
				return nil, 0, true, false
			}
			append(&entries, Manifest_Entry{id = id, level = u8(lvl), name = strings.clone(fields[3], allocator)})
		} else if strings.has_prefix(line, "cold ") {
			fields := strings.fields(line, allocator)
			defer delete(fields, allocator)
			if len(fields) != 8 {
				for e in entries { delete(e.name, allocator) }
				delete(entries)
				return nil, 0, true, false
			}
			id, id_ok := strconv.parse_u64(fields[1])
			lvl, lvl_ok := strconv.parse_u64(fields[2])
			fsz, fsz_ok := strconv.parse_u64(fields[4])
			min_ts, min_ok := strconv.parse_i64(fields[5])
			max_ts, max_ok := strconv.parse_i64(fields[6])
			rc, rc_ok := strconv.parse_u64(fields[7])
			if !id_ok || !lvl_ok || lvl > 9 || !fsz_ok || !min_ok || !max_ok || !rc_ok ||
			   strings.contains(fields[3], "/") || fields[3] == ".." || fields[3] == "." {
				for e in entries { delete(e.name, allocator) }
				delete(entries)
				return nil, 0, true, false
			}
			append(&entries, Manifest_Entry{
				id        = id,
				level     = u8(lvl),
				name      = strings.clone(fields[3], allocator),
				is_cold   = true,
				file_size = fsz,
				min_ts_ns = min_ts,
				max_ts_ns = max_ts,
				row_count = rc,
			})
		} else {
			for e in entries { delete(e.name, allocator) }
			delete(entries)
			return nil, 0, true, false
		}
	}
	return entries, next_seg_id, true, true
}

@(private)
sort_segments :: proc(segs: []Mapped_Segment) {
	slice.sort_by_cmp(segs, proc(a, b: Mapped_Segment) -> slice.Ordering {
		if a.reader.header.min_ts_ns < b.reader.header.min_ts_ns {
			return .Less
		}
		if a.reader.header.min_ts_ns > b.reader.header.min_ts_ns {
			return .Greater
		}
		if a.id < b.id {
			return .Less
		}
		if a.id > b.id {
			return .Greater
		}
		return .Equal
	})
}

@(private)
Wal_Replay_Ctx :: struct {
	sh:              ^Shard,
	flushed_any_seg: bool,
}

@(private)
wal_replay_row_cb :: proc(user_ctx: rawptr, env: batch.Event_Envelope, payload: []u8) -> bool {
	ctx := (^Wal_Replay_Ctx)(user_ctx)
	s := ctx.sh
	if s.memtable.count >= s.opts.memtable_max_rows ||
	   (s.memtable.count > 0 && len(s.memtable.payload_arena)+len(payload) > s.opts.memtable_max_payload_bytes) {
		if !shard_flush_memtable_only(s) {
			return false
		}
		ctx.flushed_any_seg = true
	}
	return batch.batch_append(&s.memtable, env, payload)
}

// shard_open opens or initializes a durable Kiba shard directory, mmaps active .kseg files
// from MANIFEST (removing orphaned .tmp/.kseg files from prior crashes), and replays wal.kwal.
shard_open :: proc(
	dir: string,
	opts := Shard_Options{},
	allocator := context.allocator,
) -> (
	s: Shard,
	info: Shard_Open_Info,
	ok: bool,
) {
	cfg := opts
	if cfg.memtable_max_rows == 0 {
		cfg.memtable_max_rows = 65_536
	}
	if cfg.memtable_max_payload_bytes == 0 {
		cfg.memtable_max_payload_bytes = 16 * 1024 * 1024
	}
	if cfg.write_opts.granule_rows == 0 {
		cfg.write_opts = storage.write_options_default()
	} else if cfg.write_opts.granule_rows > storage.DEFAULT_GRANULE_ROWS {
		cfg.write_opts.granule_rows = storage.DEFAULT_GRANULE_ROWS
	}
	if cfg.cold_cache_bytes == 0 {
		cfg.cold_cache_bytes = DEFAULT_COLD_CACHE_BYTES
	}

	if !os.exists(dir) {
		if err := os.make_directory_all(dir); err != nil {
			return {}, {}, false
		}
	}

	dir_copy := make([]u8, len(dir), allocator)
	copy(dir_copy, dir)
	if len(cfg.cold_url) > 0 {
		cfg.cold_url = strings.clone(cfg.cold_url, allocator)
	}
	if len(cfg.cold_prefix) > 0 {
		cfg.cold_prefix = strings.clone(cfg.cold_prefix, allocator)
	}

	s = Shard {
		dir           = string(dir_copy),
		opts          = cfg,
		memtable      = batch.batch_init(cfg.memtable_max_rows, min(cfg.memtable_max_payload_bytes, 1024 * 1024), allocator),
		segments      = make([dynamic]Mapped_Segment, 0, 16, allocator),
		cold_segments = make([dynamic]Cold_Segment, 0, 8, allocator),
		next_seg_id   = 1,
		scratch       = storage.scan_scratch_init(int(storage.DEFAULT_GRANULE_ROWS), allocator),
		allocator     = allocator,
	}

	// Load MANIFEST if present for atomic crash recovery without orphan duplication.
	manifest_entries, man_next_id, has_manifest, man_ok := load_manifest(dir, allocator)
	defer {
		if manifest_entries != nil {
			for e in manifest_entries {
				delete(e.name, allocator)
			}
			delete(manifest_entries)
		}
	}
	if has_manifest && !man_ok {
		shard_close(&s)
		return {}, {}, false
	}

	// Scan directory to clean orphaned *.tmp files and either reconcile MANIFEST or discover legacy *.kseg files.
	entries, rerr := os.read_all_directory_by_path(dir, allocator)
	if rerr != nil {
		shard_close(&s)
		return {}, {}, false
	}
	defer os.file_info_slice_delete(entries, allocator)

	live_set := make(map[string]bool, len(manifest_entries), allocator)
	defer delete(live_set)
	if has_manifest {
		for e in manifest_entries {
			if !e.is_cold {
				live_set[e.name] = true
			}
		}
		meta_dir := join_path(dir, "cold_meta", allocator)
		cache_dir := join_path(dir, "cold_cache", allocator)
		defer delete(meta_dir, allocator)
		defer delete(cache_dir, allocator)

		max_id := man_next_id - 1
		for e in manifest_entries {
			if e.is_cold {
				meta_name := fmt.aprintf("%s.kmeta", e.name, allocator = allocator)
				meta_path := join_path(meta_dir, meta_name, allocator)
				delete(meta_name, allocator)
				cache_name := fmt.aprintf("%s.kcache", e.name, allocator = allocator)
				cache_path := join_path(cache_dir, cache_name, allocator)
				delete(cache_name, allocator)
				append(&s.cold_segments, Cold_Segment{
					id         = e.id,
					level      = e.level,
					name       = strings.clone(e.name, allocator),
					file_size  = e.file_size,
					min_ts_ns  = e.min_ts_ns,
					max_ts_ns  = e.max_ts_ns,
					row_count  = e.row_count,
					meta_path  = meta_path,
					cache_path = cache_path,
					fd         = -1,
					hydrated   = make([dynamic]storage.Byte_Range, 0, 8, allocator),
					allocator  = allocator,
				})
				if e.id > max_id {
					max_id = e.id
				}
				info.cold_loaded += 1
				continue
			}
			seg_path := join_path(dir, e.name, allocator)
			seg, sok := mapped_segment_open(seg_path, e.id, e.level, cfg.verify_on_open, allocator)
			delete(seg_path, allocator)
			if !sok {
				shard_close(&s)
				return {}, {}, false
			}
			append(&s.segments, seg)
			if e.id > max_id {
				max_id = e.id
			}
			info.segments_loaded += 1
		}
		s.next_seg_id = max_id + 1
	}

	max_id: u64 = 0
	for fi in entries {
		if fi.type == .Directory {
			continue
		}
		if strings.has_suffix(fi.name, ".tmp") {
			tmp_path := join_path(dir, fi.name, allocator)
			_ = os.remove(tmp_path)
			delete(tmp_path, allocator)
			continue
		}
		id, level, is_seg := parse_seg_filename(fi.name)
		if !is_seg {
			continue
		}
		if has_manifest {
			if !live_set[fi.name] {
				orphan_path := join_path(dir, fi.name, allocator)
				_ = os.remove(orphan_path)
				delete(orphan_path, allocator)
			}
			continue
		}
		seg_path := join_path(dir, fi.name, allocator)
		seg, sok := mapped_segment_open(seg_path, id, level, cfg.verify_on_open, allocator)
		delete(seg_path, allocator)
		if !sok {
			shard_close(&s)
			return {}, {}, false
		}
		append(&s.segments, seg)
		if id > max_id {
			max_id = id
		}
		info.segments_loaded += 1
	}

	if !has_manifest {
		s.next_seg_id = max_id + 1
		if !write_manifest(&s, s.segments[:], s.next_seg_id) {
			shard_close(&s)
			return {}, {}, false
		}
	}
	if len(s.segments) > 1 {
		sort_segments(s.segments[:])
	}

	// Open and replay WAL into active memtable.
	wal_path := join_path(dir, "wal.kwal", allocator)
	defer delete(wal_path, allocator)

	wal, wok := wal_open(wal_path, cfg.sync_mode, allocator)
	if !wok {
		shard_close(&s)
		return {}, {}, false
	}
	s.wal = wal

	rctx := Wal_Replay_Ctx{sh = &s}
	replay_stats, rep_ok := wal_replay(&s.wal, &rctx, wal_replay_row_cb, allocator)
	if !rep_ok {
		shard_close(&s)
		return {}, {}, false
	}
	if rctx.flushed_any_seg {
		// Commit any intermediate replay L0 segments to MANIFEST; flush remaining memtable and reset WAL so restart cannot duplicate.
		if s.memtable.count > 0 {
			if !shard_flush_memtable_only(&s) {
				shard_close(&s)
				return {}, {}, false
			}
		}
		if !write_manifest(&s, s.segments[:], s.next_seg_id) || !wal_reset(&s.wal) {
			shard_close(&s)
			return {}, {}, false
		}
	}
	info.wal_replay = replay_stats

	return s, info, true
}

shard_close :: proc(s: ^Shard) {
	wal_close(&s.wal)
	for &seg in s.segments {
		mapped_segment_close(&seg)
	}
	delete(s.segments)
	for &cs in s.cold_segments {
		cold_segment_destroy(&cs)
	}
	delete(s.cold_segments)
	if len(s.opts.cold_url) > 0 {
		delete(s.opts.cold_url, s.allocator)
	}
	if len(s.opts.cold_prefix) > 0 {
		delete(s.opts.cold_prefix, s.allocator)
	}
	batch.batch_destroy(&s.memtable, s.allocator)
	storage.scan_scratch_destroy(&s.scratch, s.allocator)
	if len(s.dir) > 0 {
		delete(s.dir, s.allocator)
	}
	s^ = {}
}

// shard_flush_memtable_only flushes the memtable to an immutable L0 .kseg file without resetting WAL
// (used internally during WAL replay when replayed rows exceed memtable capacity).
@(private)
shard_flush_memtable_only :: proc(s: ^Shard) -> bool {
	if s.memtable.count == 0 {
		return true
	}

	raw, _ := storage.segment_encode_batch(&s.memtable, s.opts.write_opts, s.allocator)
	defer delete(raw)

	hdr := (^storage.Segment_Header)(raw_data(raw))^
	seg_id := s.next_seg_id
	s.next_seg_id += 1

	filename := fmt.aprintf(
		"seg_%08d_L0_%d_%d.kseg",
		seg_id,
		hdr.min_ts_ns,
		hdr.max_ts_ns,
		allocator = s.allocator,
	)
	defer delete(filename, s.allocator)

	full_path := join_path(s.dir, filename, s.allocator)
	defer delete(full_path, s.allocator)

	if !write_file_atomic(full_path, raw[:], s.opts.sync_mode != .None, s.allocator) {
		return false
	}

	seg, ok := mapped_segment_open(full_path, seg_id, 0, false, s.allocator)
	if !ok {
		_ = os.remove(full_path)
		return false
	}

	append(&s.segments, seg)
	sort_segments(s.segments[:])
	batch.batch_reset(&s.memtable)
	return true
}

// shard_flush persists the active memtable as an immutable L0 .kseg segment, commits MANIFEST, and resets WAL.
shard_flush :: proc(s: ^Shard) -> bool {
	if s.memtable.count == 0 {
		return true
	}
	if !shard_flush_memtable_only(s) {
		return false
	}
	if !write_manifest(s, s.segments[:], s.next_seg_id) {
		return false
	}
	if !wal_reset(&s.wal) {
		return false
	}

	if s.opts.auto_compact_l0_threshold >= 2 {
		l0_n := 0
		for seg in s.segments {
			if seg.level == 0 {
				l0_n += 1
			}
		}
		if l0_n >= s.opts.auto_compact_l0_threshold {
			_, _ = shard_compact_l0(s)
		}
	}

	return true
}

// shard_append writes a single event durably to the WAL + hot memtable, auto-flushing if full.
shard_append :: proc(s: ^Shard, env: batch.Event_Envelope, payload: []u8) -> bool {
	if s.memtable.count >= s.opts.memtable_max_rows ||
	   (s.memtable.count > 0 && len(s.memtable.payload_arena)+len(payload) > s.opts.memtable_max_payload_bytes) {
		if !shard_flush(s) {
			return false
		}
	}
	if !wal_append_row(&s.wal, env, payload) {
		return false
	}
	return batch.batch_append(&s.memtable, env, payload)
}

// shard_append_batch ingests an entire Event_Batch in a single checksummed WAL frame + memtable copy,
// auto-flushing to .kseg segments whenever memtable thresholds are crossed.
shard_append_batch :: proc(s: ^Shard, src: ^batch.Event_Batch) -> bool {
	n := int(src.count)
	if n == 0 {
		return true
	}

	// Fast path: whole batch fits cleanly in the current memtable.
	if int(s.memtable.count)+n <= int(s.opts.memtable_max_rows) &&
	   (s.memtable.count == 0 || len(s.memtable.payload_arena)+len(src.payload_arena) <= s.opts.memtable_max_payload_bytes) {
		if !wal_append_batch(&s.wal, src) {
			return false
		}
		for i := 0; i < n; i += 1 {
			env := batch.Event_Envelope {
				timestamp_ns = src.timestamps_ns[i],
				shard_key    = src.shard_keys[i],
				kind         = src.kinds[i],
				severity     = src.severities[i],
				trace_id     = src.trace_ids[i],
				span_id      = src.span_ids[i],
			}
			if !batch.batch_append(&s.memtable, env, batch.batch_payload(src, u32(i))) {
				return false
			}
		}
		return true
	}

	// Otherwise flush existing hot data and stream rows in memtable-sized chunks.
	if s.memtable.count > 0 {
		if !shard_flush(s) {
			return false
		}
	}

	chunk_cap := int(s.opts.memtable_max_rows)
	pos := 0
	for pos < n {
		end := min(n, pos + chunk_cap)
		// Fill memtable for [pos, end), respecting payload byte limit too.
		for pos < end {
			payload := batch.batch_payload(src, u32(pos))
			if s.memtable.count > 0 &&
			   len(s.memtable.payload_arena)+len(payload) > s.opts.memtable_max_payload_bytes {
				break
			}
			env := batch.Event_Envelope {
				timestamp_ns = src.timestamps_ns[pos],
				shard_key    = src.shard_keys[pos],
				kind         = src.kinds[pos],
				severity     = src.severities[pos],
				trace_id     = src.trace_ids[pos],
				span_id      = src.span_ids[pos],
			}
			if !batch.batch_append(&s.memtable, env, payload) {
				batch.batch_reset(&s.memtable)
				return false
			}
			pos += 1
		}

		if !wal_append_batch(&s.wal, &s.memtable) {
			batch.batch_reset(&s.memtable)
			return false
		}

		if pos < n || s.memtable.count >= s.opts.memtable_max_rows ||
		   len(s.memtable.payload_arena) >= s.opts.memtable_max_payload_bytes {
			if !shard_flush(s) {
				return false
			}
		}
	}

	return true
}

// shard_compact_l0 merges all L0 segments into a single globally sorted, freshly shredded L1 .kseg segment,
// commits MANIFEST atomically, swaps it in, and only then unmaps + deletes the superseded L0 segment files.
shard_compact_l0 :: proc(s: ^Shard) -> (compacted_count: int, ok: bool) {
	total_rows: u64 = 0
	total_bytes: u64 = 0
	l0_indices := make([dynamic]int, 0, len(s.segments), s.allocator)
	defer delete(l0_indices)

	for seg, idx in s.segments {
		if seg.level == 0 {
			append(&l0_indices, idx)
			total_rows += seg.reader.header.row_count
			total_bytes += u64(len(seg.mapped))
		}
	}

	if len(l0_indices) < 2 {
		return 0, true
	}
	if total_rows > u64(max(u32)) {
		return 0, false
	}

	merged := batch.batch_init(u32(total_rows), max(64 * 1024, int(min(total_bytes, u64(1 << 30)))), s.allocator)
	defer batch.batch_destroy(&merged, s.allocator)

	scratch := storage.scan_scratch_init(int(storage.DEFAULT_GRANULE_ROWS), s.allocator)
	defer storage.scan_scratch_destroy(&scratch, s.allocator)

	for idx in l0_indices {
		seg := &s.segments[idx]
		if !storage.segment_reconstruct_into_batch(&seg.reader, &merged, &scratch, s.allocator) {
			return 0, false
		}
	}

	raw, _ := storage.segment_encode_batch(&merged, s.opts.write_opts, s.allocator)
	defer delete(raw)

	hdr := (^storage.Segment_Header)(raw_data(raw))^
	seg_id := s.next_seg_id
	s.next_seg_id += 1

	filename := fmt.aprintf(
		"seg_%08d_L1_%d_%d.kseg",
		seg_id,
		hdr.min_ts_ns,
		hdr.max_ts_ns,
		allocator = s.allocator,
	)
	defer delete(filename, s.allocator)

	full_path := join_path(s.dir, filename, s.allocator)
	defer delete(full_path, s.allocator)

	if !write_file_atomic(full_path, raw[:], s.opts.sync_mode != .None, s.allocator) {
		return 0, false
	}

	new_seg, mop_ok := mapped_segment_open(full_path, seg_id, 1, false, s.allocator)
	if !mop_ok {
		_ = os.remove(full_path)
		return 0, false
	}

	// Build updated segment slice and commit MANIFEST before unlinking old L0 files.
	new_list := make([dynamic]Mapped_Segment, 0, len(s.segments) - len(l0_indices) + 1, s.allocator)
	obsolete := make([dynamic]Mapped_Segment, 0, len(l0_indices), s.allocator)
	defer delete(obsolete)

	for seg in s.segments {
		if seg.level == 0 {
			append(&obsolete, seg)
		} else {
			append(&new_list, seg)
		}
	}
	append(&new_list, new_seg)
	sort_segments(new_list[:])

	if !write_manifest(s, new_list[:], s.next_seg_id) {
		mapped_segment_close(&new_seg)
		_ = os.remove(full_path)
		delete(new_list)
		return 0, false
	}

	for &old in obsolete {
		old_path := strings.clone(old.path, s.allocator)
		mapped_segment_close(&old)
		_ = os.remove(old_path)
		delete(old_path, s.allocator)
	}
	delete(s.segments)
	s.segments = new_list

	return len(l0_indices), true
}

// shard_drop_before performs O(1) TTL/retention drops by committing MANIFEST without expired
// segments (max_ts_ns < cutoff_ts_ns) and then unmapping + deleting them.
shard_drop_before :: proc(s: ^Shard, cutoff_ts_ns: i64) -> (dropped_segments: u32, freed_bytes: u64) {
	kept := make([dynamic]Mapped_Segment, 0, len(s.segments), s.allocator)
	dropped := make([dynamic]Mapped_Segment, 0, 8, s.allocator)
	defer delete(dropped)

	for seg in s.segments {
		if seg.reader.header.max_ts_ns < cutoff_ts_ns {
			append(&dropped, seg)
			dropped_segments += 1
			freed_bytes += u64(len(seg.mapped))
		} else {
			append(&kept, seg)
		}
	}
	if dropped_segments == 0 {
		delete(kept)
		return 0, 0
	}
	if !write_manifest(s, kept[:], s.next_seg_id) {
		delete(kept)
		return 0, 0
	}
	for &old in dropped {
		old_path := strings.clone(old.path, s.allocator)
		mapped_segment_close(&old)
		_ = os.remove(old_path)
		delete(old_path, s.allocator)
	}
	delete(s.segments)
	s.segments = kept
	return dropped_segments, freed_bytes
}

shard_stats :: proc(s: ^Shard) -> Shard_Stats {
	st := Shard_Stats {
		memtable_rows = u64(s.memtable.count),
		segment_count = u32(len(s.segments) + len(s.cold_segments)),
		cold_count    = u32(len(s.cold_segments)),
		min_ts_ns     = max(i64),
		max_ts_ns     = min(i64),
	}

	if s.memtable.count > 0 {
		st.min_ts_ns = min(st.min_ts_ns, s.memtable.min_ts_ns)
		st.max_ts_ns = max(st.max_ts_ns, s.memtable.max_ts_ns)
	}

	for seg in s.segments {
		if seg.level == 0 {
			st.l0_count += 1
		} else {
			st.l1_count += 1
		}
		st.total_segment_rows += seg.reader.header.row_count
		st.total_segment_bytes += u64(len(seg.mapped))
		if seg.reader.header.row_count > 0 {
			st.min_ts_ns = min(st.min_ts_ns, seg.reader.header.min_ts_ns)
			st.max_ts_ns = max(st.max_ts_ns, seg.reader.header.max_ts_ns)
		}
	}

	for cs in s.cold_segments {
		st.total_segment_rows += cs.row_count
		st.total_segment_bytes += cs.file_size
		if cs.row_count > 0 {
			st.min_ts_ns = min(st.min_ts_ns, cs.min_ts_ns)
			st.max_ts_ns = max(st.max_ts_ns, cs.max_ts_ns)
		}
	}

	if st.memtable_rows == 0 && st.total_segment_rows == 0 {
		st.min_ts_ns = 0
		st.max_ts_ns = 0
	}
	return st
}

// shard_vbucket_counts counts rows per virtual bucket [0..64) across all segments + hot memtable.
shard_vbucket_counts :: proc(s: ^Shard) -> (counts: [storage.NUM_VBUCKETS]u64) {
	for seg in s.segments {
		for sk in seg.reader.shard_keys {
			counts[storage.vbucket_of(sk)] += 1
		}
	}
	for i := 0; i < int(s.memtable.count); i += 1 {
		counts[storage.vbucket_of(s.memtable.shard_keys[i])] += 1
	}
	return counts
}

@(private)
row_envelope_hash :: #force_inline proc(ts: i64, sk: u64, kind: u8, sev: u8, tid: [16]u8, sid: [8]u8) -> u64 {
	buf: [42]u8
	intrinsics.unaligned_store((^i64le)(&buf[0]), i64le(ts))
	intrinsics.unaligned_store((^u64le)(&buf[8]), u64le(sk))
	buf[16] = kind
	buf[17] = sev
	tid_l := tid
	sid_l := sid
	copy(buf[18:34], tid_l[:])
	copy(buf[34:42], sid_l[:])
	return storage.hash64_bytes(buf[:])
}

// shard_vbucket_digests computes order-independent anti-entropy summaries per virtual bucket
// across all immutable .kseg segments and the hot memtable using per-call scratch memory.
shard_vbucket_digests :: proc(s: ^Shard, allocator := context.allocator) -> (digests: [storage.NUM_VBUCKETS]Vbucket_Digest) {
	scratch := storage.scan_scratch_init(int(storage.DEFAULT_GRANULE_ROWS), allocator)
	defer storage.scan_scratch_destroy(&scratch, allocator)

	for &seg in s.segments {
		r := &seg.reader
		for g := 0; g < len(r.granules); g += 1 {
			gm := r.granules[g]
			r0 := int(gm.row_offset)
			rc := int(gm.row_count)
			ts_slice, ts_ok := storage.segment_decode_ts_granule(r, g, &scratch)
			if !ts_ok {
				continue
			}
			for li := 0; li < rc; li += 1 {
				abs := r0 + li
				sk := r.shard_keys[abs]
				vb := storage.vbucket_of(sk)
				ts := ts_slice[li]
				h := row_envelope_hash(ts, sk, r.kinds[abs], r.severities[abs], r.trace_ids[abs], r.span_ids[abs])
				d := &digests[vb]
				d.row_count = u64le(u64(d.row_count) + 1)
				if u64(d.row_count) == 1 || ts > i64(d.max_ts_ns) {
					d.max_ts_ns = i64le(ts)
				}
				d.xor_digest = u64le(u64(d.xor_digest) ~ h)
			}
		}
	}

	for i := 0; i < int(s.memtable.count); i += 1 {
		sk := s.memtable.shard_keys[i]
		vb := storage.vbucket_of(sk)
		ts := s.memtable.timestamps_ns[i]
		h := row_envelope_hash(ts, sk, u8(s.memtable.kinds[i]), s.memtable.severities[i], s.memtable.trace_ids[i], s.memtable.span_ids[i])
		d := &digests[vb]
		d.row_count = u64le(u64(d.row_count) + 1)
		if u64(d.row_count) == 1 || ts > i64(d.max_ts_ns) {
			d.max_ts_ns = i64le(ts)
		}
		d.xor_digest = u64le(u64(d.xor_digest) ~ h)
	}
	return digests
}

// shard_export_vbuckets reconstructs every row belonging to vbucket_mask across all mmap'd segments
// and hot memtable into dst using per-call scratch memory (thread-safe under shared RWLock).
shard_export_vbuckets :: proc(s: ^Shard, vbucket_mask: u64, dst: ^batch.Event_Batch, allocator := context.allocator) -> bool {
	if vbucket_mask == 0 {
		return true
	}
	scratch := storage.scan_scratch_init(int(storage.DEFAULT_GRANULE_ROWS), allocator)
	defer storage.scan_scratch_destroy(&scratch, allocator)

	for &seg in s.segments {
		if !storage.segment_reconstruct_into_batch(&seg.reader, dst, &scratch, allocator, vbucket_mask) {
			return false
		}
	}
	for i := 0; i < int(s.memtable.count); i += 1 {
		if (vbucket_mask & (u64(1) << storage.vbucket_of(s.memtable.shard_keys[i]))) == 0 {
			continue
		}
		env := batch.Event_Envelope {
			timestamp_ns = s.memtable.timestamps_ns[i],
			shard_key    = s.memtable.shard_keys[i],
			kind         = s.memtable.kinds[i],
			severity     = s.memtable.severities[i],
			trace_id     = s.memtable.trace_ids[i],
			span_id      = s.memtable.span_ids[i],
		}
		if !batch.batch_append(dst, env, batch.batch_payload(&s.memtable, u32(i))) {
			return false
		}
	}
	return true
}

@(private)
emit_wire_row :: proc(out_buf: ^[dynamic]u8, env: batch.Event_Envelope, payload: []u8) {
	rh := Wal_Row_Header {
		timestamp_ns = i64le(env.timestamp_ns),
		shard_key    = u64le(env.shard_key),
		kind         = u8(env.kind),
		severity     = env.severity,
		payload_len  = u32le(len(payload)),
		trace_id     = env.trace_id,
		span_id      = env.span_id,
	}
	old_len := len(out_buf)
	resize(out_buf, old_len + size_of(Wal_Row_Header) + len(payload))
	mem.copy(&out_buf[old_len], &rh, size_of(Wal_Row_Header))
	if len(payload) > 0 {
		mem.copy(&out_buf[old_len + size_of(Wal_Row_Header)], raw_data(payload), len(payload))
	}
}

@(private)
export_granule_wire :: proc(
	r: ^storage.Segment_Reader,
	g: int,
	vbucket_mask: u64,
	filter_all: bool,
	skip_rows: u64,
	max_bytes: int,
	max_rows: u32,
	matched_seen: ^u64,
	emitted: ^u32,
	out_buf: ^[dynamic]u8,
	scratch: ^storage.Scan_Scratch,
	pb: ^batch.Payload_Builder,
	allocator: mem.Allocator,
) -> (
	has_more: bool,
	ok: bool,
) {
	gm := r.granules[g]
	r0 := int(gm.row_offset)
	rc := int(gm.row_count)
	pc := len(r.col_descs)
	gran_rows := int(r.header.granule_rows)

	ts_slice, ts_ok := storage.segment_decode_ts_granule(r, g, scratch)
	if !ts_ok {
		return false, false
	}

	sp_view, sp_ok := storage.segment_decode_sparse_granule(r, g, &scratch.sparse_buf)
	if !sp_ok {
		return false, false
	}

	Col_Cache :: struct {
		name:         string,
		attr_type:    batch.Attr_Type,
		presence:     []u64,
		f64_slice:    []f64,
		f64_gran:     []f64,
		bool_bits:    []u64,
		dict_offsets: []u32,
		dict_bytes:   []u8,
		dict_buf:     [dynamic]u8,
		i64_gran:     []i64,
		str_gran:     []u32,
	}
	caches := make([]Col_Cache, pc, allocator)
	defer {
		for &c in caches {
			delete(c.i64_gran, allocator)
			delete(c.f64_gran, allocator)
			delete(c.str_gran, allocator)
			delete(c.dict_buf)
		}
		delete(caches, allocator)
	}
	has_lz4_f64 := storage.segment_has_lz4_f64(r)
	for ci := 0; ci < pc; ci += 1 {
		desc := r.col_descs[ci]
		c := &caches[ci]
		c.name = storage.segment_col_name(r, ci)
		c.attr_type = batch.Attr_Type(desc.attr_type)
		pres, pok := storage.segment_col_presence(r, ci)
		if !pok {
			return false, false
		}
		c.presence = pres
		switch c.attr_type {
		case .Int64:
			c.i64_gran = make([]i64, gran_rows, allocator)
			if _, dok := storage.segment_decode_i64_granule(r, ci, g, scratch); !dok {
				return false, false
			}
			copy(c.i64_gran[:rc], scratch.i64_buf[:rc])
		case .Float64:
			if has_lz4_f64 {
				c.f64_gran = make([]f64, gran_rows, allocator)
			}
			vals, vok := storage.segment_decode_f64_granule_into(r, ci, g, c.f64_gran, &scratch.tmp_bytes)
			if !vok {
				return false, false
			}
			c.f64_slice = vals
		case .Bool:
			bits, bok := storage.segment_col_bool_bits(r, ci)
			if !bok {
				return false, false
			}
			c.bool_bits = bits
		case .String:
			c.dict_buf = make([dynamic]u8, 0, 0, allocator)
			offs, dbytes, dok := storage.segment_col_str_dict_decode(r, ci, &c.dict_buf)
			if !dok {
				return false, false
			}
			c.dict_offsets = offs
			c.dict_bytes = dbytes
			c.str_gran = make([]u32, gran_rows, allocator)
			if _, sdk := storage.segment_decode_str_ids_granule(r, ci, g, scratch); !sdk {
				return false, false
			}
			copy(c.str_gran[:rc], scratch.dict_ids_buf[:rc])
		case .Null:
		}
	}

	for li := 0; li < rc; li += 1 {
		abs := r0 + li
		sk := r.shard_keys[abs]
		if filter_all && (vbucket_mask & (u64(1) << storage.vbucket_of(sk))) == 0 {
			continue
		}
		if matched_seen^ < skip_rows {
			matched_seen^ += 1
			continue
		}
		matched_seen^ += 1

		batch.payload_builder_reset(pb)
		for ci := 0; ci < pc; ci += 1 {
			c := &caches[ci]
			if !storage.bitset_get(c.presence, abs) {
				continue
			}
			switch c.attr_type {
			case .Int64:
				batch.payload_put_i64(pb, c.name, c.i64_gran[li])
			case .Float64:
				batch.payload_put_f64(pb, c.name, c.f64_slice[li])
			case .Bool:
				batch.payload_put_bool(pb, c.name, storage.bitset_get(c.bool_bits, abs))
			case .String:
				batch.payload_put_str(pb, c.name, storage.segment_col_str_dict_value(c.dict_offsets, c.dict_bytes, c.str_gran[li]))
			case .Null:
			}
		}
		sp := storage.sparse_granule_row(sp_view, li)
		if len(sp) > 0 {
			it := batch.payload_iter_init(sp)
			for f in batch.payload_iter_next(&it) {
				batch.payload_put_value(pb, f.key, f.value)
			}
		}
		payload := batch.payload_builder_bytes(pb)
		row_wire_len := size_of(Wal_Row_Header) + len(payload)
		if emitted^ > 0 && (emitted^ >= max_rows || len(out_buf)+row_wire_len > max_bytes) {
			return true, true
		}
		env := batch.Event_Envelope {
			timestamp_ns = ts_slice[li],
			shard_key    = sk,
			kind         = batch.Event_Kind(r.kinds[abs]),
			severity     = r.severities[abs],
			trace_id     = r.trace_ids[abs],
			span_id      = r.span_ids[abs],
		}
		emit_wire_row(out_buf, env, payload)
		emitted^ += 1
	}
	return false, true
}

// shard_export_vbuckets_chunk streams matching rows directly into out_buf in INGEST_BATCH wire format
// starting at matching-row offset skip_rows, bounded by max_bytes and max_rows (zero fixed row cap).
// Thread-safe under shared RWLock because it allocates per-call Scan_Scratch.
shard_export_vbuckets_chunk :: proc(
	s: ^Shard,
	vbucket_mask: u64,
	skip_rows: u64,
	max_bytes: int,
	max_rows: u32,
	out_buf: ^[dynamic]u8,
	allocator := context.allocator,
) -> (
	emitted: u32,
	has_more: bool,
	ok: bool,
) {
	clear(out_buf)
	rc_zero: [4]u8
	append(out_buf, ..rc_zero[:])

	if vbucket_mask == 0 || max_rows == 0 || max_bytes < 4 {
		return 0, false, true
	}

	scratch := storage.scan_scratch_init(int(storage.DEFAULT_GRANULE_ROWS), allocator)
	defer storage.scan_scratch_destroy(&scratch, allocator)

	pb := batch.payload_builder_init(256, allocator)
	defer batch.payload_builder_destroy(&pb)

	matched_seen: u64 = 0
	filter_all := vbucket_mask != max(u64)

	for &seg in s.segments {
		r := &seg.reader
		if r.header.row_count == 0 {
			continue
		}

		// Fast skip entire granules when we haven't reached skip_rows yet.
		for g := 0; g < len(r.granules); g += 1 {
			gm := r.granules[g]
			r0 := int(gm.row_offset)
			rc := int(gm.row_count)

			gran_match: u64 = 0
			for li := 0; li < rc; li += 1 {
				if !filter_all || (vbucket_mask & (u64(1) << storage.vbucket_of(r.shard_keys[r0+li]))) != 0 {
					gran_match += 1
				}
			}
			if gran_match == 0 {
				continue
			}
			if matched_seen + gran_match <= skip_rows {
				matched_seen += gran_match
				continue
			}

			more, gok := export_granule_wire(
				r,
				g,
				vbucket_mask,
				filter_all,
				skip_rows,
				max_bytes,
				max_rows,
				&matched_seen,
				&emitted,
				out_buf,
				&scratch,
				&pb,
				allocator,
			)
			if !gok {
				return 0, false, false
			}
			if more {
				intrinsics.unaligned_store((^u32le)(raw_data(out_buf^)), u32le(emitted))
				return emitted, true, true
			}
		}
	}

	// Stream matching rows from the hot memtable.
	for i := 0; i < int(s.memtable.count); i += 1 {
		sk := s.memtable.shard_keys[i]
		if filter_all && (vbucket_mask & (u64(1) << storage.vbucket_of(sk))) == 0 {
			continue
		}
		if matched_seen < skip_rows {
			matched_seen += 1
			continue
		}
		matched_seen += 1

		payload := batch.batch_payload(&s.memtable, u32(i))
		row_wire_len := size_of(Wal_Row_Header) + len(payload)
		if emitted > 0 && (emitted >= max_rows || len(out_buf)+row_wire_len > max_bytes) {
			has_more = true
			break
		}
		env := batch.Event_Envelope {
			timestamp_ns = s.memtable.timestamps_ns[i],
			shard_key    = sk,
			kind         = s.memtable.kinds[i],
			severity     = s.memtable.severities[i],
			trace_id     = s.memtable.trace_ids[i],
			span_id      = s.memtable.span_ids[i],
		}
		emit_wire_row(out_buf, env, payload)
		emitted += 1
	}

	intrinsics.unaligned_store((^u32le)(raw_data(out_buf^)), u32le(emitted))
	return emitted, has_more, true
}

// shard_prune_vbuckets removes all rows NOT in keep_mask using strict two-phase atomic replacement:
// Phase 1 writes and mmaps all replacement segments without modifying s.segments or deleting old files.
// Phase 2 commits MANIFEST atomically and only then closes + unlinks obsolete segment files.
shard_prune_vbuckets :: proc(s: ^Shard, keep_mask: u64) -> (pruned_rows: u64, ok: bool) {
	if s.memtable.count > 0 {
		if !shard_flush(s) {
			return 0, false
		}
	}

	new_list := make([dynamic]Mapped_Segment, 0, len(s.segments), s.allocator)
	created_segs := make([dynamic]Mapped_Segment, 0, len(s.segments), s.allocator)
	obsolete_segs := make([dynamic]Mapped_Segment, 0, len(s.segments), s.allocator)
	defer {
		delete(created_segs)
		delete(obsolete_segs)
	}

	rollback_created :: proc(created: []Mapped_Segment, new_list: ^[dynamic]Mapped_Segment, alloc: mem.Allocator) {
		for seg in created {
			cseg := seg
			cpath := strings.clone(cseg.path, alloc)
			mapped_segment_close(&cseg)
			_ = os.remove(cpath)
			delete(cpath, alloc)
		}
		delete(new_list^)
	}

	scratch := storage.scan_scratch_init(int(storage.DEFAULT_GRANULE_ROWS), s.allocator)
	defer storage.scan_scratch_destroy(&scratch, s.allocator)

	next_id := s.next_seg_id
	for &seg in s.segments {
		keep_n: u64 = 0
		drop_n: u64 = 0
		for sk in seg.reader.shard_keys {
			if (keep_mask & (u64(1) << storage.vbucket_of(sk))) != 0 {
				keep_n += 1
			} else {
				drop_n += 1
			}
		}

		if drop_n == 0 {
			append(&new_list, seg)
			continue
		}

		pruned_rows += drop_n
		append(&obsolete_segs, seg)

		if keep_n == 0 {
			continue
		}
		if keep_n > u64(max(u32)) {
			rollback_created(created_segs[:], &new_list, s.allocator)
			return 0, false
		}

		kept_batch := batch.batch_init(u32(keep_n), max(4096, int(min(u64(len(seg.mapped)), u64(1 << 30)))), s.allocator)
		if !storage.segment_reconstruct_into_batch(&seg.reader, &kept_batch, &scratch, s.allocator, keep_mask) {
			batch.batch_destroy(&kept_batch, s.allocator)
			rollback_created(created_segs[:], &new_list, s.allocator)
			return 0, false
		}

		raw, _ := storage.segment_encode_batch(&kept_batch, s.opts.write_opts, s.allocator)
		batch.batch_destroy(&kept_batch, s.allocator)

		hdr := (^storage.Segment_Header)(raw_data(raw))^
		seg_id := next_id
		next_id += 1
		lvl := seg.level

		filename := fmt.aprintf(
			"seg_%08d_L%d_%d_%d.kseg",
			seg_id,
			lvl,
			hdr.min_ts_ns,
			hdr.max_ts_ns,
			allocator = s.allocator,
		)
		full_path := join_path(s.dir, filename, s.allocator)
		delete(filename, s.allocator)

		wrote := write_file_atomic(full_path, raw[:], s.opts.sync_mode != .None, s.allocator)
		delete(raw)
		if !wrote {
			delete(full_path, s.allocator)
			rollback_created(created_segs[:], &new_list, s.allocator)
			return 0, false
		}

		new_seg, mop_ok := mapped_segment_open(full_path, seg_id, lvl, false, s.allocator)
		if !mop_ok {
			_ = os.remove(full_path)
			delete(full_path, s.allocator)
			rollback_created(created_segs[:], &new_list, s.allocator)
			return 0, false
		}
		delete(full_path, s.allocator)

		append(&created_segs, new_seg)
		append(&new_list, new_seg)
	}

	sort_segments(new_list[:])
	if !write_manifest(s, new_list[:], next_id) {
		rollback_created(created_segs[:], &new_list, s.allocator)
		return 0, false
	}

	for &old in obsolete_segs {
		old_path := strings.clone(old.path, s.allocator)
		mapped_segment_close(&old)
		_ = os.remove(old_path)
		delete(old_path, s.allocator)
	}

	delete(s.segments)
	s.segments = new_list
	s.next_seg_id = next_id
	return pruned_rows, true
}
