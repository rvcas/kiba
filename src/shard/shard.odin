package shard

import "core:fmt"
import "core:mem"
import "core:os"
import "core:slice"
import "core:strconv"
import "core:strings"
import "../batch"
import "../storage"

// Shard_Options configures memtable sizing, durability, compaction, and .kseg encoding.
Shard_Options :: struct {
	memtable_max_rows:         u32,                   // auto-flush threshold (rows)
	memtable_max_payload_bytes: int,                  // auto-flush threshold (payload arena bytes)
	sync_mode:                 Sync_Mode,             // WAL fsync policy
	write_opts:                storage.Write_Options, // .kseg shredding/granule config
	verify_on_open:            bool,                  // verify .kseg checksums on shard startup
	auto_compact_l0_threshold: int,                   // 0 = manual only; >=2 triggers auto L0->L1 compaction
}

shard_options_default :: proc() -> Shard_Options {
	return Shard_Options {
		memtable_max_rows          = 65_536,
		memtable_max_payload_bytes = 16 * 1024 * 1024,
		sync_mode                  = .Flush,
		write_opts                 = storage.write_options_default(),
		verify_on_open             = true,
		auto_compact_l0_threshold  = 0,
	}
}

Shard_Stats :: struct {
	memtable_rows:       u64,
	segment_count:       u32,
	l0_count:            u32,
	l1_count:            u32,
	total_segment_rows:  u64,
	total_segment_bytes: u64,
	min_ts_ns:           i64,
	max_ts_ns:           i64,
}

Shard_Open_Info :: struct {
	segments_loaded: u32,
	wal_replay:      Wal_Replay_Stats,
}

// Shard manages one durable, self-contained Kiba partition on disk:
//   - append-only checksummed WAL (wal.kwal)
//   - active hot SoA memtable (batch.Event_Batch)
//   - zero-copy mmap'd immutable .kseg segments (L0 & L1)
Shard :: struct {
	dir:         string,
	opts:        Shard_Options,
	wal:         Wal,
	memtable:    batch.Event_Batch,
	segments:    [dynamic]Mapped_Segment,
	next_seg_id: u64,
	scratch:     storage.Scan_Scratch,
	allocator:   mem.Allocator,
}

@(private)
join_path :: proc(dir, name: string, allocator := context.allocator) -> string {
	return fmt.aprintf("%s/%s", dir, name, allocator = allocator)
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
wal_replay_row_cb :: proc(user_ctx: rawptr, env: batch.Event_Envelope, payload: []u8) -> bool {
	s := (^Shard)(user_ctx)
	if s.memtable.count >= s.opts.memtable_max_rows ||
	   (s.memtable.count > 0 && len(s.memtable.payload_arena)+len(payload) > s.opts.memtable_max_payload_bytes) {
		if !shard_flush_memtable_only(s) {
			return false
		}
	}
	return batch.batch_append(&s.memtable, env, payload)
}

// shard_open opens or initializes a durable Kiba shard directory, mmaps all existing .kseg files,
// cleans up orphaned .tmp files from prior crashes, and replays wal.kwal into the active memtable.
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
	}

	if !os.exists(dir) {
		if err := os.make_directory_all(dir); err != nil {
			return {}, {}, false
		}
	}

	dir_copy := make([]u8, len(dir), allocator)
	copy(dir_copy, dir)

	s = Shard {
		dir         = string(dir_copy),
		opts        = cfg,
		memtable    = batch.batch_init(cfg.memtable_max_rows, min(cfg.memtable_max_payload_bytes, 1024 * 1024), allocator),
		segments    = make([dynamic]Mapped_Segment, 0, 16, allocator),
		next_seg_id = 1,
		scratch     = storage.scan_scratch_init(int(cfg.write_opts.granule_rows), allocator),
		allocator   = allocator,
	}

	// Scan existing shard directory: clean orphaned *.tmp files and mmap valid *.kseg files.
	entries, rerr := os.read_all_directory_by_path(dir, allocator)
	if rerr != nil {
		shard_close(&s)
		return {}, {}, false
	}
	defer os.file_info_slice_delete(entries, allocator)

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

	s.next_seg_id = max_id + 1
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

	replay_stats, rep_ok := wal_replay(&s.wal, &s, wal_replay_row_cb, allocator)
	if !rep_ok {
		shard_close(&s)
		return {}, {}, false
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
		return false
	}

	append(&s.segments, seg)
	sort_segments(s.segments[:])
	batch.batch_reset(&s.memtable)
	return true
}

// shard_flush persists the active memtable as an immutable L0 .kseg segment, mmaps it, and resets WAL.
shard_flush :: proc(s: ^Shard) -> bool {
	if s.memtable.count == 0 {
		return true
	}
	if !shard_flush_memtable_only(s) {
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
				return false
			}
			pos += 1
		}

		if !wal_append_batch(&s.wal, &s.memtable) {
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
// swaps it atomically into the shard, and unmaps + deletes the superseded L0 segment files.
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

	merged := batch.batch_init(u32(total_rows), max(64 * 1024, int(total_bytes)), s.allocator)
	defer batch.batch_destroy(&merged, s.allocator)

	for idx in l0_indices {
		seg := &s.segments[idx]
		if !storage.segment_reconstruct_into_batch(&seg.reader, &merged, &s.scratch, s.allocator) {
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

	// Build updated segment slice: keep non-L0 segments + add new L1, then unmap & unlink old L0s.
	new_list := make([dynamic]Mapped_Segment, 0, len(s.segments) - len(l0_indices) + 1, s.allocator)
	for &seg in s.segments {
		if seg.level == 0 {
			old_path := make([]u8, len(seg.path), s.allocator)
			copy(old_path, seg.path)
			mapped_segment_close(&seg)
			_ = os.remove(string(old_path))
			delete(old_path, s.allocator)
		} else {
			append(&new_list, seg)
		}
	}
	append(&new_list, new_seg)
	delete(s.segments)
	s.segments = new_list
	sort_segments(s.segments[:])

	return len(l0_indices), true
}

// shard_drop_before performs O(1) TTL/retention drops by unmapping and deleting every segment
// whose inclusive max_ts_ns < cutoff_ts_ns without reading any row data.
shard_drop_before :: proc(s: ^Shard, cutoff_ts_ns: i64) -> (dropped_segments: u32, freed_bytes: u64) {
	kept := make([dynamic]Mapped_Segment, 0, len(s.segments), s.allocator)
	for &seg in s.segments {
		if seg.reader.header.max_ts_ns < cutoff_ts_ns {
			dropped_segments += 1
			freed_bytes += u64(len(seg.mapped))
			old_path := make([]u8, len(seg.path), s.allocator)
			copy(old_path, seg.path)
			mapped_segment_close(&seg)
			_ = os.remove(string(old_path))
			delete(old_path, s.allocator)
		} else {
			append(&kept, seg)
		}
	}
	delete(s.segments)
	s.segments = kept
	return dropped_segments, freed_bytes
}

shard_stats :: proc(s: ^Shard) -> Shard_Stats {
	st := Shard_Stats {
		memtable_rows = u64(s.memtable.count),
		segment_count = u32(len(s.segments)),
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

// shard_export_vbuckets reconstructs every row belonging to vbucket_mask across all mmap'd segments
// and hot memtable into dst for zero-copy streaming to peer shards during scale-out or replica repair.
shard_export_vbuckets :: proc(s: ^Shard, vbucket_mask: u64, dst: ^batch.Event_Batch, allocator := context.allocator) -> bool {
	if vbucket_mask == 0 {
		return true
	}
	for &seg in s.segments {
		if !storage.segment_reconstruct_into_batch(&seg.reader, dst, &s.scratch, allocator, vbucket_mask) {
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

// shard_prune_vbuckets removes all rows NOT in keep_mask from the shard cleanly and atomically:
//   - Segments 100% inside keep_mask are untouched (O(1), zero I/O).
//   - Segments 100% outside keep_mask are unmapped and unlinked immediately (O(1)).
//   - Mixed segments are rewritten with only keep_mask rows atomically and swapped in.
shard_prune_vbuckets :: proc(s: ^Shard, keep_mask: u64) -> (pruned_rows: u64, ok: bool) {
	if s.memtable.count > 0 {
		if !shard_flush(s) {
			return 0, false
		}
	}

	new_list := make([dynamic]Mapped_Segment, 0, len(s.segments), s.allocator)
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

		if keep_n == 0 {
			old_path := make([]u8, len(seg.path), s.allocator)
			copy(old_path, seg.path)
			mapped_segment_close(&seg)
			_ = os.remove(string(old_path))
			delete(old_path, s.allocator)
			continue
		}

		// Mixed segment: reconstruct only kept rows into a fresh immutable .kseg segment.
		kept_batch := batch.batch_init(u32(keep_n), max(4096, int(len(seg.mapped))), s.allocator)
		if !storage.segment_reconstruct_into_batch(&seg.reader, &kept_batch, &s.scratch, s.allocator, keep_mask) {
			batch.batch_destroy(&kept_batch, s.allocator)
			// Keep old list intact on error.
			delete(new_list)
			return 0, false
		}

		raw, _ := storage.segment_encode_batch(&kept_batch, s.opts.write_opts, s.allocator)
		batch.batch_destroy(&kept_batch, s.allocator)

		hdr := (^storage.Segment_Header)(raw_data(raw))^
		seg_id := s.next_seg_id
		s.next_seg_id += 1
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
			delete(new_list)
			return 0, false
		}

		new_seg, mop_ok := mapped_segment_open(full_path, seg_id, lvl, false, s.allocator)
		delete(full_path, s.allocator)
		if !mop_ok {
			delete(new_list)
			return 0, false
		}

		old_path := make([]u8, len(seg.path), s.allocator)
		copy(old_path, seg.path)
		mapped_segment_close(&seg)
		_ = os.remove(string(old_path))
		delete(old_path, s.allocator)

		append(&new_list, new_seg)
	}

	delete(s.segments)
	s.segments = new_list
	sort_segments(s.segments[:])
	return pruned_rows, true
}
