package shard

import "base:intrinsics"
import "core:mem"
import "core:os"
import "../batch"
import "../storage"

WAL_MAGIC :: [4]u8{'K', 'W', 'A', 'L'}
WAL_FRAME_MAGIC :: [4]u8{'K', 'F', 'R', 'M'}
WAL_VERSION :: u16(1)

// Sync_Mode controls durability vs. throughput on WAL writes.
Sync_Mode :: enum u8 {
	None  = 0, // OS page cache only (fastest; relies on periodic flush)
	Flush = 1, // fsync on segment flush & WAL reset
	Batch = 2, // fsync every WAL append frame (strict per-batch durability)
}

Wal_File_Header :: struct #packed {
	magic:    [4]u8,
	version:  u16le,
	flags:    u16le,
	reserved: u64le,
}

#assert(size_of(Wal_File_Header) == 16)

Wal_Frame_Header :: struct #packed {
	magic:      [4]u8,
	row_count:  u32le,
	body_bytes: u32le,
	_pad:       u32le,
	checksum:   u64le,
}

#assert(size_of(Wal_Frame_Header) == 24)

// Wal_Row_Header is the fixed 48-byte on-disk wire envelope per WAL row.
Wal_Row_Header :: struct #packed {
	timestamp_ns: i64le,
	shard_key:    u64le,
	kind:         u8,
	severity:     u8,
	_pad:         [2]u8,
	payload_len:  u32le,
	trace_id:     [16]u8,
	span_id:      [8]u8,
}

#assert(size_of(Wal_Row_Header) == 48)

Wal :: struct {
	path:      string,
	file:      ^os.File,
	sync_mode: Sync_Mode,
	frame_buf: [dynamic]u8,
	allocator: mem.Allocator,
}

Wal_Replay_Stats :: struct {
	frames_replayed: u64,
	rows_replayed:   u64,
	truncated_tail:  bool,
}

wal_open :: proc(path: string, sync_mode := Sync_Mode.Flush, allocator := context.allocator) -> (w: Wal, ok: bool) {
	f, err := os.open(path, {.Read, .Write, .Create})
	if err != nil {
		return {}, false
	}

	sz, sz_err := os.file_size(f)
	if sz_err != nil {
		_ = os.close(f)
		return {}, false
	}

	if sz < size_of(Wal_File_Header) {
		if sz > 0 {
			if terr := os.truncate(f, 0); terr != nil {
				_ = os.close(f)
				return {}, false
			}
			if _, serr := os.seek(f, 0, .Start); serr != nil {
				_ = os.close(f)
				return {}, false
			}
		}
		hdr := Wal_File_Header {
			magic   = WAL_MAGIC,
			version = u16le(WAL_VERSION),
		}
		hdr_bytes := mem.ptr_to_bytes(&hdr)
		if !wal_write_all(f, hdr_bytes) {
			_ = os.close(f)
			return {}, false
		}
		if sync_mode != .None {
			if sync_err := os.sync(f); sync_err != nil {
				_ = os.close(f)
				return {}, false
			}
		}
	}

	path_copy := make([]u8, len(path), allocator)
	copy(path_copy, path)

	return Wal {
		path      = string(path_copy),
		file      = f,
		sync_mode = sync_mode,
		frame_buf = make([dynamic]u8, 0, 64 * 1024, allocator),
		allocator = allocator,
	}, true
}

wal_close :: proc(w: ^Wal) {
	if w.file != nil {
		_ = os.close(w.file)
	}
	delete(w.frame_buf)
	if len(w.path) > 0 {
		delete(w.path, w.allocator)
	}
	w^ = {}
}

// wal_reset truncates the WAL back to just its 16-byte header after a durable .kseg flush.
wal_reset :: proc(w: ^Wal) -> bool {
	if w.file == nil {
		return false
	}
	if err := os.truncate(w.file, size_of(Wal_File_Header)); err != nil {
		return false
	}
	if _, err := os.seek(w.file, size_of(Wal_File_Header), .Start); err != nil {
		return false
	}
	if w.sync_mode != .None {
		if err := os.sync(w.file); err != nil {
			return false
		}
	}
	return true
}

@(private)
wal_write_all :: proc(f: ^os.File, data: []u8) -> bool {
	written := 0
	for written < len(data) {
		n, err := os.write(f, data[written:])
		if err != nil || n <= 0 {
			return false
		}
		written += n
	}
	return true
}

@(private)
wal_write_frame_rollback :: proc(w: ^Wal, data: []u8) -> bool {
	start_off, serr := os.seek(w.file, 0, .Current)
	if serr != nil {
		return false
	}
	if !wal_write_all(w.file, data) {
		_ = os.truncate(w.file, start_off)
		_, _ = os.seek(w.file, start_off, .Start)
		return false
	}
	if w.sync_mode == .Batch {
		if err := os.sync(w.file); err != nil {
			_ = os.truncate(w.file, start_off)
			_, _ = os.seek(w.file, start_off, .Start)
			return false
		}
	}
	return true
}

// wal_append_row writes a single checksummed WAL frame for one event.
wal_append_row :: proc(w: ^Wal, env: batch.Event_Envelope, payload: []u8) -> bool {
	body_len_u64 := u64(size_of(Wal_Row_Header)) + u64(len(payload))
	if body_len_u64 > u64(max(u32)) {
		return false
	}
	body_len := int(body_len_u64)
	total_len := size_of(Wal_Frame_Header) + body_len

	clear(&w.frame_buf)
	resize(&w.frame_buf, total_len)

	row_hdr := Wal_Row_Header {
		timestamp_ns = i64le(env.timestamp_ns),
		shard_key    = u64le(env.shard_key),
		kind         = u8(env.kind),
		severity     = env.severity,
		payload_len  = u32le(len(payload)),
		trace_id     = env.trace_id,
		span_id      = env.span_id,
	}
	body_off := size_of(Wal_Frame_Header)
	mem.copy(&w.frame_buf[body_off], &row_hdr, size_of(Wal_Row_Header))
	if len(payload) > 0 {
		mem.copy(&w.frame_buf[body_off + size_of(Wal_Row_Header)], raw_data(payload), len(payload))
	}

	frame_hdr := Wal_Frame_Header {
		magic      = WAL_FRAME_MAGIC,
		row_count  = 1,
		body_bytes = u32le(body_len),
		checksum   = u64le(storage.hash64_bytes(w.frame_buf[body_off:total_len])),
	}
	mem.copy(&w.frame_buf[0], &frame_hdr, size_of(Wal_Frame_Header))

	return wal_write_frame_rollback(w, w.frame_buf[:total_len])
}

// wal_append_batch writes an entire Event_Batch as a single checksummed WAL frame (high-throughput path).
wal_append_batch :: proc(w: ^Wal, src: ^batch.Event_Batch) -> bool {
	n := int(src.count)
	if n == 0 {
		return true
	}

	body_len_u64 := u64(n) * u64(size_of(Wal_Row_Header)) + u64(len(src.payload_arena))
	if body_len_u64 > u64(max(u32)) {
		return false
	}
	body_len := int(body_len_u64)
	total_len := size_of(Wal_Frame_Header) + body_len

	clear(&w.frame_buf)
	resize(&w.frame_buf, total_len)

	pos := size_of(Wal_Frame_Header)
	for i := 0; i < n; i += 1 {
		payload := batch.batch_payload(src, u32(i))
		row_hdr := Wal_Row_Header {
			timestamp_ns = i64le(src.timestamps_ns[i]),
			shard_key    = u64le(src.shard_keys[i]),
			kind         = u8(src.kinds[i]),
			severity     = src.severities[i],
			payload_len  = u32le(len(payload)),
			trace_id     = src.trace_ids[i],
			span_id      = src.span_ids[i],
		}
		mem.copy(&w.frame_buf[pos], &row_hdr, size_of(Wal_Row_Header))
		pos += size_of(Wal_Row_Header)
		if len(payload) > 0 {
			mem.copy(&w.frame_buf[pos], raw_data(payload), len(payload))
			pos += len(payload)
		}
	}

	frame_hdr := Wal_Frame_Header {
		magic      = WAL_FRAME_MAGIC,
		row_count  = u32le(n),
		body_bytes = u32le(pos - size_of(Wal_Frame_Header)),
		checksum   = u64le(storage.hash64_bytes(w.frame_buf[size_of(Wal_Frame_Header):pos])),
	}
	mem.copy(&w.frame_buf[0], &frame_hdr, size_of(Wal_Frame_Header))

	return wal_write_frame_rollback(w, w.frame_buf[:pos])
}

// wal_replay reads all intact checksummed frames from disk, invoking on_row for each recovered event.
// If a torn/corrupted trailing frame is encountered (e.g., power loss mid-write), the WAL is cleanly
// truncated back to the last valid frame boundary so future appends continue cleanly.
wal_replay :: proc(
	w: ^Wal,
	user_ctx: rawptr,
	on_row: proc(user_ctx: rawptr, env: batch.Event_Envelope, payload: []u8) -> bool,
	allocator := context.allocator,
) -> (
	stats: Wal_Replay_Stats,
	ok: bool,
) {
	raw, err := os.read_entire_file(w.path, allocator)
	if err != nil {
		return {}, false
	}
	defer delete(raw, allocator)

	if len(raw) < size_of(Wal_File_Header) {
		return {}, false
	}

	file_hdr := intrinsics.unaligned_load((^Wal_File_Header)(raw_data(raw)))
	if file_hdr.magic != WAL_MAGIC || u16(file_hdr.version) != WAL_VERSION {
		return {}, false
	}

	offset := size_of(Wal_File_Header)
	valid_end := offset

	for offset < len(raw) {
		if offset + size_of(Wal_Frame_Header) > len(raw) {
			stats.truncated_tail = true
			break
		}

		fhdr := intrinsics.unaligned_load((^Wal_Frame_Header)(mem.ptr_offset(raw_data(raw), offset)))
		body_len := int(u32(fhdr.body_bytes))
		row_count := int(u32(fhdr.row_count))

		if fhdr.magic != WAL_FRAME_MAGIC || offset + size_of(Wal_Frame_Header) + body_len > len(raw) {
			stats.truncated_tail = true
			break
		}

		body_start := offset + size_of(Wal_Frame_Header)
		body_end := body_start + body_len
		body := raw[body_start:body_end]

		if storage.hash64_bytes(body) != u64(fhdr.checksum) {
			stats.truncated_tail = true
			break
		}

		// Pre-validate all rows inside the verified frame before mutating caller state.
		vpos := 0
		frame_ok := true
		for r := 0; r < row_count; r += 1 {
			if vpos + size_of(Wal_Row_Header) > len(body) {
				frame_ok = false
				break
			}
			rh := intrinsics.unaligned_load((^Wal_Row_Header)(mem.ptr_offset(raw_data(body), vpos)))
			vpos += size_of(Wal_Row_Header)
			plen := int(u32(rh.payload_len))
			if plen < 0 || plen > len(body)-vpos {
				frame_ok = false
				break
			}
			vpos += plen
		}
		if !frame_ok {
			stats.truncated_tail = true
			break
		}

		pos := 0
		for r := 0; r < row_count; r += 1 {
			rh := intrinsics.unaligned_load((^Wal_Row_Header)(mem.ptr_offset(raw_data(body), pos)))
			pos += size_of(Wal_Row_Header)
			plen := int(u32(rh.payload_len))
			payload := body[pos : pos+plen]
			pos += plen

			env := batch.Event_Envelope {
				timestamp_ns = i64(rh.timestamp_ns),
				shard_key    = u64(rh.shard_key),
				kind         = batch.Event_Kind(rh.kind),
				severity     = rh.severity,
				trace_id     = rh.trace_id,
				span_id      = rh.span_id,
			}
			if !on_row(user_ctx, env, payload) {
				return stats, false
			}
			stats.rows_replayed += 1
		}

		stats.frames_replayed += 1
		offset = body_end
		valid_end = offset
	}

	if stats.truncated_tail {
		if terr := os.truncate(w.file, i64(valid_end)); terr != nil {
			return stats, false
		}
		if w.sync_mode != .None {
			if sync_err := os.sync(w.file); sync_err != nil {
				return stats, false
			}
		}
	}
	if _, serr := os.seek(w.file, i64(valid_end), .Start); serr != nil {
		return stats, false
	}

	return stats, true
}
