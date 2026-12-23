package shard

import "core:c"
import "core:mem"
import "core:os"
import "core:slice"
import "core:sys/posix"
import "../storage"

// Mapped_Segment owns a zero-copy POSIX mmap view of an immutable .kseg file on disk.
Mapped_Segment :: struct {
	id:        u64,
	level:     u8, // 0 = L0 (flushed from memtable), 1 = L1 (compacted)
	path:      string,
	mapped:    []u8,
	reader:    storage.Segment_Reader,
	allocator: mem.Allocator,
}

// mapped_segment_open maps an immutable .kseg file into read-only memory, closes the FD immediately
// (so thousands of mapped segments consume zero file descriptors), and initializes a zero-copy Segment_Reader.
mapped_segment_open :: proc(
	path: string,
	id: u64,
	level: u8,
	verify_checksum := false,
	allocator := context.allocator,
) -> (
	seg: Mapped_Segment,
	ok: bool,
) {
	f, err := os.open(path, {.Read})
	if err != nil {
		return {}, false
	}
	defer _ = os.close(f)

	sz, sz_err := os.file_size(f)
	if sz_err != nil || sz < size_of(storage.Segment_Header) {
		return {}, false
	}

	ptr := posix.mmap(nil, c.size_t(sz), {.READ}, {.PRIVATE}, posix.FD(os.fd(f)), 0)
	if ptr == posix.MAP_FAILED || ptr == nil {
		return {}, false
	}

	// Hint kernel for random granule access across the segment.
	_ = posix.posix_madvise(ptr, c.size_t(sz), .RANDOM)

	mapped := slice.bytes_from_ptr(ptr, int(sz))
	reader, rok := storage.segment_open(mapped, verify_checksum)
	if !rok {
		_ = posix.munmap(ptr, c.size_t(sz))
		return {}, false
	}

	path_copy := make([]u8, len(path), allocator)
	copy(path_copy, path)

	return Mapped_Segment {
		id        = id,
		level     = level,
		path      = string(path_copy),
		mapped    = mapped,
		reader    = reader,
		allocator = allocator,
	}, true
}

mapped_segment_close :: proc(seg: ^Mapped_Segment) {
	if len(seg.mapped) > 0 {
		_ = posix.munmap(raw_data(seg.mapped), c.size_t(len(seg.mapped)))
	}
	if len(seg.path) > 0 {
		delete(seg.path, seg.allocator)
	}
	seg^ = {}
}

// write_file_atomic writes data to "<path>.tmp", fsyncs it, and atomically renames it into place.
write_file_atomic :: proc(path: string, data: []u8, fsync := true, allocator := context.allocator) -> bool {
	tmp_bytes := make([]u8, len(path) + 4, allocator)
	defer delete(tmp_bytes, allocator)
	copy(tmp_bytes, path)
	copy(tmp_bytes[len(path):], ".tmp")
	tmp_path := string(tmp_bytes)

	f, err := os.open(tmp_path, {.Write, .Create, .Trunc})
	if err != nil {
		return false
	}

	written := 0
	for written < len(data) {
		n, werr := os.write(f, data[written:])
		if werr != nil || n <= 0 {
			_ = os.close(f)
			_ = os.remove(tmp_path)
			return false
		}
		written += n
	}

	if fsync {
		if serr := os.sync(f); serr != nil {
			_ = os.close(f)
			_ = os.remove(tmp_path)
			return false
		}
	}

	if cerr := os.close(f); cerr != nil {
		_ = os.remove(tmp_path)
		return false
	}

	if rerr := os.rename(tmp_path, path); rerr != nil {
		_ = os.remove(tmp_path)
		return false
	}

	if fsync {
		// Fsync parent directory so the renamed directory entry survives power loss.
		last_slash := -1
		for i := len(path) - 1; i >= 0; i -= 1 {
			if path[i] == '/' {
				last_slash = i
				break
			}
		}
		dir_path := "."
		if last_slash > 0 {
			dir_path = path[:last_slash]
		} else if last_slash == 0 {
			dir_path = "/"
		}
		if !fsync_dir(dir_path) {
			return false
		}
	}

	return true
}

// fsync_dir flushes directory metadata entries to durable storage.
fsync_dir :: proc(dir_path: string) -> bool {
	cpath := make([]u8, len(dir_path) + 1)
	defer delete(cpath)
	copy(cpath, dir_path)
	cpath[len(dir_path)] = 0
	fd := posix.open(cstring(raw_data(cpath)), {.DIRECTORY})
	if fd < 0 {
		return false
	}
	res := posix.fsync(fd)
	_ = posix.close(fd)
	return res == .OK
}
