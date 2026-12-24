package server

import "base:intrinsics"
import "core:c/libc"
import "core:fmt"
import "core:mem"
import "core:net"
import "core:sync"
import "core:thread"
import "core:time"
import "../batch"
import "../kql"
import "../shard"

WIRE_MAGIC :: [4]u8{'K', 'I', 'B', 'A'}
WIRE_VERSION :: u8(1)
WIRE_FLAG_HAS_VBUCKET_MASK :: u16(1 << 0)
WIRE_FLAG_MORE_CHUNKS :: u16(1 << 1)
MAX_FRAME_BYTES :: 128 * 1024 * 1024 // 128 MiB safety guard
MAX_INGEST_ROWS :: u32(2_000_000)
MAX_CONNECTIONS :: 256
RECV_CHUNK_BYTES :: 64 * 1024
BUF_SHRINK_THRESHOLD :: 4 * 1024 * 1024
CONN_IO_TIMEOUT :: 60 * time.Second
TAIL_RING_CAP :: 4096
MAX_TAIL_PAYLOAD_BYTES :: 16 * 1024
MAX_TAIL_POLL_EVENTS :: 512

Wire_Op :: enum u8 {
	Ping                = 0x01,
	Ingest_Batch        = 0x02,
	Flush               = 0x03,
	Compact             = 0x04,
	Query_Plan          = 0x05,
	Query_Dsl           = 0x06,
	Vbucket_Counts      = 0x07,
	Export_Vbuckets     = 0x08,
	Prune_Vbuckets      = 0x09,
	Vbucket_Digests     = 0x0A,
	Tier_Cold           = 0x0B,
	List_Fields         = 0x0C,
	Tail_Poll           = 0x0D,

	Pong                = 0x81,
	Ingest_Ack          = 0x82,
	Ok                  = 0x83,
	Compact_Ack         = 0x84,
	Query_Result        = 0x85,
	Vbucket_Counts_Ack  = 0x86,
	Export_Ack          = 0x87,
	Prune_Ack           = 0x88,
	Vbucket_Digests_Ack = 0x89,
	Tier_Cold_Ack       = 0x8A,
	Fields_Ack          = 0x8B,
	Tail_Poll_Ack       = 0x8C,
	Error               = 0xFF,
}

Wire_Frame_Header :: struct #packed {
	magic:   [4]u8,
	version: u8,
	op:      u8,
	flags:   u16le,
	length:  u32le,
}

#assert(size_of(Wire_Frame_Header) == 12)

Wire_Pong_Payload :: struct #packed {
	memtable_rows:       u64le,
	segment_count:       u32le,
	l0_count:            u32le,
	l1_count:            u32le,
	_pad:                u32le,
	total_segment_rows:  u64le,
	total_segment_bytes: u64le,
	min_ts_ns:           i64le,
	max_ts_ns:           i64le,
}

#assert(size_of(Wire_Pong_Payload) == 56)

// Server_Config configures the durable shard server, background maintenance, cold tiering, and retention policy.
Server_Config :: struct {
	addr:                 string,
	data_dir:             string,
	sync_mode:            shard.Sync_Mode,
	flush_interval_ns:    i64, // 0 = size-based flush only
	compact_l0_threshold: int, // 0 = manual only; >=2 triggers background L0->L1 compaction
	retention_ns:         i64, // 0 = keep forever; >0 drops segments with max_ts_ns < now - retention_ns
	cold_url:             string,
	cold_prefix:          string,
	cold_after_ns:        i64,
	cold_cache_bytes:     u64,
}

@(private)
Conn_Entry :: struct {
	sock:     net.TCP_Socket,
	thr:      ^thread.Thread,
	finished: bool,
}

@(private)
Tail_Entry :: struct {
	seq:     u64,
	header:  shard.Wal_Row_Header,
	payload: [dynamic]u8,
}

// Server wraps one durable Kiba Shard behind an RW_Mutex-synchronized TCP listener with
// concurrent queries, background flush/compaction/TTL maintenance, and graceful SIGINT/SIGTERM shutdown.
Server :: struct {
	cfg:           Server_Config,
	sh:            ^shard.Shard,
	rw:            sync.RW_Mutex,
	tail_mu:       sync.Mutex,
	tail_seq:      u64,
	tail_ring:     []Tail_Entry,
	conn_mu:       sync.Mutex,
	conns:         [dynamic]^Conn_Entry,
	listen_ep:     net.Endpoint,
	sock:          net.TCP_Socket,
	last_flush_ns: i64,
	stopping:      bool,
}

@(private)
g_signal_stop: i32 = 0

@(private)
handle_stop_signal :: proc "c" (_: i32) {
	sync.atomic_store(&g_signal_stop, 1)
}

@(private)
server_should_stop :: #force_inline proc(srv: ^Server) -> bool {
	return sync.atomic_load(&g_signal_stop) != 0 || sync.atomic_load(&srv.stopping)
}

@(private)
Conn_Args :: struct {
	srv:    ^Server,
	client: net.TCP_Socket,
	entry:  ^Conn_Entry,
}

@(private)
recv_exact :: proc(sock: net.TCP_Socket, buf: []u8) -> bool {
	got := 0
	for got < len(buf) {
		n, err := net.recv_tcp(sock, buf[got:])
		if err != nil || n <= 0 {
			return false
		}
		got += n
	}
	return true
}

@(private)
recv_body_chunked :: proc(sock: net.TCP_Socket, buf: ^[dynamic]u8, body_len: int) -> bool {
	clear(buf)
	read := 0
	for read < body_len {
		step := min(RECV_CHUNK_BYTES, body_len - read)
		resize(buf, read + step)
		if !recv_exact(sock, buf[read : read+step]) {
			return false
		}
		read += step
	}
	return true
}

@(private)
send_exact :: proc(sock: net.TCP_Socket, buf: []u8) -> bool {
	sent := 0
	for sent < len(buf) {
		n, err := net.send_tcp(sock, buf[sent:])
		if err != nil || n <= 0 {
			return false
		}
		sent += n
	}
	return true
}

@(private)
send_frame :: proc(sock: net.TCP_Socket, op: Wire_Op, body: []u8, flags: u16 = 0) -> bool {
	if len(body) > MAX_FRAME_BYTES {
		return false
	}
	hdr := Wire_Frame_Header {
		magic   = WIRE_MAGIC,
		version = WIRE_VERSION,
		op      = u8(op),
		flags   = u16le(flags),
		length  = u32le(len(body)),
	}
	if !send_exact(sock, mem.ptr_to_bytes(&hdr)) {
		return false
	}
	if len(body) > 0 {
		return send_exact(sock, body)
	}
	return true
}

@(private)
send_error :: proc(sock: net.TCP_Socket, msg: string) -> bool {
	buf := make([]u8, 4 + len(msg))
	defer delete(buf)
	intrinsics.unaligned_store((^u32le)(raw_data(buf)), u32le(len(msg)))
	if len(msg) > 0 {
		copy(buf[4:], msg)
	}
	return send_frame(sock, .Error, buf)
}

@(private)
shrink_buf_if_large :: proc(buf: ^[dynamic]u8) {
	if cap(buf^) > BUF_SHRINK_THRESHOLD {
		delete(buf^)
		buf^ = make([dynamic]u8, 0, RECV_CHUNK_BYTES)
	} else {
		clear(buf)
	}
}

@(private)
handle_ingest_batch :: proc(srv: ^Server, body: []u8) -> (rows_written: u32, err_msg: string, ok: bool) {
	if len(body) < 4 {
		return 0, "truncated ingest batch", false
	}
	row_count := u32(intrinsics.unaligned_load((^u32le)(raw_data(body))))
	if row_count == 0 {
		return 0, "", true
	}
	if row_count > MAX_INGEST_ROWS {
		return 0, "ingest batch row count exceeds limit", false
	}
	if u64(row_count) * u64(size_of(shard.Wal_Row_Header)) > u64(len(body) - 4) {
		return 0, "truncated ingest batch row headers", false
	}

	b := batch.batch_init(row_count, max(4096, len(body)))
	defer batch.batch_destroy(&b)

	pos := 4
	base := raw_data(body)
	for _ in 0 ..< row_count {
		if pos + size_of(shard.Wal_Row_Header) > len(body) {
			return 0, "truncated row header in ingest batch", false
		}
		rh := intrinsics.unaligned_load((^shard.Wal_Row_Header)(mem.ptr_offset(base, pos)))
		pos += size_of(shard.Wal_Row_Header)

		plen := u64(u32(rh.payload_len))
		if plen > u64(len(body) - pos) {
			return 0, "truncated row payload in ingest batch", false
		}
		payload := body[pos : pos+int(plen)]
		pos += int(plen)

		env := batch.Event_Envelope {
			timestamp_ns = i64(rh.timestamp_ns),
			shard_key    = u64(rh.shard_key),
			kind         = batch.Event_Kind(rh.kind),
			severity     = rh.severity,
			trace_id     = rh.trace_id,
			span_id      = rh.span_id,
		}
		if !batch.batch_append(&b, env, payload) {
			return 0, "failed appending to ingest batch", false
		}
	}

	sync.rw_mutex_lock(&srv.rw)
	appended := shard.shard_append_batch(srv.sh, &b)
	sync.rw_mutex_unlock(&srv.rw)
	if !appended {
		return 0, "shard_append_batch failed", false
	}

	// Record ingested rows into the lock-isolated Live Tail ring buffer after releasing srv.rw.
	if len(srv.tail_ring) > 0 {
		tail_ring_push_batch(srv, body, row_count)
	}
	return row_count, "", true
}

@(private)
tail_ring_push_batch :: proc(srv: ^Server, body: []u8, row_count: u32) {
	cap_n := u64(len(srv.tail_ring))
	if cap_n == 0 || row_count == 0 {
		return
	}
	sync.mutex_lock(&srv.tail_mu)
	defer sync.mutex_unlock(&srv.tail_mu)

	pos := 4
	base := raw_data(body)
	for _ in 0 ..< row_count {
		if pos + size_of(shard.Wal_Row_Header) > len(body) {
			break
		}
		rh := intrinsics.unaligned_load((^shard.Wal_Row_Header)(mem.ptr_offset(base, pos)))
		pos += size_of(shard.Wal_Row_Header)
		plen := int(u32(rh.payload_len))
		if pos + plen > len(body) {
			break
		}
		payload := body[pos : pos+plen]
		pos += plen

		srv.tail_seq += 1
		slot := int((srv.tail_seq - 1) % cap_n)
		entry := &srv.tail_ring[slot]
		entry.seq = srv.tail_seq
		entry.header = rh
		if plen > MAX_TAIL_PAYLOAD_BYTES {
			// Truncate oversized payloads in the live tail stream without stalling ingest.
			clear(&entry.payload)
			entry.header.payload_len = 0
		} else {
			resize(&entry.payload, plen)
			if plen > 0 {
				copy(entry.payload[:], payload)
			}
		}
	}
}

@(private)
tail_ring_poll :: proc(srv: ^Server, since_seq: u64, max_events: u32, out_buf: ^[dynamic]u8) {
	clear(out_buf)
	hdr_zero: [12]u8
	append(out_buf, ..hdr_zero[:])

	sync.mutex_lock(&srv.tail_mu)
	defer sync.mutex_unlock(&srv.tail_mu)

	latest := srv.tail_seq
	intrinsics.unaligned_store((^u64le)(&out_buf[0]), u64le(latest))
	if max_events == 0 || latest <= since_seq || len(srv.tail_ring) == 0 {
		return
	}

	cap_n := u64(len(srv.tail_ring))
	start_seq := since_seq + 1
	if latest >= cap_n && start_seq < latest - cap_n + 1 {
		start_seq = latest - cap_n + 1
	}

	limit := min(max_events, MAX_TAIL_POLL_EVENTS)
	count: u32 = 0
	for seq := start_seq; seq <= latest && count < limit; seq += 1 {
		slot := int((seq - 1) % cap_n)
		entry := &srv.tail_ring[slot]
		if entry.seq != seq {
			continue
		}
		rh_bytes := mem.ptr_to_bytes(&entry.header)
		if len(out_buf) + len(rh_bytes) + len(entry.payload) > MAX_FRAME_BYTES {
			break
		}
		append(out_buf, ..rh_bytes)
		if len(entry.payload) > 0 {
			append(out_buf, ..entry.payload[:])
		}
		count += 1
	}
	intrinsics.unaligned_store((^u32le)(&out_buf[8]), u32le(count))
}

@(private)
reap_finished_conns :: proc(srv: ^Server) {
	done := make([dynamic]^Conn_Entry, 0, 8)
	defer delete(done)

	sync.mutex_lock(&srv.conn_mu)
	i := 0
	for i < len(srv.conns) {
		c := srv.conns[i]
		if c.finished {
			append(&done, c)
			unordered_remove(&srv.conns, i)
		} else {
			i += 1
		}
	}
	sync.mutex_unlock(&srv.conn_mu)

	for c in done {
		if c.thr != nil {
			thread.join(c.thr)
			thread.destroy(c.thr)
		}
		free(c)
	}
}

@(private)
handle_connection :: proc(t: ^thread.Thread) {
	args := (^Conn_Args)(t.data)
	srv := args.srv
	client := args.client
	entry := args.entry
	free(args)
	defer {
		sync.mutex_lock(&srv.conn_mu)
		entry.finished = true
		sync.mutex_unlock(&srv.conn_mu)
		net.close(client)
	}

	_ = net.set_option(client, .TCP_Nodelay, true)
	_ = net.set_option(client, .Receive_Timeout, CONN_IO_TIMEOUT)
	_ = net.set_option(client, .Send_Timeout, CONN_IO_TIMEOUT)

	req_buf := make([dynamic]u8, 0, RECV_CHUNK_BYTES)
	resp_buf := make([dynamic]u8, 0, RECV_CHUNK_BYTES)
	defer {
		delete(req_buf)
		delete(resp_buf)
	}

	for !server_should_stop(srv) {
		hdr: Wire_Frame_Header
		if !recv_exact(client, mem.ptr_to_bytes(&hdr)) {
			return
		}
		if hdr.magic != WIRE_MAGIC || hdr.version != WIRE_VERSION {
			_ = send_error(client, "invalid KIBA wire header")
			return
		}

		body_len := int(u32(hdr.length))
		if body_len > MAX_FRAME_BYTES {
			_ = send_error(client, "frame exceeds max size")
			return
		}

		if body_len > 0 && !recv_body_chunked(client, &req_buf, body_len) {
			return
		}

		has_vbucket_mask := (u16(hdr.flags) & WIRE_FLAG_HAS_VBUCKET_MASK) != 0

		switch Wire_Op(hdr.op) {
		case .Ping:
			sync.rw_mutex_shared_lock(&srv.rw)
			st := shard.shard_stats(srv.sh)
			sync.rw_mutex_shared_unlock(&srv.rw)

			pong := Wire_Pong_Payload {
				memtable_rows       = u64le(st.memtable_rows),
				segment_count       = u32le(st.segment_count),
				l0_count            = u32le(st.l0_count),
				l1_count            = u32le(st.l1_count),
				total_segment_rows  = u64le(st.total_segment_rows),
				total_segment_bytes = u64le(st.total_segment_bytes),
				min_ts_ns           = i64le(st.min_ts_ns),
				max_ts_ns           = i64le(st.max_ts_ns),
			}
			if !send_frame(client, .Pong, mem.ptr_to_bytes(&pong)) { return }

		case .Ingest_Batch:
			written, emsg, ok := handle_ingest_batch(srv, req_buf[:body_len])
			if !ok {
				if !send_error(client, emsg) { return }
			} else {
				ack: [4]u8
				intrinsics.unaligned_store((^u32le)(raw_data(ack[:])), u32le(written))
				if !send_frame(client, .Ingest_Ack, ack[:]) { return }
			}

		case .Flush:
			sync.rw_mutex_lock(&srv.rw)
			ok := shard.shard_flush(srv.sh)
			if ok {
				srv.last_flush_ns = time.time_to_unix_nano(time.now())
			}
			sync.rw_mutex_unlock(&srv.rw)
			if !ok {
				if !send_error(client, "shard_flush failed") { return }
			} else {
				if !send_frame(client, .Ok, nil) { return }
			}

		case .Compact:
			sync.rw_mutex_lock(&srv.rw)
			n_comp, ok := shard.shard_compact_l0(srv.sh)
			sync.rw_mutex_unlock(&srv.rw)
			if !ok {
				if !send_error(client, "shard_compact_l0 failed") { return }
			} else {
				ack: [4]u8
				intrinsics.unaligned_store((^u32le)(raw_data(ack[:])), u32le(n_comp))
				if !send_frame(client, .Compact_Ack, ack[:]) { return }
			}

		case .Query_Plan:
			vbucket_mask: u64 = 0
			plan_off := 0
			if has_vbucket_mask {
				if body_len < 8 {
					if !send_error(client, "truncated vbucket_mask in QUERY_PLAN") { return }
					shrink_buf_if_large(&req_buf)
					continue
				}
				vbucket_mask = u64(intrinsics.unaligned_load((^u64le)(raw_data(req_buf))))
				plan_off = 8
			}
			// Shared read lock allows unlimited concurrent queries to run in parallel!
			sync.rw_mutex_shared_lock(&srv.rw)
			ok := kql.execute_plan_wire(srv.sh, req_buf[plan_off:body_len], &resp_buf, context.allocator, vbucket_mask, has_vbucket_mask)
			sync.rw_mutex_shared_unlock(&srv.rw)
			if !ok {
				if !send_error(client, "invalid KPLN query plan") { return }
			} else if len(resp_buf) > MAX_FRAME_BYTES {
				if !send_error(client, "query result exceeds max frame size") { return }
			} else {
				if !send_frame(client, .Query_Result, resp_buf[:]) { return }
			}

		case .Query_Dsl:
			vbucket_mask: u64 = 0
			off := 0
			if has_vbucket_mask {
				if body_len < 8 {
					if !send_error(client, "truncated vbucket_mask in QUERY_DSL") { return }
					shrink_buf_if_large(&req_buf)
					continue
				}
				vbucket_mask = u64(intrinsics.unaligned_load((^u64le)(raw_data(req_buf))))
				off = 8
			}
			if off + 12 > body_len {
				if !send_error(client, "truncated QUERY_DSL payload") { return }
				shrink_buf_if_large(&req_buf)
				continue
			}
			now_ns := i64(intrinsics.unaligned_load((^i64le)(mem.ptr_offset(raw_data(req_buf), off))))
			dsl_len := u64(u32(intrinsics.unaligned_load((^u32le)(mem.ptr_offset(raw_data(req_buf), off + 8)))))
			if dsl_len > u64(body_len - (off + 12)) {
				if !send_error(client, "truncated DSL bytes") { return }
				shrink_buf_if_large(&req_buf)
				continue
			}
			dsl := string(req_buf[off+12 : off+12+int(dsl_len)])

			sync.rw_mutex_shared_lock(&srv.rw)
			emsg, ok := kql.execute_dsl_wire(srv.sh, dsl, now_ns, &resp_buf, context.allocator, vbucket_mask, has_vbucket_mask)
			sync.rw_mutex_shared_unlock(&srv.rw)
			if !ok {
				if !send_error(client, emsg) { return }
			} else if len(resp_buf) > MAX_FRAME_BYTES {
				if !send_error(client, "query result exceeds max frame size") { return }
			} else {
				if !send_frame(client, .Query_Result, resp_buf[:]) { return }
			}

		case .Vbucket_Counts:
			sync.rw_mutex_shared_lock(&srv.rw)
			counts := shard.shard_vbucket_counts(srv.sh)
			sync.rw_mutex_shared_unlock(&srv.rw)

			payload: [64]u64le
			for i := 0; i < 64; i += 1 {
				payload[i] = u64le(counts[i])
			}
			if !send_frame(client, .Vbucket_Counts_Ack, mem.ptr_to_bytes(&payload)) { return }

		case .Vbucket_Digests:
			sync.rw_mutex_shared_lock(&srv.rw)
			digests := shard.shard_vbucket_digests(srv.sh, context.allocator)
			sync.rw_mutex_shared_unlock(&srv.rw)

			if !send_frame(client, .Vbucket_Digests_Ack, mem.ptr_to_bytes(&digests)) { return }

		case .Export_Vbuckets:
			if body_len < 8 || (body_len > 8 && body_len < 24) {
				if !send_error(client, "truncated EXPORT_VBUCKETS request") { return }
				shrink_buf_if_large(&req_buf)
				continue
			}
			export_mask := u64(intrinsics.unaligned_load((^u64le)(raw_data(req_buf))))
			skip_rows: u64 = 0
			max_bytes := MAX_FRAME_BYTES
			max_rows := max(u32)
			if body_len >= 24 {
				skip_rows = u64(intrinsics.unaligned_load((^u64le)(mem.ptr_offset(raw_data(req_buf), 8))))
				req_max_bytes := int(u32(intrinsics.unaligned_load((^u32le)(mem.ptr_offset(raw_data(req_buf), 16)))))
				req_max_rows := u32(intrinsics.unaligned_load((^u32le)(mem.ptr_offset(raw_data(req_buf), 20))))
				if req_max_bytes > 0 && req_max_bytes < max_bytes {
					max_bytes = req_max_bytes
				}
				if req_max_rows > 0 {
					max_rows = req_max_rows
				}
			}

			sync.rw_mutex_shared_lock(&srv.rw)
			_, has_more, ok := shard.shard_export_vbuckets_chunk(
				srv.sh,
				export_mask,
				skip_rows,
				max_bytes,
				max_rows,
				&resp_buf,
				context.allocator,
			)
			sync.rw_mutex_shared_unlock(&srv.rw)

			if !ok {
				if !send_error(client, "shard_export_vbuckets failed") { return }
				shrink_buf_if_large(&req_buf)
				shrink_buf_if_large(&resp_buf)
				continue
			}
			if len(resp_buf) > MAX_FRAME_BYTES {
				if !send_error(client, "exported row exceeds max frame size") { return }
				shrink_buf_if_large(&req_buf)
				shrink_buf_if_large(&resp_buf)
				continue
			}
			flags: u16 = WIRE_FLAG_MORE_CHUNKS if has_more else 0
			if !send_frame(client, .Export_Ack, resp_buf[:], flags) { return }

		case .Prune_Vbuckets:
			if body_len < 8 {
				if !send_error(client, "truncated PRUNE_VBUCKETS keep_mask") { return }
				shrink_buf_if_large(&req_buf)
				continue
			}
			keep_mask := u64(intrinsics.unaligned_load((^u64le)(raw_data(req_buf))))

			sync.rw_mutex_lock(&srv.rw)
			pruned, ok := shard.shard_prune_vbuckets(srv.sh, keep_mask)
			sync.rw_mutex_unlock(&srv.rw)
			if !ok {
				if !send_error(client, "shard_prune_vbuckets failed") { return }
			} else {
				ack: [8]u8
				intrinsics.unaligned_store((^u64le)(raw_data(ack[:])), u64le(pruned))
				if !send_frame(client, .Prune_Ack, ack[:]) { return }
			}

		case .Tier_Cold:
			if body_len < 9 {
				if !send_error(client, "truncated TIER_COLD payload") { return }
				shrink_buf_if_large(&req_buf)
				continue
			}
			older_than_ns := i64(intrinsics.unaligned_load((^i64le)(raw_data(req_buf))))
			force_all := req_buf[8] != 0

			sync.rw_mutex_lock(&srv.rw)
			n_tiered, b_tiered, tok := shard.shard_tier_cold(srv.sh, older_than_ns, force_all)
			sync.rw_mutex_unlock(&srv.rw)
			if !tok {
				if !send_error(client, "shard_tier_cold failed (is --cold-url configured?)") { return }
			} else {
				ack: [12]u8
				intrinsics.unaligned_store((^u32le)(&ack[0]), u32le(n_tiered))
				intrinsics.unaligned_store((^u64le)(&ack[4]), u64le(b_tiered))
				if !send_frame(client, .Tier_Cold_Ack, ack[:]) { return }
			}

		case .List_Fields:
			sync.rw_mutex_shared_lock(&srv.rw)
			shard.shard_list_fields(srv.sh, &resp_buf)
			sync.rw_mutex_shared_unlock(&srv.rw)
			if len(resp_buf) > MAX_FRAME_BYTES {
				if !send_error(client, "fields payload exceeds max frame size") { return }
			} else {
				if !send_frame(client, .Fields_Ack, resp_buf[:]) { return }
			}

		case .Tail_Poll:
			if body_len < 12 {
				if !send_error(client, "truncated TAIL_POLL payload") { return }
				shrink_buf_if_large(&req_buf)
				continue
			}
			since_seq := u64(intrinsics.unaligned_load((^u64le)(raw_data(req_buf))))
			max_events := u32(intrinsics.unaligned_load((^u32le)(mem.ptr_offset(raw_data(req_buf), 8))))
			tail_ring_poll(srv, since_seq, max_events, &resp_buf)
			if !send_frame(client, .Tail_Poll_Ack, resp_buf[:]) { return }

		case .Pong, .Ingest_Ack, .Ok, .Compact_Ack, .Query_Result, .Vbucket_Counts_Ack, .Export_Ack, .Prune_Ack, .Vbucket_Digests_Ack, .Tier_Cold_Ack, .Fields_Ack, .Tail_Poll_Ack, .Error:
			if !send_error(client, "unexpected response opcode from client") { return }

		case:
			if !send_error(client, "unknown wire opcode") { return }
		}

		shrink_buf_if_large(&req_buf)
		shrink_buf_if_large(&resp_buf)
	}
}

// maintenance_loop runs periodic time-based memtable flushes, automatic L0->L1 compaction,
// automatic cold object-storage tiering, and O(1) TTL retention drops.
@(private)
maintenance_loop :: proc(t: ^thread.Thread) {
	srv := (^Server)(t.data)
	for !server_should_stop(srv) {
		time.sleep(500 * time.Millisecond)
		if server_should_stop(srv) {
			break
		}

		now_ns := time.time_to_unix_nano(time.now())
		has_cutoff := srv.cfg.retention_ns > 0 && now_ns >= min(i64) + srv.cfg.retention_ns
		cutoff := now_ns - srv.cfg.retention_ns if has_cutoff else min(i64)
		has_cold_cutoff := len(srv.cfg.cold_url) > 0 && srv.cfg.cold_after_ns > 0 && now_ns > srv.cfg.cold_after_ns
		cold_cutoff := now_ns - srv.cfg.cold_after_ns if has_cold_cutoff else min(i64)

		// 1. Check whether periodic flush, auto-compaction, cold tiering, or TTL drop is needed under a quick shared lock.
		need_flush := false
		need_compact := false
		need_ttl := false
		need_cold := false

		sync.rw_mutex_shared_lock(&srv.rw)
		st := shard.shard_stats(srv.sh)
		if srv.cfg.flush_interval_ns > 0 && st.memtable_rows > 0 && (now_ns - srv.last_flush_ns) >= srv.cfg.flush_interval_ns {
			need_flush = true
		}
		if srv.cfg.compact_l0_threshold >= 2 && int(st.l0_count) >= srv.cfg.compact_l0_threshold {
			need_compact = true
		}
		if has_cutoff {
			for seg in srv.sh.segments {
				if seg.reader.header.max_ts_ns < cutoff {
					need_ttl = true
					break
				}
			}
		}
		if has_cold_cutoff {
			for seg in srv.sh.segments {
				if seg.reader.header.max_ts_ns <= cold_cutoff {
					need_cold = true
					break
				}
			}
		}
		sync.rw_mutex_shared_unlock(&srv.rw)

		if !need_flush && !need_compact && !need_ttl && !need_cold {
			continue
		}

		sync.rw_mutex_lock(&srv.rw)
		if need_flush && srv.cfg.flush_interval_ns > 0 && srv.sh.memtable.count > 0 && (now_ns - srv.last_flush_ns) >= srv.cfg.flush_interval_ns {
			if shard.shard_flush(srv.sh) {
				srv.last_flush_ns = now_ns
			}
		}
		if need_compact && srv.cfg.compact_l0_threshold >= 2 {
			l0_count := 0
			for seg in srv.sh.segments {
				if seg.level == 0 {
					l0_count += 1
				}
			}
			if l0_count >= srv.cfg.compact_l0_threshold {
				_, _ = shard.shard_compact_l0(srv.sh)
			}
		}
		if need_cold && has_cold_cutoff {
			n_t, b_t, tok := shard.shard_tier_cold(srv.sh, cold_cutoff, false)
			if tok && n_t > 0 {
				fmt.printfln("kiba-engine cold-tier: offloaded %d segments (%d bytes)", n_t, b_t)
			}
		}
		if need_ttl && has_cutoff {
			dropped, freed := shard.shard_drop_before(srv.sh, cutoff)
			if dropped > 0 {
				fmt.printfln("kiba-engine retention: dropped %d expired segments (%d bytes freed)", dropped, freed)
			}
		}
		sync.rw_mutex_unlock(&srv.rw)
	}
}

// run_shard_server opens a durable Shard and serves the KIBA v1 TCP protocol with RWLock
// concurrent queries, background maintenance, and graceful SIGINT/SIGTERM flush-and-exit.
run_shard_server :: proc(cfg: Server_Config) -> bool {
	ep, ep_ok := net.parse_endpoint(cfg.addr)
	if !ep_ok {
		fmt.eprintfln("kiba-engine serve: invalid listen address %q (expected host:port)", cfg.addr)
		return false
	}

	opts := shard.shard_options_default()
	opts.sync_mode = cfg.sync_mode
	opts.cold_url = cfg.cold_url
	opts.cold_prefix = cfg.cold_prefix
	opts.cold_after_ns = cfg.cold_after_ns
	if cfg.cold_cache_bytes > 0 {
		opts.cold_cache_bytes = cfg.cold_cache_bytes
	}
	sh, info, sh_ok := shard.shard_open(cfg.data_dir, opts)
	if !sh_ok {
		fmt.eprintfln("kiba-engine serve: failed to open shard at %s", cfg.data_dir)
		return false
	}
	defer shard.shard_close(&sh)

	listen_sock, lerr := net.listen_tcp(ep)
	if lerr != nil {
		fmt.eprintfln("kiba-engine serve: listen %s failed: %v", cfg.addr, lerr)
		return false
	}
	defer net.close(listen_sock)

	// Non-blocking listen socket allows sub-100ms graceful SIGTERM/SIGINT exit.
	_ = net.set_blocking(listen_sock, false)

	sync.atomic_store(&g_signal_stop, 0)
	_ = libc.signal(libc.SIGINT, handle_stop_signal)
	_ = libc.signal(libc.SIGTERM, handle_stop_signal)

	tail_ring := make([]Tail_Entry, TAIL_RING_CAP)
	defer {
		for &e in tail_ring {
			delete(e.payload)
		}
		delete(tail_ring)
	}

	srv := Server {
		cfg           = cfg,
		sh            = &sh,
		tail_ring     = tail_ring,
		conns         = make([dynamic]^Conn_Entry, 0, 16),
		listen_ep     = ep,
		sock          = listen_sock,
		last_flush_ns = time.time_to_unix_nano(time.now()),
	}
	defer delete(srv.conns)

	maint_thr := thread.create(maintenance_loop)
	if maint_thr != nil {
		maint_thr.data = &srv
		thread.start(maint_thr)
	}

	fmt.printfln(
		"kiba-engine listening on %s | dir=%s | segments=%d | wal_replayed=%d | flush_s=%d | compact_l0=%d | retention_s=%d",
		cfg.addr,
		cfg.data_dir,
		info.segments_loaded,
		info.wal_replay.rows_replayed,
		cfg.flush_interval_ns / 1_000_000_000,
		cfg.compact_l0_threshold,
		cfg.retention_ns / 1_000_000_000,
	)

	for !server_should_stop(&srv) {
		reap_finished_conns(&srv)

		client, _, aerr := net.accept_tcp(listen_sock)
		if aerr != nil {
			time.sleep(20 * time.Millisecond)
			continue
		}

		sync.mutex_lock(&srv.conn_mu)
		active := len(srv.conns)
		sync.mutex_unlock(&srv.conn_mu)
		if active >= MAX_CONNECTIONS {
			_ = send_error(client, "max connections reached")
			net.close(client)
			continue
		}

		_ = net.set_blocking(client, true)
		entry := new(Conn_Entry)
		entry.sock = client

		args := new(Conn_Args)
		args.srv = &srv
		args.client = client
		args.entry = entry

		if thr := thread.create(handle_connection); thr != nil {
			entry.thr = thr
			thr.data = args
			sync.mutex_lock(&srv.conn_mu)
			append(&srv.conns, entry)
			sync.mutex_unlock(&srv.conn_mu)
			thread.start(thr)
		} else {
			free(args)
			free(entry)
			net.close(client)
		}
	}

	// Graceful shutdown: wake all active client sockets, join all threads, then flush hot memtable.
	sync.atomic_store(&srv.stopping, true)

	sync.mutex_lock(&srv.conn_mu)
	for c in srv.conns {
		if !c.finished {
			_ = net.shutdown(c.sock, .Both)
		}
	}
	sync.mutex_unlock(&srv.conn_mu)

	for {
		sync.mutex_lock(&srv.conn_mu)
		remaining := len(srv.conns)
		sync.mutex_unlock(&srv.conn_mu)
		if remaining == 0 {
			break
		}
		reap_finished_conns(&srv)
		time.sleep(5 * time.Millisecond)
	}

	if maint_thr != nil {
		thread.join(maint_thr)
		thread.destroy(maint_thr)
	}

	sync.rw_mutex_lock(&srv.rw)
	if sh.memtable.count > 0 {
		fmt.printfln("kiba-engine graceful shutdown: flushing %d hot memtable rows to .kseg...", sh.memtable.count)
		_ = shard.shard_flush(&sh)
	}
	sync.rw_mutex_unlock(&srv.rw)
	return true
}
