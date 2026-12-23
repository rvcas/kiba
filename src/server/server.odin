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
MAX_FRAME_BYTES :: 128 * 1024 * 1024 // 128 MiB safety guard

Wire_Op :: enum u8 {
	Ping               = 0x01,
	Ingest_Batch       = 0x02,
	Flush              = 0x03,
	Compact            = 0x04,
	Query_Plan         = 0x05,
	Query_Dsl          = 0x06,
	Vbucket_Counts     = 0x07,
	Export_Vbuckets    = 0x08,
	Prune_Vbuckets     = 0x09,

	Pong               = 0x81,
	Ingest_Ack         = 0x82,
	Ok                 = 0x83,
	Compact_Ack        = 0x84,
	Query_Result       = 0x85,
	Vbucket_Counts_Ack = 0x86,
	Export_Ack         = 0x87,
	Prune_Ack          = 0x88,
	Error              = 0xFF,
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

// Server_Config configures the durable shard server, background maintenance, and retention policy.
Server_Config :: struct {
	addr:                 string,
	data_dir:             string,
	sync_mode:            shard.Sync_Mode,
	flush_interval_ns:    i64, // 0 = size-based flush only
	compact_l0_threshold: int, // 0 = manual only; >=2 triggers background L0->L1 compaction
	retention_ns:         i64, // 0 = keep forever; >0 drops segments with max_ts_ns < now - retention_ns
}

// Server wraps one durable Kiba Shard behind an RW_Mutex-synchronized TCP listener with
// concurrent queries, background flush/compaction/TTL maintenance, and graceful SIGINT/SIGTERM shutdown.
Server :: struct {
	cfg:            Server_Config,
	sh:             ^shard.Shard,
	rw:             sync.RW_Mutex,
	listen_ep:      net.Endpoint,
	sock:           net.TCP_Socket,
	last_flush_ns:  i64,
	stopping:       bool,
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
send_frame :: proc(sock: net.TCP_Socket, op: Wire_Op, body: []u8) -> bool {
	hdr := Wire_Frame_Header {
		magic   = WIRE_MAGIC,
		version = WIRE_VERSION,
		op      = u8(op),
		flags   = 0,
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
handle_ingest_batch :: proc(srv: ^Server, body: []u8) -> (rows_written: u32, err_msg: string, ok: bool) {
	if len(body) < 4 {
		return 0, "truncated ingest batch", false
	}
	row_count := u32(intrinsics.unaligned_load((^u32le)(raw_data(body))))
	if row_count == 0 {
		return 0, "", true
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

		plen := int(u32(rh.payload_len))
		if pos + plen > len(body) {
			return 0, "truncated row payload in ingest batch", false
		}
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
		if !batch.batch_append(&b, env, payload) {
			return 0, "failed appending to ingest batch", false
		}
	}

	sync.rw_mutex_lock(&srv.rw)
	defer sync.rw_mutex_unlock(&srv.rw)
	if !shard.shard_append_batch(srv.sh, &b) {
		return 0, "shard_append_batch failed", false
	}
	return row_count, "", true
}

@(private)
handle_connection :: proc(t: ^thread.Thread) {
	args := (^Conn_Args)(t.data)
	srv := args.srv
	client := args.client
	free(args)
	defer net.close(client)

	_ = net.set_option(client, .TCP_Nodelay, true)

	req_buf := make([dynamic]u8, 0, 64 * 1024)
	resp_buf := make([dynamic]u8, 0, 64 * 1024)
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

		resize(&req_buf, body_len)
		if body_len > 0 && !recv_exact(client, req_buf[:body_len]) {
			return
		}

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
			if (u16(hdr.flags) & WIRE_FLAG_HAS_VBUCKET_MASK) != 0 {
				if body_len < 8 {
					if !send_error(client, "truncated vbucket_mask in QUERY_PLAN") { return }
					continue
				}
				vbucket_mask = u64(intrinsics.unaligned_load((^u64le)(raw_data(req_buf))))
				plan_off = 8
			}
			// Shared read lock allows unlimited concurrent queries to run in parallel!
			sync.rw_mutex_shared_lock(&srv.rw)
			ok := kql.execute_plan_wire(srv.sh, req_buf[plan_off:body_len], &resp_buf, context.allocator, vbucket_mask)
			sync.rw_mutex_shared_unlock(&srv.rw)
			if !ok {
				if !send_error(client, "invalid KPLN query plan") { return }
			} else {
				if !send_frame(client, .Query_Result, resp_buf[:]) { return }
			}

		case .Query_Dsl:
			vbucket_mask: u64 = 0
			off := 0
			if (u16(hdr.flags) & WIRE_FLAG_HAS_VBUCKET_MASK) != 0 {
				if body_len < 8 {
					if !send_error(client, "truncated vbucket_mask in QUERY_DSL") { return }
					continue
				}
				vbucket_mask = u64(intrinsics.unaligned_load((^u64le)(raw_data(req_buf))))
				off = 8
			}
			if off + 12 > body_len {
				if !send_error(client, "truncated QUERY_DSL payload") { return }
				continue
			}
			now_ns := i64(intrinsics.unaligned_load((^i64le)(mem.ptr_offset(raw_data(req_buf), off))))
			dsl_len := int(u32(intrinsics.unaligned_load((^u32le)(mem.ptr_offset(raw_data(req_buf), off + 8)))))
			if off + 12 + dsl_len > body_len {
				if !send_error(client, "truncated DSL bytes") { return }
				continue
			}
			dsl := string(req_buf[off+12 : off+12+dsl_len])

			sync.rw_mutex_shared_lock(&srv.rw)
			emsg, ok := kql.execute_dsl_wire(srv.sh, dsl, now_ns, &resp_buf, context.allocator, vbucket_mask)
			sync.rw_mutex_shared_unlock(&srv.rw)
			if !ok {
				if !send_error(client, emsg) { return }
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

		case .Export_Vbuckets:
			if body_len < 8 {
				if !send_error(client, "truncated EXPORT_VBUCKETS mask") { return }
				continue
			}
			export_mask := u64(intrinsics.unaligned_load((^u64le)(raw_data(req_buf))))

			exp_batch := batch.batch_init(1024, 64 * 1024)
			sync.rw_mutex_shared_lock(&srv.rw)
			ok := shard.shard_export_vbuckets(srv.sh, export_mask, &exp_batch)
			sync.rw_mutex_shared_unlock(&srv.rw)

			if !ok {
				batch.batch_destroy(&exp_batch)
				if !send_error(client, "shard_export_vbuckets failed") { return }
				continue
			}

			// Serialize directly into the exact INGEST_BATCH wire format so peer shards can ingest zero-copy!
			clear(&resp_buf)
			rc_buf: [4]u8
			intrinsics.unaligned_store((^u32le)(raw_data(rc_buf[:])), u32le(exp_batch.count))
			append(&resp_buf, ..rc_buf[:])
			for i := 0; i < int(exp_batch.count); i += 1 {
				payload := batch.batch_payload(&exp_batch, u32(i))
				rh := shard.Wal_Row_Header {
					timestamp_ns = i64le(exp_batch.timestamps_ns[i]),
					shard_key    = u64le(exp_batch.shard_keys[i]),
					kind         = u8(exp_batch.kinds[i]),
					severity     = exp_batch.severities[i],
					payload_len  = u32le(len(payload)),
					trace_id     = exp_batch.trace_ids[i],
					span_id      = exp_batch.span_ids[i],
				}
				old_len := len(resp_buf)
				resize(&resp_buf, old_len + size_of(shard.Wal_Row_Header) + len(payload))
				mem.copy(&resp_buf[old_len], &rh, size_of(shard.Wal_Row_Header))
				if len(payload) > 0 {
					mem.copy(&resp_buf[old_len + size_of(shard.Wal_Row_Header)], raw_data(payload), len(payload))
				}
			}
			batch.batch_destroy(&exp_batch)
			if !send_frame(client, .Export_Ack, resp_buf[:]) { return }

		case .Prune_Vbuckets:
			if body_len < 8 {
				if !send_error(client, "truncated PRUNE_VBUCKETS keep_mask") { return }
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

		case .Pong, .Ingest_Ack, .Ok, .Compact_Ack, .Query_Result, .Vbucket_Counts_Ack, .Export_Ack, .Prune_Ack, .Error:
			if !send_error(client, "unexpected response opcode from client") { return }
		}
	}
}

// maintenance_loop runs periodic time-based memtable flushes, automatic L0->L1 compaction,
// and O(1) TTL retention drops without blocking normal queries unless mutating segment lists.
@(private)
maintenance_loop :: proc(t: ^thread.Thread) {
	srv := (^Server)(t.data)
	for !server_should_stop(srv) {
		time.sleep(500 * time.Millisecond)
		if server_should_stop(srv) {
			break
		}

		now_ns := time.time_to_unix_nano(time.now())

		// 1. Check whether periodic flush, auto-compaction, or TTL drop is needed under a quick shared lock.
		need_flush := false
		need_compact := false
		need_ttl := false

		sync.rw_mutex_shared_lock(&srv.rw)
		st := shard.shard_stats(srv.sh)
		if srv.cfg.flush_interval_ns > 0 && st.memtable_rows > 0 && (now_ns - srv.last_flush_ns) >= srv.cfg.flush_interval_ns {
			need_flush = true
		}
		if srv.cfg.compact_l0_threshold >= 2 && int(st.l0_count) >= srv.cfg.compact_l0_threshold {
			need_compact = true
		}
		if srv.cfg.retention_ns > 0 && st.segment_count > 0 && st.min_ts_ns < (now_ns - srv.cfg.retention_ns) {
			need_ttl = true
		}
		sync.rw_mutex_shared_unlock(&srv.rw)

		if !need_flush && !need_compact && !need_ttl {
			continue
		}

		sync.rw_mutex_lock(&srv.rw)
		if need_flush && srv.sh.memtable.count > 0 {
			if shard.shard_flush(srv.sh) {
				srv.last_flush_ns = now_ns
			}
		}
		if need_compact {
			_, _ = shard.shard_compact_l0(srv.sh)
		}
		if need_ttl {
			cutoff := now_ns - srv.cfg.retention_ns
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

	srv := Server {
		cfg           = cfg,
		sh            = &sh,
		listen_ep     = ep,
		sock          = listen_sock,
		last_flush_ns = time.time_to_unix_nano(time.now()),
	}

	maint_thr := thread.create(maintenance_loop)
	if maint_thr != nil {
		maint_thr.init_context = context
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
		client, _, aerr := net.accept_tcp(listen_sock)
		if aerr != nil {
			time.sleep(20 * time.Millisecond)
			continue
		}
		_ = net.set_blocking(client, true)
		args := new(Conn_Args)
		args.srv = &srv
		args.client = client
		if thr := thread.create(handle_connection); thr != nil {
			thr.init_context = context
			thr.data = args
			thread.start(thr)
		} else {
			free(args)
			net.close(client)
		}
	}

	// Graceful shutdown: stop background maintenance and flush hot memtable cleanly to disk.
	sync.atomic_store(&srv.stopping, true)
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
