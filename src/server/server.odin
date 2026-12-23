package server

import "base:intrinsics"
import "core:fmt"
import "core:mem"
import "core:net"
import "core:sync"
import "core:thread"
import "../batch"
import "../kql"
import "../shard"

WIRE_MAGIC :: [4]u8{'K', 'I', 'B', 'A'}
WIRE_VERSION :: u8(1)
MAX_FRAME_BYTES :: 128 * 1024 * 1024 // 128 MiB safety guard

Wire_Op :: enum u8 {
	Ping         = 0x01,
	Ingest_Batch = 0x02,
	Flush        = 0x03,
	Compact      = 0x04,
	Query_Plan   = 0x05,
	Query_Dsl    = 0x06,

	Pong         = 0x81,
	Ingest_Ack   = 0x82,
	Ok           = 0x83,
	Compact_Ack  = 0x84,
	Query_Result = 0x85,
	Error        = 0xFF,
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

// Server wraps one durable Kiba Shard behind a zero-dependency multi-connection TCP listener.
Server :: struct {
	sh:        ^shard.Shard,
	mu:        sync.Mutex,
	listen_ep: net.Endpoint,
	sock:      net.TCP_Socket,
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

	sync.mutex_lock(&srv.mu)
	defer sync.mutex_unlock(&srv.mu)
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

	for {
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
			sync.mutex_lock(&srv.mu)
			st := shard.shard_stats(srv.sh)
			sync.mutex_unlock(&srv.mu)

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
			sync.mutex_lock(&srv.mu)
			ok := shard.shard_flush(srv.sh)
			sync.mutex_unlock(&srv.mu)
			if !ok {
				if !send_error(client, "shard_flush failed") { return }
			} else {
				if !send_frame(client, .Ok, nil) { return }
			}

		case .Compact:
			sync.mutex_lock(&srv.mu)
			n_comp, ok := shard.shard_compact_l0(srv.sh)
			sync.mutex_unlock(&srv.mu)
			if !ok {
				if !send_error(client, "shard_compact_l0 failed") { return }
			} else {
				ack: [4]u8
				intrinsics.unaligned_store((^u32le)(raw_data(ack[:])), u32le(n_comp))
				if !send_frame(client, .Compact_Ack, ack[:]) { return }
			}

		case .Query_Plan:
			sync.mutex_lock(&srv.mu)
			ok := kql.execute_plan_wire(srv.sh, req_buf[:body_len], &resp_buf)
			sync.mutex_unlock(&srv.mu)
			if !ok {
				if !send_error(client, "invalid KPLN query plan") { return }
			} else {
				if !send_frame(client, .Query_Result, resp_buf[:]) { return }
			}

		case .Query_Dsl:
			if body_len < 12 {
				if !send_error(client, "truncated QUERY_DSL payload") { return }
				continue
			}
			now_ns := i64(intrinsics.unaligned_load((^i64le)(raw_data(req_buf))))
			dsl_len := int(u32(intrinsics.unaligned_load((^u32le)(mem.ptr_offset(raw_data(req_buf), 8)))))
			if 12 + dsl_len > body_len {
				if !send_error(client, "truncated DSL bytes") { return }
				continue
			}
			dsl := string(req_buf[12 : 12+dsl_len])

			sync.mutex_lock(&srv.mu)
			emsg, ok := kql.execute_dsl_wire(srv.sh, dsl, now_ns, &resp_buf)
			sync.mutex_unlock(&srv.mu)
			if !ok {
				if !send_error(client, emsg) { return }
			} else {
				if !send_frame(client, .Query_Result, resp_buf[:]) { return }
			}

		case .Pong, .Ingest_Ack, .Ok, .Compact_Ack, .Query_Result, .Error:
			if !send_error(client, "unexpected response opcode from client") { return }
		}
	}
}

// run_shard_server opens a durable Shard at data_dir and serves the KIBA v1 binary TCP protocol on addr.
run_shard_server :: proc(addr: string, data_dir: string, sync_mode := shard.Sync_Mode.Flush) -> bool {
	ep, ep_ok := net.parse_endpoint(addr)
	if !ep_ok {
		fmt.eprintfln("kiba-engine serve: invalid listen address %q (expected host:port)", addr)
		return false
	}

	opts := shard.shard_options_default()
	opts.sync_mode = sync_mode
	sh, info, sh_ok := shard.shard_open(data_dir, opts)
	if !sh_ok {
		fmt.eprintfln("kiba-engine serve: failed to open shard at %s", data_dir)
		return false
	}
	defer shard.shard_close(&sh)

	listen_sock, lerr := net.listen_tcp(ep)
	if lerr != nil {
		fmt.eprintfln("kiba-engine serve: listen %s failed: %v", addr, lerr)
		return false
	}
	defer net.close(listen_sock)

	srv := Server {
		sh        = &sh,
		listen_ep = ep,
		sock      = listen_sock,
	}

	fmt.printfln(
		"kiba-engine listening on %s | dir=%s | segments=%d | wal_replayed=%d",
		addr,
		data_dir,
		info.segments_loaded,
		info.wal_replay.rows_replayed,
	)

	for {
		client, _, aerr := net.accept_tcp(listen_sock)
		if aerr != nil {
			continue
		}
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
}
