package bench

import "core:fmt"
import "core:os"
import "core:time"
import "../batch"
import "../kql"
import "../query"
import "../shard"
import "../storage"

@(private)
Rng :: struct {
	state: u64,
}

@(private)
rng_next :: #force_inline proc(r: ^Rng) -> u64 {
	x := r.state
	x ~= x >> 12
	x ~= x << 25
	x ~= x >> 27
	r.state = x
	return x * 2685821657736338717
}

@(private)
SERVICES := [?]string{"checkout", "payments", "auth", "search", "inventory", "gateway", "billing", "notify"}
@(private)
REGIONS := [?]string{"us-east-1", "us-west-2", "eu-central-1", "ap-northeast-1"}
@(private)
ENVS := [?]string{"prod", "prod", "prod", "staging"}
@(private)
ROUTES := [?]string{"/v1/checkout", "/v1/pay", "/v1/login", "/v1/search", "/v1/items", "/v1/health", "/v1/invoices", "/v1/events"}
@(private)
STATUSES := [?]i64{200, 200, 200, 200, 200, 201, 204, 400, 404, 429, 500, 502, 503}

// run_kseg_benchmark generates a realistic observability workload of `row_count` events and benchmarks
// SoA ingest, dynamic shredding + .kseg v1 encoding, compression ratio, and granule-pruned queries.
run_kseg_benchmark :: proc(row_count: u32 = 1_000_000) {
	n := int(row_count)
	fmt.printfln("=== Kiba .kseg v1 Benchmark (%d observability events) ===", n)

	// Pre-build 64 realistic host names without per-row allocations.
	hosts: [64]string
	for i := 0; i < 64; i += 1 {
		hosts[i] = fmt.aprintf("prod-node-%03d", i + 1)
	}
	defer {
		for h in hosts {
			delete(h)
		}
	}

	ev_batch := batch.batch_init(row_count, n * 128)
	defer batch.batch_destroy(&ev_batch)

	pb := batch.payload_builder_init(256)
	defer batch.payload_builder_destroy(&pb)

	rng := Rng{state = 0x2026_4b49_4241_0001}
	base_ts: i64 = 1_735_000_000_000_000_000
	cur_ts := base_ts

	needle_row := n * 7 / 10
	needle_trace: [16]u8

	// 1. Benchmark SoA Ingest + Flat Binary KV Payload Encoding.
	t_ingest := time.tick_now()
	for i := 0; i < n; i += 1 {
		r1 := rng_next(&rng)
		r2 := rng_next(&rng)

		// Monotonic ~500us average inter-arrival jitter.
		cur_ts += i64(100_000 + (r1 & 0xFFFFF))

		svc := SERVICES[r1 & 7]
		reg := REGIONS[(r1 >> 3) & 3]
		env := ENVS[(r1 >> 5) & 3]
		host := hosts[(r1 >> 7) & 63]
		route := ROUTES[(r1 >> 13) & 7]
		status := STATUSES[int((r1 >> 16) % u64(len(STATUSES)))]

		// Skewed realistic latency: ~94% fast (5..68ms), ~6% slow tail (260..1280ms).
		lat_ms: i64
		sev: u8
		if (r2 & 15) == 0 {
			lat_ms = i64(260 + (r2 >> 4) & 1023)
			sev = 21 if status >= 500 else 17
		} else {
			lat_ms = i64(5 + ((r2 >> 4) & 63))
			sev = 9
		}

		bytes_out := i64(128 + ((r2 >> 16) & 16383))
		cpu_pct := f64(15 + ((r2 >> 30) & 75)) + 0.25
		is_canary := (r2 & 63) == 0

		tid: [16]u8
		tid_words := [2]u64{r1 ~ 0xA5A5_5A5A_1234_5678, r2 ~ u64(i + 1)}
		tid = transmute([16]u8)tid_words
		if i == needle_row {
			needle_trace = tid
		}

		sid := transmute([8]u8)(r1 ~ (r2 >> 1))

		batch.payload_builder_reset(&pb)
		batch.payload_put_str(&pb, "service", svc)
		batch.payload_put_str(&pb, "region", reg)
		batch.payload_put_str(&pb, "env", env)
		batch.payload_put_str(&pb, "host", host)
		batch.payload_put_str(&pb, "http.route", route)
		batch.payload_put_i64(&pb, "http.status", status)
		batch.payload_put_i64(&pb, "latency_ms", lat_ms)
		batch.payload_put_i64(&pb, "bytes_out", bytes_out)
		batch.payload_put_f64(&pb, "cpu_pct", cpu_pct)
		batch.payload_put_bool(&pb, "is_canary", is_canary)

		// ~3% of rows carry rare schema-less attributes that stay in the sparse tail.
		if (r2 & 31) == 7 {
			batch.payload_put_str(&pb, "retry_reason", "upstream_timeout")
			batch.payload_put_i64(&pb, "retry_attempt", i64(1 + (r1 & 3)))
		}

		_ = batch.batch_append(
			&ev_batch,
			batch.Event_Envelope{
				timestamp_ns = cur_ts,
				shard_key    = r1 & 0xFFFF,
				kind         = .Span if (r1 & 1) == 0 else .Log,
				severity     = sev,
				trace_id     = tid,
				span_id      = sid,
			},
			batch.payload_builder_bytes(&pb),
		)
	}
	d_ingest := time.tick_since(t_ingest)
	ingest_sec := time.duration_seconds(d_ingest)
	raw_total_bytes := u64(n) * u64(size_of(batch.Event_Envelope)) + u64(len(ev_batch.payload_arena))

	fmt.printfln(
		"1. Ingest (SoA + KV):     %7.2f ms | %6.2f M rows/s | %7.1f MB/s (raw %.2f MB)",
		ingest_sec * 1000.0,
		f64(n) / ingest_sec / 1e6,
		f64(raw_total_bytes) / ingest_sec / (1024 * 1024),
		f64(raw_total_bytes) / (1024 * 1024),
	)

	// 2. Benchmark Dynamic Shredder + .kseg v1 Encoding.
	t_flush := time.tick_now()
	kseg_buf, wstats := storage.segment_encode_batch(&ev_batch, storage.write_options_default())
	d_flush := time.tick_since(t_flush)
	defer delete(kseg_buf)

	flush_sec := time.duration_seconds(d_flush)
	comp_ratio := f64(raw_total_bytes) / f64(wstats.segment_bytes)

	fmt.printfln(
		"2. Shred + .kseg flush:   %7.2f ms | %6.2f M rows/s | %7.1f MB/s",
		flush_sec * 1000.0,
		f64(n) / flush_sec / 1e6,
		f64(raw_total_bytes) / flush_sec / (1024 * 1024),
	)
	fmt.printfln(
		"   Storage stats:         raw=%.2f MB -> kseg=%.2f MB (%.2fx smaller) | granules=%d | promoted_cols=%d | sparse_tail=%.2f MB",
		f64(raw_total_bytes) / (1024 * 1024),
		f64(wstats.segment_bytes) / (1024 * 1024),
		comp_ratio,
		wstats.granule_count,
		wstats.promoted_col_count,
		f64(wstats.sparse_tail_bytes) / (1024 * 1024),
	)

	// 3. Benchmark Zero-Copy Segment Open.
	t_open := time.tick_now()
	reader, ok := storage.segment_open(kseg_buf[:], false)
	d_open := time.tick_since(t_open)
	assert(ok, "segment_open failed")
	fmt.printfln(
		"3. Open .kseg (0-copy):   %7.3f ms (no-checksum) | header=%d B",
		time.duration_seconds(d_open) * 1000.0,
		size_of(storage.Segment_Header),
	)

	scratch := storage.scan_scratch_init(int(reader.header.granule_rows))
	defer storage.scan_scratch_destroy(&scratch)

	// 4. Q1: 25% time window + severity >= WARN + service == "checkout" + latency_ms > 250.
	span_ts := reader.header.max_ts_ns - reader.header.min_ts_ns
	q1_filter := query.Segment_Filter {
		has_time_range    = true,
		start_ns          = reader.header.min_ts_ns + span_ts / 4,
		end_ns            = reader.header.min_ts_ns + span_ts / 2,
		has_min_severity  = true,
		min_severity      = 17,
		has_str_eq        = true,
		str_col           = "service",
		str_val           = "checkout",
		has_i64_gt        = true,
		i64_col           = "latency_ms",
		i64_min_exclusive = 250,
	}

	// Warmup + timed runs.
	_ = query.scan_segment(&reader, q1_filter, &scratch)
	q1_iters :: 5
	t_q1 := time.tick_now()
	q1_stats: query.Scan_Stats
	for _ in 0 ..< q1_iters {
		q1_stats = query.scan_segment(&reader, q1_filter, &scratch)
	}
	q1_sec := time.duration_seconds(time.tick_since(t_q1)) / f64(q1_iters)
	fmt.printfln(
		"4. Q1 (25%% win+filters):  %7.3f ms | %6.1f M rows/s | matched=%d | granules=%d/%d scanned",
		q1_sec * 1000.0,
		f64(n) / q1_sec / 1e6,
		q1_stats.rows_matched,
		q1_stats.granules_scanned,
		q1_stats.granules_total,
	)

	// 5. Q2: Needle-in-a-haystack trace_id lookup (Split-Block Bloom Filter pruning).
	q2_filter := query.Segment_Filter {
		has_trace_id = true,
		trace_id     = needle_trace,
	}
	_ = query.scan_segment(&reader, q2_filter, &scratch)
	q2_iters :: 20
	t_q2 := time.tick_now()
	q2_stats: query.Scan_Stats
	for _ in 0 ..< q2_iters {
		q2_stats = query.scan_segment(&reader, q2_filter, &scratch)
	}
	q2_us := (time.duration_seconds(time.tick_since(t_q2)) / f64(q2_iters)) * 1e6
	fmt.printfln(
		"5. Q2 (trace_id needle):  %7.1f us | matched=%d | granules=%d/%d scanned (%.1f%% pruned)",
		q2_us,
		q2_stats.rows_matched,
		q2_stats.granules_scanned,
		q2_stats.granules_total,
		f64(q2_stats.granules_pruned) * 100.0 / f64(q2_stats.granules_total),
	)

	// 6. Q3: Full-segment dictionary-indexed Group-By (service -> count, avg/max latency_ms).
	agg0, aok0 := query.aggregate_group_by_str_dict(&reader, "service", "latency_ms", &scratch)
	assert(aok0, "group-by failed")
	query.dict_group_agg_destroy(&agg0)

	q3_iters :: 5
	t_q3 := time.tick_now()
	agg_final: query.Dict_Group_Agg
	for iter in 0 ..< q3_iters {
		agg, aok := query.aggregate_group_by_str_dict(&reader, "service", "latency_ms", &scratch)
		assert(aok, "group-by failed")
		if iter == q3_iters - 1 {
			agg_final = agg
		} else {
			query.dict_group_agg_destroy(&agg)
		}
	}
	q3_sec := time.duration_seconds(time.tick_since(t_q3)) / f64(q3_iters)
	defer query.dict_group_agg_destroy(&agg_final)

	fmt.printfln(
		"6. Q3 (1M dict group-by): %7.3f ms | %6.1f M rows/s | groups=%d",
		q3_sec * 1000.0,
		f64(n) / q3_sec / 1e6,
		len(agg_final.group_names),
	)
}

// run_shard_benchmark exercises the full durable on-disk Shard lifecycle:
// WAL + SoA memtable auto-flush to multiple L0 .kseg files, cold mmap reopen,
// multi-segment header+granule pruned queries, and L0->L1 compaction.
run_shard_benchmark :: proc(row_count: u32 = 1_000_000) {
	n := int(row_count)
	fmt.printfln("=== Kiba Durable Multi-Segment mmap Shard Benchmark (%d events) ===", n)

	tmp_dir, derr := os.make_directory_temp("", "kiba-bench-shard-*", context.allocator)
	assert(derr == nil, "make_directory_temp failed")
	defer {
		_ = os.remove_all(tmp_dir)
		delete(tmp_dir)
	}

	hosts: [64]string
	for i := 0; i < 64; i += 1 {
		hosts[i] = fmt.aprintf("prod-node-%03d", i + 1)
	}
	defer {
		for h in hosts {
			delete(h)
		}
	}

	// Pre-generate realistic observability events in a source batch.
	src := batch.batch_init(row_count, n * 128)
	defer batch.batch_destroy(&src)

	pb := batch.payload_builder_init(256)
	defer batch.payload_builder_destroy(&pb)

	rng := Rng{state = 0x2026_4b49_4241_0002}
	cur_ts: i64 = 1_735_000_000_000_000_000
	needle_row := n * 7 / 10
	needle_trace: [16]u8

	for i := 0; i < n; i += 1 {
		r1 := rng_next(&rng)
		r2 := rng_next(&rng)
		cur_ts += i64(100_000 + (r1 & 0xFFFFF))

		svc := SERVICES[r1 & 7]
		reg := REGIONS[(r1 >> 3) & 3]
		env := ENVS[(r1 >> 5) & 3]
		host := hosts[(r1 >> 7) & 63]
		route := ROUTES[(r1 >> 13) & 7]
		status := STATUSES[int((r1 >> 16) % u64(len(STATUSES)))]

		lat_ms: i64
		sev: u8
		if (r2 & 15) == 0 {
			lat_ms = i64(260 + ((r2 >> 4) & 1023))
			sev = 21 if status >= 500 else 17
		} else {
			lat_ms = i64(5 + ((r2 >> 4) & 63))
			sev = 9
		}

		tid := transmute([16]u8)[2]u64{r1 ~ 0xA5A5_5A5A_1234_5678, r2 ~ u64(i + 1)}
		if i == needle_row {
			needle_trace = tid
		}

		batch.payload_builder_reset(&pb)
		batch.payload_put_str(&pb, "service", svc)
		batch.payload_put_str(&pb, "region", reg)
		batch.payload_put_str(&pb, "env", env)
		batch.payload_put_str(&pb, "host", host)
		batch.payload_put_str(&pb, "http.route", route)
		batch.payload_put_i64(&pb, "http.status", status)
		batch.payload_put_i64(&pb, "latency_ms", lat_ms)
		batch.payload_put_i64(&pb, "bytes_out", i64(128 + ((r2 >> 16) & 16383)))
		batch.payload_put_f64(&pb, "cpu_pct", f64(15 + ((r2 >> 30) & 75)) + 0.25)
		batch.payload_put_bool(&pb, "is_canary", (r2 & 63) == 0)
		if (r2 & 31) == 7 {
			batch.payload_put_str(&pb, "retry_reason", "upstream_timeout")
		}

		_ = batch.batch_append(
			&src,
			batch.Event_Envelope{
				timestamp_ns = cur_ts,
				shard_key    = r1 & 0xFFFF,
				kind         = .Span if (r1 & 1) == 0 else .Log,
				severity     = sev,
				trace_id     = tid,
				span_id      = transmute([8]u8)(r1 ~ (r2 >> 1)),
			},
			batch.payload_builder_bytes(&pb),
		)
	}

	raw_total_bytes := u64(n) * u64(size_of(batch.Event_Envelope)) + u64(len(src.payload_arena))

	opts := shard.shard_options_default()
	opts.memtable_max_rows = 131_072 // ~8 L0 segments for 1M rows
	opts.memtable_max_payload_bytes = 64 * 1024 * 1024
	opts.sync_mode = .Flush
	opts.verify_on_open = false

	// 1. Durable WAL + Auto-Flush to multiple L0 .kseg files on disk.
	t_write := time.tick_now()
	{
		s, _, ok := shard.shard_open(tmp_dir, opts)
		assert(ok, "shard_open failed")
		defer shard.shard_close(&s)

		assert(shard.shard_append_batch(&s, &src), "shard_append_batch failed")
		assert(shard.shard_flush(&s), "final shard_flush failed")

		st := shard.shard_stats(&s)
		d_write := time.duration_seconds(time.tick_since(t_write))
		fmt.printfln(
			"1. WAL + Flush to disk:   %7.2f ms | %6.2f M rows/s | %6.1f MB/s | L0_segs=%d | disk=%.2f MB (%.2fx)",
			d_write * 1000.0,
			f64(n) / d_write / 1e6,
			f64(raw_total_bytes) / d_write / (1024 * 1024),
			st.l0_count,
			f64(st.total_segment_bytes) / (1024 * 1024),
			f64(raw_total_bytes) / f64(st.total_segment_bytes),
		)
	}

	// 2. Cold Reopen from disk via zero-copy POSIX mmap.
	t_open := time.tick_now()
	s, info, ok := shard.shard_open(tmp_dir, opts)
	d_open := time.duration_seconds(time.tick_since(t_open))
	assert(ok, "cold reopen failed")
	defer shard.shard_close(&s)

	fmt.printfln(
		"2. Cold mmap reopen:      %7.3f ms | mapped_segs=%d | wal_rows=%d",
		d_open * 1000.0,
		info.segments_loaded,
		info.wal_replay.rows_replayed,
	)

	st := shard.shard_stats(&s)
	span_ts := st.max_ts_ns - st.min_ts_ns

	// 3. Multi-segment Q1 (12.5% window -> prunes most segments at 64B header!).
	q1_filter := query.Segment_Filter {
		has_time_range    = true,
		start_ns          = st.min_ts_ns + span_ts / 4,
		end_ns            = st.min_ts_ns + (span_ts * 3) / 8,
		has_min_severity  = true,
		min_severity      = 17,
		has_str_eq        = true,
		str_col           = "service",
		str_val           = "checkout",
		has_i64_gt        = true,
		i64_col           = "latency_ms",
		i64_min_exclusive = 250,
	}
	_ = shard.shard_scan(&s, q1_filter)
	t_q1 := time.tick_now()
	q1_res: shard.Shard_Scan_Stats
	for _ in 0 ..< 5 {
		q1_res = shard.shard_scan(&s, q1_filter)
	}
	q1_sec := time.duration_seconds(time.tick_since(t_q1)) / 5.0
	fmt.printfln(
		"3. Multi-seg Q1 (12.5%%):  %7.3f ms | %6.1f M rows/s | matched=%d | segs=%d/%d | grans=%d/%d",
		q1_sec * 1000.0,
		f64(n) / q1_sec / 1e6,
		q1_res.rows_matched,
		q1_res.segments_scanned,
		q1_res.segments_total,
		q1_res.granules_scanned,
		q1_res.granules_total,
	)

	// 4. Multi-segment Q2 (trace_id needle across all mmap'd segments).
	q2_filter := query.Segment_Filter{has_trace_id = true, trace_id = needle_trace}
	_ = shard.shard_scan(&s, q2_filter)
	t_q2 := time.tick_now()
	q2_res: shard.Shard_Scan_Stats
	for _ in 0 ..< 20 {
		q2_res = shard.shard_scan(&s, q2_filter)
	}
	q2_us := (time.duration_seconds(time.tick_since(t_q2)) / 20.0) * 1e6
	fmt.printfln(
		"4. Multi-seg Q2 (trace):  %7.1f us | matched=%d | grans=%d/%d scanned (%.1f%% pruned)",
		q2_us,
		q2_res.rows_matched,
		q2_res.granules_scanned,
		q2_res.granules_total,
		f64(q2_res.granules_pruned) * 100.0 / f64(q2_res.granules_total),
	)

	// 5. Multi-segment Q3 (1M-row group-by merged across all mmap'd segments).
	agg0, aok0 := shard.shard_group_by_str_dict(&s, "service", "latency_ms")
	assert(aok0, "shard group-by failed")
	query.dict_group_agg_destroy(&agg0)

	t_q3 := time.tick_now()
	for _ in 0 ..< 5 {
		a, ok3 := shard.shard_group_by_str_dict(&s, "service", "latency_ms")
		assert(ok3, "shard group-by failed")
		query.dict_group_agg_destroy(&a)
	}
	q3_sec := time.duration_seconds(time.tick_since(t_q3)) / 5.0
	fmt.printfln(
		"5. Multi-seg Q3 (1M grp): %7.3f ms | %6.1f M rows/s",
		q3_sec * 1000.0,
		f64(n) / q3_sec / 1e6,
	)

	// 6. L0 -> L1 Compaction (merge all L0 segments into a single globally sorted L1 .kseg).
	t_comp := time.tick_now()
	merged_n, comp_ok := shard.shard_compact_l0(&s)
	d_comp := time.duration_seconds(time.tick_since(t_comp))
	assert(comp_ok, "shard_compact_l0 failed")

	st_l1 := shard.shard_stats(&s)
	fmt.printfln(
		"6. L0->L1 Compaction:     %7.2f ms | merged %d L0 -> %d L1 | disk=%.2f MB (%.2fx)",
		d_comp * 1000.0,
		merged_n,
		st_l1.l1_count,
		f64(st_l1.total_segment_bytes) / (1024 * 1024),
		f64(raw_total_bytes) / f64(st_l1.total_segment_bytes),
	)
}

// run_kql_benchmark benchmarks Kiba's #soa AST -> KPLN v1 compiler and vectorized KPLN
// executor (POPCNT filter counts, IEEE-754 p99 + rate() group-by, and trace lookup) over 1M mmap'd rows.
run_kql_benchmark :: proc(row_count: u32 = 1_000_000) {
	n := int(row_count)
	fmt.printfln("=== Kiba KQL / KPLN v1 Benchmark (%d mmap'd observability events) ===", n)

	tmp_dir, derr := os.make_directory_temp("", "kiba-bench-kql-*", context.allocator)
	assert(derr == nil, "make_directory_temp failed")
	defer {
		_ = os.remove_all(tmp_dir)
		delete(tmp_dir)
	}

	hosts: [64]string
	for i := 0; i < 64; i += 1 {
		hosts[i] = fmt.aprintf("prod-node-%03d", i + 1)
	}
	defer {
		for h in hosts { delete(h) }
	}

	src := batch.batch_init(row_count, n * 128)
	defer batch.batch_destroy(&src)
	pb := batch.payload_builder_init(256)
	defer batch.payload_builder_destroy(&pb)

	rng := Rng{state = 0x2026_4b49_4241_0003}
	cur_ts: i64 = 1_735_000_000_000_000_000
	needle_row := n * 7 / 10
	needle_trace: [16]u8

	for i := 0; i < n; i += 1 {
		r1 := rng_next(&rng)
		r2 := rng_next(&rng)
		cur_ts += i64(100_000 + (r1 & 0xFFFFF))

		svc := SERVICES[r1 & 7]
		reg := REGIONS[(r1 >> 3) & 3]
		status := STATUSES[int((r1 >> 16) % u64(len(STATUSES)))]
		lat_ms: i64
		sev: u8
		if (r2 & 15) == 0 {
			lat_ms = i64(260 + ((r2 >> 4) & 1023))
			sev = 21 if status >= 500 else 17
		} else {
			lat_ms = i64(5 + ((r2 >> 4) & 63))
			sev = 9
		}
		tid := transmute([16]u8)[2]u64{r1 ~ 0xA5A5_5A5A_1234_5678, r2 ~ u64(i + 1)}
		if i == needle_row {
			needle_trace = tid
		}

		batch.payload_builder_reset(&pb)
		batch.payload_put_str(&pb, "service", svc)
		batch.payload_put_str(&pb, "region", reg)
		batch.payload_put_str(&pb, "host", hosts[(r1 >> 7) & 63])
		batch.payload_put_i64(&pb, "http.status", status)
		batch.payload_put_i64(&pb, "latency_ms", lat_ms)
		batch.payload_put_bool(&pb, "is_canary", (r2 & 63) == 0)
		if i == needle_row {
			batch.payload_put_str(&pb, "err_msg", "ECONNREFUSED deadlock-shard-7 timeout")
		}

		_ = batch.batch_append(
			&src,
			batch.Event_Envelope{
				timestamp_ns = cur_ts,
				shard_key    = r1 & 0xFFFF,
				kind         = .Span if (r1 & 1) == 0 else .Log,
				severity     = sev,
				trace_id     = tid,
			},
			batch.payload_builder_bytes(&pb),
		)
	}

	opts := shard.shard_options_default()
	opts.memtable_max_rows = 131_072
	opts.memtable_max_payload_bytes = 64 * 1024 * 1024
	opts.sync_mode = .None
	opts.verify_on_open = false

	s, _, ok := shard.shard_open(tmp_dir, opts)
	assert(ok, "shard_open failed")
	defer shard.shard_close(&s)
	assert(shard.shard_append_batch(&s, &src), "append failed")
	assert(shard.shard_flush(&s), "flush failed")

	st := shard.shard_stats(&s)
	span_ts := st.max_ts_ns - st.min_ts_ns

	// 1. DSL -> KPLN v1 compilation latency.
	dsl_q1 := fmt.aprintf(
		`@[%d..%d] | kind == span && sev >= warn && service == "checkout" && latency_ms > 250`,
		st.min_ts_ns + span_ts / 4,
		st.min_ts_ns + (span_ts * 3) / 8,
	)
	defer delete(dsl_q1)

	t_comp := time.tick_now()
	plan_q1: [dynamic]u8
	for iter in 0 ..< 1000 {
		pb_tmp, emsg, cok := kql.compile_dsl_to_plan(dsl_q1, st.max_ts_ns)
		assert(cok, emsg)
		if iter == 999 {
			plan_q1 = pb_tmp
		} else {
			delete(pb_tmp)
		}
	}
	defer delete(plan_q1)
	comp_us := (time.duration_seconds(time.tick_since(t_comp)) / 1000.0) * 1e6
	fmt.printfln("1. DSL -> KPLN compile:   %7.2f us | plan_size=%d bytes", comp_us, len(plan_q1))

	// 2. KPLN Q1: 12.5% window + 4 predicates via L1 bitmask + POPCNT.
	r0, ok0 := kql.execute_plan(&s, plan_q1[:])
	assert(ok0, "Q1 failed")
	kql.query_result_destroy(&r0)

	t_q1 := time.tick_now()
	q1_res: kql.Query_Result
	for iter in 0 ..< 5 {
		r_tmp, rok := kql.execute_plan(&s, plan_q1[:])
		assert(rok, "Q1 failed")
		if iter == 4 { q1_res = r_tmp } else { kql.query_result_destroy(&r_tmp) }
	}
	defer kql.query_result_destroy(&q1_res)
	q1_sec := time.duration_seconds(time.tick_since(t_q1)) / 5.0
	fmt.printfln(
		"2. KPLN Q1 (POPCNT cnt):  %7.3f ms | %6.1f M rows/s | matched=%d | segs=%d/%d | grans=%d/%d",
		q1_sec * 1000.0,
		f64(n) / q1_sec / 1e6,
		q1_res.matched_rows,
		q1_res.stats.segments_scanned,
		q1_res.stats.segments_total,
		q1_res.stats.granules_scanned,
		q1_res.stats.granules_total,
	)

	// 3. KPLN Q2: Trace lookup -> formatted rows via bloom pruning + sort(ts) | take(10).
	hex_buf: [32]u8
	hex_chars := "0123456789abcdef"
	for by, bi in needle_trace {
		hex_buf[bi*2] = hex_chars[by >> 4]
		hex_buf[bi*2+1] = hex_chars[by & 0x0F]
	}
	dsl_q2 := fmt.aprintf(`@all | trace == %s | sort(ts, asc) | take(10)`, string(hex_buf[:]))
	defer delete(dsl_q2)
	plan_q2, emsg2, cok2 := kql.compile_dsl_to_plan(dsl_q2, st.max_ts_ns)
	assert(cok2, emsg2)
	defer delete(plan_q2)

	r2_warm, _ := kql.execute_plan(&s, plan_q2[:])
	kql.query_result_destroy(&r2_warm)

	t_q2 := time.tick_now()
	q2_res: kql.Query_Result
	for iter in 0 ..< 20 {
		r_tmp, rok := kql.execute_plan(&s, plan_q2[:])
		assert(rok, "Q2 failed")
		if iter == 19 { q2_res = r_tmp } else { kql.query_result_destroy(&r_tmp) }
	}
	defer kql.query_result_destroy(&q2_res)
	q2_us := (time.duration_seconds(time.tick_since(t_q2)) / 20.0) * 1e6
	fmt.printfln(
		"3. KPLN Q2 (trace rows):  %7.1f us | rows=%d | grans=%d/%d scanned (%.1f%% pruned)",
		q2_us,
		len(q2_res.event_rows),
		q2_res.stats.granules_scanned,
		q2_res.stats.granules_total,
		f64(q2_res.stats.granules_pruned) * 100.0 / f64(q2_res.stats.granules_total),
	)

	// 4. KPLN Q3: Full 1M-row group(service) -> count(), avg(latency_ms), p99(latency_ms), rate(http.status >= 500) | top(5, p99).
	dsl_q3 := `@all | by(service) -> count(), avg(latency_ms) as avg_lat, p99(latency_ms) as p99, rate(http.status >= 500) as err_pct | top(5, p99)`
	plan_q3, emsg3, cok3 := kql.compile_dsl_to_plan(dsl_q3, st.max_ts_ns)
	assert(cok3, emsg3)
	defer delete(plan_q3)

	r3_warm, _ := kql.execute_plan(&s, plan_q3[:])
	kql.query_result_destroy(&r3_warm)

	t_q3 := time.tick_now()
	q3_res: kql.Query_Result
	for iter in 0 ..< 3 {
		r_tmp, rok := kql.execute_plan(&s, plan_q3[:])
		assert(rok, "Q3 failed")
		if iter == 2 { q3_res = r_tmp } else { kql.query_result_destroy(&r_tmp) }
	}
	defer kql.query_result_destroy(&q3_res)
	q3_sec := time.duration_seconds(time.tick_since(t_q3)) / 3.0
	fmt.printfln(
		"4. KPLN Q3 (1M p99+rate): %7.3f ms | %6.1f M rows/s | top=%d groups",
		q3_sec * 1000.0,
		f64(n) / q3_sec / 1e6,
		len(q3_res.agg_rows),
	)
	tbl := kql.query_result_format_table(&q3_res)
	defer delete(tbl)
	fmt.print(tbl)

	// 5. KPLN Q4: Rare substring log search via per-granule trigram Split-Block Bloom pruning!
	dsl_q4 := `@all | err_msg ~= "deadlock-shard-7" | take(10)`
	plan_q4, emsg4, cok4 := kql.compile_dsl_to_plan(dsl_q4, st.max_ts_ns)
	assert(cok4, emsg4)
	defer delete(plan_q4)

	r4_warm, _ := kql.execute_plan(&s, plan_q4[:])
	kql.query_result_destroy(&r4_warm)

	t_q4 := time.tick_now()
	q4_res: kql.Query_Result
	for iter in 0 ..< 20 {
		r_tmp, rok := kql.execute_plan(&s, plan_q4[:])
		assert(rok, "Q4 failed")
		if iter == 19 { q4_res = r_tmp } else { kql.query_result_destroy(&r_tmp) }
	}
	defer kql.query_result_destroy(&q4_res)
	q4_us := (time.duration_seconds(time.tick_since(t_q4)) / 20.0) * 1e6
	fmt.printfln(
		"5. KPLN Q4 (trigram ~=):  %7.1f us | rows=%d | grans=%d/%d scanned (%.1f%% pruned)",
		q4_us,
		len(q4_res.event_rows),
		q4_res.stats.granules_scanned,
		q4_res.stats.granules_total,
		f64(q4_res.stats.granules_pruned) * 100.0 / f64(q4_res.stats.granules_total),
	)
}
