package kql

import "core:math"
import "core:os"
import "core:testing"
import "../batch"
import "../shard"

@(test)
test_log_sketch_accuracy_and_merge :: proc(t: ^testing.T) {
	s1 := sketch_init()
	s2 := sketch_init()

	// Insert 1..1000 split across two shard sketches.
	for i := 1; i <= 500; i += 1 {
		sketch_add(&s1, f64(i))
	}
	for i := 501; i <= 1000; i += 1 {
		sketch_add(&s2, f64(i))
	}

	sketch_merge(&s1, &s2)
	testing.expect_value(t, s1.count, u64(1000))
	testing.expect_value(t, s1.min_val, f64(1))
	testing.expect_value(t, s1.max_val, f64(1000))

	p50 := sketch_quantile(&s1, 0.50)
	p95 := sketch_quantile(&s1, 0.95)
	p99 := sketch_quantile(&s1, 0.99)

	// Guaranteed <= 2% relative error across entire range without math.log!
	testing.expect(t, math.abs(p50 - 500.0) / 500.0 < 0.02, "p50 should be within 2% of 500")
	testing.expect(t, math.abs(p95 - 950.0) / 950.0 < 0.02, "p95 should be within 2% of 950")
	testing.expect(t, math.abs(p99 - 990.0) / 990.0 < 0.02, "p99 should be within 2% of 990")
}

@(test)
test_soa_ast_kpln_compile_and_pretty_print :: proc(t: ^testing.T) {
	dsl := `@15m | kind == span && sev >= warn | service == "checkout" && latency_ms > 250 | by(region, 1m) -> count(), avg(latency_ms), p99(latency_ms) as p99, rate(http.status >= 500) as err_pct | top(10, p99)`

	now_ns: i64 = 1_735_000_900_000_000_000
	plan_bytes, err_msg, ok := compile_dsl_to_plan(dsl, now_ns)
	testing.expect(t, ok, err_msg)
	defer delete(plan_bytes)

	pv, pok := plan_open(plan_bytes[:])
	testing.expect(t, pok, "plan_open must succeed")
	testing.expect_value(t, pv.header.group_count, u8(2))
	testing.expect_value(t, pv.header.agg_count, u8(4))
	testing.expect_value(t, Result_Mode(pv.header.result_mode), Result_Mode.Aggregate)
	testing.expect_value(t, u32(pv.header.limit), u32(10))
	testing.expect_value(t, i16(pv.header.sort_col_idx), i16(2)) // p99 is agg index 2

	formatted := plan_format_dsl(&pv)
	defer delete(formatted)
	testing.expect(t, len(formatted) > 20, "pretty-printed DSL should be non-empty")
}

@(test)
test_kql_end_to_end_on_durable_shard :: proc(t: ^testing.T) {
	tmp_dir, derr := os.make_directory_temp("", "kiba-kql-test-*", context.allocator)
	testing.expect(t, derr == nil, "make_directory_temp must succeed")
	defer {
		_ = os.remove_all(tmp_dir)
		delete(tmp_dir)
	}

	opts := shard.shard_options_default()
	opts.memtable_max_rows = 64
	opts.sync_mode = .None
	opts.write_opts.granule_rows = 16
	opts.write_opts.promote_pct = 20

	s, _, ok := shard.shard_open(tmp_dir, opts)
	testing.expect(t, ok, "shard_open must succeed")
	defer shard.shard_close(&s)

	pb := batch.payload_builder_init()
	defer batch.payload_builder_destroy(&pb)

	needle_trace: [16]u8 = {0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0a, 0x0b, 0x0c, 0x0d, 0x0e, 0x0f, 0x10}
	base_ts: i64 = 1_735_000_000_000_000_000

	// Ingest 150 rows -> 2 L0 mmap'd segments (128 rows) + 22 hot memtable rows!
	for i := 0; i < 150; i += 1 {
		ts := base_ts + i64(i) * 1_000_000_000 // 1 second apart
		svc := "checkout" if (i % 3 == 0) else ("payments" if (i % 3 == 1) else "search")
		reg := "us-east-1" if (i % 2 == 0) else "eu-central-1"
		status := i64(502 if (i % 5 == 0) else 200)
		lat := i64(500 if (svc == "checkout") else (200 if svc == "payments" else 50))
		is_canary := (i % 10 == 0)

		tid: [16]u8
		if i == 77 || i == 140 {
			tid = needle_trace // 1 in mmap segment, 1 in hot memtable!
		}

		batch.payload_builder_reset(&pb)
		batch.payload_put_str(&pb, "service", svc)
		batch.payload_put_str(&pb, "region", reg)
		batch.payload_put_i64(&pb, "http.status", status)
		batch.payload_put_i64(&pb, "latency_ms", lat)
		batch.payload_put_bool(&pb, "is_canary", is_canary)
		if i == 33 {
			batch.payload_put_str(&pb, "rare_debug", "timeout-upstream")
		}

		testing.expect(
			t,
			shard.shard_append(
				&s,
				batch.Event_Envelope{
					timestamp_ns = ts,
					shard_key    = u64(i),
					kind         = .Span,
					severity     = u8(21 if status >= 500 else 9),
					trace_id     = tid,
				},
				batch.payload_builder_bytes(&pb),
			),
			"shard_append must succeed",
		)
	}

	now_ns := base_ts + 150 * 1_000_000_000

	// 1. Compound boolean query with OR, NOT, IN, and hot+cold count.
	{
		res, emsg, qok := execute_dsl(
			&s,
			`@all | (service in ["checkout", "payments"]) && !is_canary == true && latency_ms >= 200`,
			now_ns,
		)
		testing.expect(t, qok, emsg)
		defer query_result_destroy(&res)

		// i in 0..149 where i%3 != 2 (100 rows) and i%10 != 0 (excludes 0,10,30,40,60,70,90,100,120,130 -> 10 rows) = 90 rows.
		testing.expect_value(t, res.matched_rows, u64(90))
	}

	// 2. Grouped aggregation with p99 sketch + rate(http.status >= 500) + top(2, p99).
	{
		res, emsg, qok := execute_dsl(
			&s,
			`@all | by(service) -> count(), avg(latency_ms) as avg_lat, p99(latency_ms) as p99_lat, rate(http.status >= 500) as err_pct | top(2, p99_lat)`,
			now_ns,
		)
		testing.expect(t, qok, emsg)
		defer query_result_destroy(&res)

		testing.expect_value(t, len(res.agg_rows), 2)
		// Top 1 by p99_lat must be "checkout" (latency 500, 50 rows, 10 errors -> 20%).
		testing.expect_value(t, res.agg_rows[0].group_keys[0], "checkout")
		testing.expect_value(t, res.agg_rows[0].values[0], f64(50))
		testing.expect_value(t, res.agg_rows[0].values[1], f64(500))
		testing.expect(t, math.abs(res.agg_rows[0].values[2] - 500.0) < 15.0, "checkout p99 ~ 500")
		testing.expect(t, math.abs(res.agg_rows[0].values[3] - 20.0) < 0.01, "checkout err_pct == 20%")
		// Top 2 must be "payments" (latency 200).
		testing.expect_value(t, res.agg_rows[1].group_keys[0], "payments")
	}

	// 3. Trace needle lookup across BOTH cold mmap segment AND hot memtable with sort(ts) | take(10).
	{
		res, emsg, qok := execute_dsl(
			&s,
			`@all | trace == 0102030405060708090a0b0c0d0e0f10 | sort(ts, asc) | take(10)`,
			now_ns,
		)
		testing.expect(t, qok, emsg)
		defer query_result_destroy(&res)

		testing.expect_value(t, len(res.event_rows), 2)
		testing.expect_value(t, res.event_rows[0].env.timestamp_ns, base_ts + 77 * 1_000_000_000)
		testing.expect_value(t, res.event_rows[1].env.timestamp_ns, base_ts + 140 * 1_000_000_000)
	}

	// 4. Sparse-tail exists(...) + ~= substring match on unpromoted key!
	{
		res, emsg, qok := execute_dsl(
			&s,
			`@all | exists(rare_debug) && rare_debug ~= "upstream" | take(5)`,
			now_ns,
		)
		testing.expect(t, qok, emsg)
		defer query_result_destroy(&res)

		testing.expect_value(t, len(res.event_rows), 1)
		testing.expect_value(t, res.event_rows[0].env.timestamp_ns, base_ts + 33 * 1_000_000_000)
	}
}

@(test)
test_trigram_bloom_pruning_on_promoted_and_sparse_logs :: proc(t: ^testing.T) {
	tmp_dir, derr := os.make_directory_temp("", "kiba-trigram-test-*", context.allocator)
	testing.expect(t, derr == nil, "make_directory_temp must succeed")
	defer {
		_ = os.remove_all(tmp_dir)
		delete(tmp_dir)
	}

	opts := shard.shard_options_default()
	opts.memtable_max_rows = 512
	opts.sync_mode = .None
	opts.write_opts.granule_rows = 16
	opts.write_opts.promote_pct = 20

	s, _, ok := shard.shard_open(tmp_dir, opts)
	testing.expect(t, ok, "shard_open must succeed")
	defer shard.shard_close(&s)

	pb := batch.payload_builder_init()
	defer batch.payload_builder_destroy(&pb)

	base_ts: i64 = 1_735_000_000_000_000_000
	// 320 rows -> 20 granules of 16 rows each, flushed into 1 immutable .kseg segment.
	for i := 0; i < 320; i += 1 {
		batch.payload_builder_reset(&pb)
		batch.payload_put_str(&pb, "service", "checkout" if (i % 2 == 0) else "payments")
		if i == 217 {
			batch.payload_put_str(&pb, "body", "tx aborted: fatal-deadlock-9x on primary")
		} else {
			batch.payload_put_str(&pb, "body", "request completed ok" if (i % 3 == 0) else "cache hit served")
		}
		if i == 85 {
			batch.payload_put_str(&pb, "err_detail", "socket dial ECONNREFUSED-pool7")
		}
		testing.expect(
			t,
			shard.shard_append(
				&s,
				batch.Event_Envelope{
					timestamp_ns = base_ts + i64(i) * 1_000_000_000,
					shard_key    = u64(i),
					kind         = .Log,
					severity     = u8(17 if (i == 217 || i == 85) else 9),
				},
				batch.payload_builder_bytes(&pb),
			),
			"shard_append must succeed",
		)
	}
	testing.expect(t, shard.shard_flush(&s), "shard_flush must succeed")

	now_ns := base_ts + 400 * 1_000_000_000

	// 1. Promoted string column ~= search must prune >= 90% of granules via trigram SBBF!
	{
		res, emsg, qok := execute_dsl(&s, `@all | body ~= "deadlock-9x" | take(5)`, now_ns)
		testing.expect(t, qok, emsg)
		defer query_result_destroy(&res)

		testing.expect_value(t, len(res.event_rows), 1)
		testing.expect_value(t, res.event_rows[0].env.timestamp_ns, base_ts + 217 * 1_000_000_000)
		testing.expect(t, res.stats.granules_pruned >= 18, "expected trigram bloom to prune >= 18/20 granules on promoted body")
	}

	// 2. Unpromoted sparse tail ~= search must ALSO prune >= 90% of granules via trigram SBBF!
	{
		res, emsg, qok := execute_dsl(&s, `@all | err_detail ~= "ECONNREFUSED-pool7" | take(5)`, now_ns)
		testing.expect(t, qok, emsg)
		defer query_result_destroy(&res)

		testing.expect_value(t, len(res.event_rows), 1)
		testing.expect_value(t, res.event_rows[0].env.timestamp_ns, base_ts + 85 * 1_000_000_000)
		testing.expect(t, res.stats.granules_pruned >= 18, "expected trigram bloom to prune >= 18/20 granules on sparse err_detail")
	}

	// 3. Absent substring on promoted column must prune the ENTIRE segment in O(1) via dictionary check!
	{
		res, emsg, qok := execute_dsl(&s, `@all | body ~= "never-occurs-anywhere" | take(5)`, now_ns)
		testing.expect(t, qok, emsg)
		defer query_result_destroy(&res)

		testing.expect_value(t, len(res.event_rows), 0)
		testing.expect_value(t, res.stats.segments_pruned, u32(1))
		testing.expect_value(t, res.stats.granules_scanned, u32(0))
	}
}
