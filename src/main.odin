package main

import "core:fmt"
import "core:os"
import "core:strconv"
import "core:time"
import "batch"
import "bench"
import "kql"
import "query"
import "server"
import "shard"
import "storage"

main :: proc() {
	if len(os.args) >= 2 && os.args[1] == "serve" {
		cfg := server.Server_Config {
			addr                 = "127.0.0.1:9100",
			data_dir             = "./data/shard-0",
			sync_mode            = .Flush,
			flush_interval_ns    = 30 * 1_000_000_000, // 30s periodic memtable flush
			compact_l0_threshold = 4,                  // auto-compact L0 -> L1 at 4 L0 segments
			retention_ns         = 0,                  // disabled unless --retention is passed
		}

		i := 2
		for i < len(os.args) {
			arg := os.args[i]
			switch arg {
			case "--addr", "-addr":
				if i + 1 >= len(os.args) {
					fmt.eprintfln("kiba-engine serve: missing value for %s", arg)
					os.exit(1)
				}
				cfg.addr = os.args[i + 1]
				i += 2
			case "--dir", "-dir":
				if i + 1 >= len(os.args) {
					fmt.eprintfln("kiba-engine serve: missing value for %s", arg)
					os.exit(1)
				}
				cfg.data_dir = os.args[i + 1]
				i += 2
			case "--sync", "-sync":
				if i + 1 >= len(os.args) {
					fmt.eprintfln("kiba-engine serve: missing value for %s", arg)
					os.exit(1)
				}
				switch os.args[i + 1] {
				case "none":  cfg.sync_mode = .None
				case "flush": cfg.sync_mode = .Flush
				case "batch": cfg.sync_mode = .Batch
				case:
					fmt.eprintfln("kiba-engine serve: invalid --sync value %q (expected none|flush|batch)", os.args[i + 1])
					os.exit(1)
				}
				i += 2
			case "--flush-interval", "-flush-interval":
				if i + 1 >= len(os.args) {
					fmt.eprintfln("kiba-engine serve: missing value for %s", arg)
					os.exit(1)
				}
				if os.args[i + 1] == "0" {
					cfg.flush_interval_ns = 0
				} else if ns, ok := kql.parse_duration_ns(os.args[i + 1]); ok && ns >= 0 {
					cfg.flush_interval_ns = ns
				} else {
					fmt.eprintfln("kiba-engine serve: invalid --flush-interval value %q", os.args[i + 1])
					os.exit(1)
				}
				i += 2
			case "--compact-threshold", "-compact-threshold":
				if i + 1 >= len(os.args) {
					fmt.eprintfln("kiba-engine serve: missing value for %s", arg)
					os.exit(1)
				}
				v, ok := strconv.parse_u64(os.args[i + 1])
				if !ok || v > u64(max(i32)) {
					fmt.eprintfln("kiba-engine serve: invalid --compact-threshold value %q", os.args[i + 1])
					os.exit(1)
				}
				cfg.compact_l0_threshold = int(v)
				i += 2
			case "--retention", "-retention":
				if i + 1 >= len(os.args) {
					fmt.eprintfln("kiba-engine serve: missing value for %s", arg)
					os.exit(1)
				}
				if os.args[i + 1] == "0" || os.args[i + 1] == "" {
					cfg.retention_ns = 0
				} else if ns, ok := kql.parse_duration_ns(os.args[i + 1]); ok && ns >= 0 {
					cfg.retention_ns = ns
				} else {
					fmt.eprintfln("kiba-engine serve: invalid --retention value %q", os.args[i + 1])
					os.exit(1)
				}
				i += 2
			case "--cold-url", "-cold-url":
				if i + 1 >= len(os.args) {
					fmt.eprintfln("kiba-engine serve: missing value for %s", arg)
					os.exit(1)
				}
				cfg.cold_url = os.args[i + 1]
				i += 2
			case "--cold-prefix", "-cold-prefix":
				if i + 1 >= len(os.args) {
					fmt.eprintfln("kiba-engine serve: missing value for %s", arg)
					os.exit(1)
				}
				cfg.cold_prefix = os.args[i + 1]
				i += 2
			case "--cold-after", "-cold-after":
				if i + 1 >= len(os.args) {
					fmt.eprintfln("kiba-engine serve: missing value for %s", arg)
					os.exit(1)
				}
				if os.args[i + 1] == "0" || os.args[i + 1] == "" {
					cfg.cold_after_ns = 0
				} else if ns, ok := kql.parse_duration_ns(os.args[i + 1]); ok && ns >= 0 {
					cfg.cold_after_ns = ns
				} else {
					fmt.eprintfln("kiba-engine serve: invalid --cold-after value %q", os.args[i + 1])
					os.exit(1)
				}
				i += 2
			case "--cold-cache-bytes", "-cold-cache-bytes":
				if i + 1 >= len(os.args) {
					fmt.eprintfln("kiba-engine serve: missing value for %s", arg)
					os.exit(1)
				}
				v, ok := strconv.parse_u64(os.args[i + 1])
				if !ok {
					fmt.eprintfln("kiba-engine serve: invalid --cold-cache-bytes value %q", os.args[i + 1])
					os.exit(1)
				}
				cfg.cold_cache_bytes = v
				i += 2
			case:
				fmt.eprintfln("kiba-engine serve: unknown flag %q", arg)
				os.exit(1)
			}
		}

		if !server.run_shard_server(cfg) {
			os.exit(1)
		}
		return
	}

	if len(os.args) >= 2 && (os.args[1] == "bench" || os.args[1] == "bench-shard" || os.args[1] == "bench-kql" || os.args[1] == "bench-compress") {
		rows := u32(2_000_000) if os.args[1] == "bench-compress" else u32(1_000_000)
		if len(os.args) >= 3 {
			parsed, ok := strconv.parse_u64(os.args[2])
			if !ok || parsed == 0 || parsed > u64(max(u32)) {
				fmt.eprintfln("kiba-engine %s: invalid row count %q", os.args[1], os.args[2])
				os.exit(1)
			}
			rows = u32(parsed)
		}
		switch os.args[1] {
		case "bench-shard":    bench.run_shard_benchmark(rows)
		case "bench-kql":      bench.run_kql_benchmark(rows)
		case "bench-compress": bench.run_compression_benchmark(rows)
		case:                  bench.run_kseg_benchmark(rows)
		}
		return
	}

	if len(os.args) >= 4 && os.args[1] == "query" {
		shard_dir := os.args[2]
		dsl := os.args[3]
		s, _, ok := shard.shard_open(shard_dir, shard.shard_options_default())
		if !ok {
			fmt.eprintfln("failed to open shard at %s", shard_dir)
			os.exit(1)
		}
		defer shard.shard_close(&s)

		now_ns := time.time_to_unix_nano(time.now())
		res, emsg, qok := kql.execute_dsl(&s, dsl, now_ns)
		if !qok {
			fmt.eprintfln("query error: %s", emsg)
			os.exit(1)
		}
		defer kql.query_result_destroy(&res)

		out := kql.query_result_format_table(&res)
		defer delete(out)
		fmt.print(out)
		return
	}

	ev_batch := batch.batch_init(1024)
	defer batch.batch_destroy(&ev_batch)

	pb := batch.payload_builder_init()
	defer batch.payload_builder_destroy(&pb)

	batch.payload_put_str(&pb, "service", "checkout")
	batch.payload_put_i64(&pb, "latency_ms", 342)
	_ = batch.batch_append(
		&ev_batch,
		batch.Event_Envelope{
			timestamp_ns = 1_700_000_000_000_000_000,
			shard_key    = 0x01,
			kind         = .Log,
			severity     = 17, // WARN
		},
		batch.payload_builder_bytes(&pb),
	)

	batch.payload_builder_reset(&pb)
	batch.payload_put_str(&pb, "service", "payments")
	batch.payload_put_i64(&pb, "latency_ms", 510)
	_ = batch.batch_append(
		&ev_batch,
		batch.Event_Envelope{
			timestamp_ns = 1_700_000_001_000_000_000,
			shard_key    = 0x01,
			kind         = .Span,
			severity     = 21, // ERROR
		},
		batch.payload_builder_bytes(&pb),
	)

	kseg_buf, wstats := storage.segment_encode_batch(&ev_batch, storage.write_options_default())
	defer delete(kseg_buf)

	reader, open_ok := storage.segment_open(kseg_buf[:], true)
	scratch := storage.scan_scratch_init(int(reader.header.granule_rows))
	defer storage.scan_scratch_destroy(&scratch)

	qstats := query.scan_segment(
		&reader,
		query.Segment_Filter{
			has_min_severity  = true,
			min_severity      = 17,
			has_i64_gt        = true,
			i64_col           = "latency_ms",
			i64_min_exclusive = 250,
		},
		&scratch,
	)

	fmt.printfln(
		"kiba-engine ready | rows=%d matched=%d promoted_cols=%d kseg_bytes=%d valid=%v",
		wstats.row_count,
		qstats.rows_matched,
		wstats.promoted_col_count,
		wstats.segment_bytes,
		open_ok,
	)
}
