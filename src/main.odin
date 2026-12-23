package main

import "core:fmt"
import "core:os"
import "core:strconv"
import "batch"
import "bench"
import "query"
import "storage"

main :: proc() {
	if len(os.args) >= 2 && (os.args[1] == "bench" || os.args[1] == "bench-shard") {
		rows := u32(1_000_000)
		if len(os.args) >= 3 {
			if parsed, ok := strconv.parse_u64(os.args[2]); ok && parsed > 0 {
				rows = u32(parsed)
			}
		}
		if os.args[1] == "bench-shard" {
			bench.run_shard_benchmark(rows)
		} else {
			bench.run_kseg_benchmark(rows)
		}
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
