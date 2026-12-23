package main

import "core:fmt"
import "engine"
import "query"
import "storage"

main :: proc() {
	batch := engine.batch_init(1024)
	defer engine.batch_destroy(&batch)

	_ = engine.batch_append(
		&batch,
		engine.Event_Envelope{
			timestamp_ns = 1_700_000_000_000_000_000,
			shard_key    = 0x01,
			kind         = .Log,
			severity     = 17, // WARN
		},
		transmute([]u8)string(`{"service":"checkout","msg":"slow query","latency_ms":342}`),
	)

	_ = engine.batch_append(
		&batch,
		engine.Event_Envelope{
			timestamp_ns = 1_700_000_001_000_000_000,
			shard_key    = 0x01,
			kind         = .Span,
			severity     = 21, // ERROR
		},
		transmute([]u8)string(`{"service":"payments","http.status":502}`),
	)

	sv := query.selection_init(batch.capacity)
	defer query.selection_destroy(&sv)

	matched := query.filter_time_and_severity(
		&batch,
		1_700_000_000_000_000_000,
		1_700_000_002_000_000_000,
		17,
		&sv,
	)

	header := storage.segment_header_make(u64(batch.count), batch.min_ts_ns, batch.max_ts_ns)

	fmt.printfln(
		"kiba-engine ready | rows=%d matched=%d header_bytes=%d valid=%v",
		batch.count,
		matched,
		size_of(storage.Segment_Header),
		storage.segment_header_valid(header),
	)
}
