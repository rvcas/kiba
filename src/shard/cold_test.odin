package shard

import "core:testing"
import "../batch"
import "../storage"

@(test)
test_parse_http_url_and_ranges :: proc(t: ^testing.T) {
	u, ok := parse_http_url("http://127.0.0.1:9200/kiba/cold/")
	testing.expect(t, ok, "expected valid http url")
	testing.expect_value(t, u.host, "127.0.0.1")
	testing.expect_value(t, u.port, 9200)
	testing.expect_value(t, u.base_uri, "/kiba/cold")

	_, bad := parse_http_url("https://s3.amazonaws.com/bucket")
	testing.expect(t, !bad, "https should be rejected (use gateway coldstore bridge)")

	want := make([dynamic]storage.Byte_Range, 0, 4)
	defer delete(want)
	append(&want, storage.Byte_Range{start = 100, end = 200})
	append(&want, storage.Byte_Range{start = 150, end = 250})
	append(&want, storage.Byte_Range{start = 100_000, end = 100_500})
	storage.ranges_sort_and_coalesce(&want)
	testing.expect_value(t, len(want), 2)
	testing.expect_value(t, want[0].start, u64(100))
	testing.expect_value(t, want[0].end, u64(250))

	have := [1]storage.Byte_Range{{start = 120, end = 220}}
	miss := storage.ranges_subtract(want[:], have[:])
	defer delete(miss)
	testing.expect_value(t, len(miss), 3)
	testing.expect_value(t, miss[0].start, u64(100))
	testing.expect_value(t, miss[0].end, u64(120))
	testing.expect_value(t, miss[1].start, u64(220))
	testing.expect_value(t, miss[1].end, u64(250))
}

@(test)
test_kmeta_roundtrip_and_needed_ranges :: proc(t: ^testing.T) {
	b := batch.batch_init(16384, 16384 * 64)
	defer batch.batch_destroy(&b)
	pb := batch.payload_builder_init()
	defer batch.payload_builder_destroy(&pb)

	for i := 0; i < 16384; i += 1 {
		batch.payload_builder_reset(&pb)
		svc := "alpha" if i < 8192 else "beta"
		batch.payload_put_str(&pb, "service", svc)
		batch.payload_put_i64(&pb, "latency_ms", i64(i % 500))
		_ = batch.batch_append(&b, batch.Event_Envelope{
			timestamp_ns = 1_700_000_000_000_000_000 + i64(i)*1_000_000,
			shard_key    = u64(i + 1),
			kind         = .Log,
			severity     = 9,
		}, batch.payload_builder_bytes(&pb))
	}

	raw, _ := storage.segment_encode_batch(&b, storage.write_options_default())
	defer delete(raw)

	meta, mok := storage.segment_extract_cold_meta(raw[:])
	defer delete(meta)
	testing.expect(t, mok, "segment_extract_cold_meta failed")
	testing.expect(t, len(meta) < len(raw), "expected .kmeta strictly smaller than full .kseg")

	fsz, chunks, pok := storage.kmeta_parse(meta[:])
	defer delete(chunks)
	testing.expect(t, pok, "kmeta_parse failed")
	testing.expect_value(t, fsz, u64(len(raw)))
	testing.expect(t, len(chunks) > 4, "expected multiple metadata chunks")

	r, rok := storage.segment_open(raw[:], false, false)
	testing.expect(t, rok, "segment_open failed")
	grans := [1]u32{1}
	cols := [1]u32{0}
	ranges := storage.segment_needed_ranges(&r, fsz, grans[:], cols[:], false, false)
	defer delete(ranges)
	total_bytes: u64 = 0
	for rg in ranges {
		total_bytes += rg.end - rg.start
	}
	testing.expect(t, total_bytes > 0 && total_bytes < fsz, "expected selective 1-granule range < full file size")
}
