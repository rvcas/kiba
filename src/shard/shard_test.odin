package shard

import "core:os"
import "core:testing"
import "../batch"
import "../query"

@(test)
test_shard_wal_crash_recovery_and_torn_tail :: proc(t: ^testing.T) {
	tmp_dir, derr := os.make_directory_temp("", "kiba-wal-test-*", context.allocator)
	testing.expect(t, derr == nil, "make_directory_temp must succeed")
	defer {
		_ = os.remove_all(tmp_dir)
		delete(tmp_dir)
	}

	opts := shard_options_default()
	opts.memtable_max_rows = 128
	opts.sync_mode = .Batch
	opts.write_opts.granule_rows = 32

	pb := batch.payload_builder_init()
	defer batch.payload_builder_destroy(&pb)

	// 1. Open shard and ingest 50 rows into WAL + hot memtable (no flush yet).
	{
		s, _, ok := shard_open(tmp_dir, opts)
		testing.expect(t, ok, "initial shard_open must succeed")
		defer shard_close(&s)

		for i := 0; i < 50; i += 1 {
			batch.payload_builder_reset(&pb)
			batch.payload_put_str(&pb, "service", "checkout" if (i % 2 == 0) else "payments")
			batch.payload_put_i64(&pb, "latency_ms", i64(100 + i * 10))
			ok_app := shard_append(
				&s,
				batch.Event_Envelope{
					timestamp_ns = i64(10_000 + i * 100),
					shard_key    = u64(i),
					kind         = .Log,
					severity     = u8(21 if (i % 5 == 0) else 9),
				},
				batch.payload_builder_bytes(&pb),
			)
			testing.expect(t, ok_app, "shard_append must succeed")
		}

		// Hot memtable must be immediately queryable before any segment flush.
		hot_q := shard_scan(
			&s,
			query.Segment_Filter{
				has_min_severity  = true,
				min_severity      = 17,
				has_str_eq        = true,
				str_col           = "service",
				str_val           = "checkout",
			},
		)
		testing.expect_value(t, hot_q.rows_matched, u64(5)) // i = 0, 10, 20, 30, 40
		testing.expect_value(t, hot_q.memtable_rows_scanned, u64(50))
	}

	// 2. Simulate crash: append 11 torn garbage bytes to wal.kwal + leave an orphaned .tmp segment file.
	wal_path := join_path(tmp_dir, "wal.kwal")
	defer delete(wal_path)
	wf, werr := os.open(wal_path, {.Write, .Append})
	testing.expect(t, werr == nil, "open wal for torn-tail simulation")
	garbage := [11]u8{'K', 'F', 'R', 'M', 0xFF, 0x00, 0x12, 0x34, 0x56, 0x78, 0x9A}
	_, _ = os.write(wf, garbage[:])
	_ = os.close(wf)

	orphan_path := join_path(tmp_dir, "seg_00000099_L0_1_2.kseg.tmp")
	defer delete(orphan_path)
	_ = os.write_entire_file(orphan_path, garbage[:])

	// 3. Reopen shard: must replay all 50 intact rows, truncate torn WAL tail, and delete orphaned .tmp.
	{
		s, info, ok := shard_open(tmp_dir, opts)
		testing.expect(t, ok, "recovery shard_open must succeed")
		defer shard_close(&s)

		testing.expect_value(t, info.wal_replay.rows_replayed, u64(50))
		testing.expect(t, info.wal_replay.truncated_tail, "torn trailing WAL bytes must be detected and truncated")
		testing.expect_value(t, s.memtable.count, u32(50))

		// Verify orphaned .tmp file was cleaned up.
		_, stat_err := os.stat(orphan_path, context.allocator)
		testing.expect(t, stat_err != nil, "orphaned .tmp file must be removed on shard_open")

		// Verify all 50 recovered rows are intact and subsequent writes + flush succeed cleanly.
		batch.payload_builder_reset(&pb)
		batch.payload_put_str(&pb, "service", "checkout")
		batch.payload_put_i64(&pb, "latency_ms", 999)
		testing.expect(
			t,
			shard_append(
				&s,
				batch.Event_Envelope{timestamp_ns = 99_999, kind = .Log, severity = 21},
				batch.payload_builder_bytes(&pb),
			),
			"append after torn-tail recovery must succeed",
		)
		testing.expect(t, shard_flush(&s), "flush after recovery must succeed")

		st := shard_stats(&s)
		testing.expect_value(t, st.memtable_rows, u64(0))
		testing.expect_value(t, st.l0_count, u32(1))
		testing.expect_value(t, st.total_segment_rows, u64(51))
	}
}

@(test)
test_shard_auto_flush_mmap_pruning_compaction_and_ttl :: proc(t: ^testing.T) {
	tmp_dir, derr := os.make_directory_temp("", "kiba-shard-test-*", context.allocator)
	testing.expect(t, derr == nil, "make_directory_temp must succeed")
	defer {
		_ = os.remove_all(tmp_dir)
		delete(tmp_dir)
	}

	opts := shard_options_default()
	opts.memtable_max_rows = 64
	opts.sync_mode = .Flush
	opts.write_opts.granule_rows = 16
	opts.write_opts.promote_pct = 20

	pb := batch.payload_builder_init()
	defer batch.payload_builder_destroy(&pb)

	needle_trace: [16]u8 = {9, 8, 7, 6, 5, 4, 3, 2, 1, 0, 1, 2, 3, 4, 5, 6}

	expected_checkout_count: u64 = 0
	expected_checkout_sum: i64 = 0
	expected_checkout_max: i64 = 0
	expected_window_matches: u64 = 0

	// Ingest 280 rows -> 4 auto-flushed L0 segments (256 rows) + 24 hot memtable rows.
	{
		s, _, ok := shard_open(tmp_dir, opts)
		testing.expect(t, ok, "shard_open must succeed")
		defer shard_close(&s)

		for i := 0; i < 280; i += 1 {
			ts := i64(1_000_000 + i * 1000)
			svc := "checkout" if (i % 4 == 0) else ("payments" if (i % 4 == 1) else "search")
			sev := u8(21 if (i % 8 == 0) else 9)
			lat := i64(50 + (i % 10) * 40)

			tid: [16]u8
			if i == 150 {
				tid = needle_trace
			}

			batch.payload_builder_reset(&pb)
			batch.payload_put_str(&pb, "service", svc)
			batch.payload_put_i64(&pb, "latency_ms", lat)
			if i == 100 {
				batch.payload_put_str(&pb, "rare_key", "survives-compaction")
			}

			testing.expect(
				t,
				shard_append(
					&s,
					batch.Event_Envelope{
						timestamp_ns = ts,
						shard_key    = u64(i % 8),
						kind         = .Span,
						severity     = sev,
						trace_id     = tid,
					},
					batch.payload_builder_bytes(&pb),
				),
				"shard_append must succeed",
			)

			if svc == "checkout" {
				expected_checkout_count += 1
				expected_checkout_sum += lat
				if lat > expected_checkout_max {
					expected_checkout_max = lat
				}
			}
			// Time window covers only L0 segment #2 (rows 64..127 -> ts 1_064_000..1_127_000).
			if ts >= 1_064_000 && ts <= 1_127_000 && sev >= 17 && svc == "checkout" && lat > 200 {
				expected_window_matches += 1
			}
		}

		st := shard_stats(&s)
		testing.expect_value(t, st.l0_count, u32(4))
		testing.expect_value(t, st.l1_count, u32(0))
		testing.expect_value(t, st.total_segment_rows, u64(256))
		testing.expect_value(t, st.memtable_rows, u64(24))

		// 1. Segment-level pruning: query covering only segment #2 must prune the other 3 segments!
		q_win := shard_scan(
			&s,
			query.Segment_Filter{
				has_time_range    = true,
				start_ns          = 1_064_000,
				end_ns            = 1_127_000,
				has_min_severity  = true,
				min_severity      = 17,
				has_str_eq        = true,
				str_col           = "service",
				str_val           = "checkout",
				has_i64_gt        = true,
				i64_col           = "latency_ms",
				i64_min_exclusive = 200,
			},
		)
		testing.expect_value(t, q_win.rows_matched, expected_window_matches)
		testing.expect_value(t, q_win.segments_pruned, u32(3))
		testing.expect_value(t, q_win.segments_scanned, u32(1))
		testing.expect_value(t, q_win.memtable_rows_scanned, u64(0)) // pruned by memtable min/max ts!

		// 2. Unified hot+cold group-by across 4 mmap'd L0 segments + 24 hot memtable rows.
		agg1, aok1 := shard_group_by_str_dict(&s, "service", "latency_ms")
		defer query.dict_group_agg_destroy(&agg1)
		testing.expect(t, aok1, "unified shard group-by must succeed")
		for name, gi in agg1.group_names {
			if name == "checkout" {
				testing.expect_value(t, agg1.counts[gi], expected_checkout_count)
				testing.expect_value(t, agg1.sums[gi], expected_checkout_sum)
				testing.expect_value(t, agg1.maxs[gi], expected_checkout_max)
			}
		}

		// 3. Compact 4 L0 segments -> 1 globally sorted L1 segment!
		compacted, cok := shard_compact_l0(&s)
		testing.expect(t, cok, "shard_compact_l0 must succeed")
		testing.expect_value(t, compacted, 4)

		st_after := shard_stats(&s)
		testing.expect_value(t, st_after.l0_count, u32(0))
		testing.expect_value(t, st_after.l1_count, u32(1))
		testing.expect_value(t, st_after.total_segment_rows, u64(256))
		testing.expect_value(t, st_after.memtable_rows, u64(24))

		// Verify trace needle, rare sparse-tail attribute, and group-by all survive compaction losslessly!
		q_trace := shard_scan(&s, query.Segment_Filter{has_trace_id = true, trace_id = needle_trace})
		testing.expect_value(t, q_trace.rows_matched, u64(1))

		q_rare := shard_scan(&s, query.Segment_Filter{has_str_eq = true, str_col = "rare_key", str_val = "survives-compaction"})
		testing.expect_value(t, q_rare.rows_matched, u64(1))

		agg2, aok2 := shard_group_by_str_dict(&s, "service", "latency_ms")
		defer query.dict_group_agg_destroy(&agg2)
		testing.expect(t, aok2, "post-compaction group-by must succeed")
		for name, gi in agg2.group_names {
			if name == "checkout" {
				testing.expect_value(t, agg2.counts[gi], expected_checkout_count)
				testing.expect_value(t, agg2.sums[gi], expected_checkout_sum)
				testing.expect_value(t, agg2.maxs[gi], expected_checkout_max)
			}
		}
	}

	// 4. Cold restart from disk -> verify L1 segment mmaps cleanly, 24 WAL rows recover, and O(1) TTL drops old L1.
	{
		s, info, ok := shard_open(tmp_dir, opts)
		testing.expect(t, ok, "cold reopen after compaction must succeed")
		defer shard_close(&s)

		testing.expect_value(t, info.segments_loaded, u32(1))
		testing.expect_value(t, info.wal_replay.rows_replayed, u64(24))

		// Flush the 24 newer rows (ts 1_256_000..1_279_000) into a new L0 segment.
		testing.expect(t, shard_flush(&s), "flush of remaining 24 rows must succeed")
		testing.expect_value(t, len(s.segments), 2)

		// O(1) TTL drop: drop every segment with max_ts_ns < 1_256_000 -> drops L1, keeps newest L0!
		dropped, freed := shard_drop_before(&s, 1_256_000)
		testing.expect_value(t, dropped, u32(1))
		testing.expect(t, freed > 0, "dropping old segment must report freed bytes")
		testing.expect_value(t, len(s.segments), 1)
		testing.expect_value(t, s.segments[0].reader.header.row_count, u64(24))
	}
}

@(test)
test_manifest_orphan_cleanup_prune_and_chunked_export :: proc(t: ^testing.T) {
	tmp_dir, derr := os.make_directory_temp("", "kiba-manifest-test-*", context.allocator)
	testing.expect(t, derr == nil, "make_directory_temp must succeed")
	defer {
		_ = os.remove_all(tmp_dir)
		delete(tmp_dir)
	}

	opts := shard_options_default()
	opts.memtable_max_rows = 4096
	opts.sync_mode = .Flush
	opts.write_opts.granule_rows = 64

	pb := batch.payload_builder_init()
	defer batch.payload_builder_destroy(&pb)

	TOTAL_ROWS :: 2150
	// 1. Ingest > 2,000 rows, flush to MANIFEST-tracked .kseg, verify chunked export & digests.
	{
		s, _, ok := shard_open(tmp_dir, opts)
		testing.expect(t, ok, "shard_open must succeed")
		defer shard_close(&s)

		for i := 0; i < TOTAL_ROWS; i += 1 {
			batch.payload_builder_reset(&pb)
			batch.payload_put_str(&pb, "service", "alpha" if (i % 2 == 0) else "beta")
			batch.payload_put_i64(&pb, "seq", i64(i))
			testing.expect(
				t,
				shard_append(
					&s,
					batch.Event_Envelope{
						timestamp_ns = i64(10_000_000 + i * 1000),
						shard_key    = u64(i * 13 + 7),
						kind         = .Log,
						severity     = 9,
					},
					batch.payload_builder_bytes(&pb),
				),
				"shard_append must succeed",
			)
		}
		testing.expect(t, shard_flush(&s), "shard_flush must succeed")

		digests := shard_vbucket_digests(&s)
		total_digest_rows: u64 = 0
		for d in digests {
			total_digest_rows += u64(d.row_count)
		}
		testing.expect_value(t, total_digest_rows, u64(TOTAL_ROWS))

		// Paginated chunked export with max_rows = 300 must emit all TOTAL_ROWS without loss.
		all_mask := ~u64(0)
		buf := make([dynamic]u8)
		defer delete(buf)
		skip: u64 = 0
		exported_total: u64 = 0
		chunks := 0
		for {
			emitted, has_more, eok := shard_export_vbuckets_chunk(&s, all_mask, skip, 16 * 1024 * 1024, 300, &buf)
			testing.expect(t, eok, "shard_export_vbuckets_chunk must succeed")
			if emitted == 0 {
				break
			}
			exported_total += u64(emitted)
			skip += u64(emitted)
			chunks += 1
			if !has_more {
				break
			}
		}
		testing.expect_value(t, exported_total, u64(TOTAL_ROWS))
		testing.expect(t, chunks >= 8, "expected multiple chunks when exporting 2150 rows at max_rows=300")

		// Prune keeping only even vbuckets (0x5555555555555555) and check remaining rows match digest sum.
		keep_mask: u64 = 0x5555555555555555
		expected_kept: u64 = 0
		expected_pruned: u64 = 0
		for vb := 0; vb < len(digests); vb += 1 {
			if (keep_mask & (u64(1) << u64(vb))) != 0 {
				expected_kept += u64(digests[vb].row_count)
			} else {
				expected_pruned += u64(digests[vb].row_count)
			}
		}
		pruned, pok := shard_prune_vbuckets(&s, keep_mask)
		testing.expect(t, pok, "shard_prune_vbuckets must succeed")
		testing.expect_value(t, pruned, expected_pruned)
		testing.expect_value(t, shard_stats(&s).total_segment_rows, expected_kept)
	}

	// 2. Plant orphan .kseg and .kseg.tmp files not listed in MANIFEST -> reopen must remove both.
	orphan_kseg := join_path(tmp_dir, "seg_00009999_L0_1_2.kseg")
	defer delete(orphan_kseg)
	orphan_tmp := join_path(tmp_dir, "seg_00009998_L0_1_2.kseg.tmp")
	defer delete(orphan_tmp)
	dummy := [8]u8{1, 2, 3, 4, 5, 6, 7, 8}
	testing.expect(t, os.write_entire_file(orphan_kseg, dummy[:]) == nil, "write orphan kseg")
	testing.expect(t, os.write_entire_file(orphan_tmp, dummy[:]) == nil, "write orphan tmp")

	{
		s, info, ok := shard_open(tmp_dir, opts)
		testing.expect(t, ok, "reopen with MANIFEST and orphans must succeed")
		defer shard_close(&s)

		_, e1 := os.stat(orphan_kseg, context.allocator)
		_, e2 := os.stat(orphan_tmp, context.allocator)
		testing.expect(t, e1 != nil, "orphan .kseg not in MANIFEST must be cleaned up")
		testing.expect(t, e2 != nil, "orphan .kseg.tmp must be cleaned up")
		testing.expect_value(t, info.segments_loaded, u32(1))

		// Verify kept rows persisted intact via MANIFEST.
		digests := shard_vbucket_digests(&s)
		keep_mask: u64 = 0x5555555555555555
		for vb := 0; vb < len(digests); vb += 1 {
			if (keep_mask & (u64(1) << u64(vb))) == 0 {
				testing.expect_value(t, u64(digests[vb].row_count), u64(0))
			}
		}
		testing.expect(t, shard_stats(&s).total_segment_rows > 0, "kept rows must survive reopen")
	}
}
