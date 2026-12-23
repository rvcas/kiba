package query

import "../batch"

// Selection_Vector stores matching row indices for late-materialization execution.
Selection_Vector :: struct {
	indices: []u32,
	count:   u32,
}

selection_init :: proc(capacity: u32, allocator := context.allocator) -> Selection_Vector {
	return Selection_Vector {
		indices = make([]u32, int(capacity), allocator),
		count   = 0,
	}
}

selection_destroy :: proc(sv: ^Selection_Vector, allocator := context.allocator) {
	delete(sv.indices, allocator)
	sv^ = {}
}

// filter_time_and_severity scans contiguous typed columns in a single pass,
// writing matching row indices into out.
filter_time_and_severity :: proc(
	b: ^batch.Event_Batch,
	start_ns: i64,
	end_ns: i64,
	min_severity: u8,
	out: ^Selection_Vector,
) -> u32 {
	out.count = 0
	if b.count == 0 {
		return 0
	}

	// Fast-path batch-level zone-map pruning.
	if b.max_ts_ns < start_ns || b.min_ts_ns > end_ns {
		return 0
	}

	n := int(b.count)
	ts := b.timestamps_ns[:n]
	sev := b.severities[:n]
	dst := out.indices

	matched := u32(0)
	dst_cap := u32(len(dst))
	for i := 0; i < n; i += 1 {
		t := ts[i]
		if t >= start_ns && t <= end_ns && sev[i] >= min_severity {
			if matched >= dst_cap {
				break
			}
			dst[matched] = u32(i)
			matched += 1
		}
	}

	out.count = matched
	return matched
}

// count_by_severity aggregates row counts per u8 severity bucket over a selection vector.
count_by_severity :: proc(b: ^batch.Event_Batch, sv: ^Selection_Vector) -> [256]u64 {
	counts: [256]u64
	sev := b.severities
	indices := sv.indices[:sv.count]
	for idx in indices {
		counts[sev[idx]] += 1
	}
	return counts
}
