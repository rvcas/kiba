package batch

// Event_Kind identifies the high-level observability signal stored in a row.
Event_Kind :: enum u8 {
	Unknown = 0,
	Log     = 1,
	Span    = 2,
	Metric  = 3,
	Event   = 4,
}

// Event_Envelope holds the strongly typed, fixed-width fields every event carries.
Event_Envelope :: struct {
	timestamp_ns: i64,
	shard_key:    u64,
	kind:         Event_Kind,
	severity:     u8,
	trace_id:     [16]u8,
	span_id:      [8]u8,
}

// Event_Batch is a Struct-of-Arrays (SoA) columnar write/scan batch.
//
// Typed envelope fields live in dense, contiguous arrays for cache-line and
// SIMD-friendly scanning, while schema-less payloads are packed into a single
// flat byte arena with zero per-event heap allocations.
Event_Batch :: struct {
	count:           u32,
	capacity:        u32,

	// Hot typed envelope columns.
	timestamps_ns:   []i64,
	shard_keys:      []u64,
	kinds:           []Event_Kind,
	severities:      []u8,
	trace_ids:       [][16]u8,
	span_ids:        [][8]u8,

	// Schema-less payload index & flat backing arena.
	payload_offsets: []u32,
	payload_lengths: []u32,
	payload_arena:   [dynamic]u8,

	// Maintained incrementally for O(1) time-range pruning.
	min_ts_ns:       i64,
	max_ts_ns:       i64,
}

batch_init :: proc(capacity: u32, initial_payload_bytes: int = 64 * 1024, allocator := context.allocator) -> Event_Batch {
	cap_int := int(capacity)
	return Event_Batch {
		count           = 0,
		capacity        = capacity,
		timestamps_ns   = make([]i64, cap_int, allocator),
		shard_keys      = make([]u64, cap_int, allocator),
		kinds           = make([]Event_Kind, cap_int, allocator),
		severities      = make([]u8, cap_int, allocator),
		trace_ids       = make([][16]u8, cap_int, allocator),
		span_ids        = make([][8]u8, cap_int, allocator),
		payload_offsets = make([]u32, cap_int, allocator),
		payload_lengths = make([]u32, cap_int, allocator),
		payload_arena   = make([dynamic]u8, 0, initial_payload_bytes, allocator),
		min_ts_ns       = max(i64),
		max_ts_ns       = min(i64),
	}
}

batch_destroy :: proc(b: ^Event_Batch, allocator := context.allocator) {
	delete(b.timestamps_ns, allocator)
	delete(b.shard_keys, allocator)
	delete(b.kinds, allocator)
	delete(b.severities, allocator)
	delete(b.trace_ids, allocator)
	delete(b.span_ids, allocator)
	delete(b.payload_offsets, allocator)
	delete(b.payload_lengths, allocator)
	delete(b.payload_arena)
	b^ = {}
}

// batch_reset clears the batch for reuse without releasing backing memory.
batch_reset :: proc(b: ^Event_Batch) {
	b.count = 0
	clear(&b.payload_arena)
	b.min_ts_ns = max(i64)
	b.max_ts_ns = min(i64)
}

// batch_append appends a single typed envelope and schema-less payload slice.
// Returns false if the batch is at row capacity.
batch_append :: proc(b: ^Event_Batch, env: Event_Envelope, payload: []u8) -> bool {
	if b.count >= b.capacity {
		return false
	}
	if u64(len(payload)) > u64(max(u32)) || u64(len(b.payload_arena))+u64(len(payload)) > u64(max(u32)) {
		return false
	}

	idx := int(b.count)
	b.timestamps_ns[idx] = env.timestamp_ns
	b.shard_keys[idx] = env.shard_key
	b.kinds[idx] = env.kind
	b.severities[idx] = env.severity
	b.trace_ids[idx] = env.trace_id
	b.span_ids[idx] = env.span_id

	offset := u32(len(b.payload_arena))
	if len(payload) > 0 {
		append(&b.payload_arena, ..payload)
	}
	b.payload_offsets[idx] = offset
	b.payload_lengths[idx] = u32(len(payload))

	if env.timestamp_ns < b.min_ts_ns {
		b.min_ts_ns = env.timestamp_ns
	}
	if env.timestamp_ns > b.max_ts_ns {
		b.max_ts_ns = env.timestamp_ns
	}

	b.count += 1
	return true
}

// batch_payload returns a zero-copy view of the schema-less payload for row idx.
batch_payload :: proc(b: ^Event_Batch, idx: u32) -> []u8 {
	assert(idx < b.count)
	start := int(b.payload_offsets[idx])
	end := start + int(b.payload_lengths[idx])
	return b.payload_arena[start:end]
}
