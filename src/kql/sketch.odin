package kql

import "core:math"

// Log_Sketch is a fixed-memory, L1-resident, mergeable IEEE-754 bit-shift logarithmic histogram
// for streaming p50 / p95 / p99 / p999 quantiles with zero heap allocations and zero math.log calls.
//
// Range: [2^-10 (~0.00097), 2^54 (~1.8e16)) -> 64 powers of 2 * 32 sub-buckets = 2,048 buckets (8 KiB).
// Worst-case relative error: <= 1/64 (~1.56%) across 19 orders of magnitude.
// Merge across distributed shards: element-wise u32 bucket addition (auto-vectorizes to AVX2 vpaddd).
SKETCH_SUB_BITS :: 5                     // 32 linear sub-buckets per power of 2
SKETCH_EXP_MIN  :: u64(1023 - 10)        // biased IEEE-754 exponent for 2^-10
SKETCH_EXP_SPAN :: 64                    // covers 2^-10 .. 2^54
SKETCH_BUCKETS  :: SKETCH_EXP_SPAN * (1 << SKETCH_SUB_BITS) // 2048
SKETCH_BASE_BITS :: SKETCH_EXP_MIN << 52
SKETCH_SHIFT    :: 52 - SKETCH_SUB_BITS  // 47

Log_Sketch :: struct {
	count:      u64,
	zero_count: u64, // values <= 2^-10 (including 0 and negatives clamped for latency/size metrics)
	over_count: u64, // values >= 2^54
	min_val:    f64,
	max_val:    f64,
	buckets:    [SKETCH_BUCKETS]u32,
}

sketch_init :: #force_inline proc() -> Log_Sketch {
	return Log_Sketch{}
}

// sketch_add inserts a sample in ~2 nanoseconds using a single IEEE-754 bit subtraction & shift.
// Non-finite samples (NaN, +/-Inf) are ignored so quantiles and min/max stay well-defined.
sketch_add :: #force_inline proc(s: ^Log_Sketch, val: f64) {
	bits := transmute(u64)val
	if (bits & 0x7FF0_0000_0000_0000) == 0x7FF0_0000_0000_0000 {
		return
	}
	if s.count == 0 {
		s.min_val = val
		s.max_val = val
	} else {
		if val < s.min_val { s.min_val = val }
		if val > s.max_val { s.max_val = val }
	}
	s.count += 1

	if val <= 0 {
		s.zero_count += 1
		return
	}

	if bits < SKETCH_BASE_BITS {
		s.zero_count += 1
		return
	}

	idx := (bits - SKETCH_BASE_BITS) >> SKETCH_SHIFT
	if idx >= SKETCH_BUCKETS {
		s.over_count += 1
		return
	}
	if s.buckets[idx] < max(u32) {
		s.buckets[idx] += 1
	}
}

// sketch_merge losslessly merges src into dst (for parallel/multi-shard scatter-gather).
sketch_merge :: proc(dst: ^Log_Sketch, src: ^Log_Sketch) {
	if src.count == 0 {
		return
	}
	if dst.count == 0 {
		dst^ = src^
		return
	}
	dst.count += src.count
	dst.zero_count += src.zero_count
	dst.over_count += src.over_count
	if src.min_val < dst.min_val { dst.min_val = src.min_val }
	if src.max_val > dst.max_val { dst.max_val = src.max_val }
	for i := 0; i < SKETCH_BUCKETS; i += 1 {
		sum := u64(dst.buckets[i]) + u64(src.buckets[i])
		dst.buckets[i] = max(u32) if sum > u64(max(u32)) else u32(sum)
	}
}

// sketch_quantile estimates quantile q in [0.0, 1.0] (e.g. 0.50, 0.95, 0.99, 0.999).
sketch_quantile :: proc(s: ^Log_Sketch, q: f64) -> f64 {
	if s.count == 0 {
		return 0
	}
	if q <= 0 {
		return s.min_val
	}
	if q >= 1 {
		return s.max_val
	}

	target := u64(math.ceil(q * f64(s.count)))
	if target < 1 {
		target = 1
	}

	acc := s.zero_count
	if acc >= target {
		if s.max_val <= 0 && s.min_val < s.max_val {
			return s.min_val + q*(s.max_val-s.min_val)
		}
		return s.min_val
	}

	half_step := u64(1) << (SKETCH_SHIFT - 1)
	for i := 0; i < SKETCH_BUCKETS; i += 1 {
		c := u64(s.buckets[i])
		if c == 0 {
			continue
		}
		acc += c
		if acc >= target {
			mid_bits := SKETCH_BASE_BITS + (u64(i) << SKETCH_SHIFT) + half_step
			est := transmute(f64)mid_bits
			if est < s.min_val { return s.min_val }
			if est > s.max_val { return s.max_val }
			return est
		}
	}

	return s.max_val
}
