package shard

import "testing"

func TestJumpHashDeterministicAndBounded(t *testing.T) {
	const buckets = 16
	counts := make([]int, buckets)

	for i := uint64(0); i < 10_000; i++ {
		h1 := JumpHash(i, buckets)
		h2 := JumpHash(i, buckets)
		if h1 != h2 {
			t.Fatalf("non-deterministic bucket for key %d: %d vs %d", i, h1, h2)
		}
		if h1 < 0 || h1 >= buckets {
			t.Fatalf("bucket %d out of range [0, %d)", h1, buckets)
		}
		counts[h1]++
	}

	for bucket, c := range counts {
		if c == 0 {
			t.Fatalf("bucket %d received zero keys across 10,000 samples", bucket)
		}
	}
}

func TestJumpHashEdgeCases(t *testing.T) {
	if got := JumpHash(12345, 0); got != 0 {
		t.Fatalf("expected 0 for 0 buckets, got %d", got)
	}
	if got := JumpHash(12345, 1); got != 0 {
		t.Fatalf("expected 0 for 1 bucket, got %d", got)
	}
}
