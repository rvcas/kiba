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

func TestRingRF2DisjointReadMasksAndFailover(t *testing.T) {
	ring := NewRing(3, 2)
	if ring.ReplicationFactor() != 2 || ring.WriteQuorum() != 1 {
		t.Fatalf("unexpected ring params: rf=%d w=%d", ring.ReplicationFactor(), ring.WriteQuorum())
	}

	// 1. All 3 healthy -> union of ReadMasks must cover all 64 bits with zero overlap!
	masks, err := ring.ReadMasks([]bool{true, true, true})
	if err != nil {
		t.Fatalf("ReadMasks all-healthy failed: %v", err)
	}
	var union uint64
	for i, m := range masks {
		if m == 0 {
			t.Fatalf("shard %d assigned zero primary vbuckets", i)
		}
		if union&m != 0 {
			t.Fatalf("overlapping vbucket masks: shard %d mask=%x union=%x", i, m, union)
		}
		union |= m
	}
	if union != ^uint64(0) {
		t.Fatalf("union did not cover all 64 vbuckets: %x", union)
	}

	// 2. Kill ANY 1 of the 3 shards -> remaining 2 shards must STILL cover all 64 vbuckets with zero overlap!
	for dead := 0; dead < 3; dead++ {
		healthy := []bool{true, true, true}
		healthy[dead] = false
		fm, err := ring.ReadMasks(healthy)
		if err != nil {
			t.Fatalf("ReadMasks with shard %d dead failed: %v", dead, err)
		}
		if fm[dead] != 0 {
			t.Fatalf("dead shard %d assigned mask %x", dead, fm[dead])
		}
		var fu uint64
		for i, m := range fm {
			if fu&m != 0 {
				t.Fatalf("overlap on failover (dead=%d): shard %d", dead, i)
			}
			// Every assigned bit must actually be owned (primary or replica) by shard i.
			if m&^ring.OwnedMask(i) != 0 {
				t.Fatalf("shard %d assigned vbuckets it does not own", i)
			}
			fu |= m
		}
		if fu != ^uint64(0) {
			t.Fatalf("failover union (dead=%d) missed vbuckets: %x", dead, fu)
		}
	}

	// 3. Kill 2 of 3 shards on RF=2 -> must fail cleanly (quorum lost!).
	if _, err := ring.ReadMasks([]bool{true, false, false}); err == nil {
		t.Fatalf("expected error when 2 of 3 RF=2 shards are dead")
	}
}

func TestRingScaleOutMinimalMovement(t *testing.T) {
	r2 := NewRing(2, 1)
	r3 := NewRing(3, 1)
	moved := 0
	for vb := 0; vb < NumVBuckets; vb++ {
		if r2.Replicas(uint8(vb))[0] != r3.Replicas(uint8(vb))[0] {
			moved++
		}
	}
	// JumpHash guarantees ~1/3 (~21/64) vbuckets move when scaling 2 -> 3!
	if moved < 10 || moved > 32 {
		t.Fatalf("expected ~21/64 vbuckets moved on 2->3 scale, got %d", moved)
	}
}
