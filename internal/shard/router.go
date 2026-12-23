package shard

import "fmt"

// NumVBuckets is the fixed number of virtual buckets (64, fitting cleanly into a single u64 bitmask).
const NumVBuckets = 64

// JumpHash maps a 64-bit key deterministically into [0, numBuckets)
// using Lamping & Veach's Jump Consistent Hash with O(ln N) time and zero allocations.
func JumpHash(key uint64, numBuckets int) int {
	if numBuckets <= 1 {
		return 0
	}

	var b int64 = -1
	var j int64 = 0
	for j < int64(numBuckets) {
		b = j
		key = key*2862933555777941757 + 1
		j = int64(float64(b+1) * (float64(int64(1)<<31) / float64((key>>33)+1)))
	}
	return int(b)
}

// VBucket maps any 64-bit shard key deterministically to a virtual bucket in [0, 64).
// Uses SplitMix64 mixing so it matches Odin's storage.vbucket_of bit-for-bit.
func VBucket(shardKey uint64) uint8 {
	z := shardKey
	z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9
	z = (z ^ (z >> 27)) * 0x94d049bb133111eb
	z = z ^ (z >> 31)
	return uint8(z & 63)
}

// Ring maps 64 fixed virtual buckets deterministically onto N physical shards with
// replication factor RF (clamped to [1, N]), enabling minimal-movement scale-out
// and zero-double-counting failover reads.
type Ring struct {
	numShards int
	rf        int
	replicas  [NumVBuckets][]int
	ownedMask []uint64
	primMask  []uint64
}

func NewRing(numShards, replicationFactor int) *Ring {
	if numShards < 1 {
		numShards = 1
	}
	rf := replicationFactor
	if rf < 1 {
		rf = 1
	}
	if rf > numShards {
		rf = numShards
	}

	r := &Ring{
		numShards: numShards,
		rf:        rf,
		ownedMask: make([]uint64, numShards),
		primMask:  make([]uint64, numShards),
	}

	for vb := 0; vb < NumVBuckets; vb++ {
		primary := JumpHash(uint64(vb), numShards)
		reps := make([]int, rf)
		for k := 0; k < rf; k++ {
			node := (primary + k) % numShards
			reps[k] = node
			r.ownedMask[node] |= uint64(1) << uint(vb)
		}
		r.primMask[primary] |= uint64(1) << uint(vb)
		r.replicas[vb] = reps
	}
	return r
}

func (r *Ring) NumShards() int         { return r.numShards }
func (r *Ring) ReplicationFactor() int { return r.rf }

// WriteQuorum returns the minimum replica acknowledgments required per virtual bucket.
// RF=1 -> 1, RF=2 -> 1 (survives 1 node failure for both reads & writes), RF=3 -> 2 (majority quorum).
func (r *Ring) WriteQuorum() int {
	if r.rf <= 2 {
		return 1
	}
	return (r.rf / 2) + 1
}

// Replicas returns the ordered, distinct physical shard indices owning virtual bucket vb.
func (r *Ring) Replicas(vb uint8) []int {
	return r.replicas[vb&63]
}

// OwnedMask returns the 64-bit bitmask of all virtual buckets (primary + replicas) owned by nodeIdx.
func (r *Ring) OwnedMask(nodeIdx int) uint64 {
	if nodeIdx < 0 || nodeIdx >= r.numShards {
		return 0
	}
	return r.ownedMask[nodeIdx]
}

// PrimaryMask returns the 64-bit bitmask of virtual buckets where nodeIdx is the primary owner.
func (r *Ring) PrimaryMask(nodeIdx int) uint64 {
	if nodeIdx < 0 || nodeIdx >= r.numShards {
		return 0
	}
	return r.primMask[nodeIdx]
}

// ReadMasks assigns every virtual bucket [0..64) to its first healthy replica, producing
// a mathematically disjoint per-node bitmask partition (every vbucket read exactly once).
// Returns an error if any virtual bucket has zero healthy replicas.
func (r *Ring) ReadMasks(healthy []bool) ([]uint64, error) {
	if len(healthy) != r.numShards {
		return nil, fmt.Errorf("healthy slice length %d != shard count %d", len(healthy), r.numShards)
	}
	masks := make([]uint64, r.numShards)
	for vb := 0; vb < NumVBuckets; vb++ {
		assigned := false
		for _, node := range r.replicas[vb] {
			if healthy[node] {
				masks[node] |= uint64(1) << uint(vb)
				assigned = true
				break
			}
		}
		if !assigned {
			return nil, fmt.Errorf("insufficient healthy replicas for virtual bucket %d (replicas=%v)", vb, r.replicas[vb])
		}
	}
	return masks, nil
}
