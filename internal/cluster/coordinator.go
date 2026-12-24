// Package cluster implements the stateless Go shard routing and distributed
// scatter-gather query coordinator over multiple Odin kiba-engine shard nodes.
package cluster

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/rvcas/kiba/internal/shard"
	"github.com/rvcas/kiba/internal/wire"
	"github.com/rvcas/kiba/pkg/kplan"
)

const (
	maxIngestChunkBytes = 16 * 1024 * 1024
	maxExportChunkRows  = uint32(50_000)
)

// Coordinator fans out writes via 64 virtual buckets (with replication factor RF)
// and scatter-gathers KPLN/DSL queries across shards with automatic replica failover.
type Coordinator struct {
	clients []*wire.ShardClient
	ring    *shard.Ring
	rebalMu sync.Mutex
}

func NewCoordinator(shardAddrs []string, timeout time.Duration) (*Coordinator, error) {
	return NewCoordinatorWithRF(shardAddrs, 1, timeout)
}

func NewCoordinatorWithRF(shardAddrs []string, replicationFactor int, timeout time.Duration) (*Coordinator, error) {
	if len(shardAddrs) == 0 {
		return nil, errors.New("at least one shard address is required")
	}
	clients := make([]*wire.ShardClient, len(shardAddrs))
	for i, addr := range shardAddrs {
		clients[i] = wire.NewShardClient(strings.TrimSpace(addr), timeout)
	}
	return &Coordinator{
		clients: clients,
		ring:    shard.NewRing(len(clients), replicationFactor),
	}, nil
}

func (c *Coordinator) Close() {
	for _, cl := range c.clients {
		_ = cl.Close()
	}
}

func (c *Coordinator) ShardCount() int        { return len(c.clients) }
func (c *Coordinator) ReplicationFactor() int { return c.ring.ReplicationFactor() }
func (c *Coordinator) Ring() *shard.Ring      { return c.ring }

// Health pings every shard in parallel and returns per-shard health + storage telemetry.
func (c *Coordinator) Health() []wire.ShardHealth {
	return c.HealthWithTimeout(0)
}

// HealthWithTimeout pings every shard in parallel with a bounded per-shard timeout.
func (c *Coordinator) HealthWithTimeout(d time.Duration) []wire.ShardHealth {
	out := make([]wire.ShardHealth, len(c.clients))
	var wg sync.WaitGroup
	for i, cl := range c.clients {
		wg.Add(1)
		go func(idx int, client *wire.ShardClient) {
			defer wg.Done()
			var h wire.ShardHealth
			if d > 0 {
				h, _ = client.PingWithTimeout(d)
			} else {
				h, _ = client.Ping()
			}
			out[idx] = h
		}(i, cl)
	}
	wg.Wait()
	return out
}

// IngestResult reports how many logical events were written, per-shard physical writes,
// and any degraded replica nodes that were skipped while write quorum succeeded.
type IngestResult struct {
	TotalWritten      uint64   `json:"total_written"`
	ReplicatedCopies  uint64   `json:"replicated_copies"`
	ReplicationFactor int      `json:"replication_factor"`
	PerShard          []uint32 `json:"per_shard"`
	DegradedShards    []string `json:"degraded_shards,omitempty"`
}

// ingestEventsChunked sends events to client in frames <= maxIngestChunkBytes so large bursts
// never trip the wire frame limit.
func ingestEventsChunked(client *wire.ShardClient, events []wire.IngestEvent) (uint32, error) {
	if len(events) == 0 {
		return 0, nil
	}
	const rowHeaderSize = 48
	var total uint32
	chunkStart := 0
	chunkBytes := 4
	for i := range events {
		rowEst := rowHeaderSize + 2
		for k, v := range events[i].Attrs {
			rowEst += 2 + len(k) + 1
			switch tv := v.(type) {
			case nil:
			case bool:
				rowEst++
			case int, int64, float64:
				rowEst += 8
			case string:
				rowEst += 4 + len(tv)
			default:
				rowEst += 4 + len(fmt.Sprint(tv))
			}
		}
		if i > chunkStart && chunkBytes+rowEst > maxIngestChunkBytes {
			w, err := client.IngestBatch(events[chunkStart:i])
			if err != nil {
				return total, err
			}
			total += w
			chunkStart = i
			chunkBytes = 4
		}
		chunkBytes += rowEst
	}
	w, err := client.IngestBatch(events[chunkStart:])
	if err != nil {
		return total, err
	}
	return total + w, nil
}

// Ingest partitions events across 64 virtual buckets and streams INGEST_BATCH frames
// in parallel to all RF replica shards per virtual bucket, succeeding whenever every
// written virtual bucket achieves at least WriteQuorum() durable acknowledgments.
func (c *Coordinator) Ingest(events []wire.IngestEvent) (*IngestResult, error) {
	nShards := len(c.clients)
	buckets := make([][]wire.IngestEvent, nShards)
	var touchedVB [shard.NumVBuckets]bool

	for i := range events {
		ev := events[i]
		vb := shard.VBucket(ev.ShardKey)
		touchedVB[vb] = true
		for _, nodeIdx := range c.ring.Replicas(vb) {
			buckets[nodeIdx] = append(buckets[nodeIdx], ev)
		}
	}

	res := &IngestResult{
		TotalWritten:      uint64(len(events)),
		ReplicationFactor: c.ring.ReplicationFactor(),
		PerShard:          make([]uint32, nShards),
	}
	errs := make([]error, nShards)
	nodeOK := make([]bool, nShards)
	var wg sync.WaitGroup

	for i, batch := range buckets {
		if len(batch) == 0 {
			continue
		}
		wg.Add(1)
		go func(idx int, evs []wire.IngestEvent) {
			defer wg.Done()
			written, err := ingestEventsChunked(c.clients[idx], evs)
			if err != nil {
				errs[idx] = fmt.Errorf("shard %s: %w", c.clients[idx].Addr(), err)
				return
			}
			res.PerShard[idx] = written
			nodeOK[idx] = true
		}(i, batch)
	}
	wg.Wait()

	// Verify every touched virtual bucket met write quorum W.
	quorum := c.ring.WriteQuorum()
	for vb := 0; vb < shard.NumVBuckets; vb++ {
		if !touchedVB[vb] {
			continue
		}
		acks := 0
		var firstErr error
		for _, nodeIdx := range c.ring.Replicas(uint8(vb)) {
			if nodeOK[nodeIdx] {
				acks++
			} else if firstErr == nil && errs[nodeIdx] != nil {
				firstErr = errs[nodeIdx]
			}
		}
		if acks < quorum {
			return nil, fmt.Errorf("write quorum (%d) not met for vbucket %d (acks=%d): %w", quorum, vb, acks, firstErr)
		}
	}

	for i := 0; i < nShards; i++ {
		res.ReplicatedCopies += uint64(res.PerShard[i])
		if errs[i] != nil {
			res.DegradedShards = append(res.DegradedShards, c.clients[i].Addr())
		}
	}
	return res, nil
}

// FlushAll flushes every reachable shard's active memtable to an immutable .kseg segment in parallel.
// When RF > 1, requires every virtual bucket to have at least WriteQuorum() flushed replicas.
func (c *Coordinator) FlushAll() error {
	n := len(c.clients)
	errs := make([]error, n)
	okNodes := make([]bool, n)
	var wg sync.WaitGroup
	for i, cl := range c.clients {
		wg.Add(1)
		go func(idx int, client *wire.ShardClient) {
			defer wg.Done()
			if err := client.Flush(); err != nil {
				errs[idx] = fmt.Errorf("shard %s: %w", client.Addr(), err)
				return
			}
			okNodes[idx] = true
		}(i, cl)
	}
	wg.Wait()

	if c.ring.ReplicationFactor() == 1 {
		for _, err := range errs {
			if err != nil {
				return err
			}
		}
		return nil
	}

	quorum := c.ring.WriteQuorum()
	for vb := 0; vb < shard.NumVBuckets; vb++ {
		flushed := 0
		var firstErr error
		for _, nodeIdx := range c.ring.Replicas(uint8(vb)) {
			if okNodes[nodeIdx] {
				flushed++
			} else if firstErr == nil && errs[nodeIdx] != nil {
				firstErr = errs[nodeIdx]
			}
		}
		if flushed < quorum {
			return fmt.Errorf("flush quorum (%d) not met for vbucket %d (flushed=%d): %w", quorum, vb, flushed, firstErr)
		}
	}
	return nil
}

// TierAll offloads eligible immutable .kseg segments to cold object storage across all shards in parallel.
func (c *Coordinator) TierAll(olderThanNS int64, forceAll bool) ([]wire.TierColdResult, error) {
	n := len(c.clients)
	results := make([]wire.TierColdResult, n)
	errs := make([]error, n)
	var wg sync.WaitGroup
	for i, cl := range c.clients {
		wg.Add(1)
		go func(idx int, client *wire.ShardClient) {
			defer wg.Done()
			res, err := client.TierCold(olderThanNS, forceAll)
			if err != nil {
				errs[idx] = fmt.Errorf("shard %s: %w", client.Addr(), err)
				return
			}
			results[idx] = res
		}(i, cl)
	}
	wg.Wait()
	for _, err := range errs {
		if err != nil {
			return results, err
		}
	}
	return results, nil
}

// Fields queries observed-field metadata across all shards in parallel, tolerating unhealthy
// replicas as long as at least one shard responds, and merges/sorts the combined summaries.
func (c *Coordinator) Fields() ([]wire.FieldSummary, error) {
	n := len(c.clients)
	results := make([][]wire.FieldSummary, n)
	errs := make([]error, n)
	var wg sync.WaitGroup
	for i, cl := range c.clients {
		wg.Add(1)
		go func(idx int, client *wire.ShardClient) {
			defer wg.Done()
			fs, err := client.ListFields()
			if err != nil {
				errs[idx] = fmt.Errorf("shard %s: %w", client.Addr(), err)
				return
			}
			results[idx] = fs
		}(i, cl)
	}
	wg.Wait()

	succeeded := 0
	var firstErr error
	for i := range errs {
		if errs[i] == nil {
			succeeded++
		} else if firstErr == nil {
			firstErr = errs[i]
		}
	}
	if succeeded == 0 {
		if firstErr != nil {
			return nil, firstErr
		}
		return []wire.FieldSummary{}, nil
	}

	const maxSamples = 32
	merged := make(map[string]*wire.FieldSummary)
	sampleSeen := make(map[string]map[string]struct{})
	for _, list := range results {
		for _, f := range list {
			cur, ok := merged[f.Name]
			if !ok {
				cp := &wire.FieldSummary{
					Name:         f.Name,
					TypeMask:     f.TypeMask,
					SegmentCount: f.SegmentCount,
					DocCount:     f.DocCount,
				}
				merged[f.Name] = cp
				sampleSeen[f.Name] = make(map[string]struct{}, len(f.Samples))
				cur = cp
			} else {
				cur.TypeMask |= f.TypeMask
				cur.SegmentCount += f.SegmentCount
				cur.DocCount += f.DocCount
			}
			seen := sampleSeen[f.Name]
			for _, sv := range f.Samples {
				if len(cur.Samples) >= maxSamples {
					break
				}
				if _, exists := seen[sv]; !exists {
					seen[sv] = struct{}{}
					cur.Samples = append(cur.Samples, sv)
				}
			}
		}
	}

	out := make([]wire.FieldSummary, 0, len(merged))
	for _, f := range merged {
		f.Types = wire.FieldTypesFromMask(f.TypeMask)
		out = append(out, *f)
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].Name < out[j].Name
	})
	return out, nil
}

// CompactAll triggers L0 -> L1 compaction on every shard in parallel.
func (c *Coordinator) CompactAll() ([]uint32, error) {
	counts := make([]uint32, len(c.clients))
	errs := make([]error, len(c.clients))
	var wg sync.WaitGroup
	for i, cl := range c.clients {
		wg.Add(1)
		go func(idx int, client *wire.ShardClient) {
			defer wg.Done()
			n, err := client.Compact()
			if err != nil {
				errs[idx] = fmt.Errorf("shard %s: %w", client.Addr(), err)
				return
			}
			counts[idx] = n
		}(i, cl)
	}
	wg.Wait()
	for _, err := range errs {
		if err != nil {
			return nil, err
		}
	}
	return counts, nil
}

// RebalanceResult reports telemetry from online virtual-bucket migration and replica repair.
type RebalanceResult struct {
	Status         string `json:"status"`
	ShardsOnline   int    `json:"shards_online"`
	VBucketsCopied int    `json:"vbuckets_copied"`
	RowsCopied     uint64 `json:"rows_copied"`
	RowsPruned     uint64 `json:"rows_pruned"`
}

// DrainResult reports telemetry from draining departing shards prior to scale-down.
type DrainResult struct {
	Status       string `json:"status"`
	TargetShards int    `json:"target_shards"`
	RowsCopied   uint64 `json:"rows_copied"`
	RowsPruned   uint64 `json:"rows_pruned"`
}

func streamVBucketsChunked(src, dst *wire.ShardClient, mask uint64) (uint64, error) {
	if mask == 0 {
		return 0, nil
	}
	var skip uint64
	var totalCopied uint64
	for {
		rawBatch, hasMore, err := src.ExportVBucketsChunk(mask, skip, maxIngestChunkBytes, maxExportChunkRows)
		if err != nil {
			return totalCopied, fmt.Errorf("export vbuckets from %s (skip=%d): %w", src.Addr(), skip, err)
		}
		if len(rawBatch) < 4 {
			return totalCopied, fmt.Errorf("malformed export chunk from %s", src.Addr())
		}
		chunkRows := binary.LittleEndian.Uint32(rawBatch[0:4])
		if chunkRows == 0 {
			break
		}
		written, err := dst.IngestRawBatch(rawBatch)
		if err != nil {
			return totalCopied, fmt.Errorf("import vbuckets into %s: %w", dst.Addr(), err)
		}
		totalCopied += uint64(written)
		skip += uint64(chunkRows)
		if !hasMore {
			break
		}
	}
	return totalCopied, nil
}

func canonicalReplica(vb uint8, owners []int, digests [][shard.NumVBuckets]wire.VBucketDigest) int {
	best := owners[0]
	bd := digests[best][vb]
	for _, idx := range owners[1:] {
		d := digests[idx][vb]
		if d.RowCount > bd.RowCount || (d.RowCount == bd.RowCount && d.MaxTSNS > bd.MaxTSNS) {
			best = idx
			bd = d
		}
	}
	return best
}

func digestBetter(a, b wire.VBucketDigest) bool {
	if a.RowCount != b.RowCount {
		return a.RowCount > b.RowCount
	}
	return a.MaxTSNS > b.MaxTSNS
}

// Rebalance performs single-flight online virtual-bucket migration (for scale-out N -> N+k)
// and digest-driven anti-entropy replica repair (for RF > 1 after node recovery or live writes):
//  1. Flushes all shards and fetches per-vbucket anti-entropy digests.
//  2. Migrates non-owner rows to desired owners via paginated ExportVBucketsChunk -> IngestRawBatch,
//     handling live writes on destination owners cleanly and marking only verified vbuckets safe to prune.
//  3. Repairs divergent RF > 1 owner replicas by pruning stale vbucket copies before streaming canonical data.
//  4. Safely prunes non-owned vbuckets whose desired owners are verified durable.
func (c *Coordinator) Rebalance() (*RebalanceResult, error) {
	c.rebalMu.Lock()
	defer c.rebalMu.Unlock()

	n := len(c.clients)
	res := &RebalanceResult{Status: "rebalanced"}

	// Step 1: Flush all shards and gather [64]VBucketDigest summaries.
	digests := make([][shard.NumVBuckets]wire.VBucketDigest, n)
	errs := make([]error, n)
	var wg sync.WaitGroup
	for i, cl := range c.clients {
		wg.Add(1)
		go func(idx int, client *wire.ShardClient) {
			defer wg.Done()
			if err := client.Flush(); err != nil {
				errs[idx] = fmt.Errorf("flush shard %s: %w", client.Addr(), err)
				return
			}
			vd, err := client.VBucketDigests()
			if err != nil {
				errs[idx] = fmt.Errorf("vbucket digests shard %s: %w", client.Addr(), err)
				return
			}
			digests[idx] = vd
		}(i, cl)
	}
	wg.Wait()
	for _, err := range errs {
		if err != nil {
			return nil, err
		}
	}
	res.ShardsOnline = n

	// Step 2: Non-owner -> desired owner migration (handles scale-out and live writes on dst).
	var safeToPruneMask uint64
	copyMasks := make([][]uint64, n)
	for i := range copyMasks {
		copyMasks[i] = make([]uint64, n)
	}

	for vb := 0; vb < shard.NumVBuckets; vb++ {
		owners := c.ring.Replicas(uint8(vb))
		isOwner := make([]bool, n)
		for _, o := range owners {
			isOwner[o] = true
		}

		// Find richest non-owner holding rows for vb.
		nonOwnerSrc := -1
		var bestNonOwner wire.VBucketDigest
		for s := 0; s < n; s++ {
			if isOwner[s] || digests[s][vb].RowCount == 0 {
				continue
			}
			if nonOwnerSrc < 0 || digestBetter(digests[s][vb], bestNonOwner) {
				nonOwnerSrc = s
				bestNonOwner = digests[s][vb]
			}
		}
		if nonOwnerSrc < 0 {
			safeToPruneMask |= uint64(1) << uint(vb)
			continue
		}

		// If any desired owner already holds the exact digest (idempotent retry) or a strict
		// superset (e.g. RF=2 scale-out where old owner received live writes while non-owner only
		// holds historical rows), skip Step 2 and let Step 3 replicate the canonical owner cleanly.
		ownerHasSuperset := false
		for _, dstIdx := range owners {
			dd := digests[dstIdx][vb]
			if dd == bestNonOwner || (dd.RowCount > bestNonOwner.RowCount && dd.MaxTSNS >= bestNonOwner.MaxTSNS) {
				ownerHasSuperset = true
				break
			}
		}
		if !ownerHasSuperset {
			for _, dstIdx := range owners {
				copyMasks[nonOwnerSrc][dstIdx] |= uint64(1) << uint(vb)
				res.VBucketsCopied++
			}
		}
		safeToPruneMask |= uint64(1) << uint(vb)
	}

	flushedDst := make([]bool, n)
	var failedMigrateMask uint64
	for src := 0; src < n; src++ {
		for dst := 0; dst < n; dst++ {
			mask := copyMasks[src][dst]
			if mask == 0 {
				continue
			}
			copied, err := streamVBucketsChunked(c.clients[src], c.clients[dst], mask)
			if err != nil {
				failedMigrateMask |= mask
				return nil, err
			}
			res.RowsCopied += copied
			flushedDst[dst] = true
		}
	}
	for dst, needFlush := range flushedDst {
		if needFlush {
			if err := c.clients[dst].Flush(); err != nil {
				return nil, fmt.Errorf("flush imported vbuckets on %s: %w", c.clients[dst].Addr(), err)
			}
		}
	}
	safeToPruneMask &^= failedMigrateMask

	// Refresh digests if Step 2 wrote anything so Step 3 operates on exact post-migration state.
	anyMigrated := false
	for _, nf := range flushedDst {
		if nf {
			anyMigrated = true
			break
		}
	}
	if anyMigrated {
		for i, cl := range c.clients {
			vd, err := cl.VBucketDigests()
			if err != nil {
				return nil, fmt.Errorf("refresh vbucket digests on %s: %w", cl.Addr(), err)
			}
			digests[i] = vd
		}
	}

	// Step 3: Desired-owner <-> desired-owner anti-entropy repair (RF > 1).
	if c.ring.ReplicationFactor() > 1 {
		repairCopy := make([][]uint64, n)
		stalePrune := make([]uint64, n)
		for i := range repairCopy {
			repairCopy[i] = make([]uint64, n)
		}

		for vb := 0; vb < shard.NumVBuckets; vb++ {
			owners := c.ring.Replicas(uint8(vb))
			if len(owners) < 2 {
				continue
			}
			canon := canonicalReplica(uint8(vb), owners, digests)
			cd := digests[canon][vb]
			if cd.RowCount == 0 {
				continue
			}
			for _, rep := range owners {
				if rep == canon {
					continue
				}
				rd := digests[rep][vb]
				if rd == cd {
					continue
				}
				if rd.RowCount > 0 {
					stalePrune[rep] |= uint64(1) << uint(vb)
				}
				repairCopy[canon][rep] |= uint64(1) << uint(vb)
				res.VBucketsCopied++
			}
		}

		// Prune stale divergent vbuckets on lagging replicas before streaming canonical data.
		for rep, staleMask := range stalePrune {
			if staleMask == 0 {
				continue
			}
			keepMask := ^staleMask
			if _, err := c.clients[rep].PruneVBuckets(keepMask); err != nil {
				return nil, fmt.Errorf("prune stale vbuckets on %s: %w", c.clients[rep].Addr(), err)
			}
		}

		flushedRep := make([]bool, n)
		for src := 0; src < n; src++ {
			for dst := 0; dst < n; dst++ {
				mask := repairCopy[src][dst]
				if mask == 0 {
					continue
				}
				copied, err := streamVBucketsChunked(c.clients[src], c.clients[dst], mask)
				if err != nil {
					return nil, err
				}
				res.RowsCopied += copied
				flushedRep[dst] = true
			}
		}
		for dst, needFlush := range flushedRep {
			if needFlush {
				if err := c.clients[dst].Flush(); err != nil {
					return nil, fmt.Errorf("flush repaired vbuckets on %s: %w", c.clients[dst].Addr(), err)
				}
			}
		}
	}

	// Step 4: Safe prune — never drop unverified vbuckets outside safeToPruneMask.
	for node := 0; node < n; node++ {
		keepMask := c.ring.OwnedMask(node) | ^safeToPruneMask
		hasExcess := false
		for vb := 0; vb < shard.NumVBuckets; vb++ {
			if (keepMask&(uint64(1)<<uint(vb))) == 0 && digests[node][vb].RowCount > 0 {
				hasExcess = true
				break
			}
		}
		if !hasExcess {
			continue
		}
		pruned, err := c.clients[node].PruneVBuckets(keepMask)
		if err != nil {
			return nil, fmt.Errorf("prune vbuckets on %s: %w", c.clients[node].Addr(), err)
		}
		res.RowsPruned += pruned
	}

	return res, nil
}

// Drain copies all data owned by departing shards [targetShards..N) onto targetRing
// ([0..targetShards) with RF = min(currentRF, targetShards)), flushes destination shards,
// verifies digests match, and prunes the departing shards cleanly for zero-data-loss scale-down.
func (c *Coordinator) Drain(targetShards int) (*DrainResult, error) {
	c.rebalMu.Lock()
	defer c.rebalMu.Unlock()

	n := len(c.clients)
	if targetShards < 1 || targetShards >= n {
		return nil, fmt.Errorf("invalid target_shards %d (must be between 1 and %d)", targetShards, n-1)
	}

	targetRF := c.ring.ReplicationFactor()
	if targetRF > targetShards {
		targetRF = targetShards
	}
	targetRing := shard.NewRing(targetShards, targetRF)

	res := &DrainResult{
		Status:       "drained",
		TargetShards: targetShards,
	}

	digests := make([][shard.NumVBuckets]wire.VBucketDigest, n)
	errs := make([]error, n)
	var wg sync.WaitGroup
	for i, cl := range c.clients {
		wg.Add(1)
		go func(idx int, client *wire.ShardClient) {
			defer wg.Done()
			if err := client.Flush(); err != nil {
				errs[idx] = fmt.Errorf("flush shard %s: %w", client.Addr(), err)
				return
			}
			vd, err := client.VBucketDigests()
			if err != nil {
				errs[idx] = fmt.Errorf("vbucket digests shard %s: %w", client.Addr(), err)
				return
			}
			digests[idx] = vd
		}(i, cl)
	}
	wg.Wait()
	for _, err := range errs {
		if err != nil {
			return nil, err
		}
	}

	// Plan copies for every non-empty vbucket on all shards (both departing and surviving nodes
	// whose ownership shifts under targetRing).
	copyMasks := make([][]uint64, n)
	for i := range copyMasks {
		copyMasks[i] = make([]uint64, targetShards)
	}
	for vb := 0; vb < shard.NumVBuckets; vb++ {
		srcIdx := -1
		var best wire.VBucketDigest
		for s := 0; s < n; s++ {
			if digests[s][vb].RowCount == 0 {
				continue
			}
			if srcIdx < 0 || digestBetter(digests[s][vb], best) {
				srcIdx = s
				best = digests[s][vb]
			}
		}
		if srcIdx < 0 {
			continue
		}
		for _, dstIdx := range targetRing.Replicas(uint8(vb)) {
			if digests[dstIdx][vb] == best {
				continue
			}
			copyMasks[srcIdx][dstIdx] |= uint64(1) << uint(vb)
		}
	}

	flushedDst := make([]bool, targetShards)
	staleDst := make([]uint64, targetShards)
	for src := 0; src < n; src++ {
		for dst := 0; dst < targetShards; dst++ {
			mask := copyMasks[src][dst]
			if mask == 0 {
				continue
			}
			for vb := 0; vb < shard.NumVBuckets; vb++ {
				if (mask&(uint64(1)<<uint(vb))) != 0 && digests[dst][vb].RowCount > 0 {
					staleDst[dst] |= uint64(1) << uint(vb)
				}
			}
		}
	}
	for dst, sm := range staleDst {
		if sm != 0 {
			if _, err := c.clients[dst].PruneVBuckets(^sm); err != nil {
				return nil, fmt.Errorf("prune stale vbuckets on %s during drain: %w", c.clients[dst].Addr(), err)
			}
		}
	}

	for src := 0; src < n; src++ {
		for dst := 0; dst < targetShards; dst++ {
			mask := copyMasks[src][dst]
			if mask == 0 {
				continue
			}
			copied, err := streamVBucketsChunked(c.clients[src], c.clients[dst], mask)
			if err != nil {
				return nil, err
			}
			res.RowsCopied += copied
			flushedDst[dst] = true
		}
	}
	for dst, needFlush := range flushedDst {
		if needFlush {
			if err := c.clients[dst].Flush(); err != nil {
				return nil, fmt.Errorf("flush drained vbuckets on %s: %w", c.clients[dst].Addr(), err)
			}
		}
	}

	// Verify target shards hold matching digests before pruning departing shards.
	postDigests := make([][shard.NumVBuckets]wire.VBucketDigest, targetShards)
	for dst := 0; dst < targetShards; dst++ {
		vd, err := c.clients[dst].VBucketDigests()
		if err != nil {
			return nil, fmt.Errorf("verify digests on %s: %w", c.clients[dst].Addr(), err)
		}
		postDigests[dst] = vd
	}
	for vb := 0; vb < shard.NumVBuckets; vb++ {
		var want wire.VBucketDigest
		found := false
		for s := 0; s < n; s++ {
			if digests[s][vb].RowCount == 0 {
				continue
			}
			if !found || digestBetter(digests[s][vb], want) {
				want = digests[s][vb]
				found = true
			}
		}
		if !found {
			continue
		}
		for _, dst := range targetRing.Replicas(uint8(vb)) {
			if postDigests[dst][vb] != want {
				return nil, fmt.Errorf("drain digest mismatch for vbucket %d on shard %s (want rows=%d, got rows=%d)",
					vb, c.clients[dst].Addr(), want.RowCount, postDigests[dst][vb].RowCount)
			}
		}
	}

	// Prune departing shards (keepMask = 0) and excess non-owned vbuckets on surviving shards.
	for node := targetShards; node < n; node++ {
		pruned, err := c.clients[node].PruneVBuckets(0)
		if err != nil {
			return nil, fmt.Errorf("prune departing shard %s: %w", c.clients[node].Addr(), err)
		}
		res.RowsPruned += pruned
	}
	for node := 0; node < targetShards; node++ {
		keepMask := targetRing.OwnedMask(node)
		hasExcess := false
		for vb := 0; vb < shard.NumVBuckets; vb++ {
			if (keepMask&(uint64(1)<<uint(vb))) == 0 && postDigests[node][vb].RowCount > 0 {
				hasExcess = true
				break
			}
		}
		if hasExcess {
			pruned, err := c.clients[node].PruneVBuckets(keepMask)
			if err != nil {
				return nil, fmt.Errorf("prune non-owned vbuckets on surviving shard %s: %w", c.clients[node].Addr(), err)
			}
			res.RowsPruned += pruned
		}
	}

	return res, nil
}

// AggRow is a globally merged aggregate row returned by the gateway.
type AggRow struct {
	GroupKeys []string  `json:"group_keys,omitempty"`
	Values    []float64 `json:"values"`
	RowCount  uint64    `json:"row_count"`
}

// QueryResponse is the globally merged result returned to clients across all shards.
type QueryResponse struct {
	Mode          string          `json:"mode"`
	MatchedRows   uint64          `json:"matched_rows"`
	ShardsQueried int             `json:"shards_queried"`
	FailoverUsed  bool            `json:"failover_used,omitempty"`
	Stats         wire.ScanStats  `json:"stats"`
	GroupHeaders  []string        `json:"group_headers,omitempty"`
	AggHeaders    []string        `json:"agg_headers,omitempty"`
	AggRows       []AggRow        `json:"agg_rows,omitempty"`
	Rows          []wire.EventRow `json:"rows,omitempty"`
}

func (c *Coordinator) QueryPlan(planBytes []byte) (*QueryResponse, error) {
	return c.scatterGather(func(cl *wire.ShardClient, mask uint64) (*wire.PartialResult, error) {
		return cl.QueryPlanMasked(planBytes, mask)
	})
}

func (c *Coordinator) QueryDSL(dsl string, nowNS int64) (*QueryResponse, error) {
	return c.scatterGather(func(cl *wire.ShardClient, mask uint64) (*wire.PartialResult, error) {
		return cl.QueryDSLMasked(dsl, nowNS, mask)
	})
}

func isServerErr(err error) bool {
	var se *wire.ServerError
	return errors.As(err, &se)
}

func (c *Coordinator) scatterGather(fn func(*wire.ShardClient, uint64) (*wire.PartialResult, error)) (*QueryResponse, error) {
	n := len(c.clients)
	rf := c.ring.ReplicationFactor()

	// Fast RF=1 path: zero vbucket mask overhead, scans all shards (preserving pre-rebalance history too).
	if rf == 1 {
		partials := make([]*wire.PartialResult, n)
		errs := make([]error, n)
		var wg sync.WaitGroup
		for i, cl := range c.clients {
			wg.Add(1)
			go func(idx int, client *wire.ShardClient) {
				defer wg.Done()
				p, err := fn(client, 0)
				if err != nil {
					errs[idx] = fmt.Errorf("shard %s: %w", client.Addr(), err)
					return
				}
				partials[idx] = p
			}(i, cl)
		}
		wg.Wait()
		for _, err := range errs {
			if err != nil {
				return nil, err
			}
		}
		return MergePartials(partials), nil
	}

	// RF > 1 optimistic primary scatter-gather with automatic replica failover:
	allHealthy := make([]bool, n)
	for i := range allHealthy {
		allHealthy[i] = true
	}
	primaryMasks, err := c.ring.ReadMasks(allHealthy)
	if err != nil {
		return nil, err
	}

	phase1Partials := make([]*wire.PartialResult, n)
	queried := make([]bool, n)
	healthy := make([]bool, n)
	errs := make([]error, n)

	var wg sync.WaitGroup
	for i, cl := range c.clients {
		mask := primaryMasks[i]
		if mask == 0 {
			continue
		}
		queried[i] = true
		wg.Add(1)
		go func(idx int, client *wire.ShardClient, m uint64) {
			defer wg.Done()
			p, err := fn(client, m)
			if err != nil {
				errs[idx] = fmt.Errorf("shard %s: %w", client.Addr(), err)
				return
			}
			phase1Partials[idx] = p
			healthy[idx] = true
		}(i, cl, mask)
	}
	wg.Wait()

	// Fail fast if ANY shard returned a server-side query/plan error (e.g. KQL syntax error).
	anyFailed := false
	var firstErr error
	for i := 0; i < n; i++ {
		if errs[i] != nil {
			if isServerErr(errs[i]) {
				return nil, errs[i]
			}
			anyFailed = true
			if firstErr == nil {
				firstErr = errs[i]
			}
		}
	}

	// Build candidate availability slice: failed queried shards are marked unhealthy;
	// unqueried mask-0 shards remain eligible for Phase 2 failover.
	avail := make([]bool, n)
	for i := 0; i < n; i++ {
		avail[i] = !queried[i] || healthy[i]
	}

	partials := make([]*wire.PartialResult, 0, n)
	shardSeen := make([]bool, n)
	segTotalsSeen := make([]bool, n)
	for i := 0; i < n; i++ {
		if phase1Partials[i] != nil {
			partials = append(partials, phase1Partials[i])
			shardSeen[i] = true
			segTotalsSeen[i] = true
		}
	}
	if !anyFailed {
		return MergePartials(partials), nil
	}

	// Phase 2: Reassign failed shards' virtual buckets to available replicas.
	failoverMasks, ferr := c.ring.ReadMasks(avail)
	if ferr != nil {
		if firstErr != nil {
			return nil, fmt.Errorf("%w (shard error: %v)", ferr, firstErr)
		}
		return nil, ferr
	}

	extraPartials := make([]*wire.PartialResult, n)
	extraErrs := make([]error, n)
	for i := 0; i < n; i++ {
		extraMask := failoverMasks[i] &^ primaryMasks[i]
		if extraMask == 0 {
			continue
		}
		wg.Add(1)
		go func(idx int, client *wire.ShardClient, m uint64) {
			defer wg.Done()
			p, err := fn(client, m)
			if err != nil {
				extraErrs[idx] = fmt.Errorf("failover shard %s: %w", client.Addr(), err)
				return
			}
			extraPartials[idx] = p
		}(i, c.clients[i], extraMask)
	}
	wg.Wait()

	for i := 0; i < n; i++ {
		if extraErrs[i] != nil {
			return nil, extraErrs[i]
		}
	}

	// Deduplicate ShardsQueried and per-shard SegmentsTotal/GranulesTotal when a shard answered both Phase 1 & 2.
	uniqueShards := 0
	for i := 0; i < n; i++ {
		if shardSeen[i] || extraPartials[i] != nil {
			uniqueShards++
		}
	}
	var dedupSegTotal, dedupGranTotal uint32
	for i := 0; i < n; i++ {
		if phase1Partials[i] != nil {
			dedupSegTotal += phase1Partials[i].Stats.SegmentsTotal
			dedupGranTotal += phase1Partials[i].Stats.GranulesTotal
		} else if extraPartials[i] != nil && !segTotalsSeen[i] {
			dedupSegTotal += extraPartials[i].Stats.SegmentsTotal
			dedupGranTotal += extraPartials[i].Stats.GranulesTotal
		}
		if extraPartials[i] != nil {
			cp := *extraPartials[i]
			if segTotalsSeen[i] {
				cp.Stats.SegmentsTotal = 0
				cp.Stats.GranulesTotal = 0
				cp.Stats.MemtableRowsScanned = 0
			}
			partials = append(partials, &cp)
		}
	}

	resp := MergePartials(partials)
	resp.ShardsQueried = uniqueShards
	resp.Stats.SegmentsTotal = dedupSegTotal
	resp.Stats.GranulesTotal = dedupGranTotal
	resp.FailoverUsed = true
	return resp, nil
}

func encodeCompositeKey(parts []string) string {
	var b strings.Builder
	var lb [4]byte
	for _, p := range parts {
		binary.LittleEndian.PutUint32(lb[:], uint32(len(p)))
		b.Write(lb[:])
		b.WriteString(p)
	}
	return b.String()
}

// MergePartials losslessly combines per-shard partial results (exact sums/avgs, merged LogSketch
// quantiles, merged error rates, or globally sorted rows) into one QueryResponse.
func MergePartials(partials []*wire.PartialResult) *QueryResponse {
	if len(partials) == 0 {
		return &QueryResponse{Mode: "count"}
	}

	first := partials[0]
	resp := &QueryResponse{
		ShardsQueried: len(partials),
	}

	for _, p := range partials {
		resp.MatchedRows += p.MatchedRows
		resp.Stats.SegmentsTotal += p.Stats.SegmentsTotal
		resp.Stats.SegmentsPruned += p.Stats.SegmentsPruned
		resp.Stats.SegmentsScanned += p.Stats.SegmentsScanned
		resp.Stats.GranulesTotal += p.Stats.GranulesTotal
		resp.Stats.GranulesPruned += p.Stats.GranulesPruned
		resp.Stats.GranulesScanned += p.Stats.GranulesScanned
		resp.Stats.MemtableRowsScanned += p.Stats.MemtableRowsScanned
	}

	switch first.Mode {
	case kplan.ResultCount:
		resp.Mode = "count"
		return resp

	case kplan.ResultAggregate:
		resp.Mode = "aggregate"
		resp.GroupHeaders = first.GroupHeaders
		resp.AggHeaders = make([]string, len(first.AggHeaders))
		for i, ah := range first.AggHeaders {
			resp.AggHeaders[i] = ah.Alias
		}

		type mergedGroup struct {
			rowCount uint64
			keys     []string
			slots    []wire.PartialSlot
		}

		byKey := make(map[string]*mergedGroup)
		var order []*mergedGroup

		for _, p := range partials {
			for _, g := range p.Groups {
				comp := encodeCompositeKey(g.Keys)
				mg, exists := byKey[comp]
				if !exists {
					slots := make([]wire.PartialSlot, len(first.AggHeaders))
					for ai, ah := range first.AggHeaders {
						if ah.Op == kplan.AggP50 || ah.Op == kplan.AggP95 || ah.Op == kplan.AggP99 || ah.Op == kplan.AggP999 {
							slots[ai].Sketch = &wire.LogSketch{}
						}
					}
					mg = &mergedGroup{keys: g.Keys, slots: slots}
					byKey[comp] = mg
					order = append(order, mg)
				}

				mg.rowCount += g.RowCount
				for ai, ah := range first.AggHeaders {
					dst := &mg.slots[ai]
					src := &g.Slots[ai]
					switch ah.Op {
					case kplan.AggCount:
					case kplan.AggSum, kplan.AggAvg:
						dst.Count += src.Count
						dst.Sum += src.Sum
					case kplan.AggMin:
						if src.HasVal && (!dst.HasVal || src.MinVal < dst.MinVal) {
							dst.MinVal = src.MinVal
							dst.HasVal = true
						}
					case kplan.AggMax:
						if src.HasVal && (!dst.HasVal || src.MaxVal > dst.MaxVal) {
							dst.MaxVal = src.MaxVal
							dst.HasVal = true
						}
					case kplan.AggRate:
						dst.RateHits += src.RateHits
					case kplan.AggP50, kplan.AggP95, kplan.AggP99, kplan.AggP999:
						dst.Sketch.Merge(src.Sketch)
					}
				}
			}
		}

		rows := make([]AggRow, len(order))
		for i, mg := range order {
			vals := make([]float64, len(first.AggHeaders))
			for ai, ah := range first.AggHeaders {
				sl := &mg.slots[ai]
				switch ah.Op {
				case kplan.AggCount:
					vals[ai] = float64(mg.rowCount)
				case kplan.AggSum:
					vals[ai] = sl.Sum
				case kplan.AggAvg:
					if sl.Count > 0 {
						vals[ai] = sl.Sum / float64(sl.Count)
					}
				case kplan.AggMin:
					if sl.HasVal {
						vals[ai] = sl.MinVal
					}
				case kplan.AggMax:
					if sl.HasVal {
						vals[ai] = sl.MaxVal
					}
				case kplan.AggRate:
					if mg.rowCount > 0 {
						vals[ai] = (float64(sl.RateHits) * 100.0) / float64(mg.rowCount)
					}
				case kplan.AggP50:
					vals[ai] = sl.Sketch.Quantile(0.50)
				case kplan.AggP95:
					vals[ai] = sl.Sketch.Quantile(0.95)
				case kplan.AggP99:
					vals[ai] = sl.Sketch.Quantile(0.99)
				case kplan.AggP999:
					vals[ai] = sl.Sketch.Quantile(0.999)
				}
			}
			rows[i] = AggRow{GroupKeys: mg.keys, Values: vals, RowCount: mg.rowCount}
		}

		sc := int(first.SortColIdx)
		if sc >= 0 && sc < len(first.AggHeaders) {
			sort.Slice(rows, func(i, j int) bool {
				a, b := rows[i].Values[sc], rows[j].Values[sc]
				aNaN, bNaN := math.IsNaN(a), math.IsNaN(b)
				if aNaN || bNaN {
					return !aNaN && bNaN
				}
				if first.SortDesc {
					return a > b
				}
				return a < b
			})
		}

		if first.Limit > 0 && int(first.Limit) < len(rows) {
			rows = rows[:first.Limit]
		}
		resp.AggRows = rows
		return resp

	case kplan.ResultRows:
		resp.Mode = "rows"
		var all []wire.EventRow
		for _, p := range partials {
			all = append(all, p.Rows...)
		}
		if first.SortColIdx == -2 {
			sort.Slice(all, func(i, j int) bool {
				if first.SortDesc {
					return all[i].TimestampNS > all[j].TimestampNS
				}
				return all[i].TimestampNS < all[j].TimestampNS
			})
		}
		if first.Limit > 0 && int(first.Limit) < len(all) {
			all = all[:first.Limit]
		}
		resp.Rows = all
		return resp
	}

	return resp
}
