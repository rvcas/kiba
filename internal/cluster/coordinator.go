// Package cluster implements the stateless Go shard routing and distributed
// scatter-gather query coordinator over multiple Odin kiba-engine shard nodes.
package cluster

import (
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/rvcas/kiba/internal/shard"
	"github.com/rvcas/kiba/internal/wire"
	"github.com/rvcas/kiba/pkg/kplan"
)

// Coordinator fans out writes via 64 virtual buckets (with replication factor RF)
// and scatter-gathers KPLN/DSL queries across shards with automatic replica failover.
type Coordinator struct {
	clients []*wire.ShardClient
	ring    *shard.Ring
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
	out := make([]wire.ShardHealth, len(c.clients))
	var wg sync.WaitGroup
	for i, cl := range c.clients {
		wg.Add(1)
		go func(idx int, client *wire.ShardClient) {
			defer wg.Done()
			h, _ := client.Ping()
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
			written, err := c.clients[idx].IngestBatch(evs)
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
// When RF > 1, tolerates failed replicas as long as at least one shard flushes cleanly.
func (c *Coordinator) FlushAll() error {
	errs := make([]error, len(c.clients))
	var wg sync.WaitGroup
	for i, cl := range c.clients {
		wg.Add(1)
		go func(idx int, client *wire.ShardClient) {
			defer wg.Done()
			if err := client.Flush(); err != nil {
				errs[idx] = fmt.Errorf("shard %s: %w", client.Addr(), err)
			}
		}(i, cl)
	}
	wg.Wait()

	okCount := 0
	var firstErr error
	for _, err := range errs {
		if err == nil {
			okCount++
		} else if firstErr == nil {
			firstErr = err
		}
	}
	if c.ring.ReplicationFactor() == 1 && firstErr != nil {
		return firstErr
	}
	if okCount == 0 && firstErr != nil {
		return firstErr
	}
	return nil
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

// Rebalance performs online virtual-bucket migration (for scale-out N -> N+k) and
// anti-entropy replica repair (for RF > 1 after node recovery):
//  1. Flushes all shards so data is persisted in immutable .kseg segments.
//  2. Inspects [64]uint64 per-vbucket row counts on every shard.
//  3. Streams missing vbuckets from healthy holders to new/repaired owners via binary EXPORT -> INGEST.
//  4. Prunes excess non-owned vbuckets from old owners only after all copies are durable.
func (c *Coordinator) Rebalance() (*RebalanceResult, error) {
	n := len(c.clients)
	res := &RebalanceResult{Status: "rebalanced"}

	// Require all configured shards to be online before rebalancing ownership.
	counts := make([][shard.NumVBuckets]uint64, n)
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
			vc, err := client.VBucketCounts()
			if err != nil {
				errs[idx] = fmt.Errorf("vbucket counts shard %s: %w", client.Addr(), err)
				return
			}
			counts[idx] = vc
		}(i, cl)
	}
	wg.Wait()

	for _, err := range errs {
		if err != nil {
			return nil, err
		}
	}
	res.ShardsOnline = n

	// Plan (src -> dst) copy bitmasks for every vbucket missing from a desired owner.
	copyMasks := make([][]uint64, n)
	for i := range copyMasks {
		copyMasks[i] = make([]uint64, n)
	}

	for vb := 0; vb < shard.NumVBuckets; vb++ {
		// Find the richest existing holder of this vbucket across the cluster.
		srcIdx := -1
		var maxRows uint64
		for s := 0; s < n; s++ {
			if counts[s][vb] > maxRows {
				maxRows = counts[s][vb]
				srcIdx = s
			}
		}
		if srcIdx < 0 || maxRows == 0 {
			continue
		}

		for _, dstIdx := range c.ring.Replicas(uint8(vb)) {
			if counts[dstIdx][vb] == 0 {
				copyMasks[srcIdx][dstIdx] |= uint64(1) << uint(vb)
				res.VBucketsCopied++
			}
		}
	}

	// Stream each (src -> dst) vbucket batch directly in raw binary wire format and flush dst.
	flushedDst := make([]bool, n)
	for src := 0; src < n; src++ {
		for dst := 0; dst < n; dst++ {
			mask := copyMasks[src][dst]
			if mask == 0 {
				continue
			}
			rawBatch, err := c.clients[src].ExportVBuckets(mask)
			if err != nil {
				return nil, fmt.Errorf("export vbuckets from %s: %w", c.clients[src].Addr(), err)
			}
			written, err := c.clients[dst].IngestRawBatch(rawBatch)
			if err != nil {
				return nil, fmt.Errorf("import vbuckets into %s: %w", c.clients[dst].Addr(), err)
			}
			res.RowsCopied += uint64(written)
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

	// Only after every desired owner has durable copies, prune non-owned vbuckets from old owners.
	for node := 0; node < n; node++ {
		keepMask := c.ring.OwnedMask(node)
		hasExcess := false
		for vb := 0; vb < shard.NumVBuckets; vb++ {
			if (keepMask&(uint64(1)<<uint(vb))) == 0 && counts[node][vb] > 0 {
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
	// Phase 1: Query each shard for ONLY its disjoint primary virtual buckets (1 RTT, zero double counting!).
	allHealthy := make([]bool, n)
	for i := range allHealthy {
		allHealthy[i] = true
	}
	primaryMasks, err := c.ring.ReadMasks(allHealthy)
	if err != nil {
		return nil, err
	}

	partials := make([]*wire.PartialResult, 0, n)
	phase1Partials := make([]*wire.PartialResult, n)
	healthy := make([]bool, n)
	errs := make([]error, n)

	var wg sync.WaitGroup
	for i, cl := range c.clients {
		mask := primaryMasks[i]
		if mask == 0 {
			healthy[i] = true
			continue
		}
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

	anyFailed := false
	for i := 0; i < n; i++ {
		if errs[i] != nil {
			anyFailed = true
		} else if phase1Partials[i] != nil {
			partials = append(partials, phase1Partials[i])
		}
	}
	if !anyFailed {
		return MergePartials(partials), nil
	}

	// Phase 2: One or more primary shards failed -> reassign their virtual buckets to healthy replicas!
	// If every shard returned a server-side query error (e.g. KQL syntax error), surface it directly.
	var firstErr error
	allFailed := true
	for i := 0; i < n; i++ {
		if errs[i] != nil && firstErr == nil {
			firstErr = errs[i]
		}
		if healthy[i] {
			allFailed = false
		}
	}
	if allFailed && firstErr != nil && strings.Contains(firstErr.Error(), "kiba server error:") {
		return nil, firstErr
	}

	failoverMasks, ferr := c.ring.ReadMasks(healthy)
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
		if extraPartials[i] != nil {
			partials = append(partials, extraPartials[i])
		}
	}

	resp := MergePartials(partials)
	resp.FailoverUsed = true
	return resp, nil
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
				comp := strings.Join(g.Keys, "\x1f")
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
				if first.SortDesc {
					return rows[i].Values[sc] > rows[j].Values[sc]
				}
				return rows[i].Values[sc] < rows[j].Values[sc]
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
