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

// Coordinator fans out writes via JumpHash and scatter-gathers KPLN/DSL queries across shards.
type Coordinator struct {
	clients []*wire.ShardClient
}

func NewCoordinator(shardAddrs []string, timeout time.Duration) (*Coordinator, error) {
	if len(shardAddrs) == 0 {
		return nil, errors.New("at least one shard address is required")
	}
	clients := make([]*wire.ShardClient, len(shardAddrs))
	for i, addr := range shardAddrs {
		clients[i] = wire.NewShardClient(strings.TrimSpace(addr), timeout)
	}
	return &Coordinator{clients: clients}, nil
}

func (c *Coordinator) Close() {
	for _, cl := range c.clients {
		_ = cl.Close()
	}
}

func (c *Coordinator) ShardCount() int { return len(c.clients) }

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

// IngestResult reports how many rows were written overall and per shard.
type IngestResult struct {
	TotalWritten uint64   `json:"total_written"`
	PerShard     []uint32 `json:"per_shard"`
}

// Ingest partitions events deterministically via JumpHash(shard_key, numShards) and streams
// per-shard binary INGEST_BATCH frames in parallel.
func (c *Coordinator) Ingest(events []wire.IngestEvent) (*IngestResult, error) {
	nShards := len(c.clients)
	buckets := make([][]wire.IngestEvent, nShards)
	for i := range events {
		ev := events[i]
		b := shard.JumpHash(ev.ShardKey, nShards)
		buckets[b] = append(buckets[b], ev)
	}

	res := &IngestResult{PerShard: make([]uint32, nShards)}
	errs := make([]error, nShards)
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
		}(i, batch)
	}
	wg.Wait()

	for i, err := range errs {
		if err != nil {
			return nil, err
		}
		res.TotalWritten += uint64(res.PerShard[i])
	}
	return res, nil
}

// FlushAll flushes every shard's active memtable to an immutable .kseg segment in parallel.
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
	for _, err := range errs {
		if err != nil {
			return err
		}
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
	Stats         wire.ScanStats  `json:"stats"`
	GroupHeaders  []string        `json:"group_headers,omitempty"`
	AggHeaders    []string        `json:"agg_headers,omitempty"`
	AggRows       []AggRow        `json:"agg_rows,omitempty"`
	Rows          []wire.EventRow `json:"rows,omitempty"`
}

func (c *Coordinator) QueryPlan(planBytes []byte) (*QueryResponse, error) {
	return c.scatterGather(func(cl *wire.ShardClient) (*wire.PartialResult, error) {
		return cl.QueryPlan(planBytes)
	})
}

func (c *Coordinator) QueryDSL(dsl string, nowNS int64) (*QueryResponse, error) {
	return c.scatterGather(func(cl *wire.ShardClient) (*wire.PartialResult, error) {
		return cl.QueryDSL(dsl, nowNS)
	})
}

func (c *Coordinator) scatterGather(fn func(*wire.ShardClient) (*wire.PartialResult, error)) (*QueryResponse, error) {
	n := len(c.clients)
	partials := make([]*wire.PartialResult, n)
	errs := make([]error, n)

	var wg sync.WaitGroup
	for i, cl := range c.clients {
		wg.Add(1)
		go func(idx int, client *wire.ShardClient) {
			defer wg.Done()
			p, err := fn(client)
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
