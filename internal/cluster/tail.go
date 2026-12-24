package cluster

import (
	"context"
	"encoding/binary"
	"hash/fnv"
	"sync"
	"time"

	"github.com/rvcas/kiba/internal/tail"
	"github.com/rvcas/kiba/internal/wire"
)

const (
	tailPollMaxEvents = uint32(256)
	tailDedupCap      = 4096
)

type tailDedupRing struct {
	seen map[uint64]struct{}
	ring [tailDedupCap]uint64
	pos  int
	full bool
}

func newTailDedupRing() *tailDedupRing {
	return &tailDedupRing{seen: make(map[uint64]struct{}, 256)}
}

func (d *tailDedupRing) insertIfNew(ev wire.IngestEvent) bool {
	k := hashTailEvent(ev)
	if _, exists := d.seen[k]; exists {
		return false
	}
	if d.full {
		delete(d.seen, d.ring[d.pos])
	}
	d.ring[d.pos] = k
	d.seen[k] = struct{}{}
	d.pos++
	if d.pos >= tailDedupCap {
		d.pos = 0
		d.full = true
	}
	return true
}

func hashTailEvent(ev wire.IngestEvent) uint64 {
	h := fnv.New64a()
	var b [42]byte
	binary.LittleEndian.PutUint64(b[0:8], uint64(ev.TimestampNS))
	binary.LittleEndian.PutUint64(b[8:16], ev.ShardKey)
	b[16] = uint8(ev.Kind)
	b[17] = ev.Severity
	copy(b[18:34], ev.TraceID[:])
	copy(b[34:42], ev.SpanID[:])
	_, _ = h.Write(b[:])
	if svc, ok := ev.Attrs["service"].(string); ok {
		_, _ = h.Write([]byte(svc))
	}
	if body, ok := ev.Attrs["body"].(string); ok {
		_, _ = h.Write([]byte(body))
	}
	return h.Sum64()
}

// TailPump polls newly ingested events from every Odin shard's bounded Live Tail ring buffer
// and broadcasts them into a local tail.Hub. Polling stops completely when no SSE subscribers
// are connected, works seamlessly across gateway.replicas > 1, and deduplicates RF > 1 replicas.
type TailPump struct {
	coord       *Coordinator
	hub         *tail.Hub
	mu          sync.Mutex
	cursors     []uint64
	initialized bool
	dedup       *tailDedupRing
}

// StartTailPump creates and starts a shard-backed Live Tail pump tied to ctx.
func (c *Coordinator) StartTailPump(ctx context.Context, hub *tail.Hub, pollInterval time.Duration) *TailPump {
	if hub == nil || len(c.clients) == 0 {
		return nil
	}
	if pollInterval <= 0 {
		pollInterval = 100 * time.Millisecond
	}
	p := &TailPump{
		coord:   c,
		hub:     hub,
		cursors: make([]uint64, len(c.clients)),
		dedup:   newTailDedupRing(),
	}

	go func() {
		ticker := time.NewTicker(pollInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				if p.hub.Len() == 0 {
					p.mu.Lock()
					p.initialized = false
					p.mu.Unlock()
					continue
				}
				p.PollOnce()
			}
		}
	}()

	return p
}

// EnsureSynced aligns per-shard tail cursors to latest_seq if the pump was idle.
// Calling this before sending the SSE "event: ready" handshake ensures events ingested
// into any gateway replica immediately after "ready" are never missed.
func (p *TailPump) EnsureSynced() {
	if p == nil {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.initialized {
		return
	}
	p.coord.syncTailCursors(p.cursors)
	p.dedup = newTailDedupRing()
	p.initialized = true
}

// PollOnce performs a single poll pass across all shards and publishes matching new events.
func (p *TailPump) PollOnce() {
	if p == nil {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.initialized {
		p.coord.syncTailCursors(p.cursors)
		p.dedup = newTailDedupRing()
		p.initialized = true
		return
	}
	events := p.coord.pollAllShardsTail(p.cursors)
	if len(events) == 0 {
		return
	}
	if p.coord.ReplicationFactor() > 1 {
		filtered := events[:0]
		for _, ev := range events {
			if p.dedup.insertIfNew(ev) {
				filtered = append(filtered, ev)
			}
		}
		events = filtered
	}
	if len(events) > 0 {
		p.hub.Publish(events)
	}
}

func (c *Coordinator) syncTailCursors(cursors []uint64) {
	var wg sync.WaitGroup
	for i, cl := range c.clients {
		wg.Add(1)
		go func(idx int, client *wire.ShardClient) {
			defer wg.Done()
			latest, _, err := client.TailPoll(0, 0)
			if err == nil {
				cursors[idx] = latest
			}
		}(i, cl)
	}
	wg.Wait()
}

func (c *Coordinator) pollAllShardsTail(cursors []uint64) []wire.IngestEvent {
	perShard := make([][]wire.IngestEvent, len(c.clients))
	var wg sync.WaitGroup
	for i, cl := range c.clients {
		wg.Add(1)
		go func(idx int, client *wire.ShardClient) {
			defer wg.Done()
			latest, evs, err := client.TailPoll(cursors[idx], tailPollMaxEvents)
			if err != nil {
				return
			}
			if latest > cursors[idx] {
				cursors[idx] = latest
			}
			if len(evs) > 0 {
				perShard[idx] = evs
			}
		}(i, cl)
	}
	wg.Wait()

	total := 0
	for _, s := range perShard {
		total += len(s)
	}
	if total == 0 {
		return nil
	}
	out := make([]wire.IngestEvent, 0, total)
	for _, s := range perShard {
		out = append(out, s...)
	}
	return out
}
