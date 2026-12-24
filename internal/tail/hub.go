// Package tail implements a thread-safe, non-blocking fan-out hub for real-time
// Live Tail event streaming (GET /v1/tail SSE). Slow subscribers drop events
// rather than applying backpressure to ingest paths.
package tail

import (
	"encoding/hex"
	"fmt"
	"strconv"
	"strings"
	"sync"

	"github.com/rvcas/kiba/internal/wire"
)

const subscriberBuffer = 256

// Event is the JSON payload emitted on each SSE frame from GET /v1/tail.
type Event struct {
	TimestampNS    int64          `json:"timestamp_ns"`
	TimestampNSStr string         `json:"timestamp_ns_str"`
	Kind           string         `json:"kind"`
	Severity       uint8          `json:"severity"`
	TraceID        string         `json:"trace_id,omitempty"`
	SpanID         string         `json:"span_id,omitempty"`
	Service        string         `json:"service,omitempty"`
	Body           string         `json:"body,omitempty"`
	Attrs          map[string]any `json:"attrs,omitempty"`
}

// Filter restricts which published events a subscriber receives.
type Filter struct {
	Service string
	Kind    string
	MinSev  uint8
	TraceID string
	Query   string
}

type subscriber struct {
	ch        chan Event
	filter    Filter
	queryFold string
	svcFold   string
	kindFold  string
	traceFold string
}

// Hub distributes ingested telemetry events to active SSE subscribers without blocking writers.
type Hub struct {
	mu   sync.RWMutex
	subs map[*subscriber]struct{}
}

// NewHub creates an empty Live Tail broadcast hub.
func NewHub() *Hub {
	return &Hub{subs: make(map[*subscriber]struct{})}
}

// Subscribe registers a bounded channel receiving events matching filter.
// The returned cancel function removes and closes the channel and is safe to call once.
func (h *Hub) Subscribe(f Filter) (<-chan Event, func()) {
	sub := &subscriber{
		ch:        make(chan Event, subscriberBuffer),
		filter:    f,
		queryFold: strings.ToLower(strings.TrimSpace(f.Query)),
		svcFold:   strings.ToLower(strings.TrimSpace(f.Service)),
		kindFold:  strings.ToLower(strings.TrimSpace(f.Kind)),
		traceFold: strings.ToLower(strings.TrimPrefix(strings.TrimSpace(f.TraceID), "0x")),
	}
	h.mu.Lock()
	h.subs[sub] = struct{}{}
	h.mu.Unlock()

	var once sync.Once
	cancel := func() {
		once.Do(func() {
			h.mu.Lock()
			if _, ok := h.subs[sub]; ok {
				delete(h.subs, sub)
				close(sub.ch)
			}
			h.mu.Unlock()
		})
	}
	return sub.ch, cancel
}

// Len returns the number of active subscribers.
func (h *Hub) Len() int {
	h.mu.RLock()
	n := len(h.subs)
	h.mu.RUnlock()
	return n
}

// Publish converts ingested wire events and pushes them non-blockingly to matching subscribers.
// It returns immediately when there are no active subscribers.
func (h *Hub) Publish(events []wire.IngestEvent) {
	if h == nil || len(events) == 0 {
		return
	}
	h.mu.RLock()
	if len(h.subs) == 0 {
		h.mu.RUnlock()
		return
	}
	defer h.mu.RUnlock()

	for _, ev := range events {
		te := toTailEvent(ev)
		for sub := range h.subs {
			if !sub.matches(&te) {
				continue
			}
			select {
			case sub.ch <- te:
			default:
				// Drop silently on slow consumer so ingest never stalls.
			}
		}
	}
}

func (s *subscriber) matches(ev *Event) bool {
	if s.filter.MinSev > 0 && ev.Severity < s.filter.MinSev {
		return false
	}
	if s.kindFold != "" && strings.ToLower(ev.Kind) != s.kindFold {
		return false
	}
	if s.svcFold != "" && !strings.Contains(strings.ToLower(ev.Service), s.svcFold) {
		return false
	}
	if s.traceFold != "" && strings.ToLower(ev.TraceID) != s.traceFold {
		return false
	}
	if s.queryFold != "" {
		if strings.Contains(strings.ToLower(ev.Service), s.queryFold) ||
			strings.Contains(strings.ToLower(ev.Body), s.queryFold) {
			return true
		}
		for k, v := range ev.Attrs {
			if strings.Contains(strings.ToLower(k), s.queryFold) {
				return true
			}
			if strings.Contains(strings.ToLower(fmt.Sprint(v)), s.queryFold) {
				return true
			}
		}
		return false
	}
	return true
}

func kindLabel(k wire.EventKind) string {
	switch k {
	case wire.KindLog:
		return "log"
	case wire.KindSpan:
		return "span"
	case wire.KindMetric:
		return "metric"
	case wire.KindEvent:
		return "event"
	default:
		return "unknown"
	}
}

func isZero(b []byte) bool {
	for _, x := range b {
		if x != 0 {
			return false
		}
	}
	return true
}

func toTailEvent(ev wire.IngestEvent) Event {
	te := Event{
		TimestampNS:    ev.TimestampNS,
		TimestampNSStr: strconv.FormatInt(ev.TimestampNS, 10),
		Kind:           kindLabel(ev.Kind),
		Severity:       ev.Severity,
	}
	if !isZero(ev.TraceID[:]) {
		te.TraceID = hex.EncodeToString(ev.TraceID[:])
	}
	if !isZero(ev.SpanID[:]) {
		te.SpanID = hex.EncodeToString(ev.SpanID[:])
	}
	if len(ev.Attrs) > 0 {
		cp := make(map[string]any, len(ev.Attrs))
		for k, v := range ev.Attrs {
			cp[k] = v
		}
		te.Attrs = cp
		if svc, ok := ev.Attrs["service"].(string); ok {
			te.Service = svc
		}
		if body, ok := ev.Attrs["body"].(string); ok {
			te.Body = body
		} else if msg, ok := ev.Attrs["message"].(string); ok {
			te.Body = msg
		} else if name, ok := ev.Attrs["name"].(string); ok {
			te.Body = name
		}
	}
	return te
}
