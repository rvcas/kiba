package tail

import (
	"encoding/hex"
	"testing"
	"time"

	"github.com/rvcas/kiba/internal/wire"
)

func TestHubFanoutAndFiltering(t *testing.T) {
	h := NewHub()
	allCh, cancelAll := h.Subscribe(Filter{})
	defer cancelAll()

	errCh, cancelErr := h.Subscribe(Filter{
		Service: "billing",
		Kind:    "log",
		MinSev:  17,
		Query:   "timeout",
	})
	defer cancelErr()

	var tid [16]byte
	rawTID, _ := hex.DecodeString("0102030405060708090a0b0c0d0e0f10")
	copy(tid[:], rawTID)
	traceCh, cancelTrace := h.Subscribe(Filter{TraceID: "0x0102030405060708090a0b0c0d0e0f10"})
	defer cancelTrace()

	h.Publish([]wire.IngestEvent{
		{
			TimestampNS: 1000,
			Kind:        wire.KindLog,
			Severity:    9,
			Attrs:       map[string]any{"service": "auth-api", "body": "ok"},
		},
		{
			TimestampNS: 2000,
			Kind:        wire.KindLog,
			Severity:    17,
			TraceID:     tid,
			Attrs:       map[string]any{"service": "billing-api", "body": "upstream TIMEOUT after 5s"},
		},
		{
			TimestampNS: 3000,
			Kind:        wire.KindSpan,
			Severity:    17,
			Attrs:       map[string]any{"service": "billing-api", "name": "POST /charge", "detail": "timeout"},
		},
	})

	if got := len(allCh); got != 3 {
		t.Fatalf("allCh expected 3 events, got %d", got)
	}
	if got := len(errCh); got != 1 {
		t.Fatalf("errCh expected 1 filtered event, got %d", got)
	}
	ev := <-errCh
	if ev.Service != "billing-api" || ev.TraceID != "0102030405060708090a0b0c0d0e0f10" {
		t.Fatalf("unexpected filtered event: %+v", ev)
	}
	if got := len(traceCh); got != 1 {
		t.Fatalf("traceCh expected 1 event, got %d", got)
	}
}

func TestHubNonBlockingDropAndUnsubscribe(t *testing.T) {
	h := NewHub()
	ch, cancel := h.Subscribe(Filter{})
	if h.Len() != 1 {
		t.Fatalf("expected 1 subscriber, got %d", h.Len())
	}

	batch := make([]wire.IngestEvent, subscriberBuffer+50)
	for i := range batch {
		batch[i] = wire.IngestEvent{
			TimestampNS: int64(i + 1),
			Kind:        wire.KindLog,
			Severity:    9,
			Attrs:       map[string]any{"service": "svc", "body": "msg"},
		}
	}

	done := make(chan struct{})
	go func() {
		h.Publish(batch)
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatalf("Publish blocked on full subscriber channel")
	}

	if got := len(ch); got != subscriberBuffer {
		t.Fatalf("expected buffered cap %d, got %d", subscriberBuffer, got)
	}

	cancel()
	cancel() // idempotent
	if h.Len() != 0 {
		t.Fatalf("expected 0 subscribers after cancel, got %d", h.Len())
	}
}
