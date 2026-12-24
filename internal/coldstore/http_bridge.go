package coldstore

import (
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync/atomic"
)

// HTTPBridge exposes a Store over plain HTTP/1.1 with byte-range (206 Partial Content) support
// and atomic telemetry counters for Odin storage shards running on loopback.
type HTTPBridge struct {
	store            Store
	PutRequests      atomic.Uint64
	PutBytes         atomic.Uint64
	GetRequests      atomic.Uint64
	RangeRequests    atomic.Uint64
	RangeBytesServed atomic.Uint64
}

// NewHTTPBridge wraps store in an HTTP/1.1 object bridge handler.
func NewHTTPBridge(store Store) *HTTPBridge {
	return &HTTPBridge{store: store}
}

func (h *HTTPBridge) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	key := strings.TrimLeft(r.URL.Path, "/")
	if key == "" || strings.Contains(key, "..") {
		http.Error(w, "invalid object key", http.StatusBadRequest)
		return
	}

	switch r.Method {
	case http.MethodPut:
		defer r.Body.Close()
		var n int64
		cr := &countingReader{r: r.Body, n: &n}
		if err := h.store.Put(r.Context(), key, cr, r.ContentLength); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		h.PutRequests.Add(1)
		h.PutBytes.Add(uint64(n))
		w.WriteHeader(http.StatusCreated)

	case http.MethodHead:
		size, err := h.store.Head(r.Context(), key)
		if err != nil {
			if errors.Is(err, ErrNotFound) {
				http.Error(w, "not found", http.StatusNotFound)
				return
			}
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		w.Header().Set("Accept-Ranges", "bytes")
		w.Header().Set("Content-Length", strconv.FormatInt(size, 10))
		w.WriteHeader(http.StatusOK)

	case http.MethodGet:
		rangeHdr := strings.TrimSpace(r.Header.Get("Range"))
		var start, end int64 = 0, -1
		isRange := false
		if rangeHdr != "" {
			var ok bool
			start, end, ok = parseByteRange(rangeHdr)
			if !ok {
				http.Error(w, "invalid Range header", http.StatusRequestedRangeNotSatisfiable)
				return
			}
			isRange = true
		}
		rc, total, err := h.store.GetRange(r.Context(), key, start, end)
		if err != nil {
			if errors.Is(err, ErrNotFound) {
				http.Error(w, "not found", http.StatusNotFound)
				return
			}
			http.Error(w, err.Error(), http.StatusRequestedRangeNotSatisfiable)
			return
		}
		defer rc.Close()

		w.Header().Set("Accept-Ranges", "bytes")
		w.Header().Set("Content-Type", "application/octet-stream")
		if isRange {
			actualEnd := end
			if actualEnd < 0 || actualEnd >= total {
				actualEnd = total - 1
			}
			if total == 0 || start > actualEnd {
				w.Header().Set("Content-Range", fmt.Sprintf("bytes */%d", total))
				http.Error(w, "range not satisfiable", http.StatusRequestedRangeNotSatisfiable)
				return
			}
			length := actualEnd - start + 1
			w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, actualEnd, total))
			w.Header().Set("Content-Length", strconv.FormatInt(length, 10))
			w.WriteHeader(http.StatusPartialContent)
			n, _ := io.Copy(w, rc)
			h.RangeRequests.Add(1)
			h.RangeBytesServed.Add(uint64(n))
			return
		}
		w.Header().Set("Content-Length", strconv.FormatInt(total, 10))
		w.WriteHeader(http.StatusOK)
		n, _ := io.Copy(w, rc)
		h.GetRequests.Add(1)
		h.RangeBytesServed.Add(uint64(n))

	case http.MethodDelete:
		if err := h.store.Delete(r.Context(), key); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusNoContent)

	default:
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
	}
}

func parseByteRange(hdr string) (start, end int64, ok bool) {
	if !strings.HasPrefix(hdr, "bytes=") {
		return 0, 0, false
	}
	spec := strings.TrimSpace(strings.TrimPrefix(hdr, "bytes="))
	if strings.Contains(spec, ",") {
		return 0, 0, false
	}
	parts := strings.SplitN(spec, "-", 2)
	if len(parts) != 2 || parts[0] == "" {
		return 0, 0, false
	}
	s, err := strconv.ParseInt(strings.TrimSpace(parts[0]), 10, 64)
	if err != nil || s < 0 {
		return 0, 0, false
	}
	e := int64(-1)
	if strings.TrimSpace(parts[1]) != "" {
		ev, err := strconv.ParseInt(strings.TrimSpace(parts[1]), 10, 64)
		if err != nil || ev < s {
			return 0, 0, false
		}
		e = ev
	}
	return s, e, true
}

type countingReader struct {
	r io.Reader
	n *int64
}

func (c *countingReader) Read(p []byte) (int, error) {
	k, err := c.r.Read(p)
	*c.n += int64(k)
	return k, err
}
