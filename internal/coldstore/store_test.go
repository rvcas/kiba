package coldstore

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestFSStoreAndHTTPBridgeRangeReads(t *testing.T) {
	fs, err := NewFSStore(t.TempDir())
	if err != nil {
		t.Fatalf("NewFSStore: %v", err)
	}
	bridge := NewHTTPBridge(fs)
	ts := httptest.NewServer(bridge)
	defer ts.Close()

	payload := bytes.Repeat([]byte("0123456789abcdef"), 64) // 1024 bytes

	// PUT
	req, _ := http.NewRequest(http.MethodPut, ts.URL+"/shard-0/seg_1_L0.kseg", bytes.NewReader(payload))
	resp, err := http.DefaultClient.Do(req)
	if err != nil || resp.StatusCode != http.StatusCreated {
		t.Fatalf("PUT failed: err=%v resp=%v", err, resp)
	}
	_ = resp.Body.Close()

	// HEAD
	req, _ = http.NewRequest(http.MethodHead, ts.URL+"/shard-0/seg_1_L0.kseg", nil)
	resp, err = http.DefaultClient.Do(req)
	if err != nil || resp.StatusCode != http.StatusOK || resp.ContentLength != int64(len(payload)) {
		t.Fatalf("HEAD failed: err=%v status=%d len=%d", err, resp.StatusCode, resp.ContentLength)
	}
	_ = resp.Body.Close()

	// Partial Range GET (bytes 16..47 = 32 bytes)
	req, _ = http.NewRequest(http.MethodGet, ts.URL+"/shard-0/seg_1_L0.kseg", nil)
	req.Header.Set("Range", "bytes=16-47")
	resp, err = http.DefaultClient.Do(req)
	if err != nil || resp.StatusCode != http.StatusPartialContent {
		t.Fatalf("Range GET failed: err=%v resp=%v", err, resp)
	}
	got, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if !bytes.Equal(got, payload[16:48]) {
		t.Fatalf("range bytes mismatch: got %q want %q", got, payload[16:48])
	}
	if resp.Header.Get("Content-Range") != "bytes 16-47/1024" {
		t.Fatalf("bad Content-Range: %q", resp.Header.Get("Content-Range"))
	}

	// Out-of-range GET -> 416
	req, _ = http.NewRequest(http.MethodGet, ts.URL+"/shard-0/seg_1_L0.kseg", nil)
	req.Header.Set("Range", "bytes=2000-2100")
	resp, err = http.DefaultClient.Do(req)
	if err != nil || resp.StatusCode != http.StatusRequestedRangeNotSatisfiable {
		t.Fatalf("expected 416, got err=%v resp=%v", err, resp)
	}
	_ = resp.Body.Close()

	// List
	keys, err := fs.List(context.Background(), "shard-0/")
	if err != nil || len(keys) != 1 || keys[0] != "shard-0/seg_1_L0.kseg" {
		t.Fatalf("unexpected List: keys=%v err=%v", keys, err)
	}

	// Telemetry
	if bridge.PutRequests.Load() != 1 || bridge.RangeRequests.Load() != 1 || bridge.RangeBytesServed.Load() != 32 {
		t.Fatalf("unexpected telemetry: put=%d range=%d bytes=%d",
			bridge.PutRequests.Load(), bridge.RangeRequests.Load(), bridge.RangeBytesServed.Load())
	}

	// DELETE
	req, _ = http.NewRequest(http.MethodDelete, ts.URL+"/shard-0/seg_1_L0.kseg", nil)
	resp, err = http.DefaultClient.Do(req)
	if err != nil || resp.StatusCode != http.StatusNoContent {
		t.Fatalf("DELETE failed: err=%v resp=%v", err, resp)
	}
	_ = resp.Body.Close()
}

func TestS3StoreValidation(t *testing.T) {
	if _, err := NewS3Store(context.Background(), S3Config{}); err == nil {
		t.Fatalf("expected error for empty S3 bucket")
	}
	s, err := NewS3Store(context.Background(), S3Config{
		Bucket:       "kiba-cold-test",
		Prefix:       "prod/",
		Region:       "us-east-1",
		Endpoint:     "http://127.0.0.1:9000",
		UsePathStyle: true,
	})
	if err != nil {
		t.Fatalf("NewS3Store: %v", err)
	}
	if got := s.fullKey("shard-0/seg_1.kseg"); got != "prod/shard-0/seg_1.kseg" {
		t.Fatalf("unexpected fullKey: %q", got)
	}
}
