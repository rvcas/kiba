package k8s

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"
)

func TestK8sClientTokenRotation(t *testing.T) {
	dir := t.TempDir()
	tokFile := filepath.Join(dir, "token")
	if err := os.WriteFile(tokFile, []byte("tok-v1\n"), 0o600); err != nil {
		t.Fatalf("write initial token: %v", err)
	}

	var expectedToken atomic.Value
	expectedToken.Store("tok-v1")
	var reqCount atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		reqCount.Add(1)
		want := "Bearer " + expectedToken.Load().(string)
		if r.Header.Get("Authorization") != want {
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte(`{"kind":"Status","code":401}`))
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"apiVersion":"kiba.dev/v1alpha1","kind":"KibaClusterList","items":[]}`))
	}))
	defer srv.Close()

	c := NewClient(srv.URL, "tok-v1", srv.Client())
	c.tokenPath = tokFile
	c.tokenTTL = 50 * time.Millisecond
	c.tokenLoadedAt = time.Now()

	ctx := context.Background()

	// 1. Initial call succeeds with tok-v1.
	if _, err := c.ListKibaClusters(ctx, ""); err != nil {
		t.Fatalf("initial list failed: %v", err)
	}
	if !c.AuthHealthy() {
		t.Fatalf("expected AuthHealthy()=true after successful call")
	}

	// 2. Rotate token on disk AND server before TTL expires -> automatic 401 retry reloads tok-v2.
	if err := os.WriteFile(tokFile, []byte("tok-v2\n"), 0o600); err != nil {
		t.Fatalf("write tok-v2: %v", err)
	}
	expectedToken.Store("tok-v2")

	if _, err := c.ListKibaClusters(ctx, ""); err != nil {
		t.Fatalf("expected automatic 401 retry with rotated tok-v2 to succeed, got: %v", err)
	}
	if !c.AuthHealthy() {
		t.Fatalf("expected AuthHealthy()=true after successful 401 reload")
	}

	// 3. TTL expiry reloads tok-v3 cleanly without hitting 401 first.
	if err := os.WriteFile(tokFile, []byte("tok-v3\n"), 0o600); err != nil {
		t.Fatalf("write tok-v3: %v", err)
	}
	expectedToken.Store("tok-v3")
	time.Sleep(70 * time.Millisecond)

	before := reqCount.Load()
	if _, err := c.ListKibaClusters(ctx, ""); err != nil {
		t.Fatalf("expected TTL-reloaded tok-v3 to succeed, got: %v", err)
	}
	if got := reqCount.Load() - before; got != 1 {
		t.Fatalf("expected 1 request after TTL reload (no 401 round-trip), got %d", got)
	}

	// 4. Persistent 401 marks AuthHealthy() false.
	expectedToken.Store("tok-server-different")
	if _, err := c.ListKibaClusters(ctx, ""); err == nil {
		t.Fatalf("expected error on persistent 401")
	}
	if c.AuthHealthy() {
		t.Fatalf("expected AuthHealthy()=false after persistent 401")
	}
}
