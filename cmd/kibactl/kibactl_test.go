package main

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestKibactlCommands(t *testing.T) {
	var (
		gotAuth     string
		gotDrainReq string
		gotIngest   string
	)
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/v1/query":
			_, _ = w.Write([]byte(`{"mode":"aggregate","matched_rows":42,"columns":["service","count"],"rows":[{"service":"checkout","count":42}],"stats":{"segments_scanned":2,"granules_scanned":4,"granules_pruned":8,"elapsed_ns":1500000}}`))
		case r.Method == http.MethodGet && r.URL.Path == "/v1/ui/status":
			_, _ = w.Write([]byte(`{"status":"ok","readonly":false,"replication_factor":2,"shards":[{"index":0,"addr":"127.0.0.1:9100","healthy":true,"rtt_ms":0.42,"segments":3,"rows":1000,"bytes":40960,"error":""}]}`))
		case r.Method == http.MethodPost && r.URL.Path == "/v1/ingest":
			buf := new(bytes.Buffer)
			_, _ = buf.ReadFrom(r.Body)
			gotIngest = buf.String()
			_, _ = w.Write([]byte(`{"total_written":1}`))
		case r.Method == http.MethodPost && r.URL.Path == "/v1/admin/flush":
			gotAuth = r.Header.Get("Authorization")
			_, _ = w.Write([]byte(`{"status":"flushed"}`))
		case r.Method == http.MethodPost && r.URL.Path == "/v1/admin/drain":
			gotAuth = r.Header.Get("Authorization")
			buf := new(bytes.Buffer)
			_, _ = buf.ReadFrom(r.Body)
			gotDrainReq = buf.String()
			_, _ = w.Write([]byte(`{"status":"drained","target_shards":2}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer ts.Close()

	run := func(stdin string, args ...string) (string, error) {
		cmd := newRootCmd()
		var out bytes.Buffer
		cmd.SetOut(&out)
		cmd.SetErr(&out)
		if stdin != "" {
			cmd.SetIn(strings.NewReader(stdin))
		}
		cmd.SetArgs(append([]string{"--gateway", ts.URL}, args...))
		err := cmd.Execute()
		return out.String(), err
	}

	out, err := run("", "query", "@all | count()")
	if err != nil {
		t.Fatalf("query: %v", err)
	}
	if !strings.Contains(out, "checkout") || !strings.Contains(out, "matched=42") {
		t.Fatalf("unexpected query output: %s", out)
	}

	out, err = run("", "status")
	if err != nil {
		t.Fatalf("status: %v", err)
	}
	if !strings.Contains(out, "rf=2") || !strings.Contains(out, "127.0.0.1:9100") {
		t.Fatalf("unexpected status output: %s", out)
	}

	out, err = run(`{"kind":"log","attrs":{"service":"api"}}`+"\n", "ingest", "-")
	if err != nil {
		t.Fatalf("ingest: %v", err)
	}
	if !strings.Contains(gotIngest, `"service":"api"`) || !strings.Contains(out, "total_written") {
		t.Fatalf("unexpected ingest: body=%q out=%q", gotIngest, out)
	}

	out, err = run("", "--admin-token", "tok123", "admin", "flush")
	if err != nil {
		t.Fatalf("admin flush: %v", err)
	}
	if gotAuth != "Bearer tok123" || !strings.Contains(out, "flushed") {
		t.Fatalf("unexpected flush: auth=%q out=%q", gotAuth, out)
	}

	out, err = run("", "--admin-token", "tok123", "admin", "drain", "--target-shards", "2")
	if err != nil {
		t.Fatalf("admin drain: %v", err)
	}
	if !strings.Contains(gotDrainReq, `"target_shards":2`) || !strings.Contains(out, "drained") {
		t.Fatalf("unexpected drain: req=%q out=%q", gotDrainReq, out)
	}
}
