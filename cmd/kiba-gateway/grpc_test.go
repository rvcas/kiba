package main

import (
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os/exec"
	"strings"
	"testing"
	"time"

	collogspb "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	colmetricspb "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	coltracepb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	logspb "go.opentelemetry.io/proto/otlp/logs/v1"
	metricspb "go.opentelemetry.io/proto/otlp/metrics/v1"
	resourcepb "go.opentelemetry.io/proto/otlp/resource/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/encoding/gzip"

	"github.com/rvcas/kiba/internal/cluster"
	"github.com/rvcas/kiba/internal/metrics"
	"github.com/rvcas/kiba/internal/otlp"
	"github.com/rvcas/kiba/internal/wire"
)

func TestGatewayOTLPGRPCEndToEnd(t *testing.T) {
	engineBin := findEngineBin()
	if engineBin == "" {
		t.Skip("kiba-engine binary not built (run `just test-cluster`)")
	}

	addr := pickFreePort(t)
	dir := t.TempDir()
	cmd := exec.Command(engineBin, "serve", "--addr", addr, "--dir", dir, "--sync", "flush")
	if err := cmd.Start(); err != nil {
		t.Fatalf("start kiba-engine: %v", err)
	}
	defer func() {
		if cmd.Process != nil {
			_ = cmd.Process.Kill()
			_, _ = cmd.Process.Wait()
		}
	}()

	coord, err := cluster.NewCoordinator([]string{addr}, 5*time.Second)
	if err != nil {
		t.Fatalf("NewCoordinator: %v", err)
	}
	defer coord.Close()

	deadline := time.Now().Add(5 * time.Second)
	for {
		if h := coord.Health(); len(h) == 1 && h[0].Healthy {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("shard did not become healthy")
		}
		time.Sleep(25 * time.Millisecond)
	}

	reg := metrics.NewRegistry()
	ts := httptest.NewServer(newHTTPHandler(coord, reg))
	defer ts.Close()

	grpcSrv := otlp.NewGRPCServer(func(protocol string, events []wire.IngestEvent) error {
		res, err := coord.Ingest(events)
		if err != nil {
			reg.RecordIngest(protocol, 0, err)
			return err
		}
		reg.RecordIngest(protocol, res.TotalWritten, nil)
		return nil
	})
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("grpc listen: %v", err)
	}
	go func() { _ = grpcSrv.Serve(lis) }()
	defer grpcSrv.GracefulStop()

	conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("grpc dial: %v", err)
	}
	defer conn.Close()

	ctx := context.Background()
	svcAttr := &commonpb.KeyValue{
		Key:   "service.name",
		Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: "billing-grpc"}},
	}

	// Send log (gzipped), span, and metric over OTLP/gRPC.
	_, err = collogspb.NewLogsServiceClient(conn).Export(ctx, &collogspb.ExportLogsServiceRequest{
		ResourceLogs: []*logspb.ResourceLogs{{
			Resource: &resourcepb.Resource{Attributes: []*commonpb.KeyValue{svcAttr}},
			ScopeLogs: []*logspb.ScopeLogs{{
				LogRecords: []*logspb.LogRecord{{
					TimeUnixNano:   1735000501000000000,
					SeverityNumber: logspb.SeverityNumber_SEVERITY_NUMBER_ERROR,
					Body:           &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: "grpc invoice failed"}},
				}},
			}},
		}},
	}, grpc.UseCompressor(gzip.Name))
	if err != nil {
		t.Fatalf("gRPC logs export: %v", err)
	}

	_, err = coltracepb.NewTraceServiceClient(conn).Export(ctx, &coltracepb.ExportTraceServiceRequest{
		ResourceSpans: []*tracepb.ResourceSpans{{
			Resource: &resourcepb.Resource{Attributes: []*commonpb.KeyValue{svcAttr}},
			ScopeSpans: []*tracepb.ScopeSpans{{
				Spans: []*tracepb.Span{{
					TraceId:           []byte{10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23, 24, 25},
					SpanId:            []byte{1, 2, 3, 4, 5, 6, 7, 8},
					Name:              "ChargeCard",
					Kind:              tracepb.Span_SPAN_KIND_SERVER,
					StartTimeUnixNano: 1735000502000000000,
					EndTimeUnixNano:   1735000502120000000,
					Status:            &tracepb.Status{Code: tracepb.Status_STATUS_CODE_ERROR, Message: "declined"},
				}},
			}},
		}},
	})
	if err != nil {
		t.Fatalf("gRPC traces export: %v", err)
	}

	_, err = colmetricspb.NewMetricsServiceClient(conn).Export(ctx, &colmetricspb.ExportMetricsServiceRequest{
		ResourceMetrics: []*metricspb.ResourceMetrics{{
			Resource: &resourcepb.Resource{Attributes: []*commonpb.KeyValue{svcAttr}},
			ScopeMetrics: []*metricspb.ScopeMetrics{{
				Metrics: []*metricspb.Metric{{
					Name: "billing.charged",
					Unit: "USD",
					Data: &metricspb.Metric_Gauge{Gauge: &metricspb.Gauge{
						DataPoints: []*metricspb.NumberDataPoint{{
							TimeUnixNano: 1735000503000000000,
							Value:        &metricspb.NumberDataPoint_AsDouble{AsDouble: 149.99},
						}},
					}},
				}},
			}},
		}},
	})
	if err != nil {
		t.Fatalf("gRPC metrics export: %v", err)
	}

	resp, err := http.Post(ts.URL+"/v1/admin/flush", "application/json", nil)
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("flush failed: err=%v resp=%v", err, resp)
	}
	_ = resp.Body.Close()

	qBody := `{"dsl": "@all | service == \"billing-grpc\"", "now_ns": 1735000600000000000}`
	resp, err = http.Post(ts.URL+"/v1/query", "application/json", strings.NewReader(qBody))
	if err != nil {
		t.Fatalf("query failed: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		raw, _ := io.ReadAll(resp.Body)
		t.Fatalf("query status=%d body=%s", resp.StatusCode, string(raw))
	}
	var qr cluster.QueryResponse
	if err := json.NewDecoder(resp.Body).Decode(&qr); err != nil {
		t.Fatalf("decode query: %v", err)
	}
	if qr.MatchedRows != 3 {
		t.Fatalf("expected 3 gRPC-ingested events, got %d (%+v)", qr.MatchedRows, qr)
	}

	mResp, err := http.Get(ts.URL + "/metrics")
	if err != nil {
		t.Fatalf("GET /metrics: %v", err)
	}
	defer mResp.Body.Close()
	mRaw, _ := io.ReadAll(mResp.Body)
	mText := string(mRaw)
	for _, want := range []string{
		`kiba_gateway_ingest_events_total{protocol="otlp_grpc_logs"} 1`,
		`kiba_gateway_ingest_events_total{protocol="otlp_grpc_traces"} 1`,
		`kiba_gateway_ingest_events_total{protocol="otlp_grpc_metrics"} 1`,
	} {
		if !strings.Contains(mText, want) {
			t.Fatalf("metrics missing %q:\n%s", want, mText)
		}
	}
}
