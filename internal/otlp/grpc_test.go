package otlp

import (
	"context"
	"net"
	"sync"
	"testing"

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
	healthpb "google.golang.org/grpc/health/grpc_health_v1"

	"github.com/rvcas/kiba/internal/wire"
)

func TestGRPCServerExportsAllSignalsAndHealth(t *testing.T) {
	var (
		mu       sync.Mutex
		received []struct {
			proto  string
			events []wire.IngestEvent
		}
	)

	srv := NewGRPCServer(func(protocol string, events []wire.IngestEvent) error {
		mu.Lock()
		defer mu.Unlock()
		received = append(received, struct {
			proto  string
			events []wire.IngestEvent
		}{proto: protocol, events: events})
		return nil
	})

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	go func() { _ = srv.Serve(lis) }()
	defer srv.GracefulStop()

	conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("grpc dial: %v", err)
	}
	defer conn.Close()

	ctx := context.Background()

	// Health check
	hc := healthpb.NewHealthClient(conn)
	hr, err := hc.Check(ctx, &healthpb.HealthCheckRequest{})
	if err != nil || hr.GetStatus() != healthpb.HealthCheckResponse_SERVING {
		t.Fatalf("unexpected health response: resp=%v err=%v", hr, err)
	}

	// Logs (with gzip compression)
	logsCli := collogspb.NewLogsServiceClient(conn)
	_, err = logsCli.Export(ctx, &collogspb.ExportLogsServiceRequest{
		ResourceLogs: []*logspb.ResourceLogs{{
			Resource: &resourcepb.Resource{Attributes: []*commonpb.KeyValue{kvStr("service.name", "grpc-svc")}},
			ScopeLogs: []*logspb.ScopeLogs{{
				LogRecords: []*logspb.LogRecord{{
					TimeUnixNano:   1735000100000000000,
					SeverityNumber: logspb.SeverityNumber_SEVERITY_NUMBER_ERROR,
					Body:           &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: "grpc log line"}},
				}},
			}},
		}},
	}, grpc.UseCompressor(gzip.Name))
	if err != nil {
		t.Fatalf("Export logs failed: %v", err)
	}

	// Traces
	traceCli := coltracepb.NewTraceServiceClient(conn)
	_, err = traceCli.Export(ctx, &coltracepb.ExportTraceServiceRequest{
		ResourceSpans: []*tracepb.ResourceSpans{{
			Resource: &resourcepb.Resource{Attributes: []*commonpb.KeyValue{kvStr("service.name", "grpc-svc")}},
			ScopeSpans: []*tracepb.ScopeSpans{{
				Spans: []*tracepb.Span{{
					TraceId:           []byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16},
					SpanId:            []byte{1, 2, 3, 4, 5, 6, 7, 8},
					Name:              "GRPC /export",
					Kind:              tracepb.Span_SPAN_KIND_SERVER,
					StartTimeUnixNano: 1735000101000000000,
					EndTimeUnixNano:   1735000101050000000,
				}},
			}},
		}},
	})
	if err != nil {
		t.Fatalf("Export traces failed: %v", err)
	}

	// Metrics
	metricsCli := colmetricspb.NewMetricsServiceClient(conn)
	_, err = metricsCli.Export(ctx, &colmetricspb.ExportMetricsServiceRequest{
		ResourceMetrics: []*metricspb.ResourceMetrics{{
			Resource: &resourcepb.Resource{Attributes: []*commonpb.KeyValue{kvStr("service.name", "grpc-svc")}},
			ScopeMetrics: []*metricspb.ScopeMetrics{{
				Metrics: []*metricspb.Metric{{
					Name: "grpc.requests",
					Unit: "1",
					Data: &metricspb.Metric_Sum{Sum: &metricspb.Sum{
						DataPoints: []*metricspb.NumberDataPoint{{
							TimeUnixNano: 1735000102000000000,
							Value:        &metricspb.NumberDataPoint_AsInt{AsInt: 99},
						}},
					}},
				}},
			}},
		}},
	})
	if err != nil {
		t.Fatalf("Export metrics failed: %v", err)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(received) != 3 {
		t.Fatalf("expected 3 gRPC batches, got %d", len(received))
	}
	if received[0].proto != "otlp_grpc_logs" || received[0].events[0].Attrs["body"] != "grpc log line" {
		t.Fatalf("unexpected logs batch: %+v", received[0])
	}
	if received[1].proto != "otlp_grpc_traces" || received[1].events[0].Attrs["latency_ms"] != 50.0 {
		t.Fatalf("unexpected traces batch: %+v", received[1])
	}
	if received[2].proto != "otlp_grpc_metrics" || received[2].events[0].Attrs["value"] != int64(99) {
		t.Fatalf("unexpected metrics batch: %+v", received[2])
	}
}
