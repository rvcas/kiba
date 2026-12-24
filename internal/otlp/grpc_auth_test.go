package otlp

import (
	"context"
	"net"
	"testing"

	collogspb "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	logspb "go.opentelemetry.io/proto/otlp/logs/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/rvcas/kiba/internal/wire"
)

func TestOTLPGRPCBearerAndAPIKeyAuth(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen failed: %v", err)
	}
	var got int
	srv := NewGRPCServerWithAuth(func(_ string, events []wire.IngestEvent) error {
		got += len(events)
		return nil
	}, []string{"tok-a", "tok-b"})
	go func() { _ = srv.Serve(lis) }()
	defer srv.Stop()

	conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("dial failed: %v", err)
	}
	defer conn.Close()

	// Health check stays open for Kubernetes probes.
	hc := healthpb.NewHealthClient(conn)
	if _, err := hc.Check(context.Background(), &healthpb.HealthCheckRequest{}); err != nil {
		t.Fatalf("expected unauthenticated gRPC health check to succeed, got %v", err)
	}

	logsClient := collogspb.NewLogsServiceClient(conn)
	req := &collogspb.ExportLogsServiceRequest{
		ResourceLogs: []*logspb.ResourceLogs{{
			ScopeLogs: []*logspb.ScopeLogs{{
				LogRecords: []*logspb.LogRecord{{TimeUnixNano: 123456}},
			}},
		}},
	}

	if _, err := logsClient.Export(context.Background(), req); status.Code(err) != codes.Unauthenticated {
		t.Fatalf("expected Unauthenticated without token, got %v", err)
	}
	badCtx := metadata.AppendToOutgoingContext(context.Background(), "authorization", "Bearer wrong")
	if _, err := logsClient.Export(badCtx, req); status.Code(err) != codes.Unauthenticated {
		t.Fatalf("expected Unauthenticated with wrong token, got %v", err)
	}

	bearerCtx := metadata.AppendToOutgoingContext(context.Background(), "authorization", "Bearer tok-a")
	if _, err := logsClient.Export(bearerCtx, req); err != nil {
		t.Fatalf("expected Bearer tok-a to succeed, got %v", err)
	}
	keyCtx := metadata.AppendToOutgoingContext(context.Background(), "x-api-key", "tok-b")
	if _, err := logsClient.Export(keyCtx, req); err != nil {
		t.Fatalf("expected x-api-key tok-b to succeed, got %v", err)
	}
	if got != 2 {
		t.Fatalf("expected 2 ingested records, got %d", got)
	}
}
