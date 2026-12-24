package otlp

import (
	"context"
	"crypto/subtle"
	"net"
	"strings"

	collogspb "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	colmetricspb "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	coltracepb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	_ "google.golang.org/grpc/encoding/gzip" // Register gzip decompressor for OTLP/gRPC clients.
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/rvcas/kiba/internal/wire"
)

// IngestFunc receives decoded Kiba wire events from an OTLP/gRPC Export RPC.
// protocol is one of "otlp_grpc_logs", "otlp_grpc_traces", or "otlp_grpc_metrics".
type IngestFunc func(protocol string, events []wire.IngestEvent) error

// MaxGRPCMessageBytes caps incoming OTLP/gRPC Export payloads at 64 MiB.
const MaxGRPCMessageBytes = 64 << 20

// GRPCServer wraps a google.golang.org/grpc Server exposing OpenTelemetry
// LogsService, TraceService, MetricsService, and grpc.health.v1.Health.
type GRPCServer struct {
	server *grpc.Server
	health *health.Server
}

type logsService struct {
	collogspb.UnimplementedLogsServiceServer
	ingest IngestFunc
}

func (s *logsService) Export(_ context.Context, req *collogspb.ExportLogsServiceRequest) (*collogspb.ExportLogsServiceResponse, error) {
	events := LogsRequestToEvents(req)
	if len(events) > 0 && s.ingest != nil {
		if err := s.ingest("otlp_grpc_logs", events); err != nil {
			return nil, status.Errorf(codes.Unavailable, "ingest OTLP/gRPC logs: %v", err)
		}
	}
	return &collogspb.ExportLogsServiceResponse{}, nil
}

type traceService struct {
	coltracepb.UnimplementedTraceServiceServer
	ingest IngestFunc
}

func (s *traceService) Export(_ context.Context, req *coltracepb.ExportTraceServiceRequest) (*coltracepb.ExportTraceServiceResponse, error) {
	events := TraceRequestToEvents(req)
	if len(events) > 0 && s.ingest != nil {
		if err := s.ingest("otlp_grpc_traces", events); err != nil {
			return nil, status.Errorf(codes.Unavailable, "ingest OTLP/gRPC traces: %v", err)
		}
	}
	return &coltracepb.ExportTraceServiceResponse{}, nil
}

type metricsService struct {
	colmetricspb.UnimplementedMetricsServiceServer
	ingest IngestFunc
}

func (s *metricsService) Export(_ context.Context, req *colmetricspb.ExportMetricsServiceRequest) (*colmetricspb.ExportMetricsServiceResponse, error) {
	events := MetricsRequestToEvents(req)
	if len(events) > 0 && s.ingest != nil {
		if err := s.ingest("otlp_grpc_metrics", events); err != nil {
			return nil, status.Errorf(codes.Unavailable, "ingest OTLP/gRPC metrics: %v", err)
		}
	}
	return &colmetricspb.ExportMetricsServiceResponse{}, nil
}

func authUnaryInterceptor(tokens []string) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		if strings.HasPrefix(info.FullMethod, "/grpc.health.v1.Health/") {
			return handler(ctx, req)
		}
		md, _ := metadata.FromIncomingContext(ctx)
		candidate := ""
		if authVals := md.Get("authorization"); len(authVals) > 0 {
			raw := strings.TrimSpace(authVals[0])
			if len(raw) >= 7 && strings.EqualFold(raw[:7], "Bearer ") {
				candidate = strings.TrimSpace(raw[7:])
			}
		}
		if candidate == "" {
			if keyVals := md.Get("x-api-key"); len(keyVals) > 0 {
				candidate = strings.TrimSpace(keyVals[0])
			}
		}
		if candidate == "" {
			return nil, status.Error(codes.Unauthenticated, "missing bearer token or x-api-key metadata")
		}
		matched := false
		for _, tok := range tokens {
			if subtle.ConstantTimeCompare([]byte(candidate), []byte(tok)) == 1 {
				matched = true
			}
		}
		if !matched {
			return nil, status.Error(codes.Unauthenticated, "invalid ingest token")
		}
		return handler(ctx, req)
	}
}

// NewGRPCServer builds an OTLP/gRPC server ready to Serve on a net.Listener (default port :4317).
func NewGRPCServer(ingest IngestFunc, extraOpts ...grpc.ServerOption) *GRPCServer {
	return NewGRPCServerWithAuth(ingest, nil, extraOpts...)
}

// NewGRPCServerWithAuth builds an OTLP/gRPC server enforcing bearer/API-key metadata when tokens is non-empty.
func NewGRPCServerWithAuth(ingest IngestFunc, tokens []string, extraOpts ...grpc.ServerOption) *GRPCServer {
	opts := make([]grpc.ServerOption, 0, len(extraOpts)+2)
	opts = append(opts, grpc.MaxRecvMsgSize(MaxGRPCMessageBytes))
	var clean []string
	for _, t := range tokens {
		if s := strings.TrimSpace(t); s != "" {
			clean = append(clean, s)
		}
	}
	if len(clean) > 0 {
		opts = append(opts, grpc.UnaryInterceptor(authUnaryInterceptor(clean)))
	}
	opts = append(opts, extraOpts...)

	srv := grpc.NewServer(opts...)
	hs := health.NewServer()
	hs.SetServingStatus("", healthpb.HealthCheckResponse_SERVING)

	collogspb.RegisterLogsServiceServer(srv, &logsService{ingest: ingest})
	coltracepb.RegisterTraceServiceServer(srv, &traceService{ingest: ingest})
	colmetricspb.RegisterMetricsServiceServer(srv, &metricsService{ingest: ingest})
	healthpb.RegisterHealthServer(srv, hs)

	return &GRPCServer{server: srv, health: hs}
}

// Serve accepts incoming OTLP/gRPC connections on lis.
func (g *GRPCServer) Serve(lis net.Listener) error {
	return g.server.Serve(lis)
}

// GracefulStop stops accepting new RPCs and waits for in-flight RPCs to finish.
func (g *GRPCServer) GracefulStop() {
	g.health.SetServingStatus("", healthpb.HealthCheckResponse_NOT_SERVING)
	g.server.GracefulStop()
}

// Stop forcibly terminates the gRPC server.
func (g *GRPCServer) Stop() {
	g.health.SetServingStatus("", healthpb.HealthCheckResponse_NOT_SERVING)
	g.server.Stop()
}

// Server returns the underlying *grpc.Server.
func (g *GRPCServer) Server() *grpc.Server {
	return g.server
}
