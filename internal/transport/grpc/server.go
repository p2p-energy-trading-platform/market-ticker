package grpc

import (
	"google.golang.org/grpc"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
)

func NewServer() *grpc.Server {
	server := grpc.NewServer()
	readiness := health.NewServer()
	// Stay unavailable until migrations and initial consumer catch-up are wired.
	readiness.SetServingStatus("", healthpb.HealthCheckResponse_NOT_SERVING)
	healthpb.RegisterHealthServer(server, readiness)
	return server
}
