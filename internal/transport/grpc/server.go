package grpc

import (
	"fmt"
	"log/slog"
	"net"
	"sync/atomic"
	"time"

	marketv1 "github.com/p2p-energy-trading-platform/go-sdk/v2/gen/gridx/market/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/health"
	"google.golang.org/grpc/health/grpc_health_v1"
)

const gracefulStopTimeout = 5 * time.Second

// Services holds the handlers this server registers next to the health service.
type Services struct {
	Market         marketv1.MarketServiceServer
	ObserveHistory func(string, time.Duration)
}

type Server struct {
	address string
	ready   atomic.Bool
	server  *grpc.Server
	health  *health.Server
	logger  *slog.Logger
}

func New(address string, logger *slog.Logger, services Services) *Server {
	if logger == nil {
		logger = slog.Default()
	}
	s := &Server{address: address, logger: logger, health: health.NewServer()}
	s.server = grpc.NewServer(
		grpc.MaxRecvMsgSize(4<<20),
		grpc.MaxSendMsgSize(4<<20),
		grpc.ChainUnaryInterceptor(
			UnaryServerLogger(logger),
			UnaryHistoryMetrics(services.ObserveHistory),
			UnaryServerRecovery(logger),
			s.requireReady,
		),
	)
	grpc_health_v1.RegisterHealthServer(s.server, s.health)
	if services.Market != nil {
		marketv1.RegisterMarketServiceServer(s.server, services.Market)
	}
	s.SetReady(false)
	return s
}

// Listen binds the server's address, so a port conflict can fail startup before
// the blocking Serve runs.
func (server *Server) Listen() (net.Listener, error) {
	listener, err := net.Listen("tcp", server.address)

	if err != nil {
		return nil, fmt.Errorf("listen grpc: %w", err)
	}

	return listener, nil
}

func (server *Server) Serve(listener net.Listener) error {
	server.logger.Info("starting gRPC server", "address", listener.Addr().String())

	if err := server.server.Serve(listener); err != nil {
		return fmt.Errorf("serve grpc: %w", err)
	}

	return nil
}

func (server *Server) SetReady(ready bool) {
	status := grpc_health_v1.HealthCheckResponse_NOT_SERVING

	if ready {
		status = grpc_health_v1.HealthCheckResponse_SERVING
	}

	server.ready.Store(ready)
	server.health.SetServingStatus("", status)
	server.health.SetServingStatus(marketv1.MarketService_ServiceDesc.ServiceName, status)
}

func (server *Server) Stop() {
	stopped := make(chan struct{})

	go func() {
		defer close(stopped)
		server.server.GracefulStop()
	}()

	timer := time.NewTimer(gracefulStopTimeout)
	defer timer.Stop()

	select {
	case <-stopped:
		server.logger.Info("gRPC server stopped gracefully")
		return
	case <-timer.C:
		server.logger.Warn("gRPC graceful shutdown timed out, forcing stop")
		server.server.Stop()
		<-stopped
	}
}
