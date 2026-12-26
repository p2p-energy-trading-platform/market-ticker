package grpc

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	marketv1 "github.com/p2p-energy-trading-platform/go-sdk/v2/gen/gridx/market/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"market-ticker-service/internal/domain"
)

func UnaryServerLogger(logger *slog.Logger) grpc.UnaryServerInterceptor {
	return func(
		ctx context.Context,
		req any,
		info *grpc.UnaryServerInfo,
		handler grpc.UnaryHandler,
	) (any, error) {
		start := time.Now()
		resp, err := handler(ctx, req)

		duration := time.Since(start)
		code := status.Code(err)

		logFn := logger.Info
		msg := "gRPC request completed"

		if code != codes.OK {
			switch code {
			case codes.InvalidArgument, codes.NotFound, codes.AlreadyExists, codes.Unauthenticated, codes.PermissionDenied,
				codes.FailedPrecondition, codes.Aborted:
				// Client-side errors
				logFn = logger.Warn
				msg = "gRPC client error"
			default:
				// Internal, Unknown
				logFn = logger.Error
				msg = "gRPC server error"
			}
		}

		attrs := []any{
			"method", info.FullMethod,
			"duration_ms", duration.Milliseconds(),
			"code", code.String(),
		}
		if err != nil {
			attrs = append(attrs, "error", err)
		}

		logFn(msg, attrs...)

		return resp, err
	}
}

func UnaryServerRecovery(logger *slog.Logger) grpc.UnaryServerInterceptor {
	return func(
		ctx context.Context,
		req any,
		info *grpc.UnaryServerInfo,
		handler grpc.UnaryHandler,
	) (resp any, err error) {
		defer func() {
			if r := recover(); r != nil {
				logger.Error("panic recovered in gRPC server",
					"method", info.FullMethod,
					"panic_type", fmt.Sprintf("%T", r),
				)
				err = ToGRPCError(domain.ErrInternal)
			}
		}()

		return handler(ctx, req)
	}
}

// Keep health RPCs available while the ticker catches up.
func (server *Server) requireReady(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
	if info.FullMethod == marketv1.MarketService_ListCandles_FullMethodName && !server.ready.Load() {
		return nil, ToGRPCError(domain.ErrTickerNotReady)
	}
	return handler(ctx, req)
}

func UnaryHistoryMetrics(
	observe func(string, time.Duration),
) grpc.UnaryServerInterceptor {
	return func(
		ctx context.Context,
		req any,
		info *grpc.UnaryServerInfo,
		handler grpc.UnaryHandler,
	) (any, error) {
		if observe == nil ||
			info.FullMethod != marketv1.MarketService_ListCandles_FullMethodName {
			return handler(ctx, req)
		}

		start := time.Now()
		response, err := handler(ctx, req)

		observe(status.Code(err).String(), time.Since(start))

		return response, err
	}
}
