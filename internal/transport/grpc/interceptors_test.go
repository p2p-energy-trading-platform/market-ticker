package grpc

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestUnaryRecoveryAndLogging(t *testing.T) {
	var logs bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logs, nil))
	info := &grpc.UnaryServerInfo{FullMethod: "/test/Panic"}
	handler := func(context.Context, any) (any, error) { panic("sensitive value") }
	_, err := UnaryServerLogger(logger)(t.Context(), nil, info, func(ctx context.Context, req any) (any, error) {
		return UnaryServerRecovery(logger)(ctx, req, info, handler)
	})
	if status.Code(err) != codes.Internal || strings.Contains(err.Error(), "sensitive value") {
		t.Fatalf("unexpected panic status: %v", err)
	}
	for _, key := range []string{info.FullMethod, "duration_ms", "Internal", "panic recovered"} {
		if !strings.Contains(logs.String(), key) {
			t.Errorf("missing %q in %s", key, logs.String())
		}
	}
	if strings.Contains(logs.String(), "sensitive value") {
		t.Fatal("panic payload leaked into logs")
	}
}
