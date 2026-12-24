package grpc

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"market-ticker-service/internal/domain"
)

func TestToGRPCError(t *testing.T) {
	for _, tc := range []struct {
		err    error
		code   codes.Code
		reason string
	}{
		{domain.ErrInvalidQuery, codes.InvalidArgument, "INVALID_CANDLE_QUERY"},
		{domain.ErrInvalidInterval, codes.InvalidArgument, "INVALID_CANDLE_INTERVAL"},
		{domain.ErrInvalidRange, codes.InvalidArgument, "INVALID_CANDLE_RANGE"},
		{domain.ErrInvalidLimit, codes.InvalidArgument, "INVALID_CANDLE_LIMIT"},
		{domain.ErrTickerNotReady, codes.Unavailable, "TICKER_NOT_READY"},
		{domain.ErrUnavailable, codes.Unavailable, "CANDLE_HISTORY_UNAVAILABLE"},
		{domain.ErrRetryableContention, codes.Aborted, "RETRYABLE_CONTENTION"},
		{errors.New("unexpected"), codes.Internal, "INTERNAL_ERROR"},
		{context.Canceled, codes.Canceled, ""},
		{context.DeadlineExceeded, codes.DeadlineExceeded, ""},
	} {
		t.Run(tc.err.Error(), func(t *testing.T) {
			st := status.Convert(ToGRPCError(fmt.Errorf("private detail: %w", tc.err)))
			if st.Code() != tc.code || strings.Contains(st.Message(), "private detail") {
				t.Fatalf("unexpected status %v", st)
			}
			if tc.reason == "" {
				return
			}
			details := st.Details()
			if len(details) != 1 {
				t.Fatalf("missing ErrorInfo: %v", st)
			}
			info, ok := details[0].(*errdetails.ErrorInfo)
			if !ok || info.Domain != "market.gridx" || info.Reason != tc.reason {
				t.Fatalf("unexpected details %v", details)
			}
		})
	}
	existing := status.Error(codes.NotFound, "missing")
	if ToGRPCError(nil) != nil || ToGRPCError(existing) != existing {
		t.Fatal("nil and existing statuses must pass through")
	}
}
