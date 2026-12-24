package grpc

import (
	"context"
	"errors"

	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"market-ticker-service/internal/domain"
)

const errorDomain = "market.gridx"

type errorMapping struct {
	target error
	code   codes.Code
	reason domain.ReasonCode
}

var domainErrors = []errorMapping{
	{domain.ErrInvalidQuery, codes.InvalidArgument, domain.ReasonInvalidQuery},
	{domain.ErrInvalidInterval, codes.InvalidArgument, domain.ReasonInvalidInterval},
	{domain.ErrInvalidRange, codes.InvalidArgument, domain.ReasonInvalidRange},
	{domain.ErrInvalidLimit, codes.InvalidArgument, domain.ReasonInvalidLimit},
	{domain.ErrTickerNotReady, codes.Unavailable, domain.ReasonTickerNotReady},
	{domain.ErrUnavailable, codes.Unavailable, domain.ReasonHistoryUnavailable},
	{domain.ErrRetryableContention, codes.Aborted, domain.ReasonRetryableContention},
}

func ToGRPCError(err error) error {
	if err == nil {
		return nil
	}
	if _, ok := status.FromError(err); ok {
		return err
	}
	if errors.Is(err, context.Canceled) {
		return status.Error(codes.Canceled, "request canceled")
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return status.Error(codes.DeadlineExceeded, "deadline exceeded")
	}
	for _, mapping := range domainErrors {
		if errors.Is(err, mapping.target) {
			// Use only the public sentinel message. Wrapped causes can contain SQL or connection details.
			return statusWithReason(mapping.code, mapping.reason, mapping.target.Error())
		}
	}
	return statusWithReason(codes.Internal, domain.ReasonInternalError, domain.ErrInternal.Error())
}

func statusWithReason(code codes.Code, reason domain.ReasonCode, message string) error {
	st := status.New(code, message)
	withInfo, err := st.WithDetails(&errdetails.ErrorInfo{Reason: string(reason), Domain: errorDomain})
	if err != nil {
		return st.Err()
	}
	return withInfo.Err()
}
