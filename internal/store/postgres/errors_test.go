package postgres

import (
	"context"
	"errors"
	"fmt"
	"io"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"

	"market-ticker-service/internal/domain"
)

func TestMapError(t *testing.T) {
	for _, tc := range []struct{ cause, want error }{
		{&pgconn.PgError{Code: "40001"}, domain.ErrRetryableContention},
		{&pgconn.PgError{Code: "40P01"}, domain.ErrRetryableContention},
		{&pgconn.PgError{Code: "08006"}, domain.ErrUnavailable},
		{&pgconn.PgError{Code: "53300"}, domain.ErrUnavailable},
		{&pgconn.PgError{Code: "57P01"}, domain.ErrUnavailable},
		{io.ErrUnexpectedEOF, domain.ErrUnavailable},
	} {
		got := mapError(fmt.Errorf("read: %w", tc.cause))
		if !errors.Is(got, tc.want) || !errors.Is(got, tc.cause) {
			t.Errorf("mapped %v to %v, want %v", tc.cause, got, tc.want)
		}
	}
	for _, err := range []error{nil, context.Canceled, context.DeadlineExceeded, &pgconn.PgError{Code: "42601"}} {
		if mapError(err) != err {
			t.Errorf("unexpected classification: %v", err)
		}
	}
}
