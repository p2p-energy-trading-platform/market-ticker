package domain

import "errors"

// ReasonCode is the stable reason returned in google.rpc.ErrorInfo.
type ReasonCode string

const (
	ReasonInvalidQuery        ReasonCode = "INVALID_CANDLE_QUERY"
	ReasonInvalidInterval     ReasonCode = "INVALID_CANDLE_INTERVAL"
	ReasonInvalidRange        ReasonCode = "INVALID_CANDLE_RANGE"
	ReasonInvalidLimit        ReasonCode = "INVALID_CANDLE_LIMIT"
	ReasonTickerNotReady      ReasonCode = "TICKER_NOT_READY"
	ReasonHistoryUnavailable  ReasonCode = "CANDLE_HISTORY_UNAVAILABLE"
	ReasonRetryableContention ReasonCode = "RETRYABLE_CONTENTION"
	ReasonInternalError       ReasonCode = "INTERNAL_ERROR"
)

var (
	ErrInvalidQuery        = errors.New("invalid candle request")
	ErrInvalidInterval     = errors.New("unsupported candle interval")
	ErrInvalidRange        = errors.New("invalid candle time range")
	ErrInvalidLimit        = errors.New("candle limit must be between 1 and 500")
	ErrTickerNotReady      = errors.New("ticker is catching up")
	ErrUnavailable         = errors.New("candle history unavailable")
	ErrRetryableContention = errors.New("transaction contention, retry")
	ErrInternal            = errors.New("internal server error")
	ErrOverflow            = errors.New("candle arithmetic overflow")
)
