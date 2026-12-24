package redis

import "market-ticker-service/internal/domain"

// The interval hash tag keeps both cache keys in the same Redis Cluster slot.
func candlePrefix(interval domain.Interval) string {
	return "market-ticker:{" + string(interval) + "}:"
}

func CandleStartsKey(interval domain.Interval) string {
	return candlePrefix(interval) + "starts"
}

func CandlesKey(interval domain.Interval) string {
	return candlePrefix(interval) + "candles"
}

func CandleUpdatesChannel(interval domain.Interval) string {
	return candlePrefix(interval) + "updates"
}

func CandleRefreshChannel(interval domain.Interval) string {
	return candlePrefix(interval) + "refresh"
}
