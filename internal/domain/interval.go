package domain

import "time"

type Interval string

// Intervals returns the lock order shared by all writers.
func Intervals() [6]Interval { return [...]Interval{"1m", "5m", "15m", "1h", "4h", "1d"} }

func (i Interval) Duration() time.Duration {
	switch i {
	case "1m":
		return time.Minute
	case "5m":
		return 5 * time.Minute
	case "15m":
		return 15 * time.Minute
	case "1h":
		return time.Hour
	case "4h":
		return 4 * time.Hour
	case "1d":
		return 24 * time.Hour
	}
	return 0
}

func (i Interval) Start(t time.Time) time.Time { return t.UTC().Truncate(i.Duration()) }
