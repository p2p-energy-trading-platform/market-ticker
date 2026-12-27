package worker

import (
	"context"
	"errors"
	"maps"
	"testing"
	"time"
)

func TestArchiveBacklogAge(t *testing.T) {
	now := time.Now().UTC()

	age, err := archiveBacklogAge(
		map[int32]int64{0: 10, 1: 20},
		map[int32]time.Time{
			0: now.Add(-30 * time.Second),
			1: now.Add(-120 * time.Second),
		},
		now,
	)

	if err != nil || age != 120*time.Second {
		t.Fatalf("unexpected oldest age: %s %v", age, err)
	}

	tests := map[string]map[int32]time.Time{
		"missing partition":   {0: now},
		"incorrect partition": {0: now, 2: now},
		"zero timestamp":      {0: now, 1: {}},
		"future timestamp": {
			0: now,
			1: now.Add(time.Minute),
		},
	}

	for name, heads := range tests {
		t.Run(name, func(t *testing.T) {
			_, err := archiveBacklogAge(
				map[int32]int64{0: 10, 1: 20},
				heads,
				now,
			)

			if err == nil {
				t.Fatal("invalid timestamps accepted")
			}
		})
	}
}

func TestArchiveAgeEmptyBacklog(t *testing.T) {
	age, err := sampleArchiveAge(
		t.Context(),
		Offsets{0: 10},
		map[int32]int64{0: 0},
		func(context.Context, map[int32]int64) (map[int32]time.Time, error) {
			t.Fatal("unexpected Kafka read for empty backlog")
			return nil, nil
		},
	)

	if err != nil || age != 0 {
		t.Fatalf("unexpected empty backlog age: %s %v", age, err)
	}
}

func TestArchiveAgeReadsOnlyPendingPartitions(t *testing.T) {
	failure := errors.New("Kafka unavailable")

	_, err := sampleArchiveAge(
		t.Context(),
		Offsets{0: 10, 1: 20, 2: 30},
		map[int32]int64{0: 4, 1: 0, 2: 6},
		func(_ context.Context, offsets map[int32]int64) (map[int32]time.Time, error) {
			if !maps.Equal(offsets, map[int32]int64{0: 10, 2: 30}) {
				t.Fatalf("incorrect pending offsets: %v", offsets)
			}

			return nil, failure
		},
	)

	if !errors.Is(err, failure) {
		t.Fatalf("expected measurement failure, got %v", err)
	}
}
