package worker

import (
	"maps"
	"testing"
)

func TestCalculateConsumerLag(t *testing.T) {
	lag, err := calculateConsumerLag(
		Offsets{0: 100, 1: 50},
		Offsets{0: 80, 1: 50},
	)

	if err != nil {
		t.Fatal(err)
	}

	if !maps.Equal(lag, map[int32]int64{0: 20, 1: 0}) {
		t.Fatalf("unexpected lag: %v", lag)
	}

	tests := []struct {
		name    string
		ends    Offsets
		current Offsets
	}{
		{"empty", Offsets{}, Offsets{}},
		{"missing partition", Offsets{0: 10, 1: 20}, Offsets{0: 5}},
		{"wrong partition", Offsets{0: 10}, Offsets{1: 5}},
		{"unknown offset", Offsets{0: 10}, Offsets{0: -1}},
		{"offset ahead", Offsets{0: 10}, Offsets{0: 11}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if _, err := calculateConsumerLag(tt.ends, tt.current); err == nil {
				t.Fatal("invalid offsets were accepted")
			}
		})
	}
}
