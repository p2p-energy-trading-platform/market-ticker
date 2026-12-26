package worker

import (
	"context"
	"errors"
)

type ArchiveProgress struct {
	Progress
}

func (p ArchiveProgress) committed(ctx context.Context) (Offsets, error) {
	current, err := p.Progress.committed(ctx)
	if err != nil {
		return nil, err
	}

	starts, err := p.Admin.ListStartOffsets(ctx, p.Topic)
	if err != nil {
		return nil, err
	}

	if err = starts.Error(); err != nil {
		return nil, err
	}

	if len(current) == 0 || len(current) != len(starts[p.Topic]) {
		return nil, errors.New("incomplete archive partition offsets")
	}

	for partition, offset := range current {
		start, ok := starts.Lookup(p.Topic, partition)

		if !ok || start.Offset < 0 {
			return nil, errors.New("unknown archive retained range")
		}

		if offset == -1 && start.Offset == 0 {
			current[partition] = 0
			continue
		}

		if offset < start.Offset {
			return nil, errors.New("archive offset precedes retained history")
		}
	}

	return current, nil
}
