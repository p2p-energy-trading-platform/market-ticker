package worker

import (
	"context"
	"errors"
	"fmt"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
)

type Progress struct {
	Admin         *kadm.Client
	Topic, Group  string
	initialStarts Offsets
}

type PartitionStore interface {
	CheckPartition(context.Context, string, int32, int64, int64, int64) error
}

type Offsets map[int32]int64

func (p Progress) stable(ctx context.Context) (Offsets, error) {
	ends, err := p.Admin.ListCommittedOffsets(ctx, p.Topic)
	if err != nil {
		return nil, err
	}
	if err = ends.Error(); err != nil {
		return nil, err
	}
	if len(ends[p.Topic]) == 0 {
		return nil, errors.New("missing input partitions")
	}
	result := Offsets{}
	for id, v := range ends[p.Topic] {
		if v.Offset < 0 || id < 0 {
			return nil, errors.New("unknown stable offset")
		}
		result[id] = v.Offset
	}
	return result, nil
}

func (p Progress) committed(ctx context.Context) (Offsets, error) {
	rows, err := p.Admin.FetchOffsetsForTopics(kadm.RequireStable(ctx), p.Group, p.Topic)
	if err != nil {
		return nil, err
	}
	if err = rows.Error(); err != nil {
		return nil, err
	}
	offsets := Offsets{}
	for id, row := range rows[p.Topic] {
		offsets[id] = row.At
		// A verified empty partition can have a nonzero retained start.
		if row.At == -1 {
			if start, ok := p.initialStarts[id]; ok {
				offsets[id] = start
			}
		}
	}
	return offsets, nil
}

// Initialize runs before the first poll, so an existing group cannot silently
// skip the part of its history that is no longer retained.
func (p *Progress) Initialize(ctx context.Context, store PartitionStore) error {
	starts, err := p.Admin.ListStartOffsets(ctx, p.Topic)
	if err != nil {
		return err
	}
	if err = starts.Error(); err != nil {
		return err
	}
	committed, err := p.committed(ctx)
	fresh := errors.Is(err, kerr.GroupIDNotFound)
	if err != nil && !fresh {
		return err
	}
	ends, err := p.stable(ctx)
	if err != nil {
		return err
	}
	p.initialStarts = make(Offsets)
	for id, end := range ends {
		start, ok := starts.Lookup(p.Topic, id)
		if !ok || start.Offset < 0 || start.Offset > end {
			return errors.New("unknown retained range")
		}
		offset, ok := committed[id]
		if fresh {
			offset = -1
		} else if !ok {
			return errors.New("missing group offset")
		}
		p.initialStarts[id] = start.Offset
		if err := store.CheckPartition(ctx, p.Topic, id, start.Offset, end, offset); err != nil {
			return fmt.Errorf("partition %d: %w", id, err)
		}
	}
	return nil
}

func caughtUp(target, current Offsets) bool {
	if len(target) == 0 || len(target) != len(current) {
		return false
	}
	for id, end := range target {
		offset, ok := current[id]
		if !ok || end < 0 || (end > 0 && offset < end) {
			return false
		}
	}
	return true
}
