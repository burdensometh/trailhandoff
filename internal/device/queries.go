package device

import (
	"os"
	"sort"

	"trailhandoff/internal/model"
)

func metrics(j *journal) model.DeviceMetrics {
	var sealedBytes int64
	for _, path := range j.segments {
		if info, err := os.Stat(path); err == nil {
			sealedBytes += info.Size()
		}
	}
	return model.DeviceMetrics{
		DeviceID: j.id, Order: int64(len(j.receipts)), Retained: len(j.seed.Samples) - len(j.removedAt),
		Removed: len(j.removedAt), Applied: j.applied, Cancelled: j.cancelled, Replays: j.replays,
		JournalBytes: j.bytes, SealedBytes: sealedBytes, SealedThrough: j.sealedThrough,
		Segments: len(j.segments), TailRecovered: j.tailRecovered,
	}
}

func (s *Store) Metrics(id string) (model.DeviceMetrics, error) {
	var result model.DeviceMetrics
	err := s.withCell(id, nil, func(c *cell) error {
		result = metrics(c.journal)
		return nil
	})
	return result, err
}

func (s *Store) Receipt(id, command string) (model.Receipt, error) {
	if err := model.Hex(command, 32, "command id"); err != nil {
		return model.Receipt{}, err
	}
	var result model.Receipt
	err := s.withCell(id, nil, func(c *cell) error {
		sequence := c.journal.commands[command]
		if sequence == 0 {
			return model.Fail("not_found", "command receipt is absent")
		}
		result = c.journal.receipts[sequence-1]
		return nil
	})
	return result, err
}

func (s *Store) Receipts(id string, start, end int64, limit int) (model.Page[model.Receipt], error) {
	result := model.Page[model.Receipt]{Rows: []model.Receipt{}}
	err := s.withCell(id, nil, func(c *cell) error {
		j := c.journal
		result.At = int64(len(j.receipts))
		if start > result.At {
			return nil
		}
		stop := min(end, result.At, start+int64(limit)-1)
		if stop >= start {
			result.Rows = append(result.Rows, j.receipts[start-1:stop]...)
		}
		return nil
	})
	return result, err
}

func (s *Store) Inventory(id string, cursor string, limit int) (model.Inventory, error) {
	result := model.Inventory{DeviceID: id, Samples: make([]model.Sample, 0, limit)}
	stream, err := model.DecodeCursor(cursor, "inventory/"+id)
	if err != nil {
		return result, err
	}
	err = s.withCell(id, nil, func(c *cell) error {
		j := c.journal
		if cursor == "" {
			stream.At = int64(len(j.receipts))
		}
		if stream.At > int64(len(j.receipts)) {
			return model.Fail("invalid", "inventory cursor is ahead of the device")
		}
		result.AppliedThrough = stream.At
		first := sort.Search(len(j.seed.Samples), func(i int) bool { return j.seed.Samples[i].ID > stream.Key })
		for _, sample := range j.seed.Samples[first:] {
			removed := j.removedAt[sample.ID]
			if removed > 0 && removed <= stream.At {
				continue
			}
			if len(result.Samples) == limit {
				stream.Key = result.Samples[limit-1].ID
				result.Next = stream.Encode()
				return nil
			}
			result.Samples = append(result.Samples, sample)
		}
		return nil
	})
	return result, err
}
