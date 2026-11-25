package ledger

import (
	"context"
	"time"

	"trailhandoff/internal/model"
)

func (s *Store) Hints(ctx context.Context, limit int) ([]model.Hint, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT c.id, c.device_id, c.device_order, l.owner, l.epoch
		FROM devices d JOIN commands c ON c.device_id=d.id AND c.device_order=d.completed+1
		JOIN lanes l ON l.id=d.lane_id
		WHERE d.completed<d.admitted AND c.state IN ('queued','revoke_pending','granted')
			AND (c.emit_epoch<>l.epoch OR c.next_emit<=clock_timestamp())
		ORDER BY CASE WHEN c.emit_epoch<>l.epoch THEN least(c.next_emit,l.changed_at) ELSE c.next_emit END, c.id
		LIMIT $1`, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	result := make([]model.Hint, 0, limit)
	for rows.Next() {
		entry := model.Hint{Version: 1}
		if err := rows.Scan(&entry.CommandID, &entry.DeviceID, &entry.Order, &entry.Owner, &entry.Epoch); err != nil {
			return nil, err
		}
		result = append(result, entry)
	}
	return result, rows.Err()
}

func (s *Store) MarkPublished(ctx context.Context, h model.Hint, retry time.Duration) error {
	_, err := s.pool.Exec(ctx, `
		UPDATE commands c SET emit_epoch=$2, next_emit=clock_timestamp()+($3::bigint * interval '1 millisecond')
		WHERE c.id=$1 AND c.emit_epoch<=$2 AND c.state IN ('queued','revoke_pending','granted')`,
		h.CommandID, h.Epoch, retry.Milliseconds())
	return err
}
