package ledger

import (
	"context"
	"strconv"

	"trailhandoff/internal/model"
)

func (s *Store) Lane(ctx context.Context, id string) (model.Lane, error) {
	if err := model.Name(id, "lane id"); err != nil {
		return model.Lane{}, err
	}
	row, err := readLane(s.pool.QueryRow(ctx, "SELECT id,owner,epoch,changed_at FROM lanes WHERE id=$1", id))
	return row, missing(err, "lane")
}

func (s *Store) Device(ctx context.Context, id string) (model.Device, error) {
	if err := model.Name(id, "device id"); err != nil {
		return model.Device{}, err
	}
	row, err := readDevice(s.pool.QueryRow(ctx, "SELECT "+deviceFields+" FROM devices WHERE id=$1", id))
	return row, missing(err, "device")
}

func (s *Store) Command(ctx context.Context, id string) (model.Command, error) {
	if err := model.Hex(id, 32, "command id"); err != nil {
		return model.Command{}, err
	}
	row, err := readCommand(s.pool.QueryRow(ctx, "SELECT "+fields+" FROM commands WHERE id=$1", id))
	return row.Command, missing(err, "command")
}

func (s *Store) Lanes(ctx context.Context, cursor string, limit int) (model.Page[model.Lane], error) {
	c, err := model.DecodeCursor(cursor, "lanes")
	if err != nil {
		return model.Page[model.Lane]{}, err
	}
	result := model.Page[model.Lane]{Rows: make([]model.Lane, 0, limit)}
	rows, err := s.pool.Query(ctx, "SELECT id,owner,epoch,changed_at FROM lanes WHERE id>$1 ORDER BY id LIMIT $2", c.Key, limit+1)
	if err != nil {
		return result, err
	}
	defer rows.Close()
	for rows.Next() {
		lane, err := readLane(rows)
		if err != nil {
			return result, err
		}
		if len(result.Rows) == limit {
			c.Key = result.Rows[limit-1].ID
			result.Next = c.Encode()
			break
		}
		result.Rows = append(result.Rows, lane)
	}
	return result, rows.Err()
}

func (s *Store) Devices(ctx context.Context, lane, cursor string, limit int) (model.Page[model.Device], error) {
	result := model.Page[model.Device]{Rows: make([]model.Device, 0, limit)}
	if lane != "" {
		if err := model.Name(lane, "lane id"); err != nil {
			return result, err
		}
	}
	c, err := model.DecodeCursor(cursor, "devices/"+lane)
	if err != nil {
		return result, err
	}
	rows, err := s.pool.Query(ctx, "SELECT "+deviceFields+` FROM devices
		WHERE id>$1 AND ($2='' OR lane_id=$2) ORDER BY id LIMIT $3`, c.Key, lane, limit+1)
	if err != nil {
		return result, err
	}
	defer rows.Close()
	for rows.Next() {
		device, err := readDevice(rows)
		if err != nil {
			return result, err
		}
		if len(result.Rows) == limit {
			c.Key = result.Rows[limit-1].ID
			result.Next = c.Encode()
			break
		}
		result.Rows = append(result.Rows, device)
	}
	return result, rows.Err()
}

func (s *Store) Commands(ctx context.Context, deviceID, status, cursor string, limit int) (model.Page[model.Command], error) {
	result := model.Page[model.Command]{Rows: make([]model.Command, 0, limit)}
	if status != "" && !model.ValidStatus(status) {
		return result, model.Fail("invalid", "invalid command state")
	}
	c, err := model.DecodeCursor(cursor, "commands/"+deviceID+"/"+status)
	if err != nil {
		return result, err
	}
	info, err := s.Device(ctx, deviceID)
	if err != nil {
		return result, err
	}
	if cursor == "" {
		c.At = info.Admitted
	}
	if c.At > info.Admitted {
		return result, model.Fail("invalid", "cursor exceeds device submission head")
	}
	result.At = c.At
	query := "SELECT " + fields + ` FROM commands WHERE device_id=$1 AND device_order>$2
		AND device_order<=$3 AND ($4='' OR state=$4) ORDER BY device_order LIMIT $5`
	rows, err := s.pool.Query(ctx, query, deviceID, c.After, c.At, status, limit+1)
	if err != nil {
		return result, err
	}
	defer rows.Close()
	for rows.Next() {
		found, err := readCommand(rows)
		if err != nil {
			return result, err
		}
		if len(result.Rows) == limit {
			c.After = result.Rows[limit-1].Order
			result.Next = c.Encode()
			break
		}
		result.Rows = append(result.Rows, found.Command)
	}
	return result, rows.Err()
}

func (s *Store) Window(ctx context.Context, deviceID string, from, through int64, limit int) ([]model.Command, error) {
	rows, err := s.pool.Query(ctx, "SELECT "+fields+` FROM commands WHERE device_id=$1 AND device_order>=$2
		AND device_order<=$3 ORDER BY device_order LIMIT $4`, deviceID, from, through, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	result := make([]model.Command, 0, limit)
	for rows.Next() {
		entry, err := readCommand(rows)
		if err != nil {
			return nil, err
		}
		result = append(result, entry.Command)
	}
	return result, rows.Err()
}

func (s *Store) History(ctx context.Context, id string, after int64, limit int) (model.Page[model.History], error) {
	result := model.Page[model.History]{Rows: make([]model.History, 0, limit)}
	if _, err := s.Command(ctx, id); err != nil {
		return result, err
	}
	rows, err := s.pool.Query(ctx, `SELECT idx,kind,actor,coalesce(owner,''),coalesce(epoch,0),occurred_at
		FROM history WHERE command_id=$1 AND idx>$2 ORDER BY idx LIMIT $3`, id, after, limit+1)
	if err != nil {
		return result, err
	}
	defer rows.Close()
	for rows.Next() {
		var event model.History
		if err := rows.Scan(&event.Index, &event.Kind, &event.Actor, &event.Owner, &event.Epoch, &event.At); err != nil {
			return result, err
		}
		if len(result.Rows) == limit {
			result.Next = strconv.FormatInt(result.Rows[limit-1].Index, 10)
			break
		}
		result.Rows = append(result.Rows, event)
	}
	return result, rows.Err()
}

func (s *Store) Movements(ctx context.Context, id string, after int64, limit int) (model.Page[model.Movement], error) {
	result := model.Page[model.Movement]{Rows: make([]model.Movement, 0, limit)}
	if _, err := s.Lane(ctx, id); err != nil {
		return result, err
	}
	rows, err := s.pool.Query(ctx, `SELECT lane_id,old_owner,new_owner,epoch,operator_name,moved_at
		FROM movements WHERE lane_id=$1 AND epoch>$2 ORDER BY epoch LIMIT $3`, id, after, limit+1)
	if err != nil {
		return result, err
	}
	defer rows.Close()
	for rows.Next() {
		var event model.Movement
		if err := rows.Scan(&event.LaneID, &event.From, &event.To, &event.Epoch, &event.Operator, &event.At); err != nil {
			return result, err
		}
		if len(result.Rows) == limit {
			result.Next = strconv.FormatInt(result.Rows[limit-1].Epoch, 10)
			break
		}
		result.Rows = append(result.Rows, event)
	}
	return result, rows.Err()
}

type FleetState struct {
	Lanes     int64 `json:"lanes"`
	Devices   int64 `json:"devices"`
	Queued    int64 `json:"queued"`
	Revoking  int64 `json:"revoking"`
	Granted   int64 `json:"granted"`
	Applied   int64 `json:"applied"`
	Cancelled int64 `json:"cancelled"`
}

func (s *Store) State(ctx context.Context) (FleetState, error) {
	var result FleetState
	err := s.pool.QueryRow(ctx, `SELECT
		(SELECT count(*) FROM lanes), (SELECT count(*) FROM devices),
		count(*) FILTER(WHERE state='queued'), count(*) FILTER(WHERE state='revoke_pending'),
		count(*) FILTER(WHERE state='granted'), count(*) FILTER(WHERE state='applied'),
		count(*) FILTER(WHERE state='cancelled') FROM commands`).Scan(
		&result.Lanes, &result.Devices, &result.Queued, &result.Revoking, &result.Granted, &result.Applied, &result.Cancelled)
	return result, err
}
