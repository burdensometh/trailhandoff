package ledger

import (
	"context"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"

	"trailhandoff/internal/model"
)

func (s *Store) Readiness(ctx context.Context, laneID, encoded string, limit int) (model.TransferPage, error) {
	result := model.TransferPage{Rows: make([]model.TransferDevice, 0, limit)}
	if err := model.Name(laneID, "lane id"); err != nil {
		return result, err
	}
	cursor, err := model.DecodeCursor(encoded, "readiness/"+laneID)
	if err != nil {
		return result, err
	}
	options := pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly}
	err = transact(ctx, s.pool, options, func(tx pgx.Tx) error {
		lane, err := readLane(tx.QueryRow(ctx, "SELECT id,owner,epoch,changed_at FROM lanes WHERE id=$1", laneID))
		if err != nil {
			return missing(err, "lane")
		}
		result.Lane = lane
		if encoded != "" && cursor.At != lane.Epoch {
			return model.Fail("stale_epoch", "route changed to epoch "+strconv.FormatInt(lane.Epoch, 10)+" during readiness scan")
		}
		rows, err := tx.Query(ctx, `SELECT d.id, d.simulator, d.admitted, d.completed,
			c.id, c.device_order, c.state, c.created_at, c.grant_owner, c.grant_epoch, c.disposition, c.issued_at
			FROM devices d LEFT JOIN commands c ON c.device_id=d.id AND c.device_order=d.completed+1
			WHERE d.lane_id=$1 AND d.id>$2 ORDER BY d.id LIMIT $3`, laneID, cursor.Key, limit+1)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			row, err := readTransferDevice(rows)
			if err != nil {
				return err
			}
			if len(result.Rows) == limit {
				cursor.Key = result.Rows[limit-1].ID
				cursor.At = lane.Epoch
				result.Next = cursor.Encode()
				break
			}
			result.Rows = append(result.Rows, row)
		}
		return rows.Err()
	})
	return result, err
}

func readTransferDevice(row scanner) (model.TransferDevice, error) {
	var result model.TransferDevice
	var command, state, owner, disposition *string
	var order, epoch *int64
	var created, issued *time.Time
	err := row.Scan(&result.ID, &result.Simulator, &result.Admitted, &result.Completed,
		&command, &order, &state, &created, &owner, &epoch, &disposition, &issued)
	if err != nil {
		return result, err
	}
	if command == nil {
		return result, nil
	}
	result.Head = &model.TransferHead{CommandID: *command, Order: *order, State: *state, AdmittedAt: *created}
	if issued != nil {
		result.Head.Authorization = &model.GrantSummary{
			Owner: *owner, Epoch: *epoch, Disposition: *disposition, IssuedAt: *issued,
		}
	}
	return result, nil
}
