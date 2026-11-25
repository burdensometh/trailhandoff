package ledger

import (
	"context"
	"fmt"
	"sort"

	"github.com/jackc/pgx/v5"

	"trailhandoff/internal/model"
)

func (s *Store) Move(ctx context.Context, request model.Cutover) ([]model.Movement, error) {
	if err := request.Validate(); err != nil {
		return nil, err
	}
	moves := append([]model.Move(nil), request.Moves...)
	sort.Slice(moves, func(i, j int) bool { return moves[i].LaneID < moves[j].LaneID })
	result := make([]model.Movement, 0, len(moves))
	err := transact(ctx, s.pool, pgx.TxOptions{}, func(tx pgx.Tx) error {
		before := make([]model.Lane, 0, len(moves))
		for _, move := range moves {
			lane, err := readLane(tx.QueryRow(ctx,
				"SELECT id,owner,epoch,changed_at FROM lanes WHERE id=$1 FOR NO KEY UPDATE", move.LaneID))
			if err != nil {
				return missing(err, "lane "+move.LaneID)
			}
			if lane.Epoch != move.FromEpoch {
				return model.Fail("stale_epoch", fmt.Sprintf("lane %s is at epoch %d", lane.ID, lane.Epoch))
			}
			if lane.Owner == move.To {
				return model.Fail("conflict", "lane "+lane.ID+" already belongs to the requested owner")
			}
			if lane.Epoch >= model.MaxSequence {
				return model.Fail("conflict", "lane epoch is exhausted")
			}
			before = append(before, lane)
		}
		for i, move := range moves {
			old := before[i]
			changed, err := readLane(tx.QueryRow(ctx, `UPDATE lanes
				SET owner=$2, epoch=epoch+1, changed_at=clock_timestamp() WHERE id=$1
				RETURNING id,owner,epoch,changed_at`, old.ID, move.To))
			if err != nil {
				return err
			}
			if _, err := tx.Exec(ctx, `INSERT INTO movements (lane_id,epoch,old_owner,new_owner,operator_name,moved_at)
				VALUES ($1,$2,$3,$4,$5,$6)`, old.ID, changed.Epoch, old.Owner, changed.Owner, request.Operator, changed.ChangedAt); err != nil {
				return err
			}
			result = append(result, model.Movement{
				LaneID: old.ID, From: old.Owner, To: changed.Owner,
				Epoch: changed.Epoch, Operator: request.Operator, At: changed.ChangedAt,
			})
		}
		return nil
	})
	return result, err
}

func (s *Store) Summary(ctx context.Context, id string) (model.LaneSummary, error) {
	if err := model.Name(id, "lane id"); err != nil {
		return model.LaneSummary{}, err
	}
	var result model.LaneSummary
	err := s.pool.QueryRow(ctx, `
		SELECT l.id, l.owner, l.epoch, l.changed_at,
			(SELECT count(*) FROM devices WHERE lane_id=l.id),
			count(*) FILTER(WHERE c.state='queued'),
			count(*) FILTER(WHERE c.state='revoke_pending'),
			count(*) FILTER(WHERE c.state='granted'),
			count(*) FILTER(WHERE c.state='granted' AND c.grant_epoch<>l.epoch),
			count(*) FILTER(WHERE c.state IN ('applied','cancelled'))
		FROM lanes l LEFT JOIN commands c ON c.lane_id=l.id
		WHERE l.id=$1 GROUP BY l.id`, id).Scan(&result.Lane.ID, &result.Lane.Owner, &result.Lane.Epoch, &result.Lane.ChangedAt,
		&result.Devices, &result.Queued, &result.Revoking, &result.Granted, &result.OldGrants, &result.Terminal)
	return result, missing(err, "lane")
}
