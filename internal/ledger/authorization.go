package ledger

import (
	"context"
	"crypto/subtle"

	"github.com/jackc/pgx/v5"

	"trailhandoff/internal/model"
)

func commandPlacement(ctx context.Context, tx pgx.Tx, id string) (deviceID, laneID string, err error) {
	err = tx.QueryRow(ctx, "SELECT device_id,lane_id FROM commands WHERE id=$1", id).Scan(&deviceID, &laneID)
	return deviceID, laneID, missing(err, "command")
}

const deviceFields = "id,lane_id,simulator,admitted,completed"

func (s *Store) Claim(ctx context.Context, id string, claim model.Claim) (model.ClaimResult, error) {
	if err := model.Hex(id, 32, "command id"); err != nil {
		return model.ClaimResult{}, err
	}
	if err := claim.Validate(); err != nil {
		return model.ClaimResult{}, err
	}
	var result model.ClaimResult
	err := transact(ctx, s.pool, pgx.TxOptions{}, func(tx pgx.Tx) error {
		deviceID, laneID, err := commandPlacement(ctx, tx, id)
		if err != nil {
			return err
		}
		lane, err := readLane(tx.QueryRow(ctx,
			"SELECT id,owner,epoch,changed_at FROM lanes WHERE id=$1 FOR SHARE", laneID))
		if err != nil {
			return err
		}
		if lane.Owner != claim.Owner || lane.Epoch != claim.RouteEpoch {
			result.Outcome = model.ClaimStale
			return nil
		}
		device, err := readDevice(tx.QueryRow(ctx, "SELECT "+deviceFields+" FROM devices WHERE id=$1 FOR UPDATE", deviceID))
		if err != nil {
			return err
		}
		found, err := readCommand(tx.QueryRow(ctx, "SELECT "+fields+" FROM commands WHERE id=$1 FOR UPDATE", id))
		if err != nil {
			return err
		}
		switch {
		case model.Terminal(found.Command.Status):
			result.Outcome = model.ClaimFinished
			return nil
		case device.Completed+1 != found.Command.Order:
			result.Outcome = model.ClaimWaiting
			return nil
		case found.Command.Grant != nil:
			grant := found.Grant(device.Simulator)
			result = model.ClaimResult{Outcome: model.ClaimReady, Grant: &grant}
			return nil
		}

		token, err := model.Token()
		if err != nil {
			return err
		}
		disposition := model.Cleanup
		if found.Command.Status == model.RevokePending {
			disposition = model.Cancel
		}
		issued, err := readCommand(tx.QueryRow(ctx, `UPDATE commands SET
			state='granted', token=$2, grant_owner=$3, grant_epoch=$4, disposition=$5,
			issued_at=clock_timestamp(), updated_at=clock_timestamp()
			WHERE id=$1 RETURNING `+fields, id, token, lane.Owner, lane.Epoch, disposition))
		if err != nil {
			return err
		}
		grant := issued.Grant(device.Simulator)
		result = model.ClaimResult{Outcome: model.ClaimReady, Grant: &grant}
		return note(ctx, tx, id, "granted", claim.Worker, lane.Owner, lane.Epoch)
	})
	return result, err
}

func (s *Store) Authorize(ctx context.Context, in model.Authorize) (model.Grant, error) {
	if err := model.Hex(in.CommandID, 32, "command id"); err != nil {
		return model.Grant{}, err
	}
	if err := model.Hex(in.Token, 32, "grant token"); err != nil {
		return model.Grant{}, err
	}
	found, err := readCommand(s.pool.QueryRow(ctx, "SELECT "+fields+" FROM commands WHERE id=$1", in.CommandID))
	if err != nil {
		return model.Grant{}, missing(err, "command")
	}
	device, err := s.Device(ctx, found.Command.DeviceID)
	if err != nil {
		return model.Grant{}, err
	}
	if found.Command.Grant == nil || !equalToken(found.Token, in.Token) || device.Simulator != in.Simulator {
		return model.Grant{}, model.Fail("forbidden", "grant does not authorize this simulator")
	}
	return found.Grant(device.Simulator), nil
}

func (s *Store) Confirm(ctx context.Context, id string, in model.Report) (model.Command, error) {
	if err := model.Name(in.Worker, "worker"); err != nil {
		return model.Command{}, err
	}
	if err := model.Hex(in.Token, 32, "grant token"); err != nil {
		return model.Command{}, err
	}
	var result model.Command
	err := transact(ctx, s.pool, pgx.TxOptions{}, func(tx pgx.Tx) error {
		deviceID, _, err := commandPlacement(ctx, tx, id)
		if err != nil {
			return err
		}
		device, err := readDevice(tx.QueryRow(ctx, "SELECT "+deviceFields+" FROM devices WHERE id=$1 FOR UPDATE", deviceID))
		if err != nil {
			return err
		}
		found, err := readCommand(tx.QueryRow(ctx, "SELECT "+fields+" FROM commands WHERE id=$1 FOR UPDATE", id))
		if err != nil {
			return err
		}
		if found.Command.Grant == nil || !equalToken(found.Token, in.Token) {
			return model.Fail("forbidden", "report has no matching authorization")
		}
		if err := in.Receipt.Verify(found.Grant(device.Simulator)); err != nil {
			return err
		}
		if found.Command.Receipt != nil {
			if found.Command.Receipt.EffectDigest != in.Receipt.EffectDigest {
				return model.Fail("conflict", "command is already terminal with a different receipt")
			}
			result = found.Command
			return nil
		}
		if device.Completed+1 != found.Command.Order {
			return model.Fail("out_of_order", "receipt is not at the device's confirmation head")
		}
		updated, err := readCommand(tx.QueryRow(ctx, `UPDATE commands
			SET state=$2, receipt=$3, updated_at=clock_timestamp() WHERE id=$1 RETURNING `+fields,
			id, in.Receipt.Outcome, in.Receipt))
		if err != nil {
			return err
		}
		result = updated.Command
		if _, err := tx.Exec(ctx, "UPDATE devices SET completed=$2 WHERE id=$1", deviceID, result.Order); err != nil {
			return err
		}
		return note(ctx, tx, id, result.Status, in.Worker, result.Grant.Owner, result.Grant.Epoch)
	})
	return result, err
}

func equalToken(left, right string) bool {
	return subtle.ConstantTimeCompare([]byte(left), []byte(right)) == 1
}
