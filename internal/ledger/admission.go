package ledger

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"

	"trailhandoff/internal/model"
)

func (s *Store) RegisterLane(ctx context.Context, in model.LaneInput) (model.Lane, error) {
	if err := in.Validate(); err != nil {
		return model.Lane{}, err
	}
	if _, err := s.pool.Exec(ctx, "INSERT INTO lanes (id, owner, epoch) VALUES ($1,$2,1) ON CONFLICT DO NOTHING",
		in.ID, in.Owner); err != nil {
		return model.Lane{}, err
	}
	lane, err := s.Lane(ctx, in.ID)
	if err == nil && lane.Owner != in.Owner {
		return lane, model.Fail("conflict", "lane already exists with a different owner")
	}
	return lane, err
}

func (s *Store) RegisterDevice(ctx context.Context, in model.DeviceInput) (model.Device, error) {
	if err := in.Validate(); err != nil {
		return model.Device{}, err
	}
	_, err := s.pool.Exec(ctx, `INSERT INTO devices (id, lane_id, simulator)
		VALUES ($1,$2,$3) ON CONFLICT DO NOTHING`, in.ID, in.LaneID, in.Simulator)
	if foreignKey(err) {
		return model.Device{}, model.Fail("not_found", "lane not found")
	}
	if err != nil {
		return model.Device{}, err
	}
	device, err := s.Device(ctx, in.ID)
	if err == nil && (device.LaneID != in.LaneID || device.Simulator != in.Simulator) {
		return device, model.Fail("conflict", "device already has a placement")
	}
	return device, err
}

func (s *Store) Submit(ctx context.Context, in model.Submit) (model.Submission, error) {
	if err := in.Validate(); err != nil {
		return model.Submission{}, err
	}
	var result model.Submission
	// The stored fingerprint excludes the presenting seat so a retry made by
	// the successor duty operator after a handover is the same logical request.
	fingerprint := in.RequestFingerprint()
	err := transact(ctx, s.pool, pgx.TxOptions{}, func(tx pgx.Tx) error {
		namespace, role, err := resolveSubmitNamespace(ctx, tx, in)
		if err != nil {
			return err
		}
		// Serialize the replay namespace key before consuming a device order.
		if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock(hashtextextended($1,155))",
			namespace+":"+in.Key); err != nil {
			return err
		}

		var found commandRow
		replay := false
		if role == model.AuthorityIndependent {
			row, err := readCommand(tx.QueryRow(ctx,
				"SELECT "+fields+" FROM commands WHERE issuer=$1 AND request_key=$2", in.Issuer, in.Key))
			switch {
			case err == nil:
				found, replay = row, true
			case !errors.Is(err, pgx.ErrNoRows):
				return err
			}
		} else {
			row, err := findGroupCommand(ctx, tx, namespace, in.Key)
			switch {
			case err == nil:
				found, replay = row, true
			case !errors.Is(err, pgx.ErrNoRows):
				return err
			}
		}

		if replay {
			if fingerprint != found.Fingerprint {
				return model.Fail("conflict", "request key is already bound to a different cleanup")
			}
			result = model.Submission{
				Command:        found.Command,
				Replayed:       true,
				Group:          namespace,
				Authority:      role,
				ResolvedIssuer: found.Command.Issuer,
			}
			return nil
		}

		// A seat that a handover has superseded may still replay its old keys
		// (handled above), but it must not admit new work under the group name.
		if role == model.AuthoritySuperseded {
			var active string
			if e := tx.QueryRow(ctx, "SELECT active_issuer FROM dispatch_groups WHERE id=$1", namespace).Scan(&active); e != nil {
				return e
			}
			return model.Fail("authority_transferred", fmt.Sprintf(
				"issuer %q no longer holds dispatch authority for group %q; the active issuer is %q",
				in.Issuer, namespace, active))
		}

		var lane string
		var order int64
		err = tx.QueryRow(ctx, `UPDATE devices SET admitted=admitted+1
			WHERE id=$1 AND admitted<$2 RETURNING lane_id, admitted`, in.DeviceID, int64(model.MaxSequence)).Scan(&lane, &order)
		if errors.Is(err, pgx.ErrNoRows) {
			var exists bool
			if e := tx.QueryRow(ctx, "SELECT EXISTS(SELECT 1 FROM devices WHERE id=$1)", in.DeviceID).Scan(&exists); e != nil {
				return e
			}
			if exists {
				return model.Fail("conflict", "device command order is exhausted")
			}
			return model.Fail("not_found", "device not found")
		}
		if err != nil {
			return err
		}

		id, err := model.Token()
		if err != nil {
			return err
		}
		inserted, err := readCommand(tx.QueryRow(ctx, `INSERT INTO commands
			(id, device_id, lane_id, issuer, group_id, request_key, fingerprint, class, through_sequence, device_order, state)
			VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,'queued') RETURNING `+fields,
			id, in.DeviceID, lane, in.Issuer, namespace, in.Key, fingerprint,
			in.Selector.Class, in.Selector.Through, order))
		if err != nil {
			return err
		}
		result.Command = inserted.Command
		result.Group = namespace
		result.Authority = role
		return note(ctx, tx, id, "submitted", in.Issuer, "", 0)
	})
	return result, err
}

func (s *Store) Revoke(ctx context.Context, id string, in model.Revoke) (model.Command, error) {
	if err := model.Hex(id, 32, "command id"); err != nil {
		return model.Command{}, err
	}
	if err := model.Name(in.Issuer, "issuer"); err != nil {
		return model.Command{}, err
	}
	var result model.Command
	err := transact(ctx, s.pool, pgx.TxOptions{}, func(tx pgx.Tx) error {
		found, err := readCommand(tx.QueryRow(ctx, "SELECT "+fields+" FROM commands WHERE id=$1 FOR UPDATE", id))
		if err != nil {
			return missing(err, "command")
		}
		result = found.Command
		if result.Issuer != in.Issuer {
			// A handover transfers the group's dispatch authority: the current
			// active seat may cancel the group's still-revocable backlog even
			// though the command was originally admitted by an earlier shift.
			allowed, err := issuerHoldsGroupAuthority(ctx, tx, found.Command.GroupID, in.Issuer)
			if err != nil {
				return err
			}
			if !allowed {
				return model.Fail("forbidden", "only the original issuer or the current dispatch-group authority may revoke this command")
			}
		}
		switch result.Status {
		case model.Cancelled, model.RevokePending:
			return nil
		case model.Granted:
			if result.Grant.Disposition == model.Cancel {
				return nil
			}
			return model.Fail("too_late", "cleanup authorization has already been issued")
		case model.Applied:
			return model.Fail("too_late", "cleanup has already been applied")
		}
		updated, err := readCommand(tx.QueryRow(ctx, `UPDATE commands
			SET state='revoke_pending', next_emit=clock_timestamp(), updated_at=clock_timestamp()
			WHERE id=$1 RETURNING `+fields, id))
		if err != nil {
			return err
		}
		result = updated.Command
		return note(ctx, tx, id, "revoke_requested", in.Issuer, "", 0)
	})
	return result, err
}
