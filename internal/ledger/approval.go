package ledger

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"trailhandoff/internal/model"
)

// serializationFailure reports a SQLSTATE that PostgreSQL raises when a
// serializable transaction must be retried as a whole.
func serializationFailure(err error) bool {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		switch pgErr.Code {
		case "40001", "40P01": // serialization failure, deadlock detected
			return true
		}
	}
	return false
}

// serializableTransact retries the whole transaction on serialization
// failures. Manifest verification is deterministic, so a retry either observes
// stable state and applies the batch, or observes drift and rejects it.
func serializableTransact(ctx context.Context, s *Store, options pgx.TxOptions, fn func(pgx.Tx) error) error {
	const attempts = 4
	var err error
	for attempt := 0; attempt < attempts; attempt++ {
		err = transact(ctx, s.pool, options, fn)
		if err == nil || !serializationFailure(err) {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Duration(attempt+1) * 5 * time.Millisecond):
		}
	}
	return model.Fail("conflict", "the batch conflicted with concurrent membership changes; retry the manifest check")
}

// BindApproval snapshots the complete route ownership and device membership of
// every requested lane in one serializable, read-only transaction and persists
// the result as an immutable, fully traceable manifest. Devices joining a lane
// afterwards cannot alter the bound rows or the paging position the operator
// already reviewed.
func (s *Store) BindApproval(ctx context.Context, draft model.ApprovalDraft) (model.Approval, error) {
	if err := draft.Validate(); err != nil {
		return model.Approval{}, err
	}
	moves := append([]model.Move(nil), draft.Moves...)
	sort.Slice(moves, func(i, j int) bool { return moves[i].LaneID < moves[j].LaneID })

	var lanes []model.ManifestLane
	options := pgx.TxOptions{IsoLevel: pgx.Serializable, AccessMode: pgx.ReadOnly}
	if err := transact(ctx, s.pool, options, func(tx pgx.Tx) error {
		lanes = make([]model.ManifestLane, 0, len(moves))
		for _, move := range moves {
			lane, err := readLane(tx.QueryRow(ctx,
				"SELECT id,owner,epoch,changed_at FROM lanes WHERE id=$1", move.LaneID))
			if err != nil {
				return missing(err, "lane "+move.LaneID)
			}
			if lane.Epoch != move.FromEpoch {
				return model.Fail("stale_epoch",
					fmt.Sprintf("lane %s is at epoch %d", lane.ID, lane.Epoch))
			}
			if lane.Owner == move.To {
				return model.Fail("conflict", "lane "+lane.ID+" already belongs to the requested owner")
			}
			entry := model.ManifestLane{
				LaneID: lane.ID, Owner: lane.Owner, Epoch: lane.Epoch,
				To: move.To, ChangedAt: lane.ChangedAt,
				Devices: []model.ManifestEntry{},
			}
			rows, err := tx.Query(ctx, `SELECT id, lane_id, simulator FROM devices
				WHERE lane_id=$1 ORDER BY id`, lane.ID)
			if err != nil {
				return err
			}
			for rows.Next() {
				var device model.ManifestEntry
				if err := rows.Scan(&device.DeviceID, &device.LaneID, &device.Simulator); err != nil {
					rows.Close()
					return err
				}
				if len(entry.Devices) >= model.MaxApprovalDevices {
					rows.Close()
					return model.Fail("conflict", "approval manifest exceeds the supported device count")
				}
				entry.Devices = append(entry.Devices, device)
			}
			if err := rows.Err(); err != nil {
				return err
			}
			entry.Digest = entry.DigestValue()
			lanes = append(lanes, entry)
		}
		return nil
	}); err != nil {
		return model.Approval{}, err
	}

	id, err := model.Token()
	if err != nil {
		return model.Approval{}, err
	}
	deviceCount := 0
	for _, lane := range lanes {
		deviceCount += len(lane.Devices)
	}
	digest := model.ManifestDigest(lanes)
	err = transact(ctx, s.pool, pgx.TxOptions{}, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `INSERT INTO cutover_approvals
			(id, operator_name, manifest_digest, device_count) VALUES ($1,$2,$3,$4)`,
			id, draft.Operator, digest, deviceCount); err != nil {
			return err
		}
		for _, lane := range lanes {
			if _, err := tx.Exec(ctx, `INSERT INTO cutover_approval_lanes
				(approval_id, lane_id, lane_owner, lane_epoch, target_owner, lane_digest, lane_changed_at)
				VALUES ($1,$2,$3,$4,$5,$6,$7)`,
				id, lane.LaneID, lane.Owner, lane.Epoch, lane.To, lane.Digest, lane.ChangedAt); err != nil {
				return err
			}
			for _, device := range lane.Devices {
				if _, err := tx.Exec(ctx, `INSERT INTO cutover_approval_devices
					(approval_id, device_id, lane_id, simulator) VALUES ($1,$2,$3,$4)`,
					id, device.DeviceID, device.LaneID, device.Simulator); err != nil {
					return err
				}
			}
		}
		return nil
	})
	if err != nil {
		return model.Approval{}, err
	}
	return model.Approval{
		ID: id, Operator: draft.Operator, ManifestDigest: digest,
		DeviceCount: deviceCount, Lanes: lanes, CreatedAt: lanes[0].ChangedAt,
	}, nil
}

// loadApprovalBound reads the persisted manifest inside the supplied
// transaction. Bound rows are reconstructed in the same sorted order used at
// binding time so digest recomputation is deterministic.
func loadApprovalBound(ctx context.Context, tx pgx.Tx, id string, rejectAbandoned bool) (model.Approval, []model.ManifestLane, error) {
	var approval model.Approval
	var abandoned bool
	err := tx.QueryRow(ctx, `SELECT id, operator_name, manifest_digest, device_count, created_at, abandoned
		FROM cutover_approvals WHERE id=$1`, id).Scan(
		&approval.ID, &approval.Operator, &approval.ManifestDigest,
		&approval.DeviceCount, &approval.CreatedAt, &abandoned)
	if err != nil {
		return model.Approval{}, nil, missing(err, "approval")
	}
	if rejectAbandoned && abandoned {
		return model.Approval{}, nil, model.Fail("conflict", "approval was abandoned and cannot be submitted")
	}
	rows, err := tx.Query(ctx, `SELECT lane_id, lane_owner, lane_epoch, target_owner, lane_digest, lane_changed_at
		FROM cutover_approval_lanes WHERE approval_id=$1 ORDER BY lane_id`, id)
	if err != nil {
		return model.Approval{}, nil, err
	}
	defer rows.Close()
	lanes := make([]model.ManifestLane, 0)
	for rows.Next() {
		var lane model.ManifestLane
		if err := rows.Scan(&lane.LaneID, &lane.Owner, &lane.Epoch, &lane.To, &lane.Digest, &lane.ChangedAt); err != nil {
			return model.Approval{}, nil, err
		}
		lane.Devices = []model.ManifestEntry{}
		lanes = append(lanes, lane)
	}
	if err := rows.Err(); err != nil {
		return model.Approval{}, nil, err
	}
	deviceRows, err := tx.Query(ctx, `SELECT device_id, lane_id, simulator
		FROM cutover_approval_devices WHERE approval_id=$1 ORDER BY device_id`, id)
	if err != nil {
		return model.Approval{}, nil, err
	}
	defer deviceRows.Close()
	byLane := map[string]*model.ManifestLane{}
	for i := range lanes {
		byLane[lanes[i].LaneID] = &lanes[i]
	}
	for deviceRows.Next() {
		var device model.ManifestEntry
		if err := deviceRows.Scan(&device.DeviceID, &device.LaneID, &device.Simulator); err != nil {
			return model.Approval{}, nil, err
		}
		lane := byLane[device.LaneID]
		if lane == nil {
			return model.Approval{}, nil, model.Fail("internal", "approval manifest is missing lane "+device.LaneID)
		}
		lane.Devices = append(lane.Devices, device)
	}
	return approval, lanes, deviceRows.Err()
}

// verifyManifest re-reads live route and membership state and compares it with
// the bound manifest. Command lifecycle state is intentionally not part of the
// comparison, so in-flight cleanup and continued issuing leave it current.
// When lockRows is set the lane rows are locked for the commit path; the
// read-only check path uses a plain snapshot instead.
func verifyManifest(ctx context.Context, tx pgx.Tx, bound []model.ManifestLane, lockRows bool) (*model.ManifestDrift, []model.Lane, error) {
	liveLanes := make([]model.Lane, 0, len(bound))
	lock := ""
	if lockRows {
		lock = " FOR NO KEY UPDATE"
	}
	for _, expected := range bound {
		lane, err := readLane(tx.QueryRow(ctx,
			"SELECT id,owner,epoch,changed_at FROM lanes WHERE id=$1"+lock, expected.LaneID))
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return &model.ManifestDrift{LaneID: expected.LaneID, Kind: "lane_removed",
					Detail: "bound lane no longer exists"}, nil, nil
			}
			return nil, nil, err
		}
		liveLanes = append(liveLanes, lane)
		if lane.Owner != expected.Owner || lane.Epoch != expected.Epoch {
			return &model.ManifestDrift{LaneID: lane.ID, Kind: "route_changed",
				Detail: fmt.Sprintf("lane moved from %s@%d to %s@%d",
					expected.Owner, expected.Epoch, lane.Owner, lane.Epoch)}, nil, nil
		}
		rows, err := tx.Query(ctx, `SELECT id, lane_id, simulator FROM devices
			WHERE lane_id=$1 ORDER BY id`, lane.ID)
		if err != nil {
			return nil, nil, err
		}
		liveDevices := make([]model.ManifestEntry, 0, len(expected.Devices))
		for rows.Next() {
			var device model.ManifestEntry
			if err := rows.Scan(&device.DeviceID, &device.LaneID, &device.Simulator); err != nil {
				rows.Close()
				return nil, nil, err
			}
			liveDevices = append(liveDevices, device)
		}
		if err := rows.Err(); err != nil {
			return nil, nil, err
		}
		if drift := compareMembership(expected, liveDevices); drift != nil {
			return drift, nil, nil
		}
		live := model.ManifestLane{
			LaneID: lane.ID, Owner: lane.Owner, Epoch: lane.Epoch,
			To: expected.To, ChangedAt: lane.ChangedAt, Devices: liveDevices,
		}
		if live.DigestValue() != expected.Digest {
			return &model.ManifestDrift{LaneID: lane.ID, Kind: "manifest_drift",
				Detail: "bound manifest digest no longer matches live membership"}, nil, nil
		}
	}
	return nil, liveLanes, nil
}

// compareMembership diffs the bound device set against the live one. A device
// that left the lane (removed or reassigned), a newly joined device, or a
// changed simulator placement all count as membership drift.
func compareMembership(expected model.ManifestLane, live []model.ManifestEntry) *model.ManifestDrift {
	liveByID := make(map[string]model.ManifestEntry, len(live))
	for _, device := range live {
		liveByID[device.DeviceID] = device
	}
	boundByID := make(map[string]model.ManifestEntry, len(expected.Devices))
	for _, device := range expected.Devices {
		boundByID[device.DeviceID] = device
		if current, ok := liveByID[device.DeviceID]; !ok {
			return &model.ManifestDrift{LaneID: expected.LaneID, Kind: "device_left",
				Detail: "device " + device.DeviceID + " is no longer a member of the lane"}
		} else if current.LaneID != device.LaneID || current.Simulator != device.Simulator {
			return &model.ManifestDrift{LaneID: expected.LaneID, Kind: "device_reassigned",
				Detail: "device " + device.DeviceID + " changed lane placement or simulator"}
		}
	}
	for _, device := range live {
		if _, ok := boundByID[device.DeviceID]; !ok {
			return &model.ManifestDrift{LaneID: expected.LaneID, Kind: "device_joined",
				Detail: "device " + device.DeviceID + " joined the lane after the manifest was bound"}
		}
	}
	return nil
}

// CheckApproval revalidates the bound manifest against live state without
// changing any lane. The check runs at serializable isolation so its verdict is
// stable relative to concurrent device admissions and cutovers.
func (s *Store) CheckApproval(ctx context.Context, id string) (model.ManifestCheck, error) {
	if err := model.Hex(id, 32, "approval id"); err != nil {
		return model.ManifestCheck{}, err
	}
	var check model.ManifestCheck
	options := pgx.TxOptions{IsoLevel: pgx.Serializable, AccessMode: pgx.ReadOnly}
	err := serializableTransact(ctx, s, options, func(tx pgx.Tx) error {
		approval, lanes, err := loadApprovalBound(ctx, tx, id, true)
		if err != nil {
			return err
		}
		drift, _, err := verifyManifest(ctx, tx, lanes, false)
		if err != nil {
			return err
		}
		check = model.ManifestCheck{ApprovalID: approval.ID, Current: drift == nil,
			Digest: approval.ManifestDigest, Drift: drift}
		return nil
	})
	return check, err
}

// SubmitApproval atomically revalidates the manifest and applies every bound
// lane movement. When any lane's membership or route ownership has changed,
// the transaction returns a conflict without touching any lane, so the whole
// batch stays on its original owner and epoch. Unchanged command state keeps
// existing grants and ongoing issuing valid.
func (s *Store) SubmitApproval(ctx context.Context, id string) (model.SubmittedCutover, error) {
	if err := model.Hex(id, 32, "approval id"); err != nil {
		return model.SubmittedCutover{}, err
	}
	var result model.SubmittedCutover
	err := serializableTransact(ctx, s, pgx.TxOptions{IsoLevel: pgx.Serializable}, func(tx pgx.Tx) error {
		approval, lanes, err := loadApprovalBound(ctx, tx, id, true)
		if err != nil {
			return err
		}
		drift, liveLanes, err := verifyManifest(ctx, tx, lanes, true)
		if err != nil {
			return err
		}
		result.Check = model.ManifestCheck{ApprovalID: approval.ID, Current: drift == nil,
			Digest: approval.ManifestDigest, Drift: drift}
		if drift != nil {
			return model.Fail("manifest_drift",
				"batch stopped on lane "+drift.LaneID+": "+drift.Detail)
		}
		result.Movements = make([]model.Movement, 0, len(lanes))
		for i, bound := range lanes {
			live := liveLanes[i]
			if live.Epoch >= model.MaxSequence {
				return model.Fail("conflict", "lane epoch is exhausted")
			}
			changed, err := readLane(tx.QueryRow(ctx, `UPDATE lanes
				SET owner=$2, epoch=epoch+1, changed_at=clock_timestamp() WHERE id=$1
				RETURNING id,owner,epoch,changed_at`, live.ID, bound.To))
			if err != nil {
				return err
			}
			if _, err := tx.Exec(ctx, `INSERT INTO movements
				(lane_id, epoch, old_owner, new_owner, operator_name, moved_at)
				VALUES ($1,$2,$3,$4,$5,$6)`,
				live.ID, changed.Epoch, live.Owner, changed.Owner, approval.Operator, changed.ChangedAt); err != nil {
				return err
			}
			result.Movements = append(result.Movements, model.Movement{
				LaneID: live.ID, From: live.Owner, To: changed.Owner,
				Epoch: changed.Epoch, Operator: approval.Operator, At: changed.ChangedAt,
			})
		}
		return nil
	})
	if err != nil {
		return model.SubmittedCutover{}, err
	}
	result.Approval = id
	return result, nil
}

// Approval reads the bound approval with every lane manifest.
func (s *Store) Approval(ctx context.Context, id string) (model.Approval, error) {
	if err := model.Hex(id, 32, "approval id"); err != nil {
		return model.Approval{}, err
	}
	var approval model.Approval
	err := transact(ctx, s.pool, pgx.TxOptions{AccessMode: pgx.ReadOnly}, func(tx pgx.Tx) error {
		loaded, lanes, err := loadApprovalBound(ctx, tx, id, false)
		if err != nil {
			return err
		}
		approval = loaded
		approval.Lanes = lanes
		return nil
	})
	return approval, err
}

// ApprovalDevices pages over the immutable bound device manifest. Paging uses
// the fixed snapshot, so later device admissions never move the window.
func (s *Store) ApprovalDevices(ctx context.Context, id, encoded string, limit int) (model.ApprovalPage, error) {
	result := model.ApprovalPage{Rows: make([]model.ManifestEntry, 0, limit)}
	if err := model.Hex(id, 32, "approval id"); err != nil {
		return result, err
	}
	cursor, err := model.DecodeCursor(encoded, "approval/"+id)
	if err != nil {
		return result, err
	}
	err = transact(ctx, s.pool, pgx.TxOptions{AccessMode: pgx.ReadOnly}, func(tx pgx.Tx) error {
		approval, _, err := loadApprovalBound(ctx, tx, id, false)
		if err != nil {
			return err
		}
		result.Approval = approval
		rows, err := tx.Query(ctx, `SELECT device_id, lane_id, simulator
			FROM cutover_approval_devices WHERE approval_id=$1 AND device_id>$2
			ORDER BY device_id LIMIT $3`, id, cursor.Key, limit+1)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var device model.ManifestEntry
			if err := rows.Scan(&device.DeviceID, &device.LaneID, &device.Simulator); err != nil {
				return err
			}
			if len(result.Rows) == limit {
				cursor.Key = result.Rows[limit-1].DeviceID
				result.Next = cursor.Encode()
				break
			}
			result.Rows = append(result.Rows, device)
		}
		return rows.Err()
	})
	return result, err
}

// AbandonApproval marks an approval as no longer submittable. The bound
// manifest is retained for traceability.
func (s *Store) AbandonApproval(ctx context.Context, id string) (model.Approval, error) {
	if err := model.Hex(id, 32, "approval id"); err != nil {
		return model.Approval{}, err
	}
	err := transact(ctx, s.pool, pgx.TxOptions{}, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, "UPDATE cutover_approvals SET abandoned=true WHERE id=$1 AND abandoned=false", id)
		if err != nil {
			return err
		}
		if tag.RowsAffected() == 0 {
			var abandoned bool
			if scanErr := tx.QueryRow(ctx,
				"SELECT abandoned FROM cutover_approvals WHERE id=$1", id).Scan(&abandoned); scanErr != nil {
				return missing(scanErr, "approval")
			}
			if !abandoned {
				return model.Fail("internal", "approval could not be abandoned")
			}
		}
		return nil
	})
	if err != nil {
		return model.Approval{}, err
	}
	return s.Approval(ctx, id)
}
